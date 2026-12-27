# Read-only controller archive

## 1. Invariants, naming, durable source

### Same package and fresh data

The coordinator and every owner ship from the same sealed package. The live
wire protocol `PROTOCOL` is bumped when this open reply changes; the existing
strict preface equality check rejects a mismatched peer before any request,
Status exchange, manifest change, or configfs mutation. There is no mixed
version negotiation and no capability field added to `NodeStatus`.

Benchmarks start from fresh data and volumes. There is no pre-existing on-disk
migration; the owner reconciles its owned scope from durable state at open and
refuses foreign objects under its port.

### Archive naming and ownership

```text
archive NQN = nqn.2026-01.local.tidehunter:{scope}sub-arch-{E:016x}-s{shard:04x}
scope       = subsystem_scope(database, partition)
shard       = 0..u32::MAX, formatted with at least 4 hex digits
```

The `sub-arch-` prefix keeps the existing `${scope}sub-` ownership prefix.
Archive shards and archive namespaces are owned by the owner's reconcile path.
Namespace identity is `(generation, file_index)`. Its archive UUID is a stable
digest of `(database, partition, generation, file_index)`; its NSID is its slot
within the shard (`1..=1024`).

### What is archived

At open of incarnation `E`, each owner enumerates every retained sealed file of
generations `< E` that still holds live data from durable state (fencing ledger
history, sealed log file inventory, and sealed markers):

1. exclude identities with a durable retirement root or tombstone, pending
   file-retirement cleanup, or an absent file;
2. validate each existing `sealed/` marker identity (the marker is an
   identity/write-protect record, not an exclusion) and verify the file's
   inode and size;
3. populate `live_bindings` read-only before public link or reply;
4. write-protect every archived file (including a file without a marker) and
   verify each namespace read-only by individual readback before public link.

Files sealed during `E` stay in the current-generation subsystem. The next
open `E+1` archives them.

## 2. Fence-first open, archive build, and single barrier

### Write barrier in the fence

`FenceTo(E)` performs before any report or geometry decision:

1. durably reserve `E` and reject old authority controls;
2. write-protect every old-epoch writable namespace and verify read-only;
3. return a prepare report with `F_archive_owner` (retained sealed live files
   of older generations), the current-generation controller/shard count and
   write geometry, and owner NIC limits `(max_mr, max_qp)`.

Old subsystems are not swept by `FenceTo(E)`: they remain write-protected
until `OpenLiveArchive` has staged and verified every archive shard privately,
published all archive shards, and then disables/unlinks all old-incarnation
subsystems before returning `ArchiveReady`.

If write-protection or the old sweep fails, `FenceTo(E)` returns an error and
keeps the lifecycle gate closed; no archive build proceeds while old
namespaces remain writable.

### Owner archive build

The coordinator computes `A_owner = ceil(F_archive_owner / 1024)` archive
shards (0 when there are no archived files), selects the uniform archive read
geometry and its shard count, validates the coordinator and owner MR/QP
bounds, and sends `OpenLiveArchive { epoch, geometry, archive_shards,
write_geometry }`. The owner validates `archive_shards` against its retained
file count, the geometry against its own limits, the PR-1 target accounting
constants, and the `LiveQueueGeometry` bounds (`1 <= io <= 16`,
`0 <= poll <= 4`, `16 <= queue_size <= 128`; archive/current configured poll
is `0` or `1`) before creating any archive configfs object. A budget refusal
is the typed `ControllerBudgetExhausted` error.

On success the owner:

1. creates each archive shard under a private commissioning link, with its
   up-to-1024 files as read-only namespaces;
2. write-protects and individually reads back every namespace read-only;
3. keeps every archive shard private until all shards are built and verified;
4. links all archive shards public once;
5. disables/unlinks every old-incarnation subsystem (the old current
   subsystems and any earlier archive subsystems), verifying old namespaces
   are gone;
6. only after step 5 returns the single `ArchiveReady` barrier with the
   archive shard metadata and immutable open-snapshot map revision.

There is no earlier map or ready reply. The coordinator does not page the map,
connect archive or current controllers, or serve reads/writes before
`ArchiveReady`. The normal current-generation subsystem, lease/prelease/adopt
paths, late namespaces, and write geometry remain unchanged.

### Crash points

* Crash before or during the private archive build: every shard is still
  private (no public archive link); old writable files were already
  write-protected by `FenceTo(E)`; reconcile/next `E+1` removes partial
  archive objects and rebuilds from durable retained files.
* Crash after archive public link but before old subsystem disable: no
  `ArchiveReady` was sent; next coordinator `E+1` fences, rebuilds a fresh
  archive, and disables all old `<E+1` subsystems before its own ready
  barrier. An owner restart also removes partial new and old scoped objects.
* Crash after old subsystem disable but before the `ArchiveReady` reply: no
  map or connection was published. A live owner can return the same ready
  snapshot for the same `E`; otherwise `E+1` builds a fresh archive and sweeps
  the old one. No writable old link exists because old subsystems were
  disabled after write-protection.
* Crash during retirement or archive shard teardown: covered by §5.

### Old subsystems and zombie cutoff

Old current/archive subsystems are disabled after the archive is verified and
public, but before `ArchiveReady`. `FenceTo(E)` already write-protected every
old writable namespace, so an old attached controller cannot write in the
interval before old subsystems are disabled; it also loses control authority
and old subsystem links. The new archive is read-only. New writes go only to
the new current-generation subsystem. The model assumes trusted, non-Byzantine
initiators.

## 3. Immutable snapshot, status polling, and tombstone overlay

The archive membership snapshot is immutable: it is fixed at open and never
gains namespaces during `E`. Post-open, only retirement tombstones and shard
lifecycle states change.

```text
ArchiveEntry {
  generation, file_index,
  archive_shard, archive_nqn, nsid, uuid, bytes, readonly=true
}
ArchiveShardMeta {
  shard, subsystem_nqn, endpoint, allocated_namespaces, live_namespaces,
  geometry: { io, poll, queue_size },
  state: Active | TearingDown | Deleted
}
archive_map_revision: u64   // identifies the immutable open snapshot
status_revision: u64        // monotonic; applies tombstone/shard-state updates
```

Large snapshots and full carryover polls are paged with bounded frames shaped
like the inventory sweep:

```text
LiveArchiveMapPage { epoch, archive_map_revision,
                     after: Option<(generation, file)>, limit: u16 }
-> entries: Vec<ArchiveEntry>, shards: Vec<ArchiveShardMeta>,
   next: Option<(generation, file)>, archive_map_revision
```

`limit = min(256, page_capacity(max_frame_bytes))`. A frame too small for one
entry is a typed refusal, not a truncated map. The coordinator verifies
`archive_map_revision` across snapshot pages and never publishes a partial
snapshot.

Post-open status is polled; the owner cannot push it:

```text
LiveArchiveStatus { epoch, after_status_revision: Option<u64>,
                    after_retired: Option<(generation, file)>, limit: u16 }
-> status_revision: u64,
   retired: Vec<{ generation, file_index, nsid,
                  state: Retiring | Removed }>,
   shards: Vec<ArchiveShardMeta>,
   next_status/next_retired: Option<...>,
   archive_map_revision: u64
```

The `retired` and `shards` vectors are incremental by `status_revision` on
normal polls and paged on a full carryover poll (coordinator restart or first
poll), bounded by `limit = min(256, page_capacity(max_frame_bytes))`; a
too-small frame is typed refusal. The coordinator overlays status on its
immutable snapshot, keeps `Removed` tombstones for the incarnation, and never
resurrects a tombstoned entry after re-paging or a coordinator restart: before
publishing a re-paged snapshot it fetches status and filters `Retiring` and
`Removed` entries while retaining tombstones and the shard metadata needed for
accounting. Durable retirement roots are the source of truth after restart and
status carryover includes them.

Retired NSIDs are never reused. The archive never allocates new NSIDs during an
incarnation, so no same-NSID/new-UUID race exists and the namespace-disk wait
keeps its fatal UUID mismatch check.

An archive shard with `live_namespaces == 0` may be torn down by the
coordinator after polling status:

1. the coordinator polls `LiveArchiveStatus`, sees `live_namespaces == 0` and
   drives teardown;
2. the coordinator drains and detaches all archive namespace handles for that
   shard, disconnects its controller first, and waits for sysfs removal;
3. the coordinator sends `DeleteArchiveShard { epoch, shard, request_id }`;
   the owner deletes the subsystem and replies idempotently; status reports
   `state=Deleted` while retaining allocated-count, geometry and tombstone
   metadata for accounting.

Shard and NSID identifiers are never reused. Crash cuts are idempotent: if the
controller is disconnected before owner deletion, reconcile or the next open
removes the subsystem; if the owner deleted before the coordinator updates,
the status tombstone completes it.

## 4. Controller count, geometry, and MR/QP bounds

### Target measurement precondition

Before B-lite implementation, a real-RDMA qualification records target
`max_mr` and `max_qp` deltas in a checked-in `TargetQueueAccounting` fixture
for the current write geometries `4/0/128` and `4/1/128` and for the selected
archive read geometries (including small geometries such as `3/0/32` and
`2/1/32`), with an extrapolation test across `io`, `poll`, and `queue_size`.
Owner and coordinator bounds use the recorded target constants, including the
admin queue and target MR pools.

### Controller count per owner

```text
A_owner = ceil(F_archive_owner / 1024)       // 0 when no archived files
C_current_max_owner = C_current_owner + 1    // today's count + one reserved current shard
C_owner = C_current_max_owner + A_owner
C_total = sum_owners (C_current_owner + 1 + A_owner)
```

`C_current_owner` is today's current-generation controller/shard count at the
write geometry. Each owner reserves **one extra current-generation shard at
write geometry (including its polled queue when polled)** in MR/QP accounting.
This covers the next current shard when an incarnation exceeds 1024 current
files. More than 2048 current files per owner within one incarnation (two
current shards) is refused fast at the lease with typed
`CurrentFileCapExhausted` before a third current shard, namespace or
controller is created. The same cap is enforced in the shared WAL
preallocation and background publication path before any WAL file is
preallocated or witnessed, so a background preparer cannot create a third
current subsystem or orphan file independently of a lease.

`A_owner` depends only on archived live files retained at open, not on
historical generations. The archive never grows during `E`, so it needs no
dynamic shard or queue headroom.

### Archive geometry, MR/QP hard gate, CPU preference

```text
archive geometry = { io_a, poll_a, queue_size qs_a }
io_a = archive_io_queues if set, else io_read, on RDMA max(io_read, min(16, CPUs)),
       with a fallback to max(io_read, min(8, CPUs)) (selection below);
io_a = min(io_a, configured_archive_read_io_cap) if set;
poll_a = poll_read; qs_a = archive_queue_size if set, else 128, on RDMA 64 when io_a > 4;
```

The open validates `archive_io_queues` in 1..=16, `archive_queue_size` in
2..=128 and `archive_read_io_cap` in 1..=16. An invalid value fails the open
with a typed configuration error. The only reduction after validation is the
RDMA budget gate below.

The device MR/QP budget is the only hard, fail-fast gate. CPU count is a soft
preference for queue counts: blk-mq permits more queues than CPUs, so total
connected queues may exceed `coordinator_cpus`; an open is never refused or
shrunk solely because of CPU queue count. Poll queues are kept on polled rows;
placement is verified in qualification, recording actual sysfs placement if
the kernel chooses it.

Let `C_mr(io,poll,qs)` and `C_qp(io,poll)` be role-specific constants:
initiator constants for coordinator bounds and recorded target constants for
owner bounds. Reserves are `R_mr = 0`, `R_qp = 1`. The per-owner reserve is one
extra current shard at `(io_w, poll_w, qs_w)`, never CPU queues. Controllers of
earlier generations are not charged: the coordinator retires its intents before
the plan, and the owner disables their subsystems before any new connect. A
reconnect reserve of one largest-geometry controller is also required:

```text
R_reconn_mr = max(C_mr(io_w,poll_w,qs_w), C_mr(io_a,poll_a,qs_a))
R_reconn_qp = max(C_qp(io_w,poll_w), C_qp(io_a,poll_a))
```

Per-owner validation (role = target owner):

```text
(C_current_owner + 1) * C_mr_target(io_w,poll_w,qs_w)
  + A_owner * C_mr_target(io_a,poll_a,qs_a)
  + R_reconn_mr_target <= max_mr_owner

(C_current_owner + 1) * C_qp_target(io_w,poll_w)
  + A_owner * C_qp_target(io_a,poll_a)
  + R_reconn_qp_target <= max_qp_owner - R_qp
```

Coordinator validation (role = initiator):

```text
sum_owners (C_current_owner + 1) * C_mr_init(io_w,poll_w,qs_w)
  + A_total * C_mr_init(io_a,poll_a,qs_a)
  + R_reconn_mr_init <= max_mr_coord

sum_owners (C_current_owner + 1) * C_qp_init(io_w,poll_w)
  + A_total * C_qp_init(io_a,poll_a)
  + R_reconn_qp_init <= max_qp_coord - R_qp
```

### Archive `io_a` selection and reconnect reserve

The archive controller serves every sealed generation through one controller.
Without `archive_io_queues`, `io_a = io_read` on TCP. On RDMA, where the queue
count limits the read rate of an owner, the default is `max(io_read, min(16,
CPUs))`, with `max(io_read, min(8, CPUs))` as fallback. The kernel picks the
queue from the CPU that submits the read. `poll_a = poll_read` and `qs_a =
archive_queue_size` when set. Otherwise `qs_a = 128`, on RDMA 64 when `io_a`
is above 4: 8 x 64 has the total tags and the owner memory of 4 x 128, and
16 x 64 twice of both. The depth stays high because all namespaces of one
archive controller share one blk-mq tag set, with `queue_size - 1` tags per
hardware context; the old per-generation layout had several tag sets per owner,
and a shallow depth parks batch reads in io-wq. The open validates
`archive_io_queues` in 1..=16, `archive_queue_size` in 2..=128 and
`archive_read_io_cap` in 1..=16; an invalid explicit value fails the open with
a typed configuration error. A configured `archive_read_io_cap` can only lower
`io_a`: `io_a = min(io_a, configured_archive_read_io_cap)`. CPU queue count
remains a soft preference.

A host or a target can grant a controller fewer I/O queues than asked; the
kernel then creates it with those. Without `archive_io_queues`, the coordinator
keeps such a controller down to the queue floor,
`max(io_read, min(8, CPUs, archive_read_io_cap))`, and logs the two counts. The
budget was charged for the queues asked, so it still holds. With an explicit
`archive_io_queues`, or below the floor, the connect fails. Write controllers
ask at most the floor, so they keep the exact check.

The default takes 16 queues only when all of this holds:

- the coordinator inequalities above;
- the per-owner inequalities above, which the coordinator evaluates with the
  limits each owner reports at the fence, because an owner device can be
  smaller than the coordinator's;
- each writer keeps 3 WAL subsystems (the one it writes, the next one it rolls
  into, and one more), or as many as the fallback geometry leaves it.

Otherwise the plan is the one of the fallback count, so the open accepts the
same budgets and, below 3 subsystems, gives a writer no less room than 8
queues do.

The RDMA budget gate reduces the fallback or explicit geometry only when it
does not fit the inequalities above with the extra-current and reconnect
reserves. It selects the first geometry that fits of: that geometry; the same
count at halved queue sizes down to 32; `io_a - 1, ..., 1` at queue size 32;
one queue of 16; then fewer and shallower queues of the current controllers. A
step is left out when the queue size is already as low. For the default count a
geometry must also pass the per-owner inequalities; an explicit
`archive_io_queues` is left to the owner, which refuses what it cannot take. If
the last one does not fit, the open fails fast with typed
`ControllerBudgetExhausted` before archive configfs creation. The chosen
geometry is recorded in the open report
(`LiveArchiveReady.archive_shards[].geometry`) and in `ShardMeta.geometry`;
archive read, connect, polled and route-evidence paths use that geometry.
Current generation paths use today's write geometry. The reconnect reserve
ensures a lost archive controller can be reconnected before the dead
controller's kernel MR/QP resources are reclaimed, without a typed budget
error or kernel memory allocation failure.

### Worked example: 5 owners, 16 CPUs, irdma 16383/2044

Assumptions: five owners, 16 CPUs; each owner has one current controller at
write geometry `io_w=4, qs_w=128, poll_w=0` (polled variant `poll_w=1`); one
extra current shard per owner is reserved at write geometry; 1,024 archived
live files per owner give `A_owner=1`, `A_total=5`; the reconnect reserve is
one largest-geometry controller; the archive geometry is the 16 CPU default
(`io_a=16`, `poll_a=poll_w`, `qs_a=64`), with the fallback and budget gate as
above; polled archive keeps its poll queue; irdma limits are `max_mr=16383`,
`max_qp=2044`, with `R_mr=0`, `R_qp=1` leaving 2043 usable QPs.

* **Poll 0:** current five controllers: per `(4+0+1)*128=640` MR, 5 QP; total
  3200 MR, 25 QP, 25 connected queues (20 I/O + 5 admin). Extra current
  reserve at write geometry: 3200 MR, 25 QP. Archive `io_a=16`: per
  `(16+0+1)*64=1088` MR, 17 QP; five controllers total 5440 MR, 85 QP, 85
  connected queues (80 I/O + 5 admin). Reconnect reserve (the larger of write
  `4/0/128` and archive `16/0/64`): 1088 MR, 17 QP. **Totals: 12928 MR <=
  16383 (3455 spare), 152 QP <= 2043 (1891 spare)**; 10 connected controllers;
  **110 connected queues** (100 I/O + 10 admin, 0 poll) versus 16 CPUs. CPUs
  are a soft preference, so 110 queues is allowed.
* **Poll 1:** current five: per `(4+1+1)*128=768` MR, 6 QP; total 3840 MR, 30
  QP, 30 connected queues (20 I/O + 5 poll + 5 admin). Extra current reserve:
  3840 MR, 30 QP. With `io_a=16, poll=1` the total would be 14592 MR, which
  fits but leaves each writer 2 subsystems, below 3, where 8 queues leave 3.
  So the plan is `io_a=8, poll=1`: per `(8+1+1)*64=640` MR, 10 QP; five
  controllers total 3200 MR, 50 QP, 50 connected queues (40 I/O + 5 poll + 5
  admin). Reconnect reserve (the larger of write `4/1/128` and archive
  `8/1/64`): 768 MR, 10 QP. **Totals: 11648 MR <= 16383 (4735 spare), 120 QP
  <= 2043 (1923 spare)**; 10 connected controllers; **80 connected queues**
  (60 I/O + 10 poll + 10 admin). Ten poll queues are kept, and poll placement
  is verified in qualification; total queues above 16 CPUs is allowed.
* Under a tight budget, the plan shrinks only as far as needed. For poll 0,
  below 12928 MR or 152 QP it is the `8 x 64` plan (9920 MR, 104 QP). A further
  shortage of MRs takes archive depth: `8 x 32` uses 8480 MR and 104 QP. Then
  the gate takes archive queues at depth 32 (`7 x 32`: 8320 MR, 98 QP; `1 x
  32`: 7360 MR, 65 QP), then depth 16 (`1 x 16`: 7200 MR, 65 QP), then queues
  of the current controllers. If the smallest geometry does not fit, the open fails
  fast typed instead of filling MR. A kill-one-archive-controller-under-load
  test verifies reconnect for both poll0 and poll1 with no typed budget error
  and no kernel `ENOMEM`.

## 5. Archive retirement, status, and detach

Retiring an archived file revokes its namespace from the archive; NSIDs are
never reused and no new namespace is allocated. Current-generation file
retirement remains today's mechanism.

Archive retirement preserves durable-root-before-revoke ordering and bounded
detach:

```text
RetireArchiveFiles { epoch, request_id, victims, proofs }
-> RetireArchiveFilesAccepted { request_id, pending_ids,
                                state: PendingDetach | RetirePending,
                                durable_root }
LiveArchiveRetirementStatus { epoch, include_carryover,
                              after_status_revision, after_retired, limit }
-> { status_revision,
     retired: Vec<{ generation, file_index, nsid,
                    state: Retiring | Removed }>,
     shards, next_status, next_retired, archive_map_revision }
AckArchiveRetirement { epoch, request_id, identities, map_revision }
-> ArchiveRetirementAcked { request_id, identities }
DeleteArchiveShard { epoch, shard, request_id }
-> ArchiveShardDeleted { shard, request_id }
```

1. **Proofs and durable root first:** the coordinator sends
   `RetireArchiveFiles { epoch, request_id, victims, proofs }` with the
   existing watermarks, adopted-cut and witness proofs. The owner validates
   eligibility and proofs, then durably persists the retirement root or
   tombstone and `cleanup_pending` keyed by `request_id` **before any
   namespace revoke, disable or unlink**. It immediately write-protects or
   seals the victim namespace (archived namespaces are already read-only) and
   returns `RetireArchiveFilesAccepted { request_id, pending_ids, state:
   PendingDetach }`. A valid request returns accepted/pending, not completion.
   If root persistence succeeds and a later step or reply fails, the owner
   returns `RetirePending { request_id, pending_ids, state, durable_root:
   true }`, and every `LiveArchiveRetirementStatus { include_carryover: true }`
   includes the request. A lost accepted reply is recovered by polling status,
   so a durable root is never stranded.
2. **Poll and detach all holders:** the coordinator polls
   `LiveArchiveRetirementStatus`. For `PendingDetach`, it marks the entry
   `Retiring` or tombstoned, refuses new archive grants, and uses the
   archive-wide per-file detach registry. Every holder of an archive namespace
   handle or slot registers `(epoch, archive_shard, generation, file,
   holder_kind, lane_id, lease_generation)` — read lanes, cached shared-lease
   namespace handles, and maintenance clients. A bounded `RetireNamespace`
   barrier drains or cancels victim flights, closes and drops handles and ring
   slots, and waits for bounded acknowledgements. The coordinator sends
   `AckArchiveRetirement { epoch, request_id, identities, map_revision }` only
   after every holder detached and the status map entry is tombstoned. No
   controller is disconnected; other namespaces on the archive shard continue.
3. **Owner revoke and cleanup:** after acknowledgement, the owner
   disables/drains and removes only that namespace from the archive shard,
   verifies pins are zero (`Busy` defers and retries while the durable root
   remains), records namespace removal durably, clears `cleanup_pending`,
   and existing cleanup unlinks the file and records `CleanupDone`
   idempotently. If the shard's live count reaches zero, §3 shard teardown
   applies. The coordinator polls until `CleanupDone`.
4. **Coordinator restart with live owner:** the new coordinator `E+1` fences,
   builds its archive and sweeps old subsystems. Owner durable roots,
   tombstones and `cleanup_pending` persist. The new coordinator reads pending
   identifiers from `LiveArchiveRetirementStatus { include_carryover: true }`,
   has no old lane handles in the fresh incarnation, tombstones them, and
   sends `AckArchiveRetirement`; the owner completes removal and cleanup (or
   has already done so). If no coordinator is present, the owner's
   `cleanup_pending` task completes cleanup once namespace removal is durable,
   and the next coordinator polls `CleanupDone`. Crash tests cover coordinator
   and owner restart at every cut and concurrent admitted victim read versus
   retirement.
5. **Post-restart stale requests:** after an owner restart, a stale
   `AckArchiveRetirement` or `RetireArchiveFiles` for an identity that the
   owner already cleaned up returns a typed `NotFound` error. `NotFound` means
   the owner has no archive state left for that identity; the coordinator
   treats it as already retired and continues its trim. It is not a fatal
   error and does not require a retry.
6. **Revision-based wait:** the coordinator must not spin-poll retirement
   status. It sends `WaitLiveArchiveRetirementStatus { epoch,
   include_carryover, after_status_revision, after_retired, limit,
   wait_after_revision, max_wait_ms }` with the last status revision it saw.
   The owner replies immediately when `status_revision > wait_after_revision`;
   otherwise it parks the request without holding a control FIFO slot and
   replies when the revision moves past `wait_after_revision` or at the
   deadline (`max_wait_ms`, capped at 5 s) with the current status. The
   coordinator re-issues the wait with the new revision.

Owner lifecycle serialization holds the lifecycle gate; the inventory mutex is
released across configfs I/O. The open archive snapshot is immutable, while
retirement tombstones and shard states are overlaid from polled
`LiveArchiveStatus`. The detach registry uses a brief table mutex never held
across lane waits or I/O; lock order is control-session, archive map, registry;
no pool state lock is held across connect or delete. Rust references used:
`rustguides/effective-rust.md` Item 17 (`#014caf`, deadlock and shared-state
ownership) and `rustguides/asynchronous-programming-in-rust.md` (`#19bf31`,
do not hold a blocking lock across a suspension or blocking boundary).

## 6. Re-export cost, paging, and pins

Archive build is metadata/configfs work, not WAL payload copy. For each
archived file the owner pins and validates inode and marker, creates a
read-only namespace, writes path, UUID and buffered-I/O attributes, enables
it, batches write-protection commissioning through one private controller,
individually verifies read-only by readback, and links the shard public once.
Cost scales with archived live files and shards at open, not with WAL bytes or
historical retired files.

* `LiveArchiveMapPage` pages the snapshot with
  `limit <= min(256, page_capacity(max_frame_bytes))`; a frame too small for
  one entry is a typed refusal. A small-frame test (e.g. 1024) pages a
  >1024-file snapshot.
* Each archive namespace retains its user-space file pin until that namespace
  is revoked: the pin preserves the exact inode identity across retirement
  checks and shutdown. The pin table is bounded by the archive's live
  namespaces (<=1024 per shard, <= `A_owner * 1024` per owner) and is included
  in the owner memory budget; the debug/text pins are not duplicated or
  retained by the coordinator.
* An archive namespace may share a backing file with an old read-only export
  while the old subsystem is being disabled. Archive and current-generation
  exports use distinct binding UUIDs and subsystem NQNs; revoking an old
  export removes only its own namespace, export entry and pin. The archive
  namespace, export entry and pin remain intact, and its subsystem is kept by
  the old-subsystem sweep.
* Open-time archive build, readback, and map paging are measured versus
  archived file count, generation count, and shard count, including >1024 and
  small frames.

W1 paper geometry has fragment 1,073,737,728 bytes and WAL file
10,737,377,280 bytes (~10 GiB). A 360 GB dataset over five owners is about
72 GB/owner, or 7–8 fill files; 20 small generations add a few trimmed files.
Archived live files per owner remain well below 1024 unless a workload
retains more than 1024 files, in which case `ceil(F/1024)` archive controllers
are bounded and tested.

## 7. Current generation unchanged

The current generation's subsystems/shards, lease/prelease/adopt paths, late
serving namespace creation, late seal in place, write geometry, and
current-generation read path retain today's mechanisms and protocol. This
design only adds read-only archive export of older sealed files at open and
old-subsystem disable after the archive is verified. It does not add a lease
or adopt request token, dynamic archive shards, namespace-less connects, or
archive hot-add. Files sealed during `E` remain in the current subsystem and
move into the next open's archive.

## 8. Mechanisms removed, added, and changed

Removed: per-generation old-subsystem read connects for old sealed files and
their per-generation pool entries; the share-based geometry heuristic
(`GenerationGeometryPolicy` / `non_serving_read`); per-generation controller
multiplication for archive data; retirement controller eviction for archived
files, replaced by archive namespace revoke/detach and optional empty archive
shard teardown.

Added or changed: same-package `PROTOCOL` bump for the archive open reply;
write-protect in `FenceTo(E)`; archive name/ownership prefix and reconcile;
`OpenLiveArchive`, paged `LiveArchiveMapPage`, `ArchiveEntry`,
`ArchiveShardMeta`; private archive build with read-only readback; old
subsystem disable after archive verification and the single `ArchiveReady`
barrier; uniform archive read geometry in shard metadata; archive retirement
proof/root/detach/status; archive shard teardown after controller disconnect;
target RDMA measurement fixture; archive paging and re-export cost tests.

## 9. Alternatives considered

### Full design B: mutable shared-controller shards

Full design B put all namespaces of an owner's incarnation on shared
controllers and added or removed namespaces on those live controllers during
the incarnation. Adding or removing a namespace on a live shared controller
requires new lease, adoption and teardown protocol on the write path:
namespace removal must fence every in-flight write and read holder before the
owner revokes it; adoption must not acknowledge a lease before the next
namespace is connected; and a controller that loses its last namespace needs
coordinator-driven teardown and restart carryover. The protocol surface and
failure states are much larger than the controller bound justifies. This
design was therefore not chosen.

### Stable sealed-history subsystem

A long-lived read-only history subsystem plus one serving subsystem per
incarnation avoids re-export at open, but keeps a history controller alive
across incarnations and needs lifecycle and revocation rules for it. The
archive rebuild at open instead gives a bounded, immutable read path with one
archive controller set per live archived file set and the unchanged current
write path.

## 10. Tests

* **Archive build/open:** every older-generation sealed live file is
  re-exported read-only, write-protected, individually verified read-only,
  and present in the archive snapshot; retired/tombstoned/cleanup-pending and
  absent files are excluded; sealed markers are validated; writes to
  re-exported files fail; old keys read correctly through the archive
  map/NQN/NSID; multiple generations and a late-sealed previous-generation file
  are archived.
* **Archive immutability and next open:** files sealed during `E` remain in
  the current subsystem; no archive namespace is added during `E`; `E+1`
  archives them; the snapshot revision is stable within `E`; >1024 archived
  files use multiple archive shards and a paged map (`max_frame_bytes=1024`).
* **Fencing, order, and crash cuts:** `FenceTo(E)` write-protects old
  writable namespaces before report or archive decisions; an old attached
  controller cannot write during the archive-build to old-disable window; old
  current and archive subsystems are disabled before `ArchiveReady`; crashes
  before/after archive namespace create, enable, readback, public link, old
  disable, and ready reply recover; coordinator-only crash before ready
  publishes no map/connection; owner restart reconcile removes partial
  archives; no writable old link remains.
* **Controller count and bounds:** `A_owner=ceil(F_archive/1024)`,
  `C_owner=C_current_owner+1+A_owner`, `C_total=sum`; controller count is
  independent of history (20+ old generations with few live files equals one
  generation); MR/QP is the only hard open gate; CPU queue count is a soft
  preference and totals above CPU count are accepted; poll queues are kept
  and their placement is verified; one extra current shard per owner is
  reserved at write geometry in MR/QP only; >1024 current files created after
  archive open use the reserved extra shard and fit; >2048 current files per
  owner fails fast typed at the lease and before background preallocation or
  publication, leaving no third subsystem/controller or orphan WAL/grant; the
  smallest sweep-passing `io_a` is chosen without filling MR; the reconnect
  reserve covers the largest geometry.
* **Reconnect under load:** kill one archive controller while reads are in
  flight for both poll0 and poll1; reconnect succeeds with no typed budget
  error and no kernel `ENOMEM`; other controllers continue serving.
* **Archive retirement:** proof validation; durable root before revoke;
  accepted/pending/`RetirePending` status and lost-reply recovery; status
  carryover and re-paging after coordinator restart; registry detaches all
  read lanes and cached shared-lease handles; a concurrent admitted victim
  read fails typed while other archive namespaces continue; no NSID reuse;
  last namespace retired tears down the archive shard controller-first then
  owner delete, with idempotent crash cuts; owner restart resumes
  `finish_active_retirement`/cleanup.
* **Protocol and package:** strict preface rejects an old `PROTOCOL` peer
  before any Status, request, manifest, or configfs mutation; fresh-start
  reconcile owns the archive prefix and refuses foreign objects; `SessionProbe`
  is accepted under the new protocol.
* **Target RDMA measurement:** the checked-in `TargetQueueAccounting` fixture
  covers current write geometries `4/0/128` and `4/1/128` and archive read
  geometries with extrapolation tests; owner validation uses recorded
  constants; real-RDMA qualification verifies target MR/QP consumption and
  sysfs `queue_count=io+poll+1`, `sqsize`, and geometry checks; TCP-only tests
  do not substitute.
* **Clean close:** a failed writer drain tears down healthy idle controllers;
  the failure latch joins workers and closes storage; stale adopt intents are
  bounded; no `process::exit` occurs before cleanup.

Desktop measurement after approval: W1-like read and write sweeps c1–c256
with fill plus 20+ generations, base versus PR head, same read lanes and
queue size; record ops/s, archive open/readback time, controller count,
`queue_count`/`nr_io_queues` per NQN, target/coordinator RDMA limits, and
measured target MR/QP; require no regression and controller count independent
of history. Use the real-kernel privileged nsenter harness; local-file
fixtures are not accepted for queue-depth or bound claims.
