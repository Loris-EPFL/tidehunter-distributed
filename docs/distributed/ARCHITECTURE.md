# Distributed Tidehunter architecture: leased NVMe-oF only

This is the single current description of the distributed design. All earlier
designs (owner-RPC payload path, Reserved writes, sealed images, SPDK,
`kernel_direct`, OnDisk/MemoryOnly receipt history, EFA/EFA-direct, per-cell
index, the Exact coordinator index) are removed; the first group survives at
tag `archive/multi-design-*`. Sections 1, 4, 5, 6, 7, 8, 10 and 12 describe the
native-index hybrid and cite files, not line numbers; other anchors may lag.

## 1. Roles

| Role | Holds | Anchor |
|---|---|---|
| Coordinator | The native index stack: `LargeTable`, `IndexFlusher`, the local index WAL, the control region and snapshots, over version-carrying positions | `tidehunter/src/distributed/hybrid/` |
| Owner | One Value WAL per partition | `tidehunter/src/distributed/storage.rs` (`PartitionLog`) |

An owner process serves exactly one database: one partition, one shape, one
live-target subsystem. The owner host can serve several databases
(`tcp/host.rs` `OwnerHost`, `max_databases`, default 16), each under
`<root>/db-<32 hex>/` with its own NQN that names the database id.

Writes go as whole frames over a leased NVMe-oF kernel target
(`nvmeof/live_target.rs`: file-backed nvmet namespaces, `buffered_io=1`) with
`per_owner` live exports (`tcp/live_client.rs`). Control and metadata RPCs
run over TCP/mTLS or OFI verbs. History is WAL replay only.

## 2. Write path

Sequence: admission and grouping (`remote_db/write_core/{sequencer,owner_queue,write}.rs`)
→ lease of a live extent (`tcp/live_client.rs`) → whole-frame write over the
leased NVMe-oF extent (`write_core/worker.rs`) → owner page-cache publication
→ logical version (`write_core/publisher.rs`). A group is the completeness
boundary; one group holds whole batches with independent inner CRC frames.

Every write call is a new write. The coordinator keeps no caller operation id,
no registry of writes in flight and no window of published writes, as
single-node (`db.rs` `do_write_batch`). The 16-byte id field of a batch header
holds `(epoch, sequence)` of its version (`types.rs` `BatchId::of_version`). A
write whose outcome is unknown at its deadline returns an error with its
version and may still be published. A repeat of the call is a second write with
a later version.

Backpressure: bounded pending batches/bytes (`RemoteDatabaseConfig`:
`max_pending_batches`, `max_pending_bytes`, `owner_append_occupancy`,
`coordinator_lease_ms`); the drain is the ack barrier. Foreground writes take the shared write gate only.
Pruning never takes it (section 8).

`RemoteDatabaseConfig` (`remote_db.rs`) is `deny_unknown_fields`. A key of a
removed setting (for example `history_persistence`, `checkpoint_mode`,
`replay_limits`, `max_index_bytes`, `scan_prefetch_pages`, `index_shards` or
`compactor_cadence`) fails the parse. A manifest of a removed mode fails the
open with a named legacy-mode error (`unsupported legacy distributed mode
<name>: use archive/multi-design`). The authority manifest is format 10. The
open refuses the formats 5 to 9 by name before any fence: format 5 is the
per-cell mode, and the formats 6 to 9 are the Exact index. Formats below 5 and
above 10 get the generic refusal with the format number. The open never
rewrites a refused manifest. A database that the archive branch created stays
on that branch. Open it there. The index settings are the `index` field
(`HybridIndexConfig`). Sui fills it from its native configuration
(`RemoteDatabaseConfig::with_native_index`).

`relocation_stripe_bytes` sizes relocation stripes in both modes. The
single-node run strides one WAL; the hybrid run shares one stripe, a total byte
count rounded down to whole owner WAL files and at least one file, across its
owner streams in `(fencing generation, partition)` order. It never compares
offsets of different streams. Each stripe stores its covering snapshot, adopts
its callback starts and retires its files before the next stripe copies. As
native's gc, retirement deletes what it can and the run goes on: a file it
cannot delete yet (Busy, a pin, a seal in progress, an unstable inventory page)
is taken by a later retirement (the next stripe, the next pass, the snapshot
cadence every 60 s, close and open). Until then it stays on disk beside the
copies. A crash between stripes keeps the completed stripes stored and retired.
`commit_pool_size` sizes the native
value-batch commit pool, while the hybrid's value-commit parallelism is one
worker per owner, so the coordinator sets it to 0 in `to_native_config`.

### One path per WAL subsystem

Rule for every coordinator host:

- Set `nvme_core.multipath=N`, or make sure that only the coordinator connects
  to the WAL subsystems.
- Do not connect to a WAL subsystem by hand (this includes autoconnect and
  `nvme-stas`), and do not reset one of its controllers.

The kernel can send an in-flight write again and report success. The
coordinator then sees no error and does not fail-stop:

- With multipath, a failed write moves to another controller of the same
  subsystem, whatever its host NQN.
- A controller reset sends the in-flight writes again on the new connection,
  with or without multipath.

The target can still execute the first copy later. The packed layout writes a
page again as frames are added, and the extent tail marker can share that page,
so a late copy can remove confirmed frames. A block frame is written once, so
its late copy is identical.

The coordinator does not make a second controller itself: one pool per database
holds one controller per NQN, and before a connect it removes every controller
it recorded for that NQN, also one still being deleted.

## 3. Acknowledgement contract

Distributed Tidehunter has one acknowledgement contract: native Tidehunter
(`durability/{mod,native}.rs`, `DURABILITY_TIERS.md`). An owner acknowledges a
batch when its contiguous **appended** frontier covers the batch (page cache).
No fsync wait is part of acknowledgement; background fsync follows the native
cadence and explicit flush is a separate barrier. The `synchronous` tier was
removed. A config with `durability.tier`, or with `live_nvme.leased_durability`
set to anything but `native`, is refused at parse with a removal message. The
distributed backend refuses the Sui setting `TH_SYNC_WRITES=true`:
`set_native_durable(true)` panics with a named message. `false`, the default, is
accepted.

## 4. Read path

The coordinator resolves a key through the native index to a position.
`VersionPosition` encodes to 28 bytes, occupies 32 bytes in memory, and is
40 bytes when tagged with the entry kind: batch version, operation index,
member CRC-32 and the physical address of the member frame
(`hybrid/position.rs`). Order and equality
of positions use the logical part only; every compare-and-swap uses the
physical part. When the keyspace sets `value_cache_size`, the index answers
from the native per-cell value LRU instead of a position, and a resident answer
costs no owner request. Publication fills that LRU with the value the batch
wrote, so the first read of a hot key after its write costs no owner request. A
live read that fetched a member from its owner refills the LRU, but only while
the position the fetch resolved is still the key's latest: a remote fetch can
outlive a publication that supersedes it, and the cut check serves a resident
entry on the premise that it holds the latest value. A remove pops it and a
dropped cell clears it.

Every read is cut-checked: it samples a cut (the live cut is the unbounded
inserted set, see below) and the index answers the position as of that
cut. A loaded cell's LRU is consulted only when the key's as-of position is
also its latest, so a read never returns a value a later cut has not published
yet. A clean `Unloaded` cell serves its resident value when the cut covers the
cell's flushed prefix (its frontier is at or below the cut): this is native
`Db::get`'s LRU-before-index answer for a cell a flush unloaded, with the same
position guard for a cut below the flushed prefix. A
Sui batch read resolves every key at
one sampled cut with the same lookup, serves a resident value inline, and
fetches all misses in one batched owner read per owner while the wave's blocks
fit the read byte gate (see `distributed-read-tuning.md`); a wave above it, or
one that finds no shared ring free, is split, so one call can issue several
owner reads per owner. A retired member is retried per slot through the scalar path,
which re-resolves its key exactly once,
as native `Db::multi_get`'s per-key `Db::get` does. A keyspace whose index key is
a reduction of the full key (`KeyIndexing::Reduction`, Sui's digest keyspaces)
takes the same batched read: the batch returns each member's own key, a slot
whose member names another full key with the same reduction answers absent, and
the page still costs one owner read per owner under the same byte-credit
condition. A keyspace with a relocation
filter drops the resident values of filtered keys with their index rows. A
latched read consults the LRU
only when the key is unchanged since its cut, and never refills it (native
`DbCheckpoint::get`). A live iterator consults it as native `Db::next_entry`
does; a latched iterator does not. Otherwise the value
reader (`hybrid/read.rs`) checks the coordinator value cache
(`remote_db/read_cache.rs`). On a miss it
fetches the member frame and nothing else. The fetch runs on the calling
thread's private ring from a bounded pool (`remote_db/pending_read/direct.rs`)
and resolves the member through an immutable snapshot of the owner's grants.
One control actor per owner opens the verified namespace, pins the file and
publishes the snapshot; the calling thread issues the aligned block reads
through the buffered live kernel target. The reader checks the CRC-32, decodes
the native entry and caches the value bytes. The current extent and historical
sealed WAL files read the same way, through grants and pins with revoke/drain
(`nvmeof/live_namespace.rs`, `tcp/live_read.rs`).

The owner keys a grant by the position's address. A read that finds its file
retired re-resolves once through the index. A second failure returns the typed
error "value evicted during read". A read larger than the pending byte credit
is split at member boundaries and preserves input order. Scans are native live
iterators over the index.

A key length or shape that the store cannot hold returns `Ok(None)`, as native
does: there is no read-side key-length rule, and the hybrid read path adds
none. Empty keys stay legal on hashed and variable-length keyspaces. The
parity row "zero-length and malformed-key reads" records the evidence.

### 4.1 Live visibility

The engine has one live visibility, the contract of single-host Tidehunter
(`db.rs` `do_write_batch`: one `Transaction` per batch, committed once). A
configuration that names `visibility` fails to parse.

| Property | Guarantee |
|---|---|
| A returned put | Its own batch is inserted |
| Live read cut | All inserted entries (`HybridTable::live_cut`, a maximum epoch and sequence) |
| Batch visibility for live readers | One `Transaction` commit marks every member committed. Every read of a key after commit returns sees its committed member or a newer value, and once one member is seen every later read sees each member or a newer value; a promotion scan is not a snapshot across keys, as single-node |
| Writes of one key | Apply in any order; the index keeps the highest `(epoch, sequence, operation_index)` live and stores a lower one behind it, so a live read of a key never goes back to an older version |
| Order between concurrent batches | Any order, also for batches that share a key |
| Snapshot, held checkpoint, iterator at a held cut, relocation, `DropCells`, durable cut, recovery | Global published floor |
| Sui `Db::checkpoint()` | Drains, then pins (as `RemoteDatabase::checkpoint`) |
| Acknowledgement waits for another owner or batch | No: the slot outcome is installed after its own insert |

Two behaviours follow, both as single-node. A live reader can see a newer
batch's value of a shared key before an older, overlapping batch's other keys.
A confirmed overwrite can also be lost: a coordinator crash alone, or the
fail-stop of one owner (a failed owner write fail-stops the database with no
crash), drops every later confirmed write above the first write that never
landed in its owner's log, now also a later write of the same key. Recovery
keeps exactly the version-order prefix below that hole, so the key returns to
its value before the older write. The older write can still be queued, so this
window is longer than single-node's, which is one half-copied frame.

There is no table-wide insert gate or fence. A multi-mutation batch stages
every member in its cell's `PendingTable` under one `LargeTable` row lock per
`(keyspace, mutex)` group, then commits every member with one
`Transaction::commit`; a single-mutation batch calls `LargeTable::insert` or
`remove` directly. A live point read promotes committed pending entries under
the cell's row lock. A promotion scan checks each staged entry's commit flag,
so a scan that races `Transaction::commit` can promote one member and leave
another pending; a scan is not a snapshot across keys, as in single-node. An
uncommitted or reverted entry stays invisible. After `Transaction::commit`
returns, every later read of a key promotes and sees its committed member;
once a reader has seen one member of a committed batch, every later read sees
each member or a newer value, and a member left pending by a racing pass is
promoted by a later pass. Parallel harvesters publish batches concurrently, and only
groups on the same mutex shard contend on a row lock. Lock order is row locks
only (the promotion queue lock is never held with a row lock); flush, promotion,
relocation and replay take row locks without any insert gate, so no cycle can
form.

Native visibility makes a live reader observe a batch before the global
published floor covers it, and an acknowledgement return before the floor
covers it. The durable cut, the stored control region and recovery are
unchanged: recovery keeps a prefix of the version order, and the set of batches
that can be visible and then lost is the same set, only visible for longer. A
live iterator (`sui/iter.rs` `live_iterator`, `cut: None`) walks the same
pending-entry index: an uncommitted batch's members stay invisible until its
`Transaction::commit`, then each committed member is visible when its cell is
scanned, cell by cell (there is no cross-cell snapshot for iterators). A held
checkpoint never covers an in-progress batch, because the published floor
advances only after the insert.

## 5. Recovery

Recovery is native recovery over a remote value WAL. The coordinator loads the
control region (version 7; an older hybrid region or native version 3 fails
with a named error and must be loaded again into a new directory). The region
names, per owner stream, the byte offset where replay starts, the stored cut
and `stored_head`. The coordinator then reads each owner stream
(`hybrid/replay.rs`), merges the streams in batch-version order and hands
whole batches to the index. A batch at or below a stored position applies
again with no change (idempotent by version). Replay has no length limit, as
in native: the suffix is bounded only by the snapshot cadence
(`snapshot_written_bytes`, 8 GiB in Sui). While a relocation pass
runs, its copy bytes do not trigger the byte cadence; only the timed root runs,
as in native.

Recovery is native Tidehunter's rule: every CRC-valid frame from the
replay-from position up to the first missing or invalid frame is recovered, so
an uncertain write whose reply was lost is recovered. The `committed_witness`
recovery contract was removed from the main line (the design record is on
`feat/nvmeof-extras`): a config document that names `recovery` fails at parse,
and an authority directory that holds a commit ledger is refused at open.
Across owners and epochs recovery is a strict prefix of the coordinator
version order: it stops at the first missing batch, keeps the exact prefix
before it and reports the end of every recovered epoch. If a retained epoch
ends below its recorded end, every newer epoch is rejected and recorded at its
start in the same record. A stored index whose `stored_head` is above the
recovered state cut is refused with a named error before serving or writing a
record.

The stored region names one row per serving stream and one row per retained
older generation (`hybrid/region.rs` `older_replay_from`). An older row is the
stream end as soon as the stored cut epoch is above that generation. Before
that, the row keeps its stored value and the counter
`older_rows_without_end` increments. The cut crosses the start of the next
generation only after the replay-dirty cells flush. That delay is the native
stale-cell lag (7.5 GiB in Sui).

Native-tier recovery is `DurablePrefix` with a strict global prefix
(`remote_db/durable_cut.rs`, format-3 `durable-cut.v1` record holding only
`format`, `database` and `truncations`). Recovery starts at the loaded region
cut, keeps each epoch's contiguous surviving prefix and rejects every batch
above the first missing batch. A previously recorded `{epoch, next}` rejects
every batch at or above `next`. When a retained epoch ends below its recorded
end, every newer epoch is rejected and every existing newer truncation is
lowered to its start in one record before the new epoch activates. `finish`
writes one entry for every served retained epoch and every epoch seen or
stopped globally. No periodic persisted live cut exists; the serving actor
keeps its cut in memory. Format 2 (and any other format) is refused with a
named error and no migration. Every current owner acknowledges at the native
tier and is tracked. A stored region names only positions that are owner-synced;
`stored_head` proves the stored index against the recovered cut. Owner recovery
(`storage/wal_replay.rs`) validates everything inside the persisted root. It
adopts complete valid frames beyond the root across skip markers. It stops at
the first invalid frame and discards the tail after it, as native WAL replay
does (owner decision, 2026-11-20). The owner's recent-receipt window
(`storage/history.rs`) is never persisted and is empty after a restart.

| Owner event | Result | Operator action |
|---|---|---|
| A passed WAL file is not yet sealable | Not an error. The file waits for the next background seal kick. | None. |
| The `fdatasync` of a passed file, or the directory sync, fails | The owner stream is poisoned (`StorageError::Io`). No seal is committed and the root is unchanged. A retry could certify bytes that the kernel dropped. | Restart the owner. The open re-reads the previous root. A clean `seal_ready_files` then seals the file. A sync that keeps failing means a failing device: replace it. |
| The seal install fails, or a reopen finds that the sealed inventory no longer matches the surviving frames | The owner stream is poisoned (`StorageError::Io`). The next open reserves a new fencing generation. The files of the poisoned generation retire through the sealed-stream path (`storage/file_retirement.rs` `retire_sealed_stream_files`) after the recovery of the new generation covers them. | Restart the owner. Check the device before the new generation takes writes. |

An owner seals a passed file only after an `fdatasync` of the file and a
directory sync. It then installs the seal and `synced_end >= end` in one root
write.

## 6. Control plane

Transports: `Tcp` (mTLS), `TcpTrusted` (loopback tests and local benchmarks)
and OFI verbs control (`remote_db/transports.rs` `connect`, `tcp.rs`).
The protocol version is 47 (`PROTOCOL` in `tcp.rs`). Every request and
response variant has an explicit documented wire tag. `tcp/wire_tag_tests.rs`
freezes the tags.

Protocol history:

- 29: removed the owner-RPC payload path.
- 30: added unlimited fencing generations (L1).
- 31: file inventory.
- 32: retirement proofs.
- 33: logical relocation pages.
- 34: L2 provision and drop.
- 35: keyed `ResolveLiveRecords` by the member address. Added `durable_end` to
  the inventory sweep.
- 36: exports live as long as their files; removed the export pins.
- 37: added `RenewCoordinatorLease` and its granted-duration reply.
- 38 to 45: see the `PROTOCOL` comment in `tcp.rs`.
- 46: a fresh write may go to a second owner; an owner accepts any batch of its
  database and epoch.
- 47: the live adoption proof is a running CRC-32 (`u32`) over each batch's
  version, address and member-frame CRC. It replaces a BLAKE2b digest.

**No downgrade.** An older binary must not open a database that protocol 46
wrote. A batch can sit on an owner its operation id does not hash to. An older
owner reads that frame as invalid, and its restart drops it and every later
frame above the synced root: confirmed writes are lost.

The remaining request classes are: control, live lease/grant/pin, lifecycle,
durable progress, file inventory, relocation and host provision/drop.

`ResolveLiveRecords` is keyed by address alone. The owner checks that each
address names a range inside a live file of its own partition. The address has
a partition, a generation, an offset inside one file and a length of at least
the CRC header. The owner pins that range. The owner does not check member
boundaries. It does not check that the range holds the batch the caller
expects. The coordinator holds that expectation. It verifies the member CRC-32
from the index position. A relocated position keeps its logical epoch. It
names the generation that now holds its bytes. The generation is never
inferred from the epoch. A retired range answers `NotFound`.

A control request has one deadline: the data timeout, or at least
`LIFECYCLE_TIMEOUT` (34.5 s) for a lifecycle request (`tcp.rs`
`Request::timeout`). A session setup, connect and handshake together, ends at
the deadline of its caller. No retry renews a deadline: a stalled owner gives
the caller an error at that time. The client sends `Fence`, `Seal`,
`OpenLiveExports` and `Status` once per call. A write resume ends its wait for a
recovered prelease at the resume bound.

### Coordinator lease: one writer across machines

The distributed form of single Tidehunter's database lock. An owner grants a
time-bounded right to write the fenced authority epoch to one holder
(`RenewCoordinatorLease`, protocol 37; `tcp/coordinator_lease.rs`). The reactor
answers a renewal inline, ahead of the control queue, so an exclusive fence,
seal or trim cannot delay it. The coordinator holds one dedicated renewal
session per owner (`remote_db/coordinator_lease.rs`) and renews at a fifth of
the granted duration; every write worker checks its owner's validity stamp
before it submits a frame, so no lease work runs on the submission path. The
owner write-protects the epoch's files still in use once a grant passes its
expiry plus a one-second margin. A lapse on any owner is fail-stop for the database: later
writes fail and the application reopens. A failure of one owner therefore
stops the database, exactly as a disk failure stops single Tidehunter. There is
no degraded mode.

## 7. Lifecycle

- **Fencing generations (L1):** allocated from `next_generation` in the
  authority manifest and never reused. An older generation leaves the manifest
  once it is retired and unpinned (`remote_db/fencing_generations.rs`,
  `tcp/inventory.rs`; no `max_epochs` limit).
- **Owner inventory:** partition high-water, generation seals and file
  inventory pages (`tcp/inventory.rs`).
- **Drain at fence and seal:** after write protection the owner disables and
  enables each namespace still in use of the epoch it seals, so every command
  the target had admitted ends before the recovery scan. A host still attached to that
  subsystem may see the block device removed and added again. The new
  coordinator opens no namespace before every owner answered the fence: only
  then does it build the archive exports (new NQNs), replay and attach its read
  files. A drain waits for the writes the target admitted. For a lost host that
  sends nothing, the target ends that wait at keep-alive expiry, at most twice
  the 5 s keep-alive. No such bound holds while the host's keep-alives continue
  and one I/O queue stalls, while a write is blocked on the owner's disk, or for
  a controller whose keep-alive was raised to 60..=255 s for its delete. The
  fence request waits `LIFECYCLE_TIMEOUT` (34.5 s); a timeout does not stop the
  drain, the owner goes on with the fence. Only files still in
  use are write-protected and drained, so this cost does not grow with the data
  written. The allocator has passed every other file: it only gets its sealed
  marker (markers are synced side by side, then their directory once), and its
  export stays writable until the archive open of the new coordinator removes
  its port links, before `ArchiveReady`. A coordinator that was fenced without
  knowing it cannot harm
  such a file: its extents there are closed and the files it could still write
  are protected and drained. It gets no new extent: after a fence its control
  requests fail the epoch check, and after a lease lapse, in the same epoch, it
  stops itself, because every resume step checks the lease again.
- **Archive open:** the owner exports every retained sealed file under new NQNs,
  up to 1024 per shard, and links each shard once. It does not write-protect
  them: single-node does not protect its old WAL files either, and the
  protection cost tens of milliseconds per file. The software guards stay: the
  coordinator opens a sealed file read-only and sets its host block device
  read-only (`BLKROSET`), each file has its sealed marker, so no later export
  of it is writable, and the old epoch's requests fail the epoch check. The old
  epoch's subsystems lose their port links before `ArchiveReady`, at which the
  target deletes their controllers (`nvmet_port_del_ctrls`); a background
  thread then disables and removes their namespaces, 64 per hold of the
  lifecycle gate. A file that is deleted or exported again meanwhile is revoked
  first. The request waits `LIFECYCLE_TIMEOUT` plus 30 s per shard.
- **Export revoke/drain and retirement:** a live file retires only when it has
  no lease and no retained reference. The allocator must also be past the file
  (`storage/{file_seal,file_retirement,retired_files}.rs`).
- **Provision and drop (L2):** `ProvisionDatabase`/`DropDatabase` over
  authenticated control; the coordinator writes a durable drop intent, owners
  fence, revoke exports, drain readers, delete, then sync the directory
  (`tcp/host.rs`, `remote_db/authority_lifecycle.rs` and its `drop_tx`).

### Stream bound and the residual case

The control region names one stream per owner and served retained generation.
The bound is 65,536 streams (`hybrid/region.rs` `MAX_REGION_STREAMS`): `owners
x (served generations + 1)` must not exceed it. The bound is a failure
boundary, not a quota. Sizes: at 2 owners, 32,767 served generations; at 16
owners, 4,095. A reservation that never served (a failed open) holds no data,
gets no stream and does not count; the next open trims it.

The open runs these steps in this order:

1. Check the bound (`check_stream_bound`). The check counts the served
   generations of the manifest, not the seeded positions.
2. Reserve the new generation.
3. Run the fence sweep.
4. Seed the stream positions from the owner reports (`seed_positions`).
5. Trim the eligible generations.

The bound check runs before the fence sweep. The trim runs only at open, after
the reservation (`fencing_generations` `maintain`, one caller). No trim runs
while the database is open.

The fence sweep is the open step whose work is sized by an owner's WAL
geometry: each owner creates the new generation's first WAL file and maps its
first fragment. A stream the open itself created holds no stale byte, so its
first writer does not clear the fragment tail (`wal/mod.rs`
`into_writer_with_last_processed`). Only a writer that starts over bytes an
earlier open could have written clears above its start. Clearing a created
fragment costs one faulted and journaled page per 4 KiB, seconds at a 1 GiB
fragment, and it ran per owner inside one fencing request; that work, not the
request's own bookkeeping, is what the owner's lifecycle deadline must cover.

- An open at bound−1 reserves its generation and trims what is eligible.
- A coordinator that finds the database at the bound refuses the open with a
  typed error. The error names the owner count, the retained count and the
  stream bound. The manifest stays unchanged and no owner is fenced.
  There is no in-band recovery: a refused open runs no relocation and no trim.
  The open refuses even when some generations became eligible for trim after
  the last open, because the trim needs the new fenced generation.
- The warning is the gauge `retained_stream_pressure` (75 % of the bound), with
  `retained_streams`. At 75 % the open also queues a priority relocation. That
  pass retires old generations while the database still opens.
- Operator action: watch the gauge while the database still opens. If a
  database is found at the bound, the open stays refused until a separate
  offline fenced trim tool runs. That tool does not exist. It is built only if
  the gauge fires in a golden or qualification run. An online generation trim
  is a possible later design. After a relocation pass, a command to the
  durable-cut actor forgets one retired generation. It runs only while the
  pressure gauge is set. It is not scheduled. It is not proven safe next to
  readers, grants and the relocation worker.
  The owner trim holds the exclusive control-queue slot for its whole run, so
  every other queued control waits behind it. A coordinator lease renewal is
  exempt: the reactor answers it inline, ahead of the queue (protocol 37). An
  online trigger must not be enabled until the deletion runs off the control
  queue. Today the trim runs only at open, before any serving session.

## 8. Capacity

Relocation uses the native `WalBased` strategy (`RelocationStrategy` in
`tidehunter/src/relocation/mod.rs`). It walks the WAL in order from the oldest
position. It runs asynchronously on one background worker per database
(`sui/relocation.rs` `RemoteRelocator`, `Db::start_relocation` in `sui.rs`).
A pass has six steps:

1. Scan each owner stream and stop at the first `StopRelocation` decision.
2. A filtered keyspace (Sui's shape) copies nothing and drops every entry
   below its terminal, as native's cutoff does; every other keyspace copies
   each live value below its own stream's target to the current generation.
3. Wait until the owners made the copies durable.
4. Re-point each copied entry with a compare-and-swap on the exact old
   physical position.
5. Store a control region.
6. Retire the dead sealed files.

A pass that cannot prove a stored region at its cut retires nothing. A pass
takes no exclusive write gate. Foreground writes keep the shared gate.

Range drop is one singleton `DropCells` batch member (native tag 6,
`WAL_ENTRY_DROP_CELLS`, `tidehunter/src/db.rs`) under the shared gate
(`codec.rs`, `sui.rs` `drop_cells_in_range`). Crash proofs are in
`remote_db/{drop_cells_tests,drop_cells_crash}.rs`. The owner inventory
(`storage/file_inventory.rs`) reports logical length and allocated bytes per
file. It never deletes.

Gauges of the capacity path (exported by `sui.rs`, with `snapshot_latch_deferrals`):

- `retained_streams`: the number of owner streams in the table (section 7).
  `retained_stream_pressure`: 0 or 1. It is 1 from 75 % of the stream bound.
- `relocation_files_left`: files below an adopted start that the last
  retirement could not delete (a pin, a seal in progress, an unstable page).
  The next retirement takes them: a relocation stripe, the snapshot cadence,
  close or open. A relocation pass waits for its durable copies without a time
  bound; a shutdown or a failed owner ends it.
- `retirement_busy_replies`: retirement requests the owner answered `Busy`
  because another lifecycle operation held the gate. The coordinator retries.
- `deferred_retirements` (`PartitionStats` in `storage.rs`, summed over owners
  and exported through `storage_stats`): retirement finish
  passes deferred because the allocator had not passed a victim. A sealed
  victim is always past the allocator, so an idle owner unlinks dead files
  without waiting for a new allocation.

These counters mean "non-zero = defect or operator-visible state". The first
two use the dynamic `stat` label of the `tidehunter_adapter` metric in the Sui
adapter (`crates/typed-store/src/tidehunter_util.rs`, no registry change). The
last two are engine counters in `RecoveryStats`; only the kv-research open
record exports them.

A held checkpoint does not keep owner WAL files: the retirement watermark is
`min(adopted callback start, stored replay_from)` per stream, as native's
relocation GC, and a read through a checkpoint whose frame a pass reclaimed
answers absent, which is native's result for an unreachable position.

- `retirement_missing_rows`: a retirement proof found fewer index rows than
  the files it covered. The retirement fails closed. Zero unless an invariant
  broke.
- `older_rows_without_end`: a region store carried an older-generation row
  whose owner end was unknown. Non-zero shows an owner stream without a
  reported end.
- `old_generation_replayed_from_zero`: the loaded control region named no row
  for a retained older generation, so the open replayed it from offset zero.
  Zero in steady state. Non-zero is legitimate only for a generation that
  opened and closed before any store, and is a defect otherwise.
- `stale_region_rows_skipped`: the loaded control region named a generation
  that this open does not retain (it was trimmed after the store). The open
  skips the row and the next store drops it. Non-zero is an operator-visible
  state after a trim.

`below_cut_skipped` is an engine counter in `RecoveryStats`, exported by
the same open record. It is information, not a defect: it counts batches below
the loaded control region's cut that the replay read again and did not apply,
because the stored index blobs already hold them. A batch is read again for one
of four reasons: the per-stream fragment floor, a retained generation with no
stored row that replays from offset 0, the dropped floor at the extent-queue
cap, or an older-generation row carried forward. Paper section 3.4: replay
starts at the snapshot's replay-from position. It is not part of `tail_batches`
or `tail_bytes`. Only batches at or above the cut reach the index.

### Index cell size and the index WAL fragment

- A hybrid index row is the key plus 28 encoded bytes (the version-carrying
  position, `hybrid/position.rs`; 32 bytes in memory and 40 bytes tagged). A
  native index row is the key plus 12 bytes (the native WAL position).
- For 32-byte keys, one entry is 60 bytes against 44. For 8-byte keys, one
  entry is 36 bytes against 20.
- One L1 cell blob is one index WAL frame, so its size must stay below one
  index fragment. The fragment is the native `frag_size`. Sui sets it through
  its `thdb_config` (`crates/typed-store/src/tidehunter_util.rs`); the native
  `Config::default` uses 128 MiB (`tidehunter/src/config.rs`), and
  `HybridIndexConfig::default` uses 1 GiB.
- One fragment holds about 17.9 million entries at 32-byte keys, or 29.8
  million at 8-byte keys. The native index holds about 24.4 million or 53.7
  million. The hybrid cell thus holds about 73 % or 56 % of the native count.
- Sui takes the cell count of a keyspace from `default_mutex_count()`
  (`crates/typed-store/src/tidehunter_util.rs`; 1,024 release, 16 debug). A
  keyspace has `cells_per_mutex * num_mutexes` cells
  (`tidehunter/src/key_shape.rs`), and `default_cells_per_mutex()` is 1. One
  keyspace declares twice that count
  (`sui-core/src/authority/authority_store_tables.rs`,
  `default_mutex_count() * 2`), so it has 2,048 cells (32 in debug). At 709
  million rows, a cell of a 1,024-cell keyspace holds about 0.7 million
  entries, about 42 MB, or about 4 % of a 1 GiB fragment. A 32 MiB debug
  fragment holds about 559 thousand 32-byte-key entries per cell.
- Sharding is opt-in exactly as in native, through `index_auto_shard_threshold`
  (`TH_AUTOSHARD` in Sui, default false). A set threshold splits a cell into
  shards until each shard holds at most the threshold. With no threshold, a
  cell is not split, and the number of entries in one unsplit cell is then
  bounded by the fragment, not by a shard threshold. Use the setting for a
  keyspace with one cell, or with skewed keys.
- Native asserts beyond the fragment cap: the flusher stops with
  `Entry(n) is larger then frag_size(m)` (`wal/layout.rs`). No typed error is
  promised.
- The L0 blob is written whole (the native flusher non-promote branch, the
  same code in the hybrid). Its size is bounded by `l0_max_entries` (default
  `max_dirty_keys * 8`, so 8,192 rows) times the row size. With the 1 GiB
  production fragment this is far below a fragment: 8,192 rows of key plus 28
  bytes are under 1 MiB at 32-byte keys. A test with small fragments must set
  `l0_max_entries` as well as the shard threshold.
- The numbers for the exposed Sui keyspaces are not enumerated.

## 9. Concurrency contracts

Lock-order chain on the owner: control gate → `LifecycleGate` → `NodeInventory`
→ `readers` (`tcp/control.rs:68`, `tcp/inventory.rs:117,224`, `tcp.rs:714`).
The lifecycle writer releases the inventory around every I/O step; no I/O
under the inventory lock. Direct reads take a ring from the bounded pool and
load the owner's published grant snapshot; grant mutations run only on the
owner control actor. Every channel names its owner, capacity, full-queue
policy and shutdown; see `tcp/control.rs:27` (`MAX_COMMANDS`,
`MAX_COMMAND_BYTES`), `tcp/durable_progress.rs:22,27` (`HUB_COMMANDS`,
`MAX_WAITERS`), `remote_db/durable_cut.rs:605` (capacity `owners + 8`), and
`remote_db/pending_read/direct.rs` (owner control mailbox bounded by
`max_pending_reads + CONTROL_SLACK`). No unbounded channel exists. Findings
that need a design decision: `REFACTOR-FINDINGS.md`.

## 10. Non-goals / removed designs

Reserved writes, sealed images, SPDK, `kernel_direct`, OnDisk/MemoryOnly
receipt history, the owner-RPC payload path, EFA/EFA-direct, the per-cell index
and the Exact coordinator index (RAM index, Exact checkpoints, retained views,
identity and index-byte admission, replay limits) are removed. See tag
`archive/multi-design-*` for the first group and the branch history before the
native-index hybrid for the Exact index. No re-implementation is planned.

Accepted weakenings against the Exact index (owner decision, 2026-11-20):

- The member CRC-32 replaces the reference digests as the value integrity check.
- Iterators are live; there is no retained view of an older cut for a scan.
- A repeated write call applies again, as a new batch under a new version.

## 11. Test surfaces

- Rootless leased ordinary-file fixture: `sui::Db::open_remote_with_local_live_fixture`
  (`distributed/sui.rs:689`). Sui side (Sui tree `d2c2245f`): per-namespace
  `local_live_fixture` flag (`tidehunter_util.rs:154-181`, stripped before
  engine parsing), gated
  on the typed-store `local-live-fixture` feature so the engine `test-utils`
  feature is required; loopback owners and ordinary-file live I/O, no sudo.
- Kernel NVMe/TCP loopback CI job: leased recovery on a real loopback target
  (`CLOUD_AND_CI_TESTING.md`).
- Real NVMe-oF/RDMA runs: CI kernel job and GCP only; no local sudo.
- Dispatch-instant observation is not available after the hybrid: the worker's
  position command, which carried that state, is gone, and `Command::Control`
  runs behind `client.wait_leased_control`. Tests use outcome-level proof
  instead. The parity row "dispatch-instant observation is not available after
  the hybrid" records it, including that the proof is code-level until the
  test runs on a compilable tree.
- `Client::checkpoint_position` had no live caller after the hybrid and is
  removed. Protocol 42 retires `CheckpointPosition`: request tag 9 and response
  tag 0 stay reserved and are never reused. A peer that sends the retired tag
  gets an error.

## 12. File map

`tidehunter/src/distributed/`:

- Coordinator index: `hybrid/` (`position.rs` 28-byte encoded version position,
  `loader.rs` cut fronts and allocation watermarks, `region.rs` control-region V5,
  `replay.rs` owner-stream merge and version B filter, `snapshot.rs` snapshot
  pass, `table.rs` the index stack, `read.rs` value reader, `config.rs`
  `HybridIndexConfig`). The native index code itself is in the engine root
  (`large_table.rs`, `flusher.rs`, `control.rs`, `wal_replay.rs`) and is
  generic over the position type.
- Coordinator: `remote_db.rs` + `remote_db/` (`write_core/` write path,
  `pending_read/` direct reads, `durable_cut.rs` version B,
  `fencing_generations.rs` L1, `stream_positions.rs` stream bound,
  `authority_lifecycle/` L2 drop, `coordinator_lease.rs` the renewers,
  `relocation.rs` and `dead_wal_files.rs`
  relocation and file retirement, `r1_events.rs`, `read_cache.rs`).
- Sui adapter: `sui.rs` (open, drop, range drop, relocation entry;
  `sui/relocation.rs` relocation worker, `sui/drop_cells.rs`,
  `sui/coordinator_evidence.rs`).
- Owners: `storage.rs` + `storage/` (WAL, replay, seal, retirement, file
  inventory), `tcp/` (`control.rs`, `inventory.rs`, `host.rs` L2 host,
  `coordinator_lease.rs` the owner cell and lapse watchdog,
  `live_client.rs` lease, `live_read.rs`, `durable_progress.rs`),
  `nvmeof/` (`live_target.rs` kernel target, `live_{connect,io,pool,namespace}.rs`).
- Shared: `codec.rs` (batch members incl. `DropCells`), `native_publication.rs`,
  `reference_directory.rs`, `types.rs`, `durability/`, `model.rs`,
  `group_model.rs`.
- Fabric control crate: `tidehunter-fabric/` (OFI verbs endpoint).


