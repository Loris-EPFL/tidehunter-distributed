# Distributed Tidehunter architecture

Values live in one Value WAL per **owner**. The **coordinator** keeps the
index and writes the owner WAL files directly over NVMe-oF. Paths are under
`tidehunter/src/distributed/` unless they start with `tidehunter/`,
`tidehunter-sync-core/` or `.github/`.

## 1. Roles

| Role | Holds | Code |
|---|---|---|
| Coordinator | The index (the native index stack over versioned positions), the control region, the write and read paths | `hybrid/table.rs` `HybridTable`, `remote_db.rs` |
| Owner | One Value WAL for one partition; leases, seals, syncs and retires its files | `storage.rs` `PartitionLog`, `tcp/host.rs` |

- Data is placed on the owners without copies (RF1).
- One owner host serves several databases, `max_databases` (default 16), each
  in its own directory with its own NQN (`tcp/host.rs`,
  `tcp/host/identity.rs`).
- Owners export their WAL files as file-backed NVMe-oF namespaces with
  buffered I/O (`nvmeof/live_target.rs`).
- Control requests run over TCP with mTLS or trusted TCP (`tcp.rs`
  `Transport`).
- The owner WAL is the only history. There is no separate receipt log
  (`storage/history.rs`).

## 2. Write path

1. **Check and choose the owner.** The calling thread draws two candidate
   owners and takes the one with fewer unfinished batches. If that owner's
   stream is full, the next owner with room takes the batch
   (`remote_db/write_core/write.rs` `candidate_owners`, `less_loaded_owner`,
   `owner_with_room`).
2. **Admit.** The write takes its share of the pending limits: requests, bytes
   and version slots, in total and per owner (section 2.1).
3. **Allocate and encode.** The batch gets the next version
   `(epoch, sequence)`. The caller encodes its records, one CRC-32 per entry,
   and queues the batch for the owner.
4. **Submit.** One worker thread per owner groups queued batches into frames
   (section 2.3) and writes them into a leased extent of the owner WAL
   (`remote_db/write_core/worker.rs`, `worker_group.rs`). The next extent is
   leased before the current one is full (`PreleaseLiveExtent`,
   `tcp/live_client.rs`). The owner checks every adopted frame.
5. **Confirm.** A batch is confirmed when its own write to the owner completed.
   Its bytes are then in the owner host's page cache; earlier writes may still
   be in flight. Only an unfinished extent tail marker holds back the writes
   behind it (`tcp/live_client.rs`). No fsync is part of it.
6. **Apply.** The calling thread inserts its batch into the index; the put
   returns after that. Batches without a waiting caller are applied by the
   worker or the tracker (`remote_db/write_core/publisher_actor.rs`).
7. **Track.** One tracker thread per database advances the contiguous published
   prefix, which checkpoints, relocation and the durable cut use
   (`publisher_actor.rs`).

Writes of one key can apply in any order. The index keeps the highest
`(epoch, sequence, operation index)` live (`publisher_actor.rs`). A batch waits
for an earlier one only for a `DropCells` that covers its keys.

Every write call is a new write. No operation id and no list of recent writes
exist. A call that ends with an unknown outcome returns an error with its
version and may still be published; repeating the call writes a second batch.

### 2.1 Write admission

`remote_db/concurrent.rs` `WriteBounds`, `tidehunter-sync-core/src/ledger.rs`:

- Each owner gets a share of batches: at least one write window, else
  `max_pending_batches / owners`.
- With more than one owner, one owner can hold at most
  `max_pending_bytes - max_pending_bytes / owners`.
- A single write larger than the byte budget is admitted alone, when no byte is
  held; nothing else is admitted until it returns.
- `max_pending_bytes` is at most 4,000 MiB
  (`RemoteDatabaseConfig::MAX_PENDING_BYTES`). The coordinator holds about that
  much memory for pending writes, one relocation chunk may take as much (else
  `relocation_batch_max_bytes`), and each owner stream stops
  `4 x (max_pending_bytes + fragment_bytes)` before its limit.
- The counters are atomics. A mutex is taken only when a caller waits. Waiters
  are served in arrival order; `admission_timeout` bounds the wait, else the
  outcome timeout (`remote_db.rs` `effective_admission_timeout`).

### 2.2 Full streams

An owner stream ends at 2^45 bytes (`storage.rs` `MAX_STREAM_END`) and holds at
most 16,384 unretired files (`nvmeof/mod.rs` `MAX_UNRETIRED_FILES_PER_OWNER`).
The coordinator stops sending batches a reserve before these limits and warns
at 80 % (`remote_db/write_core/stream_room.rs`). When no owner has room, the
write is refused with `StorageFull` before it gets a version. Relocation
frees files; a reopen starts new streams.

Over RDMA the writer also keeps one controller per 1,024 files until the next
open. An owner's stream ends where its share of the controller budget does; a
write that no owner has room for is refused with `StorageFull`
([read tuning](../distributed-read-tuning.md), section 5).

### 2.3 Log frames

A frame is `len | crc | body` (`frame.rs`). The body holds whole batches: the
sequence, the kind (point, range drop or relocated) and the record count, then
records as the single-node WAL writes them (length, CRC-32, entry).

- The frame CRC covers the log identity (database, partition, epoch), the frame
  offset and every header, so a frame from another log or place fails. Each
  entry is covered by its record CRC alone.
- `frame::accept` is the only test of a frame, for every reader.
- A batch must fit one frame and a frame one WAL fragment (`group.rs`). Batches
  share a frame up to one page write of 16 MiB; a larger batch goes alone
  (`tcp/live_client/write_accounting.rs`).
- Frames are always packed: they follow each other at their exact length,
  8-byte aligned. The device unit is the 4 KiB page; a page write starts at the
  page boundary and repeats every byte below its fill point
  (`group/packed.rs`).

The Sui deployment takes batches up to 128 MiB plus headers, so every value
single-node takes with its default fragment
(`experiments/sui-checkpoint/deployment.py`). Raised limits reach just under
1 GiB, where the batch format ends (`codec.rs` `BatchLimits`).

### 2.4 Connection breaks

A write can resume after a break to an owner that kept running: same owner
incarnation, valid coordinator lease, `resume_transient_writes` (default on)
(`tcp/live_client/resume.rs`). One deadline bounds the resume; no retry extends
it.

| Break | Result |
|---|---|
| Control session lost, or a write deadline passed | Resumed: the coordinator reconnects and asks how far each extent is adopted. No frame is written again. A lease or prelease whose reply was lost is repeated, and the owner answers with the extent it already granted |
| Data queue could not be opened, no write outstanding | Resumed |
| Data path lost under an open write queue (a failed or cancelled device write, or a lost controller, which reads share) | The database stops: a late older page image could erase a confirmed frame. Reopen |

### 2.5 One path per WAL subsystem

On every coordinator host, set `nvme_core.multipath=N` or keep every other host
away from the WAL subsystems; never connect to them or reset their controllers
by hand. A packed page is written again as frames are added, so a late copy of
an older page write can remove confirmed frames.

## 3. Durability

The only durability is native (`durability/mod.rs`): a write is confirmed in
the owner's page cache. Each owner WAL has one syncer thread that syncs when a
fragment is finished, as single-node, and when a region store or a flush asks
(`durability/frontier.rs`, `tcp/control.rs`). A new WAL file and its name are
synced by the first barrier that covers its bytes. An explicit flush
(`flush_durable`) waits until every version allocated before it is published
and synced on its owner. Details: [write durability](DURABILITY_TIERS.md).

## 4. Read path

The coordinator resolves a key to a position: batch version, operation index
and the address in an owner stream (`hybrid/position.rs`, 24 bytes on disk).
Values come from:

1. the per-cell value cache (`value_cache_size`), which holds the latest value
   of a key; a read from the owner fills it, as single-node;
2. the coordinator read cache (`read_cache_bytes`, default 8 MiB,
   `remote_db/read_cache.rs`);
3. one read from the owner over NVMe-oF, on the calling thread's own
   `io_uring` ring (`remote_db/pending_read/direct.rs`).

- A read from an owner checks the record CRC, the record length against the
  position and the key, as single-node. Addresses are never reused
  (`hybrid/read.rs`).
- A file that the database retires is handed over with a reader count and a
  retiring flag, so a reader and a retirement cannot miss each other
  (`tidehunter-sync-core/src/read.rs`).
- A read that times out leaves its ring to a reaper until the device completes;
  after 30 s more the process aborts (`direct.rs` `DRAIN_TIMEOUT`).
- A read that finds its value retired resolves the key once more
  (`hybrid/read.rs`); a read at a held checkpoint can then answer absent.
- A multi-key read resolves and reads pages of 256 keys.
- An iterator reads the index at every step, as single-node, so it sees what is
  committed then. It fetches values in pages of up to 256 entries or 1 MiB,
  whichever comes first, and reads the next page only when the caller reaches
  it (`sui/iter.rs`).

Admission and ring sizing: [read tuning](../distributed-read-tuning.md).

### 4.1 Visibility

| Property | Behaviour |
|---|---|
| A returned put | Its batch is inserted and every later read sees it or a newer value |
| Batch atomicity for readers | One index transaction commits all members (`hybrid/table.rs`) |
| Order between concurrent batches | Any order, also for batches that share a key; the highest version wins |
| Iterators | Live; no snapshot across cells, as single-node (`sui/iter.rs`) |
| Checkpoints, relocation, `DropCells`, durable cut, recovery | A prefix of the version order |
| Sui `Db::checkpoint()` | Drains, then pins (`sui/iter.rs`) |

## 5. Recovery

The coordinator loads the control region (version 9, `hybrid/region.rs`). It
names, for each owner stream, where replay starts and the end the owner had
reported synced. The fence sends both to the owner, which scans an unsealed
stream from the fragment of the replay start and seals it; a sealed stream is
not read (`storage/wal_replay.rs`). For replay the owner sends each batch
member without its value: the index needs only keys and positions
(`codec/replay.rs`). The coordinator merges the streams by version and applies
whole batches above the region cut (`hybrid/replay.rs`). Recovery keeps the
exact prefix of the version order up to the first missing batch and drops every
batch above it, also confirmed ones (`remote_db/durable_cut.rs`). The dropped
ends are recorded in `durable-cut.v1`, so a dropped batch never returns.

A scan that finds a valid frame above a missing one recovers up to the hole,
drops the frames above it and logs a warning. The hole does not block later
trims of the stream (`storage/wal_replay.rs`).

A stored index whose head lies above the recovered end is refused at open
(`remote_db.rs`).

A restarted owner does not open an unsealed stream; every request for it fails
until a coordinator fences the owner, which scans it and seals it
(`tcp/inventory.rs`).

A passed file is sealed without reading it again: adoption checked every frame
and the extent close each tail. The owner syncs the file and its directory,
then records the seal; a failed sync poisons the stream
(`storage/file_seal.rs`).

## 6. Control plane

- The wire protocol has one number (`tcp.rs` `PROTOCOL`). A peer with another protocol or
  transport mode is refused; rebuild all processes together. Request and
  response tags are frozen (`tcp/wire_tag_tests.rs`).
- Every control request has one deadline: the data timeout, or at least 34.5 s
  for lifecycle requests (`tcp.rs` `Request::timeout`, `LIFECYCLE_TIMEOUT`).
  `Fence` gets 1 s more for every 100 MiB of WAL the owner reports not yet
  synced, and `OpenLiveArchive` 30 s more per archive shard. A session setup
  ends at its caller's deadline. No retry extends a deadline.

### Coordinator lease: one writer

An owner grants one coordinator a lease to write the fenced epoch, 1 to 30 s
(`coordinator_lease_ms`, default 5 s). The coordinator renews it at a fifth of
the granted time and stops writing 500 ms before it ends. An owner whose grant
passed its end plus 1 s write-protects the epoch's files still in use
(`tcp/coordinator_lease.rs`, `remote_db/coordinator_lease.rs`). A lapse on any
owner fails the database; the application reopens it.

### Fence and seal

The owner write-protects and drains only the files of the old epoch that are
still in use. A drain disables and re-enables each namespace, so every write
the target had accepted ends before recovery reads
(`tcp/inventory.rs` `fence_live_targets`, `nvmeof/live_target.rs` `drain`).
Files the allocator already passed only get their sealed marker; the markers
are synced side by side, then their directory once. The fence also writes back
the unsynced tail of the stream it seals. If the request times out, the owner
goes on with the fence.

### Archive open

The owner exports every retained sealed file under new NQNs, up to 1024 per
shard, and links each shard once. It does not write-protect them: single-node
does not protect its old WAL files either. The software guards stay: the
coordinator opens a sealed
file read-only and sets its host block device read-only (`BLKROSET`), each file
has its sealed marker, so no later export of it is writable, and the old
epoch's requests fail the epoch check. The old epoch's subsystems lose their
port links before `ArchiveReady`, at which the target starts to delete their
controllers (`nvmet_port_del_ctrls`). The unlink is not a drain: the deletion
is asynchronous, so no write is kept off by it. That rests on the protect and
drain of the fence and on no writer being left on the other files. A background
thread then disables and removes the namespaces, 16 per hold of the lifecycle
gate. A file that is deleted or exported again meanwhile is revoked first
(`nvmeof/live_target.rs`). A failed removal of an old port link refuses the
open. A failed later teardown does not: it counts in the target's errors and is
retried by the next retirement request, archive open or shutdown.

Cost per file on a GitHub VM (loopback NVMe/TCP, one subsystem of 256,
`measure_per_namespace_operation_costs`):

| Operation | ms |
|---|---|
| Export (archive open, owner) | 1.3 |
| Connect and scan (coordinator attach) | 2 |
| Write protection (`Set Features`) | 0.55 |
| Disable and enable (fence drain) | 7 to 9 |
| Sealed marker write and `fsync` | 1.7 |
| Disconnect (the host removes the disks) | 19 |
| Revoke (deferred teardown) | 9 |

From these, an archive open and attach would take about 1.5 s for 500 files per
owner, 10 s for 4,096 and 30 to 50 s for 16,384. These are estimates: nothing
above 256 files was timed, and those files were empty ones on `tmpfs`. `nvmet`
holds one global lock over every enable and disable, so threads do not shorten
those.

The open waits `LIFECYCLE_TIMEOUT` plus 30 s for each archive shard (`tcp.rs`
`ARCHIVE_SHARD_BUDGET`).

## 7. Lifecycle

- A new fencing generation per open, never reused
  (`remote_db/fencing_generations.rs`). A successful open trims the generations
  that never served and hold no data. It cannot tell them from a generation
  that a diverged copy of the authority served with no data on any owner: that
  copy then stops opening.
- A file is retired only below both the relocation start and the stored replay
  start of its stream (`storage/file_retirement.rs`).
- Provision and drop of a database run over authenticated control with a
  durable drop intent (`remote_db/authority_lifecycle.rs`).
- Old formats are refused by name: the authority manifest is format 11, the
  control region version 9, the owner WAL root format 3, a stream SEAL format 6.
  Unknown config keys fail at parse.

### Stream bound

The control region holds one stream per owner and retained generation that
served, at most 65,536 (`hybrid/region.rs` `MAX_REGION_STREAMS`). An open that
would exceed it is refused before anything changes. At 75 % the gauge
`retained_stream_pressure` is set.

## 8. Relocation

Relocation uses native `WalBased` rules on the owner WALs and never blocks
writes; one pass runs at a time per database (`remote_db/relocation.rs`).

- A pass first waits until the batches up to its cut are synced on the owners;
  if they are not in time, it is deferred. Up to 16 batches of copies are in
  flight.
- A pass copies the live values below its target, at most
  `relocation_max_reclaim_pct` (default 5 %) of each owner's span, in stripes
  of `relocation_stripe_bytes` (default 64 GiB) (`hybrid/config.rs`).
- For each stripe: copy, re-point each entry by compare-and-set on its old
  position, wait until the copies and the newer writes are synced, store a
  region that contains every re-point, raise the relocation start, delete the
  files below both starts.
- A region store is refused while a re-point is not in an index blob
  (`hybrid/snapshot.rs`).
- A file that cannot be deleted yet (pin, seal, busy) waits for a later
  retirement; the pass goes on. `relocation_files_left` counts them.
- A filtered keyspace copies nothing; it drops the entries below its end
  point.

**Range drop** is one `DropCells` batch (`sui/drop_cells.rs`).

Gauges: `retained_streams`, `retained_stream_pressure`,
`relocation_files_left`, `snapshot_latch_deferrals`,
`retirement_busy_replies`, `older_rows_without_end` (`sui.rs`),
`retirement_missing_rows` (`remote_db/concurrent.rs`), `deferred_retirements`
(owner `PartitionStats`).

## 9. Index

- The coordinator index is the native index stack over versioned positions.
- One cell blob is one index WAL entry, so it fits one fragment (default 1 GiB,
  `hybrid/config.rs`).
- Flat promotion runs every 10 s after recovery, as native
  (`hybrid/table.rs` `start_flat_promotion`).
- Sharding is opt-in (`index_auto_shard_threshold`, default unset).

## 10. Concurrency

- Owner lifecycle work is serialized by the control gate, then the lifecycle
  gate, then the inventory (`tcp/control.rs`).
- Queues are bounded: owner control commands, durable-progress waiters, the
  durable-cut inbox and each read-control mailbox.
- An owner lists retired stream files outside the inventory lock and without
  an owner-wide flush, so a listing does not stall writes (`tcp/control.rs`).
- Locks count their acquisitions and waits only while a write or read profile
  is armed (`tidehunter/src/lock_metrics.rs`).

## 11. Tests

- Leased fixture on ordinary files: `sui::Db::open_remote_with_local_live_fixture`
  (feature `test-utils`).
- Kernel NVMe/TCP loopback job: `.github/workflows/rust-tests.yaml`.
- NVMe-oF/RDMA runs: `.github/workflows/gcp-rdma-benchmarks.yaml`.
- Protocol models: `model_tests.rs`, `group_model_tests.rs` ([`MODEL.md`](MODEL.md)).

## 12. Files

- Coordinator index: `hybrid/`.
- Coordinator: `remote_db.rs`, `remote_db/` (`write_core/`, `pending_read/`,
  `durable_cut.rs`, `fencing_generations.rs`, `stream_positions.rs`,
  `authority_lifecycle/`, `coordinator_lease.rs`, `relocation.rs`,
  `dead_wal_files.rs`, `read_cache.rs`).
- Sui adapter: `sui.rs`, `sui/`.
- Owners: `storage.rs`, `storage/`, `tcp/`, `nvmeof/`.
- Shared: `codec.rs`, `frame.rs`, `group.rs`, `types.rs`,
  `native_publication.rs`, `durability/`.
- Read and admission cores: `tidehunter-sync-core/src/`.
