# Distributed Tidehunter architecture: leased NVMe-oF

This is the description of the distributed design. Anchors are `file:line`.
Paths are under `tidehunter/src/distributed/` unless they start with
`tidehunter/`, `tidehunter-sync-core/` or `.github/`. Index code that native
Tidehunter also uses is under `tidehunter/src/`.

## 1. Roles

| Role | Holds | Anchor |
|---|---|---|
| Coordinator | The native index stack over version-carrying positions: `LargeTable`, `IndexFlusher`, the local index WAL, the control region and snapshots. It plans writes and serves reads | `hybrid/table.rs:156`, `remote_db.rs` |
| Owner | One Value WAL for one partition | `storage.rs:649` (`PartitionLog`) |

- A database on an owner has one partition. One owner host serves several
  databases (`max_databases`, default 16: `tcp/host.rs:49`), each with its own
  directory and NQN (`tcp/host/identity.rs:45-52`).
- Writes and reads use a leased NVMe-oF kernel target with file-backed
  namespaces and buffered I/O (`nvmeof/live_target.rs:877`).
- Control and metadata RPCs run over TCP with mTLS, trusted TCP, or OFI verbs
  and software-TCP providers (`tcp.rs:182-195`).
- WAL replay is the only history (`storage/history.rs:3-6`).

## 2. Write path

A write goes through these steps.

1. **Route.** The caller checks the batch and chooses one owner: an FNV-1a
   hash of the 16-byte operation id, modulo the owner count (`storage.rs:124-132`,
   `remote_db/write_core/write.rs:459`).
   <!-- changes with #525: choice of the less busy owner -->
2. **Admit.** A shared budget per database bounds unfinished requests, bytes
   and live version slots (`max_pending_batches`, `max_pending_bytes`). It also
   charges each owner's reference capacity. Waiters queue in arrival order
   (`remote_db/concurrent.rs:26-36,90-105,540`).
   `admission_timeout` bounds the wait; absent, it is the outcome timeout
   (`remote_db.rs:329-336`).
   <!-- changes with #525: per-owner limits -->
3. **Allocate.** The caller takes a version from the database's one sequencer
   while it holds the owner's order lock, so each owner log receives increasing
   versions (`remote_db/write_core/write.rs:850-860`).
4. **Encode.** The caller encodes and checksums its batch outside the locks
   and queues it for the owner (`remote_db/write_core/write.rs:1015-1135`).
5. **Submit.** One worker thread per owner groups the queued batches into
   frames and writes them into a leased extent of that owner's WAL
   (`remote_db/write_core/worker.rs:125`, `remote_db/write_core/worker_group.rs:69`).
   It keeps at most `live_nvme.leased_write_window` frames in flight
   (`tcp/live_client.rs:3611`) and can lease the next extent ahead
   (`lease_ahead`, default true: `tcp/live_client.rs:82-83,106`).
6. **Confirm.** A frame's receipts are released when its own write completes.
   The write does not wait for earlier frames, with two exceptions. In the
   default `pack` layout, a frame that shares a 4 KiB page with a write in
   flight is submitted only after that write completes
   (`tcp/live_client.rs:1124-1150`, `writable_pages`). The other is the tail
   marker that ends an extent: no frame behind an incomplete marker is
   confirmed, because recovery could not reach it (`tcp/live_client.rs:4167-4199`).
   A completed write is in the owner's page cache. No fsync is part of the
   confirmation.
7. **Apply.** The calling thread inserts its own batch into the index. The
   owner worker hands the batch to the waiting caller
   (`remote_db/write_core/publisher_actor.rs:947-955,1317`). A batch with no
   waiting caller is applied by the worker or the tracker.
8. **Track.** One tracker thread per database advances the contiguous
   published prefix, the floor, the durable cut and the checkpoint state
   (`remote_db/write_core/publisher_actor.rs:1-11`).

A batch is applied after every earlier batch that shares a key with it has been
applied (`remote_db/write_core/publisher_actor.rs:929-933`, registration at
`remote_db/write_core/write.rs:870`). The put returns once its batch is
applied, so it also waits for those earlier batches, and for an earlier pending
`DropCells` (`remote_db/write_core/publisher_actor.rs:915-928`).
<!-- changes with #525: same-key order -->

### Frame layout: packed page writes

`frame_packing` selects the layout; an absent key means `pack`
(`remote_db.rs:193-198,777-778`).

- `pack`: frames have their exact length, rounded up to 8 bytes, and follow
  each other. The 4 KiB page is the unit of a device write. A page write
  starts at a page boundary and repeats every byte below its fill point, so a
  torn rewrite cannot lose a confirmed byte (`group/packed.rs:1-12`). The page
  ranges of writes in flight do not overlap (`tcp/live_client.rs:951-958`).
- `off`: every frame starts on a 4 KiB block and is padded to one
  (`remote_db.rs:194-195`).

Recovery reads frames by exact length and stops at the first frame with an
invalid shape (`group/packed.rs:11-12`).

### Connection breaks

A leased write can resume after a connection break to an owner that kept
running. The owner must be the same incarnation and the coordinator lease
must still be valid. Otherwise the database fails and must be reopened.
`resume_transient_writes = false` turns the resume off (`remote_db.rs:474-481`).

## 3. Durability

There is one durability: native (`durability/mod.rs:25-38`). The coordinator
confirms a batch when its own write completes; the bytes are then in the
owner's page cache. The owner learns of the batch later, at adoption. One
background syncer thread per owner WAL syncs the appended bytes
(`tcp/control.rs:511`, `durability/frontier.rs:987-992`). An explicit flush is a
separate barrier: it waits until the durable cut covers every version
allocated before it (`remote_db/durable_cut.rs:26-28`,
`remote_db/write_core/control.rs:229`).

## 4. Read path

The coordinator resolves a key through the index to a position
(`remote_db.rs:2948`). A position holds the batch version, the operation
index, the member CRC-32 and the physical address of the member
(`hybrid/position.rs`). Order and equality use the logical part; every
compare-and-swap uses the physical part (`hybrid/position.rs:443-466`).

A read can answer from memory:

- With `value_cache_size`, the per-cell value LRU holds the latest value of a
  key. Publication fills it, and a fetched value refills it only while its
  position is still the latest (`tidehunter/src/large_table.rs:1086`).
- The coordinator read cache, `read_cache_bytes`, holds verified values by
  version (`remote_db/read_cache.rs`).

Otherwise the calling thread reads the member from the owner:

- A read service keeps a bounded pool of private `io_uring` rings, one per
  in-flight call (`max_pending_reads`). A call checks out one ring, submits all
  its reads, waits and reaps its own completions
  (`remote_db/pending_read/direct.rs:1-16,659`). When all rings are busy, the
  caller waits for one until its deadline
  (`tidehunter-sync-core/src/read.rs`, `RingPool`). There are no read lanes and
  no read worker threads.
- The call resolves each member through an immutable snapshot of the owner's
  grants. One control actor per owner opens grants and pins files
  (`remote_db/pending_read/direct.rs:12-16`, `tcp/live_read/pins.rs:106`).
- A file that the database retires uses a handshake: the reader counts itself
  in, then checks the retiring flag; the retirer sets the flag, then reads the
  count. Both sides use `SeqCst`, so either the retirer sees the reader or the
  reader sees the retirement. The last reader out wakes the retirer
  (`tidehunter-sync-core/src/read.rs:1-12,60-120`).
- A call that times out hands its ring, its file references and its admission
  reservation to one reaper thread until the device completes
  (`remote_db/pending_read/direct.rs:14-16`).
- A read that finds its member gone resolves the key once more at the same
  cut. A second failure returns `value evicted during read`; a read at a held
  checkpoint answers absent instead (`hybrid/read.rs:250-298`,
  `storage/local_types.rs:90-105`).
- Large pages are decoded on a small pool; smaller ones on the calling thread
  (`hybrid/decode_pool.rs:71,104`).
- A multi-key read works in pages of 256 keys: it resolves a page and then
  reads its values in one batched call (`remote_db.rs:3064-3200`).

Admission bounds pending reads by requests and bytes
(`remote_db/pending_read/admission.rs`; `max_pending_reads`,
`max_pending_read_bytes`).

### 4.1 Live visibility

A live read sees every batch that has been inserted
(`hybrid/table.rs:783`, `live_cut`).

| Property | Behaviour | Anchor |
|---|---|---|
| A returned put guarantees | its own batch is inserted | `remote_db/write_core/publisher_actor.rs:1317` |
| Batch visibility | one `Transaction` commit marks every member committed; a promotion scan is not a snapshot across keys, as in single-node | `hybrid/table.rs:1649` |
| Writes to the same key | applied in version order | `remote_db/write_core/publisher_actor.rs:392` |
| Cross-key order between concurrent batches | insert order | — |
| Checkpoint, held iterator, relocation, `DropCells`, durable cut, recovery | a version-order prefix | `hybrid/table.rs:832` |
| Sui `Db::checkpoint()` | drains, then pins | `sui/iter.rs:363-366` |

<!-- changes with #525: same-key order (row "Writes to the same key") -->

A live iterator walks the same index and has no snapshot across cells
(`sui/iter.rs:303-323`).

## 5. Recovery

The coordinator loads the control region (version 7,
`hybrid/position.rs:799`). The region names, for each owner stream, the offset
where replay starts, the stored cut and `stored_head`. The coordinator reads
each stream, merges the streams in version order and hands whole batches to the
index. Batches below the region cut are read and not applied
(`hybrid/replay.rs:27-39,975-980`).

**A stored replay start is never above the owner's synced end.** A stream front
can name an appended but unsynced batch. The store lowers each front to the
owner's proven durable end (`hybrid/snapshot.rs:509-524`).

**Recovery stops at the first missing batch.** Across all owners it keeps the
exact prefix of the version order and drops every batch above the first
missing one (`remote_db/durable_cut.rs:1-12`, `hybrid/replay.rs:31-39`). The
dropped ends are recorded in `durable-cut.v1` (format 3), so a discarded batch
never returns (`remote_db/durable_cut.rs:55-70`). When a retained epoch ends
below its recorded end, every newer epoch is rejected.

**What this means for confirmed writes.** A put need not wait for earlier
batches with no key in common (section 2). So such a write can be confirmed
while an earlier one is not yet in any owner log. If that earlier batch is then
lost, recovery stops there and drops the confirmed batch too.
<!-- changes with #525: same-key order -->
An owner power loss can also
lose batches above the owner's synced end. After a crash, the database holds a
consistent prefix, not every confirmed write. A flush that returned before the
crash is covered: its batches are durable on their owners.

A stored index whose `stored_head` is above the recovered cut is refused before
serving: `stored index may reflect writes above the recovered end ... The
database must be loaded again.` (`remote_db.rs:2425`).

Owner recovery replays the owner WAL, verifies each frame and stops at the
first defect of a live scan (`storage/wal_replay.rs:1649`).

The recent-receipt window (4096 batches) serves retries and is not persisted
(`storage/history.rs:3-9`). After a restart it is empty, as on a single node; a
retry of a write whose outcome was unknown is then applied again.

| Owner event | Result |
|---|---|
| A passed WAL file is not yet sealable | No error. The next background seal pass retries |
| The `fdatasync` of a passed file, the directory sync or the seal install fails | The owner stream is poisoned. Restart the owner; a sync that keeps failing means a failing device (`storage/file_seal.rs:11-21`) |

An owner seals a passed file only after an `fdatasync` of the file and a
directory sync, and installs the seal together with `synced_end`
(`storage/file_seal.rs:11-13`).

## 6. Control plane

The wire protocol is **45** (`tcp.rs:173`). The preface carries the protocol and
transport mode; a peer with another one is refused with `transport
mode/protocol mismatch` (`tcp.rs:196-213`). Request and response tags are
frozen by `tcp/wire_tag_tests.rs`. Rebuild every participant together.

`ResolveLiveRecords` is keyed by member address. A retired range answers
`NotFound` (`tcp.rs:912-921`).

### Coordinator lease: one writer

An owner grants one holder a time-bounded right to write the fenced epoch
(`tcp/coordinator_lease.rs:1-10`). The lease is 1000 to 30000 ms
(`coordinator_lease_ms`, default 5000: `remote_db.rs:461-466,971-975`). The
coordinator renews it at a fifth of the granted time on a dedicated session and
its writers stop 500 ms before the owner's grant ends
(`remote_db/coordinator_lease.rs:35,327`). The owner answers a renewal ahead of
the control queue, and write-protects the epoch's exports once a grant passes
its expiry plus one second (`tcp/coordinator_lease.rs:7-10,25`). A lapse on any
owner fails the whole database; the application reopens it.

## 7. Lifecycle

- **Fencing generations** are allocated from `next_generation` in the
  authority manifest and never reused (`remote_db/fencing_generations.rs:4-20`).
- **Owner inventory** reports the partition high-water, generation seals and
  file pages (`tcp/inventory.rs`).
- **Retirement** removes a file only below `min(relocation callback start,
  stored replay start)` of its stream; the owner rechecks against its own root
  and seals. Order: durable root, detach, unlink, directory sync, target
  tombstone cleanup, durable root (`storage/file_retirement.rs:3-19`). A crash
  at any step either leaves the file or leaves a pending entry to repeat.
- **Provision and drop** run over authenticated control with a durable drop
  intent (`remote_db/authority_lifecycle.rs:56-62`, `tcp/host.rs`).

### Stream bound

The control region holds one stream per owner and retained generation, at most
4096 (`hybrid/region.rs:73`): `owners x (retained generations + 1)` must not
exceed it. An open that would exceed it is refused before any generation is
reserved or any owner fenced, with the owner count, the retained count and the
bound (`remote_db/stream_positions.rs:46-60`). The gauge
`retained_stream_pressure` is set from 75 % of the bound
(`remote_db/stream_positions.rs:64`).

## 8. Capacity: relocation

Relocation uses the native `WalBased` semantics on the owner WALs and never
blocks writes (`remote_db/relocation.rs:1-2`). One worker per database runs it
(`sui/relocation.rs:115`).

Limits:

- `relocation_max_reclaim_pct`, default **5** (`hybrid/config.rs:125`): the
  budget of one pass for each owner is that percentage of the owner's WAL span,
  at least one whole file. Across N owners the total can exceed the percentage
  by at most N whole files (`remote_db/relocation.rs:24-33`).
- `relocation_stripe_bytes`, default **64 GiB** (`hybrid/config.rs:126`): a
  pass copies in stripes of this many bytes, rounded down to whole owner WAL
  files and at least one file, shared across the owner streams
  (`remote_db/relocation.rs:34-44,292-297`).

A pass scans up to a frozen cut `Q`: the minimum of the durable cut, the
applied cut and any held checkpoint (`remote_db/relocation.rs:7-13`). A
filtered keyspace copies nothing and drops entries below its terminal; every
other keyspace copies each live value below its stream's target
(`remote_db/relocation.rs:45-55`). Each stripe runs in this order:

1. **Copy** the live values to the current generation
   (`remote_db/relocation.rs:977`).
2. **Make the copies durable** on the owners (`remote_db/relocation.rs:984`).
3. **Re-point** each index entry by compare-and-swap on its exact old position
   (`remote_db/relocation.rs:1056`).
4. **Store the control region**, then raise the relocation callback starts
   (`remote_db/relocation.rs:646-701`).
5. **Delete** the files below both terms (`remote_db/relocation.rs:716-720`).

A pass that cannot store a region covering `Q` moves no start and deletes no
file (`remote_db/relocation.rs:677-693`). If a file below an adopted start
stays on its owner (busy, pinned, unsealed or moved), the pass ends before the
next stripe (`remote_db/relocation.rs:42-44`). Copy bytes do not trigger the
snapshot byte cadence while a pass runs (`remote_db/relocation.rs:88-105`).

A held checkpoint does not keep owner WAL files; a read through a checkpoint of
a reclaimed value answers absent (`remote_db/relocation.rs:709-715`,
`hybrid/read.rs:262-268`).

**Range drop** is one `DropCells` batch (native tag 6,
`tidehunter/src/db.rs:3699`) under the shared Sui write gate
(`sui/drop_cells.rs:79`). Later versions wait until the drop has applied
(`remote_db/write_core/publisher_actor.rs:916`).

Gauges of this path: `retained_streams`, `retained_stream_pressure`,
`snapshot_latch_deferrals`, `relocation_copy_deferrals`,
`retirement_busy_replies`, `older_rows_without_end` (`sui.rs:1199-1220`),
`deferred_retirements` (`storage.rs:552`), `retirement_missing_rows`
(`remote_db/concurrent.rs:1246`), and in `RecoveryStats`
`old_generation_replayed_from_zero`, `stale_region_rows_skipped`
(`remote_db.rs:1356-1360`) and `below_cut_skipped`
(`hybrid/replay.rs:530`).

### Index rows and the index WAL fragment

- A hybrid index row is the key plus a 28-byte position (`hybrid/position.rs:19-33`);
  32 bytes in memory, 40 bytes tagged.
- One cell blob is one index WAL frame, so it must fit in one fragment. The
  default hybrid fragment is 1 GiB (`hybrid/config.rs:110`).
- Sharding is opt-in through `index_auto_shard_threshold`, default unset
  (`hybrid/config.rs:132`).
- The L0 blob is bounded by `l0_max_entries`, default `max_dirty_keys * 8`
  (`tidehunter/src/context.rs:307-311`).

## 9. Concurrency

- The owner takes its control gate, then the lifecycle gate, then the node
  inventory (`tcp/control.rs:107-133`).
- Owner control commands are bounded (`tcp/control.rs:45-46`), as are the
  durable-progress waiters (`tcp/durable_progress.rs:23,28`), the durable-cut
  inbox (`remote_db/durable_cut.rs:878,960`) and each owner read-control
  mailbox, `max_pending_reads + 16`
  (`remote_db/pending_read/direct.rs:70-72`).

## 10. Settings refused by name

`RemoteDatabaseConfig` refuses unknown keys (`remote_db.rs:314`). These removed
settings are refused with their own message:

| Setting | Error message | Anchor |
|---|---|---|
| `parallel_publication=false` | `remote_db.parallel_publication=false was removed: serial publication is gone and the parallel harvester path is the only publication; remove the key` | `remote_db.rs:619-627` |
| `parallel_publication=true` | `remote_db.parallel_publication=true is redundant: parallel publication is the only path; remove the key` | same |
| `publication_defer_finalize` | `remote_db.publication_defer_finalize was removed: publication finalizes inline; remove the key` | `remote_db.rs:510` |
| `publication_combine_budget_us` | `remote_db.publication_combine_budget_us was removed: publication has no combine budget; remove the key` | `remote_db.rs:513` |
| `visibility` | `remote_db.visibility was removed from the main line; the only visibility is native. Remove the key. The stronger contract is on feat/nvmeof-extras.` | `remote_db.rs:516` |
| `recovery` | `remote_db.recovery was removed from the main line; the only recovery contract is native. Remove the key. The stronger contract is on feat/nvmeof-extras.` | `remote_db.rs:519` |
| `read_lanes` | `remote_db.read_lanes was removed: every calling thread reads directly on its own ring; remove the key` | `remote_db.rs:522` |
| `read_grants_per_lane` | `remote_db.read_grants_per_lane was removed: use read_grants_per_owner; remove the key` | `remote_db.rs:525` |
| `read_pins_per_lane` | `remote_db.read_pins_per_lane was removed: the owner-wide live pin set is shared by every reader; remove the key` | `remote_db.rs:528` |
| `max_inline_reads_per_lane` | `remote_db.max_inline_reads_per_lane was removed: direct reads have no inline lane limit; remove the key` | `remote_db.rs:531` |
| `pin_read_lanes` | `remote_db.pin_read_lanes was removed: direct reads have no read-lane workers to pin; remove the key` | `remote_db.rs:534` |
| `live_nvme.inline_reads` | `live_nvme.inline_reads was removed: every read runs directly on the calling thread's private ring; remove the key` | `tcp/live_client.rs:130-137` |
| `live_nvme.leased_sync` | `live_nvme.leased_sync was removed from the main line; the only durability is native. Remove the key. Synchronous durability is on feat/nvmeof-extras.` | `tcp/live_client.rs:110-117` |
| `live_nvme.leased_flush_min_frame_bytes` | `live_nvme.leased_flush_min_frame_bytes was removed from the main line; the only durability is native. Remove the key. Synchronous durability is on feat/nvmeof-extras.` | `tcp/live_client.rs:120-127` |
| `live_nvme.leased_durability` other than `native` | `live_nvme.leased_durability was removed from the main line; the only durability is native. Remove the key. Synchronous durability is on feat/nvmeof-extras.` | `tcp/live_client.rs:139-149` |
| `durability.tier` | `durability.tier was removed from the main line; the only durability is native. Remove the key. Synchronous durability is on feat/nvmeof-extras.` | `durability/mod.rs:31-38` |
| `host.durability.tier` | `host.durability.tier was removed from the main line; the only durability is native. Remove the key. Synchronous durability is on feat/nvmeof-extras.` | `tcp/host.rs:57-64` |
| Sui `TH_SYNC_WRITES=true` | panic: `TH_SYNC_WRITES=true: the distributed backend has only native durability. Unset TH_SYNC_WRITES or set it to false. Synchronous durability is on feat/nvmeof-extras.` | `sui.rs:1580-1584` |

Old databases are refused by name too:

| State | Error | Anchor |
|---|---|---|
| Owner catalogue entry or authority with the synchronous tier | `owner host catalogue entry <id> has durability_tier=synchronous; the synchronous tier was removed from the main line. ...` Other databases on the host continue | `tcp/host/catalog.rs:169-174`, `remote_db/authority_lifecycle.rs:355-395` |
| Authority directory with a commit ledger | `commit ledger found for stream <n>; recovery=committed_witness was removed from the main line. ...` | `remote_db/durable_cut.rs:545-589` |
| Authority manifest of the Exact index (formats 6 to 9) or the per-cell mode | `unsupported legacy distributed mode <mode>: use archive/multi-design` | `remote_db.rs:1268-1277`, `remote_db/fencing_generations.rs:83-91` |
| Any other manifest format than 10 | `unsupported distributed authority manifest format <n> (expected 10)` | `remote_db/fencing_generations.rs:92-96` |
| Control region of another version | `control region <path> has version <n>; the hybrid index requires version 7 (...)` | `hybrid/region.rs:376-390` |

## 11. Test surfaces

- Rootless leased fixture on ordinary files:
  `sui::Db::open_remote_with_local_live_fixture` (`sui.rs:842`), with the
  `test-utils` feature.
- Kernel NVMe/TCP loopback CI job (`.github/workflows/rust-tests.yaml:191`).
- NVMe-oF/RDMA runs: the GCP workflow
  (`.github/workflows/gcp-rdma-benchmarks.yaml`).
- Protocol models: `model_tests.rs`, `group_model_tests.rs` (see
  [`MODEL.md`](MODEL.md)).

## 12. File map

`tidehunter/src/distributed/`:

- Coordinator index: `hybrid/` (`position.rs`, `loader.rs` cut fronts,
  `region.rs` control region, `replay.rs` owner-stream merge, `snapshot.rs`,
  `table.rs`, `read.rs`, `decode_pool.rs`, `config.rs`). The native index code
  is in the engine root (`large_table.rs`, `flusher.rs`, `control.rs`,
  `wal_replay.rs`).
- Coordinator: `remote_db.rs` and `remote_db/` (`write_core/`, `pending_read/`,
  `durable_cut.rs`, `fencing_generations.rs`, `stream_positions.rs`,
  `authority_lifecycle/`, `coordinator_lease.rs`, `relocation.rs`,
  `dead_wal_files.rs`, `read_cache.rs`).
- Sui adapter: `sui.rs`, `sui/`.
- Owners: `storage.rs`, `storage/`, `tcp/`, `nvmeof/`.
- Shared: `codec.rs`, `native_publication.rs`, `group.rs`, `types.rs`,
  `durability/`.
- Read and retirement cores: `tidehunter-sync-core/src/`.
- Fabric control: `tidehunter-fabric/`.
