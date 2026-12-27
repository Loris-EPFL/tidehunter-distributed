# Distributed write durability

Paths are under `tidehunter/src/distributed/`.

## Contract

There is one durability, the single-node one (`durability/mod.rs`):

- A write is **confirmed** when its write to the owner WAL completed: its bytes
  are in the owner host's page cache. No fsync is part of it.
- The put returns once its batch is in the index. It waits for an earlier
  batch only for a `DropCells` that covers its keys.
- **Flush** (`flush_durable`) returns once every version allocated before it is
  published and synced on its owner (`remote_db/write_core/control.rs`).
- A config with `durability.tier`, or `live_nvme.leased_durability` other than
  `native`, is refused at parse. `TH_SYNC_WRITES=true` is refused (`sui.rs`).

A confirmed write is lost if its owner loses its page cache (kernel crash or
power loss) before a sync, or if an earlier write of the order is lost (below).

A process crash keeps every confirmed write that has no unfinished earlier
write. A batch is confirmed when its own page write completes, and each owner
stream has several page writes under way (`PACKED_PAGE_INFLIGHT_DEFAULT`, or
`target_inflight`). So a confirmed batch can sit above an earlier one that is
not written yet: more writes in flight put more confirmed batches there.
Single-node has the same rule: its replay stops at the first record that is not
complete (`wal_replay.rs`).

## Owner sync

Each owner WAL has one frontier and one syncer thread (`value-wal-syncer`,
`tcp/control.rs`; `durability/frontier.rs`):

- **Appended frontier:** everything below it is written.
- **Synced frontier:** everything below it is durable. Only the syncer moves it,
  after its sync returned.
- The syncer syncs when a WAL fragment is finished, as single-node (paper
  §3.1), when a sync is requested, and on stop. There is no age or byte bound.
- A sync error is sticky: the frontier fails, waiters get an error and the
  owner must reopen.
- A new WAL file is preallocated without a sync: its data and name become
  durable with the first barrier that covers its bytes, as single-node. A
  sealed target marker records its file's size, so the file and its directory
  are synced before the marker is published (`nvmeof/live_target.rs`).

## Region store rule

> The stored control region names only synced data.

A stored region lets recovery skip WAL below it. So a store waits, after it
captured the cells and with no lock held, until every version the region names
is published and synced on its owner: its head, each cell's flushed versions
and each relocation copy (`remote_db/write_core/control.rs`
`await_store_durable`). A wait that ends first (timeout or cancel) stores
nothing; the previous region stays and the next check retries. A relocation
store waits for every version allocated when it runs. The store also lowers
each replay start to the owner's synced end and records that end
(`hybrid/snapshot.rs`).

## Durable prefix recovery

Each owner can lose a different suffix of its WAL. Recovery therefore keeps an
exact prefix of the coordinator's version order: it stops at the first missing
batch and drops everything above it, also confirmed batches. A lost batch is
never applied later (`remote_db/durable_cut.rs`, `hybrid/replay.rs`).

- **Cut.** The minimum of the published prefix and the synced end of every
  owner that holds batches not yet reported synced. An idle owner does not
  hold it back.
- **Poller.** One thread per owner (`value-wal-durable-{partition}`). It parks
  until a waiter asks, then sends `DurableProgress` with `sync`; the owner
  answers when its sync round ends, or after 5 s with its current report.
- **Waiters** (region store, flush) ask every owner with unsynced batches, ask
  again each second, and give up at `timeout`.
- **Record.** `durable-cut.v1` (format 3) holds the dropped ends,
  `truncations: [{epoch, next}]`. It is written at open when they change and by
  offline trim. Recovery never raises a recorded end; a retained epoch that ends
  below its record drops every newer epoch.
- A stored index whose head is above the recovered end is refused at open.
- Open logs `DURABLE CUT RECOVERED: ...` per recovered epoch; `RecoveryStats`
  counts the dropped batches.

## Owner stream recovery

An owner keeps the whole, checked frames from its replay start up to the first
missing or invalid one. A frame in the owner WAL is recovered even if its writer
got an error, if nothing before it is missing. A defect below the required end,
the largest of the root's synced end, the replay start and the region's synced
end, fails the open: synced data is lost (`storage/wal_replay.rs`). Recovery
syncs what it keeps above the end already recorded as synced, and the
directory, before it seals the stream, as native's next region store syncs its
value WAL.

Recovery also refuses a missing file between two present ones. This relies on
the filesystem persisting directory entries in order, as ext4 and XFS are
expected to (no test cuts power); POSIX does not promise it.

A directory with a `commit-<partition>.log` ledger is refused at open.

## Failures

| Failure | Result |
|---|---|
| Coordinator process crash | Confirmed writes are in the owners' page cache. Recovery replays them up to the first missing version |
| Owner process crash, kernel up | Completed writes stay in that host's page cache; recovery keeps the prefix |
| Owner kernel crash or power loss | Writes above its synced end can be lost, and every later version with them |
| Connection break, same owner incarnation, lease valid | Resumed; a data path lost with writes outstanding stops the database (`tcp/live_client/resume.rs`) |
| New owner incarnation, lapsed lease, owner not recovery-clean | The database stops; reopen |
| fsync error | Sticky; reopen |
| Lost owner disk | The owner has the only copy of its WAL (runbook below) |

## Lost owner disk

Owners hold no copies of each other (RF1). Losing one owner disk is like losing
the disk of a single-node database:

1. Stop the database.
2. Restore the data from its source (for a validator, a Sui snapshot) into new
   database directories on the coordinator and all owners.
3. Open the new database.

Never rebuild only the lost owner.

## Counters and bounds

`Frontier::stats`: lag (`lag_bytes`, `lag_batches`, `lag_age`, `peak_lag_*`),
syncs (`fsync_calls`, `fsync_failures`, `fsync_bytes`, `fsync_batches`,
`max_batches_per_fsync`), flush waits (`flush_requests`, `flush_waits`,
`flush_wait_ns`, `flush_wait_max_ns`).

`durable_cut_stats()`: `persisted_next`, `reports`, `nudges`, `persists`,
`persist_failures`, `poll_failures`, `certifications`, `targeted_syncs`.

| Queue | Bound | When full |
|---|---|---|
| Durable-cut actor inbox | owners + 8 | the poller waits, holding no lock |
| Poller wake | 1 per owner | the pending wake covers it |
| Parked progress polls on an owner | 16 | the poll is answered at once |

## Comparing with single-node

Compare only with the single-node `page_cache` cohort (`native_pagecache` in
`benchmarks/kv-research`). Distributed adds a network hop.
