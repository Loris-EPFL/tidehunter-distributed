# Distributed write durability

Paths below are under `tidehunter/src/distributed/`. The durability module is
`durability/` (`mod.rs`, `frontier.rs`, `native.rs`, `tests.rs`). Recovery of
the durable prefix is `remote_db/durable_cut.rs`.

## Decision

Distributed Tidehunter has one write-confirmation contract, that of native
Tidehunter. A batch's receipt is released when its own leased write completes,
so its bytes are in the owner's page cache; no fsync wait is part of that. The
put returns once the batch is applied, and that also waits for earlier batches
that share a key and for an earlier pending `DropCells`.
<!-- changes with #525: same-key order -->

A config with the removed
`durability.tier` key, or with `live_nvme.leased_durability` set to anything
but `native`, is refused at parse (`durability/mod.rs:31-38`,
`tcp/live_client.rs:139-149`). `TH_SYNC_WRITES=true` on the distributed backend
is refused by name (`sui.rs:1580-1584`).

After an owner kernel crash or power loss, confirmed batches above the owner's
synced end can be lost.

| Property | Native |
|---|---|
| Receipt label (`ReceiptDurability::as_str`) | `appended` |
| Receipt released | when the batch's own write completed |
| Put returns | once the batch is applied, after earlier batches with a common key or an earlier pending `DropCells` |
| Waits for fsync | no |
| Background fsync | at a fragment boundary; no age bound by default; at once on request |
| Explicit flush | waits for the durable cut (`remote_db/write_core/control.rs:229`) |

The single-node contract is in the Tidehunter paper (arXiv:2602.01873v2),
sections 3.1 and 5. A write completes without waiting for fsync. It survives
an application crash once it is in the memory-mapped WAL. A background syncer
calls fsync on finalized maps, which covers a kernel crash. An application that
needs more calls flush.

## Packed frames (`frame_packing`)

See [the architecture](ARCHITECTURE.md), section 2. A page write starts at the
page boundary and repeats every byte below its fill point, so a later rewrite
changes only bytes that no confirmed frame owns. Recovery parses exact frame
lengths and stops at the first frame with an invalid shape (`group/packed.rs:1-12`).
The counters `leased_page_bytes` and `leased_pages` count page writes;
`leased_bytes` counts exact file bytes.

## Owner frontiers

Each owner WAL has one frontier and one syncer thread (`value-wal-syncer`,
`tcp/control.rs:511`). Positions are byte offsets in that WAL. The coordinator
reports the contiguous written prefix of a leased extent to the owner, which
checks the frames and publishes them to the frontier.

- **Appended frontier** (`Frontier::appended`): everything below it is
  completely written. Writers may complete in any order; a completion above a
  gap waits in a sorted, bounded buffer. A caller that already orders its
  appends uses `publish_appended`.
- **Synced frontier** (`Frontier::synced`): everything below it is durable.
  Only the syncer advances it, after its sync returned.
- **Syncer**: it captures the appended frontier, syncs without any lock,
  publishes the synced frontier and wakes the waiters. Batches that complete
  during a sync are covered by the next one.
- **When it runs** (`SyncPolicy`): when the appended frontier has passed a
  fragment boundary above the synced frontier, when a flush or a barrier is
  requested, and on stop. `max_unsynced_age_ms` (default unset) adds an age
  trigger. It is a trigger, not a bound: a stalled fsync cannot be interrupted.
- **Flush**: `flush_all(frontiers, deadline)` starts a flush on every log and
  then waits for all of them. One failing log does not hide the others. It is
  the sync behind the owner's non-append controls (`tcp/control.rs:525-548`).

## Recovery invariant

> The stored control region of the coordinator index must name only positions
> inside each owner's **synced** frontier.

A stored region lets recovery skip WAL replay below it. If it named a batch
that the owner then lost in a crash, the index would point at bytes that do not
exist. A confirmation can be ahead of the synced frontier; a stored region
cannot.

**Capture rule.** The snapshot pass computes `stored_head`, the highest of the
head, the `DropCells` floor and the region's earlier value. While the durable
cut is below it, the pass stores and unlinks nothing; the caller syncs through
it and retries outside every snapshot lock (`hybrid/snapshot.rs:311,422-432`).
The pass also lowers each stream's replay start to the owner's proven durable
end (`hybrid/snapshot.rs:509-524`).

An owner that seals a file first does an `fdatasync` and a directory sync
(`storage/file_seal.rs:11-13`). Tests of the rule:
`concurrent_writers_keep_acknowledgements_and_checkpoints_behind_the_device`
and `seeded_crash_model_checkpoints_reference_only_synced_positions`
(`durability/tests.rs`). The seeded test also runs a control that cuts at the
appended frontier and must break the rule.

## Native recovery: durable prefix

Each owner has its own WAL, so each owner can lose a different suffix. Recovery
of each owner alone could keep `{x=2}` (version 1, owner B, synced) and lose
`{x=1, y=1}` (version 0, owner A, unsynced), a state that the database never
had.

**Contract.** Recovery keeps an exact prefix of the coordinator version order:
it stops at the first missing batch. Batches above it are dropped, even if they
were confirmed and survived on their owner. A put need not wait for earlier
batches with no key in common, so a confirmed write can lie above a batch that
never reached its owner. No live cut is persisted.
<!-- changes with #525: same-key order -->

**Config** (`RemoteDatabaseConfig::durable_cut`, `durability/mod.rs:118-139`):
`lag_ms`, default 1000; `lag_bytes`, default one owner WAL fragment for each
owner, summed over all owners.

**Mechanism.**

- **Cut.** The cut of the serving epoch is the minimum of the published floor
  and the synced end of every owner whose last report does not cover all its
  receipted batches. An idle owner does not pin it. The actor thread
  `value-wal-durable-cut` computes it in O(owners). The write path stores one
  atomic for each receipt group and one for each publication pass.
- **Progress.** One poller thread for each owner (`value-wal-durable-{partition}`)
  uses its own connection. While its owner has uncovered receipts, it
  long-polls `DurableProgress` for `min(lag_ms / 4, 5 s)`. The owner answers
  when its synced point advances or at the deadline. An idle owner is not
  polled. On a live stream a report covers only the prefix of the installed
  live root. The background syncer installs that root on a fragment crossing; a
  flush, a fence, a shutdown or a nudge installs it at once.
- **Waiting.** The poller waits in `poll(2)` for the transport, its stop
  eventfd and the deadline; on OFI verbs the transport is the provider CQ wait
  file descriptor (`tcp/progress_wait.rs:1-18`). A wake is never evidence of
  durability. An endpoint without a CQ wait descriptor stops the poller; the
  cut of that owner then stays at its last report.
- **Nudge.** When the oldest floor above the cut is `lag_ms` old, or
  `lag_bytes` were appended above it, the actor asks each lagging owner to sync
  at its next poll, at most once per `lag_ms` for each owner. An explicit flush
  and a relocation copy barrier ask at once. The owner adopts its open leased
  extent, raises a barrier on the log's syncer and answers when a sync round
  has served it. A failed poll repeats the request after a back-off. A nudge
  is a sync trigger, not a bound.
- **Record.** `durable-cut.v1` in the authority directory holds `format: 3`,
  `database` and `truncations: [{epoch, next}]`. It is installed by temporary
  file, fsync, rename and directory fsync. Another format or an invalid format
  field fails the open. It is written at open when the recovered ends change,
  and by offline trim when it forgets a retired generation.
- **Recovery.** Replay starts at the loaded region cut. For each epoch it keeps
  the contiguous surviving prefix and stops at the first missing sequence. A
  recorded `{epoch, next}` rejects every batch at or above `next`. When an
  epoch ends below its recorded end, every newer epoch is rejected and lowered
  to its start in the same record. A recorded end is never raised. If the
  stored index's `stored_head` is above the recovered state cut, open refuses
  before it writes a record.
- **Report.** Open logs `DURABLE CUT RECOVERED: epoch=<e> recovered_end=<r>
  last_persisted_cut=<p|none> missing=<true|false> reason=<gap|older_epoch|none>`
  for each recovered epoch. `missing=true` means that an earlier record named a
  higher end. `RecoveryStats` has `cut_discarded_batches`, `recovered_epochs`,
  `recovered_below_persisted_total` and `epochs_stopped_by_older_total`.
- **Stats.** `durable_cut_stats()` returns `enabled`, `epoch`, `persisted_next`
  (the cut in memory), `reports`, `nudges`, `persists`, `persist_failures`,
  `poll_failures`, `certifications` and `targeted_syncs`.

## Owner-stream recovery

Recovery replays each owner stream from its replay start and keeps the
contiguous valid prefix: every whole, checked frame up to the first missing or
invalid one. A live stream stops there. A defect below the persisted root
position fails the open. A frame that reached the owner WAL is recovered even
if its writer crashed or got an error, when no earlier frame is missing
(`storage/wal_replay.rs`).

A config document that names `recovery` fails at parse with a removal message.
An authority directory with a `commit-<partition>.log` ledger is refused at
open (`remote_db/durable_cut.rs:545-589`).

**Restart durability guard.** After a writeback error the kernel can leave
pages clean although their content never reached the device; a later fsync then
succeeds. Recovery of an unsealed stream therefore writes back, from the bytes
it validated, every frame and skip marker that it accepts above the persisted
root position, and syncs each written file before any root, seal or barrier. A
write or sync error fails the recovery. The cost is paid once per recovery and
is bounded by the uncheckpointed suffix (`storage/wal_replay/recovered_suffix.rs`).

### Crash points

`Recovered` means that the frame is in the contiguous prefix of its owner
stream. The database also stops at the first batch that is missing on any
owner, so it drops a recovered frame above such a batch, confirmed or not.

| Crash point | State of the frame | Result |
|---|---|---|
| The write had not completed | whole, torn or absent | A whole frame is recovered if no earlier frame of the stream is missing. A torn or absent frame ends the scan |
| The write had completed (confirmed or about to be), before any checkpoint | whole, in the owner's page cache | Recovered if no earlier frame of the stream is missing |
| A frame is missing or corrupt, later frames are valid | a hole, then a valid suffix | The prefix before the hole is recovered and the suffix is dropped. Below the persisted root the open fails |
| Owner kernel crash or power loss | frames above the synced end can be absent or torn | The scan ends at the first missing frame. Confirmed batches above it are lost |
| Owner process restart, kernel up | the page cache survives | The same contiguous scan |

## Failures

| Failure | Result |
|---|---|
| Owner process crash, kernel up | Completed writes stay in the owner host's page cache. Recovery replays above the persisted root and drops the batches above the first missing one |
| Owner kernel crash or power loss | Batches above the synced end can be lost although confirmed. The stored control region never starts replay above that end, so the recovered state is consistent, not complete |
| Coordinator crash | Each confirmed batch is in its owner's page cache. An earlier write that did not finish can be absent. Recovery loads the stored control region, replays the owner streams in version order and stops at the first missing batch |
| Connection break, owner process alive, same incarnation, lease valid | The coordinator reconnects, asks how far each open extent is adopted and rewrites only the rest, as identical bytes at identical offsets (`tcp/live_client/resume.rs:1-12`) |
| Connection break with a new owner incarnation, a lapsed coordinator lease or an owner that is not recovery-clean | The database fails and must be reopened |
| `EIO`, `EBADF` or `ENOSPC` while the controller is verified gone | Treated as a connection break (`tcp/live_client.rs:1683-1699`) |
| fsync error | Sticky. The frontier fails, its waiters get `FrontierError::Failed` and later completions are refused. There is no retry |
| Loss of an owner disk | An owner holds the only copy of its WAL. See the runbook below |

## Permanent loss of one owner disk

Each batch goes to one owner, chosen by a hash of its operation id
(`storage.rs:124-132`, `remote_db/write_core/write.rs:459`). Data is placed
over the owners without replication: owners hold no copies of each other.

1. Stop the database.
2. Restore the validator from a Sui snapshot into new database directories, on
   the coordinator and on all owners.
3. Open that database.

Never rebuild only the lost owner.

## Counters (`Frontier::stats`)

- Lag: `lag_bytes`, `lag_batches`, `lag_age`, and `peak_lag_*` sampled at the
  start of a sync. No trigger bounds the lag.
- Syncer: `fsync_calls`, `fsync_failures`, `fsync_bytes`, `fsync_batches`,
  `max_batches_per_fsync`, `batches_per_fsync()`.
- Waits that blocked: `appended_waits`, `appended_wait_ns`, `flush_requests`,
  `flush_waits`, `flush_wait_ns`, `flush_wait_max_ns`.
- Completion buffer: `pending_completions`, `peak_pending_completions`,
  `completion_full_waits`.

## Bounds and queues

| Item | Owner | Capacity | Full policy | Shutdown |
|---|---|---|---|---|
| Out-of-order completion buffer | `Frontier` | `max_pending_completions`, default 4096 | wait; a completion at the frontier needs no slot | `stop` or `fail` wakes blocked writers with an error |
| Syncer | one thread for each owner WAL | one sync in flight | later completions join the next sync | stop, one final sync of the appended frontier, join |
| Parked progress polls | owner progress hub | 16 | the poll is answered at once | the hub answers them and is joined |
| Durable-cut inbox | actor `value-wal-durable-cut` | `owners + 8` messages, at most that many per evaluation | the poller waits; it holds no lock | `Stop` after every poller is joined |
| Durable-cut pollers | one thread for each owner | one long poll in flight | not queued | stop flag, wake and join |
| Lag samples | actor | 256 | the newest sample absorbs new floors and keeps its time | dropped with the actor |

One mutex for each frontier is the only lock of the durability module; no I/O
runs under it. The frontiers are also readable as atomics without it.

## Comparison rule

Compare distributed results only with the native `page_cache` cohort
(`native_pagecache` in `benchmarks/kv-research`). Distributed `native` adds the
owner hop, so it is not a no-network equivalent.
