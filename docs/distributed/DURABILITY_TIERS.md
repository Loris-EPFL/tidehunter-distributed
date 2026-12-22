# Distributed write durability

Code: `tidehunter/src/distributed/durability/` (`mod.rs`, `frontier.rs`, `native.rs`, `tests.rs`). Code for durable-prefix recovery: `tidehunter/src/distributed/remote_db/durable_cut.rs`.
`ReceiptDurability` is an in-memory label. Durable-prefix recovery adds one coordinator file (`durable-cut.v1`, see [Native recovery](#native-recovery-durable-prefix)). It also adds the owner `DurableProgress` request. The wire tag is frozen in `tidehunter/src/distributed/tcp/wire_tag_tests.rs`.

## Decision

Distributed Tidehunter has one write-confirmation contract: native Tidehunter.
A write is confirmed when its own leased write completes, so its bytes are in
the owner's page cache. It does not wait for earlier writes, and no fsync wait
is part of the confirmation. A config with the removed `durability.tier` key, or
with `live_nvme.leased_durability` set to anything but `native`, is refused at
parse with a removal message. `TH_SYNC_WRITES=true` on the distributed backend
is refused by name at `set_native_durable`.

After an owner kernel crash or power loss, confirmed batches above the
owner's synced frontier can be lost. One frontier tracker and one syncer run for
each owner WAL. The coordinator reports the contiguous written prefix of a
leased extent to the owner, which adds it to that frontier. Background fsync
follows the native cadence: when an owner WAL fragment is finalized (the
appended frontier crosses a fragment boundary), with no age bound by default.
Explicit flush is a separate barrier.

| Property | Native |
|---|---|
| Receipt label (`ReceiptDurability::as_str`) | `appended` |
| Confirmation condition | the batch's own write **completed** |
| Waits for earlier writes | no |
| Waits for fsync | no |
| Background fsync | native cadence, no age bound by default; immediately when requested |
| Explicit flush | `native::flush`, `frontier::flush_all` |
| Benchmark cohort (`comparison_cohort`) | `native_pagecache` |

Source of the contract: Tidehunter paper §3.1 and §5
(`papers/parsed/Tidehunter-2026-v2.md`). The writer allocates a WAL position,
copies data into the mmap WAL (page cache), and updates the index without
waiting for fsync. A tracker advances the highest WAL offset below which every
entry is processed. A syncer batches fsyncs. An application crash does not lose
an appended batch; a kernel crash needs the fsync. Applications that need more
call an explicit flush.

## Packed frames (`frame_packing`)

`RemoteDatabaseConfig::frame_packing` (serde `snake_case`) selects the leased
owner-WAL frame layout. An explicit value wins; an absent key resolves to
`pack`. `off` rounds every frame up to one 4 KiB block and starts it on a block
boundary. `pack` writes exact 8-byte-aligned frame lengths back to back and
uses the 4 KiB block page as the write unit: the coordinator appends frames to
an open page buffer and rewrites that page as frames arrive.

Crash rule. A page write starts at the page boundary and reproduces every byte
below its fill point identically. A later rewrite can therefore change only
bytes no confirmed frame owns. Recovery parses exact frame lengths from the
durable root and stops at the first shape-invalid or CRC-invalid frame; zero
bytes are not a frame, so the unwritten tail of the last page terminates the
scan. Counters `leased_page_bytes` and
`leased_pages` report bytes submitted in page writes (not the owner
block-device delta) and the page-write count next to `leased_bytes` (exact
file bytes).

## Frontiers

Positions are byte offsets in the owner WAL. A completed range is `[start, end)`. A frontier is an exclusive end.

* **Appended frontier** (`Frontier::appended`): the highest offset below which every position is completely written. Writers complete in any order (`Frontier::complete(start, end, batches)`). A completion that does not start at the frontier waits in a sorted, bounded buffer until the gap before it closes. Callers that already serialize appends use `publish_appended(end, batches)`. This frontier is the paper tracker.
* **Synced frontier** (`Frontier::synced`): the highest offset below which every position is durable. Only the syncer advances it, after its fsync callback returned `Ok`.
* **Syncer** (`Syncer::spawn`): one thread for each owner WAL. It captures the whole appended frontier. It calls `sync(end)` once, without any lock. Then it publishes the synced frontier and wakes the waiters. Every batch that completed during the fsync is covered by the next call. Group commit needs no per-request queue.
* **Cadence** (`SyncPolicy`, default `SyncPolicy::native(fragment_bytes)`): the syncer runs when the appended frontier is past a fragment boundary above the synced frontier. Native Tidehunter syncs a WAL map when it is finalized (paper §3.1, no other trigger). `fragment_bytes` is the owner storage `fragment_bytes`. Pass it to `DurabilityConfig::frontier_config(start, fragment_bytes)`. The syncer also runs immediately when any waiter exists. `max_unsynced_age_ms: Option<u64>` (config key `max_unsynced_age_ms`, default `None`) is an opt-in extra sync trigger. It is stronger than native. It is not a guaranteed bound (see the failure matrix). It is not part of the native-matched contract. A run that sets it is not a native-matched run and must say so.
* **Waiters** block on condition variables. `wait_appended` waits for the appended frontier. `request_sync` + `wait_flush` is the flush.
* **Flush**: `native::flush(frontier, deadline)` takes the appended frontier at the call. It requests a sync of that frontier. It waits until the synced frontier reaches it. It therefore covers everything appended before the call.
* **`flush_all(owners, deadline)`**: it starts a flush on every owner (`FlushTarget::begin_flush`). Then it waits for all of them against one deadline (`finish_flush`). The fsyncs run in parallel on the owner syncers. The report has one result for each owner. One failing owner does not hide the others. The coordinator implements `FlushTarget` for a remote owner client. Begin means send the request. Finish means await the reply.

## Recovery invariant

> The stored control region of the coordinator index must name only positions inside each owner's **synced** frontier.

Reason. A stored region lets recovery skip WAL replay below it. Assume that a region names an appended-but-unsynced batch. Assume also that the owner then loses that batch in a kernel crash. The index then points at bytes that do not exist. This is the `AcknowledgeBeforeBarrier` fault of `group_model.rs`, moved from the confirmation to the stored region. The rule holds for every native owner. A confirmation can be ahead of the synced frontier, but a stored region cannot.

**Capture rule.** The snapshot pass (`hybrid/snapshot.rs`) computes `stored_head` (the highest of the head, the `DropCells` floor and the region's earlier value) and syncs every owner through `stored_head` before the region can store. When the durable cut is below `stored_head`, the pass defers without storing or unlinking; the caller waits outside all snapshot locks and retries. The region stores only after `ensure_durable_target(stored_head)` passes. A forced relocation follows the same rule. The pass also lowers each stream's replay start to the owner's proven durable end.

How code enforces it. `Frontier::synced()` is a lock-free `Acquire` read of an owner-local offset. The syncer stores that offset with `Release` after the fsync returned. Offsets from different owners are not comparable. Their minimum is not a logical cut. The coordinator expresses the cut in batch versions. Batch versions order all owners. An owner that seals a file also does an `fdatasync` and a directory sync first (see `ARCHITECTURE.md` section 5). Tests: `seeded_crash_model_checkpoints_reference_only_synced_positions` and `concurrent_writers_keep_acknowledgements_and_checkpoints_behind_the_device`. The first test uses 300 seeds. The device persists before the frontier publishes. The crash discards unsynced bytes. A control that cuts at the appended frontier must violate the rule, so the check is not vacuous.

## Native recovery: durable prefix

Config: `RemoteDatabaseConfig::durable_cut` (`DurableCutConfig`: `lag_ms` default 1000; `lag_bytes` default `owners * storage.fragment_bytes`, summed over all owners, that is one owner WAL fragment per owner, the unsynced span after which native Tidehunter syncs a WAL; an explicit `lag_bytes` overrides it; absent means the defaults). The owner syncer already syncs at each fragment crossing, so the byte trigger adds syncs only for an owner that holds the cut back. Recovery always keeps a strict durable prefix.

Problem. One native WAL loses at most a suffix after a power loss (paper §3.1). With one WAL for each owner, each owner can lose a different suffix. Per-owner recovery can keep `{x=2}` (version 1, owner B, synced) and lose `{x=1, y=1}` (version 0, owner A, unsynced). The recovered state is then not a state that the database ever had.

Contract (`durable_prefix`). Recovery keeps an exact prefix of the coordinator version order. An owner power loss or disk damage can lose a suffix of the batches it holds, so recovery stops at the first missing batch in global version order. Batches above it can be lost or dropped, even if they were confirmed and survived on their owner. A write does not wait for earlier writes, so a confirmed write can lie above a batch that never reached its owner. There is no persisted live cut: an explicit flush makes the batches durable on the owners, but a crash compares only recorded per-epoch truncations and the stored region. This is the native confirmation contract (page cache, not fsync).

Mechanism.

* **Cut.** For the serving epoch, `cut = min(published floor, synced end of every owner that holds a receipted batch not covered by its last report)`. The published floor is the exclusive contiguous publication frontier. Aborted versions below it count as covered. An owner is idle when its last report covers all its receipted batches. An idle owner does not pin the cut. The minimum is O(owners). It runs at report cadence on the actor thread, not on the write path. The write path stores one atomic for each receipt group and one for each publication call.
* **Progress.** One poller thread for each owner (`value-wal-durable-{partition}`) uses its own plain connection (counted in `NON_READ_CONNECTIONS`). While its owner holds uncovered receipts, the poller long-polls `DurableProgress`. The wait is `min(lag_ms / 4, 5 s)`. The owner replies after each durable advance or at the wait. The coordinator does not poll an idle owner. `synced` in the reply covers every batch of the stream at or below it (data, namespace and live root synced). On a live NVMe-oF stream, the reply covers only the prefix of the installed strict live root (`synced_end` is the root's end). Recovery rejects a corrupt frame only below that root. Beyond it, recovery stops at the first defect like at a torn tail. A syncer barrier that defers the root inside a fragment therefore reports nothing. The next root install reports everything it covers. The triggers for that install are a fragment crossing, flush, fence, shutdown or nudge. The `Status` handshake is a read-only inventory snapshot and does not flush the owner's logs, so it is not a trigger. A seal bounds the report the same way. Recovery rejects a scan that ends below the sealed end.
* **Progress wait.** The poller's connection is a dedicated progress lane (`Client::connect_progress_shared`). Neither end spins while a poll is parked. The poller waits in `poll(2)` on these events: transport readiness, its stop eventfd and the request deadline. Transport readiness is the socket on TCP. On OFI verbs it is the provider CQ wait fd armed by `fi_trywait`, plus the TCP control socket for peer loss. The owner session waits only while the parked poll is its sole work. It waits on the same transport readiness, on a per-session eventfd, on the listener's shutdown eventfd and on the request deadline. The durable-progress completion path signals the per-session eventfd after it publishes the reply. The signals are: immediate reply, nudge error, worker panic, full or stopped hub, fence or seal retirement, hub stop. A wake never counts as durability. Every wake only starts another sweep. An OFI endpoint without a CQ wait fd fails the lane at connect, before the Status handshake, with `durable progress wait unavailable: …`. Software RxM is one such endpoint, and a provider that refuses `FI_WAIT_FD` is another. An owner whose OFI endpoint has no CQ wait fd refuses each poll before control admission. It sends a correlated `Response::Error` that carries the same prefix and keeps the session open. The coordinator then does not mistake it for peer loss. The poller of a lane that reports this error stops instead of reconnecting. A lost capability after setup (a fatal `fi_trywait` or wait error) is a transport error of the session. There is no alternate TCP progress endpoint for OFI routes without a wait fd.
* **Nudge.** The actor (`value-wal-durable-cut`) keeps bounded samples of the published floor. The oldest floor above the cut is `lag_ms` old, or `lag_bytes` were appended above the cut. In either case, the actor asks every lagging owner to sync at its next poll (`sync = true`). A lagging owner has uncovered receipts and a synced end below the floor. The owner self-adopts a leased extent first. The actor issues at most one nudge for each `lag_ms` to each owner. The first nudge of the epoch is sent immediately. A report does not re-arm it. Without this bound, a lagging peer that prevents the cut from advancing keeps both triggers true. An appending owner would then be nudged once for each poll round trip. On a live stream, the owner then runs one barrier on the request worker. It syncs everything appended and installs the strict root over it. Then it replies at once. The poller takes a nudge at its next poll start, which can be up to `lag_ms / 4` late. Two nudge installs can therefore occur a few milliseconds apart. Over any window T, a pinned owner takes at most ⌈T/lag_ms⌉ + 1 nudge root installs (temp write, fsync, rename, directory fsync). These installs do not run on the write path. A failed poll re-sends the same nudge after a `lag_ms` back-off. On another stream, the owner's syncer runs the sync. The nudge is a sync trigger, not a hard bound. The poll in flight (up to `lag_ms / 4`), the per-owner interval and the fsync add to the lag.
* **Record.** `durable-cut.v1` in the authority directory: CRC-framed YAML (`format: 3`, `database`, `truncations: [{epoch, next}]`). The install sequence is temp file, fsync, rename, directory fsync. The file name stays fixed across formats. A record of format 2 (or any other format), or an invalid format field, fails the open with a named refusal; there is no migration. The record is written only at open, before the new epoch activates, when the recovered ends change, and by offline trim when it forgets a retired generation. The serving actor keeps its cut in memory and does not rewrite the record.
* **Serving cut.** The actor tracks `min(published floor, synced end of every owner with uncovered receipts)` in memory, advances the durable front and wakes `flush_durable`; no record write is on this path.
* **Restart durability guard.** After a writeback error the kernel can also leave pages clean with content that never reached the device. A restarted process reads those frames. A later fsync then succeeds because nothing is dirty. A WAL-replay recovery of an unsealed stream therefore writes back every frame and skip marker that it accepts above the persisted root position. It writes them from the bytes that it validated. The root position is `partition-wal-root-v1` `synced_end`, or the live frontier root. The write of a frame is `CrcFrame::new(payload)` (the checked length and checksum). The write of a skip marker is its header and checked zeros. Recovery syncs each written file before any root, seal or barrier. No byte is read again, so a page evicted after validation cannot change what becomes durable. Any write or sync error fails the recovery, and the owner stops. Cost: one write and fsync of the uncheckpointed suffix above the root position for each recovery. The cost is never on the write path (`storage/wal_replay/recovered_suffix.rs`).
* **Recovery.** Replay starts at the loaded region cut (epochs below it are stored). Per tracked epoch it keeps the contiguous surviving prefix and stops at the first sequence above the expected one; later batches of that epoch are rejected. A previously recorded `{epoch, next}` rejects every batch at or above `next`. When a retained epoch ends below its recorded prior end, every newer epoch is rejected and every existing newer truncation is lowered to its start in the same record. `finish` writes one `{epoch, next}` entry for every served retained epoch and every epoch seen or stopped globally, at its observed end, never above a prior entry. If a serving index's `stored_head` exceeds the recovered state cut, open refuses with the named stored-index error before serving or writing a record.
* **Report.** Open logs one `DURABLE CUT RECOVERED: epoch=<e> recovered_end=<r> last_persisted_cut=<p|none> missing=<true|false> reason=<gap|older_epoch|none>` line per recovered epoch and fills `RecoveryStats::recovered_epochs` (`RecoveredCut`), `recovered_below_persisted_total` and `epochs_stopped_by_older_total`. `missing=true` only when a prior truncation existed and the recovered end fell below it; on the first open of an epoch, `reason=gap` or `reason=older_epoch` marks dropped confirmed batches while `missing` stays false.
* **Scope.** Recovery checks every retained or recorded epoch at or above the loaded region cut. WAL replay is the only history.
* **Stats.** `RemoteDatabase::durable_cut_stats()`: `enabled`, `persisted_next` (the in-memory exclusive cut), `reports`, `nudges`, `persists`, `persist_failures`, `poll_failures`, `certifications` (completed `wait_through` barriers). `RecoveryStats`: `cut_discarded_batches`, `recovered_epochs`, `recovered_below_persisted_total`, `epochs_stopped_by_older_total`.
* **Shutdown.** The service stops after the shutdown checkpoint. Stop signals each poller's stop eventfd. A parked poll then ends immediately without a failed-poll reconnect. The poller closes its session and is joined. Owner shutdown signals the listener's shutdown eventfd before it joins the sessions.

## Owner-stream recovery contract

Main-line recovery is native Tidehunter's rule (paper §3.1). Recovery replays
the owner stream from the replay-from position and keeps the contiguous
CRC-valid prefix: every whole, checked frame up to the first missing or invalid
one. A frame that reached the owner WAL is recovered even if its writer crashed
or got an error before the confirmation. A hole ends the scan; nothing above
a hole is replayed. This is the contract of the native WAL scan
(`tidehunter/src/wal`) and its replay driver (`tidehunter/src/wal_replay.rs`).

A config document that names `recovery` fails at parse with a removal message.
An authority directory that holds a `commit-<partition>.log` ledger is refused
at open, and recovery does not read or remove that ledger.
The durable cut above applies to every retained owner stream.

### Crash-point table

`Recovered` means the frame is in the contiguous prefix of its owner stream at open. Recovery of the database also stops at the first batch that is missing on any owner (see [Native recovery](#native-recovery-durable-prefix)), so it drops a recovered frame above such a batch, confirmed or not. A write is *confirmed* only after its release, so an unconfirmed frame may or may not be recovered, as in native Tidehunter.

| Crash point | Owner stream | Default recovery |
|---|---|---|
| Frame written to the owner page cache, completion not reported | whole frame may be present, torn, or absent | A whole frame is recovered; a torn or absent tail ends the scan there |
| Frame completion reported, receipt not yet released (not confirmed) | whole frame | Recovered |
| Frame released (confirmed), before any checkpoint | whole frame | Recovered |
| Owner reported `EIO` on a submission whose bytes did land | whole frame | Recovered; the write is uncertain, not lost |
| Coordinator crash before it released anything of the epoch | possibly valid frames | Recovered |
| Hole: a frame is missing or corrupt, later frames are valid | hole plus a valid suffix | Prefix up to the hole recovered; the suffix above it dropped |
| Owner power loss above its synced frontier | suffix may be absent or torn | Scan ends at the first missing frame; confirmed batches above it can be lost (the native contract) |
| Owner process restart (new incarnation) | page-cache tail survived | Same contiguous-prefix scan |
| Crash exactly while the scan rewrites an accepted frame | rewrite is idempotent (same bytes, same offset) | Next open accepts the same prefix |
| Recovery reads a frame whose successor is missing | prefix ends there | Prefix kept; no frame above the hole is published |

## Failure matrix

Rows for the
owner assume that the owner WAL is a local file. The NVMe-oF row covers the live
path, where the owner writes the WAL through an NVMe-oF initiator.

| Failure | Native |
|---|---|
| Owner process crash (kernel up) | Every completed write survives in the page cache. Recovery replays the tail above the last durable root. It drops the batches above the first missing one. |
| Owner kernel crash or power loss | Batches above the synced frontier can be lost although they were confirmed. The fragment trigger and the opt-in age trigger decide when the syncer starts an fsync, not a hard bound on the loss window. The stored control region never starts replay above the synced end, so recovery is consistent, not complete. |
| Coordinator crash | Each confirmed batch is in its owner's page cache. An earlier write that did not finish can be absent. Recovery loads the last stored control region and replays the owner streams in version order from the offsets that the region names. Per epoch it keeps the contiguous surviving prefix and stops at the first missing batch; it drops every batch above it and records the exact end. When a retained epoch ends below its recorded end, every newer epoch is rejected and lowered to its start in one record. No persisted live cut exists; a gap below an explicit flush in the live epoch is reported as its recovered end, not as missing. A stored index whose `stored_head` is above the recovered state cut is refused with the named error and must be loaded again. |
| NVMe-oF target crash or target host kernel crash (live WAL path) | Initiator write completion and the target page cache are not durability. Batches not yet covered by the owner's persist barrier can be lost. Reads of the sealed and live route fail until the target restarts and the owner fences and recovers. |
| Coordinator-to-owner connection break (owner process alive, same incarnation, lease valid) | The coordinator reconnects, probes the owner's adopted prefix, and rewrites the unadopted suffix with identical bytes at identical offsets before re-declaring adoption. |
| Coordinator-to-owner break with a new owner incarnation, a lapsed coordinator lease, or an owner that is not recovery-clean | Fail-stop and reopen, as without the resume. |
| The coordinator's NVMe-oF controller is deleted while the owner process and lease stay valid | The engine treats `EIO`/`EBADF` as a data break when the pinned controller is verified not live, evicts the controller and namespace cache, reconnects, and rewrites the unadopted suffix. |
| fsync error | The error is sticky. The frontier fails; waiters get `FrontierError::Failed`; completions are refused. The owner must reopen and recover. A retry is never issued, because a failed fsync can drop dirty pages. The reopened owner is a new incarnation. Its recovery makes the adopted suffix durable (restart durability guard). |
| Owner crash with RF1 | Not tolerated for data on a lost disk. RF1 is one durable owner, not failover. |

Native Tidehunter does not provide cross-batch transactions or failover.

## Runbook: permanent loss of one owner disk (RF1)

Permanent loss of one owner disk under RF1 is equivalent to the loss of the disk of a single Tidehunter database. RF1 has one durable owner and no failover. No other owner holds a copy of the data on the lost disk. Do these steps:

1. Stop the database.
2. Restore the validator from a Sui snapshot.
3. Reopen the database.

Partial rebuild of one owner is not supported. Do not try to rebuild only the lost owner.

## Counters (`Frontier::stats`)

Lag between appended and synced is unbounded by design under the native cadence. Monitor it. The lag counters are `lag_bytes`, `lag_batches`, `lag_age` now, and `peak_lag_*` at the start of any fsync.
The syncer counters are `fsync_calls`, `fsync_failures`, `fsync_bytes`, `fsync_batches`, `max_batches_per_fsync` and `batches_per_fsync()`.
The wait counters show waits that blocked, with the blocked time: `appended_waits`, `synced_waits`, `flush_requests`, `flush_waits`, `flush_wait_ns`, `flush_wait_max_ns`.
The completion buffer counters are `pending_completions`, `peak_pending_completions` and `completion_full_waits`.
`lag_age` of the oldest unsynced position overestimates the age of positions appended during an fsync. Those positions count from the fsync start. Use `peak_lag_*` and `lag_*` to see whether the triggers keep up. Nothing in this module limits lag.

## Bounds and queues

| Item | Owner | Capacity | Full policy | Shutdown |
|---|---|---|---|---|
| Out-of-order completion buffer | `Frontier` | `max_pending_completions` (default 4096, 24 bytes each) | wait; the completion at the frontier never needs a slot, so the lowest unfinished writer always progresses | `stop`/`fail` wake blocked writers with an error |
| Waiters | condition variables | one per caller thread | not queued per request | `stop` releases waiters that cannot be satisfied (`Stopped`) |
| Syncer | one thread per owner | one fsync in flight | later completions join the next fsync | `Syncer::shutdown`/drop: stop, one final fsync of the appended frontier, join |
| Durable-cut inbox (reports, stop) | actor `value-wal-durable-cut` | owners + 8 messages; at most `owners + 8` drained per evaluation | senders wait; no sender holds a lock | sent `Stop` after every poller joined; exits on it or on disconnect |
| Durable-cut pollers | one thread per owner | one long poll in flight per owner | not queued | stop channel (`try_send`) and stop eventfd (level-triggered, never drained), join; a parked poll returns immediately |
| Lag samples | actor | 256 | the newest sample absorbs new floors and keeps its time (age only overestimated) | dropped with the actor |

Locking. One `parking_lot::Mutex` for each frontier (one for each owner WAL, so the lock is sharded by owner). The lock has no I/O and no allocation inside it, and it is the only lock in the module. The fsync callback runs with it released. The frontiers are also mirrored in two atomics for lock-free reads.

## Residual serialization

* One mutex for each owner is taken by each completion, wait, and syncer capture. The critical sections are a few loads and stores.
* One syncer thread for each owner WAL: at most one fsync in flight for each owner. A stalled fsync delays explicit flush waiters without limit. More fsync parallelism for each owner needs a different WAL layout, not this module.
* Different owners sync in parallel. `flush_all` takes the slowest owner, not the sum.

## Benchmark pairing

Compare only within the native cohort (`native_pagecache`; the
`native_async_write` pure-write cohort uses the same `page_cache` boundary).
Distributed `native` still adds the owner hop, so it is not a no-network
equivalent. State the contract next to every number.
