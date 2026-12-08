# DurableProgress stall — native-tier gate capture 2 (desktop-2026-12-06-d9630726/stall-capture2)

Build analyzed: fi8 worktree, commit 18d8cd63 (merge of wave3/63-probe-budget; includes #252 stall diagnostics and #253 bounded resume probe). All code cites are `tidehunter/src/distributed/` in that worktree unless prefixed. Evidence: `scratch/Wave3/gate/desktop-2026-12-06-d9630726/stall-capture2/` (results.tsv, detail/, retained/, ANALYSIS.md) plus the first capture `stall-capture/` (fi7 runs, same host and storage stack).

## Verdict

- The stall is a lab I/O artifact that exposes a real engine design defect.

- Trigger (lab): all five owners share one ext4-on-loop0 filesystem backed by one btrfs file, and one evaluate round nudges all of them at once. Under the write burst, every fsync barrier slows to 23-79 s. Host sampler evidence (Q3): loop0 pinned at io_ms=1000/s (100% busy, 68-96 inflight), IO PSI some avg10 52-93%, dirty/writeback 100-220 MiB, backing NVMe nearly idle; at stall end the queue released in the same second the barriers finished.
- Defect (engine): a `DurableProgress` nudge (`sync=true`) runs an unbounded fsync barrier inline on a control worker while holding the Stream slot. That one worker gates every exclusive control (`status`) and, through head-only FIFO dequeue, every request queued behind the gated head. Read-only requests (`status`, resume probes) and write adoptions then miss their client deadlines, the resume episode exhausts its 40-50 s ceiling, and the run fails.
- The request's own contract caps the wait at 5 s (`tcp/durable_progress.rs:19`; client budget `tcp.rs:941-944`). The inline path ran to 79.2 s: ≈16x the 5 s cap and ≈2.6x the poller's 30 s total budget (25 s io_timeout + 5 s capped wait).

Minimal robust fix: move the nudge barrier off the control worker onto the log's syncer thread and park the poll with `Wake::Synced(target)` (detail in Q4). Crash consistency is unchanged by construction.

## Q1. What the owner does inside a `DurableProgress` request

Two paths, split by the `sync` flag (`tcp.rs:790-797`).

### Path A — ordinary long poll (`sync=false`): no I/O, bounded

1. `tcp/control.rs:1497-1561` (arm) calls `durable_progress_poll` (`tcp/control/durable_poll.rs:22-98`).
2. Inventory lookup under a short lock (`durable_poll.rs:38-52`); `wake = Wake::Generation(after)` (`durable_poll.rs:85-87`).
3. If the generation already advanced or the deadline passed: answer now (`durable_poll.rs:88-91`).
4. Otherwise `Park` (`durable_poll.rs:92-97`). The arm releases the admission charge and the control slot, then hands the waiter to the progress hub (`tcp/control.rs:1513-1536`; module contract `tcp/durable_progress.rs:1-8`).
5. The hub thread `value-wal-progress` answers when the log syncer publishes an advance, at the deadline, or with an error on fence/seal/stop (`tcp/durable_progress.rs:273-321`, `Waiter::outcome` `:143-166`). Wait capped at `DURABLE_PROGRESS_MAX_WAIT = 5 s` (`tcp/durable_progress.rs:19`, `capped_wait :29-31`).

A parked poll holds no worker, no slot, no strong log handle. Parked polls are excluded from the slow-request lines (`tcp/control.rs:1193-1198`) and are answered through `deliver` without the completion diagnostic (`tcp/durable_progress.rs:168-180`).

### Path B — nudge (`sync=true`): unbounded inline fsync barrier on the control worker

The coordinator's durable-cut actor nudges lagging owners at most once per `lag` (`remote_db/durable_cut.rs:405-427`, `476-540`); the owner poller consumes the nudge and sends `sync=true` (`remote_db/durable_cut.rs:1075-1078`). On a live stream the poll runs one barrier **here**, on the control worker (`tcp/control/durable_poll.rs:17-21`, `58-87`):

1. `log.self_adopt_live_extent()` (`storage.rs:1744-1779`) — in-memory adoption scan of the open extent.
2. `log.persist_live_progress()` (`storage.rs:3437-3465`) — no-op when the report already covers the appended end; otherwise `persist_scope(PersistScope::Appended, RootPolicy::Barrier)` (`storage.rs:3561-3567`) → `persist_scope_inner` (`storage.rs:3634`):
   - capture under the state lock (brief) (`storage.rs:3672-3745`);
   - **`persistence` mutex held across all I/O below and the publication** (`storage.rs:3665`);
   - per-file `fdatasync` loop over the WAL files in `[start, end)` (`storage.rs:3796`; fdatasync semantics `storage.rs:541`);
   - namespace witnesses: create + fsync + directory sync per file (`storage.rs:3586-3630`, called at `:3805`);
   - live root write + sync (`storage.rs:3811-3813`);
   - publication under the state lock: `durable_end`, `live_root_end`, and `progress.synced` only when the root installed or the stream is not live (`storage.rs:3817-3855`; strict-root rule `storage/durable_progress.rs:14-17`).
3. For a non-live lagging log: `frontier.request_sync()` (`durability/frontier.rs:508-520`) — raises syncer demand, **never blocks** — and `wake = Wake::Synced(target)` (`durable_poll.rs:70-84`).
4. Answer now if ready, else park with the deadline (`durable_poll.rs:88-97`).

**Which wait can last tens of seconds:** only the Path-B barrier — either the nudge's own `fdatasync`/witness/root fsyncs on a stalled device, or the wait for the `persistence` mutex (`storage.rs:3665`) behind another holder's fsync (the log's background syncer `storage.rs:3507-3546`, a grant close-sync, a flush barrier, or fence/seal `persist_live_root` `storage.rs:3422-3430`). Everything else in the arm is bounded: inventory/state locks are brief, the hub wait is ≤ 5 s, `request_sync` does not wait.

A second unbounded inline barrier exists but was not implicated here: `CheckpointPosition` runs `persist_wal_through_profiled` — "the slow file barrier" — on its worker (`tcp/control.rs:2558-2605`, esp. `:2568-2578`).

## Q2. Why a long `durable_progress` blocks `status` and everything else

Scheduling facts (`tcp/control.rs`):

- Four workers (`CONTROL_WORKERS = 4`, `:59`) drain **one** FIFO (`:1314-1317`).
- `next_work` considers **only the FIFO front** (`:1251-1271`):
  - a running exclusive control blocks all dequeue (`control_active`, `:1257`);
  - a Control-class front (everything not stream/maintenance/export/sealed-replay: `status`, `fence`, `seal`, `stats`, …) is runnable only when `active_appends == 0` (`:1270`);
  - while the front is gated, workers park and **later requests — including stream-class ones — are never examined** (`:1272-1286`). The recorded head-of-line blocker is the front request name (`:1276-1284`), which is why every queued line shows `blocker=status`.
- A dequeued request holds a `Slot` for its whole handling (`:1004-1014`). `WorkClass::Stream` counts in `active_appends` (`:1097-1099`), released on drop (`:1114-1131`).

Mechanism of the observed stall:

1. The inline nudge (Path B) is a Stream-class request. It holds its slot — and therefore `active_appends ≥ 1` — for the whole barrier (47.9 s / 79.2 s).
2. Every `status` request (Control class) therefore cannot dequeue (`:1270`). The status poller enqueues one every 10 s on a fresh connection (`id=1`), so up to 3-4 gate the FIFO.
3. The first `status` becomes the FIFO front. Head-only dequeue means the write connection's `adopt_live_extent` (Stream class) and the resume probes behind it are never dequeued either — head-of-line blocking. Observed: `queue_wait_ms` 9.7-69.1 s with `blocker=status` on 30 of 35 slow lines (ANALYSIS.md).
4. Client deadlines then expire in this order: write-worker control request (io_timeout = 25 s; `AdoptLiveExtent{lease_next=false}` budget `tcp.rs:955`, resume ceiling `2 x io_timeout` ≈ 50 s confirms the 25 s value, `tcp/live_client/resume.rs:65`, `378-405`); resume probes (10 s exchange budget, `resume.rs:738-768`, `916-943`); the durable-cut poller itself (io_timeout + ≤ 5 s, `tcp.rs:941-944`) — its connection closes while the owner still holds the request ("peer closed the session with 1 accepted requests outstanding" in the owner logs).
5. The owner process itself stays healthy: the inline `SessionProbe` handshake and lease renewals bypass the FIFO entirely (`tcp/reactor_reply.rs:50-73`; `tcp/reactor.rs:2113-2127`; contract `tcp.rs:898-904`), and resume `session` steps answered in 0-5 ms during the stall. Only FIFO-dispatched work stalled. A connection-level gate also holds non-append requests while that connection has active appends (`tcp/reactor.rs:2143-2145`), and a full 4-deep adoption lane stops the read sweep (`tcp/reactor.rs:65`, `2046-2053`; merge `:1719-1729`).

## Q3. Timeline of the failing owners (retained logs, epoch-ms wall clock)

### f8-1 (all five owners; partition 0 = node-0 shown)

| t (epoch-ms) | event | source |
|---|---|---|
| ≈067994-068242 | cut actor nudges all 5 owners in one evaluate round; each owner dequeues `durable_progress` (`queue_wait_ms=0`, `fifo_depth=1`) and starts the inline barrier | node-*.owner.log slow lines (end 115934-115940, handle 47698-47940); `durable_cut.rs:476-540` |
| ≈068128 | partition-0 write worker submits its outstanding control request (25 s budget) — start time inferred from the break (093128 − 25000) | `container-client.log` break; identity unresolved (Open items) |
| 068872-072098 | adopt probes on the write connection still handled in 0 ms (FIFO front, stream class) | node-0 probe lines |
| 078495 / 088502 / 098512 | status poller enqueues `status` (10 s period, fresh connection); gated by `active_appends > 0`, becomes FIFO front | drained lines: `queue_wait` 37448/27441/17431 at t=115943 |
| 083129 / 093133 / 103137 | write-connection adopt (`id=817`) and resume probes (`id=2`) enqueue; queued 12.8-32.8 s | drained lines |
| 093128 | write worker's `progress_session` deadline expires: "remote operation deadline expired" (`tcp/reactor.rs:1305-1311`, `tcp/reactor_wait.rs:29-30`); original break recorded (`resume.rs:340-352`) | `container-client.log` |
| 093133-096226 | resume `session` steps per partition: inline `SessionProbe`, 0-5 ms, outcome ok — owner processes alive during the stall | `container-client.log` |
| 093133-116231 | resume `probe` steps (`AdoptLiveExtent{close:false}` → FIFO): each waits its 10 s budget and errors, except partition 3 (enqueued 106231) | `container-client.log` |
| 115934-115940 | device backlog clears; all five barriers finish within 6 ms of each other | node-*.owner.log |
| 115943-115947 | FIFO drains in < 15 ms: 3x `status` (handle 0-12 ms), 3x `adopt_live_extent` (handle 0); partition-3 probe answered at 115947 (elapsed 9716 ms < 10 s budget) → its resume completes (`data`/`declare`/`bound` ok) | owner + client logs |
| ≈116000+ | partitions 0,1,2,4 probes already errored → resume fails: "write core requires recovery"; run FAIL at measurement end; 1298001 error/wrong-value outcomes | `container-client.log` |

### f8-4

Same pattern, deeper: all five owners stall 79.2-79.3 s (p0 end 668595, p1 668500, p2 668593; `queue_wait=0`), `status` queued up to 69.1 s (`blocker=status`); break on owner 1 at 609901 (`age_ms=20008` to the join at ≈629909); 1289446 error outcomes.

### f8-2, f8-5, f6-1, f6-2

- f8-2: barriers 23.5-23.7 s on all partitions; failure class quiesce-timeout — the 5 s bench quiesce wait expired inside the stall; later `seal` at 418-483 ms shows the device recovered.
- f8-5: barriers 44.3-44.5 s; a follow-up nudge at 922197 took 278 ms (recovery).
- f6-1/f6-2 (F6 arm, d9630726, without #252/#253): owner logs carry no control diagnostics (0 slow lines), but the same two failure classes appear. ANALYSIS.md: F8 4/8 failed, F6 2/4 failed → the stall predates PR #252/#253; those PRs changed resume/probe budgets only.

### Attribution: fsync/writeback, not a lock wait

Evidence for device time:

1. **Cross-process simultaneity.** Five separate owner processes (separate PIDs, logs, `persistence` mutexes) stall with near-identical start (spread 248 ms, f8-1) and finish within 6 ms (f8-1) / ≈100 ms (f8-4). No engine lock is shared between owner processes; the only shared resource is the storage stack.
2. **One shared device.** Host (verified over ssh): a single `/dev/loop0` (`/var/lib/th-reh/img/lab-ext4.img`) mounted ext4 at `/var/lib/th-reh/ext4`; root is btrfs (`compress=zstd:1`, `discard=async`); `vm.dirty_bytes=268435456` (256 MiB), `dirty_background_bytes=67108864` (64 MiB), `dirty_expire_centisecs=3000`, `dirty_writeback_centisecs=1500`. Every owner WAL file, the coordinator state and the lab fixture live on this one mount; all fsyncs serialize through one ext4 journal (jbd2) and one loop workqueue into the backing file's writeback.
3. **Baseline vs stall on the same stack.** The identical barrier on healthy runs of the same host: 0.43-1.68 s (first capture, fi7 runs) and seal 0.46-0.51 s (f8-3/f8-6). During stalls: 23-79 s — a 14-79x amplification consistent with global dirty-page throttling (`balance_dirty_pages` at the 64/256 MiB marks) draining through the single loop device, on a host right after a reboot (cold caches).
4. **Owner processes stayed healthy.** Inline `SessionProbe`/renewal replies took 0-5 ms during the stall; stream-class requests at the FIFO front were handled in 0 ms. Not CPU starvation, not a deadlock.
5. **No kernel faults.** Host journal 20:06-20:12 on Dec 6: no I/O errors, no hung-task warnings, no btrfs/loop/ext4 complaints. The device was slow, not broken.
6. **Direct device measurement of the stall (host sampler).** The lab's `HostSampler` writes 1 Hz host samples to `/dev/shm/perflab-host-samples/<case>.jsonl` (perflab.py:962-1002: `nr_dirty`/`nr_writeback` from `/proc/vmstat`, `/proc/pressure/io`, `diskstats` for loop0 and nvme0n1). All twelve stall-capture2 files are still on the desktop. f8-1: dirty jumps 0.6→158.7 MiB in one second (write-burst start), then loop0 io_ms holds 999-1001 ms/s (100% busy) with 68-96 inflight for the whole 47 s; nr_writeback stays 101-171 MiB; io PSI some avg10 climbs 0.2%→64%. f8-4: the same signature for 77 s (loop io_ms=1000 from t+11 s to t+88 s; io_some peaks 93.5%; dirty 160-220 MiB). In both, at the second the barriers finish, dirty collapses (f8-1: 149→33→81 MiB), writeback drops to 0, loop io_ms falls 1000→326, and nvme io_ms rises 3→143 ms/s: the shared loop0 queue drained and released the barriers.
7. **Passing-run control (f8-3, same stack).** In its write phase dirty oscillates 20-230 MiB, but loop0 io_ms stays 170-360 ms/s (17-36% busy), nvme io_ms 60-180 ms/s (backing device active) and io_some ≤5.4%: the device kept up, the nudge barriers took 0.4-1.7 s, the run passed. The failing runs differ only in that loop0 saturated for tens of seconds.

The attribution — device/stack writeback saturation, not an engine lock wait — is evidence-backed (items 1-7). Three refinements remain inference-grade: (a) within one owner, the retained data cannot split the 47.9 s between the nudge's own `fdatasync`/witness/root fsyncs and the wait on the `persistence` mutex (`storage.rs:3665`) behind the syncer's fsync; both are device time and the fix is the same, and splitting them needs `WriteTiming` stage samples exposed through `PartitionStats`/`ConnectionProfile`, which the cells did not capture (`--no-profile`). (b) The kernel-layer ranking is open: the near-idle backing NVMe (0-21 ms/s) while loop0 is pinned at 100% points at the loop0/backing-file layer — single loop workqueue, per-request flush serialization, dirty throttling on the backing inode — rather than raw NVMe throughput; blktrace would rank the layers. (c) The alternative theory that teardown released the wait does not hold: saturation is continuous across the whole stall and releases exactly where dirty collapses; the barriers finished (115934-115940) before the coordinator's last resume step (115947) and before teardown (≈116000+); killing a process cannot complete an in-flight `fdatasync`; and five owners finishing within 6 ms matches one shared queue draining, not five independent releases.

## Q4. Engine design issue or lab artifact? Minimal robust fix.

**Both, with a clear split.** The lab stack is the trigger; on production native-tier hardware (real NVMe / NVMe-oF) the same barrier costs milliseconds and the stall would be rare — but any fsync slower than the client deadline reproduces it, because the engine converts one slow durability wait into owner-wide head-of-line blocking and then into resume failure. The design defects:

1. **Unbounded inline barrier under a bounded-wait contract.** The nudge runs `persist_scope(...Barrier)` on a control worker (`durable_poll.rs:58-87`) while the request contract caps the wait at 5 s (`tcp/durable_progress.rs:19`; client budget `tcp.rs:941-944`). A 79 s reply arrives after the client gave up at ≈30 s — the work is wasted and the slot stayed gated the whole time.
2. **Head-only FIFO + exclusive Control class.** One Stream slot held across fsync gates every Control-class request (`control.rs:1270`); a gated Control front blocks stream requests behind it (`control.rs:1254-1286`). Read-only, memory-only handlers (`status` `control.rs:2689-2691`) share the lane with lifecycle barriers that need quiescence.
3. **No lane separation for probes.** The resume probe (`AdoptLiveExtent{close:false}`) is a FIFO request; during a storage stall it cannot answer inside its 10 s budget even though it reads only in-memory adoption state (`resume.rs:738-755`).
4. **Simultaneous nudge fan-out — the trigger amplifier.** One evaluate round pushes every lagging owner to `nudge` in the same round (`durable_cut.rs:531-534`), and an epoch's first nudge fires immediately (`may_nudge`: `last_nudge` is None, `:419-427`). When the write burst starts, all five inline barriers begin within ~250 ms and serialize on the single loop0 queue — the fan-out helps create the saturation that produces the 24-79 s barriers. Staggering nudges (one owner per round) or bounding the first-nudge backlog removes the lab trigger; it does not fix defects 1-3.

### Recommended minimal fix: nudge barrier joins the syncer; the poll parks

In `durable_progress_poll` (`durable_poll.rs:58-87`), replace the inline `persist_live_progress()` call with: enqueue a Barrier-policy persist request to the log's existing syncer thread (the syncer already runs `persist_scope_with`, `storage.rs:3507-3546`, and the frontier machinery already carries demand: `request_sync` + `wait_flush`, `durability/frontier.rs:508-535`), capture `target = appended_end` at nudge time, and park the poll with `Wake::Synced(target)` — the exact wake the non-live path already uses (`durable_poll.rs:70-84`). The hub answers when the syncer's barrier publishes (`storage.rs:3848-3855`: `progress.synced` moves only after file, namespace and root syncs succeed and the root is installed), or at the ≤ 5 s deadline with the current report.

Why this shape:

- **Crash consistency: unchanged by construction.** The same `persist_scope(PersistScope::Appended, RootPolicy::Barrier)` runs — same fsync sequence (WAL fdatasync, namespace witnesses, live root), same publication order under the state lock, same failure poisoning (`persist_scope_with`, `storage.rs:3569-3583`). A crash mid-barrier leaves exactly the state it leaves today: root not installed → sync publishes nothing → strict-root rule (`storage/durable_progress.rs:14-17`) keeps the report at the enforced prefix. No durability guarantee is added, removed, or reordered; only the thread that waits changes.
- **The contract is restored.** Reply time becomes ≤ 5 s + reply latency; the wait happens in the hub thread that exists for it. The coordinator's cut simply lags while the device lags — which the Tracker already models (`pinned`/`lag`, `durable_cut.rs:476-540`) and the poller already tolerates (re-poll, reconnect on error, `durable_cut.rs:1075-1120`).
- **Head-of-line blocking disappears for this path.** The nudge no longer holds a Stream slot across fsync; `active_appends` drops when the poll parks (the park path already releases admission and slot, `control.rs:1513-1536`), so `status`, adoptions and probes flow.
- **Small change surface:** one call-site swap in `durable_poll.rs`, one syncer-side request type (a barrier demand on the frontier, reusing `demand_end`/`syncer_cv`), and the hub wake already exists.
- **It restores the engine's own thread contract.** The syncer's documented role is "flush (slow disk work; never runs on network or request threads)" (`durability/frontier.rs:916-919`). The inline nudge barrier violates it; the parked nudge honors it.

Crash-consistency impact of the fix: none (above). Residual risks:

1. The barrier now queues behind the syncer's cadence; if the syncer is stopped/exited, the queued barrier must answer the poll with the retryable `Stopped`/`Failed` class — both error paths exist (`tcp/durable_progress.rs:143-166`, `FrontierError` handling in `durable_poll.rs:100-122`).
2. Two Barrier persists (nudge-queued and syncer's own) serialize on the `persistence` mutex — same contention as today, now both on the syncer side; no new lock ordering.
3. The coordinator sees cut lag up to the barrier duration during device stalls. That is the designed behavior of a lagging owner; certification reports it (`DURABILITY_TIERS.md` progress section).
4. Tests: extend `tcp/durable_progress_tests.rs` and the progress-wait lane tests with "barrier outlives max_wait → reply is the current report; slot released at park".

What this fix does not remove: with the barrier on the syncer, a 24-79 s device saturation still lags the durable cut and can outlast the 5 s measurement-end quiesce wait (the f8-2/f6-1 failure class). The native tier acknowledges at the page cache; its syncer runs on fragment finalization and on demand, with no age bound and no backpressure (`durability/native.rs:3-17`; `max_unsynced_age_ms` is opt-in; syncer loop `durability/frontier.rs:953-967`). The engine therefore cannot bound a device that is tens of seconds behind — a lab capacity limit, not an engine fault. `CheckpointPosition` also remains a second worker-side fsync path (`control.rs:2558-2605`): not exercised by this workload (its callers are tests only), but the same amplification is available through it; bound or move it the same way when that path is next touched.

### Rejected alternatives

- **Reply immediately with the current frontier and let the coordinator poll.** Breaks the nudge contract (the reply is supposed to cover everything appended at nudge time) and moves the lag into every cut; the poller would need new retry logic for unchanged outcome. Larger blast radius for the same effect.
- **A separate never-blocked lane for `status`/probes.** Plausible hardening (status is memory-only, `control.rs:2689-2691`), but it changes exclusive-barrier semantics that fence/seal rely on, and it does not fix the wasted 79 s barrier or the poller's own timeout. Do it only as a follow-up if probes still miss budgets after the syncer fix.
- **Bound the inline wait with a deadline and park on expiry.** Keeps the inline fast path but adds a second completion path (worker-vs-hub race on the same waiter) — more complexity than moving the barrier to the syncer, which already owns bounded syncs.

## Parent question: shared resource and locks held across the fsync

**Shared resource (cross-owner simultaneity):** not a coordinator-side lock — owners are separate processes and the coordinator kept working during the stall (it logged resume steps and enqueued status every 10 s). The shared resource is the single storage stack under `/var/lib/th-reh/ext4`: one ext4 mount on one `/dev/loop0` (dio=0), whose backing file `lab-ext4.img` is a NOCOW file on the btrfs root (`zstd:1`, `discard=async`), with the global dirty-page throttle (`dirty_background_bytes`=64 MiB, `dirty_bytes`=256 MiB) shared by every writer into that backing file. Each barrier fsync traverses: ext4 journal commit (jbd2, one per mount) → loop0 workqueue (one per device) → backing-file page cache → btrfs → NVMe, under one queue. Five simultaneous barriers plus five background syncers plus coordinator writes serialize there. [INFERENCE] The retained logs cannot rank jbd2 commit vs loop flush vs btrfs writeback inside that path; the simultaneous start/end across five processes identifies the device queue, not any single layer or any owner-local lock.

Sampler refinement (Q3 items 6-7): during the stall loop0 was pinned at io_ms=1000/s with 68-96 inflight while the backing nvme0n1 sat at 0-21 ms/s — the chokepoint is the loop0/backing-file layer, not raw NVMe throughput.

**Locks held across the fsync (within one owner):** yes. The log's `persistence` mutex (`storage.rs:3665`) is held across the per-file fdatasync loop (`:3796`), the namespace-witness create/fsync/dir-sync sequence (`:3805`), the live-root write+sync (`:3811-3813`) and the publication (`:3854`). Requests that need it: the same log's background syncer (`storage.rs:3507-3546`), grant/close syncs, flush-barrier controls, and fence/seal `persist_live_root` (`storage.rs:3422-3430`). So inside one owner a slow barrier also stalls the syncer and vice versa — secondary here, because cross-owner simultaneity points at the device first. The control-FIFO queue mutex and the `active_appends` counter (`control.rs:1251-1312`) are not held across the fsync, but the Stream slot accounting is, and that is what converts one slow worker into owner-wide blocking.

## Open items

1. **Identity of the write worker's request out at ≈068128 (expired 093128).** Unresolved from the retained logs: no `checkpoint_position` line and no `adopt_live_extent` line with a large `handle_ms` exists, so the request never completed through the FIFO inside the capture window. Two candidate paths: (a) a position proof — effectively ruled out for this workload (`Client::checkpoint_position` callers are tests only, `tcp/checkpoint.rs:26-38`); (b) a request held at the connection level before enqueue — the non-append gate (`tcp/reactor.rs:2143-2145`), the full 4-deep adoption lane (`:2046-2053`), or byte credits (`:2040-2044`) — dropped when the client closed at 093128, or completed after the retained log cut. The one capture that settles it: `OwnerTimelineArm` (Request tag 7, `tcp.rs:772-773`; handler `tcp/reactor.rs:2152-2177`) armed on the owner during a stall — it records ControlReceived and per-request outcomes (kinds 33/34/36/44) — plus `ConnectionProfile` diagnostics on the writer client.
2. **F6-arm stalls are inferred, not observed.** Build d9630726 lacks #252 diagnostics; its two failures match the same classes (quiesce-timeout, live_resume) and the same host, but the owner logs are silent.
3. **Device-layer ranking** (jbd2 vs loop flush vs btrfs writeback) needs in-stall `fio`/blktrace or `WriteTiming` samples; the lab runs `--no-profile` for these cells.
