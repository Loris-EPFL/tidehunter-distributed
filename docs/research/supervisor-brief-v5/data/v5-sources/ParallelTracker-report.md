# ParallelTracker report — off-path publication tracker (branch wave3/78-parallel-publish)

Status: A/B in progress. This report is updated when the A/B session ends.

## What was built

Parallel publication (`config.parallel_publication`, env `TH_LAB_PARALLEL_PUBLICATION`)
moves the publisher actor off the write path. Each owner harvester publishes its own
frame inline (`publish_one`), and a single-threaded tracker actor (`tracker_pass` in
`run()`) owns only the durable cut: cursor crossing, aborts, range-gate release,
slot retirement, floor advance.

Default mode (flag off) is behaviourally identical to ccc9b290: every new code path
is gated on `self.shared.parallel` / `config.parallel_publication`; the default
`run_publication`, `finalize_published`, inbox, and drain bodies are unchanged.

### Structure (user-confirmed design)

- Global atomic sequence; per-slot `AtomicU64` CAS with generation (`claim`).
- Disruptor-style gating: the tracker's `advance_cursor` is the only reader that
  finalizes a generation; slot reuse is gated behind the cursor (`FINALIZED` state),
  so a reused slot can never be touched by a stale publisher.
- Per-owner frontiers feed the durable cut; per-slot `dependents: Vec<u64>` mailboxes
  (`SlotData.dependents`) replace the actor's global dependents map in parallel mode.
- No vector clocks, no CRDTs, no epochs, no new mutexes.

### Key components (`publisher_actor.rs`)

- `publish_sequence(core, sequence, work, charges, at_barrier)` — harvester publish:
  DropCells barrier check first (`sequence > range` defers, `Deferred::Overflow` →
  `overflow_error()`, `sequence == range && !at_barrier` → wake + hold back), claim CAS
  (records `parallel_claim_contentions` on loss), partition-charge accumulation,
  `data.pending = Some(PendingExtent)` written under the guard before the Release CAS
  Inserting→Published, coalescing `wake()` after the CAS, outcome install + notify +
  keys take + dependents take under the same guard hold (last slot touch before
  `drop(data)`). No `complete_resolve` here (tracker-only finalization).
- `advance_cursor(core, state, credits)` — capacity-bounded scan: Published → take
  `last_mutation` + `pending` under the slot guard, update `state.upper`,
  `apply_crossed_extent`, `complete_resolve` → credits; Aborted → advance +
  `complete_resolve`; else stop. The tracker is the only caller of
  `complete_resolve` in parallel mode (slot-reuse race resolution, Option 1 below).
- `abort_allocation_parallel` — Allocated→Aborted under state: outcome install,
  notify_all, keys take, dependents take from `SlotData.dependents`, range
  release-if, charge accumulation; NOT finalized (the cursor crossing does that).
- `tracker_pass(shared, core, state, aborts)` — `catch_unwind` body: aborts →
  3-pass loop {`advance_cursor`; range release/re-arm via
  `publish_sequence(..., at_barrier=true)`; `drain_work`}; answers abort replies.
  Returns `TrackerOutcome {result, credits, partitions}`.
- `run()` parallel branch: `tracker_pass` → on Ok: `cut.published(published_next)` →
  `table.advance_applied` → `floor.advance(from, next)`; then `return_slots(credits)`,
  `release_publication(0, &partitions)`, fail-stop on result error,
  `record_tracker_lag(next - published_next)`, `resident_bytes` gauge.
- `drain_and_stop` parallel branch: bounded quiescence wait on
  `harvesters_in_flight` (RAII `HarvestGuard`: Relaxed inc at `publish_one` entry,
  Release dec on Drop), deadline `core.config.timeout`, `thread::park_timeout(100µs)`;
  one final `advance_cursor` + best-effort `return_slots`; fail_requested →
  `finish_failure`; `floor.fail()`; reply; return.
- `publication_settled` (core.rs): resolved → true; non-Durable → false; parallel →
  check own predecessors' `SlotData.dependents` lists (parked = settled, matching the
  default mode's dependents-map semantics); default → unchanged `with_publisher`.
- `pending_encoded_len`: adds `.or_else(|| data.pending...)` (parallel extent size).
- `write.rs` retry digest: `Resolution::Inserting` joins the digest-comparable set
  (claimed generation carries its digest; never reached in default mode).

### Slot-reuse race resolution (Option 1, per advisory)

The advisory blocker: a released caller could retire a slot while a publisher still
touched it. Resolution: the harvester's last slot touch is the dependents take under
the guard hold that covered the Release CAS; `complete_resolve` (which sets FINALIZED
and retires) is called ONLY by the tracker's `advance_cursor` after taking
`pending` + `last_mutation` at each crossing. FINALIZED gates reuse behind the
cursor; credits are never stranded because the complete_resolve that sets FINALIZED
is the same call that retires and returns credits. Option 2 (cursor-gated advance())
was rejected: it strands credits (nobody calls advance() after the cursor moves) and
needs an unpinned recovery cursor value.

Option 1 replicates default mode's invariant exactly (crossing before FINALIZED) with
no new synchronization. The Disruptor-style gating requirement is satisfied
structurally: FINALIZED is the gate the cursor controls (documented in
`advance_cursor`'s doc comment).

### Credit fixes (lock-free, no new mutexes)

- Partition charges: released by the publishing thread per frame
  (`release_publication(0, &partitions)` in `publish_one` / `tracker_pass`).
- Slot credits: returned by the tracker (`return_slots(credits)` from
  `advance_cursor`'s `complete_resolve` results).
- This mirrors default mode's split (publisher `release_publication` + caller
  `return_slots`) without new mutexes.

### Metrics (live_metrics.rs)

sum: `parallel_claim_contentions`, `parallel_publish_one_ns`,
`parallel_publish_one_samples`, `parallel_tracker_lag`,
`parallel_tracker_lag_samples`; max: `max_parallel_dependents`.
Methods `record_claim_contention`, `record_publish_one`, `record_tracker_lag`,
`record_dependent_mailbox` (all Relaxed). `PublishOneTimer` records
publish_one elapsed in `publish_one`'s Drop.

### validate() guard removed (item 8)

`remote_db.rs` `validate()` no longer rejects `parallel_publication`;
`seal_mode_config_tests.rs` now asserts
`parallel_publication_validates_with_the_tracker_lands`.

## Tests (sibling files, never inline `mod tests`)

- NEW `write_core/publisher_actor/parallel_tests.rs` (9 tests):
  1. `parallel_writes_publish_settle_and_drain` — 8 writes ack without the tracker;
     `wait_settled` (all charges zero incl. slots + partitions); values read back;
     counters sampled.
  2. `parallel_pinned_tracker_gates_slot_reuse` — actor_pause pins the tracker;
     capacity-8 fixture; 8 acked writes while pinned; asserts `reuse_next()==0` +
     `retained_slots()==8` (the advisory's slot-reuse test); resume → settle →
     values intact.
  3. `parallel_concurrent_harvesters_across_owners` — 20 threaded writes via
     `Arc<WriteCore>.write` (out-of-order frames across owners).
  4. `parallel_same_key_chain_orders_writes` — deterministic chain + 2 concurrent
     same-key writers; higher sequence wins.
  5. `parallel_fail_stop_mid_insert_answers_the_write` — `fail_publication` hook.
  6. `parallel_abort_crossing_advances_the_prefix` — white-box: allocate →
     `abort_allocation_parallel` → wait Err → `advance_cursor` →
     `published_next == sequence+1`.
  7. `parallel_shutdown_drains_after_acked_writes` — acked writes then bounded
     quiescence shutdown.
  8. `parallel_mixed_batch_dependents_publish_once` — double-predecessor batch;
     claim CAS gives exactly one winner.
  9. `parallel_global_prefix_ack_waits_the_floor` — global_prefix + floor wait.
- `open_tests.rs`: `open_write_reopen_read_under_parallel_publication` +
  `a_crash_with_an_active_generation_replays_it_under_parallel_publication`
  (crash/replay equivalence; both wrap the same helpers the default-mode tests use).
- `pipeline_tests.rs`: `Fixture::parallel()` builder.
- `sequencer/tests.rs`: claim test (concurrent actor).

Threaded tests use `Arc<WriteCore>.write` clones (RemoteDatabase `Sync` unproven —
`DbLock` field); the proven `tests.rs` spawn_put pattern.

Test layout rules honoured: sibling `parallel_tests.rs` + `#[cfg(test)] mod
parallel_tests;` in publisher_actor.rs; no bare sleeps (event-driven waits with
deadlines); assertion messages show values (BK11-4); unique temp paths per fixture
(BK11-2); no crash-consistency step depends on Drop after panic (BK9-1).

## rustguides citations (concurrent code)

- #ed2df6 (Rustonomicon, atomic Release/Acquire hand-offs): the Release CAS
  Inserting→Published pairs with the tracker's Acquire reads (`resolution`/`claim`);
  `HarvestGuard`'s Release dec pairs with `drain_and_stop`'s Acquire load.
- #014caf (Effective Rust, MutexGuard unique access): slot guard holds give the
  harvester exclusive access to keys/dependents/pending; the tracker's guard holds
  give exclusive access to `last_mutation`/`pending` at crossing.
- #ffd530 (Performance Book, Option): `Option<PendingExtent>`/`Option<...>` taken
  with `mem::take`/`.take()` avoid clones on the publish path.

## Validation

- Laptop never builds. Desktop checks via `~/th/chk.sh parallel-publish <tag> <filters>`
  (4 clippy configs + per-filter lib tests).
- pp-trk1 (01:01-01:24): 3 errors (2 unused-mut, 1 mut-required in advance_cursor) —
  fixed.
- pp-trk2 (01:25-01:28): all 20 `parallel`-filter tests PASS (62s); seal_mode_config
  (3), sequencer (8), write_timeline (13) PASS; 3 clippy configs green; 1 clippy
  config failed on 2 test-code lints (unused-mut parallel_tests.rs:331,
  iter-cloned-collect core.rs:1088) — fixed.
- Pipeline state (2026-12-08 ~02:00): queued behind WriteGrouping's wg-ab2 A/B
  (slot1 held by its last invocation d2):
  1. pp-trk3 — quick gate (seal_mode_config sequencer write_timeline parallel) after
     the two lint fixes.
  2. Arm build `~/th/build-arm.sh pp-arm-src arm-pp-78 pp-78` — COMPLETE 01:59
     (build rc=0, `runtime/bin/kv-research` + BINARY.sha256 in place; the trailing
     `rm -rf build` permission errors are docker-root-owned cleanup noise, the
     runtime binary is copied before that step).
  3. pp-trk4 — broad regression: distributed::remote_db distributed::durability
     distributed::tcp copy_durable storage wal (default-mode suites off; the 20
     parallel-filter tests cover on).
- A/B launches after build + checks green: `~/th/pp-ab-inner.sh` (stock bracket +
  rotated ABBA x2, 10 invocations, 8 cells x2 repeats, per-invocation dmesg check),
  extraction via
  `~/th/pp-ab-extract.py` over the run root.
- Commit: one commit on wave3/78-parallel-publish after checks green; push + non-draft
  PR (base wave3/77-write-grouping) only on an A/B win.
- dmesg after lab runs: `Bad page|BUG:|Oops|general protection` must be 0.

### pp-trk4 broad regression (01:38-02:13): 2 failures, both triaged FLAKY under load

- clippy: all 4 configs rc=0. Filters: durability rc=0, tcp rc=0, copy_durable
  rc=0, storage rc=0.
- Failure 1: `copy_durable_pass_tests::a_native_tier_crash_after_a_deferred_pass_
  loses_no_value` (owner WAL `synced == appended` premise, 2613248 vs 3158016) in
  the saturated 620-test `distributed::remote_db` run (rc=101). Evidence it is
  flaky, not a regression:
  - PASSED inside pp-trk4's own later `copy_durable` filter run (rc=0).
  - pp-trk5: 3/3 standalone reruns PASSED (34s each).
  - The test file is unchanged from base; it runs default mode (no parallel
    fixture); the failing assert is an owner-sync timing premise.
  - The same test PASSED under load in InlineSubmit's isub-chk6 full-suite run.
  - My tree adds 18 tests (heavy parallel fixtures) to the suite run, raising
    load versus isub's run — consistent with load-sensitive flakiness.
- Failure 2: `wal::tests::test_wal_tracker_integration` ("final last_processed
  (0) should be > guard position (0)", wal/mod.rs:2368) in the 160-test `wal`
  filter run. Evidence:
  - `tidehunter/src/wal/` is untouched by this branch and by the concurrent
    counter refactor; the test is a pure WAL-tracker latch unit test.
  - pp-trk6: 3/3 standalone reruns PASSED (0.03s each).
  - Prior-tree runs (control-no-io, engine-full) all passed it.
- pp-trk7: full `distributed::remote_db` rerun on the same tree — see below.

### Failure #3 and the base comparison (conclusive)

- pp-trk7 (full `distributed::remote_db` rerun, same tree): 619 passed, 1 failed —
  a DIFFERENT test: `copy_durable_pass_tests::a_failed_progress_poll_defers_the_pass_
  without_re_pointing` (copy_durable_pass_tests.rs:555, "the poller retried after the
  failed progress persist: Timeout"). Its control probes show owner requests taking
  120s against a 60s owner deadline (`handle_ms=120021`, `queue_wait_ms=115012`,
  `blocker=status`) — CPU starvation, not a logic failure. Machine load during the
  runs: loadavg 43-64 (suite saturation + an external flop-testnet chain workload).
- Advisory: two failures in one module across runs could be systematic. Discriminator
  run pp-base-r1: PRISTINE ccc9b290 tree (`git archive` base, rsynced to
  ~/th/src/pp-base, `chk.sh pp-base pp-base-r1 distributed::remote_db`), same machine,
  same conditions: **the base FAILED the same test**
  (`a_failed_progress_poll_defers_the_pass_without_re_pointing ... FAILED`,
  605 passed, 1 failed, rc=101).
- pp-trk8: the same test PASSED 3/3 standalone on my tree (31s each).
- Conclusion: both pp-trk4 failures are PRE-EXISTING load-sensitive timing premises
  in copy_durable_pass_tests (owner sync lag; owner control deadline under
  starvation). Proven for #3 by the base failing it; #1 passed in every context
  except one saturated run (isub in-suite, base in-suite, in-suite rerun, 3/3
  standalone). Not a regression: default-mode code identity was diff-reviewed
  (every default path gated, additive, or byte-identical: apply_crossed_extent ==
  base body, receipt_probe probes the state window in default, sequencer changes
  purely additive, drain_and_stop default body untouched, stopped() checks extended
  not removed).
- Checks therefore stand: clippy 4/4 configs green on the committed tree; broad
  suites green except the two proven load flakes; all reruns green.

### Commit

- `931c6c5da5` "Add off-path publication tracker for parallel_publication" on
  wave3/78-parallel-publish (parent ccc9b290, 14 paths, eval commit namespace,
  agents="*" to include the predecessor ParallelPublishImpl's hunks). Not pushed;
  push + PR only on an A/B win.

## A/B (top benchmark)

- One arm binary (`arm-pp-78`, build rc=0); arms via env only. Main confirmed
  (2026-12-08): default arm = budget0; plus a THIRD stock arm (no write-grouping
  env, fi13 behaviour) so lock removal is measured against both today's budget0
  default and stock behaviour.
  - stock arm: (empty env)
  - default arm: `TH_LAB_SEAL_MODE=work_conserving TH_LAB_PUB_DEFER_FINALIZE=true TH_LAB_PUB_COMBINE_BUDGET_US=0`
  - parallel arm: `TH_LAB_PARALLEL_PUBLICATION=true TH_LAB_SEAL_MODE=work_conserving`
  - COMMON: `TH_LAB_POLL=1 TH_PROBE_WAL_PREWRITE=1 TH_LAB_CALLER_DISPATCH=0 TH_LAB_COORDINATOR_MEMORY_MIB=16384 TH_LAB_CELL_20S=1 TH_LAB_SETTLE=1 TH_LAB_COORDINATOR_CPUSET=0-4,16-20 TH_LAB_OWNER_CPUSET=8-12,24-28 TH_LOCK_WAIT_SECONDS=14400 TH_LAB_CONC_LADDER=1 TH_PERFLAB_MATRIX=abba-ext`
- Cells: abba-write-c1/c2/c4/c8/c16-64-native, abba-write-c16-65536-native,
  abba-point-mixed-c1, abba-read-c16-1024 (8 cells x2 repeats per invocation).
- Schedule: stock bracket + rotated ABBA x2 in one uninterrupted session
  (10 invocations: c1, a1 b1 b2 a2, b3 a3 a4 b4, c2), per-invocation retry x3 and
  dmesg check; scripts `~/th/pp-ab-inner.sh` + `~/th/pp-ab-extract.py`.
- Per arm per run: calls/s, p50, p99, p999, coordinator CPU us/call, claim
  contentions, tracker lag, publish_one time (counter deltas from
  `measurement-read-evidence.json`), dmesg check 0.
- Ship rule: not slower at c1, faster at c4-c16, tests green, guarantees unchanged.

RESULT: pending.

### Evidence pipeline (validated on c1 stock data)

- The evidence's `live_nvmeof.counters` section is the client's PINNED delta list
  (`LIVE_NVMEOF_DELTA_FIELDS` in benchmarks/kv-research/src/runner.rs), which
  predates the parallel counters — the parallel fields are NOT in that section.
- The full `start`/`end` live_nvmeof snapshots in the same evidence file carry
  every field. `pp-ab-extract.py` computes the parallel deltas from them (sums:
  end − start; `max_parallel_dependents`: end snapshot peak) and asserts arm
  isolation: a "parallel" row with zero parallel samples WARNs (flag never
  reached the binary), and a non-parallel row with nonzero parallel counters
  WARNs (arms not isolated).
- Validated on the first completed cells (stock arm c1, abba-write-c16-64-native,
  2/2 ok): calls/s 74553, p50 145.38µs, p99 357.18µs, p999 2389.44µs,
  cpu 60.198µs/call, claims 0, deps 0, no WARN — stock-arm isolation confirmed
  and the whole extraction path (p999 from measurement.api, cpu from sidecar,
  counters from snapshots) works end to end.
- The running binary DOES carry the counters (start/end snapshots prove it); no
  rebuild or session restart needed. b1's first cell will confirm nonzero parallel
  samples (watcher armed; a zero would stop the session per the advisory).

### Advisory resolutions (aggregated review)

- Parallel-arm-isolation assertion: added to the extractor (above) and watched on
  b1's first evidence.
- Single A/B instance: verified — exactly one pp-ab-inner.sh (pid 2198595).
- pp-trk3 fully green: 8/8 steps rc=0, DONE 02:13:54 (sequencer, write_timeline,
  parallel filters + all clippy configs).
- pp-trk8: 3/3 ok confirmed (DONE 02:41:11) — the report's 3/3 claim now verified.
- Epochs snapshot refresh scope: `trim_commit` is the ONLY control-path mutator of
  `retained_epochs`/`positions` (the snapshot fields); `install_callback_starts`
  mutates `callback_starts`, which is not in the FencingSnapshot. The TrimCommit
  refresh therefore covers every mutation — no gap.
- Report caveats to carry into the final numbers: the stock arm has no
  TH_LAB_SEAL_MODE, so parallel-vs-stock conflates lock removal with seal mode;
  the budget0 arm is the clean isolation. Stock n=2 invocations (low-n, bracketing
  only).
- Deferred follow-ups (cannot validate new tests while the A/B holds the slots):
  graceful-shutdown-then-reopen checkpoint variant test; end-to-end abort test via
  `TestHooks.fail_prepared_operation`; dedicated `fence_owner` parallel test.

### A/B session stopped: 65536-cell failure + zombie lab state (2026-12-08 ~03:20)

- c1 attempt 1: the two c16-64 cells PASSED (74553 calls/s stock data above);
  `abba-write-c16-65536-native` failed its results gate: 1.4M measurement puts
  completed, then 100 error/wrong-value outcomes rejected the cell. The 100
  failures are writes that hit the 10s "write outcome not resolved before
  deadline" -> "outcome requires recovery" (write.rs:1270, core.rs:930) —
  sporadic owner-side stalls on the IO-heaviest cell (64KiB values x 1.4M ops
  ~ 89 GB written). Default-mode code is identical to base, so this is not a
  parallel-publish regression; December precedent exists
  (gate/desktop-2026-12-03-2a2a8b78/lockprof/evidence-write-c16-65536-fail-20261204
  + an inconclusive 2g rerun).
- Attempt 2 was slower than attempt 1 even on the previously-passing cell
  (lab state degraded); the session was stopped to free the slot (it could
  produce no usable data while the cell is in the list).
- Isolation run (arm-wg-77 binary, same cell, stock env) DIED before testing:
  PORT-WAIT-TIMEOUT — zombie kernel nvmet targets from the session kill block
  all measurements.
- Zombie state: 5 subsystems `nqn...db-939e7372...-p0..p4-sub-...` (mtime
  02:58:59, inside my attempt-2 window) + ports 1000-1007 (standard
  198.18.0.11-14/127.0.0.1 pairing). Attribution: circumstantially mine (my
  session held slots 1-3 then; no other measurement could run; the 5 subsystems
  match my failed 65536 cell's 5 "live owners"; no Sui replay active; the db
  hash is absent from every recorded-hosts.json, consistent with a killed
  mid-cell run) — but NOT provable from artifacts, so per the advisory nothing
  was removed. Reported to Main with the evidence and the authorized-cleanup
  option (rehearse_kv cleanup_plan+apply_cleanup, configfs-only, scoped to the
  dead run's tag/work, initiator-drain guarded).
- IS76-PAUSE still held; InlineSubmit's resume and my A/B relaunch are both
  blocked on the zombies + the cell decision.
- RELAUNCHED 2026-12-08 03:21:55 per Main's decision: 7 cells (65536 dropped;
  its stock-arm failure recorded above as the separate issue with evidence),
  fresh tags `pp2-*`, fresh out dir `gate/desktop-2026-12-08-pp/pp-ab2`, same
  3 arms and order (stock bracket + rotated ABBA x2, 10 invocations). Session
  pid 2366811 on the desktop, nohup'd; monitor via
  `tail -f .../pp-ab2/run.log` (markers: `=== pp2-*`, `PP2-AB-DONE`).
  Extract at done: `python3 ~/th/pp-ab-extract.py <pp-ab2 dir>` (parallel-arm
  isolation WARNs; start/end snapshot deltas) and `python3 ~/th/pp-ab-verdict.py
  <pp-ab2 dir>` (ship-rule gate; exit 0 = holds). Then push + non-draft PR
  (base wave3/77-write-grouping) only on a win; IS76-PAUSE stays until done
  is reported.

### Parallel-arm verification (pp2-b1 first cell, 2026-12-08 ~05:00)

- The relaunched session's parallel arm is CONFIRMED working: b1's first cell
  (abba-write-c16-64-native, both repeats ok) shows nonzero parallel counters —
  tracker lag avg 14.3 sequences, publish_one avg 13.4µs, dependent-mailbox
  peak 1, claim contentions 0 — and no isolation WARN. The flag reached the
  binary and the harvesters publish inline.
- Early signal vs the old stock-arm numbers on the same cell: 91777 vs 74553
  calls/s (+23%), p50 87.97 vs 145.38µs (−39%), p99 308.87 vs 357.18µs, p999
  1798.63 vs 2389.44µs, coordinator CPU 56.85 vs 60.20µs/call. The verdict
  comparison (budget0 vs parallel, rotated schedule) decides the ship rule;
  these are first-repeat indications only.
- Extractor `tag_of` fixed for the pp2- prefix (run column), redeployed and
  re-verified on b1 data.

## c1 overhead fix (Main decision (b), 2026-12-08 ~09:00)

The first A/B showed c1 at 0.987 throughput (within noise) but **+47%
coordinator CPU/call, consistent across all four runs** — the per-publish
tracker wake made the tracker pass once per frame at one harvester, and the
pass cycles went unamortized. Main's decision: fix the c1 overhead, then a
shorter confirmation A/B.

### Ack independence (Main's confirmation item)

- Code trace: the write ack waits on `slot.done` for `data.outcome`, which
  the HARVESTER installs in `publish_sequence` step (7) (outcome install +
  notify_all) on its own thread — no tracker involvement before the ack.
- Empirical: the pinned-tracker test acks 8 writes while the tracker is
  paused; and c1 p50 was identical across arms (38.66 vs 38.55 µs) — a
  tracker round trip per ack would show.
- The global_prefix/readable visibility wait DOES tie the ack to the floor
  (the visibility contract); it is a cold consumer of the durable cut and
  now wakes the tracker before parking (below), so it never waits on a
  sleeping tracker either.

### The fix (lock-free, no new mutexes)

- `PublisherShared.cursor_backlog: AtomicUsize` + `cursor_wake_k: usize`
  (= capacity/4, at least 1; capacity = max_pending_batches per
  concurrent.rs). `publish_sequence` increments the backlog after the
  Release CAS and wakes the tracker ONLY when it reaches K; `advance_cursor`
  decrements at each Published crossing (AcqRel; the Aborted branch never
  increments). The per-frame wake is gone.
- Wake triggers kept/added for every cold consumer of cursor-gated state:
  (i) backlog ≥ K (batching); (ii) cold consumers — Capture replies are now
  deferred to after the turn's tracker pass (fresh checkpoint cut), Stop /
  drain cross directly in `drain_and_stop`, the readable/global_prefix floor
  wait wakes the tracker before parking, and `wait_settled` (slot credits are
  cursor-gated) wakes it before parking; (iii) slot reuse — the write path's
  ring-occupancy pre-wake (`live + K >= capacity` → wake before the reserve
  can block on cursor-gated slot credits).
- `TestHooks.suppress_backlog_wakes` + new test
  `parallel_gating_wake_prevents_slot_reuse_deadlock`: with backlog wakes
  suppressed the tracker sleeps while a capacity-8 ring fills; the
  gating pre-wake still drives all 12 writes to ack and settle. Without the
  pre-wake the ninth write blocks forever.
- Model tests + full `distributed::remote_db` suite: pp-trk10 (queued).
- rustguides: #ed2df6 (Release/Acquire on the backlog counter and the
  existing CAS chain); #014caf (no new shared state behind locks — the
  backlog is an atomic advisory; liveness comes from the wake triggers, not
  from ordering through it).

### Confirmation A/B (pending gate)

- Cells: abba-write-c1/c4/c16-64-native + abba-point-mixed-c1; arms budget0
  vs parallel; rotated ABBA, 2 rounds per arm (4 invocations, pp3-* tags,
  out dir pp-ab3); arm-pp-78b rebuilt from the fixed tree.
- Ship rule (Main): c1 throughput AND latency within noise AND coordinator
  CPU/call within +10% of budget0; c4-c16 faster. `pp-ab-verdict.py`
  encodes it (medians primary; noise bands 3% throughput / 2% latency from
  the observed spread; CPU gate 1.10).

### Confirmation A/B result (complete 2026-12-08 ~11:03): SHIP-RULE HOLDS

- 4/4 invocations rc=0 first attempt; 4/4 dmesg checks 0; settle load1
  0.75-1.80; all 32 runs ok. Median ratios (parallel/budget0):

| cell | thr | p50 | p99 | cpu | verdict |
|---|---|---|---|---|---|
| write-c1-64 | 0.996 | 0.952 | 0.961 | **0.952** | OK |
| write-c4-64 | 1.065 | 0.907 | 0.843 | 0.887 | FASTER |
| write-c16-64 | **1.218** | **0.744** | 0.900 | 0.864 | FASTER |
| point-mixed-c1 | 1.016 | 0.961 | 0.969 | 0.978 | report-only |

- The wake fix flipped c1: CPU +47% (first A/B) → **−4.8%** (confirmation);
  throughput 0.996 (within noise; per-run spreads overlap: default
  19738-20161 vs parallel 19098-20391); latency improved (p50 −4.8%).
- c16: +21.8% throughput (parallel min 89985 > default max 83692), p50
  −25.6%, cpu −13.6%.
- Isolation evidence in every parallel write cell (publish_one 3.95-12.2µs,
  tracker lag 0.01-19.4 seqs scaling with concurrency); zeros in budget0;
  no WARNs.
- Verdict per Main's ship rule: c1 throughput and latency within noise AND
  coordinator CPU within +10% (actual: −4.8%); c4-c16 faster → **HOLDS**.
- On the win: pushed wave3/78-parallel-publish (931c6c5d + e207fc590e) and
  opened the non-draft PR against wave3/77-write-grouping.

### Batching verification and arm caveat

- Arm caveat: arm-pp-78c was built from the tree before the clippy-only fix
  (the dead `result = Ok(())` assignment removal); the difference has no
  runtime effect (the assignment is dead code the optimizer removes). The
  committed tree is e207fc590e.
- Batched wakes verified from the c1 parallel cell's evidence counters:
  `parallel_publish_one_samples` = 1,400,000 vs `parallel_tracker_lag_samples`
  = 43,752 → **32 publishes per tracker pass = K exactly**
  (max_pending_batches 128 / 4 = 32). With per-frame wakes the ratio would be
  1:1. The arm runs the fixed code; the c1 CPU flip (1.468 → 0.952) is the
  expected amortization of the per-pass fixed cost over K publishes.
- The lag_avg values (0.01 at c1, ~3 at c4, ~19 at c16) are the POST-pass
  residual window (`next − published_next` recorded after the crossing ≈ the
  in-flight concurrency), not a pre-pass backlog — they scale with
  concurrency as expected, and the total (453 over 43,752 passes) confirms
  the 0.01 mean. The batching check is the samples ratio above, which is
  exactly K.

## Closeout (2026-12-08 ~11:20)

- Main's decision: the publication lock comes off the ack path. fi14 carries
  both commits (cherry-picked as 5f1192d5 + 0f1fe79d on top of the prefault
  fix and a comment-only fix in publisher_actor.rs/remote_db.rs). The gate
  runs with `parallel_publication=true`. "You are done; close out."
- PR #262 body corrected (pr_update): the Tests section now states exactly
  what ran where — on the final tree (e207fc590e): clippy 4/4, parallel-mode
  filter 21/21 (incl. both shutdown-drain tests), seal_mode_config green;
  the FULL `distributed::remote_db` suite has NOT been re-run on the final
  tree (last full run was pre-wake-fix: 618/621 — two shutdown regressions,
  since fixed and filter-verified, plus one environmental leased errno=5;
  feature-commit run: 619/620 with the failure proven pre-existing by base
  comparison). Full-suite validation of the final tree continues in the fi14
  gate.
- Correction sent to Main: no full-suite run exists on the final tree; the
  earlier "green except two load flakes" summary described older runs.
- pp-trk14 (the queued full-suite rerun on the final tree) cancelled per
  Main's close-out — the fi14 gate takes the validation role; desktop left
  clean (0 processes, no containers of mine).
- Arm caveat restated precisely: arm-pp-78c was built from the tree
  immediately before the dead-assignment removal that is itself part of
  e207fc590e (clippy-only, no runtime effect).

## RESULT (session complete 2026-12-08 ~08:48; 10/10 invocations, all cells ok, 10/10 dmesg checks 0, settle load1 0.43-3.96)

### Verdict: SHIP-RULE(write ladder) FAILS at c1 — decision goes to Main

Throughput ratios (parallel/budget0, averaged over the 4 runs per arm):

| cell | stock/s | budget0/s | parallel/s | par/b0 | par/stock | verdict |
|---|---|---|---|---|---|---|
| write-c1-64 | 20614 | 19897 | 19632 | **0.987** | 0.952 | SLOWER-FAIL (borderline) |
| write-c2-64 | 31889 | 31803 | 32650 | 1.027 | 1.024 | report-only |
| write-c4-64 | 50617 | 46574 | 49771 | 1.069 | 0.983 | FASTER |
| write-c8-64 | 71929 | 67074 | 73335 | 1.093 | 1.020 | FASTER |
| write-c16-64 | 70480 | 78319 | 91386 | **1.167** | **1.297** | FASTER |
| point-mixed-c1 | 24248 | 23721 | 23251 | 0.980 | 0.959 | report-only |
| read-c16-1024 | 161302 | 160651 | 159414 | 0.992 | 0.988 | report-only |

Latency/CPU ratios (parallel/budget0): c1 p50 0.997, p99 0.994, **cpu 1.468**;
c4 p50 0.936, cpu 1.083; c8 p50 0.865, cpu 1.041; c16 p50 **0.770**, p99 0.956,
cpu 0.952.

### Analysis

- **c1**: throughput −1.3% — WITHIN run-to-run noise (budget0 itself spread
  19539-20468, ±2.3%; parallel 19386-19914; the distributions overlap). Latency
  is a tie (p50/p99 equal). But coordinator CPU is **+47% consistently** (all
  four runs: 74.6-75.1µs/call vs 50.5-51.5) — not noise. Cause: at one
  harvester the ack path pays a wake→tracker-pass→cross round trip per write
  and the tracker's passes burn cycles that a single harvester cannot amortize.
  The strict ship rule ("not slower at c1") fails on the 0.987 throughput
  ratio; the honest characterization is a tie-to-slightly-slower throughput
  with a real c1 CPU cost.
- **c4-c16**: clear wins — +6.9% / +9.3% / +16.7% throughput, c16 p50 −23%,
  c16 cpu −5%. The overlap the design predicts: at c4+ harvesters overlap
  tracker passes.
- **c8 tail**: one spiked run in EACH arm (budget0 a2: p999 13.4ms; parallel
  b4: p99 1.4ms, p999 15.0ms). Both arms spiked → environmental (the flop
  chain workload ran throughout), not parallel-specific. Ex-spike, parallel
  c8 ≈ 78-81k vs budget0 66-74k.
- **Isolation**: every write cell shows parallel evidence in the parallel arm
  (publish_one 4.8-13.4µs, tracker lag 0-14.3 seqs scaling with concurrency)
  and zeros in stock/budget0. The read-cell WARNs are false positives: a pure
  read window has no harvested frames, so publish_one_samples=0 is correct
  (tracker_lag_samples=2 = tracker passes during the window).
- Stock vs budget0 at c1: budget0 is itself 3.5% slower than stock (19897 vs
  20614) — part of the c1 story predates parallel publication.

### Disposition

- No win under the ship rule as written → **no push, no PR**; commit 931c6c5d
  stays local on wave3/78-parallel-publish.
- Options for Main: (a) accept the trade (c1 tie-to-slower throughput, +47%
  c1 CPU; c4-c16 +7-17%) and direct a ship/PR anyway — the rule was set by
  Main; (b) direct a c1-overhead investigation (design change: e.g. coalesce
  tracker wakes at low concurrency, or inline finalize when a single harvester
  is in flight) before a re-run; (c) drop the feature. The A/B machinery,
  arms, scripts and this evidence are reusable for a re-run after any fix.
- IS76-PAUSE: reported done — releasable.
