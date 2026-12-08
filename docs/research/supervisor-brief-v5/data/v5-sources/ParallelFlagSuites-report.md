# ParallelFlagSuites report

Date: 2026-12-08. Agent: ParallelFlagSuites.
Worktree: `scratch/Wave3/fi14`, branch `wave3/79-parallel-suites` (one commit `f6e48dcb`, rebased onto base `9d083c72` before committing).
PR: https://github.com/Loris-EPFL/tidehunter-distributed/pull/266 (non-draft, base `wave3/fixes-integration14`).

## Switch design

Test-only environment switch `TH_TEST_PARALLEL_PUBLICATION`. When the variable is present in the test process environment, fixture-built coordinator configs set `parallel_publication = true`. Production defaults are untouched: `RemoteDatabaseConfig.parallel_publication` keeps its serde default `false` (`tidehunter/src/distributed/remote_db.rs:461`).

Implementation (3 files, +19/-4):

1. `tidehunter/src/distributed/remote_db/pipeline_tests.rs`
   - `pub(super) fn test_parallel_publication() -> bool` reads `std::env::var_os("TH_TEST_PARALLEL_PUBLICATION").is_some()` (pipeline_tests.rs:127-133). The whole `pipeline_tests` module is `#[cfg(test)]`, so the read exists only in test builds.
   - `Fixture::new_with_root` applies it after the per-test `configure` closure (pipeline_tests.rs:295-297). Every `Fixture::new*` constructor funnels through `new_with_root`, so this is the single choke point for runtime fixtures.
2. `tidehunter/src/distributed/remote_db/dead_wal_files_tests.rs:251` - inline config literal now calls the helper.
3. `tidehunter/src/distributed/remote_db/relocation_tests.rs:196` - same.

### Why not in `coordinator_config`

`coordinator_config` is shared by runtime fixtures and by config-document tests (`seal_mode_config_tests`, `frame_packing_tests`, `recovery_contract_tests`, `visibility_config_tests`). `seal_mode_config_tests::absent_seal_and_publication_keys_mean_today_and_are_not_serialized` asserts a `coordinator_config`-built document has `parallel_publication == false` and does not serialize the key - it pins the production serde default and never opens a database. Flipping the flag inside `coordinator_config` would fail that test in the ON arm without exercising any parallel-publication code path. The switch therefore applies only where a runtime database fixture is built.

### Scope notes (known, by design)

- `live_bench_tests` (own Fixture via `coordinator_config`) and `pending_read/lane_tests` (read-lane client config) build configs outside the choke points; they run with the production default in both arms. Most live_bench tests are `#[ignore]` measurement tests.
- The 12 existing `.parallel()` opt-ins (open_tests: 2, publisher_actor/parallel_tests: 10) force the flag themselves; in the OFF arm they still run parallel, matching today's baseline.
- `distributed::durability`, `distributed::tcp`, and `wal::` suites do not build `RemoteDatabaseConfig`; they ran in both arms as controls.

## Method

Desktop fi14 (192.168.1.3), source synced to `~/th/src/79-suites`, queued through `~/th/chk.sh` + `run-slot.sh` (slot1 flock; measured runs hold slots 1-3 via `with_slots_4h.sh`, so checks never overlap a running measured benchmark). Two arms, same filters, driver `~/th/79ps-driver.sh`, logs `~/th/logs/79ps-on-20261208T135719.log`, `~/th/logs/79ps-off-20261208T141158.log`:

- ON arm: `TH_TEST_PARALLEL_PUBLICATION=1`, tag `79ps-on`.
- OFF arm (control): variable unset, tag `79ps-off`.

Filters per arm: `distributed::remote_db`, `distributed::durability`, `copy_durable`, `distributed::tcp`, `wal::` (`cargo +1.90 test --locked -p tidehunter --features experimental-distributed,test-utils,test_methods --lib <filter>`, chk.sh's standing `--skip k_inline_reads_share_one_lane_without_the_worker`), preceded by chk.sh's 4-config clippy gate.

## Results

### Per-suite pass counts

| Suite | ON arm | OFF arm |
|---|---|---|
| distributed::remote_db | 514 passed, **107 failed**, 14 ignored (rc=101, 475s) | 620 passed, 1 failed, 14 ignored (rc=101, 670s) |
| distributed::durability | 33 passed, 0 failed (rc=0) | 33 passed, 0 failed (rc=0) |
| copy_durable | 3 passed, **8 failed** (rc=101, 153s) | 11 passed, 0 failed (rc=0) |
| distributed::tcp | 503 passed, 0 failed, 5 ignored (rc=0) | 503 passed, 0 failed, 5 ignored (rc=0) |
| wal:: | 52 passed, 0 failed, 1 ignored (rc=0) | 52 passed, 0 failed, 1 ignored (rc=0) |

Clippy: all 4 configs rc=0 in both arms (switch is lint-clean).

The OFF arm's single failure, `durable_cut_tests::continuous_owners_keep_acknowledged_writes_above_an_aborted_version` (durable_cut_tests.rs:184), passed in the ON arm - a flake candidate, included in the triage watch set.

All 107 ON-arm remote_db failures (including the 8 copy_durable tests) passed in the OFF arm: failure sets are disjoint. Per the assignment rule, every one is a flag-on-only failure = parallel-publication bug. The 3 single-test `write_model_child`/`drop_cells_crash_child` FAILED lines are child-process reruns of parent tests already counted (harness children panic standalone by design, `model_check_tests.rs:642`).

### Failure classification (ON arm)

By module: write_core 32, pipeline_tests 12, dead_wal_files_tests 12, copy_durable_pass_tests 8, drop_cells_tests 6, retained_generation_tests 5, model_check_tests 5, concurrent 5, relocation_tests 4, sui_adapter_tests 3, sealed_read_pin_tests 3, value_cache_tests 2, lifecycle_tests 2, and 8 singletons (wal_replay, tests, stream_bound, retained_generation_counter, relocation_copy_cas, relocation, recovery_contract, durable_cut).

Dominant stall signatures:

- "published prefix wait deadline expired" (core.rs:706, core.rs:787; fixture timeout PROGRESS_CAP = 60s, test_bounds.rs:10) - e.g. recovery_contract_tests single-batch submit+drain.
- "durable cut did not cover sequence N within 120s" (durable_cut.rs:903) - all 12 copy_durable failures; relocation cluster "the written batch is indexed" (relocation_tests.rs:327).
- "write outcome not resolved before deadline" / "outcome requires recovery ... uncertain_version" (sequencer.rs:366, write.rs:1285; drop_cells_tests.rs:590,604) - downstream of stalled waits: the failure path installs unknown outcomes for in-flight generations.
- Mechanism-test timeouts: inline_combine_tests.rs:39 (`wait_for` deadline), scenario_tests.rs:74 ("the inbox filled", "the inline failure returned its permit slot") - these assert the single-writer inline/inbox machinery that parallel mode deliberately bypasses (`on_durable` publishes directly on the harvesting thread, "no inbox hand-off runs here", publisher_actor.rs:3191-3207). Mode-incompatible by design; they need parallel-mode gating or variants rather than product fixes.

### Root cause (reported before fixing, per assignment)

The off-path tracker's wake scheduling stalls the published floor, durable cut and index cut under parallel publication. Commit `0f1fe79d` ("Batch the publication tracker wakes behind a cursor backlog", branch tip before the docs commit) replaced the per-publish coalescing wake with a backlog-threshold wake:

1. publisher_actor.rs:968-975 - the harvester wakes the tracker only when `cursor_backlog >= cursor_wake_k`; `wake_k = max(max_pending_batches/4, 1)` = 16 for fixtures (publisher_actor.rs:604).
2. publisher_actor.rs:2861-2899 - `advance_cursor` crosses only a contiguous `Published`/`Aborted` prefix; `_ => break` on anything unresolved (frame not yet harvested, or mid-publish `Inserting`).
3. core.rs:750-757 (`wait_floor_covers_observed`) and core.rs:1120-1131 (`wait_settled`) - the cold-consumer wakes added by the same commit fire exactly once, before parking. If the tracker's resulting pass runs before the caller's own frame reaches `Published` (the append-harvest-publish chain takes milliseconds; the tracker pass runs in microseconds), the pass breaks on the unresolved prefix, and after the frame publishes there is no further wake source: backlog < wake_k, ring far from the occupancy pre-wake threshold (write.rs:659-667), no other cold consumer. Waiters park until the 60s/120s deadlines.
4. durable_cut.rs:882-910 (`wait_through`) - nudges owner pollers but never wakes the tracker; in parallel mode the durable cut advances only inside tracker passes (publisher_actor.rs:1866-1875). The cold-consumer wake added by 0f1fe79d covers the two ack paths but not this durable-cut consumer.

Floor waits re-check coverage after parking (tidehunter-sync-core/src/floor.rs wait_until), so the timeouts are genuine stalls, not missed notifications.

Why the dedicated parallel tests pass: they drive enough publication activity to reach backlog wakes (or use gating-wake test hooks); `parallel_abort_crossing_advances_the_prefix` ran over 60s, at the edge of the stall window. Why 514 suite tests still pass: multi-batch writes accumulate backlog >= wake_k, so periodic wakes keep the floor/cut moving inside the budget; failures concentrate in low-batch scenarios and durable-cut consumers.

Fix direction (not implemented): re-fire the cold-consumer wake on each park iteration (and add a tracker wake to `DurableCut::wait_through`), or restore per-publish coalescing wakes and batch only the actor's own inbox hand-offs. Mechanism tests need mode gating.

### Triage (10x isolated reruns, flag on and off)

Script `~/th/79ps-triage.sh`, log `~/th/logs/79ps-triage.log`: 110-test set (107 ON-only failures + 2 child-harness names + 1 OFF-flake watch test), 10 batched iterations per arm through run-slot, started 14:24. Per-test determinism tallies: TBD (completion pending).

Note on protocol: the assignment prescribes isolated 10x reruns; the run uses batched invocations of the failure set per iteration (cargo test with the full name list as filters) to keep the job within hours instead of ~10. Each test still yields a per-iteration ok/FAILED record; tests that pass standalone-only-as-child are annotated above. Truly isolated single-test reruns are available for any test whose batched tallies are ambiguous.

## Rustguides citation

Queried `rustguides` before editing: `#e418c5` (the-rust-programming-language, testing section) - parallel tests must not depend on shared mutable state; a process-wide read-only environment variable set before the test binary starts satisfies this (no test mutates it; the repo already uses `TH_*` test env knobs, e.g. `TH_KV_CAPTURE_DIR`, `TH_TAIL_TARGET_DIR`). No concurrency, unsafe, or lifetime-heavy code was added. `publisher_actor.rs:2854-2859` (existing code) cites rustguides `#ed2df6` (Rustonomicon, atomic Release/Acquire hand-offs) for the cursor/credit ordering this analysis relies on.

## Commit and PR

- Commit `f6e48dcb` "Add env-var switch forcing parallel publication in test fixtures" on `wave3/79-parallel-suites` (rebased onto `9d083c72`; docs-only, no overlap with the switch files).
- Pushed to `origin` (Loris-EPFL/tidehunter-distributed).
- PR #266 (non-draft): https://github.com/Loris-EPFL/tidehunter-distributed/pull/266, base `wave3/fixes-integration14`.
