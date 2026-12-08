# InlineSubmit report: caller-run leased sealer turns

Branch `wave3/76-inline-submit` (from `wave3/fixes-integration13` @ 0ca3a5d8), worktree `scratch/Wave3/inline-submit`. Full design: `local://InlineSubmit-design.md`.

**Status: A/B pending.** Engine complete and compile-clean; the arm build and full chk are queued behind the desktop measurement queue (MEASURE-PRIORITY on since 18:01). The Verdict / Results / Validation / Ship-criterion sections below are filled when the three-arm A/B finishes.

## Summary

A run-to-completion caller-run sealer turn was added to the leased write path, selectable by `submit_mode: Worker | Caller` (default `Worker`, behaviour unchanged). When the owner worker is idle-parked, the caller that just pushed a READY entry takes the sealer token, runs the whole sealer turn itself — drain, budget/seal, publication permit, submit, its own CQE wait, harvest, publish — and hands any groups the frame could not carry to the worker. This removes the READY→worker hand-off (eventfd + wake + turn prologue, ~2.9 µs at c1) from the critical path and fuses the two per-frame `io_uring_enter` calls (harvest flush + CQE wait) into one, because the inline wait enter submits the SQE and waits in a single syscall.

Ship rule (Main 2026-12-07): caller mode must be faster than worker at c1 and c2, not slower at c4–c16, and worker mode must be within noise of the fi13 control at every cell. A PR is opened only on a win; this report is written either way.

## Verdict

**PENDING** — three-arm A/B: fi13 control (`arm-fi13`, sha 7f1baf75, stock config), is76-worker (`arm-is-76`, `TH_LAB_SUBMIT_MODE=worker`), is76-caller (`arm-is-76`, `TH_LAB_SUBMIT_MODE=caller`); rotated order per round (F W C / C W F), 2 rounds, 6 invocations. Chain: desktop `~/th/is76-ab.sh`.

## A/B results

**PENDING** — per cell (`abba-write-c{1,2,4,8,16}-64-native`, `TH_LAB_CONC_LADDER=1`, polled, owners 5, aligned cpusets): calls/s, p50/p99/p999, coordinator CPU µs/call, and `write_enters` per leased frame for each arm and round. Analysis tool: desktop `~/th/is76-analyze.py` (parser validated against wg-base output).

## Validation

**PENDING** — `isub-chk3`: clippy `-D warnings` in four configs (experimental-distributed+test-utils, test-utils, default, kv-research) plus lib-test filters `distributed::tcp`, `distributed::durability`, `distributed::remote_db`, `live_client`, `inline_submit`. Prior `isub-chk2` compiled the lib clean except four errors in `inline_submit.rs`/`inline_submit_tests.rs`, all fixed (see Implementation).

## Ship-criterion evaluation

**PENDING**:
- caller faster than worker at c1 and c2 (calls/s up, p50 down);
- caller not slower than worker at c4, c8, c16 (p50 and p99 within +3%);
- worker within noise of fi13 at every cell (p50 and calls/s within ±3%).

## Design summary

One sealer token: a `parking_lot::Mutex<()>` inside `InlineSubmitState` (new module `write_core/inline_submit.rs`), held by whoever runs a turn. The worker acquires it at thread start and holds it across loop iterations, releasing only at the idle-park gate and re-acquiring on wake. A caller does `try_lock` after pushing READY: acquired → run the inline turn; busy → wake the worker only if it is parked. Worker-local state (permits, deferred, released, queued, controls, seal pacing) never moves; the inline turn keeps its own and hands excess groups plus any Deferred result to the worker through a one-slot handoff taken at the worker's turn top. Extent reservations stay in the client queue and the worker drains them at the top of each leased turn (an over-wide snapshot window of ≤ one turn is safe per `record_lease_reservations`). On-disk state and crash consistency are untouched.

## Implementation

- `write_core/inline_submit.rs` (new): `InlineSubmitState` (token, `worker_parked`/`profile_active` atomics, handoff slot, three Relaxed diagnostic counters); `run_inline_turn` (run-to-completion: preconditions, drain, shared seal decision, permit, submit, own-CQE wait bounded by the slot deadline, harvest, publish, handoff of excess groups); `seal_decision` (the budget/seal helper both turn paths call, so worker-run and caller-run cannot diverge). Every fail-stop path answers uncarried groups with `LocalDbError::unknown` — no caller hangs.
- `worker.rs`: token acquired at start, released only at idle park; `worker_parked` set **before** `park()` and cleared after re-acquire (closes the lost-wake window where a pusher saw busy + not-parked between `park()` and the flag); handoff taken at turn top; unconditional reservation drain at the leased-section top. On worker exit the teardown drains the handoff slot and answers any leftover groups and the deferred frame as unknown, so a caller-mode handoff the worker never picks up cannot hang its callers.
- `write.rs`: `after_ready` push site — Worker → `wake_owner`; Caller → `try_seal` → lock client + `run_inline_turn` → drop client + token → wake if the outcome asks. Lock order token→client matches the worker's, so there is no deadlock window.
- `owner_queue.rs` / `owner_sender.rs`: `pending_controls: AtomicUsize`, incremented under the `owner.order` section for every admitted non-`QueueReady` command and decremented when the worker pops a control. The inline caller checks it inside its own `capture_order` section (same mutex, total order with senders).
- Enter accounting: `write_enters` and `write_submit_calls` are captured on both the harvest bracket (`record_write_io`) and the wait bracket (a `wait_leased_flights` wrapper snapshots ring stats before/after the inner wait), exported as `write_enters_total` in `metrics.prom` and in the runner counter list.
- Config: `LiveClientConfig.submit_mode` (`#[serde(default)]`, snake_case); kv-research `ExternalLiveNvmeof.submit_mode` + `effective_configuration["live_submit_mode"]`; perflab `TH_LAB_SUBMIT_MODE` (validated `worker`/`caller`; set into the config only when the env is present, so the fi13 control binary parses stock config).
- Four compile errors found by `isub-chk2`, all fixed: E0382 (moved `error` — `answer_queued_unknown` now runs before `completion.failed` takes it), unused `mpsc` import (now `#[cfg(test)]`), unused `first` variable (removed), E0618 (a test local `version` shadowed the helper — renamed `resolved`).
- Post-chk4 lint fixes and `cargo fmt` (this run): removed the dead `InlineTurnOutcome.submitted` field — only `wake` is read, and `submitted:true` always co-occurred with `wake:true` — plus its 14 initializers, and changed the test `.len() >= 1` to `!…is_empty()`. These were the only two lint sites in chk4: config-1 (tidehunter) and config-4 (kv-research, the same dead field surfacing through the dependency; 0 kv-research-specific lints). `cargo fmt` (exit 0) reflowed the 13 `InlineTurnOutcome { wake: true }` literals to single line; the tree is rsynced to the desktop. All chk4 tests had already passed (inline_submit 5/5, distributed::tcp 502, durability 33, remote_db 602, live_client 183); the chk4 clippy re-run is pending (next run), then the arm rebuild and A/B.

## Tests

`write_core/inline_submit_tests.rs` (sibling file; the production file ends `#[cfg(test)] mod inline_submit_tests;`): five tests, each bounded by a liveness guard rather than elapsed time —
1. eight concurrent callers resolve every write under exactly one sealer (a second sealer would trip the lease-cursor CAS);
2. a write pushed while a caller holds the token reaches the worker after release (no lost wake);
3. a control admitted while the token is held is processed before later writes (control fence);
4. groups beyond the frame member cap reach the worker through the handoff (drain-gate seam);
5. a poisoned stream answers a later write with an error instead of hanging.

## rustguides citations

- `#ed2df6` The Rustonomicon (memory model / happens-before): the ordering rationale for `worker_parked` (SeqCst, set before the `park()` handshake) and `pending_controls` (Release on the send under `owner.order`, Acquire on the caller's `capture_order`). The owner-order mutex total-orders send and capture, so these orderings establish the happens-before edges the park handshake and control fence rely on.
- `#7a8936` rust-error-documentation (mutex poisoning; unwrap/expect as a panic bridge): the sealer token is a `parking_lot::Mutex` (no poisoning; `try_lock()` returns `Option`, not `Result`), so no turn path propagates a panic across threads through `lock().unwrap()`; fallible paths return `Result` or answer with `LocalDbError::unknown`.

## Rule IDs

- **OWN** — worker-local state never leaves the worker; the inline turn owns its own queued/permit/released; only excess groups and Deferred results travel, through the handoff slot.
- **ERR** — no `unwrap`/`expect` on a fallible path; `run_inline_turn` never returns `Err` (fail-stop is reported through `InlineTurnOutcome`); every uncarried group is answered.
- **TST-3** — tests live in the sibling file, not an inline `mod tests` body.
- **TST-9** — waits follow observed progress (hooks, counters, condition predicates) under a liveness guard, never a bare sleep.
- **ITR-9** — the inline CQE-wait loop is bounded by the slot deadline checked inside `progress_leased_flights`.
- **BK11-2** — each test uses its own fixture and temp path (tests run in parallel).
- **PRF** — one fused `io_uring_enter` per inline frame instead of two; no allocation added to the hot turn path beyond the worker's.
- **CON** — token→client lock order is identical on the caller and worker paths; `worker_parked` is set before `park()` to close the lost-wake window.