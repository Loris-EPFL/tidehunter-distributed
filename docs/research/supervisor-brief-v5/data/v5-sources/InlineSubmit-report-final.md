# InlineSubmit report: caller-run leased sealer turns — NOT SHIPPED

**Verdict: DO NOT SHIP.** InlineSubmit (caller-run sealer turns) fails the ship gate. The caller arm has a **correctness failure** (wrong-value outcomes — the path can return wrong data) and a **livelock** under load. It stays out of fi14. Branch `wave3/76-inline-submit` @ `dde27a8ea5` is committed locally, unpushed, no PR. This becomes a follow-up after the fi14 gate.

## 1. Correctness failure (primary)

The caller-run path may return wrong data. This is a correctness bug, not only a stall.

r1-c (caller arm), `is76-r1-c/raw/reh-is76-r1-c-pl-abba-write-c16-64-native-r0-native/run.json`:

| field | value |
|---|---|
| `errors_or_wrong_values` | **960** |
| `timeouts_or_unknown_mutations` | **1** |
| `errors_total` | 0 |
| `failed_writes_total` | 0 |
| `timeouts_total` | 0 |

With `errors_total=0` and `failed_writes_total=0`, the 960 outcomes are **wrong-value results** (verification mismatches), not I/O errors or failed writes. The caller-run path produced wrong values during dataset preparation. This is potential data corruption — it must be diagnosed and fixed before any performance evaluation, independent of the livelock.

## 2. Livelock / stall evidence

- **Deterministic caller-arm failure.** r1-c and r2-c (caller) both rc=1. r1-w (worker) rc=0; r1-f/r2-f (fi13 control) rc=0. Same binary and infra → caller-mode-specific, reproducible.
- **Throughput collapse.** Caller c16 `metrics.prom`: `write_enters_total=274178`, `leased_frames_total=4169` → **65.8 enters per leased frame**. fi13's c16 completed `leased_frames_total=1253427` (~1.25M frames). The caller completed 4169 frames (~300× fewer).
- **Mid-run failure.** r1-c ran ~10.5 min (11:27:04 → 11:37:35) before rc=1 — not the quick admission SafetyError.
- **driver.log:** `[FAIL] ... InfrastructureError: core workload qualification failed: dataset preparation failed: global deadline expired before dataset preparation completed; workload recorded 1 timeout/unknown and 960 error/wrong-value outcomes`.
- **REPORT.md (r1-c):** no calls/s and no p50 for the cell — the measurement never completed.

## 3. Mechanism hypothesis (file:line)

**Lock holding.** `write.rs:1094 after_ready`: in Caller mode (`write.rs:1095`, `submit_mode != Caller` returns early to the worker wake), the write caller:
- `write.rs:1100` — `inline.try_seal()` takes the sealer token (a `parking_lot::Mutex<()>` guard, non-blocking).
- `write.rs:1106` — `client_worker.client.lock()` takes the owner Client mutex.
- `write.rs:1107` — `inline_submit::run_inline_turn(...)` runs the whole turn.
- `write.rs:1113-1114` — `drop(client); drop(token);` only after the turn returns.

So the caller holds **both** the sealer token and the owner Client mutex for the entire `run_inline_turn`.

**Spin.** `inline_submit.rs:314 run_inline_turn`: after `submit_leased_group` (`inline_submit.rs:454`), it enters a run-to-completion loop (`inline_submit.rs:495-514`): `progress_leased_flights` (harvest own CQE) → if nothing released → `wait_leased_flights(false)` (polled reap, one `io_uring_enter`) → loop. The comment at `inline_submit.rs:488-493` says the loop is "bounded by the slot deadline checked inside `progress_leased_flights` (ITR-9: the deadline terminates it)."

**Hypothesis.** Under benchmark load (c16, 16 callers), the frame's own-CQE wait does not complete promptly. The caller spins in the wait loop — **65.8 enters/frame is that spin burning `io_uring_enter`** — while holding the sealer token (`write.rs:1100`) and the Client mutex (`write.rs:1106`). That blocks the owner worker (`worker.rs:211 sealer.lock_sealer()` blocks on the token) and every other caller for the owner (`write.rs:1100 try_seal` fails; `write.rs:1106 client.lock()` blocks). The owner's whole write path livelocks; dataset preparation runs past the global deadline (~10 min). The ITR-9 slot-deadline bound either does not fire quickly enough or is too long relative to the spin rate, so the caller holds the token/mutex for the full window.

**Wrong values (960)** — not fully diagnosed. Two candidates:
- (a) Frame merge / member attach under concurrency: `inline_submit.rs:431-444` merges batches from multiple drained groups into one frame (`merged = batches; merged.extend(batches)`), and `inline_submit.rs:475 attach_leased_members` attaches the members. A version/reply mismatch here writes wrong values.
- (b) Consequence of the stall: incomplete or stale writes verified as wrong values.

Separating (a) from (b) needs a focused repro; the correctness bug may exist even without the livelock.

## 4. Reproduction recipe

- **Binary:** `arm-is-76b` kv-research, sha256 `cc13900abae52a4d7f0b144f3c468d8886c4b38c4154fe567efa2142550aa8ce` (branch `wave3/76-inline-submit` @ `dde27a8ea5`, worktree `scratch/Wave3/inline-submit`).
- **Mode:** `TH_LAB_SUBMIT_MODE=caller` (submit_mode=Caller). Worker mode (`=worker`) and fi13 do **not** fail.
- **Cells:** `abba-write-c16-64-native` (where it stalled); the invocation also runs `abba-write-c{1,2,4,8}-64-native`. Matrix `abba-ext` (`TH_PERFLAB_MATRIX=abba-ext`), `TH_LAB_CONC_LADDER=1`, polled, five owners.
- **Harness:** desktop `~/th/is76-ab.sh` → `scratch/PerfLab/perflab.py`; invocations `is76-r1-c` / `is76-r2-c`.
- **Evidence (desktop):** `scratch/Wave3/gate/desktop-2026-12-07-postreboot/is76-ab/is76-r1-c/` — `lab/driver.log`, `raw/reh-is76-r1-c-pl-abba-write-c16-64-native-r0-native/run.json`, `.../result/metrics.prom`. Same layout under `is76-r2-c/`.
- **Failure signature:** rc=1 after ~10 min; "dataset preparation failed: global deadline expired"; enters/frame ~65.8; leased_frames ~4169 (vs fi13 ~1.25M); `errors_or_wrong_values=960`.
- **Not the device:** `nvme-initiator-failure.json` in the cell dir is a diagnostic artifact (`controllers_unavailable: "coordinator identity not verified"`, `host_identity: URLError` — the check could not run), **not** an NVMe failure. Do not chase the device.

## 5. What a fix needs

Per Main (2026-12-08): **a bounded own-CQE wait that releases the token and Client mutex and falls back to the worker.**

1. **Bound the own-CQE wait** (`inline_submit.rs:495-514`): enforce a tight bound on the run-to-completion loop. The ITR-9 slot-deadline check inside `progress_leased_flights` must fire quickly, or add an explicit iteration/enter cap. The caller must not spin unbounded.
2. **Release + fall back on bound-exceed:** when the bound is hit, `run_inline_turn` returns early so `write.rs:1113-1114` drops the Client mutex and sealer token. Hand the frame and uncarried groups to the worker through the existing handoff path (`inline_submit.rs:414/423/428 handoff_groups` / `handoff_deferred`) or requeue them. The worker (taking the token at `worker.rs:211` once released) completes them normally — no frame lost, no caller hangs.
3. **Diagnose + fix the wrong-value correctness bug** (independent of the livelock): scrutinize the frame merge (`inline_submit.rs:431-444`) and member attach (`inline_submit.rs:475`) for version/reply mismatch under concurrency.
4. **Add a correctness test** that would have caught it: the five `inline_submit_tests.rs` tests are liveness/concurrency (eight callers under one sealer, no lost wake, control fence, handoff, poisoned stream) and did not catch wrong values under benchmark load. Add a test verifying written values under caller-mode concurrency.
5. **Re-enable the enters/frame arm-proof only after the fix:** in a healthy caller arm, enters/frame should be **lower** than worker (fused enter). The current 65.8 is spin, not merge saving — so enters/frame must not be presented as arm proof until the livelock is resolved.

## 6. Why the unit tests missed it

chk6 was GREEN (2026-12-08): all four clippy configs rc=0; `distributed::remote_db` 602 passed / 0 failed; `inline_submit` 5 passed. The unit tests exercise the inline path's liveness and concurrency but **not** benchmark-load CQE timing, so the livelock and the wrong values under load (c16, 16 callers, real io_uring completions) were not caught. The defect is load-dependent.

## 7. Branch state

- Branch `wave3/76-inline-submit` @ `dde27a8ea5` ("Run leased sealer turns inline in the write caller"), base `wave3/fixes-integration13` @ `0ca3a5d8`.
- Worktree `scratch/Wave3/inline-submit` — clean; committed locally; **unpushed, no PR** (Main, 2026-12-08).
- **Out of fi14.** Follow-up after the gate.