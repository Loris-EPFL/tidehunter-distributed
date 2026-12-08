# InlineSubmit design: run-to-completion leased write path

Branch `wave3/76-inline-submit` from `wave3/fixes-integration13` @ 157b1943, worktree `scratch/Wave3/inline-submit`. Design only; parent approval before code.

**Goal.** Attack the c1 write path (64 B native, desktop): p50 38.4 us vs the 18.8 us NVMe-oF floor. Stage map costs: READY→worker hand-off 2.9 us (eventfd + wake + turn prologue), submit 3.4 us, and the unsampled write pays two `io_uring_enter` per frame (harvest flush + CQE wait). A caller that just pushed READY runs the sealer turn itself when the worker is idle: the hand-off leaves the critical path and the wait enter fuses submit+wait into one enter. Selectable by config, default unchanged, A/B against the worker design; ships only if faster at c1 and not slower at c4–c16 with every guarantee kept.

## 1. Token and state ownership

One sealer token: a `parking_lot::Mutex<()>` inside a new shared struct `InlineSubmitState` (new module `write_core/inline_submit.rs`), held by whoever runs a turn.

- The worker acquires it once at thread start and holds it across loop iterations — turn body, poll, drain, harvest, submit, publish, controls, and every bounded wait (flight wait, adoption cadence, room gate). It releases it only at the idle-park gate (`worker.rs:792-813`: queued empty, no pending IO, zero flights, no deferred), just before `receiver.recv()`, and re-acquires immediately after waking. It sets `worker_parked=true` before releasing and `false` after re-acquiring.
- A caller that just pushed READY does `try_lock`. Acquired → run the inline turn (§2). Busy → §3 protocol.

`InlineSubmitState`: token; `worker_parked: AtomicBool`; `profile_active: AtomicBool` (worker sets on profile arm, clears on capture/disarm); `policy: WorkerPolicy` (a second instance built in the open path with the same `WorkerPolicy::new` args — `worker_group.rs` untouched); `completion: Arc<dyn AppendCompletion>`; `accounting: Arc<WorkerAccounting>`; `failure: Arc<AtomicBool>`; `first_failure: Arc<OnceLock<FirstFailure>>`. Built in `ClientWorker::start`, stored in a new `ClientWorker` field (`remote_db.rs`), Arc-cloned into the worker closure.

**Worker-local state does not move.** The inline turn is run-to-completion and keeps its own local `queued`, permit, `released` and members: it reserves its own publication permit, submits, waits for its own CQE, harvests, publishes, and consumes its own permit. The worker's `permits`/`deferred`/`released`/`queued`/`controls` deques and `seal_wait_since` are never touched by a caller. The worker's idle gate already implies flights==0, queued empty, no deferred, no pending IO, and (by the gate ordering at `worker.rs:748` vs `792`) no adoption pending; the caller re-checks the client-visible parts under the token as defense in depth.

**Extent reservations.** `submit_leased_group` appends reservations to the client's reservation queue (an unbounded `VecDeque`). The inline caller does not drain it into the worker-local `ExtentQueue`. Instead the worker drains accumulated reservations at the top of each leased turn (one unconditional `record_lease_reservations` call; empty-queue cost is one `Option` take). Per that function's doc, unrecorded reservations only make the next snapshot's `replay_from` over-wide, never narrow, and the worker wakes after every inline submit (§2 step 7), so the lag window is ≤ one worker turn. On-disk state is untouched; crash consistency unchanged.

**Control fence.** New `pending_controls: AtomicUsize` on `OwnerQueue`. Incremented inside the `owner.order` critical section of `OwnerSender::try_send` for every non-`QueueReady` command that enters the channel; decremented by the worker when it pops each control. The inline caller checks it inside its own `capture_order` section — same mutex, so total order with senders: a control sent before the caller's capture is counted (fallback); a control sent after has `before_owner_seq >=` the captured bound and the caller's `take_ready_before(bound)` drain can never cross it.

## 2. Inline turn (caller mode; both transport modes)

Preconditions, all under the token; any failure → release token and §3 wake fallback: `pending_controls == 0`; `!failure`; `!profile_active`; `leased_flights_in_flight() == 0`; `!has_pending_io()`; `!leased_adoption_pending()`; live NVMe configured.

Body mirrors the worker turn; the budget/seal/merge block (`worker.rs:431-506`) is factored into a shared helper called by both turn paths so worker-run and caller-run cannot diverge:

1. `bound = queue.capture_order(|next| next)`; drain with `take_ready_group` (unchanged) into a local vec, bounded by `queue_capacity + append_occupancy` as the worker loop is. `trace_worker_dequeue` emits the same timeline events.
2. Budget extend + epoch check + `k_target` + `leased_seal_now`, called exactly as the worker calls them. With flights==0 the predicate is true by the latency-floor branch under both seal modes (Adaptive `in_flight==0`; WorkConserving `in_flight < k_target`), so the hold branch (`seal_wait_since`) is unreachable inline and no pacing state is needed. The token holder takes all queued groups up to budget/member cap — work-conserving, matching WriteGrouping's constraint.
3. Publication permit: `completion.publication_room` / `completion.reserve` as the worker; room==0 or reserve None → fallback wake (the worker's release-then-retry path owns that case).
4. `client.submit_leased_group` unchanged; the lease-cursor CAS (~`live_client.rs:4920`) stays the authority — the token makes a second sealer impossible, the CAS keeps checking it. `attach_leased_members`; on error mirror the worker fail-stop (reply unknowns, `record_first_failure`, `failure.store(Release)`).
5. Wait for own completion: loop { `progress_leased_flights` (harvest); `wait_leased_flights(false)` } bounded by the slot deadline. `worker_wake=false` skips the worker-wake park-fd path, so the caller never consumes the worker's eventfd. Interrupt mode: the wait enter submits+waits — one enter per frame instead of two. Polled mode: short non-blocking enters drive IOPOLL as today.
6. Publish: `release_leased_replies` → `hand_off` → `GroupCompletion::send` → existing `try_inline` entry (publisher_actor.rs owned by WriteGrouping; called unchanged). The caller's own permit is consumed by this walk.
7. Release the token, then wake the worker fire-and-forget (`wake_owner`: QueueReady hint + eventfd) iff READY work remains or a frame was submitted. The wake drives adoption exactly as today (adoption is worker-owned; the caller never touches the control session) and lands after the caller's write resolves — off the critical path. It costs the same two syscalls the caller pays today in `wake_owner`.

## 3. Push-site protocol and lost-wake analysis

`write.rs` enqueue_segment, after `queue.ready(...)` (Dekker store + `take_wake` unchanged):

- `try_lock` OK → §2 inline turn. The caller honors the wake obligation by doing the work.
- Busy + `worker_parked==true` → an inline holder owns the token while the worker is parked or waking → call `wake_owner`. The worker then blocks on the token, runs its turn after the holder releases, and drains leftovers. A hint that arrives while the worker is already waking is filtered (`QueueReady`).
- Busy + `worker_parked==false` → the worker itself holds the token (mid-turn) → no wake; the worker's existing park-check Dekker (`park()` head reload) covers the new READY.

Lost wake (worker parks while a caller holds the token, new READY arrives): an entry E pushed during the holder's turn can land after the holder's final drain. E's pusher finds the token busy; `worker_parked` is still true (the worker cannot clear it until it re-acquires, which requires the token) → the pusher wakes the worker. `worker_parked==false` + busy token implies the worker holds the token, so its own re-check covers E. **Park-handshake window:** the worker sets `worker_parked=true` *before* the `OwnerQueue::park()` Dekker handshake and clears it again if the handshake aborts (READY at head). A pusher landing between the flag set and the token release sees the token busy with the flag set and wakes the worker, even though the worker has not reached `recv()` yet. Setting the flag after `park()` would open a window where a pusher sees busy+false, skips the wake, and the worker sleeps with a READY entry. With the flag set before the handshake, busy+false means the worker holds the token mid-turn, so its drain or park reload covers E. No path leaves a READY entry with a parked worker and no wake; the SeqCst Dekker pair inside `OwnerQueue` is unchanged.

## 4. Adoption, epoch switches, fencing, poison, profile, shutdown

- **Adoption:** ownership unchanged (worker drives the control session; coalescing thresholds untouched). Every inline submit is followed by the fire-and-forget wake, so adoption rounds run exactly as today, still after publication.
- **Epoch/fencing:** the turn refuses mixed-epoch groups and checks the failure flag before and during, like the worker. A fence or poison arriving mid-turn fails the turn exactly like a worker submit error: replies delivered as unknown, first failure recorded, `failure.store(Release)`, worker takes over teardown.
- **Profile:** `profile_active` blocks inline turns while a capture is armed; profile bookkeeping stays worker-only.
- **Shutdown:** the worker's token guard drops on thread exit; later callers fail preconditions and `wake_owner` returns "TCP worker stopped" — writes fail fast as today.

## 5. Why the invariants hold

- **Single sealer:** exactly one thread holds the token during a turn. The worker holds it across the loop except the idle-park release; a caller holds it only when it was free (worker parked). Head advances ("only this owner worker changes head" becomes "only the token holder"); `take_ready_group`'s ALLOCATED-gap stop and control fences are unchanged. The lease CAS remains authoritative and can no longer observe a moved reservation.
- **Publication order / CQE durability:** receipts publish only after the publishing thread's own harvested CQE; `try_inline`'s order argument (same drain, same pass, same lock, own message last) is unchanged; a frame still cannot overtake an earlier admitted frame's receipt. F1a ordering (submit before publish of the predecessor) is per-turn and unchanged in shape.
- **Crash consistency:** no on-disk change; the reservation lag is bounded and over-wide only (§1); existing recovery/replay tests must pass unchanged.

## 6. Config and lab plumbing

- `LiveClientConfig.submit_mode: SubmitMode` — `#[derive(Clone, Copy, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]`, `#[serde(rename_all = "snake_case")]`, variants `#[default] Worker`, `Caller`; `#[serde(default)]` field keeps old configs valid under `deny_unknown_fields`.
- kv-research: `ExternalLiveNvmeof.submit_mode` (`#[serde(default)]`) passed into the `LiveClientConfig` build (`backends/tidehunter.rs:459`) and recorded in `effective_configuration`.
- Desktop `perflab.py` (back up `.bak-submitmode`): forward `TH_LAB_SUBMIT_MODE` in `_matrix_env`; the `prepare_tide` hook sets `remote["live_nvme"]["submit_mode"]` when the env is `caller` (validated `worker|caller`). Also add `leased_seal_mode` (string `adaptive|work_conserving`) to the remote-override admission list for WriteGrouping's A/B.
- Both A/B arms run the same binary; arms differ only by env.

## 7. Tests (sibling files per TST-3; new `write_core/inline_submit_tests.rs`)

1. Single sealer under concurrent callers: N threads write in caller mode; no "leased reservation moved under a single sealer" fail-stop; every write resolves; frames merge queued groups.
2. No lost wake: a caller holds the token; a second caller pushes READY mid-turn; after release the worker drains the entry (wait follows observed progress, TST-9).
3. Fence/poison during an inline turn: failure set mid-turn → fail-stop, replies as unknown, database reports failure; no hang.
4. Control fence: a control sent before an inline attempt blocks the inline turn (fallback wake); ordering preserved.
5. `submit_mode=Worker` regression: existing suites gate the unchanged default.

## 8. Validation and A/B plan (approved by Main 2026-12-07, with c2 added)

chk on the desktop (4 clippy configs + `distributed::tcp`, `distributed::durability`, `distributed::remote_db`, live_client filters), one new arm dir. A/B through `with_slots_4h.sh`, ABBA x2, same binary, `TH_LAB_POLL=1`, `TH_PROBE_WAL_PREWRITE=1`, aligned cpusets (regpoll pattern), cells `abba-write-c1-64-native`, `-c2-`, `-c4-`, `-c8-`, `-c16-` with `TH_LAB_CONC_LADDER=1`; arms `TH_LAB_SUBMIT_MODE=worker` vs `caller`. Report per arm per run: calls/s, p50, p99, p999, coordinator CPU us/call, and `stats.enters`/`submit_calls` per frame (settle the two-enters-per-frame question from the stage map on both arms). Ship criterion: caller faster at c1 and c2 and not slower at c4–c16 (PRF-3: no >3% p50/p99 regression without justification); otherwise report and stop.

**Measured risk (Main):** while a caller holds the token across its own CQE wait (~16–20 us), a second caller's READY is serialized behind that round trip (the worker blocks on the token re-acquire), where today the worker would seal it at once as a second flight. c2 is therefore in the ship criterion. If c2 regresses, the first fallback to try (parent-approved, not designed now): release the token right after submit and let whoever holds the client harvest, so a second write can seal while the first is on the wire; the first caller still waits for its own reply.

## 9. Composition with WriteGrouping

The token holder calls the same `k_target` + `leased_seal_now` through the shared helper, so Adaptive and WorkConserving produce identical decisions in worker-run and caller-run turns; the inline turn never reaches the hold branch (§2.2). Publisher changes are reached only through the unchanged `try_inline` entry point.