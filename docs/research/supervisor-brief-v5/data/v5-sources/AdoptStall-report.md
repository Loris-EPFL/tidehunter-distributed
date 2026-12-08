# AdoptStall: owner DurableProgress nudge held the control worker for 113 s

Tree analyzed: `scratch/Wave3/fi10` (= fi8 + #255 + #256 + #259). Desktop `~/th/src/fi11`
is byte-identical to fi10 on `durable_poll.rs`, `storage.rs`, and `control.rs` (md5 checked).
Evidence: desktop `fi12-b1` attempt `20261207T104204`, `node-0.owner.log` (c16, 64 B native
write, poll queue + polled writes, WAL prewrite on). No code changed; this report awaits
parent approval.

## Verdict

The nudge did not park slowly. It spent 113.7 s inside its own handler, in the inline
`log.self_adopt_live_extent()` call (`durable_poll.rs:62`), which performs unbounded
blocking file I/O (WAL frame reads) on the control worker under the extent round gate.
The lab WAL disk (ext4 on loop on btrfs) was stalled — `jbd2/loop0 blocked for more than
122 seconds` — so those reads (or the round-gate wait behind another scanner stalled on
the same reads) took minutes. The syncer was simultaneously wedged in its fsync, the
flusher waits on it with no deadline, and every `status` request then paid the 20 s
flush-barrier timeout as an exclusive control, serializing the whole FIFO. The client's
resume probe timed out behind that wall and the cell failed.

Two independent defects turned one slow disk into a dead owner:

1. The nudge handler does unbounded file I/O on a control worker (#259 moved the barrier
   off the worker but kept the adoption scan inline; its comment "the adoption scan is
   bounded in-memory work", `durable_poll.rs:58`, is wrong).
2. `status` — a pure in-memory read — takes the owner-wide flush barrier, and the
   flusher's `flush_all` wait has no deadline, so a wedged syncer converts every status
   into a 20 s exclusive-Control FIFO blockage.

## Evidence timeline (node-0.owner.log)

- `control slow: request=durable_progress id=35 queue_wait_ms=0 handle_ms=113697
  fifo_depth=1 blocker=none` — dequeued immediately, FIFO healthy; the 113.7 s was
  inside the handler. Because the poll's deadline is capped at 5 s
  (`capped_wait`, `durable_progress.rs:20,30-32`), the block outlived the deadline, so
  the handler took the `Ready` path (`durable_poll.rs:94-95`) and reported via
  `complete()`; it never parked.
- Before it: `adopt_live_extent close=false` probes at `handle_ms=0` — answered from
  memory (`storage.rs:1921-1926`), healthy.
- After it: every `status` takes `handle_ms=20000` (exactly `FLUSH_BARRIER_TIMEOUT`,
  `control.rs:66`) with `queue_wait_ms` growing 79.8 s → 133.4 s over ~10 minutes;
  `blocker=status`. `adopt_live_extent` probes queue 124–134 s at `handle_ms=0`.
  Repeated `peer closed the session with 1 accepted requests outstanding`.
- Host: `jbd2/loop0 blocked for more than 122 seconds` (given in assignment; not in
  dmesg now — ring rotated or never captured).

## Q1: What blocked the nudge for 113 s

Handler order (`durable_progress_poll`, `durable_poll.rs:21-103`), with locks:

| Step | Locks / I/O | Bounded? |
|---|---|---|
| inventory lookup (`:39-51`) | `inventory.lock()`, guard dropped before use | yes |
| `self_adopt_live_extent()` (`:62`) | see below | **no** |
| `durable_progress()` (`:70,93`) | `state.lock()` + memory snapshot (`storage.rs:3394-3397`) | yes |
| `frontier_for()` (`:75`) | fast path: existing frontier clone, no locks (`control.rs:488-490`); create path: `durability`/`syncers` locks + `attach_frontier` state lock (`storage.rs:3503`) + `Syncer::spawn` | yes, no I/O |
| `request_barrier_sync()` (`:76`) | frontier state lock, set flag, `notify_one` (`frontier.rs:541-559`) | never blocks (by design) |

Inside `self_adopt_live_extent` (`storage.rs:1745-1781`) → `adopt_live_extent_impl`
(`storage.rs:1868-2285`):

- **State lock**: taken briefly per round (`storage.rs:1750, 1903, 1939, 2159`), never
  held across I/O. Not the blocker.
- **Persistence lock**: the adoption path never takes it. The syncer holds
  `persistence` across its fsync (`storage.rs:3702` → `3833`), but that lock blocks
  only the lease slow path (`:1416`), file preparation (`:1321`), and seal (`:4933,
  :5077`) — not the nudge. Not the blocker (it is, however, how leases/preparer/seal
  were collateral victims of the same stall).
- **Frontier lock**: never held across I/O; `request_barrier_sync` is flag+notify.
  Not the blocker.
- **The blocker: the extent round gate + WAL file reads.** `gate.lock()`
  (`storage.rs:1937`) is held across `plan_adoption_round` (`:1989`), which does
  per-frame header `read_exact_at` (`probe_adoption_frame`, `storage.rs:2539`), and
  across the `validate` closure's full-frame `read_exact_at` (`storage.rs:2054-2055`,
  up to 32 frames per round), then publication under the state lock (`:2159`). The
  code itself documents the hazard: "a background round can hold that gate across a
  stalled read" (`storage.rs:1913-1916`). The loop bound (`steps`, `storage.rs:1900`)
  bounds frame count per round, not wall time: one pread on a stalled device blocks
  arbitrarily.

So the nudge blocked either on (a) its own `read_exact_at` calls against the stalled
loop device, or (b) `gate.lock()` at `storage.rs:1937` behind another scanner holding
the same gate across stalled reads — the syncer's per-round scan
(`sync_for_frontier` → `self_adopt_live_extent`, `storage.rs:3536`), the flusher's scan
(`flush_logs` → `self_adopt_live_extent`, `control.rs:536`), or a coordinator
`AdoptLiveExtent` request. **[INFERENCE]** which variant dominated: the log cannot
distinguish them; both share the root cause (unbounded blocking I/O in the adoption
scan on a request-path thread) and the same disk-stall trigger. The 113.7 s handle
against a 122 s jbd2 block message is consistent with either.

Ruled out by code reading: `frontier_for`/`attach_frontier` (no I/O, brief locks),
`request_barrier_sync` (never blocks), `durable_progress()` (memory snapshot),
`inventory.lock().status()` (memory-only, `inventory.rs:759-794`), and
`drain_adoption_pressure` → `persist_pending` → `History::append` (memory-only radix,
`storage/history.rs:83-131`, `reference_directory.rs:910-922`; `retain_adopted` is an
in-memory cache, `reference_directory.rs:597-623`). The state lock is never held across
fsync: `persist_scope_inner` drops it at `storage.rs:3692` and `:3774`, fsync runs at
`:3833` under `persistence` only.

## Q2: Why `status` takes the flush barrier, and is the flusher wedged

**Why:** `read_owned_barrier` (`control.rs:1578-1584`) exempts only
`CheckpointPosition`, `ResolveLiveRecords`, `OpenLiveExports`,
`ReleaseLiveEpochPin`, and maintenance requests. `Status` is not exempt, so it takes
the barrier path: `try_send(FlushCommand::Barrier)`, then
`recv_timeout(FLUSH_BARRIER_TIMEOUT = 20 s)` (`control.rs:66, 1585-1645`). On expiry
the control fails but the barrier stays in the flush channel (`control.rs:1590-1592`
comment), so each subsequent status queues behind the backlog.

**What status reports:** `NodeStatus` (`tcp.rs:366-394`) — partition config, shape,
fenced generation, inventory revision, active epoch, healthy, limits, live_nvmeof,
durability tier (config value, `control.rs:1725-1731`), incarnation, recovery_clean
(latches set synchronously on failure). Built by `session_status` →
`inventory.lock().status()` → `status_snapshot` (`inventory.rs:759-794`) — **all
in-memory**. No WAL position, no frontier, no durability claim. **Status needs no
durability**; the barrier only couples it to flusher health.

**Flusher wedged: confirmed.** Chain: `flush_run` → `flush_logs` (`flush.rs:18-33`) →
`flush_all(&frontiers, None)` (`control.rs:543`) → `wait_flush` → `wait` with
`deadline = None` → `condvar.wait(&mut st)` unbounded (`frontier.rs:630-631`). The
wait ends only when the syncer publishes `finish_sync` (`frontier.rs:922-945`), which
requires its fsync (`persist_scope_inner`, `storage.rs:3833`, under `persistence`
since `:3702`) to return. The device stall holds that fsync for minutes. Secondary:
`flush_logs` itself calls `self_adopt_live_extent` per log (`control.rs:536`) — the
flusher has the same unbounded-I/O exposure as the nudge.

**Cascade arithmetic:** `Status` is `WorkClass::Control` — exclusive, waits for
`active_appends == 0`, sets `control_active` (`control.rs:1089-1090, 1108, 1270`), and
while `control_active` is set nothing is dequeued (`control.rs:1257`). Each status:
20 s barrier wait → fail → next status. Observed `queue_wait_ms` 79.8→133.4 s ≈ 4–7
consecutive 20 s slots. Stream requests (`adopt_live_extent` probes) sit behind the
Control-class front of the FIFO for the same reason; their `handle_ms=0` shows they
were fine once dequeued. The client's resume probe timed out in that wall → session
closed with an outstanding request → cell failed.

## Q3: Proposed minimal fixes (each with crash-consistency argument)

### Fix 1 — `status` skips the owner-wide flush barrier (recommended, smallest)

Add `Request::Status` to the `read_owned_barrier` list (`control.rs:1578-1584`).

- Crash consistency: the barrier performs no writes; it only waits. Status reports
  only in-memory state (`NodeStatus` fields above) and claims no durability, so no
  consumer can depend on "everything appended before this status is durable when it
  answers". Skipping the wait changes no on-disk state and reorders nothing. The
  durable-progress poll remains the only durability-observation channel.
- Effect: removes the 20 s-per-status exclusive serialization that produced the
  80–134 s queues. In this incident the cell would likely have survived: status
  answers fast, the FIFO keeps flowing, resume probes get through.
- Risk check: grep for status consumers relying on durability implications — none
  found in the reply fields; the fence path keeps its barrier (fence is lifecycle and
  legitimately orders against the flush queue).

### Fix 2 — nudge: remove the inline adoption scan; raise the demand and let the syncer adopt (recommended)

Delete `self_adopt_live_extent()` from `durable_progress_poll`
(`durable_poll.rs:62-63`). The syncer's every round already adopts before persisting
(`sync_for_frontier`: `storage.rs:3536` → `:3568-3572`, with `RootPolicy::Barrier`
when the barrier demand is taken), so the nudge only needs to raise the demand
(`request_barrier_sync`, non-blocking) and park; the hub answers when the round
publishes or at the deadline. This matches the `kvstore-concurrency` design order:
the syncer actor owns the log's durable-metadata work; the control worker sends a
message and waits with a deadline.

- Crash consistency: adoption is idempotent and prefix-monotone (`adopted_end`
  advances only under the state lock; stale rounds are discarded,
  `storage.rs:2176-2184`). Deferring adoption to the syncer's round does not change
  what becomes durable: the same round adopts, then persists `Appended` scope and
  installs the strict live root, and the report publishes only after a successful
  persist (`storage.rs:3887-3892`). Recovery is unaffected — it scans the valid WAL
  suffix regardless of adoption state. The nudge's report contract is unchanged: a
  report covers only the synced rooted prefix.
- **Lag-gate caveat (required, not optional):** `durable_poll.rs:73-88` computes the
  wake target from `progress.appended_end > progress.synced_end`, but
  `appended_end` advances only at adoption (`publish_live_group`, `storage.rs:3010`)
  and the frontier's appended end likewise (`storage.rs:3016-3017`). Without the
  inline scan, freshly written unadopted frames are invisible to that check: if
  appended == synced the gate takes the else branch and `Wake::Synced(synced_end)` is
  immediately ready — the nudge would answer Ready without raising a demand, and the
  syncer might never be woken to adopt. The fix must raise the demand whenever
  unadopted bytes may exist, using a memory-only check under the state lock:
  `open_live_extent.adoption.adopted_end < open_live_extent.extent.end` (both are
  `State` fields; no I/O). The wake target must cover the frames the nudge asks to
  make durable — compute it from `State` (open extent end / frontier appended), not
  from the stale progress snapshot. `request_barrier_sync` already runs a round even
  when nothing is appended (`frontier.rs:534-536`), so an unconditional demand on
  every live nudge is also correct and simpler; cost is a no-op round
  (`persist_scope_inner` returns early on empty pending, `storage.rs:3693-3699`).
- Implementation impact: the test hooks `progress_nudge_hooks`
  (`durable_poll.rs:64-69`, `storage.rs:3459-3472`) currently run on the control
  worker at the top of every live nudge; if the scan moves, hook ordering and the
  `LivePausePoint::ProgressBeforePersist` tests need review.
- Why not try-lock the round gate instead: try-lock bounds the gate wait but not the
  nudge's own preads, which happen under the gate the nudge itself holds
  (`storage.rs:1937` → `:2054`). On a stalled device the own-read variant still
  blocks the worker for minutes. Try-lock alone is insufficient; removing the scan
  from the worker is the fix. (The syncer keeps doing the scan on its designated
  slow-I/O thread, `frontier.rs:976`.)

### Fix 3 — deadline on the flusher's `flush_all` wait (optional hardening)

`control.rs:543` passes `None`. Give it a deadline so the flusher recovers and keeps
serving barriers when a device stalls, instead of being occupied indefinitely.

- **Trap:** `flush_logs` errors flow into the fatal path — `flush.rs:21-31` poisons
  readers, sets `flush_failed`/`stopped`, drops queued barriers, and exits; and a
  dropped barrier sender makes the waiting control see `Disconnected` →
  `!barrier_ok` → poison (`control.rs:1670-1688`). A deadline-induced
  `FrontierError::Timeout` must NOT reach that path: timeout means "the condition may
  still become true" (`frontier.rs:111-112`), not a persistence failure. The fix
  needs a distinct TimedOut outcome (e.g., extend `FlushCommand::Barrier` to carry a
  result) mapped to per-control failure with the owner staying live — the same
  semantics as the control's own `recv_timeout` expiry (`control.rs:1646-1668`).
  `FrontierError::Failed` (real fsync error) keeps the existing fatal path.
- Crash consistency: the deadline changes only when the flusher gives up waiting, not
  what is waited for. The syncer keeps running and publishes when its fsync returns;
  durability still comes from the syncer's fsync and root install. Nothing on disk
  depends on the flusher's patience.
- Residual: even with a deadline, `flush_logs`' own `self_adopt_live_extent`
  (`control.rs:536`) is unbounded I/O on the flusher path; a stalled device can still
  occupy the flusher inside the scan. Full coverage would need the same treatment
  there (or rely on Fix 2's syncer-adopts design and revisit what `flush_logs` must
  adopt). Not required for this incident once Fixes 1–2 land, since status no longer
  queues behind the flusher.
- Note: `finish_live_target_shutdown` sends a barrier and `recv()`s with no timeout
  (`control.rs:901-905`); shutdown on a stalled device hangs. Arguably correct
  (durability before teardown) — flagging, not proposing a change.

## Recommended order

Fix 1 (one-line exemption, zero durability impact) + Fix 2 (removes the root cause:
unbounded I/O on a request-path thread). Fix 3 only if the parent wants the flusher
itself bounded; it carries the poison-path protocol change and is the least minimal.

## Not done / open questions for the parent

- No code changed (assignment: stop for approval).
- Whether Fix 2 should raise the demand unconditionally on every live nudge (simpler,
  no-op rounds on a healthy disk) or only when the memory-only unadopted check fires.
- Whether the flusher's `self_adopt_live_extent` (`control.rs:536`) should also move
  to the syncer as part of this work or stay (residual unbounded I/O on the barrier
  path).
- Test-hook ordering under Fix 2 (`progress_nudge_hooks`, `LivePausePoint` tests).

## References

- rustguides `#014caf` (effective-rust, Item 17): do not hold locks for large
  sections; restrict RAII scope — applied to the round-gate analysis.
- rustguides `#19bf31` (asynchronous programming): blocking work must not occupy a
  thread that serves others — applied to Fix 2 (syncer actor owns slow I/O).
- `docs/RUST_GUIDELINES.md`: CON-2 (no I/O inside a lock), ASY-1 (blocking I/O on a
  dedicated thread), ASY-6 (bound remote calls with deadlines), DEC-8 (concurrency
  design order), ERR-1/ERR-4 (typed errors for the TimedOut outcome).
