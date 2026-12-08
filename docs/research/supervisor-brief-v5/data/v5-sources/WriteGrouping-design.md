# Work-conserving seal mode: design (2026-12-07)

WriteGrouping. Branch wave3/77-write-grouping (worktree scratch/Wave3/write-grouping), base wave3/fixes-integration13 @ 157b1943. Files: remote_db.rs (LeasedSealPolicy + one config field), live_client.rs seal predicate (~444) and leased_seal_now (~3141), worker_group.rs (read-only here), sibling test files. InlineSubmit owns worker.rs turn body + perflab.py; PrefaultFix owns wal/mapper.rs.

## Goal and constraint

Raise point-write throughput at 4-16 callers through cross-caller grouping; config option; A/B against today's policy; ships only if faster with the same guarantees. User constraint: no deliberate seal delay of any kind (no timer, no wait-for-members). Work-conserving only: a frame takes the writes already queued when the sealer is ready; a lone write seals at once. ti1/ti2 measured for information only. Db::write_batch stays the primary batching path.

## Baseline (ld-2, desktop, 64 B native, polled transport; windowed counters in ld-2 raw measurement-read-evidence.json; 1.4M batches/cell)

| | c2 | c4 | c8 | c16 |
|---|---|---|---|---|
| calls/s; p50/p99 µs | 33.5K; 40/82 | 51.8K; 50/222 | 76.9K; 75/213 | 77.0K; 136/319 |
| members/frame | 1.002 | 1.03 | 1.12 | 1.163 |
| actor busy/pass µs; inline pubs % | 3.3; 89 | 4.2; 59 | 7.2; 14 | 15.6; 13 |
| receipt-lag mean µs; frame-write mean µs | 0.8; 31.8 | 3.5; 35.0 | 12.4; 38.1 | 40.9; 41.1 |
| frames in flight at seal | 1.10 | 1.20 | 1.29 | 1.29 |

ld-2 ran on arm fix-18d8cd63, cpusets 0-9/10-19, shared host. wg-base (queued now) re-measures native/ti1/ti2/pack at c8/c16 on arm-bisect-noprefault with aligned cpusets; A/B decisions use wg-base-family numbers.

## Serialization findings

1. The ~77K cap is a closed-loop latency identity (rate = mean in-flight calls / API time), not one saturated thread. The dominant growing term is publication-actor queue wait: a caller acks at harvest + receipt publication (worker.rs:677-695; publisher_actor.rs:12-21). Receipt lag (hand-off to pass) grows 0.8 → 40.9 µs mean from c2 to c16. The actor thread is only ~21% busy at c16 (3.73 s over an 18.2 s window), but its turns hold the publication lock for drain+pass+install+wake (publisher_actor.rs:1024-1135): 77% of worker inline attempts fall back as actor_draining (1.01M of 1.32M). Busy/pass 15.6 µs carries 4.33 frames/pass; the linear fit c2→c16 gives ~3.7 µs per frame with no large fixed cost, so grouping would barely amortize the actor pass.
2. The 2→4 p99 jump (82→222 µs) is the actor-queue-wait onset: inline success 89%→59%, actor_draining fallbacks 894→212K, lag mean 0.8→3.5 µs (tail larger), frame write 31.8→35.0 µs (target queueing), sequencer-slot lock contention 1.16M→1.34M events.
3. Grouping is arrival-limited, not policy-limited: take_ready_group already drains every READY group (worker_group.rs:64-193); ready_left at submit ≈ 0.009 batches/frame; 74% of drains stop at an Empty head; members/frame 1.00→1.16. In the closed loop each caller re-issues after its own ~146 µs ack, so writes arrive ~13 µs apart and the sealer finds ~one. No delay-free seal rule can raise members/frame much on spread arrivals.
4. The hold branch (in_flight ≥ k_target → do not seal; live_client.rs:444-455 with remote_db.rs:300-316) is the default policy's only seal-side delay: it holds the head write about one turn cycle hoping for members, and at c16 buys at most ~0.16 extra members/frame. It is the candidate's removal target.

## Candidate: leased_seal_mode = work_conserving

- New serde field on RemoteDatabaseConfig: `enum LeasedSealMode { #[default] Adaptive, WorkConserving }`, mirroring FramePacking (remote_db.rs:458-464): default + skip_serializing_if, unknown fields still fail. Absent = today's policy.
- LeasedSealPolicy (remote_db.rs:270-317) gains `mode`; `k_target()` returns the transport limit under WorkConserving (target_inflight and p_min ignored). Then `seal_now`'s `in_flight < k_target` is true for every submittable assembly: each assembled frame seals on the turn that found it; a lone write seals at once; frame_full and deadline branches unchanged; max_wait_us=0 keeps the default path timer-free.
- Unchanged: seal_now/leased_seal_now signatures (live_client.rs:444, 3141), the worker.rs call site (480-507), take_ready_group, the submit gate (in_flight < leased_write_window, worker.rs:333), the publication-room gate (worker.rs:562), budget and group limits. InlineSubmit's caller-run turn calls the same k_target + leased_seal_now, so worker-run and caller-run turns decide identically (composition).
- Edge: if the write window exceeds 30 (LEASED_SLOT_COUNT-1), in_flight can equal the limit; the frame then waits for a harvest — true transport saturation, the same backpressure as today, not a policy delay.
- WorkConserving ignores target_inflight; the resume-retain budget is already sized for two write windows (remote_db.rs:352-360), so frames stay retainable. No new open-time failure; the ignored combination is documented, not rejected.
- worker.rs keeps computing `unresolved`/k_target (call-site stability); cost is one bounded slot walk per turn. If the candidate ships and a profile shows it hot, a follow-up with InlineSubmit skips it.

## Why the guarantees do not change

- Ordering: positions are fixed at admission by the sequencer; frames assemble in owner-queue order under an epoch check (worker.rs:439-443); the slot ring keeps reservation order (live_client.rs:457-466); publication orders by BatchVersion.sequence, not submit order (worker.rs:317-326). The mode changes when an assembled frame submits, never what precedes what.
- Single sealer: the decision still runs on the owner worker's turn, or under composition on the caller that holds the sealer token and runs the same turn body. No new decider.
- Receipts: publication permits are still reserved before the seal (worker.rs:508-567); inbox budget, room gate, receipt content and order unchanged.
- Crash consistency: no on-disk bytes, no new or moved boundary, no reorder of durable writes; a frame sealed earlier lands at the same allocated position; recovery and replay are unchanged (publisher_actor.rs:46-51). DEC-9 adds no crash-cut requirement; seal-policy unit tests cover the mode.
- Ack contract: native tier replies at the page cache; the reply fires at harvest + release as today, so the mode can only make it earlier or equal.

## Expected effect and risk [INFERENCE]

- c1: identical. Today already seals at once (in_flight == 0 branch); the WorkConserving predicate is true there too.
- c4-c16: the ~1-turn hold wait disappears → p50/p99 should improve; frames in flight rise from ~1.3 toward the window. Frame rate = F / write-mean rises only if the target path parallelizes; the 2026-11-15 adaptive-window doc (§1.4) claims per-owner serial queueing for large frames, unverified for 64 B on the current polled transport. Risk: write-mean grows, rate stays flat, latency worsens. The wg-base ti1/ti2 cells bracket the F slope near the current operating point.
- Publication load rises with frame rate → lag grows; the actor has thread headroom (~79% idle) but turn-cycle cost paces it. If lag eats the gain: do not ship.
- Ship criteria: faster at c4-c16, not slower at c1, same guarantees. Otherwise do not ship; report the arrival-limited finding and leave batching to Db::write_batch.

## A/B plan

1. wg-base baseline (queued): native/ti1/ti2/pack at c8/c16, x2, arm-bisect-noprefault.
2. Implement behind the field; tests in worker/seal_policy_tests.rs, live_client/seal_policy_tests.rs, config round-trip; chk (4 clippy configs + distributed::remote_db, distributed::tcp, distributed::durability filters).
3. Build a new arm (dir announced before building); ABBA x2 at c1/c4/c8/c16, candidate vs default. The perflab override admission for the new field needs InlineSubmit (it owns perflab.py).
4. local://WriteGrouping-report.md with the numbers; PR on Loris-EPFL/tidehunter-distributed, base wave3/fixes-integration13, only if the criteria hold.

---

## Addendum (2026-12-07): attack the publication serialization (Main focus change)

Main approved WorkConserving as a small config experiment in the same ABBA, and named the publication actor as the serialization point to attack. I now own publisher_actor.rs and the inline publication path; InlineSubmit's caller-run turn reaches it only through unchanged entries (release_leased_replies → hand_off → GroupCompletion::send → try_inline/offer), so both changes compose without interface edits.

### Evidence refinement

Actor busy per pass is linear in carried frames: busy ≈ 3.7 µs × frames (windowed fit over c2→c16: 3.33 µs @1.01, 4.16 @1.24, 7.23 @2.03, 15.57 @4.33 frames/pass; fixed cost ≈ 0), and the actor thread has ~79% headroom. So per-group amortization of the actor pass is small. The serialization cost is the turn cycle: ~76 µs per pass at c16 (239,409 passes / 18.2 s), receipts wait 40.9 µs mean (publication_lag_ns), and inline retries fail 87% because the actor holds the publication lock for drain+pass+install+wake (publisher_actor.rs:1024-1135). Two delay-free levers: (a) make passes lock-release-driven instead of actor-cycle-driven (combining); (b) shorten the lock hold per pass (critical-section shrink). Both default off = today.

### A. Publication combining (flat combining)

- Mechanism: a writer whose try_lock failed leaves its receipts in the existing per-owner bounded receipt inbox (reserved before the seal by PublicationBudget — no new structure, no new lock-free queue; "the holder publishes every queued receipt in the same pass" is already the drain behavior, publisher_actor.rs:711-725 and 1122). New bounded retry: after the enqueue, the same writer retries the publication lock for at most `publication_combine_budget_us` (spin_loop, fixed budget, stopped/fail_requested checked each iteration); on acquisition it drains every inbox and runs one pass per chunk with the same pass implementation (PassRunner::Worker), then releases. On budget expiry it returns; the actor services the burst as today. A retry needs its own internal entry so the already-enqueued receipts are never appended twice.
- Effect: pass frequency stops depending on the actor's wait/lock cycle; the actor remains the fallback and the control owner. Every writer benefits, including the caller-run turn (same entry).
- Config: `RemoteDatabaseConfig.publication_combine_budget_us: u64`, default 0 = today (no retry). Integer override; perflab admission already admits integers.
- Counters: combine_hits / combine_gives_up (Relaxed), plus the existing inline-fallback family.
- Guarantees: one writer per pass unchanged; pass orders by BatchVersion.sequence unchanged; inbox reservation accounting unchanged; no timer on the write path (bounded spin, off by default); no on-disk state; crash consistency unchanged.
- Risk: worker CPU rises (passes run on worker threads); the spin sits after the worker's own submit (F1a), so it delays only that worker's next turn, by ≤ budget. A/B values 8-20 µs.

### B. Publication critical-section shrink (C1WritePath-design.md §3 / Change 2)

Per batch today, under the publication lock (run_publication 1302-1443 → finalize_published 1880-1948 → finalize_slot 1950-1962): read-cache warm (hash + shard lock + insert/evict), in_flight.retire, outcome install (slot lock), notify_all + dependencies.remove + complete_resolve (slot lock), timeline events (session mutex).

- Step 1 — defer the read-cache warm (and the DropCells eviction) to a bounded background step or the actor's next idle pass. Safety: the cache is derivative and the native index is authoritative, resolving reads to positions (read_cache.rs:3-27); entries are keyed by logical identity (batch version + operation index), so a not-yet-warm entry cannot serve a wrong value — a miss falls to a tier-2 remote read. DropCells eviction deferral extends residency, bounded by the cache budget. The read-tier split must be reported (C1 §6.5).
- Step 2 — move notify + dependency cleanup + complete_resolve out of the publication lock: outcome install stays under the slot lock before notify (invariant kept); the publisher collects (sequence, keys) and runs the finalize tail on the same thread immediately after releasing the publication lock, before the next turn step — the wake stays prompt, no background scheduling. Safety: admission does not take the publication lock (write.rs allocation critical section), so a resolved entry sitting in the dependency registry between insert and removal is existing, exercised behavior in the conservative direction (a resolved dependency is already satisfied); a late FINALIZED only delays generation reuse. Index insert before Durable→Published, contiguous-prefix advance only over resolved sequences, and never reordering insert vs floor.advance all live inside the pass and are unchanged.
- Step 3 — C1 Change 2 items 1-2: fuse advance_prefix into the publish loop (reuse the slot lock the insert step takes) and batch the Published/CallerReplyQueued timeline events into the finalize loop (one walk and two session-mutex acquisitions fewer per entry).
- Failure and shutdown paths keep today's inline finalize (exceptional; finish_failure and drain_and_stop semantics unchanged). release_publication stays in place; slot counts are deterministic (counted, not deferred).
- Config: `RemoteDatabaseConfig.publication_defer_finalize: bool`, default false = today. Boolean override; perflab admission already admits booleans.
- Guarantees: ack = outcome installed + woken, unchanged; an acknowledged write always observes its own publication (stats counted before outcomes, unchanged); publication writes no disk bytes (publisher_actor.rs:46-51); ordered on-disk events (owner frame, then coordinator checkpoint) unchanged; recovery and replay unchanged; no new crash boundary (DEC-9), existing recovery/replay tests must pass.
- Risk: medium — this is the publication ordering state machine; the actor and inline paths share one pass implementation and must stay consistent. Keep the permit/inbox reservation-before-seal invariant (publisher_actor.rs:27, worker.rs:509-567).

### C. Measurement and composition update

- Arms: default vs WorkConserving-only vs publication-only (combining + defer-finalize) vs all three. Primary ABBA: default vs all-three at c1/c4/c8/c16, x2; attribution arms run only if the primary is mixed.
- perflab: InlineSubmit adds `leased_seal_mode` (string, adaptive|work_conserving) to the admission list; the two new fields need integer/boolean admission, which exists today.
- InlineSubmit composition: my changes touch no worker.rs turn-body helper and no entry their caller-run turn calls; combining applies to caller-run publication automatically. remote_db.rs split: I edit LeasedSealPolicy (270-317), the RemoteDatabaseConfig fields (~352-374) and leased_seal_policy() (659-665); InlineSubmit edits the ClientWorker field — distinct areas, flagged to it.
- rustguides: qmd query before each concurrency edit, document id and section cited in the report (Main rule 5).
