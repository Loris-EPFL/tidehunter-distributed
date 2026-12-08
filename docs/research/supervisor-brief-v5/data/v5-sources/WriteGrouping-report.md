# Write-grouping report (2026-12-07)

WriteGrouping. Branch wave3/77-write-grouping (worktree scratch/Wave3/write-grouping), base wave3/fixes-integration13 @ 157b1943. Design: local://WriteGrouping-design.md (approved by Main, addendum approved with conditions).

## Assignment and outcome

Goal: raise point-write throughput at 4-16 callers through cross-caller grouping, as a config option A/B-tested against today's policy; ships only if faster with the same guarantees. User constraints: no deliberate seal delay of any kind (no timer, no wait-for-members); work-conserving grouping only (a frame takes the writes already queued when the sealer is ready; a lone write seals at once); ti1/ti2 measured for information only; Db::write_batch stays the primary batching path. Main then refocused the attack on the publication serialization (flat combining + critical-section shrink) and approved the addendum with conditions: the lock retry waits for the writer's own publication (not a write delay); report CPU us/call; report the read-tier split for deferred cache warm with a write-then-read cell; ABBA includes c2 (c1/c2/c4/c8/c16); attribution arms if any cell is mixed.

Outcome: PENDING — filled after the A/B (ship/don't-ship decision per the criteria).

## 1. Baseline measurement (step 1: wg-base)

Run: tag wg-base, arms a/b, 2026-12-07 15:50-16:13 desktop, through with_slots_4h.sh behind the owner-memory run. Arm: arm-bisect-noprefault (kv-research sha256 4ae950f0…, baseline_revision 1430937d). Env: TH_LAB_POLL=1, TH_PROBE_WAL_PREWRITE=1, aligned cpusets (coordinator 0-4,16-20; owners 8-12,24-28, per lab/meta.json), TH_LAB_CALLER_DISPATCH=0, cell 20 s, x2 repeats per cell. Host load during the runs: median 2.9-3.0 (concurrent sibling builds) — absolute latencies are inflated; comparisons within the run are paired. dmesg after the runs: 0 matches for Bad page|BUG:|Oops|general protection (checked through the privileged container; direct dmesg is not permitted for this user).

Raw: scratch/Wave3/gate/desktop-2026-12-07-postreboot/wg-base/{a,b} (REPORT.md + raw/*/result).

| cell | calls/s | p50 µs | p99 µs | p999 µs | inflight/c | coord CPU µs/call | members/frame | frames | write mean µs | adoption mean µs |
|---|---|---|---|---|---|---|---|---|---|---|
| c16-native | 76,300 | 136.1 | 333.2 | 1994.3 | 0.71 | 59.6 | 1.17 | 1,201,185 | 41.9 | 316.1 |
| c16-ti1 | 77,504 | 136.6 | 302.8 | 1813.0 | 0.70 | 59.6 | 1.21 | 1,152,850 | 32.0 | 313.5 |
| c16-ti2 | 77,727 | 135.5 | 315.2 | 1901.0 | 0.71 | 58.8 | 1.17 | 1,198,978 | 38.0 | 308.8 |
| c16-pack | 84,949 | 133.8 | 272.9 | 978.9 | 0.69 | 57.2 | 1.15 | 1,212,456 | 34.9 | 219.6 |
| c8-native | 75,568 | 75.9 | 218.9 | 1592.5 | 0.87 | 62.3 | 1.12 | 1,250,482 | 39.0 | 305.9 |

Repeatability (p50 min/med/max over x2): native 136.1/136.1/136.1; ti1 136.3/136.6/136.9; ti2 135.4/135.5/135.7; pack 133.4/133.8/134.3; c8 75.8/75.9/76.0. ti1 ran in both arms: 77,504 (a) vs 77,266 (b) calls/s — consistent.

Baseline findings:

1. Grouping is arrival-limited, not policy-limited: members/frame stays 1.12-1.21 in every seal configuration, including ti1, whose hold branch is the strongest (seal only at in-flight 0). ld-2 windowed counters agree: ready_left at submit ≈ 0.009 batches/frame, 74% of drains stop at an Empty head. In the closed loop each caller re-issues after its own ack, so writes arrive ≈13 µs apart and the sealer finds ≈one. No delay-free seal rule can raise members/frame much on spread-arrival point writes.
2. The in-flight dimension is flat at c16: native 76.3K, ti1 77.5K, ti2 77.7K calls/s (±2%). ti1 has the lowest frame-write mean (32.0 µs vs 41.9 — the uncontended device path, equal to ld-2's c2 write mean) and the lowest p99 (302.8 vs 333.2). Holding frames open costs little at c16, and deeper flights buy little here — the seal-mode experiment's value is the latency tail, and the A/B quantifies it.
3. Frame geometry, not grouping, is where the device-path win sits: pack (existing config knob, exact-length frames + page writes) gives +11.4% calls/s (84,949), p99 -18% (272.9), p999 -51% (978.9).
4. Saturation from c8: c8 75.6K ≈ c16 76.3K (ld-2: 76.9K ≈ 77.0K) — consistent across arms.
5. p999 ≈ 1.6-2.0 ms in the native/ti cells is not explained by the exported counters (pack halves it). Tail attribution beyond the counters needs a write-timeline run; not run here (--no-profile per the ladder convention).

perflab defect (reported, not fixed — InlineSubmit owns perflab.py): the REPORT prose hardcodes "cpusets: coordinator 0-9 (quota 10), owners 10-19" (perflab.py:3576) regardless of the TH_LAB_COORDINATOR_CPUSET/TH_LAB_OWNER_CPUSET env; the actual values are only in lab/meta.json. ld-2's REPORT carries the same misleading line.

## 2. Serialization analysis (step 2)

Sources: ld-2 windowed counters (scratch/Wave3/gate/desktop-2026-12-07-postreboot/ladder/ld-2/raw/*/result/measurement-read-evidence.json, deltas between the client's two gates; arm fix-18d8cd63, 1.4M batches/cell) + fi13 code. ld-2 ran on cpusets 0-9/10-19 on a shared host; the arm/cpuset difference does not change the structure of the findings.

1. The ~77K calls/s cap is a closed-loop latency identity (rate = mean in-flight calls / API time; c16: 11.26 / 146 µs), not one saturated thread. The dominant growing term is publication-actor queue wait on the acknowledgement path: a caller acks at harvest + receipt publication (worker.rs:677-695 release_leased_replies; publisher_actor.rs:12-21 inline fast path; remote_db.rs:3270-3273 consumes Accepted/Discarded alike). Receipt lag (hand-off to pass, publication_lag_ns) grows 0.78 → 3.48 → 12.4 → 40.9 µs mean from c2 to c16.
2. Publication actor mechanics at c16: 239,409 passes in an 18.2 s window (~76 µs/turn cycle), busy 3.73 s (~21% of the thread) at 15.6 µs/pass carrying 4.33 frames/pass. Busy per pass is linear in carried frames (~3.7 µs/frame; fixed cost ≈ 0 — fit over c2/c4/c8/c16), so per-group amortization of the actor pass is small. The serialization cost is the turn cycle: the actor holds the publication lock for drain+pass+install+wake (publisher_actor.rs:1024-1135), and 87% of worker inline attempts fall back as actor_draining (1,012,689 of 1,258,472 attempts). The actor thread has ~79% headroom; the lock hold paces publication.
3. The 2→4 caller p99 jump (81.6 → 222.1 µs) is the actor-queue-wait onset: inline publication success 89% → 59% (actor_draining fallbacks 894 → 211,641), receipt lag 0.78 → 3.48 µs mean (tail larger), frame write mean 31.8 → 35.0 µs (target queueing), sequencer-slot lock contention 1.16M → 1.34M events, owner-queue lock wait 0.076 → 0.36 s aggregate.
4. Frame device path: submit 4.4 → 7.2 µs, write (submit→harvest) 31.8 → 41.1 µs, CQ 39.6 µs at c16; frames in flight at seal ≈1.1-1.3. The per-owner ordering thread is serial (leased_lanes.rs:3-5: only member byte copies leave that thread; 64 B frames get no lane benefit).
5. Grouping evidence: take_ready_group already drains every READY group (worker_group.rs:64-193); members/frame 1.002 → 1.163 (ld-2) and 1.12-1.21 (wg-base); ready_left ≈ 0. The hold branch (seal_now: in_flight ≥ k_target → wait; live_client.rs:444-455, k_target remote_db.rs:300-316 pre-edit) is the default policy's only seal-side delay and buys at most ~0.16 extra members/frame at c16.

Conclusion: the delay-free levers are (a) publication combining — make passes lock-release-driven instead of actor-cycle-driven; (b) critical-section shrink — move non-ordering finalize work out of the publication lock; (c) the work-conserving seal mode — remove the hold-branch delay. All three shipped as config-gated changes, default = today.

## 3. Design and approval

local://WriteGrouping-design.md (one page + addendum), shared with InlineSubmit before the approval request; composition checked: InlineSubmit's caller-run turn (sealer token) calls the same k_target + leased_seal_now through a shared helper factored from worker.rs, so worker-run and caller-run turns decide identically; the candidate changes no signature they call. Main approved the base design and the addendum (conditions listed under "Assignment and outcome").

## 4. Implementation

Config surface (RemoteDatabaseConfig; all default = today; unknown keys still fail at parse; defaults are not serialized):

- `leased_seal_mode`: enum `LeasedSealMode { #[default] Adaptive, WorkConserving }` (serde snake_case, mirrors FramePacking). WorkConserving makes `LeasedSealPolicy::k_target` return the transport limit, so `seal_now`'s `in_flight < k_target` is true for every submittable assembly: each assembled frame seals on the turn that found it, a lone write seals at once, no timer is read. It ignores target_inflight and p_min; the flight window stays the only bound; the resume-retain budget already covers two write windows.
- `publication_combine_budget_us`: u64, default 0 = no retry. Flat combining: after `offer` enqueues a hand-off, the writer retries the publication lock for the bounded budget (`try_combine`); on acquisition it drains every inbox and runs the same pass implementation in RECEIPT_BURST chunks under PassRunner::Worker, then runs any deferred tail. The retry waits for the writer's own publication (the frame is submitted and durable before the spin; F1a); on expiry the actor services the burst as today. New counters: publication_combine_hits / publication_combine_gives_up (live_metrics.rs + live_prometheus.rs).
- `publication_defer_finalize`: bool, default false. Step 1: the read-cache warm (and DropCells eviction) moves to a bounded queue (WARM_QUEUE_CAP=256; a full queue warms inline — work is never lost), drained outside the publication lock. Step 2: the caller tail (notify, dependency cleanup, FINALIZED) moves to a list the publishing thread runs immediately after releasing the lock; outcome install stays under the lock before notify; slot credits are split: partition charges release in-lock, slot credits release through the tail's `return_slots`. Step 3: `advance_prefix`'s per-sequence work fuses into the publish loop under the slot guard the iteration already holds (`apply_crossed_prefix`, crossing still conditional on the contiguous prefix, I3), and the Published/CallerReplyQueued timeline events batch with the finalize walk. Failure and shutdown paths keep today's inline finalize (defer applies only to a successful pass); a credit-release mismatch fail-stops as the in-lock release does.

Guarantees (why unchanged — full argument in the design doc): ordering (positions fixed at admission by the sequencer; frames assemble in owner-queue order under an epoch check; the slot ring keeps reservation order; publication orders by BatchVersion.sequence, not submit order); single sealer (the decision still runs on the owner worker's turn, or under composition on the caller holding the sealer token); receipts (permits reserved before the seal; inbox budget and room gate unchanged; receipt content and order unchanged); ack contract (native tier replies at the page cache; the reply fires at harvest + release, so the mode can only make it earlier or equal); crash consistency (publication writes no disk bytes; no new or moved boundary; a frame sealed earlier lands at the same allocated position; recovery and replay unchanged; DEC-9 adds no crash-cut requirement).

Files changed (all on wave3/77-write-grouping):

- tidehunter/src/distributed/remote_db.rs — LeasedSealMode, LeasedSealPolicy.mode, k_target WorkConserving branch, three config fields, leased_seal_policy passthrough, `mod seal_mode_config_tests;`.
- tidehunter/src/distributed/tcp/live_client.rs — none (seal predicate and leased_seal_now unchanged by design; the mode flows through k_target).
- tidehunter/src/distributed/remote_db/write_core/worker/seal_policy_tests.rs — four literals gain the explicit Adaptive mode; new work_conserving k_target test.
- tidehunter/src/distributed/tcp/live_client/seal_policy_tests.rs — new predicate-composition test (mode k_target seals every depth below the limit; window-full edge documented).
- tidehunter/src/distributed/remote_db/seal_mode_config_tests.rs — new: absent keys mean today and are not serialized; the three keys round-trip by name; an unknown mode fails at parse.
- tidehunter/src/distributed/remote_db/write_core/publisher_actor.rs — try_combine; on_durable retry; run_publication defer/tail/split-release; actor-loop tail after the release; drain_and_stop inline; publish_pass fusion + apply_crossed_prefix; warm_published/finalize_published split; run_finalize_tail/drain_warm; PublisherShared.warm; test accessors.
- tidehunter/src/distributed/remote_db/write_core/publisher_actor/inline_combine_tests.rs — three tests: budget expiry gives up and the actor still publishes; the retry that takes the lock publishes the queued burst; a zero budget never retries.
- tidehunter/src/distributed/remote_db/write_core/publisher_actor/tests.rs — three tests: deferred finalize returns credits for five sequential writes at capacity four and drains the warm queue; a failed pass in defer mode installs outcomes inline; combine + defer compose.
- tidehunter/src/distributed/nvmeof/live_metrics.rs, live_prometheus.rs — combine counters + export + test accessors.
- tidehunter/src/distributed/remote_db/{pipeline_tests,dead_wal_files_tests,relocation_tests,leased_tests}.rs, tidehunter/examples/support/tcp_cluster.rs — config literals/fixture gain the three fields (or the policy literal gains the default mode).
- benchmarks/kv-research/src/backends/tidehunter.rs — effective-configuration export gains the three values (A/B cell evidence).

rustguides citations (queried before the concurrency edits): #014caf (Effective Rust, MutexGuard RAII section — the guard scope ends the lock hold; the defer tail runs after `drop(state)`/`drop(_draining)` so the tail's leaf locks are never held with the publication lock) and #e418c5 (The Rust Programming Language, ch16 mutex section — try_lock acquisition pattern); the bounded spin in `try_combine` follows the in-tree PUBLICATION_ACTOR_SPIN_BUDGET/wait_control pattern (publisher_actor.rs:92-101, 1144-1186) with the budget as the fixed upper bound.

## 5. Validation

chk wg-chk1 (desktop, log ~/th/logs/wg-chk1-20261207T170246.log), run against the pre-rebase tree (157b1943 base + changeset):

- clippy configs 1-3 (tidehunter: experimental-distributed+test-utils, test-utils, default; all `-D warnings`): rc=0.
- test filters distributed::tcp and distributed::durability: rc=0 (tcp includes the new predicate-composition test).
- test filter distributed::remote_db: 604 passed, 2 failed:
  1. seal_mode_config_tests round-trip — own defect: the test string was spelled `work_conserverving`; serde expects `work_conserving` (snake_case of the variant; the serde error names both accepted values). Fixed on the branch: test strings, the `as_str` label, doc comments and the two test fn names. The A/B script env value was fixed to match (InlineSubmit flagged the same misspelling from my message first).
  2. copy_durable_pass_tests::shutdown_after_a_failed_owner_persist_returns_without_the_owner_deadline — environmental: the run used 157b1943, where 0ca3a5d8 ("Adapt the barrier and copy-durable test vehicles to the nudge changes") rewrites exactly that test (diff hunk @@ -830,27 +847,23 @@). The rebased tree carries the adaptation.
- clippy config 4 (kv-research, test-utils, `-D warnings`): rc=101 — serde_json `json!` recursion limit: the effective_configuration macro expansion already sat at the limit and the three new keys inside it exceeded it. Fixed: the three keys are recorded by index assignment after the macro, mirroring the existing lifecycle_timeout_ms pattern; the macro expansion is back to its former size.
- fixes amended into the single commit 2bdd895f on wave3/77-write-grouping, rebased onto fi13 HEAD 0ca3a5d8 (Main's instruction; no production-code difference between 157b1943 and 0ca3a5d8).
- chk wg-chk2 (warm target dir, rebased tree 2bdd895f, same filters, 17:29-17:50): all 7 steps rc=0 — the 4 clippy configs (`-D warnings`) and the 3 test filters. Test totals: distributed::remote_db 606 passed / 0 failed (the two chk1 failures are green: the copy_durable vehicle with its 0ca3a5d8 adaptation, the seal_mode round-trip with the corrected spelling), distributed::tcp 503 / 0, distributed::durability 33 / 0.
- Final tree: 2bdd895f amended to 0175b5d0, adding only three doc lines (two counter doc comments and one Prometheus help string clarifying that the hit counter counts lock acquisitions that ran the combined drain). Checked by `cargo fmt --check`. The arm binary (runtime/bin/kv-research sha256 1554cde9…, BUILD.DONE 17:53) was built from 2bdd895f — the exact chk2-validated tree — and carries the pre-doc-fix help string; per Main's schedule rule the rebuild from 0175b5d0 waits for the measurement queue to drain (three doc lines, no behavior change).
- Final diff review of 0175b5d0: 15 files, +960/-52; zero unwrap/expect/dbg!/println!/TODO/FIXME and zero unsafe on the production paths (all expect/unwrap occurrences are in sibling test files); every new test lives outside production files per TST-3.

## 6. A/B

RUNNING — chain launched 18:02:46 desktop: 4 interleaved invocations in ABBA order (wg-ab-a1 default, wg-ab-b1/b2 candidate, wg-ab-a2 default), each = 6 cells (abba-write-c1/c2/c4/c8/c16-64-native + abba-point-mixed-c1) × 2 repeats through with_slots_4h.sh, polled transport, aligned cpusets, arm-wg-77 binary sha256 1554cde9… (tree 2bdd895f = chk2-validated). Candidate arm env: TH_LAB_SEAL_MODE=work_conserving, TH_LAB_PUB_COMBINE_BUDGET_US=20, TH_LAB_PUB_DEFER_FINALIZE=true; default arm: unset = stock config. Scripts: ~/th/wg-ab-inner.sh (log wg-ab/run.log, per-invocation retry, dmesg check per invocation) + ~/th/wg-ab-analyze.py. Results filled below when the chain ends. Ship criteria: faster at c4-c16, not slower at c1, same guarantees; otherwise no ship and the arrival-limited finding stands.

Condition-3 note (read-tier split): warm_published is gated on read_cache_bytes != 0 (publisher_actor.rs); every A/B cell runs cache=off (perflab _cell default read_cache=0), so the deferred cache warm is inert in this A/B and the mixed cell's read-tier split is identical by construction in both arms. The run will still record grant_hits/grant_misses, completed_read_ops, and the read-io mean per repetition as the split evidence; a cache-enabled mixed cell would be a new experiment and stays out of scope under the schedule freeze.

Relaunch record: the first launch (18:02:46) failed twice at cell selection — the invocation env lacked TH_PERFLAB_MATRIX=abba-ext, so none of the six abba cells resolved (the cells live in catalogue_ext; the default catalogue holds none of them). Fixed the script, verified all six ids present in catalogue() under the exact env, removed the kept failed-cell fixture, and relaunched 18:21:20. No measurements were lost: selection fails before any cell runs.

Iteration-1 evidence (a1 default vs b1 candidate; b2/a2 still running — the final ABBA medians are appended when the chain ends).

Mechanism (r0 cell, windowed deltas; the §2 actor-queue bottleneck is largely reduced, not eliminated):

| cell | receipt-lag mean default→candidate | actor-passes default→candidate | members/frame | combine hits / gives-up |
|---|---|---|---|---|
| c4 | 3.7 → 1.0 µs (-73%) | 441,581 → 22,814 (-95%) | 1.009 → 1.009 | 290,296 / 9,321 |
| c8 | 12.8 → 3.0 µs (-77%) | 520,534 → 40,016 (-92%) | 1.034 → 1.031 | 454,321 / 89,487 |
| c16 | 41.9 → 5.4 µs (-87%) | 239,396 → 35,808 (-85%) | 1.045 → 1.050 | 379,721 / 177,264 |

The actor-queue wait on the ack path — the dominant growing term in §2 — falls 73-87%. The combining writer runs the publication pass on its own turn, so actor passes drop 85-95%. members/frame stays flat (arrival-limited, exactly as §1/§7 predicted); the win is the reduced queue wait, not more members per frame. The c4 row is the §2 p99-jump onset cell (82→222 µs), and its actor-queue wait falls the most in relative terms.

Iteration-1 per-cell comparison (a1 vs b1; calls/s median, then deltas):

| cell | throughput default→candidate | Δ throughput | Δ p50 | Δ p99 | Δ p999 | Δ coord CPU us/call |
|---|---|---|---|---|---|---|
| c1 | 20,878 → 20,886 | +0.0% | +0.3% | -0.3% | -1.5% | -0.2% |
| c2 | 33,171 → 33,842 | +2.0% | -0.5% | -1.9% | -3.9% | -3.0% |
| c4 | 50,102 → 51,998 | +3.8% | -3.3% | -3.0% | +1.6% | -3.1% |
| c8 | 75,701 → 78,864 | +4.2% | -6.6% | -8.7% | +2.5% | +5.0% |
| c16 | 76,135 → 83,672 | +9.9% | -24.2% | -4.3% | -1.7% | +2.8% |
| mixed c1 | 24,424 → 24,439 | +0.1% | +0.3% | -1.0% | -0.6% | -0.2% |

Ship-criteria read on iteration 1 (a1 vs b1; one round each, not the final medians): faster at c4-c16 (+3.8 / +4.2 / +9.9%), not slower at c1 (+0.0%), mixed c1 flat (+0.1%). Latency falls across the ladder (p50 -24.4% at c16). Coord CPU us/call rises slightly at c8/c16 (+5.0 / +2.8%): the combining writer drains the inbox on its own turn, so per-call coordinator work is marginally higher while total throughput is higher — the expected trade; per-call CPU did rise, this is not a free win on that metric. dmesg checks: a1 = 0, b1 = 0, b2 = 0 (a2r pending). The criteria look met on iteration 1, but the final ABBA medians (a1+a2r vs b1+b2) are not in yet, so this is not a confirmed verdict.

Mixed-cell read-after-write cache hit rate (Main's requirement; from b1/b2, final): the value cache is off in every A/B cell (coordinator_explicit_cache configured_bytes = 0), so the read-after-write cache hit rate is 0% — reads resolve at the device tier (571,851 completed read ops in b1 mixed r0) and the deferred cache warm is inert. The lane file-grant cache, a separate tier, runs at 99.8% (570,914 hits / 937 misses). Because the value cache is off identically in both arms, the read-tier split is identical by construction; the deferred warm cannot regress it here. A cache-enabled mixed cell would be a new experiment and stays out of scope under the schedule freeze.

a2r post-reboot note: the desktop lost power at ~19:53 and killed the 4th ABBA round (a2, default arm) mid-cell at 5/12. a1/b1/b2 finished before the crash and survived intact (ext4 remounted clean; 30 REPORT rows each; b2 raw metrics present). a2 was rerun under the fresh tag wg-ab-a2r (default arm, all six cells × 2 repeats). a1/b1/b2 are pre-crash; a2r and the budget-0 rounds b0a/b0b are post-reboot. The final default median is a1+a2r; the candidate median is b1+b2, the matched pre-crash pair Main approved keeping. Session split caveat: pre-reboot a1/b1/b2 are not directly comparable to post-reboot a2r/b0a/b0b without a same-session control (see the budget-0 session-confound note below). The partial wg-ab-a2 dir is abandoned and is not mixed into any number here.

budget-0 attribution arm (Main's non-waiting requirement): work_conserving + defer_finalize with publication_combine_budget_us=0, which disables try_combine entirely (publisher_actor.rs "zero keeps today's behaviour"), so its combine counters are hits=0 and gives_up=0 by design — not a failure. Status at wrap-up (22:05): b0a and b0b complete (30 REPORT rows each); a2r complete (rc=0, dmesg 0). All ran detached on the desktop (out dir scratch/Wave3/gate/desktop-2026-12-07-postreboot/wg-ab/, logs run-b0.log and run-a2r.log).

POST-REBOOT DATA IS DEGRADED — the budget-0 question is not answerable from it. The post-reboot runs carry anomalously low cells: a2r c4 35,370 and c8 53,953 are about -29% versus the pre-reboot a1 (50,102 / 75,701), and b0b c8 56,648 is -22% versus b0a (72,828), while c16 stays close (a2r 74,957 vs a1 76,135). So the default median (a1+a2r) and the budget0 median (b0a+b0b) are both contaminated for c4/c8. This confirms the session confound directly: c1 budget0 19,394 ≈ a2r c1 19,729 (both post-reboot) versus a1 c1 20,878 (pre-reboot) — combine is inert at c1, so that -7% gap is the restart, not the code. The 3-arm deltas that mix sessions (cand20-vs-default c4 +21%, c8 +23%) are inflated by a2r's degraded c4/c8 and are not real.

Ship decision per Main: UNRESOLVED. The robust, same-session result is the pre-reboot comparison: cand20 (b1+b2) vs default (a1) = c4 +3.4%, c8 +5.0%, c16 +10.9%, c1 flat — that win is real (b1 and b2 agree within ~2%). But whether budget 0 (non-waiting) keeps it cannot be answered from the post-reboot data, which is degraded and cross-session. A clean answer needs a post-reboot cand20 control round (same session as budget0) on a stable desktop — a re-run that is a new experiment under the scope freeze and needs Main's OK. Do not ship a budget recommendation off the current post-reboot numbers.

Resume: the pre-reboot cand20 win is final and shippable on its own terms if Main/user accept the spin. To settle budget 0 versus the spin, re-run a same-session post-reboot A/B (default + cand20 control + budget0) once the desktop is stable, then `python3 ~/th/wg-ab-analyze3.py`. Verify dmesg = 0 in run-b0.log / run-a2r.log. If shipping, push wave3/77-write-grouping (ccc9b290) and open the PR (base wave3/fixes-integration13), then send the hash to Main and ParallelPublishImpl.

## 7. Defects and findings surfaced

1. Arrival-limited grouping (central finding): cross-caller grouping of spread-arrival closed-loop point writes is capped at ~1.12-1.21 members/frame in every measured seal policy. The grouping prize (amortizing per-frame submit + write across members) is reachable only through arrival bursts — InlineSubmit's caller-run turn composition or application batches (Db::write_batch, which stays the primary batching path) — not through any delay-free seal rule.
2. The actor pass cost is linear in carried frames (~3.7 µs/frame, fixed ≈ 0): per-group amortization at the publication actor is small; the win there is turn-cycle latency (combining + shorter holds), which is what the addendum implements.
3. perflab REPORT prose hardcodes the cpusets line (defect above).
4. p999 ≈ 1.6-2.0 ms in the native/ti cells is unexplained by the exported counters (pack halves it); attribution needs a write-timeline run.
5. ti1/ti2 (informational): forcing shallower in-flight is flat-to-slightly-positive at c16 (77.5K/77.7K vs 76.3K native) with the lowest write mean and p99 — the hold branch is not a material c16 cost; consistent with finding 2 and with Main excluding them as candidates.
6. Misleading combine-spin comment (surfaced by the user requirement that write batching be strictly non-waiting): publisher_actor.rs:2303-2307 says the flat-combining retry "waits for this writer's own publication; it delays no write." The bounded spin (up to publication_combine_budget_us) occupies the owner worker's thread after its submit, so it can delay that worker's next turn — other writes' seal — by up to the budget. It does not delay writes already in the combined burst (those are published), but a write arriving during the spin waits for the worker's next turn. The budget-0 attribution arm (work_conserving + defer_finalize with publication_combine_budget_us=0, which disables try_combine per the code's own "zero keeps today's behaviour") isolates the spin: if budget 0 keeps most of the gain the PR ships with budget 0 recommended and the spin documented as optional (default non-waiting); if the gain needs the spin, the recommended budget and the comment go back to Main and the user. The comment is corrected in the PR commit either way.
