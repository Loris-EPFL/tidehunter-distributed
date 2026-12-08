# C1 leased write path: stage map and proposed changes

Branch target: `wave3/74-c1-write-path` (from `wave3/fixes-integration10`).
Code base read: `scratch/Wave3/fi10`. No code written; design only. Parent approves before any code.

Evidence being attacked (LOCAL-DESKTOP, 1 caller, 64 B native write, interrupt mode, write timeline n=4096):
engine-internal p50 39.1 us; wire submit→complete 16.27 us (NVMe-oF 4 KiB QD1 floor 18.8 us); software ~23 us.

## 1. Timeline stage → code map

Stages are emitted in chronological order. `T` = `WriteTimeline`. File:line of the emit and of the work each interval contains.

| Interval (analyzer label) | Start emit | End emit | Work inside (file:line) |
|---|---|---|---|
| gate→enqueue_start (commit setup) 1.10 | `sui.rs:2136` GateAcquired | `write.rs:711` OwnerEnqueueStarted | commit gate + dispatch, `WriteCore::write`→`enqueue_window`→`enqueue_segment` (`write.rs:108,306,603`): in-flight + receipt lookup (`write.rs:632-635`), admission credit reserve (`write.rs:655`), shard/owner collection (`write.rs:700-709`) |
| enqueue_start→alloc_done (validation+alloc) 0.70 | `write.rs:711` | `write.rs:856` OwnerDequeued | allocation critical section: range gate → key shards → owner order → slot (`write.rs:713-855`), `reserve_ordered` (`owner_queue.rs:100`) |
| alloc_done→ready (admission→READY push) 1.29 | `write.rs:856` | `write.rs:1038` AppendEnqueueStarted | batch encode closure (`write.rs:916-980`, `Prepared` event), slot lock + publication install + Allocated→Ready transition + `notify_all` (`write.rs:1015-1027`), `Admitted` event |
| READY→worker_dequeued (queue before seal) 2.90 | `write.rs:1038` | `remote_db.rs:3026` WorkerDequeued (called `worker.rs:244,407`) | `queue.ready` SeqCst store + batch mutex (`owner_queue.rs:132-147`), `wake_owner` mpsc try_send + eventfd write syscall (`core.rs:549-571`, `remote_db.rs:3241-3257`), worker thread wake + schedule, client mutex, `receiver.poll`, `take_ready_group` drain (`worker.rs:234`) |
| worker_dequeued→group_build_start (seal pacing) 0.33 | `remote_db.rs:3026` | `live_client.rs:4553` LiveGroupBuildStarted | worker turn bookkeeping, `progress_leased_flights` harvest (`worker.rs:296`), redrain (`worker.rs:397`), budget extend, `k_target`, `leased_seal_now`, publication-room check, permit reserve, members merge (`worker.rs:407-600`), `submit_leased_group` entry + epoch checks (`live_client.rs:4441-4487`) |
| group_build (seal decision+merge) 0.06 | `live_client.rs:4553` | `live_client.rs:4554` LiveGroupBuilt | `LiveFrame::new`/`new_exact` (`live_client.rs:4492-4503`) |
| built→frame_encoded (encode/CRC) 1.12 | `live_client.rs:4554` | `live_client.rs:2991` LiveFrameEncoded | retention/slot/window/credit checks (`live_client.rs:4519-4540`), extent-switch checks, sample registration, **LiveIoStarted** (`live_client.rs:4874`), `submit_leased_frame`→`write_frame`: `write_buffer` pool acquire (`live_client.rs:2935`, `live_io.rs:1110`, `buffers.rs:126`), `lanes.seal` member copy + header + frame CRC (`live_client.rs:2967`, `leased_lanes.rs`) |
| io_started→io_submitted (submit path) 3.42 / p90 24.9 | `live_client.rs:4874` LiveIoStarted | `live_client.rs:3054` LiveIoSubmitted | `write_buffer` acquire, `lanes.seal`, `submit_write_buffer`→`LiveIo::submit` (`live_io.rs:1181,1278`): range/charge checks, SQE build, `ring.push` into shared SQ (userspace, `sys/linux.rs:217`), operations/requests bookkeeping, **then the submit enter, relocated for observation**: `submit_pending_write`→`flush_submissions`→`Ring::submit` = `io_uring_enter` syscall (`live_client.rs:3031-3060`, `live_io.rs:1556,1593`, `sys/linux.rs:283`). See section 2: the unsampled write pays this same enter at the next harvest flush. |
| io_submitted→io_completed (WIRE wait) 16.27 | `live_client.rs:3054` | `live_client.rs:3473/3495` LiveIoCompleted | kernel NVMe-oF target + device; harvest via `progress_into`→`Ring::next_completion` (`live_io.rs:1669`, `sys/linux.rs:292`) |
| io_completed→receipts_validated (harvest walk) 1.30 / p90 5.6 | `live_client.rs:3473` | `live_client.rs:3696` LiveReceiptsValidated | completion loop, deadline probes, flush probe, `commit_leased_prefix` witness (`live_client.rs:3723`), release walk: slot pop, extent written_end/acknowledged update, released push (`live_client.rs:3660-3700`) |
| receipts_validated→durable_observed 0.62 | `live_client.rs:3696` | `publisher_actor.rs:1825` DurableObserved | `release_leased_replies`→`hand_off`→`GroupCompletion::send`→`completion.durable`→`try_inline` (`remote_db.rs:3119-3210`, `completion.rs:326`, `publisher_actor.rs:1996`), inbox drain, `run_publication`→`validate_receipts`: slot lock, generation/id/digest check, Ready→Durable transition, receipt store (`publisher_actor.rs:1779-1830`) |
| durable→published (PREFIX WAIT+insert) 3.58 | `publisher_actor.rs:1825` | `publisher_actor.rs:1364` Published | publish loop: predecessor check, publication payload take, `stream_positions::admit_stream`, `routing.publish`→`HybridTable::insert_published` (index insert, `native_publication.rs:188`, `hybrid/table.rs:1453`), Durable→Published transition, recent-window push, pending_extents insert (`publisher_actor.rs:1565-1700`), then `advance_prefix` (`publisher_actor.rs:1740`), `durable_cut.published`, `table.advance_applied`, `floor.advance` (`publisher_actor.rs:1349`) |
| published→reply_queued (finalize) 3.11 | `publisher_actor.rs:1364` | `publisher_actor.rs:1943` CallerReplyQueued | per entry `finalize_published`: read-cache warm `record_reference`+`prepare_post_publish`+`insert_prepared` (`publisher_actor.rs:1900-1917`), `in_flight.retire` (`1920`), slot outcome install under lock (`1922-1935`), `finalize_slot`: second slot lock, `slot.done.notify_all` futex wake (`1953`), keys take + `dependencies.remove` (`1956`), keys clear, FINALIZED transition (`1950-1965`) |

The caller's wake-and-return latency after `CallerReplyQueued` is the analyzer's `wake+tail` residual; it is outside engine-internal.

## 2. Explanation: io_started→io_submitted p90 = 24.9 us

The interval runs from `LiveIoStarted` (`live_client.rs:4874`) to `LiveIoSubmitted` (`live_client.rs:3054`). It contains:

1. `write_buffer` pool acquire: a mutex plus a free-list pop (`live_io.rs:1110`, `buffers.rs:126`). No syscall.
2. `lanes.seal`: copy member blocks into the owned DMA buffer, write headers, compute the frame CRC (`live_client.rs:2967`). Pure CPU.
3. `submit_write_buffer`→`LiveIo::submit`: range/charge checks, SQE build, `ring.push` into the shared io_uring submission queue (`sys/linux.rs:217`). **Userspace memory write; no syscall.**
4. **The submit enter, relocated for observation.** `LiveIoSubmitted` is emitted only for sampled writes, and only after `submit_pending_write()`→`flush_submissions()`→`Ring::submit()` = an `io_uring_enter(to_submit, min_complete=0)` syscall (`live_client.rs:3031-3060`, `live_io.rs:1556,1593`, `sys/linux.rs:283`).

**Correction (an earlier draft called this a measurement artifact; it is not).** The sampled enter is not an extra syscall relative to production. `progress_with` calls `flush_submissions()` on **every** harvest turn (`live_io.rs:1694`), and the worker harvests immediately after submit (next turn, `worker.rs:296`). So the unsampled write pays its own `io_uring_enter` for the submit too — at the next harvest's flush, one worker turn later, instead of inside `write_frame`. Sampling only moves the enter earlier so the boundary is observable. Therefore the **p50 of 3.42 us is plausibly real production cost** (buffer acquire + seal + userspace push + submit enter), not an artifact.

**The p90 of 24.9 us tail: cause unverified.** Do not attribute it to "scheduler noise" without evidence. Two candidate causes, not separated:

- **Kernel-side work inside the enter.** `io_uring_enter` runs the NVMe-oF `queue_rq` inline in the kernel, so the submit enter can include the transport send and any io-wq punt. `live_io/tests.rs:1087-1089` documents that for the read path a separate submit enter before the wait costs extra versus one fused enter; the write path's enter cost is unmeasured.
- **Worker-thread preemption/migration.** The `value-wal-tcp` worker is not pinned (`set_thread_affinity` is used only in `live_connect/sysfs.rs:108`). On a desktop running sibling builds it can be preempted or migrated anywhere in the window. A 7× p90/p50 ratio is consistent with a scheduling slice but does not prove it.

**Required check before any change here (data, not inference):** measure `stats.enters`, `submit_calls`, `submit_to_cq_ns`, and `queue_ns` (`live_io.rs:98-160`) on both the sampled and the unsampled c1 write path. `enters` counts every io_uring enter (submit, wait, or polled reap); `submit_calls` counts enters that consumed an SQE. This settles how many enters an unsampled write pays per frame and whether the p90 tail tracks the enter (kernel-side) or the whole window (preemption). Judge changes against these counters, not the traced p90 alone.

## 3. Explanation: finalize (published→reply_queued) = 3.11 us

The interval runs from the `Published` event (`publisher_actor.rs:1364`, emitted after `publish_pass` returns) to `CallerReplyQueued` (`publisher_actor.rs:1943`). Per published batch it performs, under the publication lock on the actor/inline-worker thread:

- **Read-cache warm** (`publisher_actor.rs:1900-1917`): `batch.record_reference` builds the position descriptor, then `prepare_post_publish` + `insert_prepared` hash the key, take the cache shard lock, insert, and may evict. The cache is on by default (`read_cache_bytes` = 8 MiB, `remote_db.rs:509`). This is per-request CPU work that grows with mutation count, running on the thread that owns ordering — the pattern `kvstore-concurrency` says to keep off the ordering thread.
- **`in_flight.retire`** (`1920`): operation-id hash removal.
- **Outcome install** (`1922-1935`): slot lock, `ensure_healthy`→version, debug assert.
- **`finalize_slot`** (`1950-1965`): second slot lock, `slot.done.notify_all` (futex wake of the parked caller, `1953`), keys take + `dependencies.remove` (key-shard removal, `1956`), keys clear, FINALIZED transition.
- **`CallerReplyQueued` timeline event** (`1943`): session mutex (leaf lock).

The caller's actual wake and schedule latency is outside this interval (the analyzer's `wake+tail` residual). So 3.11 us = cache warm + retire + outcome + notify + dependency cleanup + event, all serialized under the publication lock. The cache warm and the futex notify are the largest components; the rest is bookkeeping. The notify is unavoidable (the caller must be woken); the cache warm is a read optimization that does not have to be on the acknowledgement path.

## 4. Proposed changes, ranked by expected saving at 1 caller

All savings are [INFERENCE] design estimates from the stage table, not measurements. Each must be isolated against the current c1 baseline and against a loaded c16 control.

### Change 1 (rank 1): bounded spin before the owner worker parks — expected ~2-2.5 us

**Mechanism.** At c1 the worker parks between frames. The idle park is `worker.rs:794-812` (`receiver.recv()` after `drop(client)`); the adoption-pending park is `worker.rs:748-786` (`receiver.recv_timeout(1ms)`). The next READY arrives via `queue.ready` + `wake_owner` (eventfd write + mpsc `QueueReady`). The handoff costs an eventfd write syscall, a scheduler wake/dispatch, and the worker turn prologue — 2.90 us total.

Add a bounded spin on `receiver.try_recv()` before any blocking receive, mirroring the publication actor's proven pattern (`publisher_actor.rs:101` `PUBLICATION_ACTOR_SPIN_BUDGET` = 20 us, `wait_control` at `publisher_actor.rs:1145-1185`). The spin holds no client mutex (the worker drops it before parking). On a spin hit, loop to the turn top. On budget expiry, block exactly as today. Add spin-hit/park counters like `record_actor_spin_hit`/`record_actor_park`. Cover both park sites (idle and adoption) so a READY during an adoption wait is also caught. Budget: start at ~10-16 us, tunable; the c1 inter-write gap is ~10-20 us, so this should catch most writes.

**Expected saving at 1 caller.** ~2-2.5 us of the 2.90 us handoff. Remaining after spin: `queue.ready` store (~0.1 us), spin-hit detection (~0.05 us), turn prologue (mutex + poll + drain ~0.5 us).

**Effect at 16 callers.** Under load the queue is non-empty, so the worker rarely reaches a park and the spin almost never fires: no CPU waste, no throughput change. At burst boundaries a short spin can catch the next READY faster, a small latency win. Net neutral-to-positive.

**Crash consistency.** None. Pure wait mechanics. The READY store and wake protocol are unchanged; the spin only replaces a blocking receive with a bounded non-blocking poll. No on-disk state, no ordering change.

**Risk.** Low. Main cost is CPU burn at c1 (one core spinning up to the budget per idle gap; ~50% of a core for a 20 us budget on a 39 us write — acceptable for a latency benchmark, tunable). A spin-miss falls back to today's park. The worker thread is unpinned, so a preempted spin simply expires; no correctness dependency.

**Why not caller-inline submit (the suggested candidate).** Caller-inline submit could remove the full 2.90 us handoff, but it is high risk: (a) the worker is the single sealer; a second sealer races the lease-cursor CAS, which fail-stops on mismatch (`live_client.rs:4920-4927` "leased reservation moved under a single sealer"), so a careful idle handshake is required; (b) the permit `VecDeque`, members, and lease-reservation queue are worker-thread-local state (`worker.rs:118-128`); caller-inline submit must share or replicate them; (c) it adds `Client` mutex contention at 16 callers; (d) the prior blocking-inline publication variant cost +16% at 16 callers and was dropped. The spin captures most of the same saving at a fraction of the risk. If the parent wants the full 2.90 us, caller-inline submit is the alternative and needs an approved idle-handshake and shared-bookkeeping design first.

### Change 2 (rank 2): fuse the publication pass with finalize and defer cache warm — expected ~1.5-2.5 us

**Mechanism.** The durable→published (3.58 us) and published→reply_queued (3.11 us) intervals total 6.69 us. Three fusions, all inside `run_publication`/`publish_pass`/`finalize_published` (shared by the actor and the inline worker, so inline publication v1 is preserved):

1. Merge `advance_prefix` (`publisher_actor.rs:1740`) into the publish loop so the checkpoint-state walk reuses the slot lock the insert step already takes, instead of re-locking each sequence. At c1 this is one sequence, but it removes a redundant lock/unlock and a second walk on every pass.
2. Batch the `Published` and `CallerReplyQueued` timeline events with the finalize loop instead of a separate event pass, removing one walk and two session-mutex acquisitions per entry.
3. Move the read-cache warm (`publisher_actor.rs:1900-1917`) off the acknowledgement critical path: enqueue the warm to a bounded background step or the actor's next idle pass, and let `finalize_published` do only retire + outcome + notify + dependency cleanup. The cache is a tier-1 read optimization; a value not yet warm is served by tier-2 remote read, which is correct.

**Expected saving at 1 caller.** ~1.5-2.5 us. Items 1-2 remove lock and loop overhead (~0.3-0.6 us). Item 3 removes the cache warm (~0.5-1.5 us for a 64 B put: hash + shard lock + insert + possible eviction). The futex notify (`1953`) stays; the caller must be woken.

**Effect at 16 callers.** The actor is the serialization point (the skill notes the actor is busy 16-19.4 us per pass at c16, `publisher_actor.rs:94-96`). Shortening the per-pass critical section raises actor throughput and cuts 16-caller write latency. Deferring cache warm slightly raises tier-2 reads for write-then-read patterns at 16; report the read-tier split separately per the skill. Net positive for write throughput.

**Crash consistency.** Publication writes no disk bytes (`publisher_actor.rs:46-51`). The ordered on-disk events (owner frame, then coordinator checkpoint) are unchanged. The fusion must preserve: index insert before the Durable→Published transition, contiguous-prefix advance only across resolved sequences, outcome install before notify. Deferring cache warm is crash-safe: the cache is an optimization, and a miss falls to a correct remote read. Must not reorder index insert against `floor.advance`.

**Risk.** Medium. This touches the publication ordering state machine, which has one writer and a strict total order. The actor and inline paths share one pass implementation (`run_publication`), so both must stay consistent. Cache-warm deferral changes read-after-write hit rate and must be reported. Keep the permit/inbox reservation-before-seal invariant (`publisher_actor.rs:27`, `worker.rs:509-560`) intact.

### Change 3 (rank 3, conditional): fuse the submit flush and the CQE wait enters — expected ~1-2 us IF the unsampled write pays two enters

**Condition (verify first; do not implement on inference).** By code trace, an unsampled c1 write pays two `io_uring_enter` syscalls per frame: a submit enter at the harvest flush (`progress_into`→`flush_submissions`, `live_io.rs:1694`, which runs every harvest turn) and a blocking enter at the CQE wait (`wait`→`submit_and_wait_timeout`, `live_io.rs:1509`, `sys/linux.rs:274`). Fusing them into one `submit_and_wait` (submit+wait) saves one enter (~1-2 us). **But** the review hypothesizes the unsampled path may already fold the submit into the wait's `submit_with_args(1, timeout)` enter — as the read path does (`live_io/tests.rs:1087-1127`: a deferred read's submit and wait are one enter, and a separate submit enter first would be two). If the unsampled write already pays one enter, this change has **no production saving** and is measurement-only. Settle with `stats.enters`/`submit_calls` on the unsampled path (section 2 check) before implementing. If one enter: drop, or keep as measurement-honesty only. If two: implement the fusion.

**Mechanism (only if two enters).** When a wait immediately follows a flush with nothing else to submit, skip the standalone harvest flush and let the single `submit_and_wait` enter do submit+wait. The read path already shows the fused pattern is correct and retires once.

**Expected saving at 1 caller (if two enters).** ~1-2 us p50 (one syscall removed per frame), plus reduced tail exposure from one fewer preemption point. The wire is device-bound (16.27 us vs 18.8 us floor), so the visible gain is smaller than the raw syscall cost.

**Effect at 16 callers.** One fewer syscall per frame; the device-bound wire masks the throughput gain. Neutral-to-positive.

**Crash consistency.** Unaffected. SQE submit+wait semantics unchanged; frame bytes, offsets, and the CQE-as-durability-proof contract identical. The wake-poll re-arm (the enter must carry `GETEVENTS`, `live_client.rs:4210-4220`) must still happen; preserve it in the fused enter.

**Risk.** Medium. Fiddly syscall accounting (`EBUSY`/`EINTR`/`ETIME`, `live_io.rs:1543-1553`), the "submit before park" invariant (`submit_leased_requests`, `live_client.rs:4222-4231`), and flush-vs-wait ordering in the worker turn. A wrong fusion can lose a wake or delay a submit. Isolate against the E0 QD1 floor case; keep tails and errors.

## 5. Evaluation of the three suggested candidates

- **Caller submits the leased frame itself when the worker is idle and the queue is empty.** Evaluated; not proposed as written. It targets the same 2.90 us handoff but is high risk: double-sealer race on the lease CAS (fail-stop on mismatch), worker-local permit/member/reservation bookkeeping must be shared, `Client` mutex contention at 16, and the prior inline-publication +16% regression. Change 1 (pre-park spin) captures ~2-2.5 us of the same interval at low risk and is preferred. Caller-inline submit remains the fallback if the parent wants the full 2.90 us and accepts an idle-handshake + shared-bookkeeping design review.
- **Fusing the prefix wait/insert/finalize steps.** Adopted as Change 2, extended with cache-warm deferral. At c1 the prefix wait is near zero (single writer, contiguous), so the saving comes from removing redundant slot locks, batching events, and moving cache warm off the ack path.
- **Avoiding a syscall on the submit path.** Corrected: the submit enter is real production cost, not a traced-only artifact — the unsampled write pays the same `io_uring_enter` at the next harvest's flush (`live_io.rs:1694`). "Avoiding the syscall" therefore means fusing the harvest-flush enter and the CQE-wait enter into one enter (Change 3), which is a production saving **only if** the unsampled path pays two enters per frame; verify with `stats.enters`/`submit_calls` first. Removing the traced-only enter alone is measurement-honesty, not a production win.

## 6. Validation plan (after approval, not run now)

1. **Preliminary counter check (prerequisite for Change 3 and section 2):** on the unsampled c1 write path, record `stats.enters`, `submit_calls`, `submit_to_cq_ns`, `queue_ns`. Settle the per-frame enter count (does Change 3 save an enter?) and the p90 tail cause (kernel-side enter vs preemption) before touching the submit path.
2. Create the worktree: `git -C .../tidehunter-sharded-wal worktree add ../scratch/Wave3/c1-write wave3/fixes-integration10` then `git switch -c wave3/74-c1-write-path`.
3. Implement one change at a time, each against the current c1 baseline (write timeline n≥4096, 1 caller, 64 B native, interrupt mode) and a loaded c16 control.
4. Change 1: measure the READY→worker_dequeued interval before/after; add spin-hit/park counters; confirm c16 throughput is unchanged.
5. Change 2: measure durable→published and published→reply_queued before/after; confirm c16 actor busy time drops; report the read-tier split for deferred cache warm.
6. Change 3 (only if the counter check shows two enters): measure the wire window and `enters`/`submit_calls` per frame (E0 floor case); confirm no lost wakes under load; keep tails and errors.
7. Crash consistency: publication writes no disk bytes; run the existing recovery/replay tests after each change. No change may acknowledge a frame whose bytes are not in the owner's contiguous CRC-valid prefix.
8. Report p50, p90, p999 and per-stage queue wait per the skill. Mark design estimates [INFERENCE] until measured.

## 7. Open questions for the parent

1. Change 1 spin budget: is ~10-16 us acceptable CPU burn at c1, or prefer a smaller budget with lower coverage?
2. Change 2 cache-warm deferral: is a slightly higher tier-2 read rate for write-then-read acceptable, or must cache warm stay on the ack path?
3. Change 3 is conditional: verify `stats.enters`/`submit_calls` on the unsampled c1 write path first. If it pays one enter (folded), drop Change 3 or keep it as measurement-honesty only; if two, approve the fusion. Separately, should the traced-only enter be removed (submit interval unobservable) or kept but accounted?
4. Is caller-inline submit still wanted as a separate follow-up after Change 1, given the idle-handshake design cost?
