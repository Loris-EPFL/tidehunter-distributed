# Lock-free / share-nothing designs for the TideHunter distributed read path (2026-12-02)

**Scope:** research report for problems 1–4 of `docs/research/LOCK-INVENTORY-2026-12-01.md` (worktree `scratch/Wave3/wt`). Read-only: no repository file was modified. Line anchors below were re-verified in the current tree; they are a few lines off the inventory (e.g. registry 865 vs 859, driver 1319 vs 1312) because that doc predates the latest merge.

## fi13 refresh (2026-12-07)

Anchors re-verified against `scratch/Wave3/fi13`. Three notes bind the write path (see `local://ParallelPublish-design.md`):

1. The slot-CAS shape of §2.1/§5 already exists on the write path: `Sequencer` packs generation + resolution + RELEASED + FINALIZED into one per-slot `AtomicU64` (`write_core/sequencer.rs:10-13,57-64`), with a bounded CAS transition (`:191-222`) and a SeqCst Dekker retirement protocol (`:243-270`). Parallel publication reuses this word as the lock-free per-sequence cursor (claim + off-path tracker scan); no new crate is needed.
2. The kernel-queue facts of §0(c) and §3.1-3.2 bind the sealer analysis: one sealer thread submits to one CPU-mapped io queue (nvme-tcp per-queue llist; blk-mq hctx per CPU), so `nr_io_queues`/`nr_poll_queues` (`distributed/nvmeof/live_connect.rs:109-121`) buy parallelism only across several submitting CPUs. Several sealers per owner need CAS-allocated offsets and are gated on the sealer-busy measurement (design §6).
3. `arc-swap` is already a direct dependency (§5 dependency review); the design uses it for the retained-epoch admission snapshot that harvesters read.

---

## 0. Verdict on the three explicit questions

**(a) Is an sbitmap-style allocator + slot-indexed arrays + per-position CAS coalescing table better than hash-striped mutexes for problem 1?**

**Yes for the allocator, and yes for the index, but the decisive reason is not contention — it is that the current critical section is O(in-flight) work that must not be in any lock.** Two measured facts drive this:

- The registry hold *grows with concurrency*: 3.66 µs mean at c16, **7.38 µs at c36** (1 KiB), 13.12 µs at c36/64 KiB. A constant-time critical section cannot do that. `available_slot` scans up to `slots` weak counts, and `reserve_entries` calls `clear_slot` — a full bucket-chain unlink — **on the allocation path** whenever the free list is short. That is the growth.
- Contended acquisitions cost 33–60 µs each (wait/op ÷ contended/op: 9.66 µs ÷ (1.33×0.218) ≈ 33 µs), i.e. every collision is a *park/wake round trip*, not a spin. So the design rule is **never block on the read path**: claim with a CAS, and if the claim loses, fall back rather than sleep.

Given that, hash-striped mutexes are a poor fit: striping multiplies the O(in-flight) work across stripes (each stripe still scans slots and unlinks chains), and `clear_slot` for one slot touches chains that may live in any stripe, so striping forces either nested locks or a probe over all stripes. The right decomposition is:

1. **credit** → one atomic bitmap per owner (`AtomicU64`, ≤64 slots), claimed by a bounded CAS loop, released by `Drop` of the last `Arc<ReadFlight>` — i.e. the refcount *is* the reclamation epoch, so no epoch GC and no `unsafe`;
2. **coalescing** → a *slot-keyed* fingerprint table (the inverse of blk-mq's `tag → request` array), generation-free because the exact position is compared against the flight itself;
3. delete `buckets`/`entries`/`free`/`slot_heads` and the reclaim-on-allocate sweep.

That is not "lock-free for its own sake": it is the only shape in which the critical work is O(1) and the memory is O(slots) instead of O(members). The current index reserves `ENTRY_BYTES` per member (≈80 B × ~11 k entries/owner at the default 64 MiB budget) while only ~51 flights exist; the fingerprint table is 51 × 8 B.

**(b) Can multiple threads call `io_uring_enter` on one ring concurrently?**

**Kernel: yes, serialized on `ctx->uring_lock`; crate: no, not for submission or completion, only for `submit()`.** Details and citations in §3.2. What must stay single-threaded regardless: SQE writes plus SQ-tail publication, and CQ-head consumption. With `IORING_SETUP_SINGLE_ISSUER` a second submitting task gets `-EEXIST` (enforced, not advisory). With `DEFER_TASKRUN` (which requires `SINGLE_ISSUER`) all task work and the IOPOLL pass run only on the submitter task. IOPOLL polling itself happens **under `uring_lock`**, so a polled enter blocks other threads' submissions for the duration of the poll — exactly the shape of our 5.4 µs driver hold.

**(c) Would ring-per-thread beat a shared ring per lane, given NVMe-oF queue counts?**

**No, not in this deployment.** The device-facing parallelism is `nvme.poll_queues` / `nr_io_queues`, and the io_uring man page states poll queues "will be shared appropriately between the CPUs in the system, if the number is less than the number of online CPU threads". Rings beyond poll queues do not buy device parallelism; they only multiply per-ring cost (fd, mmap, registered-file table, buffer pool) and add concurrent pollers on the same CQ (`nvme_poll` takes `nvmeq->cq_poll_lock`). The existing "one ring per lane, lane pinned to a queue CPU" already matches the hardware. Fix the lane's *ownership*, not the ring count.

---

## 1. Ground truth: what the code actually does

| Mechanism | File:line (current tree) | What the lock protects | Why it is long |
|---|---|---|---|
| per-owner `flights: Box<[Mutex<FlightRegistry>]>` | `remote_db/pending_read.rs:865`, `:69` | (a) position→in-flight multimap (`buckets`,`entries`,`slot_heads`), (b) slot credit (`available_slot`, `free`), (c) index capacity (`reserve_entries`) | `available_slot` (`:188`) scans up to `slots` `Weak::strong_count` + `flight_ready[slot].is_ready()` loads; `reserve_entries` (`:297`) sweeps idle slots and `clear_slot` (`:~270`) unlinks whole chains; `insert` (`:316`) re-runs `clear_slot` then chain-inserts per member |
| lane `driver: Arc<Mutex<ReactorLane>>` | `:1319`, taken `live_inline.rs:216`, `:468` (each wait iteration), `:595` (finish); lane worker `live_lane.rs:239/315/330/494/522` | `LiveReadCache`: grants, `LiveIo` (io_uring ring, operation/request maps, buffer pools) | held across `io_uring_enter` in `begin_inline` and `inline_progress`; also across the client mutex and grant drain on the worker path |
| `BatchSignal { wait_lock, changed }` | `:690`, `notify` `:709`, wait `:610-660` | batch readiness predicate | one mutex + `notify_all` per completed flight (≈2.8 acq per `get_many`, 2.72 µs hold) |
| `FlightSignal` | `:717` | per-flight retirement + batch subscription list | 0.09 µs hold, 30 contended in 774 k acquisitions — not a problem |
| `InlineFlight.signal` | `tcp/live_read/inline.rs:456` | follower park / delivery | 0.6–1.2 µs hold, ≤0.02 % contended — not a problem |

Measured (lockprof JSON, `raw/*/result/read-diagnostics.json`, deltas of `live_nvmeof`+`coordinator` counters; denominator = `read_rpc_count`):

| cell | registry acq/op · contended · hold | driver acq/op · contended · hold | batch signal | inline signal |
|---|---|---|---|---|
| read-c16-1024 | 1.33 · 21.8 % · 3.66 µs | 2.50 · 10.2 % · 5.40 µs | — | 1.03 · 0.0 % · 0.60 µs |
| read-c36-1024 | 1.38 · 37.4 % · 7.38 µs | 2.43 · 15.0 % · 7.24 µs | — | 1.10 · 0.0 % · 0.97 µs |
| read-c16-65536 | 1.34 · 18.7 % · 6.13 µs | 2.56 · 9.3 % · 9.22 µs | — | 1.09 · 0.0 % · 0.74 µs |
| read-c36-65536 | 1.45 · 34.1 % · 13.12 µs | 2.47 · 15.2 % · 12.87 µs | — | 1.16 · 0.0 % · 1.24 µs |
| getmany32-c16-1024 | 1.0 · 13.9 % · 6.57 µs | — | 2.83 · 3.3 % · 2.72 µs | — |

Two more measured facts that shape the design:

- **Coalescing almost never fires.** `read_profile_live_inline_fallback_coalesced` is 38–405 per ≈131 k reads at c16 and 141–1068 at c36 (0.03 %–0.8 %, worst case the 64 KiB/c36 cell). The position index is not earning its complexity in this workload [measured].
- **The leader/follower split is already doing the heavy lifting.** At c36/64 KiB, `live_inline_reap_contentions` = 67,741 and `reap_handoffs` = 29,906 per 130,910 inline reads: ~52 % of inline reads find a leader already reaping and park on their own flight (cheap), rather than entering the driver.

---

## 2. Problem 1 — per-owner flight registry (22 % at c16, 50 % at c36)

### 2.1 Candidate A — atomic credit bitmap + slot-keyed fingerprint index (recommended)

**Mechanism.**

- **Credit.** One `AtomicU64` per owner with 1 = free (default ~51 slots at 5 owners ⇒ one word). Claim: bounded CAS loop, take `trailing_zeros`, skip a slot whose `flight_ready[slot]` is not yet ready (a stale generation), retry ≤ `ATTEMPTS` (the file already uses this pattern in `LaneScheduling::ATTEMPTS`, `pending_read.rs:~975`). Release: `impl Drop for ReadFlight` → `free.fetch_or(1 << local)`.
- **Index (coalescing).** `keys: Box<[AtomicU64]>` indexed by slot, one 64-bit hash of the flight's first position, `0` = free. Lookup: `h = hash(node, position)`; probe `(h + i) & mask` for `i < PROBES` (4–8), skip `0` and mismatched hashes, `Weak::upgrade`, then **verify** `flight.positions.iter().any(|p| p == position)`. Insert: publish `keys[slot]` *after* the position vector is filled, with `Release`; lookup reads with `Acquire`. Remove: `Drop` stores `0`. No deletion, no tombstones, no epoch, no generation counter — the exact position compare rejects a reused slot whose new key happens to hash the same.
- **Slot-indexed arrays already exist** (`flight_ready[slot]`, `inline_wakers[slot]`); only their *allocation* was under the mutex.

**Why it is safe:** all of it is safe Rust (`AtomicU64`, `Weak`, `Arc`); ordering is the standard publish pattern the file already documents for `FlightSignal`. No `unsafe`, so it does not trip the AGENTS.md "ask before adding `unsafe`" gate.

**Why it is the right primitive, in kernel terms:**

- `struct sbitmap` is exactly "bits spread over words, per-CPU allocation hint, `test_and_set_bit_lock` per candidate" (`include/linux/sbitmap.h:47-85`, `lib/sbitmap.c:158-190`). At our depth (≤64 bits) one word with a hint replaces the per-CPU hint array.
- `blk-mq` decouples *tag allocation* (sbitmap) from *tag → request* (`tags->rqs[tag]`, `include/linux/blk-mq.h:779-788`: `prefetch(tags->rqs[tag]); return tags->rqs[tag];`). That is precisely "credit bitmap + slot-indexed array", and it is why blk-mq needs no lock on the dispatch path.
- NVMe's completion demux is the same array lookup plus a 4-bit generation: `command_id = genctr<<12 | tag` (`drivers/nvme/host/nvme.h:571-605`), with the generation checked against the (possibly reused) request. Our equivalent check is comparing the exact position — stricter than a generation.
- The "insert-if-absent, else join" semantics we need are the page cache's: `filemap_get_folio(index)` → `folio_trylock` claim → on failure `folio_put_wait_locked` (sleep on that folio's bit) → retry (`mm/filemap.c:3776-3831`), and `filemap_add_folio` returning `-EEXIST` → `goto repeat`. The buffer cache is the older version of the same: `__wait_on_buffer` is `wait_on_bit_io(&bh->b_state, BH_Lock, …)` (`fs/buffer.c:121-124`). **Position-keyed claim with waiters parked on the object, never on a global lock.**

**Cost/benefit:** removes ~1.3–1.5 acquisitions/op and the O(slots + chains) hold; index memory drops from O(members) to O(slots). Estimated complexity: **M** (~200–250 changed lines in `pending_read.rs`, no new files, no new crate).

**Risks:** (i) multi-member lane waves have only their first member indexed → coalescing for waves degrades; measured impact ≤0.8 % duplicate reads, and the counter to watch is `read_singleflight_coalesced_members` (`diagnostics.rs:333`). (ii) Probe length bounds worst-case lookup; a full table means "no coalescing", not a failure. (iii) The byte accounting (`member_charge`'s "three buckets per member") becomes over-conservative; changing it alters admission thresholds, so leave it for a separate, measured change.

### 2.2 Candidate B — two locks: atomic credit + the existing index under a narrow mutex

Keep `FlightRegistry` (buckets/entries) but (i) allocate credit from the bitmap, (ii) take the index mutex only for `find`/`insert`/`clear`, (iii) move `clear_slot` out of `reserve_entries` into the `Drop`/retire path so the section is O(members) insert only.

This is the smallest correct change (~60 lines) and it directly attacks the measured growth: hold should fall from 3.7–13 µs to sub-µs. It leaves one acquisition/op on a blocking mutex at 22–37 % contention, which at ~33 µs per park is still ~7–12 µs/op. **Predicted to halve, not eliminate, the 22 %** [INFERENCE: from hold × contention arithmetic]. Recommended as the first, independently revertable step, then Candidate A if the gate (§7) fails.

### 2.3 Candidate C — sharded index (dashmap / `scc` / `papaya` / position stripes)

- `dashmap 6.2.1` (MIT, in `Cargo.lock` only via the `scylla` dev dependency — **not** compiled into tidehunter): sharded `RwLock<HashMap>`; allocates on insert/resize; still a blocking `RwLock` per shard. Would replace one long lock with 4×CPU short locks, but does not remove the O(in-flight) work unless the sweep is also moved.
- `scc::HashIndex` (Apache-2.0, 3.9.3, GitHub repo **moved to Codeberg and unmaintained there**) — lock-free reads via `sdd` epoch reclamation; `HashMap` uses per-bucket RW locks. Adds a second reclamation crate.
- `papaya 0.2.5` (MIT, active) — lock-free reads with `seize` hazard-pointer pinning; `HashMap` grows by allocation. Its own docs say pinning is per-operation: an extra guard per read.
- All three allocate and grow; all three would need their entry type to hold our `Weak<ReadFlight>`, and none gives "bounded, no hot-path allocation".

**Verdict: not recommended as a dependency.** Their mechanisms (per-bucket atomic heads, deferred reclamation) are what Candidate A already achieves without them. Striping by `hash(position) % S` is also structurally wrong here because `clear_slot` must unlink entries that may sit in any stripe.

### 2.4 Option 0 — delete the index

Given 0.03–0.8 % measured coalescing, "always allocate a slot, never coalesce" is defensible for this workload and deletes the whole structure. **Do not do it blindly:** the rate is workload-dependent (hot-key/checkpoint-replay locality), and a flash crowd would multiply device reads. Keep it as the control arm in the experiment (§8): it makes the cost of coalescing measurable, and it is a legitimate end state if the fingerprint table's hit rate matches the current one.

---

## 3. Problem 2 — lane driver mutex held across `io_uring_enter` (11–12 %)

### 3.1 What the kernel does for the same problem

- **NVMe/TCP host:** submission is a *lockless* `llist` that "accepts block I/Os from all CPU cores" (`drivers/nvme/host/tcp.c`, per-queue `req_list`), drained by the per-queue kernel thread; the send path is guarded by `mutex_trylock(&queue->send_mutex)` **only when the caller is on the queue's own CPU** (`queue->io_cpu == raw_smp_processor_id()`), otherwise the work is punted to `queue_work_on(queue->io_cpu, …)`. That is "try, never block; otherwise hand to the owner".
- **NVMe/RDMA host:** no send lock at all — one QP per queue, `ib_post_send` on the per-queue QP (`drivers/nvme/host/rdma.c:1218,1621`), queue state only under `queue_lock` on control paths.
- **SPDK:** `spdk_nvme_qpair` is documented "should only be used from a single thread at a time (mutual exclusion must be enforced by the user)" (`include/spdk/nvme.h:1966`); I/O path is one `spdk_thread` per core with an `io_channel` per thread, message passing over a lockless ring; "avoiding software locks and even atomic instructions" is the stated design goal (`spdk.io/doc/concurrency.html`).
- **ReFlex:** "Each ReFlex server thread uses a dedicated core with direct and exclusive access to a network queue pair … and an NVMe queue pair"; threads coordinate only for QoS tokens (`papers/parsed/ReFlex-2017.md:67,93,178`).
- **Oracle io_uring integration:** "per-process ring contexts that eliminate inter-process synchronization … each process or thread owns a private io_uring context" (`papers/parsed/Oracle-io-uring-2026-v1.md:11,27`).

The common shape: **producers publish lock-free into a per-queue ordered structure; exactly one owner touches the ring/queue; the fast path may try to take the queue but never sleeps on it.**

### 3.2 Facts about io_uring concurrency (verified in v6.12 source)

| Question | Answer | Evidence |
|---|---|---|
| Multiple threads `enter` on one ring? | Yes. Submission takes `mutex_lock(&ctx->uring_lock)` around `io_submit_sqes`; completion waiting is a separate path. | `io_uring/io_uring.c:3346-3390` |
| IOPOLL with many enterers? | Allowed, but each polled enter holds `uring_lock` while polling, and the man page says it polls "until one or more completions become available, or until the process has exceeded its scheduler time slice". So a polled enter **blocks other submitters**. | `io_iopoll_check` `io_uring.c:1500-1520`; `io_uring_enter(2)` |
| `SINGLE_ISSUER`? | Enforced: only the creating (or enabling) task may submit; others fail `-EEXIST`. | `io_uring_setup(2)`; `register.c:180`, `io_uring.c:3682` |
| `DEFER_TASKRUN`? | Requires `SINGLE_ISSUER`; task work and the local/IOPOLL pass run only on `submitter_task` (`io_allowed_run_tw`), else `-EEXIST`. | `io_uring/io_uring.h:418-422`, `io_uring.c:1305` |
| Can two threads push SQEs into one ring (userspace)? | **No, not safely.** SQ tail publication is a plain `Release` store after a cached head/tail update; two producers clobber each other. `SubmissionQueue::push*` takes `&mut self`. | `io-uring-0.7.14/squeue.rs:231-236` |
| Can two threads reap the CQ? | Not with the crate: `completion()` takes `&mut IoUring` and the CQ keeps a cached head; two consumers would double-consume. | `io-uring-0.7.14/lib.rs:282,299`; `cqueue.rs:185+` |
| Is `Submitter` sharable? | Yes: `submit*` take `&self` and `IoUring` is `Sync`. `submit()` reads the current SQ length, so a concurrent publisher is harmless — the kernel serializes. | `lib.rs:116-117,226-244` |

**So the practical rule:** one thread owns the `IoUring` (push + pop); any thread may call `submit()` if the ring is shared, which is useless without push rights. Moving only the syscall out of a lock is therefore **not expressible with this crate without either (a) an `UnsafeCell<IoUring>` + token, or (b) a separate ring-owning entity.** (a) needs `unsafe` and an approval; (b) is the actor design below and needs none.

### 3.3 Candidate A — shrink and split the section (recommended first step)

`ReactorLane` today couples two things with very different contention: **grant/cache state** (needed by many threads, short) and **the ring** (single-owner resource, long). Split them:

- `driver: Mutex<ReactorLane>` holds only `LiveReadCache` bookkeeping (grant table, flight→slot maps, retirement).
- `ring` moves to a per-lane owner token (`Mutex<RingState>` holding `LiveIo`'s ring, operation/request maps and pools).
- Submit: reserve + publish the flight under `driver` (short) → take the ring token → push SQE, enter, drain this ring's CQ → release → retire flights under `driver` (short).
- Fast-path policy: `try_lock` on the ring token for inline callers; on failure fall back to the lane inbox (the existing, counted `live_inline_fallback_*` route) instead of parking.

Effect: no lock is held across a syscall by a *cache* waiter; the ring token's section is only the syscall, and its utilization is `inline_callers × entry/latency` ≈ `8 × 4 µs / 65 µs ≈ 0.5` at the configured 8 inline reads per lane — below 1, so no convoy. Predicted to remove most of the 11–12 %; complexity **M** (~150 lines, mostly moving fields), no new deps, no `unsafe`.

This is the direct analogue of NVMe/TCP's `send_mutex` trylock + `queue_work_on(io_cpu)`, and of SPDK's "one owner per queue pair".

### 3.4 Candidate B — single-owner ring with lock-free MPSC publish (the kernel nvme-tcp shape)

All inline submissions become messages into the lane's existing bounded inbox; the lane worker owns the ring and does one enter per turn for everything queued (batching amortizes the 3.7–7.1 µs entry). Results retire flights and wake waiters on their own flight signal (already cheap).

- **Precedent:** nvme-tcp `req_list` (llist, all CPUs) → per-queue thread; DPDK `rte_ring` multi-producer (head CAS, ordered tail publication, `rte_ring_c11_pvt.h:85-140`); eRPC's per-thread endpoint with a fixed slot array and session credits (`papers/parsed/eRPC-2019.md:97,201`).
- **Benefit:** zero ring lock, one enter per turn instead of 2.5–3.7 per read; `io_uring` batching is worth 5–6× CPU per op at batch 16 (`papers/parsed/DBMS-io-uring-Study-arXiv-2512.04859.md:73`).
- **Cost:** one cross-thread wake per non-leader submission (~1–3 µs), plus a latency floor set by the actor's turn. At c1 this is a regression unless the caller is allowed to be the leader (which is what the current design does). Complexity **L**; changes the latency profile of the hottest path.
- **Verdict:** do it only if Candidate A leaves the driver above the gate at c36, or if `get_many` becomes the dominant case.

### 3.5 Candidate C — ring per thread / per caller (rejected)

- Poll queues are the scarce resource and are shared when fewer than CPUs (`io_uring_setup(2)`); more rings do not create more device queues.
- Concurrent pollers on one CQ serialize on `nvme_poll`'s `cq_poll_lock` (`drivers/nvme/host/pci.c:1117-1130`), although the pending check before it is lock-free.
- Each ring costs an fd + mmap + registered-file table + its own buffer pool, and the code charges buffers per lane already.
- FaSST measures the cost of *sharing* queues on RDMA: one QP per thread gives 10.9 Mrps, three threads sharing QPs gives 2 Mrps (**5.4× lower**) (`papers/parsed/FaSST-2016.md:164,174`). That argues for *not sharing queue pairs*, which we already satisfy at lane granularity — it does not argue for more rings than queues.

Keep ring-per-lane; make the lane's ring single-owner (A or B). If a future deployment gives one poll queue per caller CPU and `read_lanes` ≥ callers, revisit C.

---

## 4. Problem 3 — batch completion signal (6 %, `get_many` only)

Measured: 2.83 acquisitions per `get_many` call, 3.3 % contended, 2.72 µs mean hold, ≈11 µs/call of wait in this cell (the inventory's 55 µs/call comes from a different denominator and cell; same order). The mutex is not protecting data — readiness is already `flight_ready[slot].is_ready()` atomics; the mutex exists only as the lost-wake guard, and `notify_all` wakes the whole herd.

**Candidate A — eventcount + wake batching (recommended).**
`BatchSignal { done: AtomicUsize, total: usize, parked: AtomicUsize, wake_word: AtomicU32 }`:

- `finish_one`: readiness check without any lock; on progress `done.fetch_add(1, Release)`; wake only when `done` crosses a batch boundary or reaches `total` — the sbitmap rule `wake_batch = clamp(depth / SBQ_WAIT_QUEUES, 1, SBQ_WAKE_BATCH)` with `SBQ_WAIT_QUEUES = 8`, `SBQ_WAKE_BATCH = 8` (`lib/sbitmap.c:406-429`), and the `completion_cnt`/`wakeup_cnt` CAS gate that turns N frees into one wake (`lib/sbitmap.c:599-618`).
- Waiter: `prepare_wait` (bump `parked`) → re-check readiness/`done` → park with deadline on `&signal.wake_word` via `event-listener` (5.4.2, Apache-2.0/MIT, already in the tree via `scylla`) or `parking_lot_core::park` (0.9.12, already compiled; MIT/Apache-2.0; `park(key, validate, before_sleep, timed_out, token, timeout)` — address-keyed, `validate` runs under the bucket lock, which is exactly the no-lost-wake point).
- Semantics match folly's EventCount: `prepareWait` before checking the condition, `notify`/`notifyAll` after making it true (`folly/synchronization/EventCount.h`).

Effect: 1–2 wakes per batch instead of one mutex+`notify_all` per flight; no herd; the predicate stays atomic. Complexity **S** (~40 lines). Risk: none to correctness (idempotent readiness), and the fallback is the current condvar.

**Candidate B — one `eventfd`/futex word per batch**, `read()` returns the accumulated count. Cleaner wake accounting, costs an fd per active batch (bounded by `max_pending_reads` = 256). Use only if Candidate A's park still shows.

**Candidate C — keep `FlightSignal` as is.** Correct: 774 k acquisitions, 30 contended, 0.09 µs hold. Do not touch.

---

## 5. Source → code mapping (what to reuse, what to reject)

| Source mechanism | Where it lives | Maps to | Classification |
|---|---|---|---|
| sbitmap alloc + wake batching | `lib/sbitmap.c:158-190, 406-429, 599-618` | credit bitmap (P1), batch wake gate (P3) | **directly reusable algorithm** |
| blk-mq `tags->rqs[tag]` | `include/linux/blk-mq.h:760-788` | slot-indexed arrays, slot-keyed index | **directly reusable shape** |
| NVMe `command_id = genctr\|tag` | `drivers/nvme/host/nvme.h:571-605` | slot reuse ABA guard (we use exact position instead) | adaptable |
| page-cache claim + wait on object | `mm/filemap.c:3776-3831` | per-position claim, waiters on flight | **directly reusable shape** |
| buffer-cache `BH_Lock` wait | `fs/buffer.c:121-124` | same | conceptual confirmation |
| nvme-tcp llist + `send_mutex` trylock | `drivers/nvme/host/tcp.c:380-410, 1293` | ring ownership, never-block fast path | **directly reusable policy** |
| nvme-rdma one QP per queue, no send lock | `drivers/nvme/host/rdma.c:1218,1621,1999` | why ring-per-lane is right | conceptual |
| SPDK share-nothing, qpair single-thread | `spdk.io/doc/concurrency.html`, `include/spdk/nvme.h:1966` | design order validation | conceptual |
| `io_uring` uring_lock / SINGLE_ISSUER / IOPOLL | `io_uring/io_uring.c:1500,3346`; man pages | (b) answer; do not share a ring's push/pop | binding constraint |
| DPDK `rte_ring` MPSC | `lib/ring/rte_ring_c11_pvt.h:85-140` | Candidate B publish protocol | adaptable |
| folly EventCount | `folly/synchronization/EventCount.h` | P3 | adaptable |
| ReFlex / eRPC / KVell / FaSST / ntprof / Oracle io_uring | `papers/parsed/*.md` | per-thread queues, slot arrays, QP sharing cost, NVMe/TCP llist, private rings | conceptual + quantitative |

Rejected: `scc` (repo moved to Codeberg, unmaintained there; epoch crate), `papaya`/`dashmap`/`flurry` (allocating, guard-based; no bounded preallocated variant), `left-right`/`evmap` (write-rare; our index writes once per read).

**Dependency review.** No new crate is required. `arc-swap 1.7.1` is a direct dependency already (`Cargo.toml`) and is the right type for `inline_wakers[slot]` (`ArcSwapOption<InlineFlight>` replaces `Mutex<Weak<InlineFlight>>`: 261 k acquisitions, 0 contended today, but it removes a lock word and a write on the hot line). `parking_lot_core 0.9.12` and `event-listener 5.4.2` are already in `Cargo.lock` (the latter only via the `scylla` dev dependency); making either a direct dependency is a manifest line, MIT/Apache-2.0, no version change — still needs the "ask before adding a crate" approval, and `parking_lot_core::park` adds `unsafe` at the call site.

---

## 6. Ranked recommendation

| Rank | Change | Problem | Effort | Expected effect | Risk |
|---|---|---|---|---|---|
| 1 | Atomic credit bitmap per owner + `Drop`-based release; move `clear_slot` sweep from allocate to retire | 1 | S–M | removes O(slots+chains) hold; hold 3.7→<1 µs, and kills the growth at c36 | low; all safe Rust |
| 2 | `try_lock` on the lane driver for inline submit/reap, fall back to the lane route instead of parking | 2 | S | converts 10–15 % parks (33–60 µs each) into counted lane fallbacks | low; existing fallback path |
| 3 | Eventcount + `wake_batch=8` for `BatchSignal`; no user mutex on the waiter path | 3 | S | 2.8 acq/call → ~0.4; removes the herd | low |
| 4 | Slot-keyed fingerprint index (Candidate A) replacing buckets/entries/free | 1 | M | removes the last read-path blocking mutex; index memory O(slots) | medium; coalescing becomes best-effort |
| 5 | Split `ReactorLane` into cache state + ring state so no cache waiter holds a lock across `enter` | 2 | M | removes the remaining driver convoy | medium; touches the inline handoff |
| 6 | Single-owner ring + MPSC publish (nvme-tcp shape) | 2 | L | one enter per turn; best for `get_many` | high; changes hot-path latency shape |
| — | ring-per-thread | 2 | L | no device parallelism gained | reject |
| — | `dashmap`/`scc`/`papaya` | 1 | M | replaces one lock with many; still allocates | reject |
| — | delete the coalescing index | 1 | S | removes the structure; ≤0.8 % duplicate reads in these cells | keep as control arm, not default |

Ordering rationale: 1 and 2 remove the two measured *parks* and the O(in-flight) work with the smallest diffs; 3 is independent and only affects `get_many`; 4 and 5 are the structural completions, gated on measurement.

---

## 7. Gates for accepting each step (use the existing lockprof harness)

Baseline: current `arm-lockprof-lab` cells `read-c16-{64,1024,8192,65536}`, `read-c36-*`, `getmany32-c16-1024`.

For each step, accept only if all hold:

1. `lock_flight_registry_wait_ns / operations` ≤ 5 % of mean latency at c16 **and** c36; `lock_lane_driver_*` likewise (rows 4 and 5 of the inventory are the reference).
2. `read_profile_live_inline_fallback_coalesced` does not rise above 2 % of reads (the fingerprint table's coverage loss must be visible, not assumed).
3. `read_singleflight_coalesced_members` does not fall by more than the measured duplicate rate justifies; report it before/after.
4. No rise in `read_profile_live_inline_reap_contentions`, `admission_retry_lane`, or p99 API latency beyond the c=1 noise band.
5. Correctness: the existing inline/lane/coalescing tests (`lane_tests::coalesced_submissions_share_one_flight`, `read_profile_*` counters, admission tests) pass unchanged; crash-consistency paths are untouched (no WAL/index involvement).

---

## 8. Minimal validation experiments

1. **E-P1a (credit bitmap only).** One change, both concurrency points, 1 KiB. Success: registry hold < 1 µs and wait/op < 3 µs at c36; `fallback_credit` stays 0.
2. **E-P1b (index).** Compare three arms on the same cells: current, fingerprint table, **no index at all**. The no-index arm bounds the value of coalescing in this workload; if fingerprint ≈ no-index on latency and both are under the gate, keep the simpler one.
3. **E-P2a (trylock).** Measure the fallback rate. Success: driver wait/op ≤ 2 % of latency and fallback rate ≤ 15 % at c16 (it is the same population that contends today). If the fallback rate explodes, the hold — not the lock — is the problem: go to step 5.
4. **E-P2b (split ring/cache).** Same cells plus `getmany32`; check `read_enters` per call falls or stays flat (it should — the split must not add enters).
5. **E-P3.** `getmany32` at c16: batch-signal acq/call < 1, wait/call < 2 µs, and p99 unchanged or better.
6. **Closed-loop caveat (project rule).** At c36 the p50 is already far above the c1 p50 (queueing, not service time). Report c16/c36 rows as *throughput/queueing* results, and use c1–c8 for latency claims; otherwise a "lock fix" that only changes queueing behaviour will look like a latency win.

---

## 9. Unresolved / cheapest resolution

- **Which of the two registry costs dominates — the map or the slot scan?** Cheapest: one counter around `available_slot`+`reserve_entries` and one around `find`+`insert` in a local build; or implement Candidate B (split) and read the hold delta. [Unknown; both are O(in-flight) and both must go.]
- **Duplicate-read rate under Sui checkpoint replay at c16/c36.** The lockprof cells are synthetic. The fingerprint table's coverage decision should be re-checked on a real checkpoint replay (`read_singleflight_coalesced_members`, `fallback_coalesced`). [Not measured here.]
- **Whether `reserve_entries`' sweep is the main contributor to the hold growth.** `clear_slot` count per allocation is not exported; one counter answers it.
- **Whether the *device* is the limiter at c36/64 KiB** (`nvme_flight` mean ≈ 152 µs in that cell): if so, removing 30 µs of lock wait may show in p99 but not in throughput. Report both.
- **Poll-queue geometry of the target fleet** (`nvme.poll_queues`, `nr_io_queues`) — needed before any ring-count change, and already gated by `pin_read_lanes` validation (`remote_db.rs:361`).

---

## 10. Sources

Kernel (v6.12; same code in master unless noted):
- `lib/sbitmap.c`, `include/linux/sbitmap.h` — https://git.kernel.org/pub/scm/linux/kernel/git/torvalds/linux.git/tree/lib/sbitmap.c?h=v6.12
- `block/blk-mq-tag.c`, `include/linux/blk-mq.h`, `block/blk-mq.c` — tag alloc, `blk_mq_tag_to_rq`, `blk_hctx_poll`
- `drivers/nvme/host/nvme.h`, `pci.c`, `tcp.c`, `rdma.c`, `fabrics.h` — `nvme_cid`/`nvme_find_rq`, `nvme_poll`+`cq_poll_lock`, `send_mutex`+llist, per-queue QP, `nvmf_nr_io_queues`
- `mm/filemap.c` (`do_read_cache_folio`), `fs/buffer.c` (`__wait_on_buffer`)
- `io_uring/io_uring.c`, `io_uring/io_uring.h`, `io_uring/register.c` — `uring_lock`, `io_iopoll_check`, `io_allowed_run_tw`, `submitter_task`
- `io_uring_setup(2)`, `io_uring_enter(2)` — https://man7.org/linux/man-pages/man2/io_uring_setup.2.html, https://man7.org/linux/man-pages/man2/io_uring_enter.2.html

Userspace:
- io-uring crate 0.7.14 (local: `~/.cargo/registry/src/*/io-uring-0.7.14/src/{lib,squeue,cqueue,submit}.rs`) — `submission()/completion()` take `&mut`, `Submitter::submit(&self)`, `Sync` impl
- SPDK: https://spdk.io/doc/concurrency.html, https://spdk.io/doc/nvme.html, `include/spdk/nvme.h`, `lib/nvme/nvme_rdma.c`, `lib/nvme/nvme_pcie_common.c`
- DPDK `lib/ring/rte_ring_c11_pvt.h` — https://github.com/DPDK/dpdk
- folly `EventCount` — https://github.com/facebook/folly/blob/main/folly/synchronization/EventCount.h
- crates: https://crates.io/api/v1/crates/{scc,papaya,dashmap,flurry,arc-swap,parking_lot_core,event-listener}; scc moved to Codeberg (README)

Local corpus (`papers/parsed/`, indexed in QMD collection `tidehunter-papers`):
- `ReFlex-2017.md` §3.1 (per-core, exclusive queue pairs, run-to-completion)
- `eRPC-2019.md` §4.3 (exclusive per-thread endpoint, fixed slot array, credits)
- `FaSST-2016.md` §3.3.1 (QP sharing costs 5.4× per-thread throughput)
- `HERD-2014.md` §2.2.2 (QP/CQ, selective signalling)
- `KVell-2019.md` §3 (shared-nothing per core)
- `ntprof-NVMe-over-TCP-2025.md` §3 (per-session llist across all CPUs, `send_mutex`, kernel-thread drain)
- `DBMS-io-uring-Study-arXiv-2512.04859.md` (batching: 16 ops ≈ 5–6× fewer CPU cycles/op; adaptive batching)
- `Oracle-io-uring-2026-v1.md` (private ring per process/thread)
- `RACE-Hashing-2021.md` §3.3, `RDMA-Hash-Table-Survey-2026-v1.md` (lock-free slot CAS with fingerprint+pointer word — the same "one atomic word per slot" shape)

Measured data used: `scratch/Wave3/gate/lockprof/raw/reh-lockprof-*-read-c{16,36}-{1024,8192,65536}-*/result/read-diagnostics.json` and `.../getmany32-c16-1024-*`; ranking shares from `docs/research/LOCK-INVENTORY-2026-12-01.md`.