# ReadTail report — owner-read tail attribution and batch scaling

Status (2026-12-07): **code findings complete; measurements PENDING.** The desktop is on HOLD (kernel corruption since 00:43:13, suspected host-wide `nvmet_tcp idle_poll_period_usecs=100000`; awaiting Main's reboot + clean-dmesg go-ahead). Main confirmed the queued diagnostic run was killed by PID before it measured anything (empty run.log, no containers). Any desktop measurement after 2026-12-07 00:43 is void.

Arm: `scratch/Wave3/fix-18d8cd63` (branch `wave3/fixes-integration8` @ 18d8cd63 = FIXED6 d9630726 + stall-diag 6e99ca16 + probe-budget dad58c5d; per `BUILD-PROVENANCE.json`). Source citations below are repo-relative under `build-src/` of that arm. No engine code changed in this task.

Question: what causes the owner-read p99 (1.6–2 ms vs p50 34–39 µs at 16 callers), and how does read cost scale with batch size?

## 1. Code findings

### 1.1 Read path topology (coordinator side)

- Scalar get: `ConcurrentRemoteDatabase::get` (`tidehunter/src/distributed/remote_db/concurrent/reads.rs:43`) → `ValueReader::read_position` (`tidehunter/src/distributed/hybrid/read.rs:355`) → `fetch` (`hybrid/read.rs:415`). `fetch` first tries the **inline lane** (`read_inline_before`, `hybrid/read.rs:420-427`): the caller borrows an idle lane's cached grant and does the I/O itself, skipping the lane worker. On any refusal it falls back to the admitted **lane path** (`submit_member_before`, `hybrid/read.rs:428`), one position per request.
- Batch get (multi_get): `get_many_live` (`tidehunter/src/distributed/remote_db.rs:2481`) → `get_many_with` (`remote_db.rs:2499`, page bound `PAGE_KEYS=256` at `remote_db.rs:2507`) → `ValueReader::read_many` (`hybrid/read.rs:463`), which groups rows **by owner** (`hybrid/read.rs:473-486`) and runs one `ReadBatch` through `drain` (`hybrid/read.rs:680`).
- `ReadBatch::dispatch` (`remote_db/pending_read.rs:531`) admits **one wave per owner**: it takes every member whose charge fits the owner's remaining wave bytes (up to `MAX_REQUEST_MEMBERS=256`, `pending_read.rs:356`), and submits them as one request (`pending_read.rs:594-604`). A wave above the byte credit is split into several owner reads (`remote_db.rs:2440-2460` docs). Admission refusals (BACKPRESSURE / BYTE_BUDGET / LANE_INLINE, `pending_read.rs:358-365`) are load, not failure: the caller parks on the admission generation or the lane's inline-retirement signal and retries (`hybrid/read.rs:445-451`, `680-716`).
- Per-member charge: `member_charge` (`pending_read.rs:371-390`) ≈ 3×(value_len+256) + metadata. A 64-member × 64 KiB wave charges ≈ 12.4 MiB against the 64 MiB default `max_pending_read_bytes` (`remote_db.rs:410-411`, default at `remote_db.rs:483-485`), so large batches stay in one wave.
- Lanes: `ReadService::from_clients` (`pending_read.rs:2325`) builds **one Client per lane** (`pending_read.rs:2455-2460`), each lane with its own worker thread `wal-live-read-N` (`pending_read.rs:1826-1830` via `drive_live_reads`, `pending_read.rs:1761`) and a bounded inbox (capacity = per-owner flight slots). Lab cells run `read_lanes=2` per owner (`scratch/PerfLab/perflab.py:89` `_cell` default `lanes=2`; job field at `perflab.py:472`); auto policy is half the host parallelism clamped to 16 (`remote_db.rs:615-620`, `MAX_AUTO_READ_LANES=16` at `remote_db.rs:541`).
- Lane worker loop (`remote_db/pending_read/live_lane.rs:280`): drain inbox → `cache.submit` per waiting request (`live_lane.rs:499-527`) → `cache.poll` harvests CQEs (`live_lane.rs:531-548`) → if nothing delivered, `cache.wait(MAX_POLL_WAIT=1 s)` sleeps in `poll(2)` on the ring fds (`live_lane.rs:586-600`; `wait_ready` at `tcp/live_read.rs:306-375`).
- Inline vs lane-worker mutual exclusion: `LaneScheduling` (`pending_read.rs:1091`) — one atomic per lane; lane work is refused while an inline flight runs, and inline flights are bounded by `max_inline_reads_per_lane` (default 8, `remote_db.rs:545`). An inline refusal makes the caller park on the lane's retirement condition (`pending_read.rs:2831-2862`, `hybrid/read.rs:430-444`).
- The lane's live read cache holds up to `LIVE_READ_CACHE_CAPACITY=8` grants (`tcp/live_read.rs:58`); each grant owns one io_uring ring (`LiveIo::new` at `tcp/live_read.rs:2466-2476`), plus a second **polled** inline ring only when `poll_queues>0` (`tcp/live_read.rs:2478-2497`; lab cells use `poll=0`, so one interrupt ring per grant).
- Ring-owner token: the cache is borrowed through a lending slot (`CacheOwner`, `pending_read.rs:1613-1737`); an inline caller only `try_acquire`s and falls back to the lane inbox when a peer owns the cache (`pending_read.rs:1641-1660`). The token hold is charged to `LockClass::ReadRing`.

### 1.2 Do reads share NVMe-oF queues/controllers with leased writes and background sync?

**Yes — one kernel controller per owner is shared by every read lane and the write client; the rings are separate, the kernel queues are not.**

- One `LiveControllerPool` per database (`remote_db.rs:1559-1585`), passed to both the read setup and the control/write connections (`remote_db.rs:1600-1615`); every client receives the same pool Arc (`remote_db/transports.rs:89` `set_live_pool`). Each lane client exposes it through `read_lane_context` (`tcp.rs:1723-1741`).
- Pool identity is keyed by **NQN only**: `acquire_inner` normalizes access to ReadWrite, zeroes nsid/uuid (`nvmeof/live_pool.rs:904-935`; comment "One controller serves every namespace of a subsystem" at `live_pool.rs:918`). Read lanes request ReadOnly/ReadShared (`tcp/live_read.rs:2323-2327`), the write client ReadWrite (`tcp/live_client.rs:2560`), but all map to the same cached controller per owner subsystem. The module contract is "one permanent export subsystem per owner" (`nvmeof/mod.rs:1-2`).
- The controller is connected with the configured geometry: `nr_io_queues={io_queues},queue_size={queue_size}[,nr_poll_queues=…]` (`nvmeof/live_connect.rs:109-121`). Defaults: 4 I/O queues × depth 128, 0 poll queues (`nvmeof/mod.rs:36-44`). Lab cells: `io_queues=4`, `queue_size=128`, `poll=0` (`perflab.py:89-107`, `_distributed_job`). Effective queue count/sqsize are read back from sysfs at connect (`live_connect.rs:616-621` evidence).
- Writes use their own ring: `LiveWriteQueue.io` (`tcp/live_client.rs:2608-2616`, one write worker thread `value-wal-tcp` per owner at `remote_db/write_core/worker.rs:101-102`). Reads use the lane/grant rings. Separate io_uring rings, **same block device → same blk-mq hardware queues**: the kernel maps CPUs to the controller's hw queues (per-CPU mapping), so a read-lane thread and the write worker on the same CPU submit to the same NVMe SQ/CQ pair. `pin_read_lanes` exists (`pending_read.rs:1743-1758`, pins to `/sys/block/<dev>/mq` queue CPUs via `live_connect/sysfs.rs:6-57`) but **the lab cells disable it** (`perflab.py:457` `live_pin_read_lanes: False`), and it requires `read_lanes ≤ io_queues` (`remote_db.rs:622-627`).
- Target side: kernel nvmet, per-owner configfs subsystem, namespaces exported with `buffered_io=1` (`nvmeof/live_target.rs:825-863`, buffered_io at `:863`). All queues of a controller connection are served by nvmet workers on the target host; coordinator and owner share one physical machine in the lab (owner cpuset 8-12,24-28, coordinator 0-4,16-20).
- Background sync: on the coordinator, namespace flushes (`submit_flush`, `nvmeof/live_io.rs:1177`) and FUA writes go through the **write ring only**, and only at the synchronous tier or for small/lone frames (`tcp/live_client.rs:2830-2843`: native tier → `durable_at_completion=true`, `sync=None`; FUA when tier synchronous, or `polled_writes`, or window==1, or frame < `leased_flush_min_frame_bytes` default 64 KiB (`live_client.rs:74-78`), or lone frame on an empty queue). GroupFlush probes cover non-durable frames (`live_client.rs:3588-3630`, flush submit at `:3622`). Native-tier lab cells therefore add plain writes, no flushes, on the shared controller. Owner-side background work (frame adoption, checkpoints) touches the same SSD and target page cache but not the coordinator's NVMe-oF queues.

### 1.3 Does one submission carry many reads, or one io_uring_enter per read?

**Batched.** One submission can carry many reads in one `io_uring_enter`:

- `LiveReadCache::submit_group` (`tcp/live_read.rs:2520-2660`) selects up to **32 pending positions of one grant file** that fit the ring's free credit (`tcp/live_read.rs:2567-2571`), plans them as one `ReadPlan` (shortening up to 32 times under credit pressure, `:2578-2594`), and submits as **one flight = one request id**.
- `LiveIo::plan_reads` (`nvmeof/live_io.rs:871-917`) sorts ranges by offset and **merges overlapping/contiguous members into one SQE**, capped at `MAX_MERGE_MEMBERS=32` (`live_io.rs:27`); stats `merged_members` / `read_sqes_saved` (`live_io.rs:127-129`, counted at `:1422-1423`).
- `LiveIo::submit` (`live_io.rs:1221-1428`) pushes all SQEs of the request in one `ring.push` (`live_io.rs:1356-1361` → `sys/linux.rs:217-266`, `push_multiple` all-or-nothing) and `submit_planned` issues **one** `flush_submissions` = one `io_uring_enter` per submission (`live_io.rs:784-803`, `1504-1523`; "One enter per call" at `live_io.rs:1526`). Polled inline rings leave the SQE queued so the leader's waiting enter posts it and reaps in one enter (`live_io.rs:739-755`).
- Scalar inline reads submit one member with `submit_now = !polled` (`live_io.rs:742-755`): one SQE, one enter.
- Rings are created without SQPOLL (`sys/linux.rs:133-137`); IOPOLL only when requested (`sys/linux.rs:143-163`). Reap on interrupt rings: `poll(2)` on the ring fd then mmap CQ read (no second enter); polled rings reap via `submit_and_wait(0)` (`sys/linux.rs:283-289`).
- Files registered for `IOSQE_FIXED_FILE` (`live_io.rs:460-473`, `sys/linux.rs:169-172`); read buffers are **not** registered (pooled blocks lent as `Bytes` slices, `live_io.rs:287-293`, `hybrid/read.rs:867-888`).

So: a multi_get of N keys costs, per owner, ceil(N/32)-or-fewer SQEs in one enter per flight, plus one wave-admission per owner; a scalar get costs one SQE + one enter on the inline path (or a lane inbox hop + worker enter).

### 1.4 Where can a read queue behind writes?

Ordered by layer, with the code evidence:

1. **Host blk-mq / NVMe SQ sharing (same controller).** Reads and writes to one owner reach the same block device through the same kernel controller (`live_pool.rs:918-935`). blk-mq maps each CPU to one hw queue (SQ/CQ pair) per controller; with 4 hw queues and the coordinator's 10-CPU cpuset, several threads share each SQ. Commands on one SQ are dispatched in submission order; a read submitted behind a write on the same SQ waits for that write's dispatch. Lane pinning that would separate CPUs is off in the lab (`perflab.py:457`); `pin_read_lanes` requires `read_lanes ≤ io_queues` (`remote_db.rs:622-627`). [INFERENCE: exact CPU→hwq mapping is kernel blk-mq policy, not in this tree.]
2. **Target nvmet per-queue processing.** Every request of a controller's I/O queue is processed by nvmet workers on the target (`live_target.rs` exports; kernel nvmet). Under write load the target's workqueues and the SSD are busy; reads on the same target queue contend for worker slots and device bandwidth. FUA writes and namespace flushes carry ordering weight on the queue [INFERENCE: kernel nvmet/blk-mq ordering semantics; the native-tier lab cells issue no FUA/flush on the write path, `live_client.rs:2830-2843`].
3. **Device and target page cache.** Backing is buffered (`buffered_io=1`, `live_target.rs:863`): writes dirty the target host's page cache; writeback of dirty owner files competes with reads for the same SSD. Small reads can be answered from the target page cache (skill contract: report as cache result). The owner process's own I/O (adoption, checkpoints) shares the SSD.
4. **Software queues that are NOT shared with writes.** Read admission (byte credit, flight slots, lane inboxes, `LaneScheduling`) has no write-path counterpart: the write window (`leased_write_window`) and write ring are separate (`live_client.rs:2608-2616`). So there is no admission-level read-behind-write coupling; the coupling is at the kernel/device layers above. Read-side stalls that can mimic write interference: admission parks and retries (`pending_read.rs:358-365`, counters `read_profile_admission_*`), inline/lane mutual exclusion (`pending_read.rs:1091`), ring-token contention (`pending_read.rs:1613-1660`), and caller CPU oversubscription (16 callers + 10 lane workers + 5 write workers + publisher on a 10-CPU cpuset) [INFERENCE: scheduler latency, measurable from the sidecar CPU records].
5. **Completion-wait latency.** Lane workers sleep in `poll(2)` and wake on CQE (`live_read.rs:306-375`); the write path documents its own park cost: one park-to-wake pair costs 3.79 µs p50 / 41 µs p90 on this host class (`live_client.rs:115-125` comment). Read wake cost is of the same class [INFERENCE].

### 1.5 Batch-read facts relevant to scaling

- One wave per owner per `read_many` call; a wave splits only above the byte credit (`remote_db.rs:2440-2460`), so batch ≤ 256 keys at ≤ 64 KiB stays one owner read per call.
- Per flight ≤ 32 positions (`live_read.rs:2568`); merges only contiguous/overlapping ranges (`live_io.rs:888-904`). Random WAL offsets rarely merge, so a batch of B keys on one owner costs ≈ ceil(B/32) SQEs, ≈ ceil(B/32) flights, but **one enter per flight** and one admission wave.
- Duplicate positions coalesce onto one flight member (`pending_read.rs:2995-3010` dedupe index; in-flight coalescing at `:2999`); `merged_members`/`read_sqes_saved` counters expose the saving (`live_io.rs:1422-1423`).
- Decode: pages below the pool threshold decode on the caller; large pages use a fixed decode pool (`hybrid/read.rs:650-667`), counters `decode_inline_batches`/`decode_pool_batches`.

## 2. Measurements (PENDING — desktop HOLD)

Plan (diagnostic, labelled, 2 repeats each, via perflab on the arm binary; queue through `scratch/Wave3/gate/desktop-2026-12-06-d9630726/reg-gate-r3/with_slots_4h.sh` after the parent's chains; coordinate slotting with OwnerPopulate):

- (a) read-only c16: `abba-read-c16-1024`, `abba-read-c16-65536` (existing catalogue_ext cells; point-read, 131072 measurement ops + 65536 warmup, lanes=2, io_queues=4, poll=0).
- (b) reads under a concurrent native-tier write load: `abba-point-mixed-c16-1024`, `abba-point-mixed-c16-65536` (new cells; point-mixed mix read 45/put 45/delete 5/missing 5 at c16, 131072 measurement ops — diagnostic count, larger than the reviewed 8192 for tail samples).
- (c) multi_get batch scaling: `abba-readmany-b{2,8,64}-{4096,65536}-c16` (new cells; get_many=100, 262144 keys per row; **batch 1 is not supported** — kv-research validates `batch_size` in 2..=1024, `benchmarks/kv-research/src/config.rs:797-798` in the arm tree — so b2 is the supported-minimum proxy row).

New cells live in `catalogue_ext` gated by `TH_LAB_READTAIL=1` (`scratch/PerfLab/perflab.py:178-203`); original kept at `perflab.py.bak-readtail`. Baseline config: no `TH_LAB_JOB_JSON` (default geometry), `TH_PROBE_WAL_PREWRITE=1`, `TH_LAB_SETTLE=1`, `TH_LAB_CALLER_DISPATCH=0`, `TH_LAB_COORDINATOR_MEMORY_MIB=16384`, coordinator cpuset 0-4,16-20, owner cpuset 8-12,24-28, value cache off (`coordinator_cache_bytes=0`, `value_cache_size=0` from the cell defaults).

Launch command (desktop, after go-ahead; work dir is created root-side by the driver):

```
cd ~/Desktop/PDM/TideHunter
A=$PWD; L=$A/scratch/Wave3/analysis/readtail/desktop-2026-12-07
nohup $A/scratch/Wave3/gate/desktop-2026-12-06-d9630726/reg-gate-r3/with_slots_4h.sh env \
  TH_LAB_WORK=/var/lib/th-reh/ext4/lab-readtail TH_PERFLAB_MATRIX=abba-ext TH_LAB_READTAIL=1 \
  TH_PROBE_WAL_PREWRITE=1 TH_LAB_SETTLE=1 TH_LAB_CALLER_DISPATCH=0 \
  TH_LAB_COORDINATOR_MEMORY_MIB=16384 TH_LAB_COORDINATOR_CPUSET=0-4,16-20 TH_LAB_OWNER_CPUSET=8-12,24-28 \
  /usr/bin/python3 $A/scratch/PerfLab/perflab.py \
  --binary $A/scratch/Wave3/fix-18d8cd63/runtime/bin/kv-research \
  --libs $A/scratch/Wave3/fix-18d8cd63/runtime/lib \
  --cells abba-read-c16-1024,abba-read-c16-65536,abba-point-mixed-c16-1024,abba-point-mixed-c16-65536,abba-readmany-b2-4096-c16,abba-readmany-b2-65536-c16,abba-readmany-b8-4096-c16,abba-readmany-b8-65536-c16,abba-readmany-b64-4096-c16,abba-readmany-b64-65536-c16 \
  --owners 5 --repeats 2 --no-native --no-profile \
  --out $L/r1 --tag readtail1 --hours 4 > $L/run.log 2>&1 &
```

Analysis: `analyze_readtail.py` (staged at `scratch/Wave3/analysis/readtail/analyze_readtail.py`; copy to the desktop before the run) parses `r1/raw/*/run.json`, `result/read-diagnostics.json` and `result/measurement-read-evidence.json`: API/response/scheduling percentiles with n, calls/s, keys/s, mean in-flight, inline-vs-lane split, admission parks, stage means (nvme_flight, exchange, server_handler), LiveIo deltas (enters, merged_members, read_sqes_saved, queue_ns, submit_to_cq_ns), and per-key amortized cost for batch rows.

Results tables: **PENDING** (will be filled with p50/p99/p999, n, per case; LOCAL-DESKTOP numbers; inferences marked).

Reference context (pre-contamination, not this arm): a 2026-12-03 `abba-read-c16-64` run recorded api p50 36.97 µs, p99 3.31 ms, p999 6.80 ms, n=131072, mean in-flight 9.5/16, all reads owner-served (cache misses 131072, hits 0), inline path 4076/4096 profiled calls. The 1.6–2 ms p99 band from the survey sits in this class.

## 3. Ranked fix list (design estimates [INFERENCE]; validate against the measurements above)

1. **Separate read queues/controllers per owner** (dedicated controller or dedicated hw queues for reads; enable `pin_read_lanes` with `read_lanes ≤ io_queues`, `remote_db.rs:622-627`). Removes host SQ sharing (§1.4 item 1) and gives reads their own target queues. Expected: cuts write-induced read tails at the device/queue layer; does nothing for software admission stalls or CPU oversubscription. Applies to TCP and RDMA identically (queue geometry is transport-independent, `live_connect.rs:109-121`; RDMA additionally has poll-queue options). Cost: more controllers/queues per owner (memory registration pressure on RDMA; `live_pool` capacity is already sized for it).
2. **Read priority over writes on shared queues** (cost-model/token-bucket scheduler in front of submission, ReFlex-style read/write cost model). The tree has no such scheduler; it would sit above `LiveIo::submit`. Expected: bounds the worst-case read wait behind a write/flush burst; helps most exactly in the mixed case (§2b). Applies to TCP; for RDMA the same host-side scheduler applies (the kernel queues still carry both), but a user-space initiator would bypass the kernel path entirely. Risk: starving writes violates the write pipeline rules; needs a bounded write delay budget.
3. **Batch submission widening** (raise the 32-position flight cap `live_read.rs:2568` and/or the merge cap `live_io.rs:27`; pre-plan waves). Already partially in place: one enter per flight, merged SQEs. Expected effect: fewer enters and fewer flights per batch read — amortizes submission cost; visible mainly at b≥32 where multiple flights per call exist. The measurements in §2c quantify the current amortization before changing anything. TCP and RDMA both benefit (submission-count reduction is transport-neutral).
4. **Software-path tail removal** (if the profile shows admission parks / inline-lane refusals / ring-token contention / CPU oversubscription dominate): raise `max_pending_read_bytes` or per-owner flight slots, raise `max_inline_reads_per_lane`, enable lane pinning, or widen the coordinator cpuset. Each is a config change, no engine edit. Applies to both transports.
5. **Polled completion for reads** (`poll_queues>0` gives the inline ring IOPOLL, `live_read.rs:2478-2497`; the parent's transport arm tests `live_poll_queues=1`). Expected: removes the poll/wake latency class (§1.4 item 5) at the cost of a spinning CPU. TCP and RDMA both (kernel IOPOLL support; feature-probe first, per skill rules).

Ranking logic: the code shows reads and writes share only the kernel/device layers (§1.2, §1.4), so fixes 1–2 attack the cross-traffic mechanism; fix 3 attacks per-call submission cost; fix 4 attacks software stalls the counters can confirm or exclude; fix 5 attacks wake latency. The measurement tables will reorder this list with evidence.

## 4. Open items

- Desktop reboot + clean dmesg from Main, then run §2 and fill the tables.
- batch=1 multi_get is unrepresentable in kv-research (config bound 2..=1024); b2 is the proxy row. If Main wants a true single-key get_many row, the engine config validation would need a change (out of scope: no engine changes in this task).
- Whether the survey's 1.6–2 ms p99 band reproduces on arm 18d8cd63 at c16 (qualification rule: p50 near the c=1 p50, throughput growth, scheduling time ~0; a failing point is reported as waiting/saturated).