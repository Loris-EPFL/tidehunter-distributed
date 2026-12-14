# Gap analysis: distributed vs native TideHunter, option D campaign

Status: analysis of the completed option D campaign (191/191 cells, USD 154.06, 2026-12-13),
extended with the parallel regime (20 cases, USD 69.62, 2026-12-14: 349-360 GB
datasets, c1-c256, distributed 1+5 against one -16 and one -48 host).
Scope: every throughput and latency gap between distributed and native, the measured
stage decomposition, and whether each gap is closable.

Sources (read-only):
- `scratch/W4/fair-cloud/RESULTS.md` (per-window tables, per-question findings).
- Case counters: `comparison.json` in `th/fc/out11/.../salvaged-w1`,
  `th/fc/out12/02-.../results/controller.tar.gz`,
  `th/fc/out12/03-.../results/controller.tar.gz` (`measurement_read_evidence.observed`,
  `live_nvmeof.counters`, `read_profile_*`).
- Per-case `thread-cpu.json` (coordinator and owner threads, 1 s samples).
- Perftest receipts: `th/fc/out12/02-.../bench-*-0-diagnostic.json`
  `.outputs.rdma_read` / `.outputs.rdma_send` (and out12/03).
- Desktop put decomposition: `scratch/W4/profile-put/RESULTS.md`.
- Campaign B (earlier, different regime): `local://GcpCampaignB-report.md`.
- Parallel regime: `scratch/W4/fair-cloud/RESULTS.md` "Parallel regime", and
  `comparison-requalified.{json,md}` in all three window directories
  `th/fc/out-parallel2/{02-fair_parallel_dist,03-fair_parallel_native48,04-fair_parallel_native}`,
  plus `replay-requalification.json` in 02 and 04 only (window 3 has no replay
  cells).
- Code: worktree `scratch/W4/fair-cloud`, branch `docs/fair-drop-list`, head `20d71649`;
  replay requalification code `9bb80ba0`.

Derived tables: `scratch/W4/fair-cloud/gaps/gap-decomposition.csv` and
`scratch/W4/fair-cloud/gaps/gaps_counters.csv`.

Style: facts are measured unless marked [INFERENCE]. `cq` is the measured
NVMe-oF completion wait per operation, from `live_nvmeof.counters` `cq_ns` divided
by `cq_samples`. `API mean` is `api_time_sum_ns / success_calls`. `wall` is
`1 / rate`. `client` is `wall - API mean`.

## 0. Conclusions

1. Reads. At c1 the distributed read is 31.4 us (5 owners) against a 1.7 us
   native memcpy: 18x in service and 3.3-5.9x in rate. The measured NVMe-oF
   completion is 26.6 us (85% of the call). Of that, 7.3 us is the measured RDMA read
   RTT (class (a) floor) and about 19 us is in the kernel target or initiator path
   [INFERENCE: no counter separates the two]. The engine adds 4.8 us (class (b)). So
   the read gap is mostly a path cost between the verbs RTT and the completion; the
   userspace-RDMA experiment tests how much of the 19 us is removable; run8 already
   measured an older userspace owner RPC at 37.5 us (1 KiB, c1, memory) against 42.1 us
   for the kernel buffered path, so the removable part is smaller than 19 us. Initiator
   polling (`poll_queues` above 0) is the cheaper test: 5.2-5.8 us on a 4 KiB verbs read
   and 11.0 us on a send round trip (run8). diag1 measured the split on the campaign
   path: the target interval is 1.03-1.12 us of a 21.0-21.5 us (interrupt) or 17.0-17.1 us
   (polled) initiator interval, so the cq is initiator stack and fabric, not the target
   file backend. Polling moved the fio QD1 p50 from 21.120 to 11.712 us at r0 and the
   engine read c1 p50 from 29.191 to 23.120 us. R1b repeats the polled floor twice:
   15.936 and 16.064 us, so the floor gain is 5.06-5.18 us and the r0 polled floor is
   an outlier (19.1% in IOPS); against the r1/r2 floor the poll4 read residual is
   7.06-7.18 us, not 11.41 us.
2. Puts. At c1 the distributed put is 44-48 us against 3.9-5.0 us: 11x in service
   and 3.3-4.4x in rate. The write completion is 25.1-28.1 us (57% of the call):
   submit-to-CQE of a 4 KiB write plus the page-cache ack, not a pure network RTT. Of
   that, about 5.5-11 us is the measured send RTT (class (a)) and the rest is in the
   target and initiator path [INFERENCE]. The coordinator plus owner CPU is 35.1 plus
   14.6 us/op (class (b)). So the put gap is about half path, about half engine. diag1
   at 1 owner: put p50 42.463 us against a 21.120 us kernel write floor (interrupt) and
   38.192 against 16.320 (poll4), so the engine adds 21.3-21.9 us above the floor.
3. Concurrency is the difference between this campaign and campaign B. Campaign D ran
   Q1 at one caller and 4 GiB in memory; campaign B ran 8-36 callers and 150 GB, and
   measured the cells where distributed was equal or better: 64 KiB puts (2x), theta 2
   reads (0.94x, coordinator cache), the reverse iterator (1.8x), 1 to 5 owners at
   c16 (2.2x reads, 1.8x puts, a closed loop with 8 or more client shards) and 4
   NVMe-oF queues for get_many (1.9x). None of those regimes is in option D.
4. Owner scaling helps only a call with internal parallelism. Scalar reads and puts and
   Q2 and Q6 are flat from 1 to 5 owners in option D. `get_many` gains 2.13x.
   R1b measures +18.1% (400,000 offered) and +21.7% (800,000) on Q2 read from 1 to
   5 owners at 15.20-15.35 in flight, with 16 callers in 8 shards. Option D used one
   client shard, a 60 s ladder and a different cap and revision, so the cause of the
   difference is not isolated [INFERENCE: the shard count is one candidate; window
   length, cap and revision also differ].
5. Harness artifacts are large: the Q1 c1 1-owner read point is a 16 GiB cgroup cap hit
   (1.6x at that point, not an engine result), the Q2 100k rung rejects on both
   sides with one client shard (class (c)+(b), undetermined), and Q6 runs one operation
   in flight so its 5x gap is mostly the serial get stream, not the engine. diag1
   resolves two of these: at 800,000 offered/s with 8 shards distributed realizes
   219,200 reads/s and 88,639 puts/s with all 16 callers busy; the concurrent-get Q6
   cell gives 56,405 against 185,545 calls/s at 2.10 distributed operations in flight.
6. Not measured: Q1 c8, Q3, Q4, Q5 at 2 owners, the Q2 put at 1 and 2 owners, and
   cold-cache distributed reads. diag1 measures the 1-owner 8-shard capacity and the
   kernel floors; R1b measures Q2 at 1 and 5 owners (400,000 and 800,000 offered) and
   Q5 at 1 owner, so the option D evidence does not establish the distributed
   capacity, but the 1- and 5-owner points now exist.
7. The parallel regime (349-360 GB, 60 s rows, c1-c256, `RESULTS.md` "Parallel
   regime") settles the scale-out question. Per host and per dollar the 6-host
   fleet never beat one -16 host: best 0.452x (64 KiB overwrite c64, 57,027
   against 21,010 ops/s), worst 0.006x (1 KiB read c256). Per operation the
   fleet won five 64 KiB points (read c64 1.378x, overwrite c64 2.714x, mix50
   c16 2.062x) and lost every 1 KiB point (0.036-0.566x), so campaign B's
   "distributed equal or better" set survives only where the dataset exceeds one
   host's cache, and only as a fleet-level result. One -48 host (0.5x the
   fleet's cores, 350 GiB cache) beat the fleet per host at all 19 points, per
   operation at 17 of 19, and per dollar at 17 of 19; the fleet wins only 64 KiB
   mix50 c16 (1.000x) and 64 KiB overwrite c64 (1.396x), both single-SSD write
   ceilings on the -48. The 1 KiB distributed read saturates at about 62k/s from
   c16 to c64 (p50 264 to 690 µs) and falls 43% at c256 with 0.42-0.53 client
   CPU and 159 MB/s of owner device traffic, so its limit is per-operation
   service on the miss path, not bandwidth or client CPU [INFERENCE: no per-queue
   floor in those cells].
8. The 1 KiB distributed miss is a layout result, not a read-path result. The
   parallel cells carry no `frame_packing` key, which means `Off`
   (`remote_db/frame_packing_tests.rs:34`), so every frame is rounded up to
   `LIVE_BLOCK_SIZE` 4096 B (`group.rs:144-155`; `PACK.md` §2 measures 4.00x at
   1 KiB for a one-value frame). The case counters give the realised footprint:
   each owner wrote 237.4-238.0 GB for 76.4 GB of values (fill plus write cells),
   3.11-3.12x or 3.1 KiB per value, against an 85.9 GB page-cache cap, so 36%
   fits and a uniform random read misses 0.64. The 64 KiB control wrote 163.0 GB
   for 154.4 GB (1.06x). `owner_hit_ratio` is
   `1 - device bytes / requested value bytes`: it clamps at 0 once a 4 KiB miss
   per value exceeds 25%, and its numerator spans the client process, so it also
   carries the reopen. Device/requested is 2.51-2.52 at every caller count, which
   gives 0.63 miss at 4 KiB per miss, against 0.64 from capacity. The -16
   read-c1 row (20.2x) is reopen-confounded: about 72% of its 18.8 GB numerator
   is the 13.6 GB index load. Native is packed and does not show the padding:
   device writes are 1.05x at -16 (526.5 GB) and 1.16x at -48 (582.5 GB), so the
   -48's 0.49-0.59 device-byte ratio is a retention result, not a layout one.
   The same caches hold the 64 KiB values (71.96 GB per owner) and those read
   with zero device bytes (field 1.00) at 175,341 ops/s at c64, so that rate is
   an aggregate memory result. Packing is the lever for the 1 KiB read: the
   all-cached 64 KiB curve is worth 2.8x there [INFERENCE; the 64 KiB row is the
   bound]. Replay confirms R1 at this regime: get p50 34-66 µs against 2.9-3.1 µs
   native.

## 1. Measured floors on this placement

| Item | Measured | Source |
|---|---|---|
| RDMA read RTT, 1024 B, 1 QP, depth 1 | 7.27 us typical, 7.32 mean, p99 7.61, p99.9 11.31 | out12/02 `.outputs.rdma_read` |
| RDMA read RTT, same, window 3 fleet | 7.29 us typical, 7.30 mean, p99 7.75 | out12/03 `.outputs.rdma_read` |
| RDMA send RTT, 1024 B, 1 QP | 5.45 us typical, p99 6.07-6.53, p99.9 7.73-7.79 | out12/02, out12/03 `.outputs.rdma_send` |
| Per-4KiB-read completion wait through the kernel NVMe-oF target, 2 and 5 owners | 25.26 and 26.55 us | case `cq_ns / cq_samples` |
| Same, at the Q2 100k point (8 callers, 5 owners) | 28.06 us | same |
| Same, 1 owner with the 16 GiB cap hit | 46.04 us | same |
| Bytes per distributed read, 64 B-1 KiB values | 4,096 B | `completed_read_bytes / completed_read_ops`; `LIVE_BLOCK_SIZE=4096` (`tidehunter/src/distributed/group.rs:33`) |
| Bytes per distributed read, 8 KiB values | 12,288 B | same |
| Per-write completion wait, 1 owner c1 | 25.06 us | `cq_ns / cq_samples` |
| GCP 4 KiB fio read floor, QD1, interrupt / poll4 | p50 21.120 / 11.712 us; 42,028.6 / 68,638.6 IOPS at r0; R1b r1/r2 poll4: 57,649.3-57,706.0 IOPS at 15.936-16.064 us | diag1 `q1-kernel-floor-read-*`; R1b window 3 |
| GCP 4 KiB fio write floor, QD1, interrupt / poll4 | p50 21.120 / 16.320 us; buffered target write | diag1 `q1-kernel-floor-write-*` |
| GCP read ceiling for one fio job (4 io queues), QD4/QD16, either mode | 146,863-154,715 IOPS over three repetitions (615 MB/s at 4 KiB) | same floor cells |
| GCP stage trace, 4 KiB QD1, 20,000 reads | initiator 21.035 us interrupt / 17.084 us polled at r0; 21.525/17.041 at r1 and 21.316/17.045 at r2; target 1.032/1.053 at r0, 1.123/1.092 at r1, 1.080/1.073 at r2 | diag1 and R1b `q1-kernel-trace-read-*` |
| Engine read / put p50 at c1, diag1 | 29.191 / 42.463 us interrupt; 23.120 / 38.192 us poll4 | `RESULTS.md` diag1 |
| Per-frame write, Q5 batch 32 c16 | 694 us for 173 KiB (5.2 batches, 166 keys) | `leased_write_ns / leased_write_samples` |
| Local page-cache 4 KiB read, io_uring qualification | 51 ns p50, 57.7 ns mean | out12/03 `.outputs.io_uring_workload` |
| Native read service, 64 B-1 KiB c1 | 1.67-2.21 us mean, 1.4-2.2 us p50 | `RESULTS.md` Q1 native |
| Native put service, 64 B-1 KiB c1 | 3.87-4.95 us mean, 3.4-4.0 us p50 | same |

Reading: the current distributed data path costs 3.4 to 3.8 times the verbs RDMA read
RTT per 4 KiB block. The extra time is in the kernel target or initiator path
[INFERENCE: no counter separates them]. The raw fabric floor for one remote read is
7.3 us, and for one remote write-and-ack about 5.5 to 11 us.

### 1.1 Prior evidence: polled verbs and a userspace owner RPC

Source: `scratch/W4/e2a-measurement/docs/research/supervisor-brief-2026-11-10/`
(`run8-net_floor.csv`, `run8-ops_summary.csv`, `rwc10/data/ab_warm.csv`). Different
engine and a different placement, so these are not option D rows.

| Item | Measured | Note |
|---|---|---|
| ib_read_lat 4 KiB, polled | p50 8.12 / 8.12 / 8.29 us | 3 repetitions |
| ib_read_lat 4 KiB, event-driven | p50 13.47 / 13.93 / 14.06 us | polled saves 5.2-5.8 us |
| ib_send_lat 4 KiB, polled | round trip 12.62 / 12.66 / 12.68 us | 3 repetitions |
| ib_send_lat 4 KiB, event-driven | round trip 23.66 / 23.72 / 24.16 us | polled saves 11.0 us |
| ib_write_lat 4 KiB, polled | round trip 11.08 / 11.12 us | 2 repetitions |
| 1 KiB c1 memory read, owner verbs RPC | p50 37.53 us, mean 38.14 | run8, older engine |
| 1 KiB c1 memory read, hybrid kernel buffered NVMe-oF | p50 42.09 us, mean 42.61 | same run |
| 1 KiB c1 memory read, owner TCP | p50 46.47 us, mean 46.75 | same run |
| 1 KiB c1 cold (SSD) read, all paths | p50 108.89-122.55 us | verbs, kernel DIRECT, TCP, SPDK |
| 1 KiB c1 memory read, verbs adaptive | p50 27.56 us | run10, 1 reader, 1 lane |
| 1 KiB c1 memory read, verbs busy-poll | p50 21.96 us (1.11 client + 3.0 owner cores) | run10 |
| 1 KiB c1 memory read, TCP trusted adaptive / busy | p50 33.16 / 33.58 us | run10 |

Reading:
1. Polled completions save 5.2-5.8 us on a 4 KiB verbs read and 11.0 us on a
   send round trip. The campaign ran interrupt completions: `LiveQueueGeometry::default`
   sets `poll_queues` 0 (`nvmeof/mod.rs:36-43`), `live_connect.rs:120-121` adds
   `nr_poll_queues` only when it is above 0, and `polled_writes` is rejected unless
   `poll_queues` is above 0 (`tcp/live_client.rs:251`). The polled ring is built
   with `setup_iopoll` (`sys/linux.rs:147`) and read back with
   `params().is_setup_iopoll()` (`sys/linux.rs:151`); `live_io.rs:518` records
   `ring_iopoll` in the queue stats. The case counters do not export `ring_iopoll` or
   `polled_writes`, so the claim rests on the config defaults and that validation.
2. A two-sided userspace owner RPC (run8, 1 KiB, c1, memory) measured 37.5 us, only
   12% below the kernel buffered NVMe-oF 42.1 us and 20% below TCP 46.5 us. It did not
   reach the 7.3-8.1 us verbs floor. With busy-poll (run10) the same shape reached
   21.9 us against 33.2-33.6 us TCP. So the userspace RPC gain is about 1.1-1.5x, not
   2.4x.
3. The cold SSD read is 109-123 us on every path, so the fabric choice does not matter
   when the owner SSD is the limit.
4. A kernel TCP round trip on the same fabric measured 19.0 us busy-poll and 25.5-27.2 us
   spin (run8 `tcp_rtt`). The kernel NVMe-oF completion (25-28 us) is at that level, so
   the cost is the kernel-mediated path, not NVMe-oF specifically [INFERENCE].
5. diag1 tested item 1 on the campaign path. Poll4 gained +22.5% reads and +9.5% puts at
   c1 but lost 7.3% on `get_many` at c1 and 12.3% at c16, and raised p99 at c16 on every
   workload. diag1 does not isolate why `get_many` regresses: the poll4 arm also
   enables polled writes and a larger read-memory allowance. The floor only shows that
   polling removes the QD1 penalty (21.120 to 11.712 us at r0, 21.120-21.632 to
   15.936-16.064 us at r1/r2) and leaves the ~150,000 IOPS
   read ceiling for one fio job unchanged. `lane_poll_unsupported_grants` was 0 on all
   12 diag-poll cells (6 poll4, 6 interrupt); the zero is meaningful for the 6 poll4
   cells.

## 2. Q1 service cost at c1

Closed loop, one call in flight on both backends. The c1 point measures service cost,
not throughput: the single client loop costs 7.4 us per native call and 2.9 us per
distributed call.

### 2.1 Reads

| Cell | API mean | p50 | cq | cq / API mean | engine | client | coordinator CPU | cq per byte |
|---|---:|---:|---:|---:|---:|---:|---:|
| dist 64 B, 1 owner | 50.89 | 30.1 | 46.04 | 90% | 4.8 | 3.0 | 14.8 | 46.04 us / 4 KiB |
| dist 64 B, 2 owners | 30.02 | 29.6 | 25.26 | 84% | 4.8 | 3.1 | 14.8 | 25.26 us / 4 KiB |
| dist 64 B, 5 owners | 31.35 | 30.5 | 26.55 | 85% | 4.8 | 2.9 | 15.6 | 26.55 us / 4 KiB |
| dist 1 KiB, 5 owners | 31.35 | 30.4 | 26.51 | 85% | 4.8 | 3.1 | 15.6 | 26.51 us / 4 KiB |
| dist 8 KiB, 5 owners | 33.69 | 33.1 | 29.72 | 88% | 4.0 | 3.1 | 15.6 | 29.72 us / 12 KiB |
| native 64 B-1 KiB | 1.67-2.21 | 1.4-2.2 | - | - | - | 7.4 | 11.5-12.7 | page-cache memcpy |

Notes:
1. The 1-owner row is not cache-equivalent. The owner cgroup is exactly 16.00 GiB,
   the preload lease is exactly 17,179,901,952 B (16.00 GiB, 4,096 B per key), and
   the owner makes 0.024-0.292 device reads per read. At 2 and 5 owners the device
   reads are 0.000 and cq falls to 25.3-26.6 us. The 1-owner p99 plateau of
   111.7-113.7 us is the cap-induced reclaim [INFERENCE: the cap hit and the device
   reads coincide with the plateau; both vanish at 2 and 5 owners].
2. The engine residual is small: 4.0-4.8 us, about 15% of the call. The coordinator
   CPU (14.6-14.8 us/op, of which the caller thread is about 12 us) overlaps the cq
   wait because the completion is polled [INFERENCE: the same thread polls; the thread
   CPU is 23% of one core at c1]. The cq is not a pure network RTT: it is the
   submit-to-completion of one 4 KiB read through the kernel target. The measured RDMA
   read RTT is 7.3 us, so about 19 us of the cq is target or initiator path
   [INFERENCE: no counter separates them].
3. The native call is 7.4 us of client cost around a 1.7 us memcpy. So the c1 *rate*
   ratio (3.3-5.9x) is much smaller than the *service* ratio (18.1x at 5 owners,
   29.4x at 1 owner). The service ratio is the engine fact.
4. diag1 and R1b split the cq at 1 owner: the target interval is 1.03-1.12 us of a
   21.0-21.5 us (interrupt) or 17.0-17.1 us (polled) initiator interval, so of the
   ~13.7 us above the 7.3 us verbs RTT, about 1 us is the target file backend and
   the rest is the initiator stack and the fabric. Engine read p50 is 8.07 us above
   the 21.120 us QD1 floor (interrupt) and 7.06-7.18 us above the r1/r2 polled
   floor of 15.936-16.064 us; the r0 polled floor of 11.712 us gives 11.41 us and
   is an outlier.

### 2.2 Puts

| Cell | API mean | p50 | cq | cq share | coordinator CPU | owner CPU | frames/batch |
|---|---:|---:|---:|---:|---:|---:|---:|
| dist 64 B, 1 owner | 44.00 | 42.5 | 25.06 | 59% of p50 | 35.1 | 14.6 | 1.00 |
| dist 64 B, 5 owners | 48.32 | 47.3 | 28.11 | 59% | 36.5 | 3.5 x 5 owners | 1.00 |
| dist 1 KiB, 5 owners | 47.49 | 46.2 | 27.86 | 60% | 36.5 | 3.5 x 5 owners | 1.00 |
| native 64 B-1 KiB | 3.87-4.95 | 3.4-4.0 | - | - | 16.7-19.9 | - | - |

Stage split of the same call on the desktop (64 B, 1 caller, 42.6 us sum):
CQE wait 20.3 us (48%), encode copy and submit 6.2 us (15%), reply and ack
5.7 us (13%), admission to worker 5.1 us (12%), validation and admission 3.7 us
(9%) (`scratch/W4/profile-put/RESULTS.md` section 2.1). The GCP cq share (59% of
p50) matches the desktop CQE share (48% of the call; the desktop call is shorter).

diag1 at 1 owner confirms the put split: p50 42.463 us against a 21.120 us kernel
write floor (interrupt) and 38.192 against 16.320 (poll4). The engine residual is
21.3-21.9 us, about 2.6x the read residual, and the floor is about half the call.

Thread CPU at 1 owner c1, per thread share of one core over the measurement
(`thread-cpu.json`): `value-wal-tcp` 36%, `kv-research` 23%, `pending-promoti`
4%, `flusher-*` 1% each; owner `wal-mtls-sessio` 12%, `value-wal-contr` 11%,
`value-wal-file-` 5%, `value-wal-synce` 2%. So the coordinator write cost is
the per-owner frame writer plus the caller thread, and the owner costs one TLS
session plus the ordering thread.

### 2.3 Mixed 50/50

The mixed cells share one case. API mean is per mixed operation: 61.6 us at 1 owner,
41.8-41.9 us at 5 owners; native 2.86-3.68 us. The read half has p50 51.4 us at
1 owner and 32.7-33.0 us at 5 owners; the put half 44.3 and 49.0 us. The mixed
read p50 is above the pure-read p50 (30.5) because the put half holds the frame
writer and the page cache [INFERENCE]. Service ratio 11.6-14.5x.

### 2.4 get_many-32

| Cell | API mean per call | p50 | owner reads per call | owner requests per call | cq per read | reads in flight (calls, native) | coordinator CPU per call |
|---|---:|---:|---:|---:|---:|---:|---:|
| dist 64 B, 1 owner | 344.0 | 348.4 | 32.0 | 1.0 | 114.18 | 19.05 | 212.4 |
| dist 1 KiB, 1 owner, c1 (diag1) | - | 309.4 | - | - | - | - | - |
| dist 64 B, 2 owners | 202.1 | 202.1 | 16.0 | 2.0 | 58.28 | 10.12 | 233.0 |
| dist 64 B, 5 owners | 152.6 | 150.3 | 6.4 | 5.0 | 39.29 | 4.74 | 299.3 |
| native 64 B | 54.6 | 54.1 | - | - | - | 0.76 | 73.8 |

diag1 with 1 KiB values at 1 owner: 3,040.5 calls/s at c1 (p50 309.406 us,
p99 351.867) and 16,081.3 calls/s at c16 (p50 924.555, p99 1,943.343). Native
twins are 10,102.3 calls/s at p50 78.406 and 89,081.9 at p50 126.837. The p50
ratio is 3.95x at c1 and 7.29x at c16; the rate ratio is 3.32x at c1 and 5.54x
at c16 (native/distributed). R1b adds 64 B at c1: 3,258.7 calls/s at p50
291.510 us against native 13,620.5 at 55.336 us (4.18x), with the poll4 arm at
3,107.5 calls/s.

Mechanism: each call issues one read request per owner. Each request carries
`32 / owners` positions. Each position is one 4 KiB block read. The read path merges
only block ranges that touch (`live_io.rs:972-1006`), and the harness draws uniform
and zipf99 keys, so the 32 positions do not touch and give 32 separate reads at 1
owner. The owner records 999,985 reads for 1,000,000 keys at 1 owner, so the per-key
read count is 1.0 and the per-key traffic is 4 KiB against 64 B of value. The
request count is the lane RPC count: `read_rpc_count` 31,250 at 1 owner and 156,133
at 5 owners, so one RPC per owner per call. In the *scalar* read cells the same
counter is the fallback-grant path only (6,080 of 1,000,000 reads; `live_inline` is
993,920), so do not use it as a per-read RTT histogram there.

The call cost is the maximum over the owner requests plus decode. At 1 owner it is
one request of 32 reads; at 5 owners it is five requests of 6.4 reads. That is why
owners help this cell (2.13x) and not the scalar read.

## 3. Q2 open-loop ladder

| Arm | offered/s | realized/s | rejects | API p99 | resp p99 | sched p50 | inflight | generator bound |
|---|---:|---:|---:|---:|---:|---:|---:|---|
| dist W1 | 100,000 | 96,609 | 203,286 | 55.4 | 2,006.7 | 1,348 | 3.61 | yes |
| dist W2 | 100,000 | 97,089 | 174,524 | 49.9 | 1,985.8 | 1,343 | 3.61 | yes |
| dist W3 | 100,000 | 96,053 | 236,584 | 51.0 | 2,017.0 | 1,348 | 3.64 | yes |
| native o1 | 100,000 | 99,997 | 0 | 3.8 | 1,948.5 | 1,213 | 0.27 | yes |
| dist W3 | 50,000 | 49,999 | 11 | 51.0 | 1,967.3 | 1,160 | 1.96 | yes |
| native o1 | 50,000 | 49,999 | 0 | 4.0 | 1,937.0 | 1,125 | 0.14 | yes |
| dist diag1 | 800,000 | 219,200 | 5,806,756 | 248.1 | 8,527.4 | 5,963 | 15.47 | no |
| native diag1 | 800,000 | 799,155 | 6,921 | 16.3 | 2,837.7 | 1,599 | 3.22 | yes |
| native diag1 put | 800,000 | 706,596 | 932,789 | 138.5 | 5,007.5 | 1,809 | 10.50 | no |

Facts:
1. In the option D ladder both sides are labelled `generator_bound=true`; in diag1
   the distributed rows are false and native read is true. The response p99 (1.89-2.02 ms) is
   the client dispatch gap (1.22-1.37 ms at p50) plus the service time. It is not
   engine time. The 1 ms target fails on every row of both sides.
2. The distributed engine sustained 96,053-97,089 reads/s of 4 KiB with 3.6 in flight
   and 22.9-26.0 us of coordinator CPU per read. It is not CPU-saturated (1.5-1.9 of
   16 cores) and the cq wait is 27.7-28.1 us, unchanged from c1. So the ladder's top
   rung does not establish an engine ceiling; it establishes that the engine carried
   96k/s.
3. The 3.4-3.9% rejects on the distributed side and 0% on native are not a pure
   generator artifact. The same generator (one client shard, 8 callers,
   `generator_bound=true`, dispatch gap 1.21-1.37 ms) gives 0 rejects on native at
   0.27 in flight and 3.4-3.9% rejects on distributed at 3.6 in flight. The distributed
   realized rate is 96.0-96.6k/s at 1 and 5 owners, so the limit is the single client
   shard at a 37.9 us service time, not the owner count. The native put ladder also
   rejects 316,238 of 6,000,000 at 100k with a 4 us service time. So the top rung is a
   combination of one client shard and a slow per-call service time: class (c)+(b),
   undetermined. It does not establish the engine capacity.
4. Distributed read capacity above the generator limit was not measured in option D.
   Campaign B measured 311,502 reads/s at c16 with 5 owners and p50 47 us (uncapped
   run, the coordinator read cache on, a different regime). So the option D ladder
   stopped below the engine capacity.
5. diag1 measures throughput at 16 in flight with 8 client shards at 800,000 offered/s:
   distributed 219,200 reads/s and 88,639 puts/s at 1 owner (15.47-15.80 of 16 callers
   in flight), against native 799,155 reads/s and 706,596 puts/s. The distributed read
   p50 is 56.769 us (16.9x native) and the put p50 163.675 us (43.9x), but API p50 on
   an overloaded arm hides queueing; response p99 is 8,527.4 and 18,487.8 us. These
   are not engine ceilings and do not transfer to higher concurrency. The option D
   read ladder was limited by one client shard.
6. R1b repeats the 8-shard capacity points over three repetitions at 400,000 and
   800,000 offered: read 1 / 5 owners 248,545.0 / 293,534.5 and 233,247.9 /
   283,882.3 reads/s, put 64 B at 5 owners 115,201.8 / 104,194.9, all at
   15.20-15.76 of 16 calls in flight; native read 399,851.6 / 799,312.4 at
   1.63 / 3.18 in flight. Doubling the offered rate lowers the distributed realized
   rate (read -6.1% at 1 owner and -3.3% at 5 owners, put -9.6%), so the points are
   still throughput at 16 in flight, not an engine ceiling.
7. Native read is dispatch-bound at 3.22 in flight and a 1,599 us dispatch p50, so
   799,155 reads/s is a lower bound and the 3.65x read ratio is a floor. Native put
   runs 10.50 in flight near its ceiling. The distributed dispatch p50 is 5,963 us
   (read) and 12,476 us (put).

### 3.1 Put ladder and the client shard

| Offered/s | Native ok/s | Native rejects | Native API p99 | W1 ok/s | W1 rejects | W1 API p99 | native/W1 |
|---:|---:|---:|---:|---:|---:|---:|---:|
| 10,000 | 9,999.7 | 0 | 15.7 | 9,999.5 | 28 | 196.5 | 1.00x |
| 50,000 | 49,857.0 | 8,492 | 13.4 | 49,952.7 | 2,758 | 181.8 | 1.00x |
| 100,000 | 94,715.0 | 316,238 | 11.1 | 84,346.2 | 939,056 | 172.3 | 1.12x |
| 800,000 (diag1, 8 shards) | 706,595.8 | 932,789 | 138.5 | 88,639.1 | 7,112,565 | 370.0 | 7.97x |

Facts:
1. At 100k offered the distributed put realizes 84,346/s (89% of native 94,715/s)
   with 3.7 calls in flight and 939,056 rejects (15.6%). Native realizes 94,715/s with
   0.4 in flight and 316,238 rejects (5.3%). Both sides reject at 100k, so the rung does
   not separate the engines; the single client shard and the dispatch gap limit both.
2. The engine ceiling was not measured on either side in option D. Campaign B measured
   native 443,333 puts/s and 610,134 reads/s at c8 with 8 or more client shards in a
   closed loop (W4-K, uncapped). That is a different regime and not an option D row. diag1
   measures 706,596 native puts/s at 800,000 offered with 8 shards, so native put is
   above the campaign B figure in this regime; distributed is 88,639 puts/s.
3. The confirming experiment is a 1-owner, 60 s cell at 100k offered with
   `client_shards` 4-8. It shows whether more client shards raise the realized rate on
   either side.

## 4. Q5 put_batch shape

Batch 32:

| Cell | batches/s | keys/s | API mean | p50 | p99 | cq per frame | frame bytes | batches/frame | frames in flight | coordinator CPU per batch |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| dist c1 | 4,996.9 | 159,900 | 155.6 | 135.7 | 371.5 | 52.2 | 36.9 KiB | 1.00 | 1.00 | 304.8 |
| dist c4 | 9,987.5 | 319,601 | 363.1 | 293.5 | 860.9 | 137.9 | - | 1.57 | - | 291.0 |
| dist c8 | 10,651.8 | 340,857 | 715.1 | 612.7 | 1,530.1 | 280.0 | - | 2.72 | - | 289.6 |
| dist c16 | 10,900.1 | 348,804 | 1,430.9 | 1,255.9 | 2,787.1 | 555.0 | 173 Ki, 166 keys | 5.20 | 1.5 | 278.7 |
| native c16 | 28,795.6 | 921,458 | - | 355.8 | 1,154.9 | - | - | - | 13.14 | 320.7 |
| dist c16, serial (diag1) | 9,335.4 | 298,731 | - | 1,456.1 | 3,436.3 | - | - | - | 15.65 calls | - |
| dist c16, parallel (diag1) | 10,789.0 | 345,248 | - | 1,206.5 | 2,968.3 | - | - | - | 15.61 calls | - |
| native c16 (diag1) | 24,336.6 | 778,771 | - | 422.9 | 2,813.2 | - | - | - | 13.92 calls | - |

Batch 256: dist 869.9 / 1,591.4 / 1,546.8 / 1,629.1 batches/s at c1/c4/c8/c16
(222.7k-417.0k keys/s); native 1,268.7 / 2,801.7 / 3,610.4 / 3,794.2
(324.8k-971.3k keys/s). Native is still rising at c16; distributed saturated at c4.

Facts:
1. The distributed write rate saturates near 10.9k batches/s (348.8k keys/s) at 3.0
   cores of coordinator CPU. It is not CPU-bound: the coordinator has 16 vCPUs and the
   per-owner writer is 38% of one core. It is latency-bound: 16 callers each wait
   1,431 us, so 16 / 1,431 us = 11.2k batches/s. The 1,431 us contains a 555 us
   frame write, a 139 us queue wait, a 44.5 us submit, and the wait for 5.2 batches
   to fill a frame.
2. The frame write cost is not one fixed round trip. Batch 32 c1 writes a 36.9 KB
   frame in 52 us (9 blocks of 4 KiB, 5.8 us per block). Batch 32 c16 writes a
   173 KiB frame in 555 us of completion plus 139 us of queue (43 blocks, 12.9 us per
   block). Batch 256 c16 writes a 1.23 MB frame in 687 us of completion (300 blocks,
   2.3 us per block). So the per-block cost is 5.8, 12.9 and 2.3 us: the c16 batch-32
   frame is the worst case and the b256 frame is the best. The jump is not the
   `leased_flush_min_frame_bytes` threshold: that threshold only sets
   `LiveWriteSync::Data` at the synchronous tier (`tcp/live_client.rs:3030-3055`), the
   campaign tier is native, so `sync` is `None` and `leased_flush_ns` is never recorded
   (0 in every cell). The cause of the 52 to 555 us jump is open [INFERENCE: the owner
   target's block write path, not separated by any counter].
3. The batch path is already packed: the c16 frame is 1.027x the payload (leased bytes
   1.0846 GB for 1.056 GB of payload), and c1 is 1.09x. The 4 KiB block per value
   applies only to the single-value frame of Q1 (4,096 B per 64 B-1 KiB value) and to
   the preload layout. `frame_packing=pack` therefore cannot cut the batch-32 or
   batch-256 frame write [fact: `PACK.md` section 3.2, no pack read cell; the seven
   pack cells are puts at c1]. The pack switch may still change the *preload* layout;
   no cell shows that.
   Coverage: `thread-cpu.json` for this cell holds 6 one-second samples (5.06 s), against
   a 2.867 s measurement. The counters use two units: 6,266 frame writes and 31,250
   batches (5.2 batches per frame), both over the measurement.
4. The frame pipeline is not the bound: `leased_write_window` is `None`, so the bound
   is `max_inflight_requests` 32, and the measured occupancy is 1.5. The callers are
   blocked on their ACKs, so they cannot produce the next frame while a frame is in
   flight.
5. The option D campaign ran `parallel_publication=false` and
   `publication_defer_finalize=false` in every cell, with `leased_seal_mode=work_conserving`. Campaign B
   measured P against D at c36: 202,708 puts/s against 97,932 (2.07x). At c16 the
   publisher thread is not saturated, so the D arm costs little at c16 [INFERENCE:
   `pending-promoti` is 4-10% of one core at c1/c16]. diag1 at c16 measured the pair:
   parallel publication 10,789.0 batches/s against serial 9,335.4 (+15.6%), p50
   1,206.5 against 1,456.1 us, p99 2,968.3 against 3,436.3 us, with
   `publication_defer_finalize=false` in both. Native is 24,336.6 batches/s, so the
   c16 write gap remains 2.26x under the P arm.

## 5. Q6 Sui mainnet replay

| Depth | dist ops/s | native ops/s | dist get API mean | dist get p50 | dist commit p50 | dist inflight | native get p50 | native commit p50 | native inflight |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | 26,592 | 107,490 | 32.7-33.2 | 28.1 | 399.9 | 0.99 | 2.0 | 251.0 | 0.45 |
| 8 | 28,319 | 143,548 | 35.3 | 28.4 | 403.0 | 0.99 | 2.0 | 267.9 | 0.45 |
| k1-c8 diag1 | 56,405 | 185,545 | - | 32.081 | 406.819 | 2.10 | 2.397 | 285.564 | 0.91 |

R1b adds depth-4 at 6,144 repetitions: 28,530.6 (c1) and 139,731.8 (c8)
distributed against 137,537.2 and 271,219.6 native ops/s; c8 runs at 7.865 and
1.587 in flight (table in section 9). The 12 tail2 replay rows are now
`completed` with memory `qualified` after PR #349 (code `9bb80ba0`), so they are
measured rows, not `exploratory`.

The parallel regime adds 12 replay cells at 6,144 repetitions, c8 to c64:
distributed 139,764 (k4 c8), 100,811 (k4 c64), 138,194 (k16 c8) and 111,863
(k16 c64) calls/s; native 268,789 / 247,815 / 244,142 / 240,942 (k4 c8/16/32/64)
and 314,769 / 306,936 / 270,672 / 250,494 (k16 c8/16/32/64). All 12 rows also ran
`exploratory` in their archived summaries and were requalified offline (4/4
distributed, 8/8 native; peaks 8.95 GB against 8.96 GB reviewed, and 10.24-10.38
GB against 10.56 GB), so they are measured. The ratio is 0.439-0.520x at c8 and
0.418-0.447x at c64, and the distributed rate falls as callers grow (k4 -28%,
k16 -19% from c8 to c64) while the driver-limited native arm stays flat.

Facts:
1. Every option D distributed Q6 row has one operation in flight
   (`mean_inflight_calls` 0.985); the native arm has 0.45. The depth parameter
   deepens the commit pipeline, not the get stream. R1b's c8 cells run at 7.865
   (distributed) and 1.587 (native) because it uses 8 concurrent callers.
2. The distributed time is the engine: 12,288 commits x 403 us = 4.95 s plus
   2,076,672 gets x 34.8 us = 72.3 s gives 77.2 s against 73.8 s measured. The
   get cost is 93% of the total.
3. The native time is not the engine: 12,288 x 267.9 us = 3.3 s plus 2,076,672 x
   2.0 us = 4.2 s gives 7.5 s against 14.6 s measured. The rest is the replay
   driver's own cadence.
4. The 5.07x throughput ratio is the serial get price (34.8 against 2.0 us at p50)
   times the get count. The distributed get cq is 25.91 us, so the fabric is 74% of the
   get price. The commit p50 is 399.9-403.0 us against 251.0-267.9 us and its p99 is
   1.68-1.91 ms against 0.84-0.99 ms; the commit is not the gap. The native case
   mean is 4.21 us because the commits are in it.
5. diag1 reran the same replay as a concurrent-get cell: distributed 56,405 calls/s
   against native 185,545 (3.29x, down from 5.07x), with a measured 2.10 distributed
   operations in flight against 0.91 native. Get p50 is 32.081 against 2.397 us
   (13.4x); commit p50 406.819 against 285.564 (1.42x). The distributed rate is 2.0x
   the option D depth-8 rate (28,319), one repetition each; diag1 does not isolate the
   concurrency change as the cause.

## 6. Owner scaling 1, 2, 5

| Cell | 1 owner | 2 owners | 5 owners | 5/1 |
|---|---:|---:|---:|---:|
| read 64 B uniform | 18,543 | 30,260 | 29,171 | 1.57x (cap artifact: 1-owner is degraded) |
| read zipf 64 B | 29,193 | 30,514 | 29,307 | 1.00x |
| put 64 B | 21,127 | 20,195 | 19,329 | 0.91x |
| get_many-32 | 2,793 | 4,569 | 5,962 | 2.13x |
| Q2 read 100k | 96,609 | 97,089 | 96,053 | 0.99x |
| Q6 k1 | 26,592 | 26,498 | 26,250 | 0.99x |

Facts:
1. A scalar read goes to one owner. More owners cannot shorten its round trip. The
   per-read cq is 25.26 us at 2 owners and 26.55 us at 5. So the read cost is flat
   and the read *rate* at c1 is flat.
2. A scalar put is sequenced by one coordinator and appended to one owner. More owners
   cannot shorten it. The put is 0.91-0.96x at 5 owners. At 1 owner the owner CPU is
   14.6 us/op and the coordinator 35.1; at 5 owners each owner is 3.5 and the
   coordinator 36.5.
3. `get_many` carries 32 keys, so 5 owners serve 5 requests in parallel. That is the
   2.13x.
4. Q6 and Q2 have one operation in flight, so they are flat.
5. Owner scaling pays only when one call has parallelism (get_many) or when the callers
   are many (campaign B: c16, 1 to 5 owners gave 2.2x reads and 1.8x puts).

## 7. Why campaign B showed distributed equal or better

Campaign B (`local://GcpCampaignB-report.md`) measured cells where distributed was
equal or better:

| Cell | Native | Distributed | Ratio | Mechanism |
|---|---:|---:|---:|---|
| put 64 KiB c8 | 19,135/s | 38,143/s | 0.50x (dist 2x) | 5 owner SSDs and 5 owner write streams against one host's write path |
| read-get th2 1 KiB (150 GB) | 3.90M/s | 4.13M/s | 0.94x | coordinator 1 GiB read cache serves the hot set; both are memory reads |
| mix50-lt th0 1 KiB | 58,657/s | 108,361/s | 0.54x (dist 1.8x) | the scan is sharded over 5 owners; native p99 is 2 ms |
| read 1 KiB c16, owners 1 to 5 | 143,827/s | 311,502/s | 2.2x | 16 callers keep several reads in flight; 5 owners serve them |
| put 1 KiB c16, owners 1 to 5 | 102,233/s | 185,428/s | 1.8x | 5 frame writers in parallel |
| get_many 64x4 KiB c8, io_queues 1 to 4 | 7,928 calls/s | 14,868 calls/s | 1.9x | 4 NVMe-oF queues per owner; the call has 64 parallel reads |

Regime table:

| Axis | Campaign B | Campaign D (option D) |
|---|---|---|
| Dataset | 8 GiB to 150 GB per size | 4 GiB payload (16 GiB 4 KiB-padded lease) |
| Data against one host RAM | 150 GB against 117 GiB (paper replica); 8 GiB in W4-K | 4 GiB against 119 GiB: all in page cache |
| Callers | 8, 12, 16, 36 | 1 (Q1), 8 (Q2), 1-16 (Q5) |
| Publication arm | P (parallel publication, defer finalize) | serial publication (`parallel_publication=false`, `publication_defer_finalize=false`), work-conserving seal |
| Read source | owner SSD plus page cache | owner page cache only at 2-5 owners (device reads 0.000) |
| Coordinator read cache | 1 GiB | 0 B |
| Clients | closed loop | closed loop for Q1/Q5, open loop for Q2 |

Reading:
1. Parallel owners help when one call has parallel work (get_many 32 keys, a scan, a
   64 KiB put with 5 write streams) or when many callers keep several operations in
   flight (c8-c36). They cannot help one scalar operation: it pays one round trip.
2. Parallel owners help when the data exceeds one host's RAM or one host's SSD
   bandwidth: 64 KiB puts at 38,143/s need 2.5 GB/s, which one host's write path did
   not give. Campaign D's 4 GiB dataset is in memory on both sides, so native reads
   are page-cache memcpys and the only distributed cost is the hop.
3. Parallel owners help when the values are large: campaign D's 8 KiB read ratio falls
   to 3.3x from 5.9x at 64 B, because the native read cost grows with the value
   while the distributed read pays one 12 KiB block.
4. The θ2 tie in campaign B is a *cache* result, not a network result: the coordinator's
   1 GiB cache served the hot set. With the cache off, the same cell was 292,246/s.
   So the tie does not transfer to a cache-off design.

### 7.1 The parallel regime at 350 GB: which mechanisms transfer

`RESULTS.md` "Parallel regime" reran the campaign-B question with one uniform
client, a memory-scaled dataset (349-360 GB), 60 s rows and c1-c256 on the
distributed 1+5 fleet, one -16 host and one -48 host. It confirms three
mechanisms and rejects one.

| Campaign-B mechanism | Parallel-regime result | Verdict |
|---|---|---|
| 64 KiB puts need five write streams (38,143 against 19,135/s) | overwrite c64 57,027 against 21,010/s = 2.714x; p99 2,516 against 70,975 µs | confirmed, fleet level only (0.452x per host, 0.452x per dollar) |
| Many callers keep several reads in flight (c16, 2.2x from 1 to 5 owners) | 1 KiB read 4,697 c1 to 61,866 c64 (13.2x) then 35,369 at c256; 64 KiB read 11,598 to 175,341 (15.1x) then 105,616 | confirmed to c64; the curve reverses at c256 |
| Aggregate owner cache serves values (1 GiB coordinator cache at θ2) | 64 KiB reads request 0 device bytes (field 1.00) on all four points; 1 KiB reads miss 0.63 although each owner holds 85.49 GB cached | confirmed for 64 KiB; **rejected for 1 KiB, for a capacity reason**: the block layout makes the fill write 3.1 KiB per 1 KiB value, 237.4-238.0 GB per owner against the 85.9 GB cap [INFERENCE from the code layout and the device counters; the field is clamped] |
| The distributed read cost is the fabric round trip, not the engine | 1 KiB get p50 176 µs (c1) and 690 µs (c64) against 4-6 µs on the resident -48; 1 KiB rows keep engine share 0.99-1.00 | confirmed |

Reading:
1. Every "distributed equal or better" cell in the table above is a *capacity*
   or *device-parallel* effect. None of them is a compute effect: the 6-host
   fleet never beat one -16 host per host, and it matched or beat the single -48
   per dollar at two points only (1.000x and 1.396x).
2. The 1 KiB regime is the one campaign B did not test at this scale with a
   single client. There the fleet pays one fabric round trip per value and a
   4 KiB device read on 63% of them, because the block layout inflates the
   footprint 3.1x past the owner cache: 0.08x of one -16 host at c64 and 0.018x
   of the -48. Frame packing is the first lever; it can recover the gap to the
   all-cached 64 KiB curve (2.8x) but not the fabric round trip [INFERENCE].
3. The scale-up arm is the cheaper answer for reads: -48 per USD-hour is 1.47x
   the -16 at 1 KiB read c64 and 1.90-1.97x at 64 KiB read c64/c256, while it
   costs 0.5x the fleet per hour. Its losses are writes (1 KiB overwrite c64
   0.48x, 64 KiB overwrite c64 0.33x) and the 64 KiB mix50 c16 tail (p99
   23,239 µs).

## 8. Gap classification

| # | Gap | Class | Measured basis |
|---|---|---|---|
| R1 | Scalar read 29-30 us against native 1.7-2.5 us (12-15x service, 3.0-3.6x rate at c1) | (a) 7.3 us verbs RTT plus ~12-13 us initiator stack [INFERENCE: 21.120 floor minus 7.3 us RTT minus ~1 us target; the RTT is 1 KiB verbs, the floor is 4 KiB fio]; (b) 8.1 us engine above the QD1 floor | diag1 and R1b: cq target 1.03-1.12 us of a 21.0-21.5/17.0-17.1 us initiator interval; read p50 29.191 us interrupt; poll4 residual 7.06-7.18 us on the r1/r2 floor |
| R2 | 4 KiB block per value (4 KiB for 64 B-1 KiB, 12 KiB for 8 KiB) | (b) layout | `completed_read_bytes/ops`; `LIVE_BLOCK_SIZE=4096` |
| P1 | Scalar put 42-48 us against native 3.7-5.0 us (11x service, 3.7-4.4x rate) | (a) 5.5-11 us send RTT plus initiator stack; (b) 21.3-21.9 us engine above the 21.120/16.320 us floor, coordinator plus owner CPU | diag1: put p50 42.463 us interrupt, 20.83-21.34 us above the r0/r1/r2 write floor; 38.192 poll4, 21.87-22.51 us above the 15.680-16.320 us floor |
| P2 | Frame write 52 us at 36.9 KB c1, 694 us at 173 KiB c16, 687 us at 1.23 MB c16 | (b)-candidate; per-block cost 5.8, 12.9, 2.3 us; not the flush threshold | `leased_write_ns`; `cq_ns`; `leased_flush_ns=0` |
| P3 | Write rate 9,335.4 batches/s at c16 (diag1) | (b) latency-bound at 16 callers; (b) D arm | diag1: 1,456.1 us per batch; 15.65 calls in flight; parallel publication 10,789.0 batches/s |
| G1 | get_many 309.4 us at 1 owner against native 78.4 us at c1 (1 KiB, diag1) | (b) 32 owner reads per call, one 4 KiB block each | diag1 p50 pair; the 32.0 reads/call is the option D 64 B measurement; `plan_reads` merges only touching ranges (`live_io.rs:972-1006`) |
| Q2a | 100k rung rejects 3.4-3.9% on distributed and 5.3% on native | (c) one client shard at option D; (b) throughput at c16, measured | diag1 8 shards at 800k: 219,200/88,639 dist at 15.47-15.80 in flight; native read 799,155 is a lower bound |
| Q6a | Q6 3.29x in diag1, get 32.081 against 2.397 us | (b) get price; (c) residual dispatch | diag1 2.10 in flight; 12,288 commits and 2,076,672 gets; 56,405 against 185,545 calls/s |
| O1 | 1-owner read p99 113.7 us and rate 18.5k/s | (c) 16 GiB cgroup cap with 4 KiB padding | lease exactly 16.00 GiB; 0.024-0.292 device reads |
| N1 | Native 8 KiB put peak 15.26 GiB of a 16 GiB cap | (c) memory budget | native peak 15.25-15.26 GiB |
| D1 | Q1 c8, Q3, Q4, Q5 at 2 owners, Q2 put at 1 and 2 owners | (d) not measured | option D drop list; R1b measures Q5 at 1 owner (c1, c16) and Q2 at 1 and 5 owners (read) and 5 owners (put) |

## 9. Ranked closable items

Ordered by confirmation cost first (desktop before GCP), with expected gain as the
tiebreak. "Desktop" means no GCP spend. The old get_many `read_lanes` 8 idea is
closed: campaign B measured 7,651 calls/s with `read_lanes` 8 against 7,928 base and
p50 1,026 against 980 us, so it gives no gain (`scratch/CampaignB/w4-k-cells.md`).
`io_queues` 4 gave 1.9x there, and the campaign already runs `io_queues` 4.

After the parallel regime, item 4 (`frame_packing`) is the first open item for
distributed reads. The 1 KiB cells run `Off`, so the fill writes 3.1 KiB per
value and the owners hold 237.4-238.0 GB each against an 85.9 GB cache; those
reads miss 0.63 and sit at 61,866 ops/s at c64, against 175,341 for the
all-cached 64 KiB values on the same fleet. Packing should recover that
distance, 2.8x [INFERENCE; the 64 KiB row is the bound]. `pack` requires the
native tier (`remote_db.rs:905-909`), and
the paper cells run it (`prepare-input.json` `durability_tier` native), so no
contract change is needed.

| Order | Item | Class | Expected gain | Evidence | Confirmation |
|---|---|---|---|---|---|
| 1 | Concurrent get dispatch in the Q6 harness | (c) harness | 2.8x on Q6 | 0.985 operations in flight at every depth; the serial get stream is 72.3 s of 73.8 s | done in diag1 (one repetition) and R1b (three repetitions, depth 4): 4.82x at c1 and 1.94x at c8; diag1 56,405 against 185,545 at 2.10 in flight |
| 2 | Parallel publication (P arm) and more callers for writes | (b) engine config | 2.07x at c36 (campaign B); small at c16 | `parallel_publication=false` in every option D cell; campaign B P 202,708 against D 97,932 puts/s at c36; R1b reads the arm from each case `config.json` (false/false everywhere except the P cell true/true) | diag1 c16 pair: +15.6%; R1b c36 pair with 5 owners: +59.0% |
| 3 | Measure read and put capacity at c16/c36 with more client shards | (c) harness | throughput at c16, not an engine ceiling | Q2 ladder rejects on both sides with one client shard; campaign B 311,502 reads/s and 443,333 puts/s at c8 in a closed loop | done in diag1 at 16 in flight: 219,200 reads/s and 88,639 puts/s, 1 owner, 8 shards, 800,000 offered; R1b adds 1 and 5 owners at 400,000 and 800,000; 2 owners open |
| 4 | Pack the single-value frame and the preload layout | (b) layout, (c) cap | extends to the 360 GB regime: 1 KiB distributed read from 61,866 to about 175,341 ops/s at c64 (2.8x) [INFERENCE, bound by the all-cached 64 KiB row]; 1-owner option D read point 18.5k to about 30k/s and p99 113.7 to about 38 us (1.6x at that point) [INFERENCE] | lease 17.0 GiB to 1.0 GiB at 64 B; SSD writes 65.46x to 3.89x; c1 API p99 +4.6 to +14.6 us (`PACK.md`); 1 KiB distributed miss 0.63, 237.4-238.0 GB per owner against 85.9 GB (3.1 KiB per value); 64 KiB control 1.06x; native -16 1.05x, -48 1.16x | desktop Q1 put and read at 1 owner with pack; check that pack changes the preload layout; then one GCP 1 KiB read cell with `frame_packing` `pack` |
| 5 | Frame-write size sweep at c16 | (b)-candidate | explains 52 to 694 us; up to 1.5-2x if the c16 frame path is the cause | 5.8, 12.9 and 2.3 us per 4 KiB block at 36.9 KB, 173 KiB and 1.23 MB; `leased_flush_ns=0` and `sync=None` at the native tier | desktop profile-put with 37 KB, 173 KiB and 1.23 MB frames at c16 (free) |
| 6 | Native 8 KiB put memory budget | (c) harness | removes a cap-induced tail at the tightest native cell | native peak 15.25-15.26 GiB of a 16 GiB cap | desktop native 8 KiB put with a 24 GiB cap (free) |
| 7 | Initiator polled completions (`poll_queues` above 0) | (b) engine config | +22.5% read and +9.5% put at c1; -7.3% get_many at c1, -12.3% at c16; p99 up at c16 | diag1 six cell pairs; `lane_poll_unsupported_grants` 0; fio QD1 read 21.120 to 11.712 us at r0 and to 15.936-16.064 us at r1/r2 | done; do not make poll4 the default for `get_many`; R1b repeats the c1 split over three repetitions |
| 8 | Target completion context and workqueue hops | (b) engine or kernel | under 1 us per op | `KERNEL-PATH.md` §3.4 and the trace, three repetitions: target interval 1.03-1.12 us of a 21.0-21.5/17.0 us initiator interval | done; no target change |
| 9 | Two-sided userspace owner RPC that reads the owner page cache | (b) engine, design | unknown; judged by the initiator-side saving, not the ~1 us target stage | run8 1 KiB c1 memory: owner verbs RPC 37.53 us against kernel buffered 42.09 and TCP 46.47; run10 busy-poll 21.96 against TCP 33.16-33.58, unmeasured on this engine; cold 108.89-122.55 us on every path | open; untested on this engine |

Status after diag1 (one repetition, GCP 1 owner host unless stated):

| Item | diag1 result | Status |
|---|---|---|
| 1 Q6 concurrent get | 56,405 against 185,545 calls/s; get p50 32.081 against 2.397 us; 2.10 in flight | 2.0x higher than the depth-8 baseline, one repetition each; attribution not isolated; 3.29x gap remains; R1b repeats it three times at depth 4 (4.82x at c1, 1.94x at c8) |
| 2 Parallel publication at c16 | 10,789.0 against 9,335.4 batches/s (+15.6%); p50 1,456.1 to 1,206.5 us | small at c16; c36 measured in R1b (below) at +59.0% |
| 3 Capacity with 8 shards | 219,200 reads/s, 88,639 puts/s at 800,000 offered, 16 in flight; native read 799,155 is a lower bound, put 706,596 | throughput at c16, not an engine ceiling; 1 and 5 owners at 400,000 and 800,000 in R1b (below) |
| 7 Initiator polling | +22.5% read and +9.5% put at c1; -7.3% get_many at c1, -12.3% at c16; p99 up at c16 | partial; not a default for `get_many`; not poll-queue-only |
| 8 Target completion context | target interval 1.03-1.12 us; initiator 21.0-21.5/17.0-17.1 us; QD1 floor 21.120/11.712 us at r0, with r1/r2 polled at 15.936-16.064 us | target ~1 us, so a target completion-context change is not worth doing; the userspace RPC (Order 9) is untested |

Status after the reduced next window (R1b, three repetitions). Distributed
runner `3e6a0a89` (1 and 5 owners), native `bb95094d`, replay cases `bd950c58`;
tables and ranges in `RESULTS.md`, section "Reduced next window (R1b)".

| Item | R1b result | Status |
|---|---|---|
| 2 Parallel publication at c36, 5 owners | 188,100.0 against 118,316.4 calls/s (+59.0%); p50 169.399 against 198.584 us; p99 476.049 against 983.289 us | confirmed; the P arm is worth enabling at c36 and remains 2.41x below native |
| 3 Q2 capacity at 1 and 5 owners | 1 / 5 owners: 248,545.0 / 293,534.5 reads/s at 400,000 offered and 233,247.9 / 283,882.3 at 800,000; put 64 B at 5 owners: 115,201.8 at 400,000 and 104,194.9 at 800,000; every distributed arm at 15.20-15.76 of 16 in flight | throughput at 16 in flight, not an engine ceiling; native read 799,312.4 at 3.18 in flight |
| 7 Polling at c1 | read `live_poll_queues` 2: +25.9% calls/s, p50 29.429 to 22.617 us; get_many 32 `live_poll_queues` 4: -4.6%, p50 +3.9%, p99 +11.7%; `lane_poll_unsupported_grants` 0 on 34 archives | confirmed; keep interrupt for `get_many`; polled writes off in both arms; the put pair and the c16 pairs remain diag1-only |
| Hand-off spin, put c16 | `inbox_spin_us` 20, `ack_spin_us` 0: 95,893.8 against 95,404.0 calls/s (+0.5%); spread 1.9-3.4% | no effect; do not enable |
| Q5 batch 32, 1 owner | c1 5,065.4 against native 8,822.7 batches/s; c16 11,042.3 against 31,066.9 at 15.59 in flight | native 1.74x and 2.81x; both cells run the serial arm (`config.json` `parallel_publication` false, `publication_defer_finalize` false); no Q5 P/D pair exists |
| Q6 depth 4, 6,144 repetitions | c1 28,530.6 against native 137,537.2 calls/s; c8 139,731.8 against 271,219.6 at 7.865 in flight; distributed c8 get p99 867.193 us against 36.078 at c1 | concurrent gets confirmed over three repetitions; rows are `completed` and memory `qualified` (PR #349, `9bb80ba0`); 4.82x at c1, 1.94x at c8; no depth-1 cell |
| Kernel floors | read ceiling 146,863-154,715 IOPS at QD4/16 in all six cells; polled QD1 read 68,638.6 IOPS at r0 against 57,649.3/57,706.0 at r1/r2 | floors stable within 3.0% except the polled QD1 read point (19.1%) |
| Stage trace | interrupt host 21.0-21.5 us, polled host 17.0-17.1 us, target 1.03-1.12 us, three repetitions | confirmed; the target stage stays ~1 us |

The read block size is not closable: the namespace block is 4 KiB
(`LIVE_BLOCK_SIZE=4096`, `tidehunter/src/distributed/group.rs:33`), `plan_reads`
merges only ranges that touch (`tidehunter/src/distributed/nvmeof/live_io.rs:972-1006`),
and a scalar read is one block under either layout (`PACK.md` section 3.2). A 512 B
namespace export would lower the read unit (`local://ParLeased.md` section 14.1); it is
untested.

Order 1 (detail). Concurrent get dispatch in the Q6 harness.
- Evidence: 0.985 operations in flight at every depth; the get price is 34.8 us against
  the native 2.0 us p50; the total is 77.2 s of 73.8 s measured. With 8 concurrent
  gets the engine's measured 8-caller read rate (96k/s at 28 us) gives
  2.08M / 96k = 21.7 s plus 4.95 s of commits = 26.6 s, against 73.8 s.
- Expected: 2.8x on Q6 [INFERENCE: the engine serves 8 concurrent gets at its c1
  price; the cq is unchanged].
- Confirmation: a desktop replay with 8 client shards, then one GCP Q6 cell.

Order 2 (detail). Parallel publication and caller scaling.
- Evidence: `parallel_publication=false` and `publication_defer_finalize=false` in
  every cell; campaign B P against D at c36 gave 202,708 against 97,932 puts/s (2.07x),
  p99 470 against 1,236 us.
- Expected: no gain at c1 (publication is 0.4 us of 42.6); a gain at c36 where the
  publication interval is 31.4 us of 155.8. At c16 the publisher thread is 4-10% of one
  core, so the expected gain is small [INFERENCE].
- Confirmation: a desktop profile-put c36 cell with P and with D on the same binary.

Order 3 (detail). Capacity at c16/c36.
- Evidence: the Q2 ladders reject on both sides with one client shard; campaign B
  measured 311,502 reads/s and 443,333 puts/s at c8 with 8 or more client shards in a
  closed loop. The option D engine ceiling was unmeasured; diag1 measured 219,200
  reads/s and 88,639 puts/s at 1 owner with 8 shards.
- Expected: no engine change. The gain is a measured ceiling, not a faster engine.
- Confirmation: a desktop c16/c36 cell with 4-8 client shards; one GCP 100k rung cell
  with `client_shards` 4-8.

Order 4 (detail). Pack the single-value frame and the preload layout.
- Evidence: at c1 pack cuts the lease 64.00x to 3.75x payload at 64 B and 4.00x to
  1.172x at 1 KiB; SSD writes 65.46x to 3.89x and 4.09x to 1.21x; the 1-owner
  dataset falls from 17.0 GiB to 1.0 GiB (`PACK.md`, `pack/pack-pairs.csv`). No pack
  read cell exists.
- Expected: the 1-owner read point returns to the 2-5 owner value (rate 18.5k to about
  30k, p99 113.7 to about 38 us) [INFERENCE: the cap hit is the cause and pack removes
  it]. Scalar reads gain nothing for random keys; batch frames are already 1.027x payload,
  so pack cannot cut the batch write.
- Confirmation: a desktop Q1 put and read at 1 owner with pack, and a check that pack
  changes the preload layout.

Order 5 (detail). Frame-write size sweep at c16.
- Evidence: 36.9 KB at c1 takes 52 us (5.8 us per 4 KiB block); 173 KiB at c16 takes
  555 us of completion plus 139 us of queue (12.9 us per block); 1.23 MB at c16 takes
  687 us (2.3 us per block). The `leased_flush_min_frame_bytes` threshold is not the
  cause: at the native tier `sync` is `None`, so no flush is submitted and
  `leased_flush_ns` is 0.
- Expected: unknown; the per-block cost is not monotonic, so the c16 173 KiB point is
  the worst and may be a queue or target effect [INFERENCE].
- Confirmation: a desktop profile-put with 37 KB, 173 KiB and 1.23 MB frames at c16.

Order 7 (detail). Initiator polled completions.
- Evidence: the config has no `poll_queues`, and `LiveQueueGeometry::default` sets
  it to 0 (`nvmeof/mod.rs:36-43`), so the kernel connects with
  `nr_poll_queues=0` (`live_connect.rs:120-121`); `polled_writes` requires a poll
  queue (`tcp/live_client.rs:251`). The ring takes `setup_iopoll` only when the
  queue is polled, and it reports `ring_iopoll` back (`sys/linux.rs:147,151`;
  `live_io.rs:518`). Run8 measured a 4 KiB verbs read at
  8.12-8.29 us polled against 13.47-14.06 event-driven, a send round trip at 12.6
  against 23.7, and run10 a 1 KiB c1 memory read at 21.96 busy-poll against 27.56
  adaptive and 33.16-33.58 TCP.
- Expected: about 5 us off the campaign read cq (31.4 to about 26) and 5-11 us off the
  put cq (44 to 34-39), 1.1-1.3x [INFERENCE: only the initiator half of the 25 us
  cq moves].
- Confirmation: one GCP Q1 read and put cell with `poll_queues` 4 and the IOPOLL ring.

Order 8 (detail). Target completion context and workqueue hops.
- Evidence: the target writes and reads the owner page cache with `buffered_io=1`
  (`live_target.rs:863`); the campaign cq is 25-28 us against the 7.3 us verbs RTT, and
  no counter splits the target from the initiator. `KERNEL-PATH.md` is not present yet.
- Expected: unknown until that report lands.
- Confirmation: the report, then one GCP cell with the target change.

Order 9 (detail). Two-sided userspace owner RPC.
- Evidence: run8 1 KiB c1 memory reads: owner verbs RPC 37.53 us, hybrid kernel
  buffered NVMe-oF 42.09 us, owner TCP 46.47 us; run10 busy-poll 21.96 us against
  TCP 33.16-33.58; cold (SSD) 108.89-122.55 us on every path. The older userspace
  RPC did not reach the 7.3-8.1 us verbs floor.
- Expected: about 1.1-1.5x at 1 KiB in memory, not 2.4x; no gain when the owner SSD
  is the limit.
- Confirmation: one GCP host pair, a two-sided RPC read of the owner page cache at
  1 KiB and 4 KiB.

## 10. Not measured in option D

| Item | Consequence |
|---|---|
| Q1 at c8 | The c8 service point (the campaign B shape) is absent. The c1 point is client-bound. |
| Q3 scale-out | Not measured. |
| Q4 equal-resource | Not measured. |
| Q5 at 2 and 5 owners | The batch shape is measured at 1 owner (c1 and c16) only; 2 and 5 owners remain absent. |
| Q2 put ladder at 2 and 5 owners | The Q2 read points are measured at 1 and 5 owners and the put points at 5 owners (400,000 and 800,000 offered in R1b); 2 owners and put at 1 owner remain absent. |
| Native pack arm | Pack is a distributed-only lever; the native WAL is 8 B aligned. |
| Q6 with concurrent gets | Measured in diag1: 2.10 distributed and 0.91 native operations in flight; 56,405 against 185,545 calls/s. R1b repeats it three times at depth 4: 0.992/0.633 in flight at c1 and 7.865/1.587 at c8; 139,731.8 against 271,219.6 calls/s at c8. |
| Cold-cache distributed reads | Every read cell is page-cache hot at 2-5 owners (device reads 0.000). |
| `read_lanes` A/B | The campaign used the default lanes; `io_queues` was already 4. |

## 11. Defects found in the campaign material

1. `RESULTS.md` `values/frame` overstates packing: `leased_seal_samples` is recorded
   twice per packed frame, so 1.26 to 2.27 and 1.10 to 2.23 are not multi-value
   framing. Both arms carry 1.00 batches/frame at c1 and 3.21-3.58 at c8
   (PackAnalyst, `PACK.md`).
2. `tidehunter_nvmeof_live_leased_page_bytes_total` is named "device bytes" but it is
   namespace bytes; at 64 B c1 it is 67.5x payload against a 3.89x SSD delta. The
   report's device bytes are the block-device delta and are correct; the counter name
   is not (PackAnalyst).
3. The Q2 ladder's top rung rejects on both sides (distributed 3.4-3.9%, native
   5.3% on the put ladder). The reported "[50k, 100k)" distributed capacity and
   "[10k, 50k)" at 5 owners are one client shard artifacts, not engine capacity.
   The 1-owner engine ceiling is measured in diag1 (219,200 reads/s, 88,639 puts/s
   at 800,000 offered). R1b measures 1 and 5 owners at 400,000 and 800,000
   (283,882 reads/s and 104,195 puts/s at 5 owners, 800,000 offered); every
   distributed arm is at 15.20-15.76 of 16 calls in flight, so these are not
   engine ceilings. 2 owners remain unmeasured.
4. The Q1 c1 1-owner read point is a 16 GiB cgroup cap artifact. It must not be
   compared with the 2 and 5 owner points or with native.
5. The option D Q6 native and distributed rows are `exploratory` on both sides; the
   native gate is 5 s against 60 s distributed, and the total is dominated by the
   serial get stream, not by the measurement window. The 12 R1b tail2 replay rows
   are `completed` and memory `qualified` after PR #349 (code `9bb80ba0`); they use
   the 10 s distributed and 2 s native gates. The older windows still need the
   offline step.

## 12. Verification plan, cheapest first

| Step | Where | Cost | Confirms |
|---|---|---|---|
| Desktop replay with 8 client shards | desktop | 0 | Order 1 Q6 gain |
| Desktop profile-put c36 with P and D | desktop | 0 | Order 2 write gain |
| Desktop c16/c36 cell with 4-8 client shards | desktop | 0 | Order 3 capacity |
| Desktop Q1 put and read at 1 owner with pack | desktop | 0 | Order 4 cap artifact |
| Desktop profile-put with 37 KB, 173 KiB and 1.23 MB frames at c16 | desktop | 0 | Order 5 frame-write cost |
| Desktop native 8 KiB put with a 24 GiB cap | desktop | 0 | Order 6 native tail |
| GCP one Q1 read and put cell with `poll_queues` 4 and the IOPOLL ring | 2 hosts | about USD 2 | Order 7 polling gain |
| KERNEL-PATH.md, then one GCP cell with the target change | desktop plus 6 hosts | 0 plus about USD 3 | Order 8 target path |
| GCP one 100k rung cell with `client_shards` 4-8 | 1 host plus owners | about USD 3 | Order 3 capacity |
| GCP one Q6 cell with 8 concurrent gets | 6 hosts | about USD 3 | Order 1 Q6 gain |
| GCP one two-sided userspace owner RPC at 1 KiB and 4 KiB | 2 hosts | about USD 1 | Order 9 userspace RPC |

diag1 executed the polling pair for Order 7, the Q6 concurrent-get cell for
Order 1, the 800,000 offered/8-shard cell for Order 3, the c16 P/D pair for
Order 2, and the floor plus stage-trace cells for Order 8. R1b then repeated the
polling pair (c1 only), the Q6 concurrent-get cell, the 8-shard capacity at 1
and 5 owners, the P/D pair at c36 with 5 owners, the Q5 batch cells, and the
floor and stage-trace cells two more times. Only Order 9 (the two-sided
userspace RPC) remains unmeasured. The trace rules out a target-side
kernel change (target ~1 us), not the userspace RPC: that RPC also replaces the
initiator path and must be judged by the initiator-side saving; run10's 21.96 us
busy-poll is unmeasured on this engine.

## 13. Not done, with reasons

| Item | Reason |
|---|---|
| No GCP cell, desktop cell or benchmark was run | the assignment is analysis; GCP creation is forbidden, and desktop benchmarks need the parent's approval |
| Q1 c8, Q3, Q4 | dropped by the option D budget decision; the c8 service point and the scale-out and equal-resource questions have no row |
| Q5 at 2 and 5 owners, Q2 put at 1 and 2 owners | Q5 is measured at 1 owner (c1, c16) and Q2 at 1 and 5 owners in R1b; the remaining owner points are absent |
| Distributed cache-off rows, native pack arm | not in the option D matrix |
| Q6 with concurrent gets | answered in diag1 and R1b: c8 gives 7.865 of 8 operations in flight (distributed) and 1.587 (native); only depth 4 exists, and no depth-1 cell was emitted |
| Cold-cache distributed reads | every read cell is page-cache hot at 2-5 owners (device reads 0.000) |
| `read_lanes` A/B | answered by campaign B: 8 lanes gave 7,651 against 7,928 calls/s and p50 1,026 against 980 us, so no gain; `io_queues` was already 4 in this campaign |
| c16 thread-CPU sample count | 6 one-second samples (5.06 s) against a 2.867 s measurement; the c1 read cell has 56-57 samples and the Q2 100k cell 67-68 |
| Per-thread percentages | each value is the sum over the same-named threads, averaged over the samples; it is not a single thread |
| Q5 counter denominators | 6,266 frame writes and 31,250 batches (5.2 batches per frame), each divided by its own sample count |
| NVMe-oF floor | measured in diag1: 4 KiB fio at QD 1/4/16, poll 0/4, one queue, target page-cache hot; R1b repeats the sweep twice (r1, r2) except the polled QD1 read point, which is 19.1% lower than r0; the multi-QP sweep (E2a) was not run |
| Owner-request histogram | it is the fallback-grant path only (6,080 of 1,000,000 reads at 1 owner), not a per-read RTT distribution |
| Q6 classification | the option D Q6 rows and the older windows' replay rows are `exploratory` (no reviewed peak in their planned admission); the 12 R1b tail2 replay rows are `completed` and memory `qualified` after PR #349 (code `9bb80ba0`) |
| The 19 us path share | split by the stage trace over three repetitions: target 1.03-1.12 us; the rest is initiator stack and fabric, not the target file backend |
| The 52 to 694 us frame-write jump | the flush threshold was checked and is not the cause; the cause is open |
| A two-sided userspace owner RPC | measured in run8 on an older engine (37.5 us at 1 KiB c1 memory against 42.1 kernel buffered); it did not reach the 7.3-8.1 us verbs floor, so the option D userspace-RDMA item is untested on this engine |
| Target completion context and workqueue hops | measured in diag1 and R1b: the target completes on a kworker in 1.03-1.12 us of a 21.0-21.5/17.0-17.1 us initiator interval; a kernel completion-context change can save under 1 us |
| `poll_queues` above 0 | measured in diag1 on six cell pairs; `lane_poll_unsupported_grants` 0 on all 12 diag-poll cells (6 poll4, 6 interrupt, meaningful for the 6 poll4); gains at c1, losses for `get_many` and at p99 c16. R1b repeats the c1 split with `live_poll_queues` 2 and 4 and polled writes off: read +25.9%, `get_many` -4.6%; the put pair and the c16 pair remain diag1-only |
