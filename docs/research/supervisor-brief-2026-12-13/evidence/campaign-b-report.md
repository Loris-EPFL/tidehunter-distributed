# GCP campaign B, window W4: report

Status 2026-12-11 05:00 CET, campaign closed. Hardware: `z4m-highmem-16` (16 vCPU, ~122 GB RAM, local SSD), us-central1-a, compact placement. Distributed = 1 coordinator + 5 owners over NVMe-oF RDMA (control over TCP with mutual TLS), P publication arm (parallel publication default), native acknowledgement tier (owner page cache). Native = single TideHunter on one host of the same type. Every number below was measured by us on this hardware; the paper's numbers are not used as a reference.

## Summary

- Closed-loop puts: native is 4.5–6.2× faster (paper client, 1 KiB, 12 threads) and 2.4–6.2× in W4-K. A distributed put costs 55–82 µs p50 (NVMe-oF RDMA write into the owner's leased extent, page-cache acknowledgement, ordered publication); a native put costs 4–10 µs. The about 200k puts/s seen at 36 callers is the closed loop's own limit (Little's law: 36 callers ÷ about 178 µs per call), not an engine ceiling: the desktop decomposition (`scratch/W4/profile-put/RESULTS.md`) found no saturated stage (no thread above 60 %) and a rate still rising from c16 to c36. Distributed capacity is therefore not measured yet; it needs an open-loop sweep. Exception: 64 KiB puts, where distributed is 2× faster (writes spread over 5 SSDs).
- Reads: skewed (θ2) reads are equal (both in memory, 3.9–4.9M/s at 1 KiB). Uniform 1 KiB reads: native 1.4–1.9× faster although its 150 GB exceed its RAM and distributed's values sit in owner memory (aggregate RAM 6×). The 50/50 reverse iterator is the one paper workload where distributed leads (1.8×).
- Scaling: owners 1 → 5 give 2.2× reads and 1.8× puts; `get_many` with 4 NVMe-oF I/O queues doubles throughput; parallel publication (P) gives 2.07× over D at c36.
- Same memory (K3: native page cache capped at 6 GiB): native leads only 1.3–2.2×.
- Sui relevance: Sui's unbounded tables (transactions, effects, events) are about 1 KB per value; 1 KiB is the decisive size, and the paper's closed-loop client measures distributed latency, not capacity.
- Defects found by the campaign and fixed before the final runs: guest worker death on a token timeout; 16 GiB owner memory default; client `max_dirty_keys` 16384 instead of the paper's 1024 (native OOM at 122 GB); the same bound missing on the distributed coordinator index; RDMA MR pool exhaustion; controller close deadline; native value cache 1024× too large.
- Defects fixed after the campaign (merged into `w4/e2a-measurement` at `663a2214`): (1) reopen replay now spills and flushes at the live dirty bound (cells × `max_dirty_keys`), native and coordinator; desktop: a 100M-entry reopen fell from 18.6 to 7.0 GiB where the bound applies, with recovery 2.2× slower (#279); (2) the caller outcome deadline now covers the transport's ownership of a frame, max(timeout, 2 × NVMe-oF I/O timeout + 1 s), so a slow owner gives slow writes, not a fatal case error (#277). Put latency decomposition (desktop, 64 B, 1 caller, 42.6 µs): NVMe-oF completion wait 48 %, encode and submit 15 %, reply and ack 13 %, admission to worker 12 %, validation 9 %; at 36 callers the extra time is queueing in admission, worker handoff and publication. Open instrumentation gap: the per-stage write profile records no samples on the kv-research route (the write timeline works).

Raw tables: `scratch/CampaignB/w4-k-cells.md` (distributed), `w4-k-twin-cells.md` (native, uncapped), `w4-k3-twin-cells.md` (native, 6 GiB page-cache cap), `w3-cells-labeled.md` (W3, older engine, D arm). Paper replica case checkpoints: `~/th/seal/seal-bf4e4f8b/launch-b-w4-paper-native-{A,B}/results/`, `~/th/seal/seal-73219897/launch-b-w4-paper-dist-K1/results/`; tables via `scratch/CampaignB/w4_tables.py`.

## 1. Single vs distributed TideHunter, kv-research (W4-K and native twins)

Closed loop, latency from raw rows (completed − scheduled). Distributed owners capped (data 4× owner cache) and coordinator capped; native uncapped with the dataset in page cache. These rows favour native.

Owner memory check: W4-K distributed owners ran with the 16 GiB `server_memory_mib` default (the defect that later failed the paper fill). Their stop proofs (72, seal 9a577802 cells) show a peak of at most 2.81 GiB, so that limit never bound a W4-K row.

| Cell | Native ops/s (p50 µs) | Distributed ops/s (p50 µs) | Native ÷ distributed |
|---|---|---|---|
| read 64 B c8 | 610,134 (5.9) | 98,248 (98.6) | 6.2× |
| read 128 B c8 | 645,711 (5.5) | 162,224 (38.1) | 4.0× |
| read 64 KiB c8 | 312,922 (16.9) | 131,097 (54.9) | 2.4× |
| put 64 B c8 | 443,333 (8.5) | 129,198 (55.4) | 3.4× |
| put 128 B c8 | 461,641 (8.4) | 129,599 (55.3) | 3.6× |
| put 64 KiB c8 | 19,135 (123; p99 10.7 ms) | 38,143 (155) | 0.5× (distributed 2× faster) |
| put 64 B c36 | 759,414 (12.1) | 202,708 (158) | 3.7× |
| put 1 KiB c36 | 584,668 (30.6) | 197,269 (167) | 3.0× |
| get_many 8×1 KiB c8 (calls/s) | 286,626 | 55,466 | 5.2× |
| get_many 64×4 KiB c8 (calls/s) | 42,322 | 7,928; 14,868 with `io_queues` 4 | 5.3× (2.8×) |

### Same-memory comparison (K3: read 1 KiB, 8 GiB dataset, native page cache capped at 6 GiB)

| Cell | Native ops/s (p50 µs) | Distributed ops/s (p50 µs) | Native ÷ distributed |
|---|---|---|---|
| c8 cold, cache off | 168,721 (8.6) | 85,600 (106) | 2.0× |
| c8 cold, cache on | 130,856 (73) | 94,809 (103) | 1.4× |
| c8 hot, cache off | 175,715 (7.9) | 98,530 (98) | 1.8× |
| c8 hot, cache on | 134,329 (73) | 102,044 (99) | 1.3× |
| c1 hot, cache off | 26,211 (5.9) | 11,814 (101) | 2.2× |
| c1 hot, cache on | 18,814 (68.7) | 12,051 (104) | 1.6× |

Native cache-on rows: the 1M-entry value cache (≈2.4 GiB) takes memory from the 6 GiB page cache, so cache-on is slower than cache-off on native.

## 2. Scaling

| Distributed, c16, 1 KiB | 1 owner | 5 owners | Gain |
|---|---|---|---|
| read | 143,827 (p50 108 µs) | 311,502 (p50 47 µs) | 2.2× |
| put | 102,233 (p50 148 µs) | 185,428 (p50 77 µs) | 1.8× |

| Distributed put 64 B | c8 | c36 | Gain |
|---|---|---|---|
| D arm | 101,240 | 97,932 | none (publisher actor saturated) |
| P arm | 131,157 | 202,708 | 1.55× |

P vs D at c36: 2.07× throughput, p99 470 µs vs 1,236 µs.

## 3. get_many and cache findings

- get_many 64×4 KiB is bound per NVMe-oF queue: `read_lanes` 8 gives no gain (7,651 vs 7,928 calls/s); `io_queues` 4 doubles throughput (14,868) and halves p50 (460 vs 980 µs).
- Coordinator read cache (1 GiB) adds 3–10% on uniform 1 KiB reads over 8 GiB (hit ratio ≈ 12%); the read path is round-trip bound.
- Native value cache defect found and fixed (commit 7c2f6468): TideHunter bounds the value LRU per cell (1024 cells), so the 1M budget was 1024× too large (34.6 GiB RssAnon). Earlier W1/W2 native cache-on rows used 1000 per cell (≈1.02M entries total).

## 4. Paper replica (W4-P)

Final design (natives seal bf4e4f8b, distributed seal 73219897): no memory cap on any host (paper owners get host RAM minus 8 GiB); 150 GB of keys and values per value size (1.2× the native host's 117 GiB); 12 client threads; one fill → 10 min cooldown → 13 workloads × 180 s. Distributed runs on 6 hosts (coordinator with the index, 5 owners with 30 GB of values each), so it has 6× the aggregate RAM of native: label every distributed row "same hosts, aggregate RAM 6×"; its reads are not larger-than-memory.

Labelled deviations from the paper's generator (`benchmarks/paper-benchmark/generator/src/main.rs`, `generate_main_benchmark`), equal on both backends unless stated:

| Item | Paper script | W4-P | Reason |
|---|---|---|---|
| Dataset | 1 TB, 256 GB RAM host | 150 GB, 117 GiB usable RAM | same data:RAM ratio class at our host size and budget |
| Client threads | 36 on 48 hardware threads | 12 on 16 vCPUs (36 × 16/48) | same oversubscription ratio |
| Fill per cell | every cell (size × skew × workload) refills from scratch, measures in the same process, deletes the DB | one fill per size; each workload is a new process that reopens the DB (`--reuse`) and replays the log since the last snapshot | 39 fills of 150 GB do not fit the budget |
| Cooldown | 600 s before every measurement | 600 s once after the fill, then 30 s between workloads | follows from the single fill |
| Measured window | 1800 s (paper text §6.1 says 10 min) | 180 s | budget |
| `max_maps` | 64 | 46 (scaled by RAM) | memory scale |
| `max_dirty_keys` | 1024 | 1024 | matched (native client and distributed coordinator index) |
| `num_flusher_threads` | 12 | 8 (client default) | not scaled; found after launch, left as is (same on both backends) |
| Snapshot cadence | 128 GiB default | 128 GiB | matched |
| Baselines | RocksDB, BlobDB | none; native vs distributed TideHunter | scope |

Effects to read with the rows: reopen time is outside the measured 180 s and is reported separately; index cells reload on demand after each reopen; later workloads run on a database that absorbed earlier write and 50/50 phases. Distributed reopens only the coordinator (it holds the index); owners keep running for the whole case.

### Results (all cases 0 failed; ops/s, closed loop, 12 threads)

Runs: native 64 B, 128 B, 1 KiB (seal bf4e4f8b, one z4m-highmem-16 host each); distributed 1 KiB (seal 73219897, coordinator + 5 owners). Distributed 64 B was held (budget, coordinator memory) and distributed 128 B was stopped 46 min into its fill by project decision (the closed-loop paper client under-measures distributed; 1 KiB is the Sui-relevant size). Its archive (`seal-73219897/orphans/bench-7281ac9e9ddf4bc5/`: start markers, owner telemetry starts, host-0 console to 02:26 UTC) holds no write counter: the fill rate trace lived on the deleted host's local SSD and is only checkpointed at case end, so no distributed 128 B row exists. Gap to fix in the harness: checkpoint the fill rate trace periodically, not only at case end.

| Workload | Native 64 B | Native 128 B | Native 1 KiB | Distributed 1 KiB | Native ÷ distributed, 1 KiB |
|---|---:|---:|---:|---:|---:|
| fill | 1,327,712 | 1,218,951 | 739,922 | 118,855 | 6.2× |
| write | 1,214,926 | 943,396 | 679,811 | 152,443 | 4.5× |
| read-get θ0 | 2,218 | 27,820 | 330,992 | 179,508 | 1.8× |
| read-get θ2 | 2,949,587 | 2,794,220 | 3,895,290 | 4,129,476 | 0.94× |
| read-exists θ0 | 5,500 | 2,215,704 | 3,446,661 | 2,535,896 | 1.4× |
| read-exists θ2 | 3,774,412 | 3,259,183 | 4,866,958 | 4,920,419 | 0.99× |
| read-lt θ0 | 1,945 | 22,626 | 356,330 | 186,982 | 1.9× |
| read-lt θ2 | 1,989 | 25,935 | 350,783 | 187,465 | 1.9× |
| mix50-get θ0 | 4,338 | 48,677 | 443,430 | 130,997 | 3.4× |
| mix50-get θ2 | 60,767 | 1,614,463 | 1,300,977 | 257,516 | 5.1× |
| mix50-exists θ0 | 10,429 | 44,652 | 1,207,844 | 272,081 | 4.4× |
| mix50-exists θ2 | 115,404 | 304,194 | 1,258,692 | 288,183 | 4.4× |
| mix50-lt θ0 | 3,592 | 5,479 | 58,657 | 108,361 | 0.54× |
| mix50-lt θ2 | 3,526 | 5,302 | 56,185 | 101,620 | 0.55× |

Distributed 1 KiB with the coordinator read cache off: read-get θ0 107,310, θ2 292,246.

Latency, 1 KiB, p50 / p99 µs (native vs distributed): fill 10 / 37 vs 82 / 190; write 10 / 46 vs 70 / 157; read-get θ0 4 / 93 vs 48 / 249; read-exists θ0 2 / 3 vs 3 / 5; mix50-get θ0 5 / 100 vs 68 / 298; mix50-lt θ0 12 / 2,030 vs 75 / 348. Full p50/p99/p99.9 per row: `scratch/CampaignB/w4_tables.py` on the case checkpoints.

Memory (peak client RSS): native fill 9.9–13.2 GiB at every size; native workloads 87.9 GiB (1 KiB), 94.5 GiB (128 B), 103.5 GiB (64 B). Distributed 1 KiB: coordinator 34.8 GiB; owners 91.5–105.6 GiB (page cache of their 30 GB of values; one owner at its 105.6 GiB limit, no stall).

### Reading

- Writes: native leads 4.5–6.2×. The paper client is closed loop (each thread waits for its put), so distributed rows show its put latency (70–82 µs p50: NVMe-oF RDMA write into the owner's leased extent, page-cache acknowledgement, ordered publication), not its capacity. Capacity comes from W4-K: about 200k puts/s from 16–36 callers upward, a single-coordinator ceiling.
- Skewed reads (θ2 get, exists): equal; both serve from memory.
- Uniform reads at 1 KiB: native leads 1.4–1.9× although its 150 GB exceed its RAM and distributed's values sit in owner memory (aggregate RAM 6×).
- 50/50 reverse iterator: the only rows where distributed leads (1.8×); native's p99 is 2 ms there.
- Value size on native: uniform reads fall from 331k (1 KiB, 141.5M entries) to 27.8k (128 B, 938M) and 2.2k (64 B, 1.56B): the index no longer fits the map cache (`max_maps` 46 GiB), so lookups go to disk.

### Methodology findings

1. Reopen replay memory (native engine and distributed coordinator). `large_table.rs` `apply_replay_buffer` rebuilds each cell as one dirty table from all replayed entries; `max_dirty_keys` is not applied during replay. With the 128 GiB snapshot cadence a reopen replays a large part of the fill: native workload peaks 87.9–103.5 GiB against 9.9–13.2 GiB during the fill. Desktop probe: a 300M-entry 64 B database filled at a 16 GiB peak; its reopen grew past 58 GB and the kernel OOM killer stopped it. Consequence for the rows: every native workload runs with most host RAM held by a dirty index that is flushed during the window. Consequence for the engine: recovery after a crash with a long log tail can exhaust memory; fix = flush during replay (recovery path, needs a crash-consistency review).
2. Warm-up inside the 180 s windows (rate in the first 30 s vs the last 30 s of activity): distributed 1 KiB 0.83–1.26 (steady); native 128 B uniform reads 0.14–0.24 (read-get θ0 8.4k → 45.6k, read-exists θ0 733k → 3.01M), so the native window means understate native steady state by up to about 1.6×. Native 50/50 θ2 mixes decline instead (mix50-exists θ2 726k → 103k at 128 B), consistent with flush pressure from finding 1.
3. Same-process check (desktop, 64 B, 300M entries, 16 GiB scope): fill then 60 s pause then 120 s mix50-exists θ2 in one process gave 245k ops/s, p99 1.16 ms; the reopen path could not be measured at that memory size (finding 1).

### Earlier runs

Earlier runs, not comparable with the final rows (36 threads, 16384 dirty keys, 16 GiB owners): native 128 B partial (fill 1.305M/s; read-get θ0 5.4k, θ2 4.86M; read-exists θ0 3.32M, θ2 5.37M; read-lt 4.5k; mix50-get θ0 10.8k, θ2 ≈ 340k then a 1.7 h insert stall); distributed 64 B partial fill (175k/s falling to 140k/s, stopped at 470M of 1.56B entries by a write deadline when owners hit 16 GiB).

Rehearsal-scale (in memory, small dataset) paper rows, not the paper's setup: native read-get 5.26M/s, write 1.19M/s, fill 925k/s; distributed 36-caller fill 221k/s (64 B), 209k/s (1 KiB).

## 5. Spend

Final estimate USD ≈ 1084 ± 5 (47.18 host-hours since 19:50 UTC on 2026-12-10 × USD 3.287 × 1.25 for disks and storage, plus USD 890 before; the billing console is authoritative and lags). Cap USD 1200, watch stop USD 1190, never reached. Campaign B resources at close: no `bench-*` instances, disks or placement policies; lease registry empty. Left untouched (not campaign B): `fi-f17-d5/d6/k1/k2/k4/k5` running with 250 GiB disks, `skiplist-experiments` (terminated), image `bench-img-3012611b9ce24218-image`.
