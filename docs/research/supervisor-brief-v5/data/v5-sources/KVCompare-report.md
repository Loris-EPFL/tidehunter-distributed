# KVCompare: distributed TideHunter vs. distributed KV stores and LLM KV-cache stores

Research note, 2026-12-07. Read-only investigation; no code changed. "Our" numbers are the LOCAL-DESKTOP measured figures from the assignment context (loopback NVMe-oF TCP, Ryzen 7945HX3D, consumer NVMe behind loop-on-btrfs, coordinator value cache OFF, 5 storage owners). **Provenance caveat:** a repo-wide search (2026-12-07) found no results file containing these exact desktop figures; the nearest archived corroboration is `checkpoint-work/research/WRITE-ENGINE-AB-2026-11-16.md:35` (5-owner shape, 236.8k reads/s at p50 38 µs — same latency class, but a GCP z4m fleet, not this desktop) and the run tables in `scratch/A1Q1Diag/export/docs/distributed/PERFORMANCE_PLAN_2026-11-10-APPENDIX.md`. Treat the desktop figures below as session-context numbers, unverified against an on-disk artifact. Every external number carries its published conditions; conditions that differ from ours are flagged.

---

## 1. Required sources

### 1.1 BaM — arXiv 2203.04910 (read in full via arXiv MCP)

Z. Qureshi et al., "GPU-Initiated On-Demand High-Throughput Storage Access in the BaM System Architecture", ASPLOS 2023. https://arxiv.org/abs/2203.04910

- **Purpose:** let GPU threads issue fine-grained (512 B–4 KiB cache-line) reads/writes directly to local NVMe SSDs, removing CPU orchestration, CPU-GPU sync, and I/O amplification from data-analytics/graph workloads.
- **Architecture / data path:** NVMe SQ/CQ and I/O buffers allocated in GPU memory; SSD doorbell BAR mapped into CUDA address space (GPUDirect RDMA pin + GPUDirect Async `cudaHostRegister`); custom Linux char-device driver per SSD. Per-thread queue ownership with a mark-bit CQE protocol and per-CQE locks. A GPU-resident software cache (clock eviction, refcount pinning, warp-level coalescing via `__match_any_sync`) absorbs redundant accesses; `bam::array<T>` abstraction.
- **Metadata path:** application-supplied mapping from abstract array to SSD block ranges; no distributed metadata.
- **Transport:** local PCIe only (no fabrics, no network).
- **Durability:** none discussed; it is a data-path accelerator, not a storage service.
- **Published performance (conditions: Supermicro AS-4124GS-TNR, 2x EPYC 7702, 1 TB DDR4-3200, 1x A100-80GB PCIe, 4x Intel Optane P5800X, QD 1024, 128 queue-pairs/SSD):**
  - 512 B random reads: 45.8M IOPS across 10 Optane SSDs (22.9 GB/s, ~90% of PCIe Gen4 x16 peak); linear scaling with SSD count; 16K–64K GPU threads per SSD to reach peak.
  - 512 B cache-line miss handling: 17 MIOPS on 4 Optane SSDs = 85% of the 4-drive peak (ActivePointers comparison, §Evaluation "Comparison With GDS and ActivePointers"); vs ActivePointers+GPUfs 823 KIOPs (20.7x); hot-cache bandwidth 430 GB/s (11.2x ActivePointers). The 45.8M-IOPS figure is a different config: 10 Optane SSDs, 512 B random reads/writes, QD 1024 (§"BaM Raw Throughput").
  - vs NVIDIA GDS: GDS reaches only 23.6% of PCIe bandwidth at 4 KiB and needs 32 KiB granularity to saturate; BaM saturates (~25 GB/s on 4 SSDs) at 4 KiB.
  - End-to-end: BFS 1.0x and CC 1.49x faster than a DRAM-resident target system; 5.3x over CPU-initiated storage access for analytics; up to 21.7x hardware cost reduction vs host-memory access.
- **Relevance to us:** the strongest published evidence that (a) GPU-initiated NVMe removes the CPU/I-O-stack floor that our TCP NVMe-oF path pays, and (b) batching + fine-grain cache coalescing is what converts device latency into throughput. It is single-node and PCIe-local; it says nothing about fabrics.

### 1.2 MFlashKV — MiniMax (repo + PDF, read in full)

Repo: https://github.com/MiniMax-AI/MFlashKV (MIT, C++17). Paper: https://github.com/MiniMax-AI/MFlashKV/blob/main/docs/MFlashKV-MiniMax.pdf ("MFlashKV: LLM Model and Storage Infrastructure Co-Design for High-Performance Sparse Attention Serving", 2026). Design docs: DESIGN.md, API_IOLINK.md; target code under `target/`; CUDA/Ascend initiators under `src/`.

- **Purpose:** serve sparse-attention LLM decode (MiniMax-M4, 3T-class, 68 layers) with the full KV history on a **disaggregated NVMe SSD pool**, at HBM-level speed, with no host-DRAM KV tier.
- **Storage path:** KV laid out as FP8 shared-KV blocks: one 16-token block = 16 x 256 B = exactly one page-aligned 4 KiB SSD read; blocks striped in 4 KiB units across 32 SSDs on 4 nodes. Index (FP4 Softmax-Pool-compressed keys) stays in HBM; a trained 2-layer lookahead indexer publishes each layer's exact read set ~1.5 layers early, opening a compute window for fetches.
- **I/O stack / NVMe-RDMA use:** a Linux kernel module (`mflashkv_target.ko`) takes exclusive control of the SSD controller and exports SQ/CQ, 4 KiB staging slots, and the two 4-byte doorbell registers as five RDMA regions. The serving GPU drives remote NVMe queues directly with **one-sided RDMA writes only**: issue kernel writes 64 B NVMe commands to the remote SQ tail + fenced SQ-tail doorbell write (doorbell lands as a PCIe peer-to-peer MMIO write); SSD executes reads autonomously; finish kernel later fetches CQEs and chains fenced RDMA reads of staging pages into reserved HBM slots. No remote CPU on the data path at either endpoint; no resident GPU polling between issue and finish. Writes reuse the same protocol on low-priority queues with FUA. CUDA backend: RoCEv2 RC QP per link driven from a GPU warp via DOCA GPUNetIO; Ascend backend: UDMA to a same-host CPU URMA endpoint. Queue depths up to 2048; exclusive per-GPU queue pairs; batch = one doorbell ring per queue per wave.
- **Caching:** one exact-LRU HBM pool per GPU shared across all layers and requests (global pooling beats per-request/per-layer partitions: worst-layer hit rate 85.2% -> 89.3%); warmed from prefill's last-512-token Top-k selection unions via GPU-to-GPU RDMA (step-1 hit rate 49% -> 84%). Steady-state deduplicated miss rate 0.9–2.3%.
- **Consistency/durability:** reads are validated by NVMe CQE + fenced-read ordering before exposure to attention. Writes are issued with FUA and complete only on a valid NVMe completion, but the system is an inference cache tier: sessions can be recomputed; there is no replication, no crash-recovery protocol, no index durability story. Durability is *not* the guarantee; availability of the selected block is.
- **Published performance (conditions: 3 prefill + 1 decode instance, 16-way DP attention + EP MoE, 32 low-latency NVMe SSDs across 4 nodes over RoCEv2, QD 1024 with round-robin arbitration, 429 DeepSWE sessions replayed, mean prompt 114.4K tokens):**
  - 4 KiB read latency table (p50/p99; paper Table 1, §3 Motivation): local fio QD1 32.3/37.1 µs; **remote single read 65.6/82.4 µs**; remote batch of 64 reads 137.0/155.7 µs; remote serial completion of 16 reads 802.1/825.6 µs. The 2.14 µs/block amortization is stated in §8.5 ("For 64 reads, this corresponds to an amortized time of 2.14 µs per block, compared with 65.6 µs for a single read").
  - GPU-driven 4 KiB random reads: 28.2 MIOPS with one job per SSD at QD 128, scaling near-linearly with SSD count; CPU-driven fio with interrupt coalescing: 6.7 MIOPS at 1 job/SSD, saturating at 20.6 MIOPS with 4 jobs/SSD but consuming 42.4 equivalent cores.
  - Split issue/finish: submission 16.22 µs, finish 91.52 µs back-to-back or 43.01 µs after a 500 µs compute delay; chained submission cuts submit 55.26 -> 16.22 µs (3.4x) and whole-batch latency 151.39 -> 110.11 µs (27%); deferring finish saves 2.8–5.6% of decode-step time.
  - Scaling: 8 SSDs x 64 reads = 6.1x single-drive throughput (76% of linear); aggregate bandwidth 7.92x from 1->8 SSDs (99% of linear); 1->32 GPU/SSD pairs across nodes: P50/P99 batch service latency +6.6%/+4.4%, 5.22M calls, zero errors, none >5 ms.
  - End-to-end: 47.6–53.8K output tokens/s (vs 38.8K all-HBM, 38.6K HiCache), median TPOT 17.1 ms; 1.5–1.8x Janus throughput at 48–52% lower median TPOT; read stall 0.2–1.7% of decode time; SSD reads 5.9–205.9 MB per rank per step.
- **Repo observations (from README/DESIGN/API_IOLINK and `target/` layout):** the target is a raw-controller takeover (filesystems must be unmounted; writes overwrite 4 KiB blocks from block 0 of namespace 1 — the repo is explicitly a bench/demo-grade data path, not a storage service). No WAL, no GC, no replication, no key addressing at all: addressing is block numbers relative to a per-link `first_block`. Benchmark code is the CUDA/Ascend read/write examples plus `target/nvme_qos.h` (QoS on the target side).

### 1.3 NVMe KV Command Set

- NVM Express blog: https://nvmexpress.org/nvme-key-value-command-set-provides-the-key-to-storage-efficiency/ (ratified June 2020, part of NVMe 2.0 family; Samsung author).
- Spec, read directly: NVM Express Key Value Command Set Specification, Revision 1.4, ratified 2026-07-31. https://nvmexpress.org/wp-content/uploads/NVM-Express-Key-Value-Command-Set-Specification-Revision-1.4-Ratified-2026.07.31.pdf
- What it offloads: key-to-physical mapping moves from host translation tables into the device; host sends a key + variable-length value with one command instead of managing LBA extents; deletion returns contiguous physical space without TRIM-style deallocation. Commands: Store, Retrieve, Delete, Exist, List (spec §2.1.6).
- **Limits (spec Rev 1.4, verified in text):** maximum KV key size **16 bytes** (commands with longer keys abort with Invalid Field in Command). Value size is device-reported: KV Value Max Length (KVVML) in the KV Format Identify data structure; keys/values of 0 bytes allowed; the spec sets no universal value cap. All Store/Delete commands are atomic per key-value pair; **no ordering guarantee between a Store and a Retrieve of the same key** (host must enforce); no Fused Operations. Relative-performance field is characterized at QD 32 with 4 KiB value reads.
- **Latency claims:** the NVMe blog and SNIA material claim more transactions/s and less host computation; no standardized latency numbers. (SNIA Key Value Storage API v1.1: https://www.snia.org/sites/default/files/technical_work/KVSAPI/Key%20Value%20Storage%20API%20v1.1.pdf)
- **Device availability:** no commercial KV SSD exists. Samsung demonstrated the first KV-SSD prototype in 2019 (https://news.samsung.com/us/samsung-successfully-develops-industrys-first-key-value-ssd-prototype-meets-new-open-standard/) and never productized it; TechTarget (2024) confirms "haven't introduced it as a product yet" (https://www.techtarget.com/searchstorage/feature/NVMe-key-value-storage-vs-block-and-object-storage). Research systems (Dotori, VLDB 2023, https://www.vldb.org/pvldb/vol16/p1560-duffy.pdf) ran on emulated/research KV hardware.
- **NVMe-oF KV status:** SPDK v26.09 (2026-09-24) added NVMe-oF target support for exposing KV namespaces backed by KV-capable bdevs, including a new in-memory `kvmalloc` KV bdev for testing without KV hardware (https://spdk.io/release/2026/09/24/v26.09_release); the full stack (kvmalloc bdev, NVMe-oF KV namespaces, `spdk_nvme_perf` KV mode) has been carried on SPDK Gerrit change 28307 (https://review.spdk.io/c/spdk/spdk/+/28307). The Linux kernel has no KV command-set support — verified against upstream torvalds/linux master on 2026-12-07: `include/linux/nvme.h` defines only `NVME_CSI_NVM = 0` and `NVME_CSI_ZNS = 2` (lines 580–581), and `drivers/nvme/host/core.c` contains zero `CSI_KV`/`kv_cmd` references. Kernel access to a KV namespace would be `/dev/ngXnY` passthrough via `io_uring_cmd` (the path xNVMe and the KVTide harness use). GCP offers no KV-capable devices.
- **Feasibility verdict for TideHunter: not adoptable today.** See §5.4.

### 1.4 Magnitude — https://github.com/magnitudedev/magnitude

- **What it is:** an open-source (Apache-2.0, Rust) single-machine inference engine that spreads sparse-MoE models across GPU VRAM / RAM / NVMe SSD, with per-chip tuned kernels and speculative decoding. 10.6K stars. Not a distributed KV store; no networked data path, no replication.
- **KV/cache part:** KV memory is VRAM/RAM-resident with a shared prefix cache for concurrent agents; the engine "dynamically shrinks KV memory when sessions go idle" under OS pressure (memory ledger with pressure events, `inference/engine/executor/src/memory/ledger/`). I found no KV-to-SSD spill path: greps for KV offload/spill to disk return nothing outside weight streaming. The SSD tier carries **model weights only**, streamed read-only with direct uncached reads and predicted prefetch of upcoming experts.
- **Relevance:** low as a system comparator. Two transferable ideas only: (1) prediction-driven prefetch of the next tier's data ahead of demand (expert prefetch ≈ KV prefetch windows), (2) direct uncached SSD reads instead of OS swap for read-only streaming. Both are single-node; nothing to compare performance-wise against our distributed numbers.

---

## 2. Literature baselines (qmd corpus `tidehunter-papers` + primary sources)

Conditions quoted exactly; none of these ran on our hardware.

| System | Venue/year | Class | Published result + conditions | Source |
|---|---|---|---|---|
| **FaRM** | NSDI'14 | RDMA in-memory KV + transactions | 146M lookups/s at 35 µs latency, YCSB uniform, 20 servers, 40 Gbps RoCE (ConnectX-3), 128 GB RAM each; >100M lookups/s at 51 µs under Zipf skew; one-sided RDMA reads + collocated transactions; values in DRAM, SSD only for logging | papers/parsed/FaRM-2014.md |
| **HERD** | NSDI'14 | RDMA in-memory KV | 26 Mops/s at ~5 µs average latency, single server, values ≤60 B for the >2x claim (max item 1 KB), ConnectX-3 56 Gbps IB (Apt cluster); WRITE-based request + SEND response, single RTT, server CPU polls memory | papers/parsed/HERD-2014.md |
| **Pilaf** | NSDI'13 | RDMA in-memory KV | 1.3M ops/s on **one CPU core** (90% gets/10% puts), 20 Gbps IB, AMD Opteron 6272; RDMA RTT ~3 µs; 2.45M 16-B RDMA reads/s per server core; self-verifying cuckoo hash + CRC64; log-structured put path | papers/parsed/Pilaf-2013.md |
| **MICA** | SOSP'14 | in-memory KV, kernel bypass | 65.6–76.9 Mops/s on a single multi-core machine, small items (circular logs + lossy hash indexes), NIC-level core steering; not network-distributed | papers/parsed/MICA-2014.md |
| **KVell** | SOSP'19 | single-node NVMe KV (index-only, no relocation) | 420K req/s YCSB-A (50/50 r/w, 1 KB items) on 1x Intel Optane 905P = 98% of device peak IOPS; 2.2–2.7x competitors on read-heavy YCSB; max latency 3.9 ms vs 9 s+ for LSM/B-tree competitors; batch 64 -> 158 µs avg, batch 32 -> 76 µs avg; B-tree index 19 B/item in RAM | papers/parsed/KVell-2019.md |
| **ReFlex** | FAST'17 | remote NVMe flash over TCP | 850K IOPS per core over commodity 10 GbE TCP/IP; +21 µs unloaded latency vs local NVMe; QD/batching per dedicated core; token-bucket QoS with calibrated read/write cost model (writes cost 10–20x reads) | papers/parsed/ReFlex-2017.md |
| **SMART** | ATC'23 | disaggregated-memory range index | ART radix index on 100 Gbps RNIC pool: ~45 Mops/s (RNIC IOPS bound) vs Sherman B+tree 4.17 Mops/s (32x read amplification); 8 compute nodes + 1 memory node, ConnectX-6, 32-B keys / 64-B values, YCSB 60M entries | papers/parsed/SMART-2023.md |
| **Garnet** | 2026 (MSR) | cache-store with tiered durable storage | 47 Mops/s single node; 256M keys (12-B key/100-B value) checkpoint in 1.06 s at 32.5 GB/s (8 NVMe, io_uring, 8 completion threads); ≥20x Valkey throughput, 3x lower P99; **tiered storage device with configurable commit depth: ack at fast tier (SSD ~100 µs), slow tier (cloud ~5 ms) flushes in background** — same shape as our native vs synchronous tiers | papers/parsed/Garnet-2026.md |
| **SpanDB** | FAST'21 | RocksDB on fast/slow NVMe | up to 8.8x RocksDB throughput, 9.5–58.3% latency cut; SPDK WAL: 7–8 µs single-thread write latency, peak with 3 concurrent loggers x 3 requests; ext4 adds 4–12.4x latency vs SPDK on small writes | papers/parsed/SpanDB-2021.md |
| **ntprof (NVMe/TCP)** | 2025 | NVMe-oF TCP profiler | 4 KiB random read over NVMe/TCP: at iodepth 1->32 the network-queue stages grow 14.3 -> 127.0 µs (92.2% of total latency at QD32); throughput saturates ~285 MB/s past iodepth 16 while latency rises 238.7 -> 431.0 µs; too few TCP connections is the dominant bottleneck at scale | papers/parsed/ntprof-NVMe-over-TCP-2025.md |
| **Mooncake** | FAST'25 | LLM KVCache-centric disaggregated serving | up to +525% throughput vs vLLM baselines in simulated long-context scenarios under SLO adherence; +75% more requests handled in production (Kimi); Transfer Engine over RDMA pools GPU/DRAM/SSD KV across nodes; ~50% of tokens' KVCache reusable in real workloads; early-rejection under overload | https://www.usenix.org/conference/fast25/presentation/qin ; https://arxiv.org/abs/2407.00079 |
| **LMCache** | arXiv 2510.09665 | LLM KV-cache layer | open-source KV cache extraction/sharing layer for vLLM/SGLang; moves KV out of GPU memory for cross-query reuse; no distributed-storage performance claims comparable to ours | https://arxiv.org/abs/2510.09665 |

Also in corpus and relevant as design references (not tabulated): RAMCloud (6 µs-class DRAM RPC), eRPC, TeRM, R2P2, Distributed-Tidehunter design note.

---

## 3. Comparison table vs our measured numbers

Our conditions: LOCAL-DESKTOP, one host, loopback NVMe-oF **TCP**, Ryzen 7945HX3D, consumer NVMe behind loop-on-btrfs, aligned CPU placement, 5 owners, coordinator value cache OFF.

### 3.1 Floors (our machine)

| Metric | Our value |
|---|---|
| TCP RTT, 64 B, p50 | 9.8 µs |
| NVMe-oF 4 KiB read, owner page-cache hit, p50 | 15.4 µs |
| NVMe-oF 4 KiB write QD1 (interrupt-driven), p50 | 18.8 µs |
| Device 4 KiB O_DIRECT read | 58 µs |
| Device 4 KiB O_DSYNC write | 770–830 µs |

### 3.2 Engine results vs published systems

| System | Workload | Result | Conditions | Comparable to us? |
|---|---|---|---|---|
| **Ours: native 64 B write** | distributed WAL frames | 1 caller p50 39–40 µs (~20K ops/s); 16 callers p50 ~144 µs (~75K ops/s across 5 owners) | loopback NVMe-oF TCP, consumer NVMe, native tier (ack at owner page cache, background sync) | baseline row |
| **Ours: owner-served read** | 64 B–value reads from owners | p50 34–39 µs at 16 callers; p99 1.6–2 ms | same | baseline row |
| **Ours: exists** | index-only probe | 1.27M ops/s | same host, coordinator-resident index | no network/device in path; not comparable to remote KV |
| **Ours: 150 GB dataset (2.29M x 64 KiB)** | fill + read | fill 5.15K writes/s (~330 MB/s); reads 0.96–0.98 of single-host, ~3K gets/s at p50 ~10.8 ms | disk-bound on consumer NVMe behind btrfs loop | baseline row |
| **Ours: synchronous tier** | 64 B, FUA per frame | c16 p50 1.6–2.5 ms | flush-bound on consumer disk | baseline row |
| **Ours: Sui catch-up** | checkpoint replay | 36–39 checkpoints/s vs single-host 38–41 | real Sui checkpoints | baseline row |
| FaRM | YCSB uniform lookups, small values | 146M ops/s @ 35 µs | 20 nodes, 40 Gbps RoCE, **in-DRAM**, RDMA | NOT comparable: DRAM-resident, RDMA, 20 machines; we are NVMe-backed over TCP on one host. Read as the RDMA small-value ceiling |
| HERD | GET/PUT ≤1 KB | 26 Mops/s @ ~5 µs avg | 1 server, 56 Gbps IB, in-DRAM | NOT comparable (DRAM, IB, single server). Read as: single-RTT WRITE+SEND beats multi-RTT RDMA-read designs for small values by >2x |
| Pilaf | 90% gets | 1.3M ops/s on 1 core | 20 Gbps IB, in-DRAM, RDMA reads | NOT comparable (DRAM). Read as: one-sided RDMA read RTT ~3 µs is the floor our GCP RDMA tier should approach |
| MICA | mixed r/w, small items | 65.6–76.9 Mops/s | single machine, kernel bypass, in-DRAM | NOT comparable (DRAM, single node) |
| KVell | YCSB-A 1 KB items | 420K req/s, max lat 3.9 ms | 1 node, 1x Optane 905P, local NVMe, **index-only/no-relocation design like ours** | Partially: same design philosophy, local device, no network. Our distributed read path (34–39 µs p50 for small values) beats KVell's per-op latency class because KVell is device-throughput-bound, not latency-bound |
| ReFlex | remote 4 KiB flash I/O | 850K IOPS/core, +21 µs vs local | 10 GbE **TCP**, polling dataplane, dedicated core per NVMe QP | CLOSEST transport comparator: ReFlex adds ~21 µs over local NVMe on TCP with a polling userspace dataplane. Our NVMe-oF floor is 15.4 µs (page-cache hit) / 58 µs (device) — same order. ReFlex's QoS cost model is directly applicable to our owner read-tail problem (p99 1.6–2 ms under mixed load) |
| SMART | point lookups, 32-B keys | ~45 Mops/s | disaggregated memory, 100 Gbps RDMA | NOT comparable (DRAM pool). Read as: radix/index design matters only when ranges are needed; hash point lookups are RNIC-IOPS-bound |
| Garnet | GET/SET, 100-B values | 47 Mops/s; checkpoint 32.5 GB/s | single node, io_uring, TCP/eRPC, tiered durable storage | Partially: its tiered commit-depth design validates our two durability tiers; its throughput class is single-node DRAM+NVMe, not distributed |
| Mooncake | LLM serving, long context | +525% throughput (simulated, SLO-bound); +75% requests (production) | multi-node GPU cluster, RDMA Transfer Engine, DRAM/SSD KV pool | NOT a storage microbenchmark; comparable only at the workload level (our Sui catch-up vs their serving SLOs) |
| MFlashKV | sparse-attention KV fetch | remote 4 KiB read p50 65.6 µs single / 137 µs per 64-batch (2.14 µs/block); 28.2 MIOPS GPU-driven local | 4 nodes, 32 SSDs, RoCEv2, QD 1024, GPU-initiated | NOT comparable end-to-end (GPU decode). **Transport-comparable:** their remote single-read p50 65.6 µs vs our NVMe-oF read p50 34–39 µs — our TCP loopback path is already at or below their remote RDMA single-read latency, but they amortize to 2.14 µs/block with batching that we do not do |
| BaM | GPU-initiated local NVMe | 17 MIOPS 512 B miss handling, 4 Optane SSDs, QD 1024/128 qp (85% of 4-drive peak); 45.8M IOPS 512 B random reads, 10 Optane SSDs | single node, PCIe-local, A100-80GB, EPYC 7702 | NOT comparable (local PCIe, GPU threads). Read as the zero-CPU-orchestration ceiling for device I/O |

### 3.3 Normalized views

**(a) Latency above the network/device floor** (our machine):

| Path | p50 | Floor on same machine | Overhead above floor |
|---|---|---|---|
| Our owner read (small value, 16 callers) | 34–39 µs | 15.4 µs (NVMe-oF page-cache read) | **~19–24 µs** engine overhead (index lookup, framing, queueing at 16 callers) |
| Our native 64 B write (1 caller) | 39–40 µs | 18.8 µs (NVMe-oF write QD1) | **~20 µs** |
| MFlashKV remote single 4 KiB read | 65.6 µs | 32.3 µs (local QD1) | ~33 µs network+target overhead (RoCEv2, 4 nodes) |
| MFlashKV remote 64-batch | 137.0 µs | — | **2.14 µs/block amortized** |
| ReFlex remote 4 KiB (10 GbE TCP) | local+21 µs | local NVMe 20–100 µs | +21 µs |
| ntprof NVMe/TCP at QD32 | +113 µs queue growth over QD1 stages | — | TCP queueing dominates at depth; our p99 1.6–2 ms is consistent with this |

**(b) Ops per core / per node:** Pilaf 1.3M ops/s/core and HERD 26M ops/s/server are DRAM+RDMA ceilings; our 75K ops/s writes and ~3K–20K ops/s read/write classes are NVMe-backed + TCP + single consumer device. The fair internal normalization: our per-owner device work is 5.15K x 64 KiB fills (~330 MB/s) and ~3K 64-KiB gets/s (~190 MB/s effective at p50 10.8 ms — latency/queueing-bound, not bandwidth-bound, on the loop-on-btrfs device). KVell shows what one Optane + index-only design reaches: 420K 1-KB ops/s. The gap is device class (consumer btrfs-loop vs Optane) and network class (TCP vs none), not architecture.

**(c) Throughput per NVMe:** BaM 45.8M IOPS/10 SSDs (512 B, GPU-initiated) and MFlashKV 28.2 MIOPS/SSD-class GPU-driven 4 KiB reads are the GPU-initiated ceiling; CPU-driven fio tops at ~20.6 MIOPS but burns 42 cores (MFlashKV Fig. 3). Our CPU-driven TCP path at 16 callers reaches ~75K ops/s of 64-B frames — three orders below, explained by: consumer device (58 µs O_DIRECT read floor vs Optane's ~10 µs), interrupt-driven NVMe-oF TCP completions (18.8 µs write floor), and btrfs loop stacking.

**(d) Large-value bandwidth:** MFlashKV serves 5.9–205.9 MB per rank per step from 32 SSDs at 99% linear scaling; HiCache-style DRAM restore moves ~3.1 GB/s per rank (Mooncake eval context). Our 150-GB dataset reads run ~190 MB/s effective because each get is a latency-bound 64-KiB NVMe-oF read at low effective QD on a consumer device; single-host comparison (0.96–0.98x) shows distribution itself is not the limit — the device+transport is.

**Non-comparability flags:** every DRAM-resident RDMA number (FaRM/HERD/Pilaf/MICA/SMART) is a different medium (no device in the path); BaM/MFlashKV GPU numbers assume GPU-initiated I/O and co-designed models; Mooncake/LMCache numbers are serving-level SLO metrics, not store microbenchmarks; our numbers are one host with a loop-backed consumer device. Only ReFlex (TCP remote flash) and MFlashKV's transport table (remote 4 KiB read latency) are condition-adjacent to us.

---

## 4. LLM KV-cache workload fit

### 4.1 Workload shape

- **Value sizes:** per-token KV = 2 x layers x kv_heads x head_dim x dtype_bytes. Llama-70B-class GQA FP16: ~320 KiB/token -> a 16-token block is ~5 MiB; DeepSeek MLA: ~70 KiB/token -> ~1.1 MiB per 16-token block; MFlashKV's co-designed model: 16-token block = 4 KiB exactly. Chunked-prefill transfers (Mooncake/LMCache) move tens of MB per chunk. So the storage-relevant range is **4 KiB (co-designed) to ~5 MiB (general models), with transfer chunks of 1–64 MiB**.
- **Access pattern:** write-once (at prefill/decode completion), read-many (every subsequent step that selects the block), prefix reuse across requests and turns, TTL/eviction when sessions end or memory pressure hits (Magnitude shrinks KV on idle; MFlashKV uses exact-LRU with generation-counter invalidation). **Durability is not required** — a lost block is recomputed by re-prefill. What is required: high hit rate, bounded miss latency inside a compute window, and bandwidth that scales with batch size.
- **Latency/bandwidth budgets:** decode steps are 10–100 ms; MFlashKV hides KV fetches in a 1.5-layer window (~0.5–1 ms per offloaded layer) and tolerates 0.2–1.7% read stall. Per-fetch requirement demonstrated: a batch of 64 scattered 4-KiB remote reads completing in 137 µs (2.14 µs/block) — single-read latency (65.6 µs) is unaffordable serially (16 serial reads = 802 µs > one decode layer). Bandwidth: 5.9 MB/rank/step at small batch up to 206 MB/rank/step at 128 requests/rank, i.e. ~GB/s per GPU from the storage tier at scale.

### 4.2 How TideHunter's design fits

**Fits well:**
- WAL-as-value-store with no relocation is exactly the write-once/append pattern of KV blocks; frames are already contiguous appends, and the index maps key -> (owner, WAL position) with O(1) lookup — no compaction/relocation tax like LSM stores (KVell's "no maintenance" principle is the same insight).
- Owner-served NVMe-oF reads give a distributed read path with per-value locality; our small-value read p50 (34–39 µs) is already below MFlashKV's remote single-read p50 (65.6 µs) despite TCP.
- The two durability tiers map cleanly: the **native tier (ack at page cache, background sync)** is the right base for a non-durable KV-cache tier — a KV-cache tier would simply skip even the background sync for expired data, or use a shorter commit depth (Garnet's configurable-commit-depth tiered device is the published precedent).
- Sui-checkpoint experience proves multi-value batch replay across owners works end-to-end.

**Does not fit as-is:**
- **No eviction/GC for TTL'd data.** Our WAL is append-only until checkpoint horizon; a KV-cache tier needs O(1) per-session invalidation. MFlashKV's generation counter (free history -> increment generation -> all its blocks age out at the cold end, O(1)) is the published mechanism.
- **Read path is per-value, not batch-scattered.** Our reads at 16 callers show p99 1.6–2 ms (ntprof confirms TCP NVMe queueing dominates at depth). A KV-cache fetch is a *batch* of scattered blocks that must complete within a compute window; MFlashKV shows batching converts 65.6 µs single reads into 2.14 µs/block amortized. We need grouped submission per owner with one queue-ring per batch (their issue kernel: one doorbell per queue per wave).
- **No zero-copy/GPU path.** Values land in owner page cache then copy through NVMe-oF/TCP into coordinator memory. A GPU-resident KV tier needs GPUDirect RDMA (BaM/MFlashKV style) — impossible on TCP, RDMA-only.
- **Value-size mismatch at the small end is fine, at the large end needs QD.** Our 64-KiB gets run ~3K/s at p50 10.8 ms (latency/queueing-bound). KV blocks of 1–5 MiB need either high QD per owner or striping across owners (MFlashKV stripes in 4-KiB units across 32 SSDs; 8-SSD fan-out reached 76% linear, 32-pair scaling held P99 within 4.4%).
- **Durability overhead is wasted work.** The synchronous tier (FUA per frame, 1.6–2.5 ms p50 on consumer disk) has no place in a KV-cache tier; even the native tier's background sync could be dropped for evictable data.

### 4.3 What a "kv-cache tier" would need

1. Non-durable write mode: append frame, ack at owner page cache (or DRAM), no FUA, no sync wait; optionally no background sync for TTL'd classes.
2. Fixed page-aligned value layout (4-KiB multiples) so index entries are offset arithmetic, and every miss is one device read (MFlashKV §5.4: sub-page entries waste up to 93.8% of bytes).
3. O(1) session/history eviction via generation counters + cold-end LRU aging (MFlashKV §6.2).
4. Batched scattered reads grouped per owner, one doorbell/queue-ring per batch, deferred completion collection (issue-early/finish-late; MFlashKV §7.2).
5. Zero-copy delivery for GPU consumers: GPUDirect RDMA registration of destination buffers; RDMA-only (GCP), TCP fallback with registered/pinned buffers.
6. Read-path QoS at owners: ReFlex-style calibrated cost model + token bucket so write interference cannot blow the read tail (our p99 1.6–2 ms is the symptom this addresses).
7. Prefix-dedup awareness at the coordinator index (shared prefixes = shared frames), which our position-based index already supports naturally if keys are content-hashed.

---

## 5. Ranked ideas we could adopt

Ranked by (expected effect x confidence) / cost. "TCP" = works on our current loopback/desktop TCP transport; "RDMA (GCP)" = requires RDMA.

### 5.1 Batched scattered reads with one ring per batch (MFlashKV §7.1–7.2) — HIGHEST
- **Mechanism:** group misses by destination owner; submit a whole batch through one queue with a single doorbell ring; defer completion collection until the data is needed; chained/fenced ordering so visibility is validated before use.
- **Where:** read path (coordinator replay + owner-served gets). Also directly helps Sui checkpoint replay, where many values per checkpoint are read together.
- **Expected effect:** MFlashKV measured 65.6 µs single remote read -> 137 µs for 64 (2.14 µs/block, 30x per-block improvement); deferred finish saved 2.8–5.6% of step time; chained submission cut submit latency 3.4x. On our path, batching should attack the p99 1.6–2 ms read tail and the ~3K gets/s 64-KiB class by raising effective QD without per-op syscalls.
- **Cost/risk:** moderate coordinator changes (batch assembly, completion correlation by command ID); risk of head-of-line blocking if one owner in a batch is slow — mitigate with per-owner sub-batches and bounded outstanding writes (MFlashKV uses low-priority write queues for exactly this).
- **TCP:** yes — nvme-tcp supports queued commands; ntprof shows TCP queueing is the cost, so batch size must be tuned (their sweet spot: 64–192 reads/batch, latency 2.1x–3.9x single read). **RDMA (GCP):** yes, strictly better (one-sided writes to remote SQs are MFlashKV's actual mechanism).

### 5.2 Read-path QoS with calibrated device cost model (ReFlex §3.2)
- **Mechanism:** per-device cost model (reads ~0.5–1 token, writes 10–20 tokens at 4 KiB), token-bucket scheduler at owners enforcing tail-latency SLOs for latency-critical readers while best-effort traffic (background sync, GC, fills) consumes spare throughput; adaptive batching per core.
- **Where:** owner write/read scheduling; the synchronous-tier FUA path and background sync are the interference sources behind our read p99.
- **Expected effect:** ReFlex held tail SLOs across tenants on commodity TCP flash at 850K IOPS/core; for us this targets the 1.6–2 ms read p99 under mixed native-write + read load. Expect tail compression, not median improvement.
- **Cost/risk:** low-moderate; needs per-device calibration runs (ReFlex calibrates by measuring tail-vs-throughput curves per device). Risk: mis-calibrated write costs starve fills.
- **TCP:** yes — ReFlex itself is TCP. **RDMA:** yes.

### 5.3 Page-aligned fixed-size value classes + offset-arithmetic index (MFlashKV §5.4)
- **Mechanism:** snap stored values to device-page multiples (4 KiB classes: 4 KiB, 8 KiB, ..., 1 MiB); index entry = (owner, block offset); one miss = one aligned read; no sub-page read amplification.
- **Where:** layout/write path; prerequisite for a KV-cache tier and for large-value reads.
- **Expected effect:** removes the 93.8%-style waste MFlashKV quantifies for sub-page entries; simplifies the index to arithmetic (faster exists/lookup, fewer metadata bytes than position+length pairs); makes striping across owners trivial (stripe in page units, as MFlashKV does across 32 SSDs at 99% linear bandwidth scaling).
- **Cost/risk:** low; internal fragmentation for odd sizes (bound it: round up to class). Changes on-disk format — version it.
- **TCP:** yes. **RDMA:** yes.

### 5.4 NVMe KV Command Set offload — assess, do not adopt
- **Mechanism:** device-side key->physical mapping via Store/Retrieve/Delete/Exist/List commands (NVMe KV CS Rev 1.4).
- **Feasibility (evidence-based):**
  - *Devices:* no commercial KV SSD exists (Samsung 2019 prototype never productized; TechTarget 2024 confirms). GCP: none.
  - *Fabric:* SPDK v26.09 (Sep 2026) exposes KV namespaces over NVMe-oF from the target, backed by the in-memory `kvmalloc` bdev — i.e., the only runnable NVMe-oF KV today is a volatile RAM backend (SPDK Gerrit 28307). Linux kernel: no KV CSI support (upstream master checked 2026-12-07: `include/linux/nvme.h` has only NVME_CSI_NVM/NVME_CSI_ZNS; `drivers/nvme/host/core.c` has no KV code); access would be `/dev/ngXnY` passthrough via `io_uring_cmd` (xNVMe/KVTide path).
  - *Limits:* max key 16 B (our Sui/checkpoint keys and any content-hash keys exceed or barely fit this); value size device-reported (KVVML), no spec cap; Store/Retrieve of the same key have **no ordering guarantee**; Store/Delete atomic per pair only.
  - *What it would offload:* only the device-side key->extent mapping. Our index already lives in the coordinator and our values are WAL positions; a KV device would replace our WAL layout with a device-managed one, losing append-only crash-consistency guarantees (the KV spec gives no crash-consistency model across keys) and capping keys at 16 B.
- **Verdict:** not adoptable for the durable path. The one plausible use: a future volatile kv-cache tier could target SPDK `kvmalloc` over NVMe-oF as a *test double* (KVTide demonstrates the full initiator matrix: spdk_nvme_perf KV, xnvme_kv_perf, NIXL XNVME_KV plugin). Even there, our own page-aligned block layout (§5.3) gets the same effect with zero dependency risk. Revisit only if a commercial KV-SSD appears.
- **TCP:** n/a (SPDK KV target can serve NVMe-oF/TCP). **RDMA:** same.

### 5.5 GPU-initiated / zero-copy read delivery (BaM; MFlashKV issue-finish kernels)
- **Mechanism:** consumer registers destination buffers; I/O completion data lands directly in consumer memory (GPUDirect RDMA for GPU HBM; pinned registered buffers for CPU); no intermediate copy through page cache + socket buffers.
- **Where:** read path for a KV-cache tier; also helps our 64-KiB large-value reads (one less copy per get).
- **Expected effect:** BaM shows the CPU-orchestration floor disappears when the consumer drives the queue (17 MIOPS vs 823 KIOPs for CPU-relayed ActivePointers; GDS at 23.6% of PCIe vs BaM ~100% at 4 KiB). For us on TCP the gain is limited to buffer registration (fewer copies); the large gain is RDMA-only.
- **Cost/risk:** high on the GPU side (DOCA GPUNetIO / SM90+ / peer-memory registration, per MFlashKV build requirements); moderate for CPU-side registered buffers (io_uring fixed buffers / `io_uring_cmd`).
- **TCP:** partial — registered/pinned buffers yes, GPUDirect no. **RDMA (GCP):** yes, this is the natural GCP-side win (gV nic / A3 with GPUDirect-TCPX or RDMA).

### 5.6 Generation-counter eviction for TTL'd data (MFlashKV §6.2)
- **Mechanism:** each session/history gets a generation; freeing it increments the counter and invalidates all its blocks in O(1) as they age out of a cold-end exact-LRU chain; no per-slot scans.
- **Where:** future kv-cache tier + WAL GC (replace horizon-scan GC with counter-based invalidation for evictable classes).
- **Expected effect:** removes eviction cost from the critical path; MFlashKV reports the global pooled exact-LRU cut worst-layer misses and reads 1–10% vs per-request pools, with step-time overhead <1.7% at 5x quota cuts.
- **Cost/risk:** low; needs an LRU chain over WAL blocks (or per-class FIFO, simpler). Risk: stale reads of invalidated blocks — must gate index lookups on generation.
- **TCP:** yes. **RDMA:** yes.

### 5.7 Issue-early / finish-late completion splitting (MFlashKV §7.2)
- **Mechanism:** separate submission and completion into two stages; between them the I/O engine holds no polling resources; completion cost paid only when data is consumed (finish 91.5 µs back-to-back vs 43.0 µs after a 500 µs delay — the delay is free).
- **Where:** coordinator replay loops (Sui catch-up, fills): submit a whole checkpoint's reads, do index/bookkeeping work, then collect.
- **Expected effect:** MFlashKV measured 2.7–4.4% step-time savings from deferral alone; for replay pipelines the same overlap hides NVMe-oF TCP completion latency (our 18.8 µs write / 15.4 µs read floors are per-op; deferral amortizes the *completion* side).
- **Cost/risk:** low; requires bounded outstanding batches (fixed upper bound per CLAUDE.md rules) and timeout handling.
- **TCP:** yes. **RDMA:** yes.

### 5.8 Parallel per-owner WAL writers with bounded concurrency (SpanDB §3)
- **Mechanism:** SpanDB measured peak SPDK WAL throughput at 3 concurrent loggers x 3 outstanding requests each on Optane; beyond that, contention latency grows.
- **Where:** fill path (5.15K writes/s today) — per-owner QD tuning rather than one writer per owner.
- **Expected effect:** modest on consumer hardware (device-bound), but the 3x3 finding is a cheap starting point for QD sweeps on GCP NVMe.
- **Cost/risk:** low. **TCP:** yes. **RDMA:** yes.

### Not adopted (checked, rejected)
- **HERD-style WRITE+SEND request path** for coordinator->owner RPC: our writes already go as leased frames written directly into owner WAL files; values live on NVMe, not owner DRAM, so the single-RTT DRAM trick does not apply.
- **SMART/ART radix index:** we need point lookups only; hash index is already RNIC/CPU-bound, not traversal-bound.
- **FaRM-style collocated transactions:** our durability/consistency model (leases, frames, coordinator publication state) is not transactional; adding 2PC would contradict the minimal-relocation design.
- **Mooncake scheduler / early rejection:** serving-layer concern; if TideHunter ever fronts an LLM serving stack, the transfer-engine idea (pool DRAM+SSD KV behind one RDMA fabric) is what §5.3+§5.5 would build locally.
- **Magnitude:** single-node weight streaming; no KV store, no distributed path; only conceptual prefetch influence (already covered by §5.1/§5.7 batching+deferral).

---

## 6. Proposed baseline benchmark

**Goal:** measure TideHunter's distributed read path against the LLM KV-cache fetch pattern (scattered small-block reads with batch deadlines) and against the one condition-adjacent published system (ReFlex-class TCP remote flash; MFlashKV transport table).

**Harness:** extend the existing Sui-checkpoint bench rig with a synthetic KV-cache trace mode. No new dependencies.

**Trace parameters (from MFlashKV §8.1 and Mooncake/LMCache shapes):**
- Values: 4 KiB page-aligned (class A) and 64 KiB (class B, our current large-value class); optionally 1 MiB (class C) for bandwidth.
- Dataset: 100 GB spread over 5 owners (striped in 4-KiB units, class A; per-value, class B/C).
- Read pattern: batches of 64 and 512 scattered random blocks per "step" (MFlashKV: 64 reads/SSD is the amortization sweet spot; 512 = 8 SSDs x 64), 97–99% reads / 1–3% writes (miss rate 0.9–2.3% -> write ratio), Zipf and uniform key distributions.
- Concurrency: 1, 4, 16, 64 reader callers; QD per owner swept {1, 8, 32, 128} (ntprof shows TCP NVMe queueing dominates past QD ~16; MFlashKV runs QD 1024 on RDMA).
- Writes: native tier only (no FUA), bounded outstanding, low priority — matching a KV-cache tier.
- Duration: 60 s per cell, 3 reps; report p50/p99/p999 per-op and per-batch completion, ops/s, MB/s, and busy CPU cores (initiator + owners).

**Metrics and success criteria:**
1. Amortized per-block remote read latency at batch 64: target < 5 µs/block (MFlashKV achieves 2.14 µs/block on RDMA; we are TCP, so < 5 µs is the bar; batch-64 whole-batch p50 < 350 µs).
2. Read p99 under mixed native writes: bar = p99 within 4x of p50 (ReFlex-style tail discipline), vs today's 1.6–2 ms p99 at 34–39 µs p50 (~50x spread). An absolute p500 µs bar is not achievable on this consumer NVMe device class (O_DIRECT read floor alone is 58 µs at QD1 and queueing grows it).
3. Class-B (64 KiB) gets/s: beat today's ~3K/s by >=2x at QD 32+ (device-bound expectation: consumer NVMe 4-KiB O_DIRECT read floor 58 µs => ~17K 4-KiB reads/s/device theoretical; 64-KiB at device bandwidth should reach GB/s-class with QD).
4. CPU efficiency: ops per busy core vs ReFlex's 850K IOPS/core (TCP, polling) — expect an order of magnitude less on interrupt-driven kernel NVMe-oF; record it as the TCP-vs-SPDK gap that motivates the GCP RDMA tier.

**Comparison arms:** (a) TideHunter distributed (5 owners); (b) TideHunter single-host native (existing baseline); (c) optional: SPDK `kvmalloc` KV bdev over NVMe-oF/TCP via `spdk_nvme_perf` KV mode (SPDK v26.09) as the KV-command-set reference cell, clearly labeled volatile/in-memory.

**Correctness checks:** every read validated against written checksums; batch completion ordering validated per command ID; no reads served after eviction generation bump (if §5.6 prototype exists).

---

## 7. Source register

| Source | Link | Used for |
|---|---|---|
| BaM (arXiv 2203.04910, ASPLOS'23) | https://arxiv.org/abs/2203.04910 | §1.1, §5.5 |
| MFlashKV repo | https://github.com/MiniMax-AI/MFlashKV | §1.2, §5.1, §5.3, §5.6, §5.7 |
| MFlashKV paper PDF | https://github.com/MiniMax-AI/MFlashKV/blob/main/docs/MFlashKV-MiniMax.pdf | §1.2 numbers |
| NVMe-KV blog | https://nvmexpress.org/nvme-key-value-command-set-provides-the-key-to-storage-efficiency/ | §1.3 |
| NVMe-KV CS Spec Rev 1.4 | https://nvmexpress.org/wp-content/uploads/NVM-Express-Key-Value-Command-Set-Specification-Revision-1.4-Ratified-2026.07.31.pdf | §1.3 limits (read directly) |
| SPDK v26.09 release | https://spdk.io/release/2026/09/24/v26.09_release | §1.3, §5.4 |
| SPDK KV Gerrit 28307 | https://review.spdk.io/c/spdk/spdk/+/28307 | §5.4 |
| Samsung KV-SSD prototype (2019) | https://news.samsung.com/us/samsung-successfully-develops-industrys-first-key-value-ssd-prototype-meets-new-open-standard/ | §1.3 device availability |
| TechTarget KV-SSD (2024) | https://www.techtarget.com/searchstorage/feature/NVMe-key-value-storage-vs-block-and-object-storage | §1.3 device availability |
| Dotori (VLDB'23) | https://www.vldb.org/pvldb/vol16/p1560-duffy.pdf | §1.3 |
| Magnitude | https://github.com/magnitudedev/magnitude | §1.4 |
| Mooncake (FAST'25) | https://www.usenix.org/conference/fast25/presentation/qin | §2, §4 |
| LMCache | https://arxiv.org/abs/2510.09665 | §2 |
| FaRM / HERD / Pilaf / MICA / KVell / ReFlex / SMART / Garnet / SpanDB / ntprof | local corpus `papers/parsed/*.md` (qmd collection `tidehunter-papers`) | §2 numbers |
| KVTide harness page | http://knlp.io/kvtide.html | §5.4 test-double path, §6 arm (c) |

Inferences (not measured by us, marked as such): the §6 success-criterion numbers are targets derived from published results on different hardware; the claim that our read path would benefit ~30x per-block from batching is an inference from MFlashKV's RDMA results applied to a TCP path with different queueing behavior (ntprof suggests TCP queueing will cap the gain).
