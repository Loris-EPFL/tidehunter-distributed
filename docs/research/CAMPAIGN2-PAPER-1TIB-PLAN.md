# Campaign 2 — Tidehunter paper driver at 1 TiB on GCP

Status: plan only. No cloud resource was created. No resource was changed or deleted. No frozen file was edited.
Owner of the driver: `benchmarks/paper-benchmark` (vendored from MystenLabs branch `paper-experiments`, commit `7e31b7fd`).

## 0. Answer in one table

| item | value |
|---|---|
| Workload | The paper's own driver. 36 write threads. 32-byte keys. Fill to 1 TiB. Then one measured phase of 30 min. |
| Part (a) native | 1 host, `z4m-highmem-16`, paper config unchanged. 14 cells (1 KiB, 2 skews, 7 workloads) plus 2 replicates and 1 CPU-sensitivity cell. |
| Part (b) distributed | 1 coordinator plus 5 owners, `z4m-highmem-16` each, RDMA transport, same driver config, `--backend dist`. 5 core cells. |
| Transport control | 2 cells on the same fleet over TCP. Same machines, same config. Only the transport changes. |
| Total fleet time | 6 windows for the native phase (27 h total) and 7 windows for the distributed phase (35 h total) at one cell per window. Each window is 2 to 6 h. This is the tooling limit, not a choice. |
| Total host-hours | 240 (P50), 141 to 288 (range). |
| Total cost | USD 799 (P50), USD 474 to 956 (range). Recommend a USD 1,000 cap. |
| Data kept | Results only: logs, Prometheus scrapes, receipts, effective configuration. No database export. |
| Window limit | Every fleet lives 2 to 6 h. A cell cannot span two windows. Section 5 packs the cells and charges boot and export to each window. |
| Main blocker | Local test E3 (paper driver over 5 loopback owners) is not done. It must run before any cloud spend. |

All prices are list prices for `us-central1` on 2026-12-02. Sources are in section 11. All throughput values for GCP are [INFERENCE].

## 1. What the driver does

The driver writes random keys and values. It stops the fill when the database holds 1 TiB of key plus value bytes. Then it pauses. Then it runs one measured phase.

The vendored generator (`generate-target-configs main-benchmark`) emits the paper's own cell grid. The code sets these values:

| row | value | source |
|---|---|---|
| dataset | `1024^4` bytes = 1 TiB of key plus value | `generator/src/main.rs:1594` |
| entries at 1 KiB | 1,041,204,168 (1 TiB / 1056 B) | computed from the same row |
| writes per thread | `1 TiB / (36 * (32 + value_size))` = 28,922,338 | `generator/src/main.rs:1643` |
| write threads, mixed threads | 36, 36 | `generator/src/main.rs:1612-1613` |
| key length | 32 | `generator/src/main.rs:141` |
| keyspace | 131,072 cells, 1 cell per mutex, uniform keys | `main.rs:735` and defaults |
| value WAL | `frag_size` 1 GiB, `wal_file_size` 10 GiB, `max_maps` 64 | `generator/src/main.rs:142-143`, engine default |
| index | `max_dirty_keys` 1024, `num_flusher_threads` 12, snapshot at 128 GiB written | generator and engine defaults |
| pause before the measured phase | 600 s | `configs.rs:361` default |
| measured phase | 1800 s | `generator/src/main.rs:1614` |
| relocation | off | `generator/src/main.rs:1623` |
| read modes | get, exists, lt (reverse iterator, 1 entry) | `generator/src/main.rs:1600` |
| read ratios | 0 %, 50 %, 100 % | same |
| skew | Zipf theta 0 and 2 | `generator/src/main.rs:1597` |

Two differences between the code and the paper text need a note:

1. Paper section 6.1 says a 10-minute measured phase. The vendored generator emits 1800 s. This plan uses 1800 s, because the code is the artifact that runs. The 10-minute variant saves 20 min per cell. The native phase then packs 4 cells per window instead of 3 (about USD 23 in total).
2. Paper section 6.1 says 1 TB. The code uses `1024^4` bytes, which is 1 TiB. This plan follows the code.

## 2. Cell list

### 2.1 Part (a): native calibration

One `z4m-highmem-16` host. One cell = one fresh DB. The driver fills 1 TiB, pauses 600 s, measures for 1800 s, and exits.

| # | value size | read % | read mode | skew | measured phase | purpose |
|---|---|---|---|---|---|---|
| N1 | 1 KiB | 0 | get (ignored) | 0 | 1800 s | write-only point |
| N2 | 1 KiB | 50 | get | 0 | 1800 s | headline mixed cell |
| N3 | 1 KiB | 50 | exists | 0 | 1800 s | index-only reads in a mixed phase |
| N4 | 1 KiB | 50 | lt | 0 | 1800 s | reverse iterator in a mixed phase |
| N5 | 1 KiB | 100 | get | 0 | 1800 s | value fetch |
| N6 | 1 KiB | 100 | exists | 0 | 1800 s | index-only reads |
| N7 | 1 KiB | 100 | lt | 0 | 1800 s | range read |
| N8-N14 | 1 KiB | same 7 rows | same | 2 | 1800 s | skewed access |
| N15 | 1 KiB | 50 | get | 0 | 1800 s | replicate of N2 |
| N16 | 1 KiB | 50 | get | 0 | 1800 s | replicate of N2 |
| N17 | 1 KiB | 50 | get | 0 | 1800 s | N2 on `z4m-highmem-32` (CPU control) |

N15 and N16 bound the run-to-run spread on the same host. N17 is the only cell that does not use the calibration host. It measures the cost of 36 threads on 16 vCPU.

### 2.2 Part (b): distributed, same config

One fresh prepared case per cell. The coordinator directory is empty at the start of each fill. The driver config file is the same file as part (a). Only `--backend dist --distributed-config <case>/config.json` changes.

| # | value size | read % | read mode | skew | transport | measured phase |
|---|---|---|---|---|---|---|
| D1 | 1 KiB | 0 | get (ignored) | 0 | RDMA | 1800 s |
| D2 | 1 KiB | 50 | get | 0 | RDMA | 1800 s |
| D3 | 1 KiB | 50 | exists | 0 | RDMA | 1800 s |
| D4 | 1 KiB | 100 | get | 0 | RDMA | 1800 s |
| D5 | 1 KiB | 100 | exists | 0 | RDMA | 1800 s |
| D6 (extended) | 1 KiB | 50 | lt | 0 | RDMA | 1800 s |
| D7 (extended) | 1 KiB | 100 | lt | 0 | RDMA | 1800 s |
| D8 (extended) | 1 KiB | 50 | get | 2 | RDMA | 1800 s |
| T1 | 1 KiB | 50 | get | 0 | TCP | 1800 s |
| T2 | 1 KiB | 100 | get | 0 | TCP | 1800 s |

The core list is D1-D5 plus T1-T2. The extended list adds D6-D8.

D2 and T1 differ in one knob only: the transport. D4 and T2 differ in one knob only: the transport. This pair is the control for the transport question.

### 2.3 Cells that this plan does not run

| value size | entries | index on disk (40 B/entry) | fill at the paper rate | fill at a GCP rate | decision |
|---|---|---|---|---|---|
| 64 B | 11,453,246,100 | 458 GB | 12.5 h (255K w/s) | 16-21 h [INFERENCE] | not in this campaign |
| 128 B | 6,871,947,660 | 275 GB | 4.4 h (437K w/s) | 6-9 h [INFERENCE] | not in this campaign |
| 1 KiB | 1,041,204,168 | 41.6 GB | 21 min (830K w/s) | 29-50 min [INFERENCE] | part (a) and part (b) |

The index for the 64 B and 128 B cells does not fit the calibration host. The index alone is 275 GB and 458 GB. The host has 122 GB of RAM. The engine would spend the whole fill in index eviction, and the result would measure memory pressure, not the paper's claim.

The 64 B and 128 B blocks are also not runnable inside one 6 h window. At the paper rates the 64 B fill takes 12.5 h. At a GCP rate it takes 16 to 21 h. The 128 B fill takes 4.4 h at the paper rate and 6 to 9 h at a GCP rate. A cell cannot span two windows, so only the 1 KiB block fits the current tooling.

If the owner wants the small-value curves, run them later at 64 GiB of data with the same driver, and mark the dataset size in every report line.

### 2.4 Cell wall-clock model

| phase | native | distributed |
|---|---|---|
| case setup and fresh directories | 3 min | 5 min |
| fill to 1 TiB | 29-50 min | 69-133 min |
| pause (driver) | 10 min | 10 min |
| measured phase (driver) | 30 min | 30 min |
| report, export, teardown | 2 min | 3 min |
| **one cell** | **74-95 min** | **117-181 min** |

A cell must start and end inside one fleet window. Section 5 packs the cells into windows of 2 to 6 h. The window overhead is 40 min for one host and 60 min for six hosts.

### 2.5 Cell invocation

Run each cell as one bounded shell command through the existing mailbox. Set the working directory to the run root. The driver writes `report.txt` and `tldr.txt` into the working directory, not into the database directory.

Native:

```sh
paper-benchmark --parameters-path /mnt/run/configs/N2.yml \
  --db-path /mnt/run/cells/N2/database
```

Distributed:

```sh
paper-benchmark --backend dist \
  --distributed-config /mnt/run/cells/D2/config.json \
  --parameters-path /mnt/run/configs/D2.yml \
  --db-path /mnt/run/cells/D2/database
```

Rules:

1. The parameter file is the generator's cell. Change no row. Set `path` to the run root on the mounted SSD, because the driver creates a temporary directory there.
2. `--db-path` creates a new database directory. Do not use `--reuse` in the core plan.
3. Delete the database directory after the export. Keep the log, `report.txt`, `tldr.txt` and the receipts.
4. Run one cell at a time on the coordinator. Two cells on one host would share the SSD and the page cache.

## 3. Machines

| role | count | machine | vCPU | RAM | local SSD | network | price per host-hour |
|---|---|---|---|---|---|---|---|
| native calibration | 1 | `z4m-highmem-16` | 16 | 122 GB | 14,000 GiB Titanium | 32 Gbps | USD 3.2871 |
| CPU control | 1 (2 h) | `z4m-highmem-32` | 32 | 244 GB | 28,000 GiB | 32 Gbps | USD 6.5742 |
| distributed coordinator | 1 | `z4m-highmem-16` | 16 | 122 GB | 14,000 GiB | 32 Gbps, RDMA | USD 3.2871 |
| distributed owners | 5 | `z4m-highmem-16` | 16 | 122 GB | 14,000 GiB | 32 Gbps, RDMA | USD 3.2871 |

The native host and the coordinator use the same SKU. This is deliberate. The coordinator CPU, RAM, page cache and SSD then have no role in the native-to-distributed difference. The five owners add capacity and add network hops. They never remove capacity.

### 3.1 Disk capacity

| role | fill data | writes during the measured phase | index on disk | index WAL churn | total per cell | SSD used |
|---|---|---|---|---|---|---|
| native host | 1.00 TiB | 0.52-1.03 TiB | 41.6 GB | 0.15-0.27 TiB [INFERENCE] | 1.7-2.4 TiB | 12-17 % of 14 TB |
| coordinator | 0 | 0 | 41.6 GB | 0.15-0.27 TiB | 0.2-0.3 TiB | 2 % |
| each owner | 0.20 TiB | 0.04-0.08 TiB | 0 | 0 | 0.2-0.3 TiB | 2 % |

Basis: the value WAL holds every value once. The index holds 8 bytes of position and 32 bytes of key per entry. Each flush appends the merged cell index. With `max_dirty_keys` 1024 and 7,944 entries per cell, each cell flushes about 8 times during the fill.

The 14 TB Titanium SSD gives about 6x headroom on the largest cell. The SSD also gives 4,800 MiB/s write and 1,024,000 write IOPS. The fill needs about 0.8-1.0 GB/s at the paper rate. The SSD is not the limit.

### 3.2 RAM

| role | resident index | page cache need | RAM | verdict |
|---|---|---|---|---|
| native host | 42-50 GB [INFERENCE] | rest of the 1 TiB WAL stream | 122 GB | fits |
| coordinator | 42-50 GB [INFERENCE] | small | 122 GB | fits |
| each owner | 0 | 0.2-0.3 TiB stream, 5 GiB lag window | 122 GB | fits |

At 1 TiB and 1 KiB values, the index fits in memory. The paper host had 256 GB. 122 GB is sufficient, but not roomy. The plan therefore sets `--no-snapshot` to false (the paper value) and does not enable Bloom filters. Bloom filters would add memory per cell.

### 3.3 Transport choice and the fairness argument

Primary transport: RDMA over the Falcon network, kernel NVMe-oF with the RDMA target.

Reasons:

1. It is the transport of the deployed architecture. `live_target.rs` supports RDMA and TCP. The paper claim is about the distributed engine, not about TCP.
2. It keeps all six hosts on one SKU. The coordinator and the native host stay identical.
3. The existing tooling supports it: `experiments/gcp-rdma` already launches six `z4m-highmem-16` hosts with a Falcon subnet and a compact placement policy.

The TCP control runs on the same six hosts during the same reservation. Only the kernel target and the client route change. This removes hardware and placement from the transport comparison.

Rejected alternatives:

| option | price | why rejected |
|---|---|---|
| 5 owners on `c4-highmem-16-lssd` (750 GB Titanium SSD) | USD 1.2071 per host-hour | No RDMA. It confounds transport with CPU and SSD. It also needs a new machine type in `gcp_runtime.LOCAL_SSD_COUNTS` and in the launch manifest. |
| 5 owners on `n2-highmem-16` plus 1 x 375 GiB local SSD | USD 1.09 per host-hour | Same confound. N2 needs 24 vCPU for full local-SSD throughput. It also needs the same tooling change. |
| 4 TiB `pd-ssd` on `n2-highmem-16` | about USD 2.00 per host-hour | The WAL is mmap-based. A network disk changes the page-fault and msync path that the campaign measures. |

Fairness rules for the report:

1. Both arms use one binary and one config file. The README fairness table lists every equal row. Do not edit that table.
2. The keyspace shape is the paper shape on both arms: 32-byte keys, 131,072 cells, 1 cell per mutex. Do not use the kv-research synthetic 16-mutex shape. The coordinator refuses a reopen with another shape, so each paper case needs its own fresh directory.
3. The owner value WAL geometry is provisioned before open. Set `fragment_bytes` = 1 GiB and `wal_file_bytes` = 10 GiB in the prepared case, to match the native rows. Record the prepared geometry as evidence. A mismatch is a defect, not a result.
4. The durability tier is `native` on both arms (ack at the page cache). The driver refuses another tier.
5. State the topology in every table: 1 process on 1 host versus 1 coordinator plus 5 storage hosts.
6. Never mix an RDMA cell and a TCP cell in one ratio. Report each transport against the native baseline.
7. State the CPU deviation: 36 threads on 16 vCPU (2.25 threads per vCPU). The paper host had 48 threads. Both arms carry the same deviation. N17 measures its size.

## 4. Fill time estimate

### 4.1 Local evidence

| measurement | rate | note |
|---|---|---|
| smoke fill, 1 KiB, 36 threads, debug, 1.003 GiB | 185,000 writes/s | `benchmarks/paper-benchmark/smoke/local-laptop-2026-12-01/run-get.log`, 5.49 s |
| same smoke, with 8-thread test suites on the host | 81,000 writes/s | `run-final-get.log` |
| paper host, 1 KiB, release, 24 cores | 830,000 writes/s | paper section 6.2.1 |
| local 5-owner NVMe-oF, TCP loopback, 1 KiB, 36 lanes | 109,319 writes/s | `scratch/Wave3/gate/lockprof/REPORT.md`, median of 3. kv-research write cell, not the paper driver. |
| local 5-owner NVMe-oF, TCP loopback, 1 KiB reads, 36 lanes | 224,990 reads/s | same report. kv-research read cell. |

A 1 TiB fill needs 1.041 x 10^9 entries.

| assumed rate | fill time | where the rate comes from |
|---|---|---|
| 185K w/s | 94 min | local debug smoke. A laptop cannot hold 1 TiB, so this is an upper bound only. |
| 830K w/s | 21 min | paper host |
| 600K w/s | 29 min | `z4m-highmem-16`, upper bound [INFERENCE] |
| 350K w/s | 50 min | `z4m-highmem-16`, lower bound [INFERENCE] |
| 250K w/s | 69 min | RDMA distributed, upper bound [INFERENCE] |
| 130K w/s | 133 min | RDMA distributed, lower bound [INFERENCE] |
| 109K w/s | 159 min | local TCP loopback, 5 owners, measured |

The distributed rate is lower than the native rate because each write pays one network round trip to an owner and one index update on the coordinator. The local loopback run shows 109K w/s at 36 lanes. A dedicated host with RDMA should do better, but it should not reach the native rate. Use 130-250K w/s for planning.

### 4.2 Expected measured-phase throughput on GCP [INFERENCE]

| cell | paper, 24 cores | expected on 16 vCPU |
|---|---|---|
| write-only, 1 KiB | 830K w/s | 350-600K w/s |
| 50/50 get | 616K ops/s | 260-420K ops/s |
| 50/50 exists | not stated for 1 KiB | 400-800K ops/s |
| 100 % get | 392K ops/s | 170-280K ops/s |
| 100 % exists | 3.55M ops/s | 1.2-2.0M ops/s |
| 100 % lt | 400K ops/s | 170-290K ops/s |
| distributed 50/50 get | — | 100-200K ops/s |
| distributed 100 % get | — | 120-220K ops/s |

These values set expectations only. The campaign reports what it measures.

## 5. Fleet windows and cost estimate

### 5.1 The hard window limit

| path | hosts | maximum window | source |
|---|---|---|---|
| operator CLI `gcp_manual_compute.py` | 2 or 3 | 6 whole hours | `MAX_FLEET_HOURS` line 50; `fleet_deadline` lines 381-382 |
| reviewed campaign `manual_campaign.py` | 1 to 6 | 6 hours (`FLEET_SECONDS` 21600); `reservation_hours` must be 2 to 6 | lines 51 and 680-692 |

The distributed fleet needs six hosts. Therefore it must run through `manual_campaign.py`. The operator CLI accepts two or three hosts only.

One window holds one fleet. The tooling deletes the local SSD when the window closes. A cell cannot span two windows. Each cell must fill and measure inside its own window, and each window pays its own boot, qualification and export time.

### 5.2 Wave model

| fleet | window overhead: boot, mount, qualify, stage, export, delete | cell wall-clock |
|---|---|---|
| native, 1 host | 40 min | fill + 45 min |
| distributed, 6 hosts | 60 min | fill + 48 min |

The overhead is charged to every wave. It is not a one-time cost.

### 5.3 Native waves

| fill | cell | cells per 5 h window (260 usable) | cells per 6 h window (320 usable) | waves for 16 cells | fleet time | USD |
|---|---|---|---|---|---|---|
| 29 min | 74 min | 3 | 4 | 4 x 6 h | 24 h | 79 |
| 35 min | 80 min | 3 | 3 | 5 x 5 h + 1 x 2 h | 27 h | 89 |
| 50 min | 95 min | 2 | 3 | 5 x 6 h + 1 x 3 h | 33 h | 108 |

### 5.4 Distributed waves

| fill | cell | two cells plus overhead (2 x cell + 60) | packing | fleet time for 7 cells | USD |
|---|---|---|---|---|---|
| 70 min | 118 min | 296 min, fits a 5 h window | 2, 2, 2, 1 | 5 + 5 + 5 + 4 = 19 h | 375 |
| 130 min | 178 min | 416 min, exceeds 6 h | 1 cell per 5 h | 7 x 5 = 35 h | 690 |
| 140 min | 188 min | 436 min, exceeds 6 h | 1 cell per 6 h | 7 x 6 = 42 h | 828 |

The seven cells are D1-D5 plus T1-T2. The extended cells D6-D8 add one wave each: 3 x 5 h x 6 hosts = 90 host-hours, USD 296.

### 5.5 Total

| phase | host-hours low | USD low | host-hours P50 | USD P50 | host-hours high | USD high |
|---|---|---|---|---|---|---|
| (a) native, 16 cells | 24 | 79 | 27 | 89 | 33 | 108 |
| (a) CPU control, 3 h on `z4m-highmem-32` | 3 | 20 | 3 | 20 | 3 | 20 |
| (b) distributed, 7 cells | 114 | 375 | 210 | 690 | 252 | 828 |
| **total** | **141** | **474** | **240** | **799** | **288** | **956** |

The low case needs a distributed fill of 70 min or less. The high case needs a distributed fill of 140 min or more. The step between them is one wave-packing decision, not a gradual change.

### 5.6 Packing rule

1. Run D1 alone in a 5 h window.
2. Read its fill time F.
3. If `2 * (F + 48) + 60 <= 300`, put two cells in each 5 h window.
4. If `300 < 2 * (F + 48) + 60 <= 360`, put two cells in each 6 h window.
5. If two cells do not fit a 6 h window, put one cell in each window: 5 h while `F <= 132`, otherwise 6 h.

The whole distributed estimate is then a function of one measured number. Do not fix the packing before D1.

### 5.7 Gated single-window option

One reviewed change removes the wave overhead: raise the maximum window to 30 h for this campaign.

| file | line | current rule | needed rule |
|---|---|---|---|
| `experiments/gcp-rdma/gcp_manual_compute.py` | 50 | `MAX_FLEET_HOURS = 6` | a per-campaign bound |
| `experiments/gcp-rdma/gcp_manual_compute.py` | 381-382 | `1 <= hours <= 6` | the reviewed bound |
| `experiments/gcp-rdma/manual_campaign.py` | 692 | `reservation_hours` 2 to 6 | the reviewed bound |

Result: one six-host window of 23 h holds 7 cells (7 x 178 min + 90 min staging). Cost: 138 host-hours, USD 454. The campaign total falls to USD 563 and saves about 10 h of wall time.

Do not use this number as the base case. It needs a code change, tests and a budget approval for a 30 h reservation. It is also the only option that removes the packing cliff in 5.6.

### 5.8 Budget controls

1. Reserve 6 h windows, never more. The tooling rejects a longer reservation.
2. Watch-stop at USD 980. The high estimate is USD 956, so a lower stop would abort a valid campaign.
3. Stop the distributed phase if the D1 fill takes more than 180 min. Do not start D2.
4. Delete the fleet at the end of every window. Do not keep a powered-off fleet.
5. Run the native phase first. It costs about one seventh of the distributed phase and it detects a config error before the fleet runs.
6. Count the windows, not only the cells: 7 distributed cells need 7 launches at 1 cell per window. Confirm Z4M quota and Falcon placement for repeated launches.

## 6. Run order

| step | window | where | exit gate |
|---|---|---|---|
| E3 local distributed driver run | none | laptop, 5 loopback owners, 8 GiB, 1 KiB | fill and one measured phase complete; report lines parse; owner receipts show `native` tier and 1 GiB fragments |
| build and package | none | CI image | `paper-benchmark` release binary and its sha256 are in the package |
| W1 | 5 h, 1 host | `z4m-highmem-16` | 1 GiB native smoke, then N2 |
| W2-W6 | 5 h each, 1 host | `z4m-highmem-16` | N1-N16 complete; N2 and N15/N16 within 10 % |
| W7 | 3 h, 1 host | `z4m-highmem-32` | N17 |
| W8 | 5 h, 6 hosts | RDMA fleet | staging gate, then D1 alone; record the fill time F |
| W9-W14 | 5 h or 6 h (section 5.6), 6 hosts | RDMA fleet | D2-D5, T1-T2 |
| export | every window | controller | every cell has a log, a config, an effective configuration and a receipt |

Each window ends with the export and the delete. Confirm the export before the window deadline, not after it.

## 7. Data preservation

Keep results only. Do not export a database. One cell holds 1.7-2.4 TiB. A cell is reproducible from its config file and its seeds.

| artifact | size per cell | why |
|---|---|---|
| driver stdout (fill line, latency percentiles, `Mixed test done`, `Storage used`) | under 100 kB | the measured result |
| `report.txt` and `tldr.txt` when `--report` and `--tldr` are set | under 100 kB | the paper parser reads these |
| Prometheus scrape at `:9092` (index bytes, cell states) | about 50 kB | memory and index evidence |
| prepared case document and owner receipts | about 100 kB | geometry and durability evidence |
| effective configuration JSON from the distributed open | about 20 kB | proves the index rows |
| kernel and SSD state (`nvme list`, `dmesg` tail, SMART) | about 100 kB | target and device evidence |
| campaign manifest with prices and host-hours | about 10 kB | cost audit |

Total: under 2 MB per cell, under 40 MB for the campaign. Store it in the campaign GCS prefix with the run id. The tooling already uploads command output and receipts.

## 8. Risks

| risk | effect | control |
|---|---|---|
| distributed fill is slower than 130K w/s | D-cell cost and fleet time grow linearly | stop rule on D1; 240 min gate |
| 36 threads on 16 vCPU | lower absolute numbers than the paper | N17 on `z4m-highmem-32`; report the deviation |
| 122 GB RAM against a 42-50 GB index plus page cache | eviction during the fill; a slow fill | monitor `large_table` gauges; 14 TB SSD absorbs the index WAL |
| local SSD is ephemeral | a host stop loses the cell; a fill cannot resume | keep the fleet inside one window; export at cell end; rerun the cell |
| 5 GiB durable-cut lag with 1 GiB fragments | more un-certified owner data than the 128 MiB default | record `lag_bytes` in the case; state the contract in the report |
| prepared case geometry is fixed before open | a wrong `fragment_bytes` invalidates the cell | gate on the effective configuration before the fill |
| Z4M quota and Falcon subnet | launch fails after approval | confirm 96 vCPU, 84 TB local SSD and the Falcon subnet before the spend |
| one cell is one shell command of up to 4 h | the command must end before the window deadline | set the command timeout per cell; keep 20 min between the last cell and the deadline |
| snapshot cadence at 128 GiB written | 8 snapshots during the fill; pauses and disk use | measure the first native fill; raise the threshold only if it distorts the fill |
| 30-minute measured phase differs from the paper text | a longer campaign and a different sampling window | stated in section 1; the 10-minute variant is priced |
| 6 h window limit | a cell that overruns the window loses its fill | 5 h windows with one cell; the D1 gate sets the packing; section 5 |
| keyspace shape mismatch | coordinator refuses the reopen or the run is invalid | fresh coordinator directory per cell; E3 proves the shape path |

## 9. Local prerequisites that are still missing

1. **E3: local distributed paper-driver run.** Not done. This is the gate for all cloud spend.
   Shape: 5 loopback owners, kernel `nvmet_tcp`, 1 KiB values, 36 threads, 8 GiB fill, one 60 s measured phase, `--backend dist`.
   It must prove: the prepared case opens; the paper shape passes the coordinator; the owner receipts report `native` tier; the fill and measured lines parse; the driver closes the database without a drain error.
2. **Release-build fill rate on a local NVMe host.** The only local numbers are a debug laptop build with a 1 GiB fill. Measure one 64 GiB release fill on a host with local NVMe. Use it to replace the 350-600K w/s assumption.
3. **A paper-case profile in the prepare path.** The current prepared cases use the kv-research shape (8 KiB values, 65,536 keys, 16 mutexes) and 128 MiB fragments. A paper case needs: 32-byte keys, 131,072 cells, `fragment_bytes` 1 GiB, `wal_file_bytes` 10 GiB, 5 owners, `durability_tier` `native`. The profile must be reviewed and its digest recorded.
4. **A campaign runner for the paper driver.** `manual_campaign.py` drives kv-research jobs. The paper driver needs a cell list that maps to prepared cases and to one shell command per cell. The mailbox already accepts a bounded shell script and a binary under `runtime/bin`. No frozen file must change.
5. **A 1 TiB snapshot and reopen test.** No run so far has taken a snapshot of a 41.6 GB index. The core plan avoids `--reuse`, so the campaign does not need it. The extended report may.
6. **Disk headroom check on the coordinator.** The coordinator directory holds the index store. Confirm the free space on the mounted SSD before each fill, and refuse the cell if free space is below 0.5 TiB.
7. **Prometheus scrape for a 1 TiB index.** The memory table needs the gauges. Confirm the scrape works at 1 TiB, not only at 1 GiB.

## 10. Open decisions for the owner

1. Wave plan (USD 799 P50, USD 956 high) or the gated single-window option (USD 563, needs a reviewed window change and a 30 h reservation).
2. Keep the core list, or add cells D6-D8 (3 more windows, plus USD 296).
3. Keep the 30-minute measured phase, or use the 10-minute value from the paper text (saves about USD 23).
4. Approve the USD 1,000 cap, or cap at USD 750 and drop the TCP control pair (P50 USD 602, high USD 720).

## 11. Pricing sources

| item | value used | source |
|---|---|---|
| `z4m-highmem-16` | USD 3.2871 per host-hour, us-central1 | [Storage-optimized machine family](https://cloud.google.com/products/compute/pricing/storage-optimized); local project record `experiments/gcp-rdma/budget.json` (USD 3.287109973); [price mirror](https://gcloud-compute.com/z4m-highmem-16.html) (3.2871) |
| `z4m-highmem-32` | USD 6.5742 per host-hour | `experiments/gcp-rdma/manual_campaign.py` rate table; [price mirror](https://gcloud-compute.com/z4m-highmem-32.html) |
| Local SSD (375 GiB disk) | USD 0.08 per GiB-month, us-central1 | [Disk pricing](https://cloud.google.com/compute/disks-image-pricing#localssdpricing); [price mirror](https://gcloud-compute.com/local-ssd.html) (375 GiB = USD 30.00 per month) |
| `pd-ssd` | USD 0.17 per GiB-month | [Disk pricing](https://cloud.google.com/compute/disks-image-pricing); [price mirror](https://gcloud-compute.com/pd-ssd.html) |
| `n2-highmem-16` | USD 1.0481 per host-hour | [price mirror](https://gcloud-compute.com/n2-highmem-16.html) |
| `c4-highmem-16-lssd` | USD 1.2071 per host-hour, 750 GB Titanium SSD included | [price mirror](https://gcloud-compute.com/c4-highmem-16-lssd.html) |
| Z4M SSD performance | 6,300 MiB/s read, 4,800 MiB/s write, 1,024,000 write IOPS | [Local SSD performance](https://cloud.google.com/compute/docs/disks/local-ssd#performance) |
| RDMA requirements | zone, Falcon subnet, compact placement, MTU 8,896 | [Create a VM with RDMA](https://cloud.google.com/compute/docs/instances/create-vm-with-rdma); `docs/distributed/GCP_RDMA_MINIMUM_ACCESS.md` |

The price mirrors are not authoritative. The billing console is authoritative. The mirrors match the project's own recorded rate for `z4m-highmem-16` to four decimals.
