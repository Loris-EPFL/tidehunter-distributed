# Campaign 3 plan: Sui TPS on distributed TideHunter (2026-12-02)

Status: **plan only. Not launched. No GCP resource was created, changed or deleted for this
document.** Prices are public on-demand list prices in `us-central1` on 2026-12-02. They are
estimates, not invoices. The billing console is authoritative.

## 1. Scope and answer

Campaign 3 measures the storage path of Sui under the paper's two-phase load: 6,000 TPS, then
8,500 TPS, each phase held for hours (`papers/Tidehunter-2026-v2.pdf`, §6.4 and Figures 11-13).
It compares **native placement** (all TideHunter stores on the node machine) with **mixed
placement** (`store/perpetual` and `checkpoints` values on that node's own owners; every other
store stays with the node).

This campaign does **not** reproduce the paper's RocksDB-versus-Tidehunter comparison. It measures
the cost of moving two stores to remote owners at the same binary and the same workload. The
paper's 150-machine geographic cluster is also out of scope. Variant A is one validator; variant
C is four validators in one zone. Neither has geographic latency.

Three variants:

| variant | shape | purpose | status |
|---|---|---|---|
| **A** | 1 validator, 2 owners, 1 fullnode, 3 load clients | Primary native-versus-mixed arm at 6,000 then 8,500 TPS | base |
| **B** | 1 mainnet fullnode, 2 owners, 1 read client | Formal-snapshot restore, catch-up and live follow; native versus mixed | base |
| **C** | 4 validators, 8 owners, 1 fullnode, 4 load clients | Optional committee-scale check | optional |

## 2. Fixed inputs

| item | value | source |
|---|---|---|
| Sui fork | `scratch/SuiTps/sui-wt` | local tree |
| Harness | `experiments/sui-tps` in `scratch/SuiTps/harness` | local tree |
| Local results | `scratch/SuiTps/runs` | local tree |
| Engine defaults | visibility `native`, durability `native`, owner WAL `native_default` | 2026-12-02 defaults |
| Remote stores | `store/perpetual`, `checkpoints` | `experiments/sui-tps/plan.py` |
| Native stores | `store/epoch_*` (TideHunter native); `consensus_db`, `epochs`, JSON-RPC index, RPC store (RocksDB upstream) | `experiments/sui-tps/plan.py`; fork annotations |
| Fragment size, remote | 1 GiB - 4 KiB | engine rejects `fragment_bytes >= 1 GiB`; `plan.py` |
| Fragment size, native | 1 GiB | `plan.py` |
| Durable cut | `lag_ms` 1000; `lag_bytes` = owners x fragment bytes | `plan.py` |
| Owner WAL file | 1 GiB | `plan.py` |
| Load mix | transfer object, 100 % | `plan.py` |
| Zone | `us-central1-a` | same zone as campaign 1; no cross-zone egress |
| Price basis | on-demand, Linux, no sustained-use discount, no CUD | conservative |

**Why 1 GiB minus 4 KiB.** Sui production uses 1 GiB fragments. The engine refuses a remote
fragment of 1 GiB or more ("leased live extents must be smaller than 1 GiB"). The harness uses the
largest 4 KiB-aligned value below 1 GiB. Native stores keep 1 GiB. State this in every report.

## 3. Workload and bytes per transaction

### 3.1 Write bytes

| source | store/perpetual | checkpoints | epoch (native) | total | note |
|---|---:|---:|---:|---:|---|
| Mainnet sample, 24,000 checkpoints, 29.2 tx/checkpoint | 6.2 KB/tx | 5.1 KB/tx | 0.06 KB/tx | **11.3 KB/tx** | `SUI-MAINNET-NATIVE-VS-DISTRIBUTED-READS-2026-12-01.md` §2.1 |
| Local steady state, 170 TPS phase | — | — | — | **19.1 KB/tx** | 936 MB issued writes / 48,960 tx on one validator; includes native-only stores, so it is an upper bound |

The low case is the mainnet-derived split. The high case applies the local measured ratio to the
two remote stores. It over-counts consensus and index bytes. Use the high case for disk and
network sizing.

| rate | low, MB/s | high, MB/s | high, Gbit/s | checkpoints/s | high bytes per checkpoint |
|---:|---:|---:|---:|---:|---:|
| 6,000 TPS | 67.8 | 114.6 | 0.92 | 4 | 28.7 MB |
| 8,500 TPS | 96.1 | 162.4 | 1.30 | 4 | 40.6 MB |

**Consequence.** The Sui validator guidance of 1 Gbps is not sufficient for the high case at
8,500 TPS: the write stream alone is 1.30 Gbit/s. The validator-to-owner link must be 10 Gbps
class, or the run must accept the low case. This plan uses the N2 32 Gbps network tier. It also
gives the RDMA alternative.

### 3.2 Run duration

Base: two phases of **2 h** each (7,200 s), plus warmup and setup. Extended: two phases of **3 h**
each. The paper says "hours"; 2 h per phase is the minimum that reaches a steady state and fills
the owners.

| duration | transactions at 6,000 | at 8,500 | total |
|---:|---:|---:|---:|
| 2 h per phase | 43.2 M | 61.2 M | 104.4 M |
| 3 h per phase | 64.8 M | 91.8 M | 156.6 M |

## 4. Owner sizing

Owner disk holds only values for the two remote stores. The split is 54.9 % store and 45.1 %
checkpoints (mainnet value bytes). Add 10 % for file granularity, one open 1 GiB fragment per
owner, and filesystem overhead.

| case | store TB | checkpoints TB | total TB | store + 10 % | checkpoints + 10 % |
|---|---:|---:|---:|---:|---:|
| 2 h, low | 0.65 | 0.53 | 1.18 | 0.72 | 0.58 |
| 2 h, high | 1.09 | 0.90 | 1.99 | **1.20** | **0.99** |
| 3 h, low | 0.97 | 0.80 | 1.77 | 1.07 | 0.88 |
| 3 h, high | 1.64 | 1.35 | 2.99 | **1.80** | **1.49** |

Local SSD comes in 375 GiB devices. Valid device counts for N2 are fixed sets, not any number.

| run | store owner | checkpoint owner | reason |
|---|---|---|---|
| 2 h per phase | **4 devices = 1.5 TB** | **4 devices = 1.5 TB** | 1.20 TB and 0.99 TB fit with 20 % and 34 % spare |
| 3 h per phase | **8 devices = 3.0 TB** | **8 devices = 3.0 TB** | 1.80 TB and 1.49 TB fit; 4 devices do not fit the store |

Owner CPU is light: about 0.08 core per owner at about 95,000 puts/s. Owner memory is page cache
for the WAL. `n2-standard-4` (4 vCPU, 16 GB) is sufficient. It is a small N2 shape that can attach 8
local SSD devices (N2 with 2-10 vCPU allows 1, 2, 4, 8, 16 or 24 devices).

Owner write throughput at 8,500 TPS, high case: 89 MB/s to the store owner and 73 MB/s to the
checkpoint owner. Four local SSD devices can carry this, but N2 needs 24 vCPU to reach the table
maximum (1.4 GB/s write, 360k write IOPS). A 4-vCPU owner is below that table figure. The required
rate is well below the device limit, so disk is not the expected limit [INFERENCE]. The network
is.

## 5. Variant A: one validator, 6,000 then 8,500 TPS

### 5.1 Machine list

| role | count | machine | vCPU / RAM | local SSD | network | USD/h each |
|---|---:|---|---|---|---|---:|
| validator + coordinator index | 1 | `n2-standard-48` | 48 / 192 GB | 16 x 375 GiB = 6 TB | 32 Gbps tier | 2.988 |
| owner, `store/perpetual` | 1 | `n2-standard-4` | 4 / 16 GB | 4 x 375 GiB = 1.5 TB | 32 Gbps tier | 0.359 |
| owner, `checkpoints` | 1 | `n2-standard-4` | 4 / 16 GB | 4 x 375 GiB = 1.5 TB | 32 Gbps tier | 0.359 |
| fullnode + stress RPC | 1 | `n2-highmem-16` | 16 / 128 GB | 16 x 375 GiB = 6 TB | 32 Gbps tier | 1.706 |
| load client | 3 | `n2-standard-8` | 8 / 32 GB | none | 32 Gbps tier | 0.389 |
| **total** | **7 hosts** | | | | | **6.577** |

The validator meets the Sui suggestion of 24 physical cores / 48 virtual cores, 128 GB and 4 TB
NVMe ([validator requirements](https://docs.sui.io/operators/validator/validator-config)). It has
more RAM and disk than the minimum. The fullnode meets the Sui fullnode suggestion of 16 vCPU,
128 GB and 4 TB NVMe
([fullnode requirements](https://docs.sui.io/operators/full-node/sui-full-node)).

### 5.2 Placement

| component | native arm | mixed arm |
|---|---|---|
| coordinator index | validator local disk | validator local disk |
| `store/perpetual` values | validator local disk | owner 1, NVMe-oF over TCP |
| `checkpoints` values | validator local disk | owner 2, NVMe-oF over TCP |
| epoch store (`store/epoch_*`) | validator local disk, TideHunter native | same |
| committee, consensus, JSON-RPC index, RPC store | validator local disk, RocksDB upstream | same |
| fullnode | separate host, all stores local | separate host, all stores local |

The plan moves only the two unbounded TideHunter stores. `store/epoch_*` is also TideHunter and
stays native local. The committee, consensus, JSON-RPC index and RPC store are not TideHunter
stores and stay on upstream RocksDB. This matches the fork annotations
(`cfg_attr(tidehunter, tidehunter)` in `authority_store_tables.rs`,
`authority_per_epoch_store.rs` and `checkpoints/mod.rs`).

The fullnode stays native in both arms. It is the stress RPC entry point and must not compete with
the validator for CPU or disk. The harness always starts a fullnode because `sui-benchmark` builds
a `FullNodeProxy` and a `LocalValidatorAggregatorProxy`.

### 5.3 Load and clients

| item | value |
|---|---|
| phases | warmup 600 s at 3,000 TPS; phase 1 7,200 s at 6,000 TPS; phase 2 7,200 s at 8,500 TPS |
| mix | transfer object, 100 % |
| in-flight ratio | 4 (24,000 at 6,000; 34,000 at 8,500) |
| workers per client | 8 |
| client threads per client | 8 |
| clients | 3, each with one third of the target |
| client CPU check | 0.17 core at 170 TPS on the local host, about 1,000 TPS/core; 24 vCPU gives 2.8x headroom at 8,500 TPS [INFERENCE] |
| local E4 calibration | 500 then 708 TPS on the one-validator network; the cloud run uses 6,000 then 8,500 |

The harness currently runs one `stress` process (`CLIENT_PROCESSES = 1`). Three clients need a
small runner change (launch gate L1). If that change is not ready, use one `n2-standard-16` client with 64
client threads and accept the risk that one process cannot reach 8,500 TPS.

### 5.4 Commands (shape only)

```bash
# Genesis, once. A 24 h epoch prevents an epoch change during the 4 h run.
sui genesis --force --committee-size 1 --epoch-duration-ms 86400000 \
  --working-dir <workdir>/data/genesis

# Mixed arm on the validator host. Owners run on their own hosts.
# Local E4 uses --targets 500,708; this cloud command uses the paper targets.
python3 experiments/sui-tps/run.py --mode mixed --root --allow-unlocked \
  --bin-dir <bin> --target-base 6000 --phase-seconds 7200 --mix transfer \
  --committee-size 1 --epoch-duration-ms 86400000 \
  --sui-commit <sha> --engine-snapshot <rev>
```

The harness is single-host today. The cloud run needs the multi-host runner in launch gate L4. The command
above documents the plan; it does not run across hosts as written.

## 6. Variant B: mainnet fullnode catch-up and live follow

### 6.1 Machine list

| role | count | machine | vCPU / RAM | local SSD | USD/h each |
|---|---:|---|---|---|---:|
| mainnet fullnode | 1 | `n2-highmem-16` | 16 / 128 GB | 16 x 375 GiB = 6 TB | 1.706 |
| owner, `store/perpetual` | 1 | `n2-standard-4` | 4 / 16 GB | 8 x 375 GiB = 3 TB | 0.523 |
| owner, `checkpoints` | 1 | `n2-standard-4` | 4 / 16 GB | 8 x 375 GiB = 3 TB | 0.523 |
| read client (optional) | 1 | `n2-standard-8` | 8 / 32 GB | none | 0.389 |
| **total** | **4 hosts** | | | | **3.140** |

The owners use 8 devices because the formal snapshot writes the full live object set through
`store/perpetual`: 200 GB at once, plus the live tail. Three TB gives room for a second restore
attempt and for the checkpoint owner.

### 6.2 Snapshot source

| item | value |
|---|---|
| primary source | free formal snapshot bucket, `https://formal-snapshot.mainnet.sui.io` |
| genesis blob | `https://github.com/MystenLabs/sui-genesis/raw/main/mainnet/genesis.blob` |
| command | `sui-tool download-formal-snapshot --latest --genesis <genesis.blob> --network mainnet --path <db> --num-parallel-downloads 50 --no-sign-request` |
| alternative | Requester Pays GCS `gs://mysten-mainnet-formal/` or S3 `s3://mysten-mainnet-formal/` |
| retention | about the last 60 epochs on mainnet; check the live manifest before booking |
| size | about 175 GB for epoch 1280 on 2026-10-15; plan **200 GB** and recheck the manifest [INFERENCE: size grows] |
| download time | 27 min at 1 Gbps, 3 min at 10 Gbps, if the source keeps up |
| restore verification | `sui-tool` checks the snapshot against the committee commitment by default |

Testnet is the fallback when mainnet protocol drift blocks the fork: use `--network testnet`, the
testnet genesis blob and `https://formal-snapshot.testnet.sui.io`. Testnet retains about 90
epochs, more than mainnet's 60.

Sources: [Database Snapshots](https://docs.sui.io/operators/snapshots),
[Available Data Stores](https://docs.sui.io/operators/data-management/available-data-stores).
The 175 GB figure is a third-party count of the epoch 1280 manifest
([PowerDedi, 2026-10-17](https://powerdedi.com/blog/sui-node-requirements)). It is not an official
Sui size statement.

### 6.3 Arms and sequence

| step | native arm | mixed arm |
|---|---|---|
| 1 | fresh DB path, download formal snapshot | fresh DB path, download formal snapshot |
| 2 | restore into a local TideHunter store | restore into a local coordinator with owners already open |
| 3 | start `sui-node`, follow live checkpoints 3 h | start `sui-node`, follow live checkpoints 3 h |
| 4 | collect metrics, stop, delete DB | collect metrics, stop, delete DB |

Each arm: 0.5 h download, 1.5 h restore and verify, 3 h follow, 1 h setup and teardown = **6 h**.
Two arms = **12 h** per host. Run the arms sequentially on the same hosts. A parallel run doubles
the host count and does not shorten the critical path much.

The fullnode must run the same protocol version as mainnet. The local fork reports Sui 1.80.0
(`measured-native-02c-agg/results.json`). Mainnet in December 2026 is later. Rebase and qualify
before booking (risk 6).

### 6.4 What variant B measures

Variant B is a correctness and read-latency arm, not a throughput arm. Mainnet live follow is
about 100-200 TPS [INFERENCE: 29.2 tx/checkpoint x 4 checkpoints/s in the mainnet sample]. It measures:

- formal snapshot restore time into a TideHunter store, native and mixed;
- catch-up checkpoint rate and lag after the restore;
- live-follow checkpoint age and settlement latency;
- read latency and owner traffic during follow;
- whether mixed placement survives an upstream fullnode workload.

## 7. Variant C: four validators (optional)

### 7.1 Machine list

| role | count | machine | local SSD | USD/h each |
|---|---:|---|---|---:|
| validator + coordinator index | 4 | `n2-standard-48` | 16 x 375 GiB = 6 TB | 2.988 |
| owner, `store/perpetual` | 4 | `n2-standard-4` | 4 x 375 GiB = 1.5 TB | 0.359 |
| owner, `checkpoints` | 4 | `n2-standard-4` | 4 x 375 GiB = 1.5 TB | 0.359 |
| fullnode + stress RPC | 1 | `n2-highmem-16` | 16 x 375 GiB = 6 TB | 1.706 |
| load client | 4 | `n2-standard-8` | none | 0.389 |
| **total** | **17 hosts** | | | **18.082** |

Four clients give 32 vCPU and 3.8x headroom at 8,500 TPS. The committee is a private network with
`--committee-size 4`. Each validator provisions its own two owners, so startup is staggered: one
validator opens its remote stores before the next starts. This avoids the local failure where
four coordinators provisioned at once and hit the 120 s remote-operation deadline
(`measured-mixed-02c/logs/validator-0.log`: "remote operation deadline expired").

### 7.2 Why optional

Variant C adds committee and cross-validator traffic, but it does not add a new storage question.
Run it only after variant A passes and only if the budget allows. It is the closest local shape to
the paper's 4-validator topology.

## 8. Cost

### 8.1 Unit prices

| item | USD/h | source |
|---|---:|---|
| `n2-standard-48` (48 vCPU, 192 GB) | 2.3308 | [CloudPrice n2-standard-48](https://cloudprice.net/gcp/compute/instances/n2-standard-48) |
| `n2-standard-4` (4 vCPU, 16 GB) | 0.1942 | [CloudPrice n2-standard-4](https://cloudprice.net/gcp/compute/instances/n2-standard-4) |
| `n2-standard-8` (8 vCPU, 32 GB) | 0.3885 | [CloudPrice n2-standard-8](https://cloudprice.net/gcp/compute/instances/n2-standard-8) |
| `n2-highmem-16` (16 vCPU, 128 GB) | 1.0481 | [CloudPrice n2-highmem-16](https://cloudprice.net/gcp/compute/instances/n2-highmem-16) |
| Local SSD, 375 GiB device | 0.0411 | $0.08/GiB-month, [GCP disk pricing](https://cloud.google.com/compute/disks-image-pricing#localssdpricing) |
| `z4m-highmem-16` including 14 TB local SSD | 3.2871 | campaign 1 `budget.json`; [GCP storage-optimized pricing](https://cloud.google.com/products/compute/pricing/storage-optimized) |
| `z4m-highmem-32` including 28 TB local SSD | 6.5742 | `experiments/gcp-rdma/manual_campaign.py` rate table; [GCP storage-optimized pricing](https://cloud.google.com/products/compute/pricing/storage-optimized) |

### 8.2 TCP, base 2 h phases (6 h for A, 7 h for C, 12 h for B)

| variant | hosts | host-hours | modeled USD | + boot disk, IP, artifacts | approval cap (+15 %) |
|---|---:|---:|---:|---:|---:|
| A | 7 | 42 | 39.46 | 41.5 | **50** |
| B (2 arms) | 4 | 48 | 33.74 | 35.7 | **45** (free snapshot) |
| B with GCS egress | 4 | 48 | 33.74 + 48.0 egress | 83.7 | **97** |
| C | 17 | 119 | 126.56 | 131.1 | **155** |

### 8.3 TCP, extended 3 h phases (8 h for A, 9 h for C, 16 h for B)

Owners need 8 local SSD devices (3 TB), so the owner rate rises from 0.359 to 0.523 USD/h.

| variant | hosts | host-hours | modeled USD | approval cap (+15 %) |
|---|---:|---:|---:|---:|
| A | 7 | 56 | 55.24 | **66** |
| B (2 arms) | 4 | 64 | 50.24 | **61** (free snapshot) |
| C | 17 | 153 | 174.59 | **210** |

### 8.4 RDMA alternative, base 2 h phases

RDMA needs z4m hosts on the Falcon network, one zone, and a compact placement policy with
`maxDistance <= 3`. The 14 TB local SSD is mandatory on every z4m host, so the owners pay the
same storage premium as the validator. Two RDMA shapes are quoted:

- **RDMA minimum:** z4m-highmem-16 everywhere. The validator has 16 vCPU and 122 GB. This is below
  the Sui 24-core suggestion, close to the 128 GB RAM suggestion (122 GB), and meets the 4 TB
  disk suggestion (14 TB).
- **RDMA Sui-sized:** z4m-highmem-32 validator (32 vCPU, 244 GB, 28 TB) and z4m-highmem-16 owners.

| variant | RDMA minimum USD/h | modeled USD | cap | RDMA Sui-sized USD/h | modeled USD | cap |
|---|---:|---:|---:|---:|---:|---:|
| A | 12.732 | 76.4 | **91** | 16.020 | 96.1 | **115** |
| B (2 arms, 12 h) | 10.250 | 123.0 | **145** | 13.537 | 162.4 | **190** |
| C | 42.705 | 299.0 | **350** | 55.853 | 391.0 | **455** |

RDMA cost is dominated by the mandatory 14 TB SSD on each owner. For variant A the RDMA premium is
about 2.0x the TCP cost (minimum) or 2.4x (Sui-sized). For variant C it is 2.4x to 3.1x.

Host-hours are the same as the TCP tables because the host counts and durations do not change:
A 42, B 48, C 119 for the base; A 56, B 64, C 153 for the extended run.

### 8.5 What the caps include and exclude

Included: compute, local SSD, a 100 GB boot disk per host, one external IP per host, and a small
artifact allowance. Excluded: GCS snapshot egress (shown separately), Cloud NAT if no external
IPs are used, persistent disk beyond the boot disk, artifact retention beyond the campaign, and
taxes. Sustained-use discounts are not applied; a 6-8 h run earns little or none.

## 9. Metrics

| group | metric | source |
|---|---|---|
| load | achieved TPS, submitted TPS, error %, mean in-flight | `stress` `/metrics` and `--benchmark-stats-path` JSON |
| latency | client p50/p90/p99 and raw bucket intervals | `latency_s` histogram |
| finality | settlement p50/p99 per transaction type | `transaction_driver_settlement_finality_latency` |
| checkpoint | last executed checkpoint, age p50/p99, exec TPS | node metrics |
| validator disk | device read/write MB/s, IOPS, await, utilisation | `/sys/block/*/stat`, `iostat` |
| validator process | CPU cores, RSS, `/proc/<pid>/io` read/write | `proc_sampler` |
| owner | rchar/wchar MB/s, CPU cores, RSS | `/proc/<pid>/io`, `/proc/<pid>/status` |
| network | tx/rx bytes per interface, retransmits | `/proc/net/dev`, `ethtool -S` |
| host gate | swap in/out, memory PSI, CPU PSI, MemAvailable | `metrics.py` host sampler |
| per store | read calls/s, read keys/s, published batches/s, owner bytes | `tidehunter_*` adapter counters |

Report native and mixed side by side. Report the mixed/native ratio for throughput, p99 latency
and checkpoint age. Mark a phase INVALID when the host gate fires; print the numbers anyway.

### 9.1 Pass criteria

| criterion | threshold |
|---|---|
| achieved TPS | at least 97 % of the target in each phase; otherwise report the ceiling, do not call it a pass |
| error rate | below 0.1 % |
| host gate | no sustained swap, memory PSI some avg10 <= 5 %, CPU PSI some avg10 <= 20 %, MemAvailable >= 2 GiB |
| mixed versus native throughput | ratio >= 0.95 |
| mixed versus native p99 latency | ratio <= 1.10 |
| mixed versus native checkpoint age | ratio <= 1.10 |
| owner CPU | <= 0.2 core per owner |
| owner disk | < 70 % utilisation |
| validator CPU | < 80 % of all threads |

## 10. Durations and schedule

| variant | setup | warmup | phase 1 | phase 2 | teardown | wall | billed |
|---|---:|---:|---:|---:|---:|---:|---:|
| A | 1.0 h | 0.17 h | 2 h | 2 h | 0.5 h | 5.7 h | 6 h |
| B, per arm | 0.5 h | — | restore 1.5 h | follow 3 h | 1.0 h | 6 h | 6 h |
| C | 1.5 h | 0.17 h | 2 h | 2 h | 0.5 h | 6.2 h | 7 h |

Order of work: variant A native, variant A mixed, variant B native, variant B mixed, then variant
C if approved. Run native and mixed arms with the same genesis, the same `sui-node` sha256 and the
same engine snapshot. Record both hashes in `results.json` and compare them before analysis.

## 11. Risks

| # | risk | effect | mitigation |
|---|---|---|---|
| 1 | One `stress` process cannot reach 6,000/8,500 TPS | phase misses target; result is a client ceiling, not a storage result | L1: three or four client processes with per-client target split and aggregate metrics |
| 2 | Owner link is 1 Gbps | high case needs 1.30 Gbit/s at 8,500 TPS; writes queue, latency rises | use the N2 32 Gbps tier; measure tx bytes; RDMA option |
| 3 | NVMe-oF over TCP costs CPU on 4-vCPU owners | owner becomes the bottleneck | owner CPU is 0.08 core at 95k puts/s; measure; move to 8 vCPU or RDMA if needed |
| 4 | Local SSD is ephemeral | data lost on stop or host error; no restart mid-run | copy results and reports before teardown; no stop/start during a phase |
| 5 | Local SSD or z4m quota is short | launch fails or is partial | check `CPUS`, `LOCAL_SSD_TOTAL_GB`, family quota and z4m capacity before booking |
| 6 | Sui fork is behind mainnet | fullnode cannot connect; variant B invalid | rebase to the current mainnet release and qualify a fullnode before booking |
| 7 | Formal snapshot is larger than 200 GB | restore overruns the disk or the window | read the live manifest on the day; 6 TB fullnode disk gives room |
| 8 | `sui-tool` restore into TideHunter is unproven | variant B mixed arm cannot start | L2: build `sui-tool` from the fork and prove native and mixed restores on one host |
| 9 | Concurrent owner provisioning hits the 120 s deadline | mixed arm fails at open | stagger validator startup; one validator opens its stores before the next starts |
| 10 | Fullnode competes with the validator | CPU and disk contention distorts the result | fullnode on its own host; keep it native in both arms |
| 11 | Epoch change during the run | extra epoch writes and a committee reconfiguration | set epoch duration to 24 h for A and C |
| 12 | Mainnet live follow is light | variant B does not exercise 6,000 TPS | treat B as correctness and read latency; do not compare its TPS to A |
| 13 | Cross-zone or internet egress | unexpected cost | one zone; free R2 snapshot; no cross-zone traffic |
| 14 | 12 z4m hosts do not fit one placement group | RDMA variant C cannot launch | check capacity first; fall back to TCP for C |

## 12. Local prerequisites (E1-E4)

The labels and scope below are the canonical campaign gates:
E1 native, E2 mixed, E3 paper driver, E4 one-validator network. They must pass before any cloud
booking. Each gate produces an artifact under `scratch/SuiTps/runs` or the paper-driver output
directory.

### E1: gated native run at 120/170 TPS, with host saturation assessment

- Run the native placement on the 4-validator local network at the local base: 120 TPS, then
  170 TPS, with the same genesis and the same `sui-node` sha256 as E2.
- Both phases complete and the host saturation assessment is explicit: per-core busy fraction,
  load average, `MemAvailable`, swap in/out, CPU and memory PSI, per-device utilisation and await.
- A phase that trips the host gate is INVALID. Report the numbers either way. A swap-out finding
  in p2 is a gate failure even when the TPS target is met. The 2026-12-02 native run showed
  swap-out in p2; E1 stays open until the assessment rules the phase valid or the run repeats on
  a quieter host.
- Current evidence: `measured-native-02c-agg` completes both phases at 120.2 and 169.0 TPS with
  the 4-validator native arm. The saturation table must be extracted into the gate artifact.
- Artifact: `results.json`, `report.md` and a one-page saturation table for both phases.

### E2: gated mixed run at 120/170 TPS, with report

- Run the mixed placement on the 4-validator local network with `store/perpetual` and
  `checkpoints` on the validator's owners.
  The per-epoch store stays native local; committee, consensus, JSON-RPC index and RPC store stay
  on upstream RocksDB.
- Use 1 GiB fragments. The remote fragment is 1 GiB - 4 KiB because the engine rejects exact
  1 GiB. Owner WAL file is 1 GiB. `durable_cut` is `lag_ms` 1000 and `lag_bytes` = owners x
  fragment bytes.
- One owner process per remote store (two per validator), staggered validator startup.
- Both phases complete, the host gate does not fire, and owner bytes are attributed per store.
- Current evidence: `shakedown-mixed-8` passed one 120 TPS phase with the two remote stores and
  16 owner processes. `measured-mixed-02c` failed at open with "remote operation deadline
  expired" because four coordinators provisioned at once. The 170 TPS mixed phase is not yet
  proven.
- Artifact: `results.json`, `report.md` and the per-store owner byte table. The genesis and
  `sui-node` hashes must match E1.

### E3: local distributed paper-driver run (5 owners, small dataset)

- Run the paper driver (`benchmarks/paper-benchmark`) against the distributed backend with
  5 loopback owners on the local host.
- Use the small gate dataset: 8 GiB, 1 KiB values. Do not use the 1 TiB Campaign 2 dataset. The
  purpose is to prove the driver, owner fan-out, metrics and teardown on the distributed path,
  not to measure capacity.
- Complete a fill and one measured phase. The report lines must parse, and the owner receipts
  must show the native tier and 1 GiB fragments.
- This is the same gate as Campaign 2 E3. One pass serves both plans.
- Artifact: the paper-driver report and its config, with the engine revision.

### E4: one-validator network variant (native versus mixed, recalibrated r)

- Build a one-validator private network (`sui genesis --committee-size 1`). Run native and mixed
  arms with the same genesis and the same `sui-node` sha256.
- Recalibrate `r` to the one-validator host. Do not reuse the 4-validator 120/170 base. The
  2026-12-02 calibration set **r = 500 TPS** and the second phase to **708 TPS**: the
  one-validator native arm reached 499.4 TPS at a 500 TPS target with 0 errors
  (`scratch/SuiTps/runs/c1-calib-native/report.md`). Use 500 and 708.
- This pair is the primary local comparison for Campaign 3 variant A. Both arms complete both
  phases; the host gate does not fire.
- Artifact: `results.json` and `report.md` for both arms, plus the calibration note that fixes
  `r`.

## 13. Launch gates (L1-L4)

These gates are about the cloud run, not the local correctness of the storage path. They can run
after E1-E4 and before the spend.

### L1: client fan-out and aggregation

- The harness runs one `stress` process today (`CLIENT_PROCESSES = 1`). Add N client processes,
  each with its own target share, metrics port and stats file; aggregate the phase result.
- Prove the fan-out on one host at 2x the local base (240/340 TPS) with 3 processes, or show that
  one process on a 16-vCPU host holds 8,500 TPS.
- Record client CPU per 1,000 TPS and the achieved/target fraction.
- Artifact: a fan-out report and the new `plan.py`/`run.py` unit tests.

### L2: formal snapshot restore into TideHunter

- Build `sui-tool` from the fork. Prove a formal snapshot restore into a TideHunter store, native
  and mixed, on one host.
- Use the mainnet formal snapshot and the mainnet genesis blob. Record download time, restore
  time, verified bytes and peak disk.
- Artifact: a restore smoke-test report for both placements.

### L3: guest image qualification

- Qualify the guest image on both machine families: `nvme-tcp` and `nvmet-tcp` on N2, `irdma` and
  the Falcon device on z4m. Record the kernel and module versions.
- Confirm the image boots on `n2-standard-48`, `n2-standard-4`, `n2-standard-8` and
  `n2-highmem-16`, and on `z4m-highmem-16` and `z4m-highmem-32`.
- Artifact: an image qualification receipt with the module list and a boot test per shape.

### L4: multi-host runner and dry run

- The harness is single-host: `127.0.0.1`, local processes, local `nsenter`. Add a multi-host
  runner that generates genesis and configs once, copies binaries and configs to each host,
  starts owners then validators (staggered), then the fullnode and clients, scrapes metrics over
  the network, collects artifacts, and stops only its own resources.
- Reuse `experiments/sui-checkpoint/cloud_node.py` and the `experiments/gcp-rdma` fleet tooling;
  do not write a second cloud convention.
- Dry-run the variant A, B and C plans. The dry run must print the machine list, owner slots,
  ports, phases, target per client and the cost line. It must not create a resource.
- Artifact: a dry-run JSON for each variant and a lifecycle test report.

## 14. Sources

| # | source | use |
|---|---|---|
| 1 | [Sui validator requirements](https://docs.sui.io/operators/validator/validator-config) | 24 cores, 128 GB, 4 TB NVMe, 1 Gbps |
| 2 | [Sui fullnode requirements](https://docs.sui.io/operators/full-node/sui-full-node) | 16 vCPU, 128 GB, 4 TB NVMe; disk growth and pruning |
| 3 | [Sui database snapshots](https://docs.sui.io/operators/snapshots) | formal snapshot restore command and verification |
| 4 | [Sui available data stores](https://docs.sui.io/operators/data-management/available-data-stores) | bucket names, retention, Requester Pays |
| 5 | [Sui storage](https://docs.sui.io/develop/sui-architecture/sui-storage) | mainnet disk sizes (secondary summary) |
| 6 | [PowerDedi Sui node requirements, 2026-10-17](https://powerdedi.com/blog/sui-node-requirements) | 175 GB formal snapshot at epoch 1280 [INFERENCE for December] |
| 7 | [GCP disk pricing](https://cloud.google.com/compute/disks-image-pricing#localssdpricing) | local SSD $0.08/GiB-month in Iowa |
| 8 | [GCP local SSD limits](https://docs.cloud.google.com/compute/docs/disks/local-ssd#choose_number_local_ssds) | valid device counts per N2 shape |
| 9 | [CloudPrice n2-standard-48](https://cloudprice.net/gcp/compute/instances/n2-standard-48) | 2.3308 USD/h |
| 10 | [CloudPrice n2-standard-4](https://cloudprice.net/gcp/compute/instances/n2-standard-4) | 0.1942 USD/h |
| 11 | [CloudPrice n2-standard-8](https://cloudprice.net/gcp/compute/instances/n2-standard-8) | 0.3885 USD/h |
| 12 | [CloudPrice n2-highmem-16](https://cloudprice.net/gcp/compute/instances/n2-highmem-16) | 1.0481 USD/h |
| 13 | [GCP storage-optimized pricing](https://cloud.google.com/products/compute/pricing/storage-optimized) | z4m price basis |
| 14 | `experiments/gcp-rdma/budget.json`, `manual_campaign.py` | z4m-highmem-16 at 3.287109973 USD/h and z4m-highmem-32 at 6.574219945 USD/h, both with local SSD |
| 15 | `papers/Tidehunter-2026-v2.pdf` §6.4, Figures 11-13 | 6,000 then 8,500 TPS, 150-machine cluster |
| 16 | `scratch/Wave3/locality/SUI-MAINNET-NATIVE-VS-DISTRIBUTED-READS-2026-12-01.md` | per-store value bytes, 11.3 KB/tx |
| 17 | `scratch/SuiTps/runs/measured-native-02c-agg/results.json` | 19.1 KB/tx local steady state |
| 18 | `experiments/sui-tps/plan.py`, `run.py`, `README.md` | geometry, placement, phases, client limit |
| 19 | `docs/distributed/GCP_RDMA_MINIMUM_ACCESS.md` | Falcon network, placement, permissions |
