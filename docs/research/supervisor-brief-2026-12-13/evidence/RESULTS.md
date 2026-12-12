# Fair campaign: distributed TideHunter vs native TideHunter

Status: **campaign complete; all windows analysed.** Windows 1, 2 and 3 are the
distributed 1-owner, 2-owner and 5-owner arms (99/99 cells); windows 4 and 5
are the native arm (92/92 cells, of which 12 Q6 replay cells ran in the
remainder window out15). No planned cell is missing.

Plan: `experiments/kv-comparison/fair_campaign.py` (profile `cloud-fit`, option D)
and `local://FAIR-BENCHMARK-PLAN.md`. Option D executed Q1 at c1 only (c4/c8
dropped), the Q2 ladder 10k/50k/100k (20k dropped), Q5 at batch 32/256 in closed
loop only, Q6 at pipeline depth 1/2/4/8, and the pack arm; Q3 and Q4 were
dropped.

## Method

- One repetition per cell. Every run is reported; no pooling. Timing standard
  deviations are within-case population values, not run-to-run variability.
- Contract in every cell: RF1 (no replication) and a page-cache acknowledgement,
  not an fsync-durable acknowledgement. Verbatim `acknowledgement` values:
  "RF1 complete batch and all earlier batches appended to the configured owner
  Value-WAL (page cache); background fsync, explicit flush; no replication" for
  the synthetic rows, and "leased extent: page-cache write" for the Q6 rows.
  The `ack_contract=synced` column is the harness tier label; it does not mean
  fsync durability. The native twins must run this same tier.
- Topology: coordinator host + N owner hosts. Window 1: N = 1, 2 hosts; window 2:
  N = 2, 3 hosts; window 3: N = 5, 6 hosts; window 4: native, 1 host.
- Percentiles are exact nearest-rank order statistics from the per-operation
  `samples.csv` rows (`analyze.SampleStream`, nearest rank, index `ceil(N*q)-1`;
  `focused_analysis.device_quantile` applies the same rule); `comparison.csv`
  matches them and the exporter raises on a mismatch. All 57 window-1, 36
  window-2 and 39 window-3 rows report `measurement_rows_complete=True`; the
  76 completed window-4 rows do too (28 planned rows are `not_run`), and the
  16 window-5 cells are rebuilt from `samples.csv` with the same rule because
  that export has no `comparison.csv`. The
  `summary.json` `*_upper_bound_ns` fields and the per-second `rate-trace.csv`
  latency columns are base-2 histogram ceilings and are not used in any latency
  column; the rate trace is used only for completion counts.
- Closed loop: one call in flight per caller thread. Point is a service-cost point.
- Every Q1 cell measures 1,000,000 operations; `get_many`-32 divides by width
  (31,250 calls of 32 keys). Q5 measures 1,000,000 keys per shape (31,250 batches
  of 32; 3,906 batches of 256).
- Open loop: fixed offered rate for 60 s after warm-up; a cell is steady when the
  second-half completion rate is within 20% of the first half.
- Capacity: highest offered rate with 0 rejections and response p99 at or below
  the target. Both the 1 ms and the 5 ms targets are evaluated.
- CPU per operation is measured process CPU over the measurement interval, summed
  over the coordinator (`client`) and owner (`storage-*`) cgroups, divided by the
  operation count. The scope includes driver, oracle and gate overlap, so it is an
  upper bound on the engine cost, not an isolated engine measurement.
- Cache state is measured, not assumed: coordinator explicit caches, the owner
  read-source qualification (`live_nvme_measurement_qualification`,
  `cache_served_all_reads`), the OS-cache and engine-cache gate flags, and the
  owner block-device read delta are reported for every read cell.
- Host setup (all distributed windows): GCP `us-central1-a`, `z4m-highmem-16`
  (16 vCPU; 124,928 MiB nominal, `MemTotal` 125,178,612 kB = 119.4 GiB physical
  RAM in window 1 and 125,178,592 kB in windows 2 and 3, from the `host_setup`
  cells; window 4 reports 125,178,604 kB),
  with a
  16,384 MiB service cgroup limit per host (`MemoryMax=17179869184` in
  `client-final-unit.json` and `server-proofs/start-0.json`; the same value is
  `fleet.client_memory_mib` / `server_memory_mib`). The machine type bundles 1
  local SSD (NVMe). Evidence also gives Intel
  Xeon Platinum 8581C, Rocky Linux 9.8 (Blue Onyx), `run_root_fstype=ext4`, and
  the kernel below. Window 1: kernel
  `5.14.0-687.49.1+2.1.el9_8_ciq.x86_64`, image
  `bench-img-3012611b9ce24218`, placement `max_distance=1` (both hosts in the
  same block/subblock), fleet `bench-d33339c4b2fb4c3b`. Control transport is
  `tcp` with `mutual_tls` (`receipt.json` `owner_transport` /
  `owner_transport_security_label`); the owner data path is `rdma`
  (`live-nvme-expected.json` `transport`) to the kernel NVMe-oF target.
- Desktop numbers are not used anywhere in this report.

## Windows

| Window | Arm | Owners | Cells | Spend USD | Status |
|---|---|---:|---:|---:|---|
| 1 | distributed, `bench-d33339c4b2fb4c3b` | 1 | 43/43 | 32.26 | complete; export failed after the last cell, results salvaged (43/43 receipts) |
| 2 | distributed, `bench-7e2c18d4f5e04fd6` | 2 | 27/27 | 28.33 | complete 09:33-12:18 UTC; normal controller export |
| 3 | distributed, `bench-8244fe8b0f894b33` | 5 | 29/29 | 69.79 | complete 12:34-15:50 UTC; guest export + recovery unit |
| 4 | native, `bench-2b6310b483884dd5` | 0 | 64/64 | 9.05 | complete 16:09-18:54 UTC; 28 planned cells skipped to window 5 |
| 5 | native, `bench-daa8a57224474a03` + `bench-8cff79ab1ebe47c6` | 0 | 28/28 | 9.10 | 16 Q2/Q5 cells in out12/05, 12 Q6 cells in the out15 remainder window; out14 k1-o1 supporting only |
| total | 191/191 cells | | 99 distributed + 92 native | 148.53 | plus USD 5.53 for the pre-option-D window-1 attempts = **USD 154.06** |

Spend is the measured per-host-hour upper bound from `CAMPAIGN-LOG.md`. Window
1: 294.37 min per host (USD 32.26). Window 2: 172.40 min per host (USD 28.33).
Window 3: 3.5385 h on 6 hosts (USD 69.79). Window 4: 2.7545 h on 1 host (USD
9.05). Window 5: 16 Q2/Q5 cells (USD 4.09), the failed package13 remainder (0/12,
USD 0.39), the out14 remainder (1/12, USD 0.39), the out15 remainder (12/12,
USD 1.73) and three requalifications (USD 2.50), total USD 9.10. The campaign
total includes USD 5.53 spent on the pre-option-D window-1 attempts. Each case
includes preload and measurement; the measurement is the per-cell operation
count in the tables. Window 2 native GOs 04/05 are pinned to the window-2 image
receipt.


## Window 1: distributed, 1 owner

Arm: `tidehunter_nvme_rdma`, coordinator + 1 owner, 1 storage SSD. Fleet `bench-d33339c4b2fb4c3b`, placement `max_distance=1`. Control transport `tcp`/`mutual_tls`; owner data path `rdma`. Campaign-log cell span 03:22:55-07:14:03 UTC (3.85 h), including per-cell preload and qualification; the later export attempt failed after 07:14.

Cells: 43; cohorts: q1, q2, q5, q6; backend: tidehunter_nvme_rdma; owners: 1; hosts: 2; sum of measurement windows: 0.50 h; median measurement window 48 s.

### Q1 service cost at c1

Closed loop, one call in flight. Contract: synced acknowledgement, native durability tier, kernel NVMe-oF target, buffered file page cache. API = service time (call duration); resp = arrival to completion; sched = resp - API. Native twin: windows 4-5; see the native comparison.

| B | workload | n | calls/s | API p50 | API p99 | API p999 | resp p50 | resp p99 | resp p999 | sched p50 | sched p99 | sched p999 |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| 64 | read-uniform | 1,000,000 | 18,542.6 | 30.1 | 113.4 | 136.9 | 30.5 | 113.9 | 138.3 | 0.4 | 0.6 | 0.7 |
| 64 | read-zipf | 1,000,000 | 29,192.6 | 29.0 | 106.4 | 166.1 | 29.3 | 107.0 | 170.1 | 0.4 | 0.6 | 0.7 |
| 64 | put-new | 1,000,000 | 21,127.4 | 42.5 | 54.9 | 149.2 | 43.2 | 55.9 | 154.2 | 0.7 | 1.2 | 3.3 |
| 64 | put-pack | 1,000,000 | 21,228.5 | 42.5 | 59.5 | 156.8 | 43.3 | 60.4 | 163.6 | 0.7 | 1.1 | 3.2 |
| 64 | mixed-put | 500,299 | 15,256.8 (mixed, both ops) | 44.3 | 58.4 | 136.5 | 45.2 | 59.5 | 141.6 | 0.9 | 1.3 | 5.6 |
| 64 | mixed-read | 499,701 | 15,256.8 (mixed, both ops) | 51.4 | 386.2 | 629.5 | 52.0 | 387.2 | 634.2 | 0.5 | 0.8 | 1.4 |
| 64 | get_many-32 | 31,250 calls / 1,000,000 keys | 2,793.1 calls/s (89,379.2 keys/s) | 348.4 | 384.1 | 459.6 | 353.8 | 390.6 | 510.7 | 5.3 | 7.4 | 12.7 |
| 512 | read-uniform | 1,000,000 | 18,440.5 | 30.6 | 113.7 | 135.9 | 31.0 | 114.1 | 137.0 | 0.4 | 0.5 | 0.7 |
| 512 | read-zipf | 1,000,000 | 29,060.1 | 28.6 | 108.9 | 172.2 | 29.0 | 109.3 | 176.1 | 0.4 | 0.6 | 0.8 |
| 512 | put-new | 1,000,000 | 21,408.6 | 42.0 | 51.2 | 92.6 | 42.9 | 52.5 | 98.7 | 0.9 | 2.6 | 6.5 |
| 512 | mixed-put | 500,299 | 15,491.4 (mixed, both ops) | 43.6 | 57.7 | 91.5 | 44.7 | 59.1 | 95.6 | 1.1 | 3.1 | 7.0 |
| 512 | mixed-read | 499,701 | 15,491.4 (mixed, both ops) | 51.4 | 358.4 | 591.9 | 51.9 | 360.0 | 597.3 | 0.5 | 0.8 | 1.6 |
| 512 | get_many-32 | 31,250 calls / 1,000,000 keys | 2,796.4 calls/s (89,483.5 keys/s) | 347.5 | 382.5 | 479.8 | 353.8 | 390.4 | 529.2 | 5.9 | 9.8 | 14.2 |
| 1024 | read-uniform | 1,000,000 | 20,939.5 | 29.9 | 111.7 | 129.6 | 30.3 | 112.1 | 131.2 | 0.4 | 0.5 | 0.6 |
| 1024 | read-zipf | 1,000,000 | 28,587.0 | 29.2 | 109.2 | 170.7 | 29.6 | 109.7 | 174.5 | 0.4 | 0.6 | 0.8 |
| 1024 | put-new | 1,000,000 | 20,909.5 | 42.1 | 52.9 | 201.3 | 43.6 | 55.9 | 206.9 | 1.4 | 7.9 | 9.9 |
| 1024 | put-pack | 1,000,000 | 19,428.0 | 42.7 | 64.0 | 181.7 | 44.4 | 65.8 | 185.7 | 1.7 | 2.1 | 6.1 |
| 1024 | mixed-put | 500,299 | 15,360.7 (mixed, both ops) | 43.9 | 57.7 | 152.1 | 45.6 | 60.7 | 161.9 | 1.6 | 9.9 | 10.8 |
| 1024 | mixed-read | 499,701 | 15,360.7 (mixed, both ops) | 51.7 | 372.3 | 590.6 | 52.2 | 373.2 | 597.9 | 0.5 | 0.8 | 1.2 |
| 1024 | get_many-32 | 31,250 calls / 1,000,000 keys | 2,802.8 calls/s (89,689.9 keys/s) | 345.9 | 380.8 | 482.5 | 351.2 | 387.9 | 586.8 | 5.2 | 9.2 | 13.0 |
| 8192 | read-uniform | 1,000,000 | 27,653.1 | 32.6 | 38.0 | 60.3 | 33.0 | 38.4 | 61.2 | 0.4 | 0.5 | 0.6 |
| 8192 | read-zipf | 1,000,000 | 28,832.5 | 31.0 | 36.3 | 58.7 | 31.5 | 36.8 | 59.4 | 0.4 | 0.6 | 0.7 |
| 8192 | put-new | 1,000,000 | 14,279.2 | 59.6 | 75.0 | 200.9 | 63.8 | 80.3 | 210.0 | 4.1 | 10.5 | 11.5 |
| 8192 | mixed-put | 500,097 | 18,330.4 (mixed, both ops) | 60.1 | 74.2 | 100.8 | 64.4 | 79.3 | 107.6 | 4.2 | 10.0 | 11.2 |
| 8192 | mixed-read | 499,903 | 18,330.4 (mixed, both ops) | 33.3 | 46.8 | 172.0 | 33.8 | 47.6 | 178.6 | 0.5 | 0.8 | 1.1 |
| 8192 | get_many-32 | 31,250 calls / 1,000,000 keys | 2,838.7 calls/s (90,838.7 keys/s) | 333.9 | 359.2 | 375.7 | 339.2 | 366.1 | 385.7 | 5.2 | 7.3 | 14.1 |

| B | workload | coord CPU s | owner CPU s | CPU µs/op | owner peak GiB | live reads/op | device reads/op | device writes | cache state |
|---|---|---|---|---|---|---|---|---|---|
| 64 | read-uniform | 14.8 | 0.2 | 15.0 | 16.00 | 1.000 | 0.292 | 221,184 B | live 1.000/op; 0 B engine |
| 64 | read-zipf | 14.5 | 0.2 | 14.6 | 16.00 | 1.000 | 0.024 | 249,856 B | live 1.000/op; 0 B engine |
| 64 | put-new | 35.1 | 14.6 | 49.7 | 16.00 | — | 0.000 | 3.90 GiB | 0 B engine |
| 64 | put-pack | 35.7 | 13.8 | 49.5 | 1.27 | — | 0.000 | 237.3 MiB | 0 B engine |
| 64 | mixed-put | 37.7 | 10.8 | 48.6 | 16.00 | — | 0.000 | 1.96 GiB | 0 B engine |
| 64 | mixed-read | 37.7 | 10.8 | 48.6 | 16.00 | 1.000 | 0.290 | 1.96 GiB | live 1.000/op; 0 B engine |
| 64 | get_many-32 | 6.7 | 0.1 | 217.2 | 16.00 | 32.000 | 9.325 | 200,704 B | live 32.000/call; 0 B engine |
| 512 | read-uniform | 14.8 | 0.3 | 15.1 | 16.00 | 1.000 | 0.292 | 126,976 B | live 1.000/op; 0 B engine |
| 512 | read-zipf | 13.9 | 0.2 | 14.1 | 16.00 | 1.000 | 0.031 | 323,584 B | live 1.000/op; 0 B engine |
| 512 | put-new | 33.5 | 14.2 | 47.7 | 16.00 | — | 0.000 | 3.91 GiB | 0 B engine |
| 512 | mixed-put | 36.7 | 10.7 | 47.4 | 16.00 | — | 0.000 | 1.96 GiB | 0 B engine |
| 512 | mixed-read | 36.7 | 10.7 | 47.4 | 16.00 | 1.000 | 0.290 | 1.96 GiB | live 1.000/op; 0 B engine |
| 512 | get_many-32 | 6.6 | 0.1 | 215.5 | 16.00 | 32.000 | 9.328 | 274,432 B | live 32.000/call; 0 B engine |
| 1024 | read-uniform | 14.6 | 0.2 | 14.8 | 16.00 | 1.000 | 0.207 | 126,976 B | live 1.000/op; 0 B engine |
| 1024 | read-zipf | 14.4 | 0.2 | 14.6 | 16.00 | 1.000 | 0.031 | 241,664 B | live 1.000/op; 0 B engine |
| 1024 | put-new | 35.8 | 13.9 | 49.7 | 16.00 | — | 0.000 | 3.90 GiB | 0 B engine |
| 1024 | put-pack | 37.2 | 11.0 | 48.2 | 6.28 | — | 0.000 | 1.16 GiB | 0 B engine |
| 1024 | mixed-put | 36.5 | 10.3 | 46.8 | 16.00 | — | 0.000 | 1.96 GiB | 0 B engine |
| 1024 | mixed-read | 36.5 | 10.3 | 46.8 | 16.00 | 1.000 | 0.290 | 1.96 GiB | live 1.000/op; 0 B engine |
| 1024 | get_many-32 | 6.7 | 0.1 | 217.4 | 16.00 | 32.000 | 9.336 | 188,416 B | live 32.000/call; 0 B engine |
| 8192 | read-uniform | 14.0 | 0.2 | 14.2 | 6.19 | 1.000 | 0.000 | 167,936 B | live 1.000/op; 0 B engine |
| 8192 | read-zipf | 13.7 | 0.2 | 13.9 | 6.19 | 1.000 | 0.000 | 208,896 B | live 1.000/op; 0 B engine |
| 8192 | put-new | 40.2 | 27.0 | 67.1 | 16.00 | — | 0.000 | 11.76 GiB | 0 B engine |
| 8192 | mixed-put | 27.3 | 12.9 | 40.2 | 12.98 | — | 0.000 | 5.88 GiB | 0 B engine |
| 8192 | mixed-read | 27.3 | 12.9 | 40.2 | 12.98 | 1.000 | 0.000 | 5.88 GiB | live 1.000/op; 0 B engine |
| 8192 | get_many-32 | 6.6 | 0.1 | 212.4 | 6.19 | 31.997 | 0.000 | 57,344 B | live 31.997/call; 0 B engine |

CPU column: µs per operation; `get_many` rows are per call. Mixed rows share one case: CPU is the cell total divided by all 1,000,000 mixed operations, and the read columns are per read operation. The CPU scope is client+owner process CPU over the measurement interval and includes driver/oracle/gate overlap (upper bound).

Read-source evidence (`live_nvme_measurement_qualification`):

| cell | op | live owner reads | live bytes/read | qualified | cache served all | reasons | device reads/live read |
|---|---|---|---|---|---|---|---|
| q1-read-uniform-s64-c1-o1 | read | 1,000,000 | 4.0 KiB | yes | no | none | 0.292 |
| q1-read-zipf99-s64-c1-o1 | read | 1,000,000 | 4.0 KiB | yes | no | none | 0.024 |
| q1-mixed-50-50-s64-c1-o1 | read | 499,701 | 4.0 KiB | yes | no | none | 0.290 |
| q1-get-many-32-s64-c1-o1 | get_many | 999,985 | 4.0 KiB | yes | no | none | 0.291 |
| q1-read-uniform-s512-c1-o1 | read | 1,000,000 | 4.0 KiB | yes | no | none | 0.292 |
| q1-read-zipf99-s512-c1-o1 | read | 1,000,000 | 4.0 KiB | yes | no | none | 0.031 |
| q1-mixed-50-50-s512-c1-o1 | read | 499,701 | 4.0 KiB | yes | no | none | 0.290 |
| q1-get-many-32-s512-c1-o1 | get_many | 999,985 | 4.0 KiB | yes | no | none | 0.292 |
| q1-read-uniform-s1024-c1-o1 | read | 1,000,000 | 4.0 KiB | yes | no | none | 0.207 |
| q1-read-zipf99-s1024-c1-o1 | read | 1,000,000 | 4.0 KiB | yes | no | none | 0.031 |
| q1-mixed-50-50-s1024-c1-o1 | read | 499,701 | 4.0 KiB | yes | no | none | 0.290 |
| q1-get-many-32-s1024-c1-o1 | get_many | 999,985 | 4.0 KiB | yes | no | none | 0.292 |
| q1-read-uniform-s8192-c1-o1 | read | 1,000,000 | 12.0 KiB | yes | no | none | 0.000 |
| q1-read-zipf99-s8192-c1-o1 | read | 1,000,000 | 12.0 KiB | yes | no | none | 0.000 |
| q1-mixed-50-50-s8192-c1-o1 | read | 499,903 | 12.0 KiB | yes | no | none | 0.000 |
| q1-get-many-32-s8192-c1-o1 | get_many | 999,899 | 12.0 KiB | yes | no | none | 0.000 |
| q2-read-1k-10000-o1 | read | 600,000 | 4.6 KiB | yes | no | none | 0.000 |
| q2-read-1k-50000-o1 | read | 3,000,000 | 4.6 KiB | yes | no | none | 0.000 |
| q2-read-1k-100000-o1 | read | 5,796,714 | 4.6 KiB | yes | no | none | 0.000 |
| q6-replay-k1-o1 | get | 2,076,672 | 4.4 KiB | yes | no | none | 0.000 |
| q6-replay-k2-o1 | get | 2,076,672 | 4.4 KiB | yes | no | none | 0.000 |
| q6-replay-k4-o1 | get | 2,076,672 | 4.4 KiB | yes | no | none | 0.000 |
| q6-replay-k8-o1 | get | 2,076,672 | 4.4 KiB | yes | no | none | 0.000 |

Cache state: coordinator explicit cache and value cache configured 0 B; owner reads qualified as live NVMe reads (`cache_served_all_reads=false`); OS caches not dropped and engine caches not evicted per case. `live reads/op` counts owner logical reads, `device reads/op` counts owner block-device reads. Their difference is the target page-cache hit share [INFERENCE]; `completed_read_bytes` per read is 4 KiB for the Q1 64 B-1 KiB cells and 12 KiB for the Q1 8 KiB cells; Q2/Q6 values are in the read-source table [INFERENCE: 4 KiB block granularity]. Mixed rows share one case: CPU is per mixed operation, the read columns are per read operation. The `get_many` columns are per call. Owner cgroup MemoryMax is 16.00 GiB. Peak owner memory: Q1 16.00 GiB max for 64 B-1 KiB (6.19 GiB for 8 KiB), Q2 7.90 GiB, Q6 3.12 GiB; device reads/read-op: Q1 0.292 max, Q2 0.000, Q6 0.000. Q1 read cells at sizes 64, 512, 1024 reach the cap exactly; the nonzero device reads coincide with it [INFERENCE: page-cache reclaim under the cgroup limit].

### Q2 capacity ladder (open loop, 60 s)

Warm-up precedes the 60 s window; offered counts are successes plus rejections. Steady is the harness rule (second-half completion rate within 20% of first-half); ratio is second/first. Capacity = highest offered rate with 0 rejections and response p99 ≤ target. Native twin: windows 4-5; see the native comparison.

| arm | offered/s | offered n | ok | rejected | ok % | ok/s | steady | API p99 | resp p50 | resp p99 | resp p999 | rej resp p99 | sched p50/p99 | CPU µs/op | 1 ms | 5 ms |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| q2-read-1k-10000 | 10,000 | 600,000 | 600,000 | 0 | 100.000% | 9,999.7 | yes (1.0000) | 62.0 | 1,101.7 | 1,979.6 | 2,069.6 | — | 1,059.2 / 1,937.3 | 26.0 | fail (resp p99 1,979.6 µs) | pass |
| q2-read-1k-50000 | 50,000 | 3,000,000 | 3,000,000 | 0 | 100.000% | 49,999.1 | yes (0.9999) | 57.6 | 1,194.1 | 1,966.8 | 2,438.2 | — | 1,156.1 / 1,925.1 | 23.4 | fail (resp p99 1,966.8 µs) | pass |
| q2-read-1k-100000 | 100,000 | 6,000,000 | 5,796,714 | 203,286 | 96.612% | 96,609.3 | yes (1.0013) | 55.4 | 1,385.5 | 2,006.7 | 2,683.0 | 765.6 | 1,348.4 / 1,966.8 | 22.9 | fail (203,286 rej) | fail |
| q2-put-new-64-10000 | 10,000 | 600,000 | 599,972 | 28 | 99.995% | 9,999.5 | yes (0.9999) | 196.5 | 1,170.4 | 2,019.5 | 2,157.6 | 1,976.7 | 1,061.2 / 1,920.7 | 46.8 | fail (28 rej) | fail |
| q2-put-new-64-10000 pack | 10,000 | 600,000 | 600,000 | 0 | 100.000% | 9,999.9 | yes (0.9999) | 204.9 | 1,136.6 | 1,960.7 | 2,062.9 | — | 1,014.0 / 1,856.3 | 44.2 | fail (resp p99 1,960.7 µs) | pass |
| q2-put-new-64-50000 | 50,000 | 3,000,000 | 2,997,242 | 2,758 | 99.908% | 49,952.7 | yes (1.0003) | 181.8 | 1,442.6 | 2,115.4 | 3,021.9 | 1,866.4 | 1,345.3 / 1,983.6 | 38.8 | fail (2,758 rej) | fail |
| q2-put-new-64-50000 pack | 50,000 | 3,000,000 | 2,996,178 | 3,822 | 99.873% | 49,935.0 | yes (1.0000) | 190.0 | 1,539.6 | 2,471.8 | 3,810.1 | 1,739.2 | 1,425.3 / 2,328.6 | 39.5 | fail (3,822 rej) | fail |
| q2-put-new-64-100000 | 100,000 | 6,000,000 | 5,060,944 | 939,056 | 84.349% | 84,346.2 | yes (1.0028) | 172.3 | 2,088.7 | 2,969.0 | 3,886.3 | 1,604.2 | 1,997.8 / 2,857.5 | 36.5 | fail (939,056 rej) | fail |
| q2-put-new-64-100000 pack | 100,000 | 6,000,000 | 4,189,401 | 1,810,599 | 69.823% | 69,820.6 | yes (0.9817) | 182.5 | 2,552.0 | 3,329.5 | 4,250.6 | 1,284.5 | 2,439.9 / 3,200.1 | 37.4 | fail (1,810,599 rej) | fail |

Read: 1 ms has no passing point; 5 ms passes at 10,000-50,000; highest passing 5 ms rate 50,000, next 100,000 fails (203,286 rejected); service clock passes at 10,000-50,000. Put off: 1 ms has no passing point; 5 ms has no passing point; lowest ladder rate 10,000 already fails (28 rejected); service clock has no passing point. Put pack: 1 ms has no passing point; 5 ms passes at 10,000; highest passing 5 ms rate 10,000, next 50,000 fails (3,822 rejected); service clock passes at 10,000. CPU is cell CPU divided by successful operations, so rejected arrivals remain in the numerator.

### Q5 put_batch shape (closed loop)

One call per batch; 1,000,000 keys for batch 32 and 999,936 keys for batch 256. Owner batch limits from each cell's `summary.json`: batch 32 cells `batch_max_operations=32`, batch 256 cells `batch_max_operations=256`; a 256-member call therefore reaches the owner as one batch (`leased_frames` 3,906, `frame_batches_per_frame` 1.00 at c1). p999 is based on about 31 samples for batch 32 (31,250 calls) and 4 samples for batch 256 (3,906 calls), so the batch-256 p999 values are individual stalls, not a stable tail; p99 is the more robust tail. `lease amp` = leased bytes / leased payload (`total_amplification` from `write_space_evidence`); device writes are the owner block-device delta. Native twin: windows 4-5; see the native comparison.

| batch | c | batches | keys | batches/s | keys/s | API p50 | API p99 | API p999 | resp p99 | resp p999 | sched p50 | sched p99 | CPU µs/batch | CPU µs/key | lease amp | device writes |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| 32 | 1 | 31,250 | 1,000,000 | 4,996.9 | 159,900.1 | 135.7 | 371.5 | 634.1 | 406.4 | 685.2 | 27.0 | 57.5 | 304.8 | 9.5 | 1.091 | 1.10 GiB |
| 32 | 4 | 31,250 | 1,000,000 | 9,987.5 | 319,600.9 | 293.5 | 860.9 | 1,456.1 | 889.6 | 1,483.4 | 26.9 | 46.8 | 291.0 | 9.1 | 1.063 | 1.07 GiB |
| 32 | 8 | 31,250 | 1,000,000 | 10,651.8 | 340,857.0 | 612.7 | 1,530.1 | 2,524.7 | 1,565.3 | 2,554.9 | 26.5 | 49.3 | 289.6 | 9.1 | 1.040 | 1.05 GiB |
| 32 | 16 | 31,250 | 1,000,000 | 10,900.1 | 348,804.0 | 1,255.9 | 2,787.1 | 5,422.0 | 2,815.8 | 5,450.5 | 26.3 | 47.7 | 278.7 | 8.7 | 1.027 | 1.04 GiB |
| 256 | 1 | 3,906 | 999,936 | 869.9 | 222,687.2 | 705.8 | 1,497.1 | 2,334.8 | 2,047.3 | 2,832.7 | 226.4 | 464.6 | 1,953.9 | 7.6 | 1.015 | 1.03 GiB |
| 256 | 4 | 3,906 | 999,936 | 1,591.4 | 407,409.9 | 1,914.2 | 3,856.8 | 229,516.3 | 4,105.2 | 229,726.0 | 199.9 | 371.3 | 1,765.8 | 6.9 | 1.015 | 1.03 GiB |
| 256 | 8 | 3,906 | 999,936 | 1,546.8 | 395,971.3 | 4,514.1 | 8,920.8 | 127,310.8 | 9,201.6 | 127,509.9 | 202.9 | 385.1 | 1,849.4 | 7.2 | 1.014 | 1.02 GiB |
| 256 | 16 | 3,906 | 999,936 | 1,629.1 | 417,046.0 | 8,594.4 | 18,944.9 | 113,788.1 | 19,250.2 | 114,005.5 | 202.6 | 334.3 | 1,860.0 | 7.3 | 1.013 | 1.02 GiB |

### Q6 Sui mainnet replay (exploratory)

Hash-pinned mainnet fixture; depth = checkpoint pipeline depth. Rows are classified `exploratory`: the replay memory admission has no reviewed peak, so the harness withholds the `completed` analysis status. Native twin: the out15 remainder; see the native comparison.

| depth | commits | gets | total ops | s | commits/s | ops/s | commit API p50 | p99 | p999 | commit resp p99 | get API p50 | p99 | p999 | get resp p99 | get resp p999 | get sched p50/p99 | device reads/get | CPU µs/op | peak replay GiB (status) |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| 1 | 12,288 | 2,076,672 | 2,088,960 | 78.6 | 156.4 | 26,592.4 | 399.9 | 1,679.2 | 1,909.2 | 1,681.7 | 28.1 | 35.0 | 45.7 | 4,770.3 | 10,077.7 | 2.2 / 4,742.2 | 0.000 | 23.6 | 6.55 (exploratory) |
| 2 | 12,288 | 2,076,672 | 2,088,960 | 72.9 | 168.6 | 28,661.4 | 408.1 | 1,707.5 | 1,916.1 | 1,712.4 | 27.8 | 36.2 | 828.4 | 6,136.2 | 26,442.0 | 2.2 / 6,109.0 | 0.000 | 23.7 | 6.55 (exploratory) |
| 4 | 12,288 | 2,076,672 | 2,088,960 | 72.0 | 170.7 | 29,025.0 | 385.9 | 1,709.4 | 1,908.6 | 1,714.3 | 27.6 | 35.5 | 811.0 | 6,068.1 | 61,177.8 | 2.1 / 6,041.1 | 0.000 | 23.3 | 6.56 (exploratory) |
| 8 | 12,288 | 2,076,672 | 2,088,960 | 73.8 | 166.6 | 28,318.8 | 403.0 | 1,724.8 | 1,952.8 | 1,728.6 | 28.4 | 36.9 | 824.0 | 6,233.3 | 135,635.0 | 2.1 / 6,204.9 | 0.000 | 23.6 | 6.56 (exploratory) |

Q6 notes: every row is `exploratory` (no reviewed replay peak; `qualified_peak_bytes=null`). Counts per depth: 12,288 commits and 2,076,672 gets; commit p999 rests on about 12 samples. The owner device read delta is 0 at all depths while the live-read qualification records 2,076,672 completed owner reads, so the target page cache served the gets [INFERENCE]. Peak replay memory is 6.55 GiB-6.56 GiB of the 32 GiB replay admission cap; service cgroup limit 16 GiB. The Q6 `config.json` backend kind is `tidehunter_tcp`; its `live-nvme-expected.json` transport is `rdma` and the receipt control transport is `tcp`/`mutual_tls`, so the data path is the same NVMe-oF/RDMA path as Q1 and Q2.

### Pack on/off

Same workload fields; only the frame packing switch differs. `frame amp` = frame-encoded bytes / accepted user value bytes; `lease amp` = leased bytes / accepted user value bytes; accepted bytes = successful operations × value size. This uses the accepted payload, so rejecting Q2 cells are not understated by the harness's planned-payload denominators; device bytes are the owner block-device write delta over the case. `values/frame` and `overlap` are the actual packing signal; at c1 the pack arm has one batch per frame and differs only by block padding.

| cell | arm | API p99 | resp p99 | frames | values/frame | batches/frame | padding | frame amp | lease amp | overlapped writes | overlap | device writes | accepted payload | device bytes/accepted |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| Q1 put 64 B | off | 54.9 | 55.9 | 1,000,000 | 1.00 | 1.00 | 94.1% | 3.75 | 64.00 | 0 | 0.00% | 3.90 GiB | 61.0 MiB | 65.46 |
| Q1 put 64 B | pack | 59.5 | 60.4 | 1,000,000 | 1.00 | 1.00 | 0.0% | 3.75 | 3.75 | 0 | 0.00% | 237.3 MiB | 61.0 MiB | 3.89 |
| Q1 put 1 KiB | off | 52.9 | 55.9 | 1,000,000 | 1.00 | 1.00 | 70.7% | 1.17 | 4.00 | 0 | 0.00% | 3.90 GiB | 976.6 MiB | 4.09 |
| Q1 put 1 KiB | pack | 64.0 | 65.8 | 1,000,000 | 1.00 | 1.00 | 0.0% | 1.17 | 1.17 | 0 | 0.00% | 1.16 GiB | 976.6 MiB | 1.21 |
| Q2 put 64 B 10k | off | 196.5 | 2,019.5 | 178,412 | 1.26 | 3.36 | 81.7% | 3.49 | 19.03 | 0 | 0.00% | 717.3 MiB | 36.6 MiB | 19.59 |
| Q2 put 64 B 10k | pack | 204.9 | 1,960.7 | 181,892 | 2.27 | 3.30 | 0.0% | 3.49 | 3.49 | 7,023 | 3.86% | 134.4 MiB | 36.6 MiB | 3.67 |
| Q2 put 64 B 50k | off | 181.8 | 2,115.4 | 837,570 | 1.10 | 3.58 | 80.5% | 3.48 | 17.88 | 0 | 0.00% | 3.27 GiB | 182.9 MiB | 18.32 |
| Q2 put 64 B 50k | pack | 190.0 | 2,471.8 | 903,550 | 2.23 | 3.32 | 0.0% | 3.49 | 3.49 | 38,403 | 4.25% | 659.6 MiB | 182.9 MiB | 3.61 |
| Q2 put 64 B 100k | off | 172.3 | 2,969.0 | 1,506,690 | 1.10 | 3.36 | 81.7% | 3.49 | 19.05 | 0 | 0.00% | 5.88 GiB | 308.9 MiB | 19.49 |
| Q2 put 64 B 100k | pack | 182.5 | 3,329.5 | 1,305,613 | 2.19 | 3.21 | 0.0% | 3.49 | 3.49 | 59,536 | 4.56% | 921.0 MiB | 255.7 MiB | 3.60 |

## Window 2: distributed, 2 owners

Arm: `tidehunter_nvme_rdma`, coordinator + 2 owners, 2 storage SSDs, 3 hosts; 27/27 cells completed with a normal controller export. Fleet `bench-7e2c18d4f5e04fd6`, placement `max_distance=1`. Control transport `tcp`/`mutual_tls`; owner data path `rdma`. Campaign-log cell span 09:33:52-12:18 UTC (2.74 h). Host setup: z4m-highmem-16, `MemTotal` 125,178,592 kB, service cgroup limit 16,384 MiB, Rocky Linux 9.8, ext4, same kernel and image as window 1.

Cells: 27; cohorts: q1, q2, q6; backend: tidehunter_nvme_rdma; owners: 2; hosts: 3; sum of measurement windows: 0.33 h; median measurement window 44 s.
Not in this window: Q5, pack, Q2 put ladder.

### Q1 service cost at c1

Closed loop, one call in flight. Contract: synced acknowledgement, native durability tier, kernel NVMe-oF target, buffered file page cache. API = service time (call duration); resp = arrival to completion; sched = resp - API. Native twin: windows 4-5; see the native comparison.

| B | workload | n | calls/s | API p50 | API p99 | API p999 | resp p50 | resp p99 | resp p999 | sched p50 | sched p99 | sched p999 |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| 64 | read-uniform | 1,000,000 | 30,260.0 | 29.6 | 36.3 | 63.0 | 30.0 | 36.7 | 64.0 | 0.4 | 0.6 | 0.7 |
| 64 | read-zipf | 1,000,000 | 30,513.6 | 29.1 | 35.5 | 170.1 | 29.6 | 36.0 | 171.7 | 0.4 | 0.6 | 0.7 |
| 64 | put-new | 1,000,000 | 20,194.9 | 45.1 | 60.6 | 106.3 | 45.9 | 61.6 | 110.8 | 0.8 | 1.2 | 2.4 |
| 64 | mixed-put | 500,299 | 22,567.9 (mixed, both ops) | 46.8 | 61.1 | 105.4 | 47.8 | 62.2 | 108.4 | 0.9 | 1.4 | 5.9 |
| 64 | mixed-read | 499,701 | 22,567.9 (mixed, both ops) | 31.4 | 54.3 | 173.4 | 32.0 | 55.0 | 176.5 | 0.5 | 0.9 | 1.3 |
| 64 | get_many-32 | 31,250 calls / 1,000,000 keys | 4,569.0 calls/s (146,209.1 keys/s) | 202.1 | 244.1 | 272.6 | 207.4 | 249.8 | 282.3 | 5.2 | 7.3 | 13.0 |
| 512 | read-uniform | 1,000,000 | 30,511.2 | 29.4 | 35.1 | 62.6 | 29.8 | 35.5 | 63.0 | 0.4 | 0.6 | 0.6 |
| 512 | read-zipf | 1,000,000 | 30,943.2 | 28.8 | 35.0 | 83.1 | 29.3 | 35.4 | 88.8 | 0.4 | 0.6 | 0.8 |
| 512 | put-new | 1,000,000 | 20,077.0 | 45.3 | 58.4 | 108.3 | 46.2 | 59.5 | 114.7 | 0.8 | 1.4 | 3.9 |
| 512 | mixed-put | 500,299 | 22,536.0 (mixed, both ops) | 47.0 | 59.6 | 169.7 | 48.0 | 60.9 | 176.4 | 1.0 | 1.5 | 5.7 |
| 512 | mixed-read | 499,701 | 22,536.0 (mixed, both ops) | 31.0 | 54.4 | 190.8 | 31.6 | 55.0 | 193.9 | 0.5 | 0.8 | 1.1 |
| 512 | get_many-32 | 31,250 calls / 1,000,000 keys | 4,637.7 calls/s (148,405.9 keys/s) | 199.3 | 240.6 | 269.6 | 204.6 | 246.1 | 325.2 | 5.2 | 7.2 | 13.0 |
| 1024 | read-uniform | 1,000,000 | 30,543.9 | 29.3 | 35.3 | 62.0 | 29.8 | 35.8 | 63.0 | 0.4 | 0.6 | 0.8 |
| 1024 | read-zipf | 1,000,000 | 30,626.5 | 29.2 | 35.3 | 166.0 | 29.6 | 35.8 | 168.3 | 0.4 | 0.5 | 0.6 |
| 1024 | put-new | 1,000,000 | 20,021.3 | 44.6 | 58.4 | 145.0 | 46.0 | 64.6 | 147.9 | 1.4 | 9.4 | 10.7 |
| 1024 | mixed-put | 500,299 | 22,114.5 (mixed, both ops) | 47.8 | 61.2 | 139.9 | 49.5 | 67.3 | 142.3 | 1.6 | 9.8 | 14.7 |
| 1024 | mixed-read | 499,701 | 22,114.5 (mixed, both ops) | 31.5 | 55.1 | 173.4 | 32.0 | 55.7 | 175.9 | 0.5 | 0.8 | 1.0 |
| 1024 | get_many-32 | 31,250 calls / 1,000,000 keys | 4,603.4 calls/s (147,309.1 keys/s) | 199.7 | 239.7 | 259.3 | 205.0 | 245.5 | 271.8 | 5.3 | 7.3 | 13.3 |
| 8192 | read-uniform | 1,000,000 | 27,876.7 | 32.1 | 38.2 | 72.5 | 32.5 | 38.7 | 74.1 | 0.4 | 0.5 | 0.7 |
| 8192 | read-zipf | 1,000,000 | 28,613.7 | 31.2 | 37.1 | 78.6 | 31.6 | 37.5 | 81.4 | 0.4 | 0.5 | 0.6 |
| 8192 | put-new | 1,000,000 | 14,171.6 | 62.3 | 82.2 | 160.3 | 66.4 | 89.0 | 168.9 | 4.1 | 11.1 | 14.3 |
| 8192 | mixed-put | 500,097 | 17,651.5 (mixed, both ops) | 64.0 | 84.4 | 112.2 | 68.4 | 92.4 | 120.6 | 4.2 | 12.4 | 14.9 |
| 8192 | mixed-read | 499,903 | 17,651.5 (mixed, both ops) | 34.4 | 54.6 | 184.1 | 34.9 | 55.3 | 187.0 | 0.5 | 0.8 | 1.0 |
| 8192 | get_many-32 | 31,250 calls / 1,000,000 keys | 4,120.3 calls/s (131,848.3 keys/s) | 218.7 | 270.8 | 294.9 | 224.7 | 277.0 | 303.9 | 5.4 | 7.9 | 16.1 |

| B | workload | coord CPU s | owner CPU s | CPU µs/op | owner peak GiB | live reads/op | device reads/op | device writes | cache state |
|---|---|---|---|---|---|---|---|---|---|
| 64 | read-uniform | 14.6 | 0.3 | 14.9 | 8.23 | 1.000 | 0.000 | 348,160 B | live 1.000/op; 0 B engine |
| 64 | read-zipf | 14.3 | 0.3 | 14.7 | 8.23 | 1.000 | 0.000 | 315,392 B | live 1.000/op; 0 B engine |
| 64 | put-new | 36.0 | 16.1 | 52.1 | 10.71 | — | 0.000 | 3.91 GiB | 0 B engine |
| 64 | mixed-put | 26.7 | 8.0 | 34.8 | 9.47 | — | 0.000 | 1.96 GiB | 0 B engine |
| 64 | mixed-read | 26.7 | 8.0 | 34.8 | 9.47 | 1.000 | 0.000 | 1.96 GiB | live 1.000/op; 0 B engine |
| 64 | get_many-32 | 7.5 | 0.1 | 243.6 | 8.23 | 32.000 | 0.000 | 237,568 B | live 32.000/call; 0 B engine |
| 512 | read-uniform | 14.7 | 0.4 | 15.0 | 8.23 | 1.000 | 0.000 | 598,016 B | live 1.000/op; 0 B engine |
| 512 | read-zipf | 14.4 | 0.3 | 14.7 | 8.23 | 1.000 | 0.000 | 376,832 B | live 1.000/op; 0 B engine |
| 512 | put-new | 36.2 | 15.1 | 51.3 | 10.71 | — | 0.000 | 3.91 GiB | 0 B engine |
| 512 | mixed-put | 26.3 | 7.7 | 34.0 | 9.48 | — | 0.000 | 1.96 GiB | 0 B engine |
| 512 | mixed-read | 26.3 | 7.7 | 34.0 | 9.48 | 1.000 | 0.000 | 1.96 GiB | live 1.000/op; 0 B engine |
| 512 | get_many-32 | 7.3 | 0.2 | 240.0 | 8.23 | 32.000 | 0.000 | 253,952 B | live 32.000/call; 0 B engine |
| 1024 | read-uniform | 14.5 | 0.4 | 14.9 | 8.23 | 1.000 | 0.000 | 507,904 B | live 1.000/op; 0 B engine |
| 1024 | read-zipf | 14.2 | 0.3 | 14.5 | 8.23 | 1.000 | 0.000 | 409,600 B | live 1.000/op; 0 B engine |
| 1024 | put-new | 36.3 | 14.9 | 51.2 | 10.71 | — | 0.000 | 3.91 GiB | 0 B engine |
| 1024 | mixed-put | 26.9 | 7.6 | 34.4 | 9.48 | — | 0.000 | 1.96 GiB | 0 B engine |
| 1024 | mixed-read | 26.9 | 7.6 | 34.4 | 9.48 | 1.000 | 0.000 | 1.96 GiB | live 1.000/op; 0 B engine |
| 1024 | get_many-32 | 7.4 | 0.2 | 243.9 | 8.23 | 32.000 | 0.000 | 274,432 B | live 32.000/call; 0 B engine |
| 8192 | read-uniform | 14.2 | 0.4 | 14.6 | 3.10 | 1.000 | 0.000 | 561,152 B | live 1.000/op; 0 B engine |
| 8192 | read-zipf | 13.6 | 0.4 | 14.0 | 3.10 | 1.000 | 0.000 | 385,024 B | live 1.000/op; 0 B engine |
| 8192 | put-new | 39.8 | 26.0 | 65.8 | 10.53 | — | 0.000 | 11.78 GiB | 0 B engine |
| 8192 | mixed-put | 28.8 | 13.1 | 41.9 | 6.82 | — | 0.000 | 5.89 GiB | 0 B engine |
| 8192 | mixed-read | 28.8 | 13.1 | 41.9 | 6.82 | 1.000 | 0.000 | 5.89 GiB | live 1.000/op; 0 B engine |
| 8192 | get_many-32 | 7.1 | 0.1 | 233.0 | 3.10 | 31.997 | 0.000 | 356,352 B | live 31.997/call; 0 B engine |

CPU column: µs per operation; `get_many` rows are per call. Mixed rows share one case: CPU is the cell total divided by all 1,000,000 mixed operations, and the read columns are per read operation. The CPU scope is client+owner process CPU over the measurement interval and includes driver/oracle/gate overlap (upper bound).

Read-source evidence (`live_nvme_measurement_qualification`):

| cell | op | live owner reads | live bytes/read | qualified | cache served all | reasons | device reads/live read |
|---|---|---|---|---|---|---|---|
| q1-read-uniform-s64-c1-o2 | read | 1,000,000 | 4.0 KiB | yes | no | none | 0.000 |
| q1-read-zipf99-s64-c1-o2 | read | 1,000,000 | 4.0 KiB | yes | no | none | 0.000 |
| q1-mixed-50-50-s64-c1-o2 | read | 499,701 | 4.0 KiB | yes | no | none | 0.000 |
| q1-get-many-32-s64-c1-o2 | get_many | 999,991 | 4.0 KiB | yes | no | none | 0.000 |
| q1-read-uniform-s512-c1-o2 | read | 1,000,000 | 4.0 KiB | yes | no | none | 0.000 |
| q1-read-zipf99-s512-c1-o2 | read | 1,000,000 | 4.0 KiB | yes | no | none | 0.000 |
| q1-mixed-50-50-s512-c1-o2 | read | 499,701 | 4.0 KiB | yes | no | none | 0.000 |
| q1-get-many-32-s512-c1-o2 | get_many | 999,991 | 4.0 KiB | yes | no | none | 0.000 |
| q1-read-uniform-s1024-c1-o2 | read | 1,000,000 | 4.0 KiB | yes | no | none | 0.000 |
| q1-read-zipf99-s1024-c1-o2 | read | 1,000,000 | 4.0 KiB | yes | no | none | 0.000 |
| q1-mixed-50-50-s1024-c1-o2 | read | 499,701 | 4.0 KiB | yes | no | none | 0.000 |
| q1-get-many-32-s1024-c1-o2 | get_many | 999,991 | 4.0 KiB | yes | no | none | 0.000 |
| q1-read-uniform-s8192-c1-o2 | read | 1,000,000 | 12.0 KiB | yes | no | none | 0.000 |
| q1-read-zipf99-s8192-c1-o2 | read | 1,000,000 | 12.0 KiB | yes | no | none | 0.000 |
| q1-mixed-50-50-s8192-c1-o2 | read | 499,903 | 12.0 KiB | yes | no | none | 0.000 |
| q1-get-many-32-s8192-c1-o2 | get_many | 999,902 | 12.0 KiB | yes | no | none | 0.000 |
| q2-read-1k-10000-o2 | read | 600,000 | 4.0 KiB | yes | no | none | 0.000 |
| q2-read-1k-50000-o2 | read | 3,000,000 | 4.0 KiB | yes | no | none | 0.000 |
| q2-read-1k-100000-o2 | read | 5,825,476 | 4.0 KiB | yes | no | none | 0.000 |
| q6-replay-k1-o2 | get | 2,076,672 | 4.4 KiB | yes | no | none | 0.000 |
| q6-replay-k2-o2 | get | 2,076,672 | 4.4 KiB | yes | no | none | 0.000 |
| q6-replay-k4-o2 | get | 2,076,672 | 4.4 KiB | yes | no | none | 0.000 |
| q6-replay-k8-o2 | get | 2,076,672 | 4.4 KiB | yes | no | none | 0.000 |

Cache state: coordinator explicit cache and value cache configured 0 B; owner reads qualified as live NVMe reads (`cache_served_all_reads=false`); OS caches not dropped and engine caches not evicted per case. `live reads/op` counts owner logical reads, `device reads/op` counts owner block-device reads. Their difference is the target page-cache hit share [INFERENCE]; `completed_read_bytes` per read is 4 KiB for the Q1 64 B-1 KiB cells and 12 KiB for the Q1 8 KiB cells; Q2/Q6 values are in the read-source table [INFERENCE: 4 KiB block granularity]. Mixed rows share one case: CPU is per mixed operation, the read columns are per read operation. The `get_many` columns are per call. Owner cgroup MemoryMax is 16.00 GiB. Peak owner memory: Q1 8.23 GiB max for 64 B-1 KiB (3.10 GiB for 8 KiB), Q2 8.00 GiB, Q6 1.59 GiB; device reads/read-op: Q1 0.000 max, Q2 0.000, Q6 0.000. No read cell reaches the cgroup cap in this window.

### Q2 capacity ladder (open loop, 60 s)

Warm-up precedes the 60 s window; offered counts are successes plus rejections. Steady is the harness rule (second-half completion rate within 20% of first-half); ratio is second/first. Capacity = highest offered rate with 0 rejections and response p99 ≤ target. Native twin: windows 4-5; see the native comparison.

| arm | offered/s | offered n | ok | rejected | ok % | ok/s | steady | API p99 | resp p50 | resp p99 | resp p999 | rej resp p99 | sched p50/p99 | CPU µs/op | 1 ms | 5 ms |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| q2-read-1k-10000-o2 | 10,000 | 600,000 | 600,000 | 0 | 100.000% | 9,999.8 | yes (1.0000) | 65.4 | 1,160.4 | 2,019.1 | 2,112.4 | — | 1,118.6 / 1,976.4 | 27.2 | fail (resp p99 2,019.1 µs) | pass |
| q2-read-1k-50000-o2 | 50,000 | 3,000,000 | 3,000,000 | 0 | 100.000% | 49,998.9 | yes (1.0000) | 53.3 | 1,188.5 | 1,955.3 | 2,315.8 | — | 1,150.9 / 1,913.7 | 23.5 | fail (resp p99 1,955.3 µs) | pass |
| q2-read-1k-100000-o2 | 100,000 | 6,000,000 | 5,825,476 | 174,524 | 97.091% | 97,089.1 | yes (1.0004) | 49.9 | 1,379.7 | 1,985.8 | 2,633.2 | 737.2 | 1,343.2 / 1,947.4 | 23.1 | fail (174,524 rej) | fail |

Read: 1 ms has no passing point; 5 ms passes at 10,000-50,000; highest passing 5 ms rate 50,000, next 100,000 fails (174,524 rejected); service clock passes at 10,000-50,000. CPU is cell CPU divided by successful operations, so rejected arrivals remain in the numerator.

### Q6 Sui mainnet replay (exploratory)

Hash-pinned mainnet fixture; depth = checkpoint pipeline depth. Rows are classified `exploratory`: the replay memory admission has no reviewed peak, so the harness withholds the `completed` analysis status. Native twin: the out15 remainder; see the native comparison.

| depth | commits | gets | total ops | s | commits/s | ops/s | commit API p50 | p99 | p999 | commit resp p99 | get API p50 | p99 | p999 | get resp p99 | get resp p999 | get sched p50/p99 | device reads/get | CPU µs/op | peak replay GiB (status) |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| 1 | 12,288 | 2,076,672 | 2,088,960 | 78.8 | 155.9 | 26,498.1 | 372.2 | 1,810.5 | 1,971.9 | 1,813.1 | 28.2 | 35.3 | 86.9 | 4,773.9 | 10,092.5 | 2.1 / 4,745.9 | 0.000 | 23.6 | 6.56 (exploratory) |
| 2 | 12,288 | 2,076,672 | 2,088,960 | 73.5 | 167.3 | 28,437.4 | 378.4 | 1,910.1 | 2,118.8 | 1,915.4 | 28.0 | 36.7 | 837.9 | 6,172.8 | 26,564.5 | 2.2 / 6,145.1 | 0.000 | 24.2 | 6.57 (exploratory) |
| 4 | 12,288 | 2,076,672 | 2,088,960 | 73.5 | 167.2 | 28,431.0 | 378.6 | 1,879.2 | 2,080.9 | 1,883.6 | 28.2 | 36.8 | 829.0 | 6,203.8 | 62,628.7 | 2.2 / 6,175.2 | 0.000 | 23.8 | 6.57 (exploratory) |
| 8 | 12,288 | 2,076,672 | 2,088,960 | 73.6 | 167.0 | 28,381.8 | 383.8 | 1,886.9 | 2,086.2 | 1,890.2 | 28.1 | 36.7 | 838.7 | 6,198.0 | 134,667.2 | 2.2 / 6,169.5 | 0.000 | 24.2 | 6.57 (exploratory) |

Q6 notes: every row is `exploratory` (no reviewed replay peak; `qualified_peak_bytes=null`). Counts per depth: 12,288 commits and 2,076,672 gets; commit p999 rests on about 12 samples. The owner device read delta is 0 at all depths while the live-read qualification records 2,076,672 completed owner reads, so the target page cache served the gets [INFERENCE]. Peak replay memory is 6.56 GiB-6.57 GiB of the 32 GiB replay admission cap; service cgroup limit 16 GiB. The Q6 `config.json` backend kind is `tidehunter_tcp`; its `live-nvme-expected.json` transport is `rdma` and the receipt control transport is `tcp`/`mutual_tls`, so the data path is the same NVMe-oF/RDMA path as Q1 and Q2.

## Window 3: distributed, 5 owners

Arm: `tidehunter_nvme_rdma`, coordinator + 5 owners, 5 storage SSDs, 6 hosts; 29/29 cells completed, exported by the guest controller at 15:53:08 UTC after the launcher died at 15:37 UTC, then pinned and collected by the recovery unit. Fleet `bench-8244fe8b0f894b33`, placement `max_distance=1` (all six hosts in the same block/subblock). Control transport `tcp`/`mutual_tls`; owner data path `rdma`. Campaign-log cell span 12:34:45-15:50:03 UTC (3.26 h). Host setup: z4m-highmem-16, `MemTotal` 125,178,592 kB, service cgroup limit 16,384 MiB, Rocky Linux 9.8, ext4, same kernel and image as windows 1-2.

Cells: 29; cohorts: q1, q2, q6; backend: tidehunter_nvme_rdma; owners: 5; hosts: 6; sum of measurement windows: 0.36 h; median measurement window 46 s.
Not in this window: Q5, Q2 put ladder.

### Q1 service cost at c1

Closed loop, one call in flight. Contract: synced acknowledgement, native durability tier, kernel NVMe-oF target, buffered file page cache. API = service time (call duration); resp = arrival to completion; sched = resp - API. Native twin: windows 4-5; see the native comparison.

| B | workload | n | calls/s | API p50 | API p99 | API p999 | resp p50 | resp p99 | resp p999 | sched p50 | sched p99 | sched p999 |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| 64 | read-uniform | 1,000,000 | 29,170.8 | 30.5 | 38.0 | 175.9 | 31.0 | 38.5 | 177.1 | 0.4 | 0.6 | 0.7 |
| 64 | read-zipf | 1,000,000 | 29,306.9 | 30.3 | 37.9 | 188.6 | 30.6 | 38.4 | 189.7 | 0.4 | 0.5 | 0.7 |
| 64 | put-new | 1,000,000 | 19,328.9 | 47.3 | 62.8 | 176.7 | 48.0 | 63.7 | 180.5 | 0.7 | 1.1 | 3.8 |
| 64 | put-pack | 1,000,000 | 19,029.2 | 47.6 | 73.6 | 157.9 | 48.4 | 74.5 | 162.4 | 0.7 | 1.1 | 2.7 |
| 64 | mixed-put | 500,299 | 21,892.8 (mixed, both ops) | 49.0 | 64.4 | 173.8 | 49.9 | 65.5 | 177.7 | 0.9 | 1.4 | 6.1 |
| 64 | mixed-read | 499,701 | 21,892.8 (mixed, both ops) | 32.7 | 64.4 | 199.1 | 33.2 | 65.0 | 200.4 | 0.5 | 0.8 | 1.7 |
| 64 | get_many-32 | 31,250 calls / 1,000,000 keys | 5,961.8 calls/s (190,776.0 keys/s) | 150.3 | 190.9 | 366.6 | 155.9 | 197.4 | 411.3 | 5.3 | 8.6 | 15.0 |
| 512 | read-uniform | 1,000,000 | 29,373.2 | 30.1 | 37.7 | 180.5 | 30.5 | 38.2 | 181.9 | 0.4 | 0.5 | 0.7 |
| 512 | read-zipf | 1,000,000 | 28,918.1 | 30.6 | 38.1 | 192.3 | 31.0 | 38.6 | 194.0 | 0.4 | 0.6 | 0.7 |
| 512 | put-new | 1,000,000 | 20,243.4 | 45.2 | 57.6 | 97.6 | 46.0 | 58.5 | 105.0 | 0.8 | 1.2 | 3.1 |
| 512 | mixed-put | 500,299 | 21,820.0 (mixed, both ops) | 48.6 | 64.0 | 186.8 | 49.7 | 65.2 | 188.7 | 1.0 | 1.4 | 6.1 |
| 512 | mixed-read | 499,701 | 21,820.0 (mixed, both ops) | 33.0 | 67.7 | 204.6 | 33.5 | 68.3 | 206.4 | 0.5 | 0.8 | 1.7 |
| 512 | get_many-32 | 31,250 calls / 1,000,000 keys | 5,957.0 calls/s (190,625.0 keys/s) | 150.7 | 191.3 | 329.0 | 156.5 | 198.4 | 385.4 | 5.4 | 8.8 | 16.0 |
| 1024 | read-uniform | 1,000,000 | 29,088.9 | 30.4 | 38.6 | 176.6 | 30.8 | 39.1 | 178.0 | 0.4 | 0.5 | 0.6 |
| 1024 | read-zipf | 1,000,000 | 29,120.5 | 30.4 | 38.1 | 191.5 | 30.8 | 38.6 | 192.6 | 0.4 | 0.6 | 0.7 |
| 1024 | put-new | 1,000,000 | 19,316.0 | 46.2 | 64.6 | 181.5 | 47.8 | 67.4 | 187.1 | 1.5 | 9.4 | 10.3 |
| 1024 | put-pack | 1,000,000 | 17,683.2 | 48.6 | 79.2 | 187.8 | 50.3 | 81.2 | 193.6 | 1.7 | 2.2 | 7.0 |
| 1024 | mixed-put | 500,299 | 21,662.6 (mixed, both ops) | 48.8 | 66.1 | 131.6 | 50.6 | 69.3 | 141.2 | 1.7 | 10.0 | 11.0 |
| 1024 | mixed-read | 499,701 | 21,662.6 (mixed, both ops) | 32.9 | 64.4 | 199.8 | 33.4 | 65.1 | 201.2 | 0.5 | 0.9 | 2.0 |
| 1024 | get_many-32 | 31,250 calls / 1,000,000 keys | 5,875.1 calls/s (188,003.0 keys/s) | 151.3 | 192.6 | 617.9 | 156.8 | 199.3 | 704.5 | 5.3 | 7.5 | 14.8 |
| 8192 | read-uniform | 1,000,000 | 27,159.7 | 33.1 | 39.7 | 173.6 | 33.5 | 40.2 | 175.8 | 0.4 | 0.5 | 0.7 |
| 8192 | read-zipf | 1,000,000 | 28,313.4 | 31.4 | 38.3 | 189.5 | 31.8 | 38.8 | 190.7 | 0.4 | 0.6 | 0.7 |
| 8192 | put-new | 1,000,000 | 13,639.3 | 64.6 | 89.9 | 210.9 | 68.9 | 94.7 | 219.4 | 4.1 | 11.9 | 13.6 |
| 8192 | mixed-put | 500,097 | 17,140.8 (mixed, both ops) | 66.8 | 87.0 | 186.2 | 71.3 | 92.6 | 194.4 | 4.3 | 12.7 | 14.7 |
| 8192 | mixed-read | 499,903 | 17,140.8 (mixed, both ops) | 35.7 | 70.0 | 210.7 | 36.3 | 70.7 | 212.4 | 0.5 | 0.8 | 1.6 |
| 8192 | get_many-32 | 31,250 calls / 1,000,000 keys | 5,560.1 calls/s (177,923.5 keys/s) | 154.9 | 207.1 | 841.7 | 160.4 | 213.0 | 978.6 | 5.2 | 8.6 | 16.1 |

| B | workload | coord CPU s | owner CPU s | CPU µs/op | owner peak GiB | live reads/op | device reads/op | device writes | cache state |
|---|---|---|---|---|---|---|---|---|---|
| 64 | read-uniform | 14.5 | 1.1 | 15.6 | 3.31 | 1.000 | 0.000 | 1.0 MiB | live 1.000/op; 0 B engine |
| 64 | read-zipf | 14.2 | 1.0 | 15.1 | 3.31 | 1.000 | 0.000 | 905,216 B | live 1.000/op; 0 B engine |
| 64 | put-new | 36.5 | 17.3 | 53.8 | 4.29 | — | 0.000 | 3.92 GiB | 0 B engine |
| 64 | put-pack | 38.1 | 8.9 | 47.0 | 0.27 | — | 0.000 | 257.3 MiB | 0 B engine |
| 64 | mixed-put | 27.1 | 7.3 | 34.4 | 3.80 | — | 0.000 | 1.97 GiB | 0 B engine |
| 64 | mixed-read | 27.1 | 7.3 | 34.4 | 3.80 | 1.000 | 0.000 | 1.97 GiB | live 1.000/op; 0 B engine |
| 64 | get_many-32 | 9.1 | 0.3 | 299.3 | 3.31 | 32.000 | 0.000 | 499,712 B | live 32.000/call; 0 B engine |
| 512 | read-uniform | 14.8 | 1.0 | 15.7 | 3.31 | 1.000 | 0.000 | 901,120 B | live 1.000/op; 0 B engine |
| 512 | read-zipf | 14.6 | 1.2 | 15.9 | 3.31 | 1.000 | 0.000 | 1.3 MiB | live 1.000/op; 0 B engine |
| 512 | put-new | 35.3 | 16.5 | 51.8 | 4.29 | — | 0.000 | 3.92 GiB | 0 B engine |
| 512 | mixed-put | 27.0 | 6.8 | 33.8 | 3.80 | — | 0.000 | 1.97 GiB | 0 B engine |
| 512 | mixed-read | 27.0 | 6.8 | 33.8 | 3.80 | 1.000 | 0.000 | 1.97 GiB | live 1.000/op; 0 B engine |
| 512 | get_many-32 | 9.0 | 0.4 | 302.4 | 3.31 | 32.000 | 0.000 | 806,912 B | live 32.000/call; 0 B engine |
| 1024 | read-uniform | 14.8 | 1.0 | 15.7 | 3.31 | 1.000 | 0.000 | 892,928 B | live 1.000/op; 0 B engine |
| 1024 | read-zipf | 14.5 | 1.0 | 15.5 | 3.31 | 1.000 | 0.000 | 999,424 B | live 1.000/op; 0 B engine |
| 1024 | put-new | 36.8 | 16.2 | 53.1 | 4.29 | — | 0.000 | 3.92 GiB | 0 B engine |
| 1024 | put-pack | 38.5 | 16.5 | 55.0 | 1.27 | — | 0.000 | 1.16 GiB | 0 B engine |
| 1024 | mixed-put | 27.2 | 6.9 | 34.1 | 3.80 | — | 0.000 | 1.97 GiB | 0 B engine |
| 1024 | mixed-read | 27.2 | 6.9 | 34.1 | 3.80 | 1.000 | 0.000 | 1.97 GiB | live 1.000/op; 0 B engine |
| 1024 | get_many-32 | 9.3 | 0.3 | 306.3 | 3.31 | 32.000 | 0.000 | 561,152 B | live 32.000/call; 0 B engine |
| 8192 | read-uniform | 14.2 | 1.2 | 15.4 | 1.25 | 1.000 | 0.000 | 892,928 B | live 1.000/op; 0 B engine |
| 8192 | read-zipf | 13.7 | 0.9 | 14.6 | 1.25 | 1.000 | 0.000 | 839,680 B | live 1.000/op; 0 B engine |
| 8192 | put-new | 42.0 | 28.6 | 70.5 | 4.22 | — | 0.000 | 11.78 GiB | 0 B engine |
| 8192 | mixed-put | 29.9 | 14.0 | 43.9 | 2.74 | — | 0.000 | 5.90 GiB | 0 B engine |
| 8192 | mixed-read | 29.9 | 14.0 | 43.9 | 2.74 | 1.000 | 0.000 | 5.90 GiB | live 1.000/op; 0 B engine |
| 8192 | get_many-32 | 8.8 | 0.6 | 299.4 | 1.25 | 31.997 | 0.000 | 1.1 MiB | live 31.997/call; 0 B engine |

CPU column: µs per operation; `get_many` rows are per call. Mixed rows share one case: CPU is the cell total divided by all 1,000,000 mixed operations, and the read columns are per read operation. The CPU scope is client+owner process CPU over the measurement interval and includes driver/oracle/gate overlap (upper bound).

Read-source evidence (`live_nvme_measurement_qualification`):

| cell | op | live owner reads | live bytes/read | qualified | cache served all | reasons | device reads/live read |
|---|---|---|---|---|---|---|---|
| q1-read-uniform-s64-c1-o5 | read | 1,000,000 | 4.0 KiB | yes | no | none | 0.000 |
| q1-read-zipf99-s64-c1-o5 | read | 1,000,000 | 4.0 KiB | yes | no | none | 0.000 |
| q1-mixed-50-50-s64-c1-o5 | read | 499,701 | 4.0 KiB | yes | no | none | 0.000 |
| q1-get-many-32-s64-c1-o5 | get_many | 999,990 | 4.0 KiB | yes | no | none | 0.000 |
| q1-read-uniform-s512-c1-o5 | read | 1,000,000 | 4.0 KiB | yes | no | none | 0.000 |
| q1-read-zipf99-s512-c1-o5 | read | 1,000,000 | 4.0 KiB | yes | no | none | 0.000 |
| q1-mixed-50-50-s512-c1-o5 | read | 499,701 | 4.0 KiB | yes | no | none | 0.000 |
| q1-get-many-32-s512-c1-o5 | get_many | 999,990 | 4.0 KiB | yes | no | none | 0.000 |
| q1-read-uniform-s1024-c1-o5 | read | 1,000,000 | 4.0 KiB | yes | no | none | 0.000 |
| q1-read-zipf99-s1024-c1-o5 | read | 1,000,000 | 4.0 KiB | yes | no | none | 0.000 |
| q1-mixed-50-50-s1024-c1-o5 | read | 499,701 | 4.0 KiB | yes | no | none | 0.000 |
| q1-get-many-32-s1024-c1-o5 | get_many | 999,990 | 4.0 KiB | yes | no | none | 0.000 |
| q1-read-uniform-s8192-c1-o5 | read | 1,000,000 | 12.0 KiB | yes | no | none | 0.000 |
| q1-read-zipf99-s8192-c1-o5 | read | 1,000,000 | 12.0 KiB | yes | no | none | 0.000 |
| q1-mixed-50-50-s8192-c1-o5 | read | 499,903 | 12.0 KiB | yes | no | none | 0.000 |
| q1-get-many-32-s8192-c1-o5 | get_many | 999,913 | 12.0 KiB | yes | no | none | 0.000 |
| q2-read-1k-10000-o5 | read | 600,000 | 4.0 KiB | yes | no | none | 0.000 |
| q2-read-1k-50000-o5 | read | 2,999,989 | 4.0 KiB | yes | no | none | 0.000 |
| q2-read-1k-100000-o5 | read | 5,763,416 | 4.0 KiB | yes | no | none | 0.000 |
| q6-replay-k1-o5 | get | 2,076,672 | 4.4 KiB | yes | no | none | 0.000 |
| q6-replay-k2-o5 | get | 2,076,672 | 4.4 KiB | yes | no | none | 0.000 |
| q6-replay-k4-o5 | get | 2,076,672 | 4.4 KiB | yes | no | none | 0.000 |
| q6-replay-k8-o5 | get | 2,076,672 | 4.4 KiB | yes | no | none | 0.000 |

Cache state: coordinator explicit cache and value cache configured 0 B; owner reads qualified as live NVMe reads (`cache_served_all_reads=false`); OS caches not dropped and engine caches not evicted per case. `live reads/op` counts owner logical reads, `device reads/op` counts owner block-device reads. Their difference is the target page-cache hit share [INFERENCE]; `completed_read_bytes` per read is 4 KiB for the Q1 64 B-1 KiB cells and 12 KiB for the Q1 8 KiB cells; Q2/Q6 values are in the read-source table [INFERENCE: 4 KiB block granularity]. Mixed rows share one case: CPU is per mixed operation, the read columns are per read operation. The `get_many` columns are per call. Owner cgroup MemoryMax is 16.00 GiB. Peak owner memory: Q1 3.31 GiB max for 64 B-1 KiB (1.25 GiB for 8 KiB), Q2 3.11 GiB, Q6 0.66 GiB; device reads/read-op: Q1 0.000 max, Q2 0.000, Q6 0.000. No read cell reaches the cgroup cap in this window.

### Q2 capacity ladder (open loop, 60 s)

Warm-up precedes the 60 s window; offered counts are successes plus rejections. Steady is the harness rule (second-half completion rate within 20% of first-half); ratio is second/first. Capacity = highest offered rate with 0 rejections and response p99 ≤ target. Native twin: windows 4-5; see the native comparison.

| arm | offered/s | offered n | ok | rejected | ok % | ok/s | steady | API p99 | resp p50 | resp p99 | resp p999 | rej resp p99 | sched p50/p99 | CPU µs/op | 1 ms | 5 ms |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| q2-read-1k-10000-o5 | 10,000 | 600,000 | 600,000 | 0 | 100.000% | 9,999.9 | yes (0.9999) | 150.4 | 1,063.7 | 1,920.3 | 2,033.3 | — | 1,021.3 / 1,875.9 | 29.2 | fail (resp p99 1,920.3 µs) | pass |
| q2-read-1k-50000-o5 | 50,000 | 3,000,000 | 2,999,989 | 11 | 100.000% | 49,999.3 | yes (1.0000) | 54.5 | 1,192.4 | 1,967.3 | 2,513.0 | 332.5 | 1,153.5 / 1,924.8 | 24.1 | fail (11 rej) | fail |
| q2-read-1k-100000-o5 | 100,000 | 6,000,000 | 5,763,416 | 236,584 | 96.057% | 96,053.4 | yes (0.9971) | 51.0 | 1,401.1 | 2,017.0 | 2,814.1 | 878.8 | 1,363.5 / 1,976.9 | 23.4 | fail (236,584 rej) | fail |

Read: 1 ms has no passing point; 5 ms passes at 10,000; highest passing 5 ms rate 10,000, next 50,000 fails (11 rejected); service clock passes at 10,000. CPU is cell CPU divided by successful operations, so rejected arrivals remain in the numerator.

### Q6 Sui mainnet replay (exploratory)

Hash-pinned mainnet fixture; depth = checkpoint pipeline depth. Rows are classified `exploratory`: the replay memory admission has no reviewed peak, so the harness withholds the `completed` analysis status. Native twin: the out15 remainder; see the native comparison.

| depth | commits | gets | total ops | s | commits/s | ops/s | commit API p50 | p99 | p999 | commit resp p99 | get API p50 | p99 | p999 | get resp p99 | get resp p999 | get sched p50/p99 | device reads/get | CPU µs/op | peak replay GiB (status) |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| 1 | 12,288 | 2,076,672 | 2,088,960 | 79.6 | 154.4 | 26,249.7 | 469.6 | 1,895.7 | 2,053.0 | 1,898.4 | 27.9 | 36.2 | 164.2 | 4,795.4 | 10,144.7 | 2.2 / 4,767.6 | 0.000 | 23.8 | 6.59 (exploratory) |
| 2 | 12,288 | 2,076,672 | 2,088,960 | 74.5 | 164.9 | 28,033.5 | 466.0 | 1,907.1 | 2,113.1 | 1,911.6 | 28.2 | 40.9 | 835.7 | 6,207.6 | 26,923.4 | 2.2 / 6,179.2 | 0.000 | 23.7 | 6.61 (exploratory) |
| 4 | 12,288 | 2,076,672 | 2,088,960 | 74.0 | 166.1 | 28,240.8 | 456.8 | 1,876.1 | 2,066.1 | 1,880.3 | 27.9 | 40.8 | 829.3 | 6,163.9 | 62,747.2 | 2.1 / 6,136.2 | 0.000 | 24.1 | 6.61 (exploratory) |
| 8 | 12,288 | 2,076,672 | 2,088,960 | 74.0 | 166.1 | 28,235.0 | 463.1 | 1,903.9 | 2,071.6 | 1,908.3 | 27.9 | 40.8 | 839.1 | 6,162.6 | 135,140.7 | 2.2 / 6,135.0 | 0.000 | 24.1 | 6.61 (exploratory) |

Q6 notes: every row is `exploratory` (no reviewed replay peak; `qualified_peak_bytes=null`). Counts per depth: 12,288 commits and 2,076,672 gets; commit p999 rests on about 12 samples. The owner device read delta is 0 at all depths while the live-read qualification records 2,076,672 completed owner reads, so the target page cache served the gets [INFERENCE]. Peak replay memory is 6.59 GiB-6.61 GiB of the 32 GiB replay admission cap; service cgroup limit 16 GiB. The Q6 `config.json` backend kind is `tidehunter_tcp`; its `live-nvme-expected.json` transport is `rdma` and the receipt control transport is `tcp`/`mutual_tls`, so the data path is the same NVMe-oF/RDMA path as Q1 and Q2.

### Pack on/off

Same workload fields; only the frame packing switch differs. `frame amp` = frame-encoded bytes / accepted user value bytes; `lease amp` = leased bytes / accepted user value bytes; accepted bytes = successful operations × value size. This uses the accepted payload, so rejecting Q2 cells are not understated by the harness's planned-payload denominators; device bytes are the owner block-device write delta over the case. `values/frame` and `overlap` are the actual packing signal; at c1 the pack arm has one batch per frame and differs only by block padding.

| cell | arm | API p99 | resp p99 | frames | values/frame | batches/frame | padding | frame amp | lease amp | overlapped writes | overlap | device writes | accepted payload | device bytes/accepted |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| Q1 put 64 B | off | 62.8 | 63.7 | 1,000,000 | 1.00 | 1.00 | 94.1% | 3.75 | 64.00 | 0 | 0.00% | 3.92 GiB | 61.0 MiB | 65.74 |
| Q1 put 64 B | pack | 73.6 | 74.5 | 1,000,000 | 1.00 | 1.00 | 0.0% | 3.75 | 3.75 | 0 | 0.00% | 257.3 MiB | 61.0 MiB | 4.22 |
| Q1 put 1 KiB | off | 64.6 | 67.4 | 1,000,000 | 1.00 | 1.00 | 70.7% | 1.17 | 4.00 | 0 | 0.00% | 3.92 GiB | 976.6 MiB | 4.11 |
| Q1 put 1 KiB | pack | 79.2 | 81.2 | 1,000,000 | 1.00 | 1.00 | 0.0% | 1.17 | 1.17 | 0 | 0.00% | 1.16 GiB | 976.6 MiB | 1.22 |

## Window 4: native, 1 host

Arm: `native`, one host, one native shard (`native_shards` 1, `fnv1a64(key) mod N`). Fleet `bench-2b6310b483884dd5`, one z4m-highmem-16 host (16 vCPU, `MemTotal` 125,178,604 kB), service cgroup limit 16,384 MiB. 64/64 run cells completed; 28 planned cells were skipped by the reviewed skip set and are window 5's. The controller receipt status is `incomplete` because of those reviewed skips; the generation-bound export covers all 64 run cells. Cell span 16:09:15-18:54:44 UTC (2.76 h). Kernel `5.14.0-687.49.1+2.1.el9_8_ciq.x86_64`, Rocky Linux 9.8, ext4, same image as windows 1-3.

Cells: 64; cohorts: q1, q2; backend: native; hosts: 1; sum of measurement windows: 0.23 h; median measurement window 10 s. Each reference cell runs three times, labelled `o1`, `o2` and `o5`; the label pairs that repetition with the 1-, 2- and 5-owner distributed window. The three arms use the same config and dataset.
Not in this window: Q5, Q6, Q2 100k and Q2 50k o2/o5 (window 5).

### Q1 service cost at c1 (native)

Closed loop, one call in flight. API = service time; resp = arrival to completion; sched = resp - API. The native acknowledgement string is `native write acknowledgement; no foreground Value-WAL fsync`; the distributed string is `RF1 complete batch and all earlier batches appended to the configured owner Value-WAL (page cache); background fsync, explicit flush; no replication`. Both acknowledge at the page cache and neither is fsync-durable; the wording differs but the tier matches. The native database path is under `/mnt/tidehunter-kv-comparison`; `backing_block_device` is `not verified by the adapter`, so the storage medium of the native database is not verified. The host reports NVMe models `nvme_card0` and `nvme_card-pd` with an ext4 root [INFERENCE: the data root is on one of the two devices].

| B | workload | n | o1 calls/s | o2 calls/s | o5 calls/s | o1 API p50 | o2 API p50 | o5 API p50 | o1 API p99 | o2 API p99 | o5 API p99 |
|---|---|---|---|---|---|---|---|---|---|---|---|
| 64 | read-uniform | 1,000,000 | 109,328.3 | 106,210.3 | 111,428.8 | 1.6 | 1.7 | 1.6 | 2.9 | 2.8 | 2.8 |
| 64 | read-zipf | 1,000,000 | 112,428.8 | 114,428.4 | 113,522.8 | 1.4 | 1.5 | 1.4 | 2.8 | 2.9 | 2.7 |
| 64 | put-new | 1,000,000 | 85,649.7 | 83,966.6 | 85,472.4 | 3.5 | 3.5 | 3.4 | 8.0 | 8.0 | 7.9 |
| 64 | mixed-put | 500,299 | 89,430.2 | 90,777.8 | 90,434.4 | 3.1 | 3.1 | 3.1 | 7.9 | 7.7 | 7.5 |
| 64 | mixed-read | 499,701 | 89,430.2 | 90,777.8 | 90,434.4 | 2.0 | 2.0 | 2.0 | 3.7 | 3.6 | 3.6 |
| 64 | get_many-32 | 31,250 calls / 1,000,000 keys | 13,941.2 | 13,603.9 | 13,584.8 | 54.1 | 55.2 | 55.1 | 65.1 | 67.4 | 67.5 |
| 512 | read-uniform | 1,000,000 | 106,051.1 | 102,978.3 | 106,490.8 | 1.8 | 1.9 | 1.8 | 3.3 | 3.4 | 3.3 |
| 512 | read-zipf | 1,000,000 | 107,858.5 | 109,835.5 | 106,258.7 | 1.6 | 1.6 | 1.6 | 3.2 | 2.6 | 3.3 |
| 512 | put-new | 1,000,000 | 81,169.5 | 80,974.1 | 80,855.0 | 3.6 | 3.6 | 3.6 | 9.4 | 9.4 | 9.4 |
| 512 | mixed-put | 500,299 | 89,684.5 | 85,668.9 | 88,004.5 | 3.1 | 3.3 | 3.2 | 8.0 | 8.7 | 8.3 |
| 512 | mixed-read | 499,701 | 89,684.5 | 85,668.9 | 88,004.5 | 2.1 | 2.3 | 2.2 | 4.0 | 4.8 | 4.6 |
| 512 | get_many-32 | 31,250 calls / 1,000,000 keys | 12,111.6 | 12,426.5 | 12,429.6 | 63.2 | 62.5 | 62.2 | 79.0 | 74.5 | 74.4 |
| 1024 | read-uniform | 1,000,000 | 104,170.1 | 101,753.7 | 104,868.9 | 2.2 | 2.2 | 2.1 | 3.0 | 3.0 | 2.9 |
| 1024 | read-zipf | 1,000,000 | 108,110.3 | 105,803.9 | 108,881.4 | 1.7 | 2.0 | 1.7 | 2.9 | 3.5 | 2.9 |
| 1024 | put-new | 1,000,000 | 75,627.3 | 77,841.9 | 76,041.6 | 4.0 | 3.9 | 3.9 | 12.1 | 11.8 | 12.2 |
| 1024 | mixed-put | 500,299 | 82,183.6 | 84,350.4 | 83,483.1 | 3.5 | 3.6 | 3.5 | 9.7 | 10.2 | 9.9 |
| 1024 | mixed-read | 499,701 | 82,183.6 | 84,350.4 | 83,483.1 | 2.8 | 2.8 | 2.8 | 7.0 | 7.1 | 6.9 |
| 1024 | get_many-32 | 31,250 calls / 1,000,000 keys | 11,835.1 | 11,911.4 | 11,614.3 | 63.6 | 63.3 | 63.7 | 80.5 | 84.9 | 92.4 |
| 8192 | read-uniform | 1,000,000 | 92,329.9 | 92,636.2 | 91,864.9 | 3.0 | 3.0 | 3.0 | 3.9 | 3.8 | 3.8 |
| 8192 | read-zipf | 1,000,000 | 97,415.4 | 98,583.5 | 99,733.0 | 2.2 | 2.3 | 2.2 | 3.7 | 3.8 | 3.7 |
| 8192 | put-new | 1,000,000 | 46,391.4 | 46,791.7 | 45,787.3 | 8.0 | 8.0 | 8.1 | 22.6 | 22.2 | 22.2 |
| 8192 | mixed-put | 500,097 | 59,229.3 | 58,896.8 | 59,151.7 | 7.7 | 7.8 | 7.8 | 20.1 | 21.1 | 20.2 |
| 8192 | mixed-read | 499,903 | 59,229.3 | 58,896.8 | 59,151.7 | 3.4 | 3.4 | 3.5 | 9.7 | 10.2 | 9.6 |
| 8192 | get_many-32 | 31,250 calls / 1,000,000 keys | 8,307.7 | 8,282.5 | 8,281.1 | 92.4 | 93.0 | 92.6 | 110.2 | 110.5 | 110.3 |

| B | workload | o1 CPU µs/op | o2 CPU µs/op | o5 CPU µs/op | client peak GiB | client cap GiB | cgroup IO read GiB |
|---|---|---|---|---|---|---|---|
| 64 | read-uniform | 12.0 | 12.3 | 11.9 | 2.33-2.36 | 16.00 | 0.00 |
| 64 | read-zipf | 11.8 | 11.5 | 11.7 | 2.35-2.35 | 16.00 | 0.00 |
| 64 | put-new | 16.9 | 17.2 | 16.7 | 2.85-2.87 | 16.00 | 0.00 |
| 64 | mixed-put | 15.0 | 14.8 | 15.4 | 2.68-2.72 | 16.00 | 0.00 |
| 64 | mixed-read | 15.0 | 14.8 | 15.4 | 2.68-2.72 | 16.00 | 0.00 |
| 64 | get_many-32 | 73.8 | 104.3 | 75.9 | 2.16-2.22 | 16.00 | 0.00 |
| 512 | read-uniform | 12.2 | 12.7 | 12.4 | 4.17-4.19 | 16.00 | 0.00 |
| 512 | read-zipf | 12.2 | 11.0 | 12.3 | 4.16-4.18 | 16.00 | 0.00 |
| 512 | put-new | 18.9 | 18.5 | 18.5 | 5.19-5.27 | 16.00 | 0.00 |
| 512 | mixed-put | 14.5 | 16.2 | 15.3 | 4.66-4.78 | 16.00 | 0.00 |
| 512 | mixed-read | 14.5 | 16.2 | 15.3 | 4.66-4.78 | 16.00 | 0.00 |
| 512 | get_many-32 | 85.5 | 83.6 | 83.6 | 3.93-3.94 | 16.00 | 0.00 |
| 1024 | read-uniform | 11.5 | 11.7 | 11.4 | 6.22-6.23 | 16.00 | 0.00 |
| 1024 | read-zipf | 11.1 | 11.8 | 11.0 | 6.21-6.23 | 16.00 | 0.00 |
| 1024 | put-new | 19.9 | 19.4 | 19.7 | 7.88-7.92 | 16.00 | 0.00 |
| 1024 | mixed-put | 16.5 | 16.2 | 16.3 | 7.05-7.05 | 16.00 | 0.00 |
| 1024 | mixed-read | 16.5 | 16.2 | 16.3 | 7.05-7.05 | 16.00 | 0.00 |
| 1024 | get_many-32 | 88.7 | 95.1 | 117.6 | 6.09-6.11 | 16.00 | 0.00 |
| 8192 | read-uniform | 12.7 | 12.6 | 12.8 | 5.18-5.19 | 16.00 | 0.00 |
| 8192 | read-zipf | 12.2 | 12.1 | 11.9 | 5.18-5.19 | 16.00 | 0.00 |
| 8192 | put-new | 36.0 | 35.7 | 36.3 | 15.25-15.26 | 16.00 | 0.00 |
| 8192 | mixed-put | 24.9 | 25.0 | 25.0 | 10.14-10.14 | 16.00 | 0.00 |
| 8192 | mixed-read | 24.9 | 25.0 | 25.0 | 10.14-10.14 | 16.00 | 0.00 |
| 8192 | get_many-32 | 124.3 | 124.7 | 124.7 | 5.05-5.05 | 16.00 | 0.00 |

CPU is process CPU over the measurement interval divided by the operations (per call for `get_many`); the scope includes the driver and oracle (upper bound). Peak is `MemoryPeak` of the native service cgroup over the three arms; the cap is the same cgroup `MemoryMax`. `cgroup IO read GiB` is the unit `IOReadBytes` over the whole case (maximum over the arms), not per operation; it is 0.00 for every Q1 row.

### Q2 read ladder (native, open loop, 60 s)

Warm-up precedes the 60 s window. Capacity rule as in the distributed windows: highest offered rate with 0 rejections and response p99 at or below the target.

| op | arm | offered/s | offered n | ok | rejected | ok % | ok/s | API p99 | resp p50 | resp p99 | resp p999 | sched p50/p99 | CPU µs/op | 1 ms | 5 ms |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| read | o1 | 10,000 | 600,000 | 600,000 | 0 | 100.000% | 9,999.9 | 4.6 | 1,025.7 | 1,893.7 | 1,981.6 | 1,022.5 / 1,890.4 | 11.9 | fail (resp p99 1,893.7 µs) | pass |
| read | o2 | 10,000 | 600,000 | 600,000 | 0 | 100.000% | 9,999.8 | 4.7 | 1,095.9 | 1,969.3 | 2,064.8 | 1,092.8 / 1,966.1 | 11.9 | fail (resp p99 1,969.3 µs) | pass |
| read | o5 | 10,000 | 600,000 | 600,000 | 0 | 100.000% | 9,999.9 | 4.6 | 1,019.0 | 1,886.7 | 1,979.5 | 1,015.9 / 1,883.7 | 11.9 | fail (resp p99 1,886.7 µs) | pass |
| read | o1 | 50,000 | 3,000,000 | 3,000,000 | 0 | 100.000% | 49,999.3 | 4.0 | 1,127.4 | 1,937.0 | 2,041.1 | 1,124.7 / 1,934.0 | 10.6 | fail (resp p99 1,937.0 µs) | pass |

### Native WAL evidence (Q1 put_new)

`logical_wal_bytes` is the `wal_written_bytes_type` counter delta over the measurement (`scope`: post-warmup to completion, background logical WAL records, not physical device bytes); `value WAL file` is `value_wal_file_bytes` after the case; `cgroup IO write` is the unit `IOWriteBytes`. `logical B/entry` includes the 32 B key and the WAL record framing.

| B | arms | payload GiB | puts | logical WAL GiB | logical/payload | logical B/entry | value WAL file GiB | file/payload | cgroup IO write GiB | IO/payload |
|---|---|---|---|---|---|---|---|---|---|---|
| 64 | 3 | 0.06 | 1,000,000 | 0.101 | 1.6875 | 108 | 0.88 | 14.68 | 1.04 | 17.37 |
| 512 | 3 | 0.48 | 1,000,000 | 0.518 | 1.0859 | 556 | 3.12 | 6.55 | 3.35 | 7.03 |
| 1024 | 3 | 0.95 | 1,000,000 | 0.995 | 1.0430 | 1,068 | 5.75 | 6.03 | 5.91 | 6.20 |
| 8192 | 3 | 7.63 | 1,000,000 | 7.670 | 1.0054 | 8,236 | 14.00 | 1.84 | 13.89 | 1.82 |

The three repetitions report the same logical WAL bytes and the same Value-WAL file length for each value size; cgroup IO writes differ by at most 99 MB between arms. The file length is the allocated Value-WAL file, not bytes written [INFERENCE from `space_amplification` and the index-WAL difference].

## Window 5: native, 1 host (Q2 and Q5, 16 cells)

Arm: `native`, one host. Fleet `bench-daa8a57224474a03`, z4m-highmem-16, service cgroup limit 16,384 MiB. 16 cells completed before the controller stopped on a Q6 preflight admission error (`durability` key not admitted by the sealed binary); 1 cell failed and 11 were not attempted. The 16 completed cells are kept; the 12 remaining Q6 cells ran in the out15 remainder window (next section), so window 5 is 28/28. Spend 1.2430 h, USD 4.09 upper bound; cumulative campaign USD 149.05. No comparison.csv was exported, so Q2/Q5 latency percentiles are rebuilt from each case's `result/samples.csv` with the same nearest-rank rule.

Cells: 16 completed; cohorts: q2, q5; backend: native; hosts: 1. The controller stopped on a Q6 preflight admission error after these 16 cells; the 12 Q6 cells ran in the out15 remainder window after the `durability` admission fix (next section).

### Q2 ladder (native, open loop, 60 s)

Percentiles are exact nearest-rank values rebuilt from each case's `result/samples.csv` (`ceil(N*q)-1` over the measurement success rows), the same rule the exporter uses. The failed export has no `comparison.csv`, so no histogram ceiling is used.

| op | arm | offered/s | offered n | ok | rejected | ok % | ok/s | API p99 | resp p50 | resp p99 | resp p999 | sched p50/p99 | CPU µs/op | 1 ms | 5 ms |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| put | o1 | 10,000 | 600,000 | 600,000 | 0 | 100.000% | 9,999.7 | 15.7 | 1,052.3 | 1,928.5 | 2,021.7 | 1,047.9 / 1,924.0 | 16.0 | fail (resp p99 1,928.5 µs) | pass |
| put | o1 | 50,000 | 3,000,000 | 2,991,508 | 8,492 | 99.717% | 49,857.0 | 13.4 | 1,144.7 | 2,813.1 | 7,220.1 | 1,139.2 / 2,637.3 | 19.1 | fail (8,492 rej) | fail |
| put | o1 | 100,000 | 6,000,000 | 5,683,762 | 316,238 | 94.729% | 94,715.0 | 11.1 | 1,235.5 | 5,068.0 | 14,734.1 | 1,230.9 / 4,821.3 | 18.7 | fail (316,238 rej) | fail |
| read | o2 | 50,000 | 3,000,000 | 3,000,000 | 0 | 100.000% | 49,998.5 | 4.0 | 1,117.6 | 1,931.3 | 2,032.6 | 1,115.0 / 1,928.4 | 10.5 | fail (resp p99 1,931.3 µs) | pass |
| read | o5 | 50,000 | 3,000,000 | 3,000,000 | 0 | 100.000% | 49,999.3 | 4.0 | 1,125.9 | 1,937.0 | 2,039.3 | 1,123.2 / 1,934.1 | 10.5 | fail (resp p99 1,937.0 µs) | pass |
| read | o1 | 100,000 | 6,000,000 | 6,000,000 | 0 | 100.000% | 99,997.3 | 3.8 | 1,215.4 | 1,948.5 | 2,026.3 | 1,212.8 / 1,945.7 | 10.4 | fail (resp p99 1,948.5 µs) | pass |
| read | o2 | 100,000 | 6,000,000 | 6,000,000 | 0 | 100.000% | 99,997.5 | 3.8 | 1,219.2 | 1,953.0 | 2,017.6 | 1,216.5 / 1,950.1 | 10.5 | fail (resp p99 1,953.0 µs) | pass |
| read | o5 | 100,000 | 6,000,000 | 6,000,000 | 0 | 100.000% | 99,997.4 | 3.8 | 1,216.8 | 1,955.4 | 2,036.9 | 1,214.1 / 1,952.6 | 10.4 | fail (resp p99 1,955.4 µs) | pass |

### Q5 put_batch shape (native, closed loop)

One call per batch. `logical WAL` and `value WAL file` come from `write_space_evidence`; CPU is process CPU over the measurement divided by batches or keys.

| batch | c | batches | keys | batches/s | keys/s | API p50 | API p99 | API p999 | resp p99 | sched p50/p99 | CPU µs/batch | CPU µs/key | logical WAL GiB | logical/payload | value WAL file GiB |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| 32 | 1 | 31,250 | 1,000,000 | 8,942.7 | 286,166.5 | 45.5 | 122.1 | 306.6 | 202.1 | 35.8 / 79.4 | 255.5 | 8.0 | 0.99 | 1.04 | 5.75 |
| 32 | 4 | 31,250 | 1,000,000 | 21,492.7 | 687,765.7 | 96.0 | 256.1 | 2,783.6 | 325.5 | 59.6 / 96.7 | 302.3 | 9.4 | 0.99 | 1.04 | 5.75 |
| 32 | 8 | 31,250 | 1,000,000 | 27,285.8 | 873,144.8 | 185.6 | 462.1 | 3,333.0 | 536.0 | 66.7 / 141.4 | 338.8 | 10.6 | 0.99 | 1.04 | 5.75 |
| 32 | 16 | 31,250 | 1,000,000 | 28,795.6 | 921,458.4 | 355.8 | 1,154.9 | 3,988.5 | 1,221.0 | 64.3 / 222.5 | 320.7 | 10.0 | 0.99 | 1.04 | 5.75 |
| 256 | 1 | 3,906 | 999,936 | 1,268.7 | 324,783.6 | 288.2 | 816.0 | 3,558.4 | 1,445.7 | 280.9 / 672.3 | 1,753.0 | 6.8 | 0.99 | 1.04 | 5.75 |
| 256 | 4 | 3,906 | 999,936 | 2,801.7 | 717,247.0 | 773.3 | 1,653.3 | 4,601.1 | 2,243.5 | 473.2 / 775.4 | 2,116.1 | 8.3 | 0.99 | 1.04 | 5.75 |
| 256 | 8 | 3,906 | 999,936 | 3,610.4 | 924,257.8 | 1,456.0 | 4,758.9 | 6,356.1 | 5,262.7 | 438.0 / 692.5 | 2,239.2 | 8.7 | 0.99 | 1.04 | 5.75 |
| 256 | 16 | 3,906 | 999,936 | 3,794.2 | 971,306.2 | 3,437.9 | 8,146.4 | 9,389.7 | 8,557.2 | 417.8 / 1,533.6 | 2,212.8 | 8.6 | 0.99 | 1.04 | 5.75 |

## Window 5 remainder: native Q6 replay (exploratory)

Fleet `bench-8cff79ab1ebe47c6` (remainder15, 12/12 cells, USD 1.73). This completes the 12 Q6 cells left by the window-5 failure; the earlier attempts were the package13 and out14 remainder windows (0/12 and 1/12) plus their requalifications. All 12 cells are `exploratory`: the replay memory admission has no reviewed peak.

Cells: 12; all exploratory (no reviewed replay peak, `qualified_peak_bytes=null`). Native `replay_minimum_seconds` is 5; the distributed windows use the 60 s measurement. The native `replay_gate_deviation` field reads `gate_only:minimum_measurement_seconds native=5 distributed=60; repetitions=4096 unchanged`.

### Q6 Sui mainnet replay (native, exploratory)

Same hash-pinned mainnet fixture as the distributed Q6 cells. `min s` is the case's `replay_minimum_seconds`; CPU is process CPU per operation.

| depth | arm | commits | gets | total ops | s | commits/s | ops/s | commit p50 | commit p99 | commit p999 | commit resp p99 | get p50 | get p99 | get p999 | get resp p99 | get sched p50/p99 | CPU µs/op | peak replay GiB | min s |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| 1 | o1 | 12,288 | 2,076,672 | 2,088,960 | 19.4 | 632.3 | 107,490.1 | 251.0 | 838.3 | 962.0 | 840.9 | 2.0 | 6.1 | 13.0 | 1,035.5 | 2.1 / 1,034.0 | 17.1 | 6.58 | 5 |
| 1 | o2 | 12,288 | 2,076,672 | 2,088,960 | 19.2 | 639.4 | 108,695.5 | 264.1 | 842.5 | 980.9 | 844.5 | 1.9 | 6.2 | 12.9 | 1,036.2 | 2.0 / 1,034.3 | 16.5 | 6.58 | 5 |
| 1 | o5 | 12,288 | 2,076,672 | 2,088,960 | 19.6 | 625.8 | 106,388.1 | 274.7 | 840.9 | 939.8 | 843.5 | 2.0 | 6.0 | 13.2 | 1,064.3 | 2.1 / 1,062.8 | 17.0 | 6.58 | 5 |
| 2 | o1 | 12,288 | 2,076,672 | 2,088,960 | 14.4 | 853.0 | 145,002.8 | 280.2 | 993.6 | 1,084.1 | 999.2 | 1.9 | 4.9 | 8.7 | 1,326.0 | 2.1 / 1,324.2 | 16.9 | 6.59 | 5 |
| 2 | o2 | 12,288 | 2,076,672 | 2,088,960 | 14.9 | 822.9 | 139,896.9 | 269.2 | 981.9 | 1,038.9 | 988.6 | 2.0 | 5.0 | 8.6 | 1,352.8 | 2.2 / 1,351.1 | 17.3 | 6.58 | 5 |
| 2 | o5 | 12,288 | 2,076,672 | 2,088,960 | 14.8 | 828.8 | 140,901.8 | 311.1 | 966.4 | 1,109.8 | 972.5 | 1.9 | 4.9 | 8.3 | 1,341.1 | 2.2 / 1,339.4 | 17.4 | 6.59 | 5 |
| 4 | o1 | 12,288 | 2,076,672 | 2,088,960 | 14.7 | 838.5 | 142,538.9 | 301.6 | 974.1 | 1,141.7 | 980.4 | 2.0 | 4.7 | 8.7 | 1,340.0 | 2.2 / 1,338.3 | 17.4 | 6.58 | 5 |
| 4 | o2 | 12,288 | 2,076,672 | 2,088,960 | 14.8 | 832.1 | 141,455.8 | 273.2 | 914.3 | 1,055.0 | 921.3 | 2.0 | 4.9 | 8.6 | 1,333.0 | 2.1 / 1,331.4 | 17.2 | 6.58 | 5 |
| 4 | o5 | 12,288 | 2,076,672 | 2,088,960 | 14.7 | 833.5 | 141,686.8 | 298.6 | 890.8 | 967.1 | 892.6 | 2.0 | 5.1 | 8.7 | 1,365.8 | 2.1 / 1,363.8 | 17.1 | 6.58 | 5 |
| 8 | o1 | 12,288 | 2,076,672 | 2,088,960 | 14.6 | 844.4 | 143,548.2 | 267.9 | 852.7 | 973.4 | 857.2 | 2.0 | 5.0 | 8.8 | 1,330.3 | 2.2 / 1,328.4 | 16.8 | 6.58 | 5 |
| 8 | o2 | 12,288 | 2,076,672 | 2,088,960 | 15.2 | 806.3 | 137,064.7 | 290.3 | 894.2 | 1,030.5 | 899.9 | 2.0 | 5.8 | 9.3 | 1,381.5 | 2.2 / 1,379.8 | 17.3 | 6.58 | 5 |
| 8 | o5 | 12,288 | 2,076,672 | 2,088,960 | 15.1 | 812.7 | 138,153.6 | 291.4 | 941.5 | 1,039.4 | 948.3 | 2.0 | 4.9 | 8.4 | 1,370.7 | 2.2 / 1,368.8 | 17.4 | 6.58 | 5 |

Out14 `k1-o1` is supporting evidence only, not a table row: it measured 19.53 s and 106,981 ops/s with commit API p50 261.1 µs / p99 862.8 µs and get API p50 1.965 µs / p99 6.655 µs, consistent with the out15 `k1-o1` row. Its `result/summary.json` status is `completed`, but it has no `case-summary.json`, so it carries no qualification evidence.

## Owner-count scaling: 1, 2 and 5 owners

Window 3 has 5 owners on 6 hosts; window 2 has 2 owners on 3 hosts; window 1 has 1 owner on 2 hosts. 24 Q1 rows, 3 Q2 arms and 4 Q6 depths match by workload and value size across the windows shown; cells that a window did not run are absent. Rate is the cell success rate; mixed put/read rows share the same cell rate.

### Q1 service cost, 1, 2, 5 owners

| B | workload | n | W1 ops/s | W2 ops/s | W3 ops/s | W2/W1 | W3/W1 | W1 API p50 | W2 API p50 | W3 API p50 | W1 API p99 | W2 API p99 | W3 API p99 | W1 API p999 | W2 API p999 | W3 API p999 |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| 64 | read-uniform | 1,000,000 | 18,542.6 | 30,260.0 | 29,170.8 | 1.63x | 1.57x | 30.1 | 29.6 | 30.5 | 113.4 | 36.3 | 38.0 | 136.9 | 63.0 | 175.9 |
| 64 | read-zipf | 1,000,000 | 29,192.6 | 30,513.6 | 29,306.9 | 1.05x | 1.00x | 29.0 | 29.1 | 30.3 | 106.4 | 35.5 | 37.9 | 166.1 | 170.1 | 188.6 |
| 64 | put-new | 1,000,000 | 21,127.4 | 20,194.9 | 19,328.9 | 0.96x | 0.91x | 42.5 | 45.1 | 47.3 | 54.9 | 60.6 | 62.8 | 149.2 | 106.3 | 176.7 |
| 64 | mixed-put | 500,299 | 15,256.8 | 22,567.9 | 21,892.8 | 1.48x | 1.43x | 44.3 | 46.8 | 49.0 | 58.4 | 61.1 | 64.4 | 136.5 | 105.4 | 173.8 |
| 64 | mixed-read | 499,701 | 15,256.8 | 22,567.9 | 21,892.8 | 1.48x | 1.43x | 51.4 | 31.4 | 32.7 | 386.2 | 54.3 | 64.4 | 629.5 | 173.4 | 199.1 |
| 64 | get_many-32 | 31,250 | 2,793.1 | 4,569.0 | 5,961.8 | 1.64x | 2.13x | 348.4 | 202.1 | 150.3 | 384.1 | 244.1 | 190.9 | 459.6 | 272.6 | 366.6 |
| 512 | read-uniform | 1,000,000 | 18,440.5 | 30,511.2 | 29,373.2 | 1.65x | 1.59x | 30.6 | 29.4 | 30.1 | 113.7 | 35.1 | 37.7 | 135.9 | 62.6 | 180.5 |
| 512 | read-zipf | 1,000,000 | 29,060.1 | 30,943.2 | 28,918.1 | 1.06x | 1.00x | 28.6 | 28.8 | 30.6 | 108.9 | 35.0 | 38.1 | 172.2 | 83.1 | 192.3 |
| 512 | put-new | 1,000,000 | 21,408.6 | 20,077.0 | 20,243.4 | 0.94x | 0.95x | 42.0 | 45.3 | 45.2 | 51.2 | 58.4 | 57.6 | 92.6 | 108.3 | 97.6 |
| 512 | mixed-put | 500,299 | 15,491.4 | 22,536.0 | 21,820.0 | 1.45x | 1.41x | 43.6 | 47.0 | 48.6 | 57.7 | 59.6 | 64.0 | 91.5 | 169.7 | 186.8 |
| 512 | mixed-read | 499,701 | 15,491.4 | 22,536.0 | 21,820.0 | 1.45x | 1.41x | 51.4 | 31.0 | 33.0 | 358.4 | 54.4 | 67.7 | 591.9 | 190.8 | 204.6 |
| 512 | get_many-32 | 31,250 | 2,796.4 | 4,637.7 | 5,957.0 | 1.66x | 2.13x | 347.5 | 199.3 | 150.7 | 382.5 | 240.6 | 191.3 | 479.8 | 269.6 | 329.0 |
| 1024 | read-uniform | 1,000,000 | 20,939.5 | 30,543.9 | 29,088.9 | 1.46x | 1.39x | 29.9 | 29.3 | 30.4 | 111.7 | 35.3 | 38.6 | 129.6 | 62.0 | 176.6 |
| 1024 | read-zipf | 1,000,000 | 28,587.0 | 30,626.5 | 29,120.5 | 1.07x | 1.02x | 29.2 | 29.2 | 30.4 | 109.2 | 35.3 | 38.1 | 170.7 | 166.0 | 191.5 |
| 1024 | put-new | 1,000,000 | 20,909.5 | 20,021.3 | 19,316.0 | 0.96x | 0.92x | 42.1 | 44.6 | 46.2 | 52.9 | 58.4 | 64.6 | 201.3 | 145.0 | 181.5 |
| 1024 | mixed-put | 500,299 | 15,360.7 | 22,114.5 | 21,662.6 | 1.44x | 1.41x | 43.9 | 47.8 | 48.8 | 57.7 | 61.2 | 66.1 | 152.1 | 139.9 | 131.6 |
| 1024 | mixed-read | 499,701 | 15,360.7 | 22,114.5 | 21,662.6 | 1.44x | 1.41x | 51.7 | 31.5 | 32.9 | 372.3 | 55.1 | 64.4 | 590.6 | 173.4 | 199.8 |
| 1024 | get_many-32 | 31,250 | 2,802.8 | 4,603.4 | 5,875.1 | 1.64x | 2.10x | 345.9 | 199.7 | 151.3 | 380.8 | 239.7 | 192.6 | 482.5 | 259.3 | 617.9 |
| 8192 | read-uniform | 1,000,000 | 27,653.1 | 27,876.7 | 27,159.7 | 1.01x | 0.98x | 32.6 | 32.1 | 33.1 | 38.0 | 38.2 | 39.7 | 60.3 | 72.5 | 173.6 |
| 8192 | read-zipf | 1,000,000 | 28,832.5 | 28,613.7 | 28,313.4 | 0.99x | 0.98x | 31.0 | 31.2 | 31.4 | 36.3 | 37.1 | 38.3 | 58.7 | 78.6 | 189.5 |
| 8192 | put-new | 1,000,000 | 14,279.2 | 14,171.6 | 13,639.3 | 0.99x | 0.96x | 59.6 | 62.3 | 64.6 | 75.0 | 82.2 | 89.9 | 200.9 | 160.3 | 210.9 |
| 8192 | mixed-put | 500,097 | 18,330.4 | 17,651.5 | 17,140.8 | 0.96x | 0.94x | 60.1 | 64.0 | 66.8 | 74.2 | 84.4 | 87.0 | 100.8 | 112.2 | 186.2 |
| 8192 | mixed-read | 499,903 | 18,330.4 | 17,651.5 | 17,140.8 | 0.96x | 0.94x | 33.3 | 34.4 | 35.7 | 46.8 | 54.6 | 70.0 | 172.0 | 184.1 | 210.7 |
| 8192 | get_many-32 | 31,250 | 2,838.7 | 4,120.3 | 5,560.1 | 1.45x | 1.96x | 333.9 | 218.7 | 154.9 | 359.2 | 270.8 | 207.1 | 375.7 | 294.9 | 841.7 |

Uniform read 64 B-1 KiB: rate 1.39-1.59x of W1, API p99 111.7-113.7 µs in W1 to 37.7-38.6 µs in W3. Zipf 64 B-1 KiB: rate 1.00-1.02x, p99 106.4-109.2 to 37.9-38.1 µs. Uniform-read p999 is 129.6-136.9 µs in W1, 62.0-63.0 µs in W2 and 175.9-180.5 µs in W3. `get_many`-32: 1.96-2.13x, API p50 333.9-348.4 to 150.3-154.9 µs. Pure put: 0.91-0.96x; mixed put: 0.94-1.43x.

Per-owner peak for 64 B-1 KiB Q1 read cells: W1 16.00-16.00 GiB, W2 8.23-8.23 GiB, W3 2.75-3.31 GiB; 8 KiB: W1 6.19-6.19 GiB, W2 3.10-3.10 GiB, W3 1.25-1.25 GiB; max device reads/read-op: W1 0.292, W2 0.000, W3 0.000. The W1 cap pressure and nonzero device reads do not return at larger owner counts [INFERENCE: per-owner page-cache relief].

### Per-owner memory peak and device reads (Q1 reads)

Range over every owner role and every Q1 read cell of that value band; `device reads/op` is the per-owner block-device read delta divided by that cell's read operation count.

| window | owners | 64 B-1 KiB peak GiB | 64 B-1 KiB device reads/op | 8 KiB peak GiB | 8 KiB device reads/op |
|---|---|---|---|---|---|
| W1 | 1 | 16.00-16.00 | 0.024-0.292 | 6.19-6.19 | 0.000-0.000 |
| W2 | 2 | 8.23-8.23 | 0.000-0.000 | 3.10-3.10 | 0.000-0.000 |
| W3 | 5 | 2.75-3.31 | 0.000-0.000 | 1.25-1.25 | 0.000-0.000 |

### Q2 read ladder, 1, 2, 5 owners

| offered/s | W1 ok/s | W2 ok/s | W3 ok/s | W2/W1 | W3/W1 | W1 resp p99 | W2 resp p99 | W3 resp p99 | W1 rejected | W2 rejected | W3 rejected |
|---|---|---|---|---|---|---|---|---|---|---|---|
| 10,000 | 9,999.7 | 9,999.8 | 9,999.9 | 1.00x | 1.00x | 1,979.6 | 2,019.1 | 1,920.3 | 0 | 0 | 0 |
| 50,000 | 49,999.1 | 49,998.9 | 49,999.3 | 1.00x | 1.00x | 1,966.8 | 1,955.3 | 1,967.3 | 0 | 0 | 11 |
| 100,000 | 96,609.3 | 97,089.1 | 96,053.4 | 1.00x | 0.99x | 2,006.7 | 1,985.8 | 2,017.0 | 203,286 | 174,524 | 236,584 |

### Q6 replay, 1, 2, 5 owners

| depth | W1 ops/s | W2 ops/s | W3 ops/s | W2/W1 | W3/W1 | W1 commit p50 | W2 commit p50 | W3 commit p50 | W1 get p50 | W2 get p50 | W3 get p50 |
|---|---|---|---|---|---|---|---|---|---|---|---|
| q6-replay-k1 | 26,592.4 | 26,498.1 | 26,249.7 | 1.00x | 0.99x | 399.9 | 372.2 | 469.6 | 28.1 | 28.2 | 27.9 |
| q6-replay-k2 | 28,661.4 | 28,437.4 | 28,033.5 | 0.99x | 0.98x | 408.1 | 378.4 | 466.0 | 27.8 | 28.0 | 28.2 |
| q6-replay-k4 | 29,025.0 | 28,431.0 | 28,240.8 | 0.98x | 0.97x | 385.9 | 378.6 | 456.8 | 27.6 | 28.2 | 27.9 |
| q6-replay-k8 | 28,318.8 | 28,381.8 | 28,235.0 | 1.00x | 1.00x | 403.0 | 383.8 | 463.1 | 28.4 | 28.1 | 27.9 |

Q6 total ops/s at 5 owners scales 0.97-1.00x of W1; commit API p50 is W1 385.9-408.1 µs, W2 372.2-383.8 µs, W3 456.8-469.6 µs and get API p50 is 27.6-28.4 µs in every window.

### Pack at c1, 1 and 5 owners

Packing switch off versus on in each window; `lease amp` = leased bytes / accepted user value bytes. W2 ran no pack cell.

| B | window | off device writes | pack device writes | off lease amp | pack lease amp | off API p99 | pack API p99 |
|---|---|---|---|---|---|---|---|
| 64 | W1 | 3.90 GiB | 237.3 MiB | 64.00 | 3.75 | 54.9 | 59.5 |
| 64 | W3 | 3.92 GiB | 257.3 MiB | 64.00 | 3.75 | 62.8 | 73.6 |
| 1024 | W1 | 3.90 GiB | 1.16 GiB | 4.00 | 1.17 | 52.9 | 64.0 |
| 1024 | W3 | 3.92 GiB | 1.16 GiB | 4.00 | 1.17 | 64.6 | 79.2 |

API p99 change from W1 to W3 (W3 minus W1), per arm: 64 B off +7.9 µs, pack +14.1 µs; 1 KiB off +11.7 µs, pack +15.2 µs. Lease amp is identical in both windows (64.00 to 3.75 at 64 B, 4.00 to 1.17 at 1 KiB), and pack cuts device writes to 237.3-257.3 MiB at 64 B and 1.16 GiB at 1 KiB from 3.90-3.92 GiB.

### Preload layout and the 16 GiB cap

`preload leased` is the owner Value-WAL extent at the measurement start (`measurement_read_evidence.start.live_nvmeof.leased_bytes`), a file-extent count, not proof of page-cache residency; `payload` is keys × value size. The 16 GiB figure is the harness service cgroup `MemoryMax`, not host RAM (119.4 GiB).

| window | value B | dataset keys | preload leased GiB | frames | bytes/frame | payload GiB | owner peak GiB | read API p99 |
|---|---|---|---|---|---|---|---|---|
| W1 | 64 | 4,194,304 | 16.00 | 4,194,312 | 4,096 | 0.25 | 16.00 | 113.4 |
| W1 | 512 | 4,194,304 | 16.00 | 4,194,312 | 4,096 | 2.00 | 16.00 | 113.7 |
| W1 | 1024 | 4,194,304 | 16.00 | 4,194,312 | 4,096 | 4.00 | 16.00 | 111.7 |
| W1 | 8192 | 524,288 | 6.00 | 524,296 | 12,288 | 4.00 | 6.19 | 38.0 |
| W2 | 64 | 4,194,304 | 16.00 | 4,194,312 | 4,096 | 0.25 | 8.23 | 36.3 |
| W2 | 512 | 4,194,304 | 16.00 | 4,194,312 | 4,096 | 2.00 | 8.23 | 35.1 |
| W2 | 1024 | 4,194,304 | 16.00 | 4,194,312 | 4,096 | 4.00 | 8.23 | 35.3 |
| W2 | 8192 | 524,288 | 6.00 | 524,296 | 12,288 | 4.00 | 3.10 | 38.2 |
| W3 | 64 | 4,194,304 | 16.00 | 4,194,312 | 4,096 | 0.25 | 3.31 | 38.0 |
| W3 | 512 | 4,194,304 | 16.00 | 4,194,312 | 4,096 | 2.00 | 3.31 | 37.7 |
| W3 | 1024 | 4,194,304 | 16.00 | 4,194,312 | 4,096 | 4.00 | 3.31 | 38.6 |
| W3 | 8192 | 524,288 | 6.00 | 524,296 | 12,288 | 4.00 | 1.25 | 39.7 |

In window 1 the 64 B, 512 B and 1 KiB cells preload 4,194,304 keys and the owner leases 17,179,901,952 B (16.00 GiB) as 4,194,312 frames at 4,096 B per frame, against 0.25/2/4 GiB of payload: the unpacked layout pads each value to one 4 KiB block. The read cells' own `write_space_evidence` is null; the put cells independently show 4,096 leased bytes per frame at c1 with 94.1% / 83.2% / 70.7% block padding for 64 B / 512 B / 1 KiB. The owner peak is exactly 17,179,869,184 B, the 16 GiB cgroup cap, and those cells have nonzero device reads (0.024-0.292 per read). The 8 KiB cell preloads 524,288 keys, leases 6.00 GiB (12,288 B per frame: 8 KiB payload plus one 4 KiB frame block) and peaks at 6.19 GiB; it has 0.000 device reads and a 38.0 µs p99. In window 2 the aggregate 64 B lease is the same 16.00 GiB and the per-owner peak is 8.23 GiB each (0.000 device reads, 36.3 µs p99); the half-and-half split is [INFERENCE], since only the aggregate lease and per-owner peaks are measured. Window 2's 8 KiB cell peaks at 3.10 GiB per owner. In window 3 the aggregate 64 B lease is again 16.00 GiB over 5 owners and each owner peaks at 3.31 GiB (0.000 device reads, 38.0 µs p99); the per-owner lease share of 3.2 GiB is [INFERENCE], since only the aggregate lease and the per-owner peaks are measured. Window 3's 8 KiB cell peaks at 1.25 GiB per owner.

Outcome: the hypothesis is **verified on the preload layout** (keys, leased bytes, frames, bytes/frame, payload and owner peak all agree). The 4 KiB block padding of the unpacked owner layout fills the 16 GiB service cgroup in the 1-owner 64 B-1 KiB cells; the cap hit and nonzero device reads coincide with the 112-114 µs p99 plateau, and both disappear at 2 and 5 owners and at 8 KiB [INFERENCE: the cap-induced page-cache reclaim is the cause of the plateau].

Hypothesis for the native twin: the native Value-WAL aligns entries to 8 B (`DEFAULT_ALIGNMENT=8`, `tidehunter/src/file_reader.rs`; 512 B only under direct I/O), so it should pack values back to back and avoid the 4 KiB block padding [INFERENCE from source]. Window 4 is consistent with it: the native logical WAL is 1.69x / 1.09x / 1.04x / 1.005x the payload at 64 B / 512 B / 1 KiB / 8 KiB (the logical bytes include the 32 B key), native device IO at 64 B is 17.37x payload against 65.46x for the distributed device writes, and the native cgroup `IOReadBytes` is 0 on every read cell. Native cells have no `device_counters.json`, so the owner-device read check cannot be run; the available evidence is logical WAL bytes, Value-WAL file bytes and cgroup IO.

## Native vs distributed, per question

The `o1`/`o2`/`o5` native cells are three independent repetitions of one native configuration and budget; they are not three different native arms. For readability each repetition is paired with the distributed window of the same label (`o1` with window 1, `o2` with window 2, `o5` with window 3); the repetition spread is at most 1.05x in rate, so any pairing gives the same ratio range. Ratio is native divided by distributed for the shown pair. `get_many` counts are per call.

### Q1 rate, native vs distributed

| B | workload | n | native o1 ops/s | native o2 ops/s | native o5 ops/s | dist o1 ops/s | dist o2 ops/s | dist o5 ops/s | native/dist o1 | native/dist o2 | native/dist o5 |
|---|---|---|---|---|---|---|---|---|---|---|---|
| 64 | read-uniform | 1,000,000 | 109,328.3 | 106,210.3 | 111,428.8 | 18,542.6 | 30,260.0 | 29,170.8 | 5.90x | 3.51x | 3.82x |
| 64 | read-zipf | 1,000,000 | 112,428.8 | 114,428.4 | 113,522.8 | 29,192.6 | 30,513.6 | 29,306.9 | 3.85x | 3.75x | 3.87x |
| 64 | put-new | 1,000,000 | 85,649.7 | 83,966.6 | 85,472.4 | 21,127.4 | 20,194.9 | 19,328.9 | 4.05x | 4.16x | 4.42x |
| 64 | mixed-put | 500,299 | 89,430.2 | 90,777.8 | 90,434.4 | 15,256.8 | 22,567.9 | 21,892.8 | 5.86x | 4.02x | 4.13x |
| 64 | mixed-read | 499,701 | 89,430.2 | 90,777.8 | 90,434.4 | 15,256.8 | 22,567.9 | 21,892.8 | 5.86x | 4.02x | 4.13x |
| 64 | get_many-32 | 31,250 calls / 1,000,000 keys | 13,941.2 | 13,603.9 | 13,584.8 | 2,793.1 | 4,569.0 | 5,961.8 | 4.99x | 2.98x | 2.28x |
| 512 | read-uniform | 1,000,000 | 106,051.1 | 102,978.3 | 106,490.8 | 18,440.5 | 30,511.2 | 29,373.2 | 5.75x | 3.38x | 3.63x |
| 512 | read-zipf | 1,000,000 | 107,858.5 | 109,835.5 | 106,258.7 | 29,060.1 | 30,943.2 | 28,918.1 | 3.71x | 3.55x | 3.67x |
| 512 | put-new | 1,000,000 | 81,169.5 | 80,974.1 | 80,855.0 | 21,408.6 | 20,077.0 | 20,243.4 | 3.79x | 4.03x | 3.99x |
| 512 | mixed-put | 500,299 | 89,684.5 | 85,668.9 | 88,004.5 | 15,491.4 | 22,536.0 | 21,820.0 | 5.79x | 3.80x | 4.03x |
| 512 | mixed-read | 499,701 | 89,684.5 | 85,668.9 | 88,004.5 | 15,491.4 | 22,536.0 | 21,820.0 | 5.79x | 3.80x | 4.03x |
| 512 | get_many-32 | 31,250 calls / 1,000,000 keys | 12,111.6 | 12,426.5 | 12,429.6 | 2,796.4 | 4,637.7 | 5,957.0 | 4.33x | 2.68x | 2.09x |
| 1024 | read-uniform | 1,000,000 | 104,170.1 | 101,753.7 | 104,868.9 | 20,939.5 | 30,543.9 | 29,088.9 | 4.97x | 3.33x | 3.61x |
| 1024 | read-zipf | 1,000,000 | 108,110.3 | 105,803.9 | 108,881.4 | 28,587.0 | 30,626.5 | 29,120.5 | 3.78x | 3.45x | 3.74x |
| 1024 | put-new | 1,000,000 | 75,627.3 | 77,841.9 | 76,041.6 | 20,909.5 | 20,021.3 | 19,316.0 | 3.62x | 3.89x | 3.94x |
| 1024 | mixed-put | 500,299 | 82,183.6 | 84,350.4 | 83,483.1 | 15,360.7 | 22,114.5 | 21,662.6 | 5.35x | 3.81x | 3.85x |
| 1024 | mixed-read | 499,701 | 82,183.6 | 84,350.4 | 83,483.1 | 15,360.7 | 22,114.5 | 21,662.6 | 5.35x | 3.81x | 3.85x |
| 1024 | get_many-32 | 31,250 calls / 1,000,000 keys | 11,835.1 | 11,911.4 | 11,614.3 | 2,802.8 | 4,603.4 | 5,875.1 | 4.22x | 2.59x | 1.98x |
| 8192 | read-uniform | 1,000,000 | 92,329.9 | 92,636.2 | 91,864.9 | 27,653.1 | 27,876.7 | 27,159.7 | 3.34x | 3.32x | 3.38x |
| 8192 | read-zipf | 1,000,000 | 97,415.4 | 98,583.5 | 99,733.0 | 28,832.5 | 28,613.7 | 28,313.4 | 3.38x | 3.45x | 3.52x |
| 8192 | put-new | 1,000,000 | 46,391.4 | 46,791.7 | 45,787.3 | 14,279.2 | 14,171.6 | 13,639.3 | 3.25x | 3.30x | 3.36x |
| 8192 | mixed-put | 500,097 | 59,229.3 | 58,896.8 | 59,151.7 | 18,330.4 | 17,651.5 | 17,140.8 | 3.23x | 3.34x | 3.45x |
| 8192 | mixed-read | 499,903 | 59,229.3 | 58,896.8 | 59,151.7 | 18,330.4 | 17,651.5 | 17,140.8 | 3.23x | 3.34x | 3.45x |
| 8192 | get_many-32 | 31,250 calls / 1,000,000 keys | 8,307.7 | 8,282.5 | 8,281.1 | 2,838.7 | 4,120.3 | 5,560.1 | 2.93x | 2.01x | 1.49x |

Uniform 64 B-1 KiB read: native is 3.33-5.90x the distributed rate. `get_many`-32: 1.49-4.99x. Pure put: 3.25-4.42x.

### Q1 latency, native vs distributed

| B | workload | n | native o1 p50 | native o2 p50 | native o5 p50 | dist o1 p50 | dist o2 p50 | dist o5 p50 | native o1 p99 | native o2 p99 | native o5 p99 | dist o1 p99 | dist o2 p99 | dist o5 p99 |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| 64 | read-uniform | 1,000,000 | 1.6 | 1.7 | 1.6 | 30.1 | 29.6 | 30.5 | 2.9 | 2.8 | 2.8 | 113.4 | 36.3 | 38.0 |
| 64 | read-zipf | 1,000,000 | 1.4 | 1.5 | 1.4 | 29.0 | 29.1 | 30.3 | 2.8 | 2.9 | 2.7 | 106.4 | 35.5 | 37.9 |
| 64 | put-new | 1,000,000 | 3.5 | 3.5 | 3.4 | 42.5 | 45.1 | 47.3 | 8.0 | 8.0 | 7.9 | 54.9 | 60.6 | 62.8 |
| 64 | mixed-put | 500,299 | 3.1 | 3.1 | 3.1 | 44.3 | 46.8 | 49.0 | 7.9 | 7.7 | 7.5 | 58.4 | 61.1 | 64.4 |
| 64 | mixed-read | 499,701 | 2.0 | 2.0 | 2.0 | 51.4 | 31.4 | 32.7 | 3.7 | 3.6 | 3.6 | 386.2 | 54.3 | 64.4 |
| 64 | get_many-32 | 31,250 calls / 1,000,000 keys | 54.1 | 55.2 | 55.1 | 348.4 | 202.1 | 150.3 | 65.1 | 67.4 | 67.5 | 384.1 | 244.1 | 190.9 |
| 512 | read-uniform | 1,000,000 | 1.8 | 1.9 | 1.8 | 30.6 | 29.4 | 30.1 | 3.3 | 3.4 | 3.3 | 113.7 | 35.1 | 37.7 |
| 512 | read-zipf | 1,000,000 | 1.6 | 1.6 | 1.6 | 28.6 | 28.8 | 30.6 | 3.2 | 2.6 | 3.3 | 108.9 | 35.0 | 38.1 |
| 512 | put-new | 1,000,000 | 3.6 | 3.6 | 3.6 | 42.0 | 45.3 | 45.2 | 9.4 | 9.4 | 9.4 | 51.2 | 58.4 | 57.6 |
| 512 | mixed-put | 500,299 | 3.1 | 3.3 | 3.2 | 43.6 | 47.0 | 48.6 | 8.0 | 8.7 | 8.3 | 57.7 | 59.6 | 64.0 |
| 512 | mixed-read | 499,701 | 2.1 | 2.3 | 2.2 | 51.4 | 31.0 | 33.0 | 4.0 | 4.8 | 4.6 | 358.4 | 54.4 | 67.7 |
| 512 | get_many-32 | 31,250 calls / 1,000,000 keys | 63.2 | 62.5 | 62.2 | 347.5 | 199.3 | 150.7 | 79.0 | 74.5 | 74.4 | 382.5 | 240.6 | 191.3 |
| 1024 | read-uniform | 1,000,000 | 2.2 | 2.2 | 2.1 | 29.9 | 29.3 | 30.4 | 3.0 | 3.0 | 2.9 | 111.7 | 35.3 | 38.6 |
| 1024 | read-zipf | 1,000,000 | 1.7 | 2.0 | 1.7 | 29.2 | 29.2 | 30.4 | 2.9 | 3.5 | 2.9 | 109.2 | 35.3 | 38.1 |
| 1024 | put-new | 1,000,000 | 4.0 | 3.9 | 3.9 | 42.1 | 44.6 | 46.2 | 12.1 | 11.8 | 12.2 | 52.9 | 58.4 | 64.6 |
| 1024 | mixed-put | 500,299 | 3.5 | 3.6 | 3.5 | 43.9 | 47.8 | 48.8 | 9.7 | 10.2 | 9.9 | 57.7 | 61.2 | 66.1 |
| 1024 | mixed-read | 499,701 | 2.8 | 2.8 | 2.8 | 51.7 | 31.5 | 32.9 | 7.0 | 7.1 | 6.9 | 372.3 | 55.1 | 64.4 |
| 1024 | get_many-32 | 31,250 calls / 1,000,000 keys | 63.6 | 63.3 | 63.7 | 345.9 | 199.7 | 151.3 | 80.5 | 84.9 | 92.4 | 380.8 | 239.7 | 192.6 |
| 8192 | read-uniform | 1,000,000 | 3.0 | 3.0 | 3.0 | 32.6 | 32.1 | 33.1 | 3.9 | 3.8 | 3.8 | 38.0 | 38.2 | 39.7 |
| 8192 | read-zipf | 1,000,000 | 2.2 | 2.3 | 2.2 | 31.0 | 31.2 | 31.4 | 3.7 | 3.8 | 3.7 | 36.3 | 37.1 | 38.3 |
| 8192 | put-new | 1,000,000 | 8.0 | 8.0 | 8.1 | 59.6 | 62.3 | 64.6 | 22.6 | 22.2 | 22.2 | 75.0 | 82.2 | 89.9 |
| 8192 | mixed-put | 500,097 | 7.7 | 7.8 | 7.8 | 60.1 | 64.0 | 66.8 | 20.1 | 21.1 | 20.2 | 74.2 | 84.4 | 87.0 |
| 8192 | mixed-read | 499,903 | 3.4 | 3.4 | 3.5 | 33.3 | 34.4 | 35.7 | 9.7 | 10.2 | 9.6 | 46.8 | 54.6 | 70.0 |
| 8192 | get_many-32 | 31,250 calls / 1,000,000 keys | 92.4 | 93.0 | 92.6 | 333.9 | 218.7 | 154.9 | 110.2 | 110.5 | 110.3 | 359.2 | 270.8 | 207.1 |

The native read service time is 1.4-3.0 µs at p50 for 64 B-1 KiB and 2.2-3.0 µs at 8 KiB, against 28.6-30.6 µs distributed. Native read p99 is 2.6-3.9 µs; distributed p99 is 35.0-113.7 µs. Native response adds 2.5-3.0 µs of scheduling at p50, distributed adds 0.4-0.5 µs.

### Q2 read ladder, native vs distributed

| offered/s | native arm | native ok/s | native API p99 | native resp p99 | dist window | dist ok/s | dist API p99 | dist resp p99 | native rej | dist rej |
|---|---|---|---|---|---|---|---|---|---|---|
| 10,000 | o1 | 9,999.9 | 4.6 | 1,893.7 | W1 | 9,999.7 | 62.0 | 1,979.6 | 0 | 0 |
| 10,000 | o2 | 9,999.8 | 4.7 | 1,969.3 | W2 | 9,999.8 | 65.4 | 2,019.1 | 0 | 0 |
| 10,000 | o5 | 9,999.9 | 4.6 | 1,886.7 | W3 | 9,999.9 | 150.4 | 1,920.3 | 0 | 0 |
| 50,000 | o1 | 49,999.3 | 4.0 | 1,937.0 | W1 | 49,999.1 | 57.6 | 1,966.8 | 0 | 0 |
| 50,000 | o2 | 49,998.5 | 4.0 | 1,931.3 | W2 | 49,998.9 | 53.3 | 1,955.3 | 0 | 0 |
| 50,000 | o5 | 49,999.3 | 4.0 | 1,937.0 | W3 | 49,999.3 | 54.5 | 1,967.3 | 0 | 11 |
| 100,000 | o1 | 99,997.3 | 3.8 | 1,948.5 | W1 | 96,609.3 | 55.4 | 2,006.7 | 0 | 203,286 |
| 100,000 | o2 | 99,997.5 | 3.8 | 1,953.0 | W2 | 97,089.1 | 49.9 | 1,985.8 | 0 | 174,524 |
| 100,000 | o5 | 99,997.4 | 3.8 | 1,955.4 | W3 | 96,053.4 | 51.0 | 2,017.0 | 0 | 236,584 |

On the API clock native p99 is 3.8-4.7 µs against 49.9-150.4 µs distributed. The 1 ms response target fails on every row; response p99 (1.88-2.02 ms on both sides) is the open-loop generator scheduling floor, not engine time. Rejection rows: 50,000 o5 native 0 vs W3 11; 100,000 o1 native 0 vs W1 203,286; 100,000 o2 native 0 vs W2 174,524; 100,000 o5 native 0 vs W3 236,584.

### Q2 put ladder, native vs window 1

Window 1 is the only distributed window with a put ladder (`q2-put-new-64`, packing off). Native put cells exist at `o1` only.

| offered/s | native ok/s | native rej | native API p99 | native resp p99 | W1 ok/s | W1 rej | W1 API p99 | W1 resp p99 | native/W1 |
|---|---|---|---|---|---|---|---|---|---|
| 10,000 | 9,999.7 | 0 | 15.7 | 1,928.5 | 9,999.5 | 28 | 196.5 | 2,019.5 | 1.00x |
| 50,000 | 49,857.0 | 8,492 | 13.4 | 2,813.1 | 49,952.7 | 2,758 | 181.8 | 2,115.4 | 1.00x |
| 100,000 | 94,715.0 | 316,238 | 11.1 | 5,068.0 | 84,346.2 | 939,056 | 172.3 | 2,969.0 | 1.12x |

### Native WAL layout vs distributed owner lease

Native `logical/payload` and `IO/payload` from `native-wal-evidence` and `IOWriteBytes`; distributed `lease` is `leased_bytes` divided by accepted user bytes and `device` is the owner block-device write delta per accepted user byte, both from window 1 at c1 (window 3 reports the same lease factors).

| B | native logical/payload | native IO/payload | dist lease/payload (off) | dist device/accepted (off) | dist lease/payload (pack) | dist device/accepted (pack) |
|---|---|---|---|---|---|---|
| 64 | 1.6875 | 17.37 | 64.00 | 65.46 | 3.75 | 3.89 |
| 1024 | 1.0430 | 6.20 | 4.00 | 4.09 | 1.17 | 1.21 |

Logical WAL and the distributed owner lease are different quantities (logical records versus a leased extent), so compare physical bytes instead: native cgroup IO per payload against distributed device-bytes per accepted byte. At 64 B that is 17.37 against 65.46 (native 3.8x lower), where the distributed unpacked layout pads each value to one 4 KiB block. At 1 KiB it is 6.20 against 4.09, so native is not lower there; the native Value-WAL file includes preallocation. The 64.00x lease factor is not a 38x write reduction. The native logical amplification of 1.69x / 1.04x payload is consistent with 8 B alignment [INFERENCE from source and these ratios].

### Native memory budget vs the owner cap

Every native cell runs in one 16 GiB service cgroup that holds the index, the value page cache and the client; every distributed owner and coordinator has its own 16 GiB cgroup. `native cap` and `owner cap` are `MemoryMax`; the measured peaks are `MemoryPeak`. `owner peak` is the maximum over that cell's owners; owner device reads are per read operation. The native column is the unit `IOReadBytes` divided by the cell's read operations; it is a byte counter, not an operation counter. It is 0.0 on every read-like native cell, so the native unit made no block-device reads during those cases.

| native cell | arm | native cap GiB | native peak GiB | native headroom GiB | owner cap GiB | owner peak GiB | owner device reads/op | native IO read B/op |
|---|---|---|---|---|---|---|---|---|
| q1-get-many-32-s1024-c1-o1-native | o1 | 16.00 | 6.10 | 9.90 | 16.00 | 16.00 | 0.292 | 0.0 |
| q1-get-many-32-s512-c1-o1-native | o1 | 16.00 | 3.93 | 12.07 | 16.00 | 16.00 | 0.291 | 0.0 |
| q1-get-many-32-s64-c1-o1-native | o1 | 16.00 | 2.16 | 13.84 | 16.00 | 16.00 | 0.291 | 0.0 |
| q1-get-many-32-s8192-c1-o1-native | o1 | 16.00 | 5.05 | 10.95 | 16.00 | 6.19 | 0.000 | 0.0 |
| q1-mixed-50-50-s1024-c1-o1-native | o1 | 16.00 | 7.05 | 8.95 | 16.00 | 16.00 | 0.290 | 0.0 |
| q1-mixed-50-50-s512-c1-o1-native | o1 | 16.00 | 4.66 | 11.34 | 16.00 | 16.00 | 0.290 | 0.0 |
| q1-mixed-50-50-s64-c1-o1-native | o1 | 16.00 | 2.70 | 13.30 | 16.00 | 16.00 | 0.290 | 0.0 |
| q1-mixed-50-50-s8192-c1-o1-native | o1 | 16.00 | 10.14 | 5.86 | 16.00 | 12.98 | 0.000 | 0.0 |
| q1-put-new-s1024-c1-o1-native | o1 | 16.00 | 7.89 | 8.11 | 16.00 | 16.00 | 0.000 | — |
| q1-put-new-s512-c1-o1-native | o1 | 16.00 | 5.21 | 10.79 | 16.00 | 16.00 | 0.000 | — |
| q1-put-new-s64-c1-o1-native | o1 | 16.00 | 2.87 | 13.13 | 16.00 | 16.00 | 0.000 | — |
| q1-put-new-s8192-c1-o1-native | o1 | 16.00 | 15.26 | 0.74 | 16.00 | 16.00 | 0.000 | — |
| q1-read-uniform-s1024-c1-o1-native | o1 | 16.00 | 6.22 | 9.78 | 16.00 | 16.00 | 0.207 | 0.0 |
| q1-read-uniform-s512-c1-o1-native | o1 | 16.00 | 4.17 | 11.83 | 16.00 | 16.00 | 0.292 | 0.0 |
| q1-read-uniform-s64-c1-o1-native | o1 | 16.00 | 2.36 | 13.64 | 16.00 | 16.00 | 0.292 | 0.0 |
| q1-read-uniform-s8192-c1-o1-native | o1 | 16.00 | 5.19 | 10.81 | 16.00 | 6.19 | 0.000 | 0.0 |
| q1-read-zipf99-s1024-c1-o1-native | o1 | 16.00 | 6.23 | 9.77 | 16.00 | 16.00 | 0.031 | 0.0 |
| q1-read-zipf99-s512-c1-o1-native | o1 | 16.00 | 4.16 | 11.84 | 16.00 | 16.00 | 0.031 | 0.0 |
| q1-read-zipf99-s64-c1-o1-native | o1 | 16.00 | 2.35 | 13.65 | 16.00 | 16.00 | 0.024 | 0.0 |
| q1-read-zipf99-s8192-c1-o1-native | o1 | 16.00 | 5.18 | 10.82 | 16.00 | 6.19 | 0.000 | 0.0 |
| q2-put-new-64-10000-o1-native | o1 | 16.00 | 2.99 | 13.01 | 16.00 | 7.65 | 0.000 | — |
| q2-put-new-64-100000-o1-native | o1 | 16.00 | 7.41 | 8.59 | 16.00 | 16.00 | 0.000 | — |
| q2-put-new-64-50000-o1-native | o1 | 16.00 | 4.77 | 11.23 | 16.00 | 12.79 | 0.000 | — |
| q2-read-1k-10000-o1-native | o1 | 16.00 | 6.56 | 9.44 | 16.00 | 7.88 | 0.000 | 0.0 |
| q2-read-1k-100000-o1-native | o1 | 16.00 | 7.73 | 8.27 | 16.00 | 7.90 | 0.000 | 0.0 |
| q2-read-1k-50000-o1-native | o1 | 16.00 | 7.09 | 8.91 | 16.00 | 7.88 | 0.000 | 0.0 |
| q5-put-batch256-c1-o1-native | o1 | 16.00 | 7.69 | 8.31 | 16.00 | 16.00 | 0.000 | — |
| q5-put-batch256-c16-o1-native | o1 | 16.00 | 7.67 | 8.33 | 16.00 | 6.55 | 0.000 | — |
| q5-put-batch256-c4-o1-native | o1 | 16.00 | 7.65 | 8.35 | 16.00 | 12.42 | 0.000 | — |
| q5-put-batch256-c8-o1-native | o1 | 16.00 | 7.66 | 8.34 | 16.00 | 8.34 | 0.000 | — |
| q5-put-batch32-c1-o1-native | o1 | 16.00 | 7.65 | 8.35 | 16.00 | 16.00 | 0.000 | — |
| q5-put-batch32-c16-o1-native | o1 | 16.00 | 7.66 | 8.34 | 16.00 | 6.26 | 0.000 | — |
| q5-put-batch32-c4-o1-native | o1 | 16.00 | 7.65 | 8.35 | 16.00 | 13.39 | 0.000 | — |
| q5-put-batch32-c8-o1-native | o1 | 16.00 | 7.66 | 8.34 | 16.00 | 9.34 | 0.000 | — |
| q6-replay-k1-o1-native | o1 | 32.00 | 7.36 | 24.64 | 16.00 | 3.12 | 0.000 | 0.0 |
| q6-replay-k2-o1-native | o1 | 32.00 | 7.38 | 24.62 | 16.00 | 3.11 | 0.000 | 0.0 |
| q6-replay-k4-o1-native | o1 | 32.00 | 7.37 | 24.63 | 16.00 | 3.11 | 0.000 | 0.0 |
| q6-replay-k8-o1-native | o1 | 32.00 | 7.37 | 24.63 | 16.00 | 3.12 | 0.000 | 0.0 |
| q1-get-many-32-s1024-c1-o2-native | o2 | 16.00 | 6.09 | 9.91 | 16.00 | 8.23 | 0.000 | 0.0 |
| q1-get-many-32-s512-c1-o2-native | o2 | 16.00 | 3.93 | 12.07 | 16.00 | 8.23 | 0.000 | 0.0 |
| q1-get-many-32-s64-c1-o2-native | o2 | 16.00 | 2.22 | 13.78 | 16.00 | 8.23 | 0.000 | 0.0 |
| q1-get-many-32-s8192-c1-o2-native | o2 | 16.00 | 5.05 | 10.95 | 16.00 | 3.10 | 0.000 | 0.0 |
| q1-mixed-50-50-s1024-c1-o2-native | o2 | 16.00 | 7.05 | 8.95 | 16.00 | 9.48 | 0.000 | 0.0 |
| q1-mixed-50-50-s512-c1-o2-native | o2 | 16.00 | 4.78 | 11.22 | 16.00 | 9.48 | 0.000 | 0.0 |
| q1-mixed-50-50-s64-c1-o2-native | o2 | 16.00 | 2.68 | 13.32 | 16.00 | 9.47 | 0.000 | 0.0 |
| q1-mixed-50-50-s8192-c1-o2-native | o2 | 16.00 | 10.14 | 5.86 | 16.00 | 6.82 | 0.000 | 0.0 |
| q1-put-new-s1024-c1-o2-native | o2 | 16.00 | 7.92 | 8.08 | 16.00 | 10.71 | 0.000 | — |
| q1-put-new-s512-c1-o2-native | o2 | 16.00 | 5.29 | 10.71 | 16.00 | 10.71 | 0.000 | — |
| q1-put-new-s64-c1-o2-native | o2 | 16.00 | 2.86 | 13.14 | 16.00 | 10.71 | 0.000 | — |
| q1-put-new-s8192-c1-o2-native | o2 | 16.00 | 15.25 | 0.75 | 16.00 | 10.53 | 0.000 | — |
| q1-read-uniform-s1024-c1-o2-native | o2 | 16.00 | 6.23 | 9.77 | 16.00 | 8.23 | 0.000 | 0.0 |
| q1-read-uniform-s512-c1-o2-native | o2 | 16.00 | 4.18 | 11.82 | 16.00 | 8.23 | 0.000 | 0.0 |
| q1-read-uniform-s64-c1-o2-native | o2 | 16.00 | 2.33 | 13.67 | 16.00 | 8.23 | 0.000 | 0.0 |
| q1-read-uniform-s8192-c1-o2-native | o2 | 16.00 | 5.18 | 10.82 | 16.00 | 3.10 | 0.000 | 0.0 |
| q1-read-zipf99-s1024-c1-o2-native | o2 | 16.00 | 6.21 | 9.79 | 16.00 | 8.23 | 0.000 | 0.0 |
| q1-read-zipf99-s512-c1-o2-native | o2 | 16.00 | 4.18 | 11.82 | 16.00 | 8.23 | 0.000 | 0.0 |
| q1-read-zipf99-s64-c1-o2-native | o2 | 16.00 | 2.35 | 13.65 | 16.00 | 8.23 | 0.000 | 0.0 |
| q1-read-zipf99-s8192-c1-o2-native | o2 | 16.00 | 5.18 | 10.82 | 16.00 | 3.10 | 0.000 | 0.0 |
| q2-read-1k-10000-o2-native | o2 | 16.00 | 6.56 | 9.44 | 16.00 | 8.00 | 0.000 | 0.0 |
| q2-read-1k-100000-o2-native | o2 | 16.00 | 7.73 | 8.27 | 16.00 | 7.99 | 0.000 | 0.0 |
| q2-read-1k-50000-o2-native | o2 | 16.00 | 7.08 | 8.92 | 16.00 | 8.00 | 0.000 | 0.0 |
| q6-replay-k1-o2-native | o2 | 32.00 | 7.36 | 24.64 | 16.00 | 1.29 | 0.000 | 0.0 |
| q6-replay-k2-o2-native | o2 | 32.00 | 7.37 | 24.63 | 16.00 | 1.59 | 0.000 | 0.0 |
| q6-replay-k4-o2-native | o2 | 32.00 | 7.38 | 24.62 | 16.00 | 1.21 | 0.000 | 0.0 |
| q6-replay-k8-o2-native | o2 | 32.00 | 7.37 | 24.63 | 16.00 | 1.59 | 0.000 | 0.0 |
| q1-get-many-32-s1024-c1-o5-native | o5 | 16.00 | 6.11 | 9.89 | 16.00 | 3.31 | 0.000 | 0.0 |
| q1-get-many-32-s512-c1-o5-native | o5 | 16.00 | 3.94 | 12.06 | 16.00 | 3.31 | 0.000 | 0.0 |
| q1-get-many-32-s64-c1-o5-native | o5 | 16.00 | 2.16 | 13.84 | 16.00 | 3.31 | 0.000 | 0.0 |
| q1-get-many-32-s8192-c1-o5-native | o5 | 16.00 | 5.05 | 10.95 | 16.00 | 1.25 | 0.000 | 0.0 |
| q1-mixed-50-50-s1024-c1-o5-native | o5 | 16.00 | 7.05 | 8.95 | 16.00 | 3.80 | 0.000 | 0.0 |
| q1-mixed-50-50-s512-c1-o5-native | o5 | 16.00 | 4.71 | 11.29 | 16.00 | 3.80 | 0.000 | 0.0 |
| q1-mixed-50-50-s64-c1-o5-native | o5 | 16.00 | 2.72 | 13.28 | 16.00 | 3.80 | 0.000 | 0.0 |
| q1-mixed-50-50-s8192-c1-o5-native | o5 | 16.00 | 10.14 | 5.86 | 16.00 | 2.74 | 0.000 | 0.0 |
| q1-put-new-s1024-c1-o5-native | o5 | 16.00 | 7.88 | 8.12 | 16.00 | 4.29 | 0.000 | — |
| q1-put-new-s512-c1-o5-native | o5 | 16.00 | 5.19 | 10.81 | 16.00 | 4.29 | 0.000 | — |
| q1-put-new-s64-c1-o5-native | o5 | 16.00 | 2.85 | 13.15 | 16.00 | 4.29 | 0.000 | — |
| q1-put-new-s8192-c1-o5-native | o5 | 16.00 | 15.25 | 0.75 | 16.00 | 4.22 | 0.000 | — |
| q1-read-uniform-s1024-c1-o5-native | o5 | 16.00 | 6.23 | 9.77 | 16.00 | 3.31 | 0.000 | 0.0 |
| q1-read-uniform-s512-c1-o5-native | o5 | 16.00 | 4.19 | 11.81 | 16.00 | 3.31 | 0.000 | 0.0 |
| q1-read-uniform-s64-c1-o5-native | o5 | 16.00 | 2.35 | 13.65 | 16.00 | 3.31 | 0.000 | 0.0 |
| q1-read-uniform-s8192-c1-o5-native | o5 | 16.00 | 5.18 | 10.82 | 16.00 | 1.25 | 0.000 | 0.0 |
| q1-read-zipf99-s1024-c1-o5-native | o5 | 16.00 | 6.23 | 9.77 | 16.00 | 3.31 | 0.000 | 0.0 |
| q1-read-zipf99-s512-c1-o5-native | o5 | 16.00 | 4.16 | 11.84 | 16.00 | 3.31 | 0.000 | 0.0 |
| q1-read-zipf99-s64-c1-o5-native | o5 | 16.00 | 2.35 | 13.65 | 16.00 | 3.31 | 0.000 | 0.0 |
| q1-read-zipf99-s8192-c1-o5-native | o5 | 16.00 | 5.19 | 10.81 | 16.00 | 1.25 | 0.000 | 0.0 |
| q2-read-1k-10000-o5-native | o5 | 16.00 | 6.55 | 9.45 | 16.00 | 3.11 | 0.000 | 0.0 |
| q2-read-1k-100000-o5-native | o5 | 16.00 | 7.74 | 8.26 | 16.00 | 3.10 | 0.000 | 0.0 |
| q2-read-1k-50000-o5-native | o5 | 16.00 | 7.05 | 8.95 | 16.00 | 3.11 | 0.000 | 0.0 |
| q6-replay-k1-o5-native | o5 | 32.00 | 7.36 | 24.64 | 16.00 | 0.66 | 0.000 | 0.0 |
| q6-replay-k2-o5-native | o5 | 32.00 | 7.38 | 24.62 | 16.00 | 0.66 | 0.000 | 0.0 |
| q6-replay-k4-o5-native | o5 | 32.00 | 7.37 | 24.63 | 16.00 | 0.66 | 0.000 | 0.0 |
| q6-replay-k8-o5-native | o5 | 32.00 | 7.37 | 24.63 | 16.00 | 0.66 | 0.000 | 0.0 |

Native and distributed have the **same numeric cgroup cap (16.00 GiB per cgroup)** for every paired cell. They do not have the same aggregate memory: the native process holds index plus value cache in one 16 GiB cgroup, while the distributed arm adds one 16 GiB cgroup per owner, plus a 16 GiB coordinator per window (32 GiB total at 1 owner, 48 GiB at 2, 96 GiB at 5). A cell is comparable only on the per-cgroup cap; at 5 owners the distributed value data has 5x the cache budget of the native host [INFERENCE: cgroup evidence, not a page-cache residency measurement].

### Q5 put_batch, native vs window 1

Window 1 is the only distributed window with Q5. Rate is calls (batches) per second; CPU is per batch.

| batch | c | native batches/s | W1 batches/s | native/W1 | native API p50 | W1 API p50 | native CPU µs/batch | W1 CPU µs/batch |
|---|---|---|---|---|---|---|---|---|
| 32 | 1 | 8,942.7 | 4,996.9 | 1.79x | 45.5 | 135.7 | 255.5 | 304.8 |
| 32 | 4 | 21,492.7 | 9,987.5 | 2.15x | 96.0 | 293.5 | 302.3 | 291.0 |
| 32 | 8 | 27,285.8 | 10,651.8 | 2.56x | 185.6 | 612.7 | 338.8 | 289.6 |
| 32 | 16 | 28,795.6 | 10,900.1 | 2.64x | 355.8 | 1,255.9 | 320.7 | 278.7 |
| 256 | 1 | 1,268.7 | 869.9 | 1.46x | 288.2 | 705.8 | 1,753.0 | 1,953.9 |
| 256 | 4 | 2,801.7 | 1,591.4 | 1.76x | 773.3 | 1,914.2 | 2,116.1 | 1,765.8 |
| 256 | 8 | 3,610.4 | 1,546.8 | 2.33x | 1,456.0 | 4,514.1 | 2,239.2 | 1,849.4 |
| 256 | 16 | 3,794.2 | 1,629.1 | 2.33x | 3,437.9 | 8,594.4 | 2,212.8 | 1,860.0 |

### Q6 replay, native vs distributed

Native `replay_minimum_seconds` is 5; the distributed windows used the 60 s measurement. The native `replay_gate_deviation` field reads `gate_only:minimum_measurement_seconds native=5 distributed=60; repetitions=4096 unchanged`. Counts are 12,288 commits and 2,076,672 gets per cell. Ratio is native divided by the paired distributed window.

| depth | arm | window | native ops/s | dist ops/s | native/dist | native commits/s | dist commits/s | native commit p50 | dist commit p50 | native commit p99 | dist commit p99 | native get p50 | dist get p50 | native get p99 | dist get p99 | native get resp p99 | dist get resp p99 | native CPU µs/op | dist CPU µs/op | native peak GiB | dist peak GiB |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| 1 | o1 | W1 | 107,490.1 | 26,592.4 | 4.04x | 632.3 | 156.4 | 251.0 | 399.9 | 838.3 | 1,679.2 | 2.0 | 28.1 | 6.1 | 35.0 | 1,035.5 | 4,770.3 | 17.1 | 23.6 | 6.58 | 6.55 |
| 1 | o2 | W2 | 108,695.5 | 26,498.1 | 4.10x | 639.4 | 155.9 | 264.1 | 372.2 | 842.5 | 1,810.5 | 1.9 | 28.2 | 6.2 | 35.3 | 1,036.2 | 4,773.9 | 16.5 | 23.6 | 6.58 | 6.56 |
| 1 | o5 | W3 | 106,388.1 | 26,249.7 | 4.05x | 625.8 | 154.4 | 274.7 | 469.6 | 840.9 | 1,895.7 | 2.0 | 27.9 | 6.0 | 36.2 | 1,064.3 | 4,795.4 | 17.0 | 23.8 | 6.58 | 6.59 |
| 2 | o1 | W1 | 145,002.8 | 28,661.4 | 5.06x | 853.0 | 168.6 | 280.2 | 408.1 | 993.6 | 1,707.5 | 1.9 | 27.8 | 4.9 | 36.2 | 1,326.0 | 6,136.2 | 16.9 | 23.7 | 6.59 | 6.55 |
| 2 | o2 | W2 | 139,896.9 | 28,437.4 | 4.92x | 822.9 | 167.3 | 269.2 | 378.4 | 981.9 | 1,910.1 | 2.0 | 28.0 | 5.0 | 36.7 | 1,352.8 | 6,172.8 | 17.3 | 24.2 | 6.58 | 6.57 |
| 2 | o5 | W3 | 140,901.8 | 28,033.5 | 5.03x | 828.8 | 164.9 | 311.1 | 466.0 | 966.4 | 1,907.1 | 1.9 | 28.2 | 4.9 | 40.9 | 1,341.1 | 6,207.6 | 17.4 | 23.7 | 6.59 | 6.61 |
| 4 | o1 | W1 | 142,538.9 | 29,025.0 | 4.91x | 838.5 | 170.7 | 301.6 | 385.9 | 974.1 | 1,709.4 | 2.0 | 27.6 | 4.7 | 35.5 | 1,340.0 | 6,068.1 | 17.4 | 23.3 | 6.58 | 6.56 |
| 4 | o2 | W2 | 141,455.8 | 28,431.0 | 4.98x | 832.1 | 167.2 | 273.2 | 378.6 | 914.3 | 1,879.2 | 2.0 | 28.2 | 4.9 | 36.8 | 1,333.0 | 6,203.8 | 17.2 | 23.8 | 6.58 | 6.57 |
| 4 | o5 | W3 | 141,686.8 | 28,240.8 | 5.02x | 833.5 | 166.1 | 298.6 | 456.8 | 890.8 | 1,876.1 | 2.0 | 27.9 | 5.1 | 40.8 | 1,365.8 | 6,163.9 | 17.1 | 24.1 | 6.58 | 6.61 |
| 8 | o1 | W1 | 143,548.2 | 28,318.8 | 5.07x | 844.4 | 166.6 | 267.9 | 403.0 | 852.7 | 1,724.8 | 2.0 | 28.4 | 5.0 | 36.9 | 1,330.3 | 6,233.3 | 16.8 | 23.6 | 6.58 | 6.56 |
| 8 | o2 | W2 | 137,064.7 | 28,381.8 | 4.83x | 806.3 | 167.0 | 290.3 | 383.8 | 894.2 | 1,886.9 | 2.0 | 28.1 | 5.8 | 36.7 | 1,381.5 | 6,198.0 | 17.3 | 24.2 | 6.58 | 6.57 |
| 8 | o5 | W3 | 138,153.6 | 28,235.0 | 4.89x | 812.7 | 166.1 | 291.4 | 463.1 | 941.5 | 1,903.9 | 2.0 | 27.9 | 4.9 | 40.8 | 1,370.7 | 6,162.6 | 17.4 | 24.1 | 6.58 | 6.61 |

Peak replay memory is the replay-admission peak of the driver and fixture (6.58-6.59 GiB native, 6.55-6.61 GiB distributed); it is not an engine memory budget. Native cells run 14.4-19.6 s against 72.0-79.6 s distributed with the same operation counts because the minimum measurement gate differs.

## Window 1 findings (distributed, 1 owner)

All numbers below are facts from window 1 tables unless marked [INFERENCE].

1. **Q1 read service cost.** At c1, read API p50 is 28.6-32.6 µs and p99 is
   36.3-113.7 µs for 64 B-8 KiB values. Response adds 0.4-0.5 µs at p50;
   scheduling p50 is 0.38-0.42 µs and p99 is 0.52-0.63 µs. Uniform 64 B-1 KiB
   reads have a ~108-114 µs p99 plateau; Zipf lowers p50 to 28.6-29.2 µs but
   keeps p99 at 106-110 µs; 8 KiB reads have the lowest tail (p99 36-38 µs).
2. **Q1 write and batch service cost.** Put API p50 is 42.0-59.6 µs (p99 51-75 µs;
   8 KiB p999 201 µs). `get_many`-32 costs 333.9-348.4 µs per call at p50
   (10.4-10.9 µs per key) and 359.2-384.1 µs at p99; the owner records 999,985
   reads for 1,000,000 keys (~1 per key), so the read path does not reduce the
   owner read count.
3. **CPU per operation (window 1).** Pure reads: 13.9-15.1 µs total per op, of which
   the owner is 0.16-0.26 µs. Puts: 47.7-67.1 µs total (coordinator 33.5-40.2,
   owner 11.0-27.0). Mixed 50/50: 46.8-48.6 µs per operation over the 1,000,000
   combined operations. `get_many`-32: 212-217 µs per call (6.6-6.8 µs per key).
   Q2 reads: 22.9-26.0 µs per successful op; Q2 puts: 36.5-46.8 µs. Q5 batch 32:
   279-305 µs per batch (8.7-9.5 µs per key); batch 256: 1,766-1,954 µs per
   batch (6.9-7.6 µs per key). Q6 replay: 23.3-23.7 µs per operation (commit and
   get combined). These are process-CPU upper bounds, not isolated engine cost.
4. **Q2 read capacity.** 10k and 50k offered/s complete with 0 rejections and
   steady ratios 0.99995-0.99996; 100k offered/s rejects 203,286 of 6,000,000
   (3.4%) and realizes 96,609/s. Service p99 is 62.0 µs / 57.6 µs / 55.4 µs.
   Response p99 is 1.98 ms / 1.97 ms / 2.01 ms, so no ladder point passes the
   1 ms response target. At 5 ms, 10k and 50k pass and 100k fails on its 203,286
   rejections; the highest passing ladder rate is 50k, so capacity lies in
   [50k, 100k). On the service (API) clock, 50k is the highest passing ladder
   rate; 100k fails on rejections.
5. **Q2 put capacity.** Put-offered 10k rejects 28 of 600,000 (0.005%), 50k
   rejects 2,758 (0.09%), 100k rejects 939,056 (15.6%). Pack-on 10k rejects 0,
   50k rejects 3,822 (0.13%), 100k rejects 1,810,599 (30.2%). Put realizes
   9,999.5/s, 49,952.7/s and 84,346.2/s with packing off; 9,999.9/s, 49,935.0/s
   and 69,820.6/s with packing on. Response p99 is 1.96-3.33 ms; service p99 is
   172-205 µs. The 1 ms response and 5 ms response targets fail on every put arm
   except pack 10k at 5 ms; the put 10k off arm fails the 5 ms target only because
   of the 28 rejections. Put without pack therefore has no passing ladder point
   at 5 ms and its capacity is below 10k, not determined; put with pack passes
   at 10k and fails at 50k, so its capacity lies in [10k, 50k). On the service
   clock, pack 10k meets both targets and off 10k fails only on the 28
   rejections.
6. **Q5 batch shape.** Batch 32: 4,996.9 / 9,987.5 / 10,651.8 / 10,900.1
   batches/s at c1/c4/c8/c16 (159.9k / 319.6k / 340.9k / 348.8k keys/s). Batch
   256: 869.9 / 1,591.4 / 1,546.8 / 1,629.1 batches/s (222.7k / 407.4k / 395.9k
   / 417.0k keys/s). Throughput saturates by c8 in both shapes, while API p50
   grows from 135.7 to 1,255.9 µs (batch 32) and from 705.8 to 8,594.4 µs
   (batch 256). Batch 256 reports 229.5 ms p999 at c4, 127.3 ms at c8 and
   113.8 ms at c16; with only 3,906 calls per cell these p999 values are order
   statistics of about four calls, so they are individual stalls, not a stable
   tail. The p99 rises from 1.5 ms (c1) to 3.9/8.9/18.9 ms (c4/c8/c16), which is
   the more robust concurrency signal; batch 32 p999 rests on about 31 of 31,250
   calls.
7. **Q6 replay (exploratory).** Depth 1/2/4/8 runs 12,288 commits and 2,076,672
   gets in 78.6/72.9/72.0/73.8 s, i.e. 156.4/168.6/170.7/166.6 commits/s and
   26.6k/28.7k/29.0k/28.3k total ops/s. Commit API p50 is 385.9-408.1 µs with
   p99 1.68-1.72 ms; get API p50 is 27.6-28.4 µs with p99 35.0-36.9 µs. Get
   response p99 is 4.77/6.14/6.07/6.23 ms (k8 p999 135.6 ms): the pipeline
   queueing, not the get service time, sets the tail. Get p999 rises from 45.7 µs
   at depth 1 to 811-828 µs at depth 2-8. Commit p999 rests on about 12 samples
   per depth. The owner device read delta is 0 while the live-read qualification
   records 2,076,672 completed owner reads, so the target page cache served the
   gets [INFERENCE]. Peak replay memory is 7.04 GB decimal (6.55 GiB) of the
   32 GiB cap; `qualified_peak_bytes` is null and the classification stays
   exploratory.
8. **Pack effect at c1 is block-padding removal, not multi-value frames.** With
   one call in flight there is at most one batch per frame; the pack arm still
   reports 1 value/frame and 0% overlap. It removes block padding: 64 B put,
   padding 94.1% → 0%, leased bytes per accepted user byte 64.00 → 3.75,
   device writes 3.90 GiB → 237.3 MiB; 1 KiB put, padding 70.7% → 0%, leased
   bytes per accepted user byte 4.00 → 1.17, device writes 3.90 GiB → 1.16 GiB.
   Latency is unchanged within noise (64 B API p50 42.45 vs 42.53 µs).
9. **Pack effect in open loop is real packing.** At 10k offered/s packing raises
   values/frame from 1.26 to 2.27, overlaps 7,023 of 181,892 frames (3.86%),
   cuts device writes from 717.3 MiB to 134.4 MiB (5.3x) and leased bytes per
   accepted user byte from 19.03 to 3.49, and changes put rejections from 28 to
   0. At 50k the cut is 3.27 GiB → 659.6 MiB (5.1x); at 100k 5.88 GiB → 921.0
   MiB (6.5x); both still reject.
10. **Cache state.** Every read cell is qualified `cache_served_all_reads=false`
    with a 0 B coordinator cache and 0 B value cache; owner reads are live NVMe
    reads (4 KiB blocks, [INFERENCE] from completed_read_bytes/op). OS caches
    were not dropped and engine caches were not evicted in any cell. Owner
    device-read deltas vary from 0.00 to 0.292 per operation across nominally
    identical read shapes, so the device-counter delta alone is not a reliable
    residency measure; the live-read qualification is the stronger statement.
11. **Window integrity.** 43/43 cells completed; the controller failed in the
    success export (`DeadlineError`, exit 1) after the last cell, so
    `comparison.csv` was rebuilt from per-case receipts. 57 data rows over 43
    case IDs; the four Q6 cases are `exploratory`. All 43 archives match their
    bucket manifests (0 mismatches) per the campaign log.


## Window 2 findings (distributed, 2 owners) and scaling

1. **Window integrity.** 27/27 cells completed, exit 0, normal controller export
   (`comparison.csv`, `results/receipt.json`, `full-result.json`); 36 data rows
   over 27 case IDs, all `measurement_rows_complete=True`; the 8 Q6 rows carry
   `exploratory` status. Spend 172.40
   min per host on 3 hosts, USD 28.33 upper bound; cumulative campaign USD 66.12.
2. **Q1 read scaling.** Uniform 64 B-1 KiB reads gain 1.46-1.65x in rate
   (18.4k-20.9k to 30.3k-30.5k/s) and the API p99 falls from 111.7-113.7 to
   35.1-36.3 µs. Zipf 64 B-1 KiB gains 1.05-1.07x and its p99 falls from
   106.4-109.2 to 35.0-35.5 µs. The 8 KiB read is unchanged (1.01x uniform,
   0.99x Zipf; p99 38.2/37.1 µs). The cap-pressure change is the likely cause of
   the p99 drop [INFERENCE], not the p50 (29-30 µs in both windows).
3. **Q1 batch and mixed scaling.** `get_many`-32 gains 1.45-1.66x (2.8k to
   4.1k-4.6k calls/s) and its API p50 falls from 333.9-348.4 to 199.3-218.7 µs.
   Mixed read at 64 B-1 KiB gains 1.44-1.48x (15.3k-15.5k to 22.1k-22.6k/s) and
   p99 falls from 358-386 to 54-55 µs; mixed 8 KiB is 0.96x. Pure put is
   0.94-0.99x (14.3k-21.4k to 14.2k-20.2k/s), p50 2-4 µs higher.
4. **Q2 read capacity.** 10k and 50k offered/s have 0 rejections and the same
   rate (9,999.7-9,999.8 and 49,998.9-49,999.1/s). At 100k the two-owner arm
   succeeds 5,825,476 of 6,000,000 (rejects 174,524; 97,089/s) versus 5,796,714
   (rejects 203,286; 96,609/s) at one owner. Response p99 is 2.019/1.955/1.986 ms
   at 10k/50k/100k; no ladder point passes 1 ms, and capacity remains
   [50k, 100k) at 5 ms.
5. **Q6 replay.** Total ops/s is 26,498/28,437/28,431/28,382 at depth 1/2/4/8,
   0.98-1.00x versus one owner. Commit p50 is 372.2-383.8 µs (one owner
   385.9-408.1) and get p50 28.0-28.2 µs. Peak replay memory is 6.56-6.57 GiB.
6. **Memory and cache state.** Owner cgroup cap stays 16 GiB. Peak owner memory
   for 64 B-1 KiB Q1 read-only cells is 8.23 GiB (8 KiB 3.10 GiB), Q2 8.00 GiB,
   Q6 1.59 GiB; no read cell reaches the cap. Device reads/read-op are 0.000 for every Q1,
   Q2 and Q6 read cell, versus 0.292 maximum at one owner. The W1 cap pressure
   and nonzero device reads disappear with two owners [INFERENCE: per-owner
   page-cache relief].


## Window 3 findings (distributed, 5 owners)

All numbers below are facts from window 3 tables unless marked [INFERENCE].

1. **Window integrity.** 29/29 cells completed. Cell 26 ended at 15:36:59 UTC
   and cell 27 started at 15:37:51; the launcher died at 15:37 UTC, so the
   guest controller ran cells 27-28 and exported at 15:53:08 UTC. The recovery
   unit pinned the terminal export (receipt
   1,560 B, `controller.tar.gz` 21,613,870 B, inventory 481,048 B) and collected
   it. 39 data rows over 29 case IDs, all `measurement_rows_complete=True`; the
   4 Q6 cases (8 rows) are `exploratory`. The per-cell `dmesg_error_lines`
   counter stays at 1 from host-0 start to end at every cell, so it did not
   grow. Spend 6 x 3.5385 h = 21.2313 host-hours, USD 69.79 upper bound;
   cumulative campaign USD 135.91.
2. **Q1 read service cost.** Uniform 64 B-1 KiB: 29.1k-29.4k/s, API p50
   30.1-30.5 µs, p99 37.7-38.6 µs. Zipf 64 B-1 KiB: 28.9k-29.3k/s, p50
   30.3-30.6 µs, p99 37.9-38.1 µs. 8 KiB: 27.2k-28.3k/s, p50 31.4-33.1 µs,
   p99 38.3-39.7 µs. Pure-read p999 is 173.6-192.3 µs for every read shape;
   scheduling p50 0.4 µs and p99 0.5-0.6 µs.
3. **Q1 write and batch service cost.** Put p50 is 45.2-47.3 µs at 64 B-1 KiB
   (p99 57.6-64.6) and 64.6 µs at 8 KiB (p99 89.9); put rates are
   19.3k-20.2k/s and 13.6k/s. `get_many`-32 is 5,875.1-5,961.8 calls/s
   (188.0k-190.8k keys/s) at p50 150.3-155.0 µs and p99 190.9-207.1 µs; its
   p999 reaches 617.9 µs at 1 KiB and 841.7 µs at 8 KiB. Mixed 50/50 is
   21.7k-21.9k/s at 64 B-1 KiB and 17.1k/s at 8 KiB; mixed-read p99 is
   64.4-70.0 µs. The owner records 999,913-999,990 reads for 1,000,000 keys.
4. **CPU per operation.** Pure reads 14.6-15.7 µs per op (owner 0.9-1.2).
   Puts 51.8-53.8 µs at 64 B-1 KiB and 70.5 µs at 8 KiB. Mixed 33.8-43.9 µs.
   `get_many`-32 299.3-306.3 µs per call (9.4-9.6 µs per key), with 8.8-9.3 s
   of the cell CPU in the coordinator. Q2 reads 23.4-29.2 µs; Q6 23.7-24.1 µs.
5. **Q2 read capacity.** 10k offered/s completes with 0 rejections and
   9,999.9/s. 50k offered/s rejects 11 of 3,000,000 (49,999.3/s realized). 100k
   rejects 236,584 of 6,000,000 (3.94%) and realizes 96,053.4/s, versus
   97,089/s at 2 owners and 96,609/s at 1 owner. Response p99 is 1.920/1.967/
   2.017 ms at 10k/50k/100k. Because the capacity rule requires zero
   rejections, the highest passing 5 ms ladder rate is 10k at 5 owners
   ([10k, 50k)), down from 50k at 1-2 owners; the 11 rejections at 50k are the
   only reason. API p99 at 10k is 150.4 µs, 2.3-2.4x the 62.0-65.4 µs measured
   at the same offered rate at 1-2 owners; this is one repetition and not
   attributed.
6. **Q6 replay (exploratory).** Depth 1/2/4/8 runs 12,288 commits and
   2,076,672 gets in 79.6/74.5/74.0/74.0 s: 154.4/164.9/166.1/166.1 commits/s
   and 26,249.7/28,033.5/28,240.8/28,235.0 total ops/s. Commit API p50 is
   456.8-469.6 µs (p99 1.877-1.907 ms), 1.21-1.23x the 372.2-383.8 µs at 2
   owners. Get API p50 is 27.9-28.2 µs, p99 36.2-40.9 µs, p999 164.2 µs at
   depth 1 and 829.3-839.1 µs at depth 2-8. Get response p99 is 4.795/6.208/
   6.164/6.163 ms. Peak replay memory is 6.59-6.61 GiB. Device reads are 0 at
   every depth while 2,076,672 owner reads complete [INFERENCE: target page
   cache served the gets].
7. **Pack at c1 removes block padding, as at 1-2 owners.** 64 B: padding
   94.1% to 0%, leased bytes per accepted user byte 64.00 to 3.75, device
   writes 3.92 GiB to 257.3 MiB (15.6x). 1 KiB: padding 70.7% to 0%, 4.00 to
   1.17, device writes 3.92 GiB to 1.16 GiB (3.4x). API p50 is unchanged (64 B
   47.3 to 47.6 µs; 1 KiB 46.2 to 48.6 µs), while p99 rises by 10.8-14.6 µs
   (62.8 to 73.6 µs and 64.6 to 79.2 µs).
8. **Memory and cache state.** Owner cgroup cap is 16 GiB on all 5 owners and
   the coordinator cap 16 GiB (32 GiB for Q6). No cell reaches its cap. Peak
   per-owner memory: 2.75-3.31 GiB for 64 B-1 KiB Q1 reads, 3.80 GiB mixed,
   4.22-4.29 GiB puts, 1.25 GiB 8 KiB reads, 3.10-3.11 GiB Q2, 0.45-0.66 GiB
   Q6. Device reads are 0.000 per read in every Q1, Q2 and Q6 read cell; the
   coordinator and value caches are 0 B and every read cell is qualified
   `cache_served_all_reads=false`.


## Owner-count scaling findings (1, 2, 5 owners)

All ratios use the same cell and workload across windows; the numbers are from
the tables above unless marked [INFERENCE].

1. **Q1 reads plateau at 2 owners.** Uniform 64 B-1 KiB rate is 1.39-1.59x of
   W1 at 5 owners (W2: 1.46-1.65x) but 0.95-0.96x of W2. Zipf is 1.00-1.02x of
   W1 and 0.93-0.96x of W2. The 8 KiB cell is 0.98x of W1 and 0.97-0.99x of W2.
   p50 moves by no more than 2.0 µs across the three windows, and p99 is
   35.0-38.6 µs at both 2 and 5 owners. The W1 112-114 µs p99 plateau does not
   return. The read path therefore saturates between 2 and 5 owners at the c1
   service point [INFERENCE: coordinator-side cost, since owner CPU is
   1.0-1.2 s of a ~34 s cell].
2. **`get_many`-32 scales with owners.** Calls/s are 2.79-2.80k / 4.12-4.64k /
   5.56-5.96k at 1/2/5 owners, i.e. 1.96-2.13x of W1 and 1.28-1.35x of W2,
   while API p50 falls 333.9-348.4 to 150.3-154.9 µs. CPU per call rises in the
   opposite direction: 212.4-217.4 to 233.0-243.9 to 299.3-306.3 µs, at 5
   owners almost all in the coordinator (8.8-9.3 s of the cell), consistent
   with one fan-out request per owner [INFERENCE: driver work per call grows
   with owner count, so per-call cost is not flat].
3. **Writes do not scale and cost slightly more.** Pure put is 0.91-0.96x of
   W1 at 5 owners (W2: 0.94-0.99x) and 0.96-1.01x of W2; p50 is 45.2-47.3 µs
   at 64 B-1 KiB versus 42.0-42.5 µs at 1 owner and 44.6-45.3 µs at 2 owners.
   8 KiB put is 0.96x of W1 and 0.96x of W2 at p50 64.6 µs. Mixed 50/50 is
   1.41-1.43x of W1 at 64 B-1 KiB and 0.94x at 8 KiB; mixed-read p99 is 64.4-
   70.0 µs at 5 owners versus 54.3-55.1 µs at 2.
4. **Q2 capacity.** Realized rate is flat (9,999.7-9,999.9 at 10k;
   49,998.9-49,999.3 at 50k; 96,053-97,089 at 100k) and response p99 stays at
   1.92-2.02 ms at every owner count. Rejections at 100k are 203,286 / 174,524 /
   236,584 at 1/2/5 owners, so 5 owners is the worst of the three at the
   overload point. Because the 50k arm now rejects 11 calls, the
   zero-rejection 5 ms capacity falls from [50k, 100k) to [10k, 50k) at 5
   owners. The rule is absolute, so this follows from 11 calls in 3,000,000.
5. **Q6 replay does not scale and commit cost rises.** Total ops/s is
   26,592/26,498/26,250 at depth 1 and 28.3k-29.0k at depths 2-8, i.e. 0.97-
   1.00x of W1 and 0.99-1.00x of W2. Commit API p50 is 385.9-408.1 µs at 1
   owner, 372.2-383.8 µs at 2 and 456.8-469.6 µs at 5. Get API p50 is
   27.6-28.4 µs in all three windows.
6. **Per-owner memory and device reads.** For 64 B-1 KiB Q1 read cells the
   per-owner peak is 16.00 GiB at 1 owner, 8.23 GiB at each of 2 owners and
   2.75-3.31 GiB across the 5 owners; the 8 KiB peak is 6.19 GiB at 1 owner,
   3.10 GiB at each of 2 owners and 1.25 GiB at each of 5 owners. The cap stays
   16 GiB everywhere. Per-owner device reads per read operation are 0.024-0.292
   at 1 owner and 0.000 for every owner at 2 and 5 owners. The aggregate preload
   lease is 16.00 GiB in all three windows, so splitting it over 5 owners keeps
   every owner at 3.2 GiB of lease and 2.75-3.31 GiB peak [INFERENCE: the split
   is inferred from the aggregate lease and the per-owner peaks].
7. **Pack was measured at c1 in W1 and W3 only.** Device writes fall from
   3.92 GiB to 257.3 MiB at 64 B and to 1.16 GiB at 1 KiB at 5 owners, and from
   3.90 GiB to 237.3 MiB and to 1.16 GiB at 1 owner. p50 is unchanged in both
   windows; p99 rises with pack by 4.6 and 11.1 µs at 1 owner (54.9 to 59.5,
   52.9 to 64.0) and by 10.8 and 14.6 µs at 5 owners (62.8 to 73.6, 64.6 to
   79.2). Q5 was not run in W2 or W3, so the batch-shape scaling across owner
   counts is not measured.


## Window 4 findings (native, 1 host) and native vs distributed

All numbers below are facts from the window 4 and comparison tables unless
marked [INFERENCE].

1. **Window integrity.** 64/64 run cells completed, 0 failed; 28 planned cells
   were skipped by the reviewed skip set and belong to window 5. The controller
   receipt is `incomplete` only because of those reviewed skips; the export is
   generation-bound and covers every run cell. 104 `comparison.csv` rows over
   64 case IDs, all `measurement_rows_complete=True`. Spend 2.7545 h on one
   host, USD 9.05 upper bound; cumulative campaign USD 144.96. The per-cell
   `dmesg_error_lines` counter did not grow.
2. **The native arm is three repetitions.** Every Q1 cell and the 10k Q2 arm
   runs as `o1`, `o2` and `o5`, with the same config and dataset; the label
   pairs that run with the distributed window of the same owner count. The
   repetition rate spread is at most 1.05x and API p50 moves by at most 0.3 µs,
   so the pairing does not hide run-to-run variability.
3. **Q1 reads.** Native reads 101.8k-114.4k/s at 64 B-1 KiB and
   91.9k-99.7k/s at 8 KiB, with API p50 1.4-2.2 µs (64 B-1 KiB) and
   2.2-3.0 µs (8 KiB), p99 2.6-3.9 µs. Distributed reads 18.4k-30.5k/s at
   p50 28.6-30.6 µs and p99 35.0-113.7 µs. Native is 3.3-5.9x the distributed
   rate across the pairs, and 3.6-3.8x the 5-owner rate at 64 B-1 KiB. Every
   native read cell reports `IOReadBytes=0` during the measurement, so the
   native value cache served all reads; the 1-owner distributed read cells
   still made 0.024-0.292 device reads per read, so the 1-owner pair is not
   cache-equivalent [INFERENCE from the cgroup IO counter and the owner device
   deltas].
4. **Q1 writes and batches.** Native put is 75.6k-85.6k/s at 64 B-1 KiB and
   45.8k-46.8k/s at 8 KiB, at API p50 3.4-4.0 / 8.0-8.1 µs; distributed put is
   13.6k-21.4k/s at p50 42.0-64.6 µs. Native `get_many`-32 is 8.3k-13.9k
   calls/s (265k-446k keys/s) at p50 54.1-93.0 µs; distributed is 2.8k-5.96k
   calls/s at p50 150.3-348.4 µs. Native/ distributed rate ratios are
   3.36-4.42x for put and 1.49-4.99x for `get_many`; the `get_many` gap
   shrinks as owners grow.
5. **Q2.** Native API p99 is 4.0-4.7 µs at 10k and 50k offered/s, against
   53.3-150.4 µs distributed. Response p99 is 1.887-1.969 ms native and
   1.955-2.019 ms distributed because client scheduling, not service time,
   sets it (native sched p99 1.884-1.966 ms; distributed 1.876-1.977 ms). The
   10k arm passes the 5 ms target on all three native repetitions and fails the
   1 ms target; 50k `o1` passes 5 ms and fails 1 ms.
6. **Memory budget.** Every native and distributed cgroup has `MemoryMax`
   17,179,869,184 B (16.00 GiB). Native peak memory is 2.16-15.26 GiB. The
   tightest native cell is the 8 KiB put at 15.25-15.26 GiB peak, 0.74-0.75 GiB
   below the cap; 64 B-1 KiB reads peak at 2.33-6.23 GiB and 8 KiB reads at
   5.18 GiB. The distributed owner peak is 2.75-3.31 GiB at 5 owners (64 B-1 KiB
   reads) and exactly 16.00 GiB at the 1-owner cap hit. The caps are equal per
   cgroup, but the native cgroup holds index, value cache and client, while
   the distributed arm has one cgroup per role; at 5 owners the distributed
   arm has 96 GiB in total (5 owner cgroups plus the coordinator) against
   native's 16 GiB [INFERENCE: cgroup evidence, not page-cache residency].
   Native cells have no `device_counters.json`; the unit `IOReadBytes` is 0 for
   all 64 cells, so the native unit made no block-device reads, at the cgroup
   counter level rather than the owner-device operation level.
7. **Native WAL layout.** Logical WAL per payload is 1.6875 (64 B), 1.0859
   (512 B), 1.0430 (1 KiB) and 1.0054 (8 KiB); per entry it is 108/556/1,068/
   8,236 B, which is the 32 B key, the value and the record framing. The
   Value-WAL file is 14.68/6.55/6.03/1.84x the payload and cgroup IO is
   17.37/7.03/6.20/1.82x. Physical bytes, native cgroup IO per payload against
   distributed device bytes per accepted byte: 17.37 against 65.46 at 64 B
   (native 3.8x lower, consistent with the distributed 4 KiB block padding),
   and 6.20 against 4.09 at 1 KiB (native 1.5x higher because the native file
   includes preallocation). The 64.00x distributed lease is a different
   quantity and is not a 38x write-reduction claim. The 8 B alignment is
   [INFERENCE from source and the logical ratios].
8. **Pack remains a distributed-only lever.** The native plan runs no pack
   cell; the packing switch changes only the distributed owner lease and
   device writes (window 1 and window 3 pack tables). 8 B alignment explains
   the native logical ratios [INFERENCE].
9. **What window 5 adds.** Native Q5 (batch 32/256), the rest of the Q2 ladder
   and the 12 Q6 replay cells are in the window 5 and remainder sections and in
   the native comparison.


## Window 5 findings (native, Q2 and Q5)

All numbers below are facts from the window 5 tables unless marked
[INFERENCE].

1. **Window integrity.** 16 cells completed, 1 failed and 11 were not
   attempted. The controller stopped on the first Q6 cell: the native replay
   document carries `databases[0].options.durability`, which the sealed
   binary rejects at typed admission. Spend 1.2430 h, USD 4.09 upper bound;
   cumulative campaign USD 149.05. No `comparison.csv` was exported, so the
   Q2/Q5 percentiles are exact nearest-rank values rebuilt from each case's
   `result/samples.csv`; no histogram ceiling is used.
2. **Q2 read ladder is complete and native rejects nothing.** At 10k all three
   repetitions have 0 rejections and pass the 5 ms target; at 50k and 100k
   every native repetition has 0 rejections. At 100k native realizes
   99,997/s, against 96,053-97,089/s distributed, which rejects 174,524-236,584
   of 6,000,000. Native API p99 is 3.8-4.7 µs against 49.9-150.4 µs
   distributed. Response p99 is 1.89-2.02 ms on both sides and is the
   generator scheduling floor, so the 1 ms target fails everywhere. Native read
   capacity is **>= 100k, ladder-limited** (100k is the top rung). The
   distributed 5 ms capacity is [50k, 100k) at W1 and W2 and [10k, 50k) at W3.
3. **Q2 put ladder.** 10k: native 9,999.7/s with 0 rejections (W1 9,999.5/s
   with 28). 50k: native 49,857.0/s and 8,492 rejections (W1 49,952.7/s,
   2,758). 100k: native 94,715.0/s and 316,238 rejections (W1 84,346.2/s,
   939,056); native/W1 is 1.12x. Native put API p99 is 11.1-15.7 µs against
   172.3-196.5 µs. Only native 10k passes 5 ms; 50k and 100k fail on
   rejections, so native put capacity is 10k. W1 put capacity is below 10k and
   not determined. These are different results, not parity.
4. **Q5 batch shape scales to c16.** Batch 32: 8,942.7 / 21,492.7 / 27,285.8 /
   28,795.6 batches/s at c1/c4/c8/c16 (286k-921k keys/s), 1.79-2.64x the W1
   rate. Batch 256: 1,268.7 / 2,801.7 / 3,610.4 / 3,794.2 batches/s
   (325k-971k keys/s), 1.46-2.33x. W1 saturates near 10.9k batches/s (batch
   32) and 1.6k (batch 256); native keeps rising to c16. Native API p50 is
   45.5-3,437.9 µs and CPU 255.5-2,239.2 µs per batch.
5. **Q5 WAL.** The 1M-key Q5 cells report logical WAL 0.99 GiB and a 5.75 GiB
   Value-WAL file, logical/payload 1.04, the same as the 1 KiB put-new cells.
6. **Memory.** Peak native memory is 2.99-7.74 GiB for the Q2 cells and
   7.65-7.69 GiB for the Q5 cells, all below the 16 GiB cap.
7. **Remainder landed.** The 12 Q6 cells this attempt left ran in the out15
   remainder window and are analysed in "Window 5 remainder". Window 5 totals
   28/28 cells after the `durability` admission fix.


## Findings by question

Every number below is measured. Inferences are labelled. Percentiles are exact
nearest-rank values.

### Q1 service cost at c1

- Reads: native 101.8k-114.4k/s at 64 B-1 KiB, API p50 1.4-2.2 µs, p99
  2.6-3.9 µs. Distributed 18.4k-30.5k/s, p50 28.6-30.6 µs, p99
  35.0-113.7 µs. Native/distributed is 3.33-5.90x.
- Puts: native 75.6k-85.6k/s at p50 3.4-4.0 µs; distributed 13.6k-21.4k/s at
  p50 42.0-64.6 µs. Native/distributed 3.25-4.42x.
- `get_many`-32: native 8.3k-13.9k calls/s at p50 54.1-93.0 µs; distributed
  2.8k-5.96k calls/s at p50 150.3-348.4 µs. The ratio falls from 4.99x at one
  owner to 1.49x at five owners.
- Every native read cell reports `IOReadBytes=0`, so the native value cache
  served all reads. The 1-owner distributed read cells still made
  0.024-0.292 device reads per read (16 GiB cap hit), so that pair is not
  cache-equivalent [INFERENCE from the cgroup IO counter and the owner device
  delta].
- Native at 8 KiB: 91.9k-99.7k reads/s, 45.8k-46.8k puts/s.

### Q2 capacity ladder

- Read, native: 10k, 50k and 100k offered/s all run with 0 rejections; 100k
  realizes 99,997/s. Capacity is >= 100k and ladder-limited (100k is the top
  rung). API p99 is 3.8-4.7 µs.
- Read, distributed: 100k realizes 96,053-97,089/s and rejects 174,524-236,584
  of 6,000,000; API p99 49.9-150.4 µs. The 5 ms capacity is [50k, 100k) at W1
  and W2 and [10k, 50k) at W3 (W3 rejects 11 calls at 50k).
- Put, native: 10k passes 5 ms with 0 rejections; 50k rejects 8,492 and 100k
  rejects 316,238 (94,715/s realized). Native put capacity is 10k.
- Put, distributed W1: 10k rejects 28 (capacity below 10k, not determined);
  50k rejects 2,758; 100k rejects 939,056 (84,346/s). Native put API p99 is
  11.1-15.7 µs against 172.3-196.5 µs.
- Response p99 is 1.89-2.02 ms on both sides because the open-loop generator
  scheduling sets it; the 1 ms target fails everywhere and is not an engine
  comparison.

### Q5 batch shape

- Native batch 32: 8,942.7 / 21,492.7 / 27,285.8 / 28,795.6 batches/s at
  c1/c4/c8/c16, still rising at c16.
- Native batch 256: 1,268.7 / 2,801.7 / 3,610.4 / 3,794.2 batches/s.
- W1 batch 32: 4,996.9 / 9,987.5 / 10,651.8 / 10,900.1 batches/s and batch
  256: 869.9 / 1,591.4 / 1,546.8 / 1,629.1 batches/s; W1 saturates by c8.
  Native is 1.79-2.64x W1 at batch 32 and 1.46-2.33x at batch 256.
- Native CPU is 255.5-2,239.2 µs per batch; W1 is 278.7-1,953.9. Q5 ran only
  in W1 on the distributed side.

### Q6 Sui mainnet replay (exploratory)

- Native total ops/s: 107,490 / 145,003 / 142,539 / 143,548 at depth 1/2/4/8.
  Distributed: 26,592 / 28,661 / 29,025 / 28,319. Native/distributed
  4.04-5.07x.
- Commits/s: native 625.8-853.0 against distributed 154.4-170.7. Commit API p50
  251.0-311.1 µs native, 372.2-469.6 µs distributed; p99 838.3-993.6 µs
  against 1.68-1.91 ms.
- Get API p50 1.9-2.0 µs native against 27.6-28.4 µs; p99 4.7-6.2 µs against
  35.0-40.9 µs. Get response p99 1.03-1.38 ms native against 4.77-6.23 ms.
- CPU per op 16.5-17.4 µs native against 23.3-24.2 µs. Replay-admission peak
  memory is 6.58-6.59 GiB native against 6.55-6.61 GiB distributed; that is
  the replay driver and fixture peak, not an engine budget.
- Native cells run 14.4-19.6 s against 72.0-79.6 s distributed with the same
  12,288 commits / 2,076,672 gets; the native minimum gate is 5 s and the
  distributed measurement is 60 s. Out14 `k1-o1` (supporting, not a row; no
  `case-summary.json`) measured 19.53 s and 106,981 ops/s, consistent with the
  out15 row. Every Q6 row is `exploratory` (no reviewed replay peak).

### Pack on/off

- At c1 packing removes 4 KiB block padding: 94.1% to 0% at 64 B and 70.7% to
  0% at 1 KiB. Leased bytes per accepted byte fall from 64.00 to 3.75 and from
  4.00 to 1.17; device writes from 3.90 GiB to 237.3 MiB (W1) and 3.92 GiB to
  257.3 MiB (W3) at 64 B, and from 3.90-3.92 GiB to 1.16 GiB at 1 KiB.
- p50 is unchanged; p99 rises with pack by 4.6 and 11.1 µs at W1 and by
  10.8 and 14.6 µs at W3, a pack-versus-off range of 4.6-14.6 µs.
- In open loop packing raises values/frame from 1.26 to 2.27 at 10k, overlaps
  3.86% of frames, cuts device writes from 717.3 MiB to 134.4 MiB, and removes
  the 28 rejections at 10k. At 50k the cut is 3.27 GiB to 659.6 MiB; at 100k
  5.88 GiB to 921.0 MiB; both still reject.
- Native has no pack arm; its Value-WAL is already 8 B aligned.

### Owner scaling (1, 2, 5 owners)

- Q1 uniform reads plateau: W3 is 0.95-0.96x W2 (1.39-1.59x W1) and p99 is
  37.7-38.6 µs at both 2 and 5 owners. `get_many` still gains 1.28-1.35x from
  2 to 5 owners. Pure put is 0.96-1.01x W2; mixed is 0.97-0.98x W2.
- Q6 total ops/s is 0.97-1.00x and commit p50 rises at 5 owners
  (456.8-469.6 µs against 372.2-383.8 at 2). Q2 realized rate is flat and
  rejections at 100k are 203,286 / 174,524 / 236,584 at 1/2/5 owners.
- Per-owner peak for 64 B-1 KiB Q1 reads: 16.00 / 8.23 / 2.75-3.31 GiB at
  1/2/5 owners; 8 KiB 6.19 / 3.10 / 1.25 GiB. Maximum device reads per read:
  0.024-0.292 / 0.000 / 0.000.

### Memory and padding

- Every cgroup cap is 16.00 GiB. Native peaks 2.16-15.26 GiB; the 8 KiB put is
  the tightest at 15.25-15.26 GiB (0.74-0.75 GiB headroom). Distributed owner
  peaks are 2.75-3.31 GiB at 5 owners and exactly 16.00 GiB at the 1-owner cap
  hit.
- Caps are equal per cgroup, not in aggregate: native holds index, value cache
  and client in one 16 GiB cgroup; distributed has a 16 GiB coordinator plus
  16 GiB per owner (32/48/96 GiB total at 1/2/5 owners) [INFERENCE: cgroup
  evidence, not page-cache residency].
- Native logical WAL per payload is 1.69 / 1.09 / 1.04 / 1.005 at 64 B / 512 B
  / 1 KiB / 8 KiB, consistent with 8 B alignment [INFERENCE]. Physical bytes:
  native cgroup IO is 17.37x payload at 64 B against 65.46x distributed device
  bytes (native 3.8x lower, consistent with distributed 4 KiB block padding);
  at 1 KiB native is 6.20x against 4.09x (native 1.5x higher because the file
  includes preallocation). The 64.00x distributed lease is a different
  quantity from logical WAL.
- Native `IOReadBytes` is 0 on all 92 native cells (checked in each cell's
  `client-final-unit.json`); native cells have no `device_counters.json`, so
  that is unit-level device-read evidence, not owner-device read operations.

### Dropped and deferred items

| Item | Status |
|---|---|
| Q1 c8 | dropped by the option D budget decision |
| Q3 scale-out | dropped |
| Q4 equal-resource | dropped |
| Q2 20k rung | dropped |
| Distributed Q2 put ladder at 2 and 5 owners | not in the matrix; W1 only |
| Distributed Q5 at 2 and 5 owners | not in the matrix; W1 only |
| Native pack arm | not in the native plan; Value-WAL already 8 B aligned [INFERENCE] |
| Q6 replay classification | all 12 native and 12 distributed rows `exploratory`; no reviewed replay peak |
| Q6 native gate | 5 s against 60 s distributed; 4096 repetitions both |


## Campaign status

| Item | Status |
|---|---|
| Windows 1-3, distributed | complete 99/99 (43 + 27 + 29) |
| Windows 4-5, native | complete 92/92 (64 + 16 + 12); Q6 in the out15 remainder |
| Q1, Q2, Q5, Q6, pack, owner scaling, memory | analysed above |
| Dropped or deferred | listed in "Findings by question" |
| Campaign spend | USD 154.06 measured, USD 300 cap |
| Fleets, disks, policies | all deleted; no `bench-*` resource remains |

No planned cell is missing. Q6 rows are `exploratory` on both sides: the
replay memory admission has no reviewed peak.

Native memory-budget check: done for cap and peak on all 92 native cells in
"Native memory budget vs the owner cap" (same 16.00 GiB per-cgroup cap;
aggregate budgets differ). Native cells have no `device_counters.json`; the
cgroup `IOReadBytes` is 0 on all 92 native cells, which is unit-level
device-read evidence, not owner-device read operations.

