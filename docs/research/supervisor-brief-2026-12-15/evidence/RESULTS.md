# Fair campaign: distributed TideHunter vs native TideHunter

Status: **campaign complete; all windows analysed.** Windows 1, 2 and 3 are the
distributed 1-owner, 2-owner and 5-owner arms (99/99 cells); windows 4 and 5
are the native arm (92/92 cells, of which 12 Q6 replay cells ran in the
remainder window out15). No planned cell is missing. A diagnostic follow-up
window (diag1) and a three-repetition reduced window (R1b) are reported after
"Findings by question".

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

Warm-up precedes the 60 s window; offered counts are successes plus rejections. Steady is the harness rule (second-half completion rate within 20% of first-half); ratio is second/first. Capacity = highest offered rate with 0 rejections and response p99 ≤ target. Rejections are admission refusals at the cell's single client shard (`client_shards: 1`, `execution.queue_capacity: 128`, field `config.rs:180`) with sched p50 1.0-1.4 ms, on both sides; they are not engine errors. Native twin: windows 4-5; see the native comparison.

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

One call per batch; 1,000,000 keys for batch 32 and 999,936 keys for batch 256. Owner batch limits from each cell's `summary.json`: batch 32 cells `batch_max_operations=32`, batch 256 cells `batch_max_operations=256`; a 256-member call therefore reaches the owner as one batch (`leased_frames` 3,906, `frame_batches_per_frame` 1.00 at c1). p999 is based on about 31 samples for batch 32 (31,250 calls) and 4 samples for batch 256 (3,906 calls), so the batch-256 p999 values are individual stalls, not a stable tail; p99 is the more robust tail. `lease amp` = leased bytes / leased payload (`total_amplification` from `write_space_evidence`); the leased extent is bytes submitted to the owner namespace in page writes, not device bytes; device writes are the owner block-device delta. Native twin: windows 4-5; see the native comparison.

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

Same workload fields; only the frame packing switch differs. `frame amp` = frame-encoded bytes / accepted user value bytes; `lease amp` = leased bytes / accepted user value bytes; accepted bytes = successful operations × value size. This uses the accepted payload, so rejecting Q2 cells are not understated by the harness's planned-payload denominators; device bytes are the owner block-device write delta over the case. `batches/frame` from the batch histogram is the packing signal; `frame_members_mean` is not used because `leased_seal_samples` is recorded twice per packed frame (PACK.md section 3.1). At c1 the pack arm has one batch per frame and differs only by block padding. `lease amp` uses the leased extent, which is bytes submitted to the owner namespace in page writes, not device bytes; the `device writes` column is the owner block-device delta.

| cell | arm | API p99 | resp p99 | frames | batches/frame | padding | frame amp | lease amp | overlapped writes | overlap | device writes | accepted payload | device bytes/accepted |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| Q1 put 64 B | off | 54.9 | 55.9 | 1,000,000 | 1.00 | 94.1% | 3.75 | 64.00 | 0 | 0.00% | 3.90 GiB | 61.0 MiB | 65.46 |
| Q1 put 64 B | pack | 59.5 | 60.4 | 1,000,000 | 1.00 | 0.0% | 3.75 | 3.75 | 0 | 0.00% | 237.3 MiB | 61.0 MiB | 3.89 |
| Q1 put 1 KiB | off | 52.9 | 55.9 | 1,000,000 | 1.00 | 70.7% | 1.17 | 4.00 | 0 | 0.00% | 3.90 GiB | 976.6 MiB | 4.09 |
| Q1 put 1 KiB | pack | 64.0 | 65.8 | 1,000,000 | 1.00 | 0.0% | 1.17 | 1.17 | 0 | 0.00% | 1.16 GiB | 976.6 MiB | 1.21 |
| Q2 put 64 B 10k | off | 196.5 | 2,019.5 | 178,412 | 3.36 | 81.7% | 3.49 | 19.03 | 0 | 0.00% | 717.3 MiB | 36.6 MiB | 19.59 |
| Q2 put 64 B 10k | pack | 204.9 | 1,960.7 | 181,892 | 3.30 | 0.0% | 3.49 | 3.49 | 7,023 | 3.86% | 134.4 MiB | 36.6 MiB | 3.67 |
| Q2 put 64 B 50k | off | 181.8 | 2,115.4 | 837,570 | 3.58 | 80.5% | 3.48 | 17.88 | 0 | 0.00% | 3.27 GiB | 182.9 MiB | 18.32 |
| Q2 put 64 B 50k | pack | 190.0 | 2,471.8 | 903,550 | 3.32 | 0.0% | 3.49 | 3.49 | 38,403 | 4.25% | 659.6 MiB | 182.9 MiB | 3.61 |
| Q2 put 64 B 100k | off | 172.3 | 2,969.0 | 1,506,690 | 3.36 | 81.7% | 3.49 | 19.05 | 0 | 0.00% | 5.88 GiB | 308.9 MiB | 19.49 |
| Q2 put 64 B 100k | pack | 182.5 | 3,329.5 | 1,305,613 | 3.21 | 0.0% | 3.49 | 3.49 | 59,536 | 4.56% | 921.0 MiB | 255.7 MiB | 3.60 |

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

Warm-up precedes the 60 s window; offered counts are successes plus rejections. Steady is the harness rule (second-half completion rate within 20% of first-half); ratio is second/first. Capacity = highest offered rate with 0 rejections and response p99 ≤ target. Rejections are admission refusals at the cell's single client shard (`client_shards: 1`, `execution.queue_capacity: 128`, field `config.rs:180`) with sched p50 1.0-1.4 ms, on both sides; they are not engine errors. Native twin: windows 4-5; see the native comparison.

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

Warm-up precedes the 60 s window; offered counts are successes plus rejections. Steady is the harness rule (second-half completion rate within 20% of first-half); ratio is second/first. Capacity = highest offered rate with 0 rejections and response p99 ≤ target. Rejections are admission refusals at the cell's single client shard (`client_shards: 1`, `execution.queue_capacity: 128`, field `config.rs:180`) with sched p50 1.0-1.4 ms, on both sides; they are not engine errors. Native twin: windows 4-5; see the native comparison.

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

Same workload fields; only the frame packing switch differs. `frame amp` = frame-encoded bytes / accepted user value bytes; `lease amp` = leased bytes / accepted user value bytes; accepted bytes = successful operations × value size. This uses the accepted payload, so rejecting Q2 cells are not understated by the harness's planned-payload denominators; device bytes are the owner block-device write delta over the case. `batches/frame` from the batch histogram is the packing signal; `frame_members_mean` is not used because `leased_seal_samples` is recorded twice per packed frame (PACK.md section 3.1). At c1 the pack arm has one batch per frame and differs only by block padding. `lease amp` uses the leased extent, which is bytes submitted to the owner namespace in page writes, not device bytes; the `device writes` column is the owner block-device delta.

| cell | arm | API p99 | resp p99 | frames | batches/frame | padding | frame amp | lease amp | overlapped writes | overlap | device writes | accepted payload | device bytes/accepted |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| Q1 put 64 B | off | 62.8 | 63.7 | 1,000,000 | 1.00 | 94.1% | 3.75 | 64.00 | 0 | 0.00% | 3.92 GiB | 61.0 MiB | 65.74 |
| Q1 put 64 B | pack | 73.6 | 74.5 | 1,000,000 | 1.00 | 0.0% | 3.75 | 3.75 | 0 | 0.00% | 257.3 MiB | 61.0 MiB | 4.22 |
| Q1 put 1 KiB | off | 64.6 | 67.4 | 1,000,000 | 1.00 | 70.7% | 1.17 | 4.00 | 0 | 0.00% | 3.92 GiB | 976.6 MiB | 4.11 |
| Q1 put 1 KiB | pack | 79.2 | 81.2 | 1,000,000 | 1.00 | 0.0% | 1.17 | 1.17 | 0 | 0.00% | 1.16 GiB | 976.6 MiB | 1.22 |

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

Percentiles are exact nearest-rank values rebuilt from each case's `result/samples.csv` (`ceil(N*q)-1` over the measurement success rows), the same rule the exporter uses. The failed export has no `comparison.csv`, so no histogram ceiling is used. Rejections are admission refusals at the cell's single client shard: its `normalized-config.json` sets `client_shards: 1` and `execution.queue_capacity: 128` (field `config.rs:180`), and sched p50 is 1.0-1.4 ms at 10k-100k. The same client-side admission is configured on the distributed cells.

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

On the API clock native p99 is 3.8-4.7 µs against 49.9-150.4 µs distributed. The 1 ms response target fails on every row; response p99 (1.88-2.02 ms on both sides) is the open-loop generator scheduling floor, not engine time. Rejections are admission refusals at the single client shard (`client_shards: 1`, `execution.queue_capacity: 128`, field `config.rs:180`) with sched p50 1.0-1.4 ms on both sides, not engine errors. Rejection rows: 50,000 o5 native 0 vs W3 11; 100,000 o1 native 0 vs W1 203,286; 100,000 o2 native 0 vs W2 174,524; 100,000 o5 native 0 vs W3 236,584.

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
   reports 1.00 batches/frame and 0% overlap. `frame_members_mean` is not used:
   `leased_seal_samples` is recorded twice per packed frame (PACK.md section
   3.1). It removes block padding: 64 B put,
   padding 94.1% → 0%, leased bytes per accepted user byte 64.00 → 3.75,
   device writes 3.90 GiB → 237.3 MiB; 1 KiB put, padding 70.7% → 0%, leased
   bytes per accepted user byte 4.00 → 1.17, device writes 3.90 GiB → 1.16 GiB.
   Latency is unchanged within noise (64 B API p50 42.45 vs 42.53 µs).
9. **Pack in open loop is exact-length frames, not frame coalescing.** Batches
   per frame from the batch histogram are off 3.36/3.58/3.36 against pack
   3.30/3.32/3.21 at 10k/50k/100k (1.00 both at c1), so pack does not increase
   batches or values per frame. It removes the block padding from the frame:
   device writes fall from 717.3 MiB to 134.4 MiB (5.3x) at 10k, 3.27 GiB to
   659.6 MiB (5.1x) at 50k and 5.88 GiB to 921.0 MiB (6.5x) at 100k; leased
   bytes per accepted user byte fall from 19.03 to 3.49 at 10k. At 10k put
   rejections change from 28 to 0; 50k and 100k still reject. Overlap is 7,023
   of 181,892 frames at 10k (3.86%).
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
- Rejections are admission refusals at the cell's single client shard
  (`client_shards: 1`, `execution.queue_capacity: 128`, field `config.rs:180`)
  with sched p50 1.0-1.4 ms; the same client-side admission is configured on
  native and distributed cells, so the counts are not engine errors. Native
  put: 10k passes 5 ms with 0 rejections; 50k
  rejects 8,492 and 100k rejects 316,238 (94,715/s realized). Native put
  capacity is 10k.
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
- In open loop pack does not change batches per frame: off 3.36/3.58/3.36
  against pack 3.30/3.32/3.21 at 10k/50k/100k (1.00 both at c1). Its effect is
  exact-length frames: device writes fall from 717.3 MiB to 134.4 MiB at 10k,
  3.27 GiB to 659.6 MiB at 50k and 5.88 GiB to 921.0 MiB at 100k; the 28
  rejections at 10k disappear, while 50k and 100k still reject. The per-frame
  member mean is not used (`leased_seal_samples` is recorded twice per packed
  frame).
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


## diag1: fixes measured on GCP, one repetition

Status: **one diagnostic window, all cells completed, one repetition, no
variability estimate.** The distributed half is
`diag1-r1/comparison.md` (25/25), regenerated from the real controller root
`~/th/fc-replay/r1/root` after the two report-path fixes (#340). The GCP export
of the same window failed on a since-fixed `prewrite` phase allowlist defect;
no case failed. The native half is the diag1 native section of
`CAMPAIGN-LOG.md` (revision `3bc94c24`, 12/12) with output in
`~/th/fc/outD1/02-fair_diag1_mem_native`. Kernel cells are
`nvmeof_floor_result.json` and `trace_result.json` in the replay root
`~/th/fc-replay/r1/root`; the poll4 trace result is at that root and the poll0
trace result is in its case archive under `~/th/fc/outR1/01-fair_diag1_mem_1`.

Setup, both halves: `z4m-highmem-16`, 16 vCPU, ~119 GiB RAM, Rocky Linux
9.8, kernel `5.14.0-687.49.1+2.1.el9_8_ciq.x86_64`, `irdma0`. Distributed is
one coordinator host plus one owner host; native is one host. Coordinator
cache is 0 B in every cell. 4 KiB namespace block. Datasets: 4,194,304 keys
(4 GiB at 1 KiB, 256 MiB at 64 B) and 524,288 keys (4 GiB at 8 KiB). Q1 and Q5
measure 200,000 operations after a 32,768-operation warmup; Q2 offers 800,000
operations/s for 10 s with 8 client shards. Q1 and Q5 use caller dispatch:
distributed runs one direct pool per shard, native runs worker pools (1 or 16).
Q2 uses 8 client shards with 8 worker pools on both halves; Q6 runs one client
shard. All numbers below are from the two comparison reports; the kernel cells
are from the raw cell results.

### Polling: interrupt completions against 4 poll queues

Six cells repeated with `poll_queues` 0 (interrupt) and 4 (IOPOLL ring and
polled write ring). Same dataset, callers, value size and 200,000 operations.

| Cell | Int. calls/s | Poll4 calls/s | Rate Δ | Int. p50 µs | Poll4 p50 µs | Int. p99 µs | Poll4 p99 µs |
|---|---:|---:|---:|---:|---:|---:|---:|
| read 1 KiB c1 | 30,742.7 | 37,667.7 | +22.5% | 29.191 | 23.120 | 34.635 | 29.475 |
| put 1 KiB c1 | 20,966.5 | 22,964.6 | +9.5% | 42.463 | 38.192 | 52.321 | 49.232 |
| get_many-32 c1 | 3,040.5 | 2,819.0 | −7.3% | 309.406 | 331.757 | 351.867 | 386.592 |
| read 1 KiB c16 | 260,025.3 | 273,170.8 | +5.1% | 52.914 | 47.465 | 106.032 | 148.722 |
| put 1 KiB c16 | 97,453.7 | 102,872.2 | +5.6% | 151.041 | 143.175 | 308.337 | 342.114 |
| get_many-32 c16 | 16,081.3 | 14,106.4 | −12.3% | 924.555 | 1,004.801 | 1,943.343 | 2,706.404 |

Polling pays at c1 (read +22.5%, put +9.5%) and lowers the read and put p50 at
both callers. It does not pay for `get_many` (rate −7.3% at c1, −12.3% at
c16) and it raises p99 at c16 on every workload. `lane_poll_unsupported_grants`
is 0 on all 12 diag-poll cells (6 poll4, 6 interrupt); the zero is meaningful for
the 6 poll4 cells, where every lane grant used an IOPOLL ring. The poll4 arm also
enables polled writes and carries the reviewed coordinator read allowance of
2,214,592,512 B against 1,140,850,688 B; the explicit cache is 0 B in both. It is
therefore not a poll-queue-only difference, and the table deltas are not
attributable to poll queues alone.

### Q2 capacity at 800,000 offered/s, 8 client shards

| Arm | Successes | Rejects | Realized/s | p50 µs | p99 µs | Response p99 µs | Mean in flight |
|---|---:|---:|---:|---:|---:|---:|---:|
| dist read 1 KiB | 2,193,244 | 5,806,756 | 219,200.3 | 56.769 | 248.116 | 8,527.409 | 15.47 |
| dist put 64 B | 887,435 | 7,112,565 | 88,639.1 | 163.675 | 370.039 | 18,487.843 | 15.80 |
| native read 1 KiB | 7,993,079 | 6,921 | 799,154.8 | 3.362 | 16.337 | 2,837.720 | 3.22 |
| native put 64 B | 7,067,211 | 932,789 | 706,595.8 | 3.733 | 138.539 | 5,007.543 | 10.50 |

Each arm offered 8,000,000 calls (800,000/s for 10 s) and the cells record 8
client shards. Distributed realizes 27.4% of offered reads and 11.1% of offered
puts; native realizes 99.9% of reads and 88.3% of puts. The distributed arms are
pinned at 15.47-15.80 of 16 calls in flight, so 219,200 reads/s and 88,639
puts/s are throughput at 16 in flight, not an engine ceiling and not a result
that transfers to higher concurrency. Native read at 3.22 in flight is
ladder-limited (6,921 rejects of 8,000,000), so 799,155/s is a lower bound and
the 3.65x read ratio is a floor. Native put at 10.50 in flight and 932,789
rejects is near its ceiling. Success-only API p50 hides the overload queueing:
distributed dispatch p50 is 5,962.7 µs (read) and 12,476.1 µs (put) and the
response p99 is 8,527.4 / 18,487.8 µs; do not read the API p50 as the latency of
an overloaded arm.

### Q5 batch 32 at c16: serial against parallel publication

| Arm | Batches/s | Keys/s | p50 µs | p99 µs | Mean in flight |
|---|---:|---:|---:|---:|---:|
| serial publication | 9,335.4 | 298,731 | 1,456.1 | 3,436.3 | 15.65 |
| parallel publication | 10,789.0 | 345,248 | 1,206.5 | 2,968.3 | 15.61 |
| native | 24,336.6 | 778,771 | 422.9 | 2,813.2 | 13.92 |

Batches/s is measured calls/s; keys/s is logical (32 keys per call, 200,000
measured calls = 6.4 M keys). These are not comparable with key-rate cells such
as read or put.

Both distributed arms use `leased_seal_mode=work_conserving` and
`publication_defer_finalize=false`; only `parallel_publication` differs. At c16
parallel publication gives +15.6% batches/s, −17.1% p50 and −13.6% p99. It does
not close the 2.26x gap to native (24,337 batches/s). That is far from campaign
B's c36 P gain of 2.07x, so the c16 publisher is not the c36 bottleneck.

### Q6 concurrent-get replay

| Backend | Total calls/s | Get p50 µs | Get p99 µs | Commit p50 µs | Commit p99 µs | Mean in flight |
|---|---:|---:|---:|---:|---:|---:|
| distributed | 56,404.6 | 32.081 | 50.899 | 406.819 | 1,699.969 | 2.10 |
| native | 185,545.3 | 2.397 | 6.884 | 285.564 | 861.785 | 0.91 |

Same replay: 12,288 commits and 2,076,672 gets, one client shard. Native is
3.29x the distributed total, down from 5.07x in option D; the measured
distributed in-flight count is 2.10 against 0.985 in option D. The get price is
still the gap: 13.4x at p50 against 1.42x for the commit.

### Matching cells, distributed against native

Only cells with the same value size, key count, callers and 200,000 measured
operations are paired. Native has no poll variants, so the interrupt arms are
the matching ones.

| Cell | Dist. calls/s | Native calls/s | Native/dist | Dist. p50 | Native p50 | Dist. p99 | Native p99 |
|---|---:|---:|---:|---:|---:|---:|---:|
| read 1 KiB c1 | 30,742.7 | 106,392.4 | 3.46x | 29.191 | 2.408 | 34.635 | 4.022 |
| read 1 KiB c16 | 260,025.3 | 784,885.2 | 3.02x | 52.914 | 3.493 | 106.032 | 12.687 |
| put 1 KiB c1 | 20,966.5 | 76,633.9 | 3.66x | 42.463 | 3.717 | 52.321 | 12.040 |
| put 1 KiB c16 | 97,453.7 | 453,360.7 | 4.65x | 151.041 | 8.037 | 308.337 | 74.445 |
| get_many-32 c1 | 3,040.5 | 10,102.3 | 3.32x | 309.406 | 78.406 | 351.867 | 94.848 |
| get_many-32 c16 | 16,081.3 | 89,081.9 | 5.54x | 924.555 | 126.837 | 1,943.343 | 333.153 |
| read 64 B c1 | 29,960.3 | 106,392.4 | 3.55x | 29.936 | 1.959 | 36.014 | 2.844 |
| put 8 KiB c1 | 14,357.4 | 46,698.4 | 3.25x | 60.530 | 7.938 | 79.321 | 22.797 |
| Q2 read | 219,200.3 | 799,154.8 | 3.65x | 56.769 | 3.362 | 248.116 | 16.337 |
| Q2 put | 88,639.1 | 706,595.8 | 7.97x | 163.675 | 3.733 | 370.039 | 138.539 |
| Q5 batch 32 c16 | 9,335.4 | 24,336.6 | 2.61x | 1,456.1 | 422.9 | 3,436.3 | 2,813.2 |
| Q6 replay | 56,404.6 | 185,545.3 | 3.29x | see Q6 | see Q6 | see Q6 | see Q6 |

Rate ratios are 2.61x-5.54x on the closed-loop cells and 3.65x / 7.97x on the
open-loop Q2 cells. The service p50 ratios are 3.95x-18.79x for the scalar,
get_many and Q2 cells, 7.63x at 8 KiB and 15.28x at 64 B. Native `IOReadBytes`
is 0 on its read cells, so both read arms are page-cache reads. Every pair has
`ack_contract=synced`; native reports `native_durability=page_cache` and the
distributed rows report a leased page-cache acknowledgement (`durability_tier`
native), so the put, batch and commit pairs match on acknowledgement.

### Kernel floors: one fio job over four io queues, 4 KiB, target page-cache hot

`nvmeof_floor` runs one fio job (numjobs 1) with `io_queues` 4,
`queue_size` 128, 30 s per point, O_DIRECT, and `--hipri` only on the polled
cells. The target file is page-cache resident. One fio job submits across the
four io queues; the rates are for that job, not SSD rates, and they do not
separate the fio thread, the host queues and the target file backend.

| Pattern | Mode | QD | IOPS | Mean µs | p50 µs | p99 µs |
|---|---|---:|---:|---:|---:|---:|
| read | interrupt | 1 | 42,028.6 | 21.416 | 21.120 | 25.984 |
| read | interrupt | 4 | 150,578.3 | 24.227 | 24.704 | 30.080 |
| read | interrupt | 16 | 150,705.9 | 103.689 | 102.912 | 112.128 |
| read | polled | 1 | 68,638.6 | 13.066 | 11.712 | 16.768 |
| read | polled | 4 | 147,578.1 | 25.442 | 25.984 | 29.056 |
| read | polled | 16 | 148,151.3 | 105.847 | 108.032 | 113.152 |
| write | interrupt | 1 | 42,955.5 | 21.286 | 21.120 | 25.472 |
| write | interrupt | 4 | 172,461.9 | 21.328 | 21.376 | 25.728 |
| write | interrupt | 16 | 498,267.6 | 30.211 | 29.824 | 36.608 |
| write | polled | 1 | 57,054.2 | 16.229 | 16.320 | 19.840 |
| write | polled | 4 | 224,439.0 | 16.421 | 16.320 | 21.120 |
| write | polled | 16 | 616,986.7 | 24.433 | 23.680 | 34.560 |

The read ceiling is about 150,000 IOPS for one fio job across four io queues
(615 MB/s at 4 KiB); interrupt and polled modes reach the same ceiling. Polling
removes the QD1 penalty only: read p50 falls from 21.120 to 11.712 µs and IOPS
rise from 42,028.6 to 68,638.6; at QD4 and QD16 the rates are unchanged. The
read QD16 p50 (102.9-108.0 µs) with flat IOPS is queueing at that ceiling.
Writes go to the target page cache, so the write rows are buffered-write floors,
not SSD floors; they rise with depth to 498,267.6-616,986.7 IOPS.

### Stage trace: host and target intervals, 4 KiB QD1, 20,000 reads

| Mode | Ops | Host interval mean / p50 / p99 µs | Target interval mean / p50 / p99 µs | Host completion | Target completion |
|---|---:|---|---|---|---|
| interrupt | 20,000 | 21.035 / 21 / 21 | 1.032 / 1 / 1 | `ksoftirqd/13` 19,613, `ksoftirqd/15` 370; qid 1 and 3 | `kworker/14:2H` 19,629, `kworker/8:1H` 371 |
| polled | 20,000 | 17.084 / 17 / 17 | 1.053 / 1 / 1 | `fio` 20,000 on CPU 8; qid 5 | `kworker/11:1H` 20,000 |

The trace timestamps are 1 µs ticks, so the quantiles carry ±1 µs resolution
and the target interval is a lower-resolution bound. The target-side interval is
1.03-1.12 µs over the three repetitions. The initiator interval is 21.0-21.5 µs
with interrupt completions in softirq and 17.0-17.1 µs with polled completions
in the fio task.
Clocks are per host; the parser never subtracts them, so the host-minus-target
relation is an inference from interval durations, not a measured wire time. The
trace arms ftrace probes on both stages, so the host interval is an upper bound
and is 5.4 µs above the 11.712 µs polled floor; use the floor for latency and
the trace for the stage split.

### What the numbers mean for the latency gap

At c1 the distributed read p50 is 29.191 µs (interrupt) and 23.120 µs
(poll4); the one-hop kernel floor is 21.120 and 11.712 µs at QD1. The kernel
path therefore explains 72% of the interrupt read call and the engine adds
8.07 µs above that floor. With poll4 the engine adds 11.41 µs above the polled
floor, and polling removes 6.07 µs of the call against 9.41 µs of the floor.
For puts the engine adds 21.34 µs above the 21.120 µs floor (interrupt) and
21.87 µs above 16.320 µs (poll4); polling removes 4.27 µs of the call against
4.80 µs of the floor. These are one-repetition points. The reduced window
repeats the polled QD1 read floor twice and gets 15.936 and 16.064 µs, so the
poll4 read residual is 7.06-7.18 µs above that floor, not 11.41 µs; polling
removes 6.07 µs of the call against 5.06-5.18 µs of the floor
(see "Kernel floors" in the reduced-window section). The native p50 is 2.408 µs
(read) and 3.717 µs (put), so the remaining gap is one kernel-mediated hop plus
8-22 µs of engine work. The
trace shows the target stage is ~1 µs, so the hop cost sits in the initiator
stack and the fabric, not in the target file backend. A 4 KiB read ceiling of
150,000 IOPS for one fio job over four queues also bounds the per-lane
throughput that the c16 cells depend on.

## Reduced next window (R1b): three repetitions

Status: **three planned independent repetitions (r0, r1, r2) per cell; each
number below is the mean of the three per-case values with the min-max range in
brackets.** A repetition is one measured case; no quantiles are pooled across
repetitions. Spread is max/min of the three case rates. Within-case population
standard deviations are not run-to-run variability and are not used here.

Sources and revisions:

| Part | Output root | Cells | Revision | comparison.csv |
|---|---|---|---|---|
| Distributed, 5 owners | `~/th/fc-archive/outR1b/01-fair_nextreduced_mem_5` | 18/18 | `3e6a0a89`, binary `82c511c4…` | from the controller export |
| Distributed, 1 owner | `~/th/fc-archive/outR1b/02-fair_nextreduced_mem_1` plus the 6 replay cases of `~/th/fc/outR1bTail2/02-fair_nextreduced_mem_1` | 36/36 | `3e6a0a89`; replay cases `bd950c58`, binary `ed966e62…`, requalified at `9bb80ba0` | regenerated, then requalified |
| Kernel cells | `~/th/fc-archive/outR1b/03-fair_nextreduced_kernel` | 12/12 | `3e6a0a89` | from the controller export |
| Native | `~/th/fc/outR1bTail/04-fair_nextreduced_mem_native` plus the 6 replay cases of `~/th/fc/outR1bTail2/04-fair_nextreduced_mem_native` | 42/42 | `bb95094d`, binary `ae355425…`; replay cases `bd950c58`, requalified at `9bb80ba0` | regenerated, then requalified |

Window 2 (1 owner) aborted on its 34th case (a replay-size defect at 4,096
repetitions) and its export failed; the native 36-cell window then stopped at
case 36, where the replay case hit the old 8,000,000-operation admission
ceiling. Both `comparison.csv` files were therefore regenerated
on the desktop with `cloud_campaign.report` from the tail2 code tree
`~/th/fc-replay/r1b/code-t2` over two assembled controller roots:
`~/th/fc-replay/r1b/root-w2` (window-2 export plus the six 6,144-repetition
distributed replay cases; 30 completed and 6 exploratory) and
`~/th/fc-replay/r1b/root-nat` (36 native cases plus the six native replay cases;
36 completed and 6 exploratory). Neither regenerated root has a `failed` row,
so no report-admission rejection is present. Case data is unchanged; only the
report step ran again. Both roots used the `bd950c58` report code, which
supersedes `bb95094d` only in the replay admission limits. The replay rows in
those two reports still carry the pre-PR #349 `exploratory` label; the offline
requalification (commit `9bb80ba0`, files `replay-requalification.json` and
`results/comparison-replay12-requalified.*` next to both tail2 outputs)
classifies all 12 replay cases as `completed` with memory `qualified` and an
empty `analysis_classifications`. The derived report holds the 12 replay rows
only; every other case in it is `not_run`, and the full window report is
unchanged. The per-case rates are identical between the two
reports, so only the classification changed. The Q6 table below uses the values
from the pre-requalification reports; the requalified reports give the same
values. Window completeness is unchanged: 6/36 and 6/42 executed. Window 2 also measured three depth-4 c1 replay cases
at 4,096 repetitions; those are superseded by the 6,144-repetition cases and
are not used. Kernel cells r1 and r2 are from window 3; r0 is the diag1 cell
reported above. The kernel r0 rows are from the diag1 window (revision
`99345407`, package binary `f1b23d32…`); the kernel r1/r2 rows are from window 3
at `3e6a0a89`.

Setup, both backends: `z4m-highmem-16`, 16 vCPU, `MemTotal` 125,178,604 kB,
Rocky Linux 9.8, kernel `5.14.0-687.49.1+2.1.el9_8_ciq.x86_64`, `irdma0`
0.0.129-hvl, 4 KiB namespace block, coordinator cache 0 B. 5 owners = 6 hosts,
1 owner = 2 hosts, native = 1 host. Dataset 4,194,304 keys (4 GiB at 1 KiB).
Q1 measures 1,000,000 operations after 262,144 warmup operations; Q5 measures
31,250 batches of 32 (1,000,000 keys) after 8,192 warmup batches. Q2 offers
4,000,000 or 8,000,000 arrivals in the 10 s window, with 16 callers in 8 shards
(the job's `measurement_operations` of 5,000,000 or 10,000,000 includes the
1,500,000 or 3,000,000 warmup calls). Q6 replays 6,144 repetitions
(18,432 commits and 3,115,008 gets). Polling arms use `live_poll_queues` only;
`live_polled_writes` is false in every arm of this window, unlike diag1. Pairs
are matched on `fair_label`, value size, key count, callers, shards and measured
operations. Each native twin names its distributed source in `fair_twin_source`:
the serial write arm, the interrupt read, the spin control and the interrupt
`get_many`. Revision per row: every distributed non-replay row is `3e6a0a89`,
every native non-replay row is `bb95094d`, every replay row is `bd950c58`, and
the kernel r0 rows are `99345407` (see above). Each distributed/native pair
therefore spans two packages (`3e6a0a89` and `bb95094d`); the Q6 pair uses
`bd950c58` on both sides. Pairs are matched on job identity, not on one binary.

### Polling arms against interrupt controls, one owner

| Cell | Arm | Calls/s mean [min, max] | p50 µs | p99 µs | p999 µs |
|---|---|---:|---:|---:|---:|
| read 1 KiB c1 | interrupt | 30,544.0 [30,356.2, 30,648.0] | 29.429 | 35.147 | 57.302 |
| read 1 KiB c1 | `live_poll_queues` 2 | 38,469.5 [37,914.9, 38,773.5] | 22.617 | 27.884 | 83.676 |
| read 1 KiB c1 | native | 103,368.3 [101,682.6, 104,882.5] | 2.261 | 3.305 | 7.960 |
| get_many-32, 64 B, c1 | interrupt | 3,258.7 [3,233.2, 3,300.3] | 291.510 | 317.034 | 345.403 |
| get_many-32, 64 B, c1 | `live_poll_queues` 4 | 3,107.5 [3,049.5, 3,138.7] | 302.754 | 354.150 | 367.241 |
| get_many-32, 64 B, c1 | native | 13,620.5 [13,376.2, 13,914.3] | 55.336 | 67.558 | 74.142 |

Read polling gives +25.9% calls/s, −23.2% p50, −20.7% p99 and +46.0% p999.
`get_many` polling gives −4.6% calls/s, +3.9% p50 and +11.7% p99; its control
and arm ranges do not overlap on rate (3,233.2-3,300.3 against
3,049.5-3,138.7) or p50 (287.204-294.093 against 298.738-308.299). The native
twin has no poll arm, so the interrupt arm is its pair. `lane_poll_unsupported_grants`
is 0 on all 34 window-2 archives, including the six poll4 and six interrupt
control cells of these two pairs. `get_many` measures 31,250 calls of 32 keys
(1,000,000 keys); every other c1 cell measures 1,000,000 operations. This
window has no polled-put pair and no c16 poll pair; diag1 holds those.

### Parallel publication against serial publication, c36, 5 owners

| Arm | Calls/s mean [min, max] | p50 µs | p99 µs | p999 µs | Mean in flight |
|---|---:|---:|---:|---:|---:|
| serial publication | 118,316.4 [111,947.2, 122,330.3] | 198.584 | 983.289 | 1,632.498 | 35.26 |
| parallel publication | 188,100.0 [179,388.3, 192,911.7] | 169.399 | 476.049 | 1,090.409 | 34.75 |
| native | 453,991.1 [453,463.7, 454,411.5] | 49.876 | 264.399 | 1,630.336 | 26.39 |

Only `parallel_publication` and `publication_defer_finalize` differ: serial runs
false/false, the P arm true/true, both at `leased_seal_mode=work_conserving`.
The P arm gives +59.0% calls/s, −14.7% p50, −51.6% p99 and −33.2% p999. It
remains 2.41x below native at c36 with 5 owners. Serial has the widest per-rep
spread here (111,947.2-122,330.3 calls/s, 9.3%); the P case spread is 7.5%, and
the ranges do not overlap. A loop over all 18 window-1 case configs and all
distributed window-2 configs returns exactly one tuple under
`backend.options.external_remote_config` per arm: serial (False, False), the P
arm (True, True), and every other Q1, Q2 and Q5 cell (poll and spin included)
(False, False); `normalized-config.json` agrees in the two 5-owner pub cases.
The six Q6 replay cases and all 42 native cases have no
`external_remote_config` (Q6 uses the leased extent path), so the publication
arm does not apply to them. The receipt's `backend.configuration.client` view
omits the key; the case config is the evidence. The engine default is true
(`default_parallel_publication`, `remote_db.rs:644` at `3e6a0a89`), so the
explicit False in the control is what makes this an A/B.

### Hand-off spin against the interrupt control, put c16, one owner

| Arm | Calls/s mean [min, max] | p50 µs | p99 µs | Mean in flight |
|---|---:|---:|---:|---:|
| control (`live_poll_queues` 0) | 95,404.0 [94,653.4, 96,468.9] | 151.785 | 400.063 | 15.55 |
| `inbox_spin_us` 20, `ack_spin_us` 0 | 95,893.8 [94,167.9, 97,331.7] | 151.181 | 401.247 | 15.55 |
| native | 484,068.3 [481,447.8, 488,512.9] | 8.464 | 71.692 | 7.28 |

The spin arm changes nothing: +0.5% calls/s, −0.4% p50, +0.3% p99. Both arms
spread 1.9-3.4%, so the difference is smaller than the spread and is not an
effect. Both arms are at 15.55 of 16 calls in flight. CPU per operation is 35.10
against 35.14 µs (client plus owner cgroup CPU over the measured interval,
divided by 1,000,000 operations), so the spin also costs nothing here; the
desktop +44% throughput and +55% CPU did not reproduce (`SPIN-AB.md`).

### Q2 capacity with 8 client shards, 400,000 and 800,000 offered/s

10 s per case, 16 callers in 8 shards, success-population quantiles; rejects
stay in the offered denominator. Rejects and response p99 are means of the
three cases.

| Cell | Offered/s | Rejects | Realized/s mean [min, max] | Mean in flight | p50 µs | p99 µs | Response p99 µs |
|---|---:|---:|---:|---:|---:|---:|---:|
| read 1 KiB, 1 owner | 400,000 | 1,513,319 | 248,545.0 [247,192.8, 249,638.2] | 15.28 | 54.124 | 163.359 | 6,426,867 |
| read 1 KiB, 1 owner | 800,000 | 5,666,218 | 233,247.9 [232,548.9, 234,391.6] | 15.43 | 54.692 | 220.455 | 7,639,927 |
| read 1 KiB, 5 owners | 400,000 | 1,063,267 | 293,534.5 [292,107.8, 294,370.6] | 15.20 | 46.344 | 117.042 | 5,565,125 |
| read 1 KiB, 5 owners | 800,000 | 5,159,696 | 283,882.3 [282,582.4, 284,847.0] | 15.35 | 46.599 | 146.360 | 6,688,863 |
| put-new 64 B, 5 owners | 400,000 | 2,846,908 | 115,201.8 [114,928.1, 115,705.7] | 15.71 | 125.622 | 293.542 | 14,231,580 |
| put-new 64 B, 5 owners | 800,000 | 6,957,026 | 104,194.9 [101,200.8, 106,339.5] | 15.76 | 136.367 | 360.447 | 20,590,562 |
| read 1 KiB, native | 400,000 | 902 | 399,851.6 [399,809.9, 399,893.7] | 1.63 | 3.420 | 16.736 | 1,996,809 |
| read 1 KiB, native | 800,000 | 5,311 | 799,312.4 [799,080.7, 799,759.3] | 3.18 | 3.285 | 16.158 | 2,323,819 |
| put-new 64 B, native | 400,000 | 193,157 | 380,634.3 [380,383.6, 381,058.2] | 4.05 | 3.576 | 85.835 | 6,833,721 |
| put-new 64 B, native | 800,000 | 979,297 | 701,938.8 [697,363.7, 707,158.2] | 10.74 | 3.784 | 142.449 | 5,237,830 |

Every distributed arm sits at 15.20-15.76 of 16 calls in flight with 8 client
shards. The six distributed rates are therefore throughput at 16 in flight, not
an engine ceiling: the offered rate rises by 2x and the realized read rate
falls 6.1% at 1 owner and 3.3% at 5 owners, and the put rate falls 9.6%. Native
read at 1.63-3.18 in flight keeps up with the offered rate (99.9% success) and
is ladder-limited, not engine-limited; native put at 800,000 offered rejects
12.2% at 10.74 in flight and is near its own ceiling. 5 owners give +18.1%
(400,000) and +21.7% (800,000) on read. Native/distributed ratios are 1.61x and 3.43x on read at 1 owner, 1.36x
and 2.82x at 5 owners, and 3.30x and 6.74x on put at 5 owners. Success-only API
p50 hides the overload queueing: distributed dispatch p50 is 4,272.5-5,624.0 µs
on read and 9,602.6-10,702.6 µs on put, and the response p99 is
5,565-20,591 µs.

### Q5 put_batch 32, one owner

| Cell | Batches/s mean [min, max] | Keys/s | p50 µs | p99 µs | Mean in flight |
|---|---:|---:|---:|---:|---:|
| distributed c1 | 5,065.4 [4,921.5, 5,246.7] | 162,093 | 136.031 | 336.494 | 0.78 |
| native c1 | 8,822.7 [8,806.9, 8,852.8] | 282,327 | 46.088 | 126.920 | 0.47 |
| distributed c16 | 11,042.3 [10,968.4, 11,149.0] | 353,353 | 1,267.526 | 2,595.440 | 15.59 |
| native c16 | 31,066.9 [30,780.9, 31,260.2] | 994,142 | 375.864 | 980.288 | 12.81 |

Batches/s is measured calls/s; keys/s is logical (32 keys per call). Native is
1.74x at c1 and 2.81x at c16. The distributed c16 cell is at 15.59 of 16 calls
in flight, so 11,042.3 batches/s is a 16-in-flight number. The c1 distributed
spread is 6.6%, larger than at c16 (1.6%).

### Q6 Sui mainnet replay, depth 4, 6,144 repetitions

Hash-pinned mainnet fixture, one client shard, 18,432 commits and 3,115,008
gets per case. After the PR #349 requalification (commit `9bb80ba0`) every row
is `completed` with replay memory `qualified`; `analysis_classifications` is
empty. This is checked in `results/comparison-replay12-requalified.json` (six
replay rows per window; the other cases are `not_run` there). Measured peaks (`replay_memory.peak_bytes`) are
8,900,612,096-8,905,457,664 B distributed against the per-shape
`qualified_peak_bytes` of 8,959,832,064 B, and 10,268,520,448-10,560,966,656 B
native against 10,560,966,656 B.

| Cell | Total calls/s mean [min, max] | s | Get p50 µs | Get p99 µs | Commit p50 µs | Commit p99 µs | Mean in flight |
|---|---:|---:|---:|---:|---:|---:|---:|
| c1 distributed | 28,530.6 [28,320.1, 28,679.2] | 109.83 | 28.006 | 36.078 | 415.976 | 1,777.227 | 0.992 |
| c1 native | 137,537.2 [135,476.0, 139,161.7] | 22.79 | 2.268 | 5.826 | 273.040 | 924.604 | 0.633 |
| c8 distributed | 139,731.8 [139,452.8, 140,049.7] | 22.42 | 34.045 | 867.193 | 493.378 | 2,350.092 | 7.865 |
| c8 native | 271,219.6 [270,146.8, 271,881.6] | 11.55 | 2.792 | 6.703 | 299.644 | 1,371.846 | 1.587 |

Native/distributed is 4.82x at c1 and 1.94x at c8. The distributed c1-to-c8
scaling is 4.90x; native is 1.97x. The distributed get price rises from 28.006
to 34.045 µs p50 while its p99 rises from 36.078 to 867.193 µs, so the c8 gain
is bought with a long tail at 7.865 of 8 calls in flight. No depth-1 (`k1`)
cell exists in this window; only depth 4 was emitted. The replay cells use the
6,144-repetition sizing (`bd950c58`) because 4,096 repetitions finish inside the
client's minimum measurement window at c8. These rows are measured/qualified,
not exploratory (see the provenance paragraph); the rows of the older windows
stay exploratory until the same offline step is run for them. The distributed gate is 10 s and the
native gate is 2 s (`replay_gate_deviation`); measured durations are 11.55-109.83 s,
so neither gate truncates a row.

### Kernel floors, 4 KiB fio, one job over four io queues, target page-cache hot

`nvmeof_floor`, 30 s per point, `io_queues` 4, `queue_size` 128, O_DIRECT.
r0 is the diag1 cell (revision `99345407`, package binary `f1b23d32…`); r1 and
r2 are window 3 (`3e6a0a89`). IOPS and p50 per queue depth.

| Pattern | Mode | QD | IOPS r0 / r1 / r2 | p50 µs r0 / r1 / r2 |
|---|---|---:|---|---|
| read | interrupt | 1 | 42,028.6 / 42,526.3 / 42,642.9 | 21.120 / 21.120 / 21.120 |
| read | interrupt | 4 | 150,578.3 / 154,026.5 / 154,714.8 | 24.704 / 23.680 / 23.680 |
| read | interrupt | 16 | 150,705.9 / 152,159.2 / 149,242.4 | 102.912 / 102.912 / 104.960 |
| read | polled | 1 | 68,638.6 / 57,649.3 / 57,706.0 | 11.712 / 15.936 / 16.064 |
| read | polled | 4 | 147,578.1 / 147,436.1 / 146,862.9 | 25.984 / 25.984 / 25.984 |
| read | polled | 16 | 148,151.3 / 148,497.4 / 152,559.4 | 108.032 / 107.008 / 102.912 |
| write | interrupt | 1 | 42,955.5 / 42,290.4 / 42,350.0 | 21.120 / 21.632 / 21.376 |
| write | interrupt | 4 | 172,461.9 / 172,704.8 / 170,863.6 | 21.376 / 21.632 / 21.632 |
| write | interrupt | 16 | 498,267.6 / 498,279.0 / 501,345.5 | 29.824 / 29.824 / 29.824 |
| write | polled | 1 | 57,054.2 / 58,826.1 / 58,669.2 | 16.320 / 15.680 / 15.680 |
| write | polled | 4 | 224,439.0 / 223,997.1 / 225,589.3 | 16.320 / 16.512 / 16.192 |
| write | polled | 16 | 616,986.7 / 596,344.0 / 594,174.1 | 23.680 / 24.704 / 24.704 |

The read ceiling is 146,863-154,715 IOPS at QD4 and QD16 in all six cells, so
the 4 KiB read ceiling of one fio job over four queues is stable at about
150,000 IOPS. Writes are buffered target-page-cache writes. The one unstable
point is the polled QD1 read floor: r0 is 68,638.6 IOPS at 11.712 µs, but r1
and r2 are 57,649.3 and 57,706.0 at 15.936 and 16.064 µs. The r0-to-r1
difference (19.1% in IOPS, 4.2-4.4 µs in p50) is larger than the r1-to-r2
spread (0.1%) and larger than the interrupt-to-polled gain at QD1 that r1 and
r2 support (+35.3-35.6% against +63.3% at r0). Use the r1/r2 pair for the
polled QD1 floor. Every other floor point agrees within 3.0%. r0 comes from a
different package revision (`99345407` against `3e6a0a89`), so a revision
difference is a candidate cause of the outlier and the point is not treated as
run-to-run noise.

### Stage trace, 4 KiB QD1, 20,000 reads

r0 is the diag1 cell (`99345407`); r1 and r2 are window 3 (`3e6a0a89`).

| Mode | Rep | Host interval mean / p50 / p99 µs | Target interval mean / p50 / p99 µs | Host completion | Target completion |
|---|---|---|---|---|---|
| interrupt | r0 | 21.035 / 21 / 21 | 1.032 / 1 / 1 | `ksoftirqd/13` 19,613, `ksoftirqd/15` 370; qid 1 and 3 | `kworker/14:2H` 19,629, `kworker/8:1H` 371 |
| interrupt | r1 | 21.525 / 21 / 25 | 1.123 / 1 / 2 | `ksoftirqd/8` 15,746, `ksoftirqd/15` 4,240, `irq/98-irdma-00` 10 | `kworker/9:1H` 15,756, `kworker/8:1H` 4,244 |
| interrupt | r2 | 21.316 / 21 / 26 | 1.080 / 1 / 2 | `ksoftirqd/8` 19,978, `irq/98-irdma-00` 22 | `kworker/9:1H` 20,000 |
| polled | r0 | 17.084 / 17 / 17 | 1.053 / 1 / 1 | `fio` 20,000 on CPU 8; qid 5 | `kworker/11:1H` 20,000 |
| polled | r1 | 17.041 / 17 / 19 | 1.092 / 1 / 2 | `fio` 20,000; qid 5 | `kworker/10:1H` 20,000 |
| polled | r2 | 17.045 / 17 / 20 | 1.073 / 1 / 2 | `fio` 20,000; qid 7 | `kworker/12:1H` 20,000 |

The three repetitions agree: interrupt completions run in softirq at
21.0-21.5 µs, polled completions run in the fio task at 17.0 µs, and the target
stage is 1.03-1.12 µs in every cell. Trace timestamps are 1 µs ticks, so the
quantiles carry ±1 µs resolution and the target interval is a low-resolution
bound. Clocks are per host; the parser never subtracts them.

### What this window changes

1. Polling is worth taking for scalar reads (+25.9% at c1, all three
   repetitions) and is not worth taking for `get_many` (−4.6% at c1, p99 and
   p999 worse). diag1 also found `get_many` polling negative at c16 (−12.3%).
   The measured result therefore favours interrupt for `get_many` at both
   measured caller counts; this window does not test it as a general default.
2. The P arm is real at c36 with 5 owners: +59.0% calls/s and −51.6% p99. The
   gain is larger than the diag1 c16 gain (+15.6%) and smaller than campaign B's
   2.07x at c36, which ran a different dataset and memory regime.
3. The `inbox_spin_us` 20 arm (`ack_spin_us` 0) gives no measurable change in
   rate, latency or CPU/op; do not enable it.
4. 5 owners do not raise the realized rate: the Q2 arms stay at 15.20-15.76 of
   16 calls in flight and the realized rate falls when the offered rate
   doubles.
5. Q6 depth 4 scales 4.90x from c1 to c8 on distributed and 1.94x on native, but
   the distributed get p99 rises from 36.078 to 867.193 µs.

Cells whose spread is larger than the difference they are meant to show: the
spin pair (+0.5% against 1.9-3.4% per-arm spread) and the diag1 r0 polled QD1
read floor against r1/r2 (19.1%). Two points are loose but their effects
survive: the serial P arm (9.3% spread against a 59.0% effect) and the
distributed Q5 c1 point (6.6% spread; it is not used for a pair difference).
The remaining differences exceed their per-arm spreads and their min-max
ranges do not overlap.

## Parallel regime: load curves, fill, reopen and Sui replay

Status: **complete; four windows measured, 20 cases, 69 paper rows and 12 replay
cells.** Window R (rehearsal, 2 hosts) proved the lifecycle and the digest.
Window 1 (coordinator + 5 owners, 6 x `z4m-highmem-16`) ran 23 paper rows and 4
Sui replay cells. Window 3 (one `z4m-highmem-48`) ran 23 paper rows. Window 2
(one `z4m-highmem-16`) ran 23 paper rows and 8 Sui replay cells. No case failed;
every window reports `complete: true`, `failed_cases: []`, `cleanup_verified:
true` and an empty lease registry. Kernel patterns are 0 on every host except
W1 host 5, which carries the documented commissioning residual (`io_error` 2,
loopback namespace connected and removed at 03:05:25, no measured namespace,
`CAMPAIGN-LOG.md` "Parallel campaign: W1 6/6, W3 launched").

| Window | Unit | Fleet | Hosts | Cells | Spend USD | Output |
|---|---|---|---:|---:|---:|---|
| R rehearsal | `fair-par-rehearsal` | `bench-4d5fd89e0860495a` | 2 | 2 | 1.561 | `th/fc/out-parallel2/01-fair_parallel_rehearsal` |
| 1 distributed 1+5 | `fair-par-w1` | `bench-362d805279bf4f1e` | 6 | 6 | 48.480 | `th/fc/out-parallel2/02-fair_parallel_dist` |
| 3 native -48 | `fair-par-w3` | `bench-fb83ae7c09864c4d` | 1 | 2 | 13.566 | `th/fc/out-parallel2/03-fair_parallel_native48` |
| 2 native -16 | `fair-par-w2` | `bench-8c06f4eee8294781` | 1 | 10 | 6.010 | `th/fc/out-parallel2/04-fair_parallel_native` |
| total | | | | 20 | **69.617** | campaign total USD 326.96 of the 400 cap |

Sources for every row: `comparison-requalified.json` (and `.md`) next to each
window output, written by `paper_campaign.report` (`cloud_campaign.py:6376`,
`requires_paper_client` at `:90`) on the desktop from the read-only archives,
code commit `9bb80ba0`. The report columns are the plan's H8 columns
(`paper_campaign.py:1482`). Binary sha256 `24c5c12b…`, image receipt
`9364e231…` (generation 1797213554589511), campaign tree `072cd33e`.

### Summary

Every row measures 60 s, closed loop, one call in flight per caller, `get`
reads at θ 0, and puts with `--overwrite-ratio 1.0` (existing keys are
overwritten, so the dataset does not grow). Labels are the highest measured
caller count of that workload. `per USD-h` is `ops/s x 3600 / (hosts x rate)`
with USD 3.287109973 per -16 host-hour and USD 9.861329919 per -48 (3x, the
table's rule; window 3 spent at this rate, `spend-window.py` reads the machine
type).

| Point | dist 1+5 ops/s | native -16 ops/s | native -48 ops/s | dist/-16 | dist per USD-h / -16 | dist/-48 | dist per USD-h / -48 |
|---|---:|---:|---:|---:|---:|---:|---:|
| 1 KiB read c256 | 35,369 | 986,371 | 4,349,535 | 0.036 | 0.006 | 0.008 | 0.004 |
| 1 KiB read c64 | 61,866 | 776,108 | 3,434,613 | 0.080 | 0.013 | 0.018 | 0.009 |
| 1 KiB overwrite c64 | 237,461 | 419,440 | 600,375 | 0.566 | 0.094 | 0.396 | 0.198 |
| 1 KiB mix50 c64 | 80,536 | 764,862 | 1,161,651 | 0.105 | 0.018 | 0.069 | 0.035 |
| 64 KiB read c64 | 175,341 | 127,279 | 753,187 | **1.378** | 0.230 | 0.233 | 0.116 |
| 64 KiB overwrite c64 | 57,027 | 21,010 | 20,431 | **2.714** | 0.452 | **2.791** | **1.396** |
| 64 KiB mix50 c16 | 72,023 | 34,935 | 36,004 | **2.062** | 0.344 | **2.000** | 1.000 |

Reading:
1. **Per host and per dollar the distributed cluster never beat one -16 host.**
   The best point is 64 KiB overwrite at c64: 0.452x per host and the same
   0.452x per dollar, because the six fleet hosts cost six times one host. The
   worst is 1 KiB read c256: 0.006x.
2. **Per operation the fleet beat one -16 host at five 64 KiB points** (read
   c1/c16/c64, overwrite c64, mix50 c16) and lost every 1 KiB point and 64 KiB
   read at c256. All wins are outside one host's page cache (data 359.8 GB
   against a 112 GiB cap) or outside one host's write path.
3. **Against the -48 scale-up the fleet wins only per dollar at 64 KiB.** The
   -48 has 350 GiB of page cache against 347-359 GB of data (0.92-0.95) and
   wins the fleet at every per-host point and at 17 of 19 per-operation points.
   Two exceptions:
   64 KiB overwrite c64 (fleet 2.79x, 1.40x per dollar) and 64 KiB mix50 c16
   (fleet 2.00x, per dollar 1.000x). Both are single-SSD write ceilings on the
   -48, not CPU ceilings: its 64 KiB mix50 p99 is 23,239 µs against the
   fleet's 609 µs, and its 64 KiB overwrite p99 is 69,359 against 2,516.

### Method and setup

- Client: `runtime/bin/paper-benchmark`, one process per workload, `--reuse`
  after one fill per (backend, value size), 30 s gap, 12 fill threads,
  `--snapshot-written-bytes` 137438953472, no cooldown.
- Memory: page-cache caps `host_setup`: native -16 and coordinator 120,259,084,288 B
  (112 GiB), each owner 85,899,345,920 B (80 GiB), -48 `twin_page_cache_bytes`
  375,809,638,400 (350 GiB of cache inside a 354 GiB cgroup, `fleet_memory_mib`
  362,496). Owner `MemTotal`
  128,182,890,496 B (119.4 GiB); each owner reports `Cached` 85,493,956,608 B
  (79.6 GiB of its 80 GiB cap), `rss_anon` 14,626,816 B and peak
  88,003,612,672 B at reopen. Dirty limits stay at the fair default
  (2 GiB / 512 MiB).
- Queue geometry: `read_lanes` 8, `io_queues` 4, `queue_size` 32,
  `max_inflight_requests` 32, `inline_reads` true, `transport` `rdma`,
  `polling` `adaptive` (`read-evidence.json` `effective_configuration`). The
  plan's E2b geometry is therefore already in every distributed cell; these
  cells do not A/B it.
- Datasets are the plan's memory-scaled replica, not 1 TB:

| Backend | Size | Entries (fill-rate) | Value bytes | Fill seconds | Fill entries/s | Fill client CPU |
|---|---:|---:|---:|---:|---:|---:|
| dist 1+5 | 1 KiB | 340,909,080 | 349.1 GB | 2,428.33 | 140,388 | 0.53 |
| native -16 | 1 KiB | 338,875,916 | 347.0 GB | 450.36 | 752,465 | 0.58 |
| native -48 | 1 KiB | 339,092,112 | 347.2 GB | 450.43 | 752,819 | 0.19 |
| dist 1+5 | 64 KiB | 5,490,480 | 359.8 GB | 105.14 | 52,220 | 0.46 |
| native -16 | 64 KiB | 5,480,982 | 359.2 GB | 280.19 | 19,562 | 0.21 |
| native -48 | 64 KiB | 5,474,383 | 358.8 GB | 280.23 | 19,535 | 0.08 |

Fill rates are `writes / elapsed_seconds` from `fill-rate.jsonl`; the client's
stamped rate is 0.2-6.4% higher because it excludes the tail. Data against the
one index-host cache: 2.90 (1 KiB) and 2.99 (64 KiB) on distributed and -16,
0.92 and 0.95 on -48. Data against the aggregate owner page cache
(5 x 80 GiB = 429.5 GB): 0.81 and 0.84, so the distributed caches can hold the
dataset and the -16 cache cannot.

Deviations from the paper: 16 or 48 vCPU, not 48 threads; 60 s rows, not 10 min;
349-360 GB of data against 1 TB (2.8-2.9x less, at the plan's 3.0 data:RAM
target); one read mode (`get`, θ 0) instead of the paper's get/exists/lt
matrix; no cooldown; θ 2, exists and lt are not in this window.

### Fill and reopen

Distributed 1 KiB fill is 5.36x slower than one native host (140,388 against
752,465 entries/s) and its client uses 8.4 of 16 vCPU. Distributed 64 KiB fill
is 2.67x faster (52,220 against 19,562) because five owner write paths serve
it. The -48 fill equals the -16 fill at both sizes (0.05% and 0.14% apart), so
the 3x cores do not change a fill that is paced by the write client.

Every row records its own reopen. The read range covers every read row of that
cell including the c16/c64 repetitions; the mix50 and write columns list the
rows in caller order.

| Backend | Size | Read rows s | mix50 c1 / c16 / c64 s | write c1 / c16 / c64 s | Case mean / max s |
|---|---:|---|---|---|---|
| dist 1+5 | 1 KiB | 1.12-1.16 | 1.14 / 1.99 / 11.78 | 20.62 / 25.77 / 65.42 | 1.08 / 65.42 |
| native -16 | 1 KiB | 61.45-71.00 | 73.93 / 71.10 / 83.98 | 103.77 / 131.26 / 162.00 | 66.85 / 162.00 |
| native -48 | 1 KiB | 65.96-69.12 | 69.72 / 69.19 / 92.29 | 139.46 / 145.56 / 168.91 | 66.14 / 168.91 |
| dist 1+5 | 64 KiB | 2.19-2.24 | 2.22 / 6.99 / - | 1.43 / - / 10.26 | 2.15 / 10.26 |
| native -16 | 64 KiB | 33.18-39.25 | 36.77 / 44.91 / - | 67.98 / - / 83.49 | 39.40 / 83.49 |
| native -48 | 64 KiB | 26.58-27.04 | 27.04 / 33.91 / - | 49.46 / - / 58.17 | 26.82 / 58.17 |

The 200 s reopen bound held on all 69 rows; the largest is 168.91 s. The
distributed reopen is 53-62x cheaper at 1 KiB (66.85 s against 1.08 s case mean;
61.45 against 1.15 on the first read) and 12-18x cheaper at 64 KiB (39.40
against 2.15; 26.82 against 2.19) because
the client's open returns before the index and WAL tail are walked
[INFERENCE]; the work then lands in the measured phase, and the first read
p50s (176 µs at c1 against 163 µs at c4; 690 µs at c64) do not show a large
warm-up step. The native reopen is index-bound: 13.6 GB of index costs 61-71 s
on the -16 and 66-70 s on the -48, and each write phase adds a WAL tail
(1 KiB: +42 to +101 s).

### Load curves

Two rows per backend block are read-only repetitions (`-r2`, `-r3`) at the
pre-declared crossover shapes; they are separate rows, never pooled. p50, p99
and p999 are the client's own exact nearest-rank values, in microseconds.
`es` is `ops/s x mean DB-call latency / callers`. `cpu` is the client host's
process utilisation of its vCPU count during the measured window (16 vCPU on
both -16 roles, 48 on the -48).

#### 1 KiB, throughput per host and per USD-hour

| workload | c | dist ops/s | dist per host | dist per USD-h | native -16 ops/s | -16 per USD-h | native -48 ops/s | -48 per USD-h |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| read-c1 | 1 | 4,697 | 783 | 857,335 | 15,104 | 16,541,910 | 72,839 | 26,590,772 |
| read-c4 | 4 | 23,613 | 3,935 | 4,310,056 | 62,439 | 68,382,266 | 274,204 | 100,101,608 |
| read-c16 | 16 | 60,658 | 10,110 | 11,071,888 | 241,185 | 264,142,448 | 1,020,089 | 372,396,159 |
| read-c16-r2 | 16 | 57,766 | 9,628 | 10,544,032 | 238,498 | 261,200,227 | 1,000,325 | 365,180,833 |
| read-c16-r3 | 16 | 60,323 | 10,054 | 11,010,762 | 226,969 | 248,573,835 | 1,015,259 | 370,632,965 |
| read-c64 | 64 | 61,866 | 10,311 | 11,292,400 | 776,108 | 849,983,332 | 3,434,613 | 1,253,847,792 |
| read-c64-r2 | 64 | 58,360 | 9,727 | 10,652,549 | 720,266 | 788,826,325 | 3,422,180 | 1,249,308,834 |
| read-c64-r3 | 64 | 61,290 | 10,215 | 11,187,389 | 746,591 | 817,656,595 | 3,394,977 | 1,239,378,117 |
| read-c256 | 256 | 35,369 | 5,895 | 6,455,869 | 986,371 | 1,080,261,092 | 4,349,535 | 1,587,851,213 |
| mix50-c1 | 1 | 6,396 | 1,066 | 1,167,478 | 26,771 | 29,319,714 | 103,905 | 37,931,768 |
| mix50-c16 | 16 | 83,389 | 13,898 | 15,221,137 | 390,047 | 427,174,435 | 964,904 | 352,249,930 |
| mix50-c64 | 64 | 80,536 | 13,423 | 14,700,239 | 764,862 | 837,666,497 | 1,161,651 | 424,074,879 |
| write-c1 | 1 | 21,701 | 3,617 | 3,961,078 | 204,556 | 224,026,937 | 162,029 | 59,150,523 |
| write-c16 | 16 | 186,029 | 31,005 | 33,956,153 | 670,930 | 734,793,638 | 710,812 | 259,490,862 |
| write-c64 | 64 | 237,461 | 39,577 | 43,344,104 | 419,440 | 459,365,362 | 600,375 | 219,174,246 |

#### 1 KiB, latency, engine share and client CPU

| workload | c | dist p50 | p99 | p999 | es | cpu | -16 p50 | p99 | p999 | es | cpu | -48 p50 | p99 | p999 | es | cpu |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| read-c1 | 1 | 176 | 645 | 874 | 0.99 | 0.03 | 76 | 96 | 1010 | 0.99 | 0.01 | 4 | 88 | 93 | 0.95 | 0.01 |
| read-c4 | 4 | 163 | 282 | 372 | 0.99 | 0.11 | 77 | 95 | 604 | 0.99 | 0.03 | 5 | 88 | 96 | 0.94 | 0.03 |
| read-c16 | 16 | 264 | 623 | 771 | 0.99 | 0.39 | 78 | 117 | 257 | 0.99 | 0.12 | 5 | 90 | 105 | 0.93 | 0.13 |
| read-c16-r2 | 16 | 278 | 654 | 812 | 0.99 | 0.38 | 78 | 135 | 398 | 0.99 | 0.12 | 5 | 89 | 106 | 0.93 | 0.13 |
| read-c16-r3 | 16 | 265 | 630 | 779 | 0.99 | 0.39 | 78 | 171 | 745 | 0.99 | 0.15 | 5 | 89 | 104 | 0.93 | 0.13 |
| read-c64 | 64 | 690 | 4771 | 7166 | 1.00 | 0.42 | 85 | 246 | 1399 | 0.98 | 0.52 | 6 | 99 | 144 | 0.91 | 0.58 |
| read-c64-r2 | 64 | 727 | 5121 | 7706 | 1.00 | 0.41 | 87 | 341 | 1352 | 0.99 | 0.55 | 6 | 99 | 144 | 0.91 | 0.61 |
| read-c64-r3 | 64 | 694 | 4849 | 7337 | 1.00 | 0.41 | 87 | 336 | 1444 | 0.99 | 0.54 | 7 | 99 | 149 | 0.91 | 0.57 |
| read-c256 | 256 | 5409 | 31055 | 45735 | 1.00 | 0.53 | 221 | 869 | 5062 | 0.99 | 0.80 | 8 | 1029 | 2470 | 0.96 | 0.91 |
| mix50-c1 | 1 | 56 | 649 | 858 | 0.99 | 0.07 | 4 | 176 | 782 | 0.98 | 0.02 | 4 | 85 | 93 | 0.90 | 0.01 |
| mix50-c16 | 16 | 136 | 578 | 1026 | 0.99 | 0.50 | 7 | 135 | 423 | 0.97 | 0.26 | 6 | 97 | 193 | 0.90 | 0.18 |
| mix50-c64 | 64 | 303 | 5130 | 8417 | 1.00 | 0.48 | 80 | 342 | 1651 | 0.98 | 0.58 | 9 | 144 | 617 | 0.97 | 0.27 |
| write-c1 | 1 | 43 | 57 | 164 | 0.97 | 0.17 | 3 | 11 | 17 | 0.81 | 0.10 | 4 | 12 | 18 | 0.81 | 0.04 |
| write-c16 | 16 | 76 | 176 | 254 | 0.97 | 0.38 | 12 | 120 | 781 | 0.93 | 0.54 | 13 | 50 | 291 | 0.92 | 0.22 |
| write-c64 | 64 | 248 | 597 | 898 | 0.99 | 0.43 | 88 | 1101 | 2543 | 0.99 | 0.39 | 63 | 672 | 2666 | 0.98 | 0.37 |

#### 64 KiB, throughput per host and per USD-hour

| workload | c | dist ops/s | dist per host | dist per USD-h | native -16 ops/s | -16 per USD-h | native -48 ops/s | -48 per USD-h |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| read-c1 | 1 | 11,598 | 1,933 | 2,117,023 | 9,969 | 10,917,573 | 22,639 | 8,264,680 |
| read-c16 | 16 | 151,714 | 25,286 | 27,692,590 | 118,598 | 129,887,270 | 352,908 | 128,833,389 |
| read-c64 | 64 | 175,341 | 29,223 | 32,005,169 | 127,279 | 139,394,541 | 753,187 | 274,960,081 |
| read-c256 | 256 | 105,616 | 17,603 | 19,278,169 | 126,906 | 138,985,568 | 723,666 | 264,183,017 |
| mix50-c1 | 1 | 8,304 | 1,384 | 1,515,666 | 10,996 | 12,042,591 | 14,201 | 5,184,072 |
| mix50-c16 | 16 | 72,023 | 12,004 | 13,146,427 | 34,935 | 38,260,321 | 36,004 | 13,143,749 |
| write-c1 | 1 | 7,750 | 1,292 | 1,414,526 | 11,897 | 13,029,277 | 10,609 | 3,872,869 |
| write-c64 | 64 | 57,027 | 9,505 | 10,409,283 | 21,010 | 23,009,809 | 20,431 | 7,458,613 |

#### 64 KiB, latency, engine share and client CPU

| workload | c | dist p50 | p99 | p999 | es | cpu | -16 p50 | p99 | p999 | es | cpu | -48 p50 | p99 | p999 | es | cpu |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| read-c1 | 1 | 55 | 292 | 658 | 0.72 | 0.03 | 96 | 120 | 968 | 0.77 | 0.03 | 15 | 27 | 225 | 0.39 | 0.02 |
| read-c16 | 16 | 72 | 118 | 225 | 0.71 | 0.43 | 120 | 435 | 1051 | 0.80 | 0.39 | 16 | 26 | 123 | 0.40 | 0.31 |
| read-c64 | 64 | 149 | 2455 | 4752 | 0.90 | 0.64 | 538 | 2014 | 5341 | 0.95 | 0.48 | 22 | 35 | 6773 | 0.46 | 0.92 |
| read-c256 | 256 | 1697 | 10789 | 17447 | 0.99 | 0.58 | 1424 | 9157 | 22483 | 0.99 | 0.47 | 22 | 1658 | 25331 | 0.53 | 0.93 |
| mix50-c1 | 1 | 96 | 480 | 704 | 0.80 | 0.08 | 41 | 179 | 660 | 0.72 | 0.05 | 41 | 120 | 236 | 0.55 | 0.03 |
| mix50-c16 | 16 | 154 | 609 | 2329 | 0.84 | 0.50 | 92 | 3114 | 42615 | 0.93 | 0.28 | 77 | 23239 | 35879 | 0.91 | 0.08 |
| write-c1 | 1 | 103 | 134 | 267 | 0.82 | 0.12 | 40 | 102 | 135 | 0.64 | 0.09 | 44 | 117 | 151 | 0.63 | 0.03 |
| write-c64 | 64 | 994 | 2516 | 3994 | 0.97 | 0.41 | 104 | 70975 | 94655 | 0.99 | 0.23 | 106 | 69359 | 84751 | 0.99 | 0.08 |

#### Crossover ratios, all 19 points

`dist/-16` and `dist/-48` are fleet ratios. Per host the fleet has 6 hosts, so
the per-host ratio is `dist/-16 / 6` against the -16 and `dist/-48 / 6` against
the -48. Per USD-hour the ratio against the -16 equals the per-host ratio (both
roles cost the same rate); against the -48 it is `dist/-48 / 2` because the
fleet costs 19.7226 USD/h and the -48 costs 9.8613.

| workload | c | dist ops/s | -16 ops/s | -48 ops/s | dist/-16 | dist/-48 | dist per host / -16 | dist per USD-h / -48 |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 KiB read c1 | 1 | 4,697 | 15,104 | 72,839 | 0.311 | 0.064 | 0.052 | 0.032 |
| 1 KiB read c4 | 4 | 23,613 | 62,439 | 274,204 | 0.378 | 0.086 | 0.063 | 0.043 |
| 1 KiB read c16 | 16 | 60,658 | 241,185 | 1,020,089 | 0.251 | 0.059 | 0.042 | 0.030 |
| 1 KiB read c16-r2 | 16 | 57,766 | 238,498 | 1,000,325 | 0.242 | 0.058 | 0.040 | 0.029 |
| 1 KiB read c16-r3 | 16 | 60,323 | 226,969 | 1,015,259 | 0.266 | 0.059 | 0.044 | 0.030 |
| 1 KiB read c64 | 64 | 61,866 | 776,108 | 3,434,613 | 0.080 | 0.018 | 0.013 | 0.009 |
| 1 KiB read c64-r2 | 64 | 58,360 | 720,266 | 3,422,180 | 0.081 | 0.017 | 0.014 | 0.009 |
| 1 KiB read c64-r3 | 64 | 61,290 | 746,591 | 3,394,977 | 0.082 | 0.018 | 0.014 | 0.009 |
| 1 KiB read c256 | 256 | 35,369 | 986,371 | 4,349,535 | 0.036 | 0.008 | 0.006 | 0.004 |
| 1 KiB mix50 c1 | 1 | 6,396 | 26,771 | 103,905 | 0.239 | 0.062 | 0.040 | 0.031 |
| 1 KiB mix50 c16 | 16 | 83,389 | 390,047 | 964,904 | 0.214 | 0.086 | 0.036 | 0.043 |
| 1 KiB mix50 c64 | 64 | 80,536 | 764,862 | 1,161,651 | 0.105 | 0.069 | 0.018 | 0.035 |
| 1 KiB write c1 | 1 | 21,701 | 204,556 | 162,029 | 0.106 | 0.134 | 0.018 | 0.067 |
| 1 KiB write c16 | 16 | 186,029 | 670,930 | 710,812 | 0.277 | 0.262 | 0.046 | 0.131 |
| 1 KiB write c64 | 64 | 237,461 | 419,440 | 600,375 | 0.566 | 0.396 | 0.094 | 0.198 |
| 64 KiB read c1 | 1 | 11,598 | 9,969 | 22,639 | 1.163 | 0.512 | 0.194 | 0.256 |
| 64 KiB read c16 | 16 | 151,714 | 118,598 | 352,908 | 1.279 | 0.430 | 0.213 | 0.215 |
| 64 KiB read c64 | 64 | 175,341 | 127,279 | 753,187 | 1.378 | 0.233 | 0.230 | 0.116 |
| 64 KiB read c256 | 256 | 105,616 | 126,906 | 723,666 | 0.832 | 0.146 | 0.139 | 0.073 |
| 64 KiB mix50 c1 | 1 | 8,304 | 10,996 | 14,201 | 0.755 | 0.585 | 0.126 | 0.292 |
| 64 KiB mix50 c16 | 16 | 72,023 | 34,935 | 36,004 | 2.062 | 2.000 | 0.344 | 1.000 |
| 64 KiB write c1 | 1 | 7,750 | 11,897 | 10,609 | 0.651 | 0.730 | 0.109 | 0.365 |
| 64 KiB write c64 | 64 | 57,027 | 21,010 | 20,431 | 2.714 | 2.791 | 0.452 | 1.396 |

The three rows labelled `client_overhead_dominates` are the -48 64 KiB reads at
c1, c16 and c64 (engine share 0.385, 0.395, 0.464). The client's own key/value
work is more than half of its closed loop there, so those rates understate the
-48 engine; the same client runs on all three backends, so the comparison
stays valid for a client-bound reading. Their c64 utilisation is 0.92 (44.4 of
48 vCPU) and their c256 row is 0.93 (44.6), so the -48 64 KiB read rate is
client-limited, not an engine ceiling [INFERENCE: the row keeps 8% of the host
unused and the engine is not separately timed].

### Repetition spread at 1 KiB read c16 and c64

Three adjacent repetitions, same `--reuse` path. `spread` is
`(max-min)/mean` in percent.

| Backend | Point | Throughput (reps 1/2/3) | Mean | Spread | p50 µs (1/2/3) | p99 µs (1/2/3) | Reopen s (1/2/3) |
|---|---|---|---:|---:|---|---|---|
| dist 1+5 | c16 | 60,658 / 57,766 / 60,323 | 59,582 | 4.86% | 264/278/265 | 623/654/630 | 1.13/1.14/1.16 |
| native -16 | c16 | 241,185 / 238,498 / 226,969 | 235,551 | 6.04% | 78/78/78 | 117/135/171 | 66.75/70.79/69.29 |
| native -48 | c16 | 1,020,089 / 1,000,325 / 1,015,259 | 1,011,891 | 1.95% | 5/5/5 | 90/89/89 | 66.27/66.83/66.86 |
| dist 1+5 | c64 | 61,866 / 58,360 / 61,290 | 60,505 | 5.80% | 690/727/694 | 4,771/5,121/4,849 | 1.16/1.12/1.13 |
| native -16 | c64 | 776,108 / 720,266 / 746,591 | 747,655 | 7.47% | 85/87/87 | 246/341/336 | 70.99/70.86/70.07 |
| native -48 | c64 | 3,434,613 / 3,422,180 / 3,394,977 | 3,417,257 | 1.16% | 6/6/7 | 99/99/99 | 65.96/68.87/69.12 |

Consequences:
1. A single-repetition difference below about 7% between the fleet and the
   -16 is not resolvable. The measured 64 KiB read c1/c16 ratios (1.163, 1.279)
   are inside that band and have no repetition; label them provisional. The
   c64 ratio (1.378) is above it.
2. The -16 p99 at c64 moves 38% across repetitions (246/341/336 µs) while its
   throughput moves 7.5%; its tail is the least stable quantity in the matrix.
3. The -48 is stable (1.2-2.0% throughput, 5-7 µs p50, 99 µs p99), so
   differences against it above 2% are real.
4. Reopen noise cannot explain the throughput spread: reopen varies 3% across
   the three adjacent cells of each backend.

### Owner page-cache hit ratio

The report's `owner_hit_ratio` is `clamp(1 - owner device read bytes / requested
value bytes)`. Its numerator is the NVMe sectors-read delta of the owner hosts
(-1, the engine host, for native) between the paper-client process start and its
exit (`paper_campaign.py:844,1016`); its denominator counts only the 60 s
measurement (`raw["ops"] x read_fraction x value_size`). Two distortions follow:

1. The numerator can include the reopen (snapshot and WAL-tail load). A fixed
   reopen term would make the ratio fall as the requested bytes grow; at 1 KiB
   distributed it does not (2.521 at c1, 2.518 at c16, 2.510 at c64, 2.521 at
   c256), which bounds the reopen part below 0.5%. Native -16 read-c1 is the
   confounded row: 18.8 GB against 0.93 GB requested, of which about 13.6 GB is
   the index load (61.45 s reopen); at c64 that fixed part is 6.6% of the
   283.1 GB numerator.
2. The ratio clamps at 0, so it cannot report a miss rate above 25% when one
   miss costs 4x the requested bytes. These cells carry no `frame_packing` key,
   and an absent key means `Off` (`remote_db/frame_packing_tests.rs:34`), so every
   frame is rounded up to `LIVE_BLOCK_SIZE` 4096 B (`group.rs:144-155`,
   `PACK.md` §2: 4.00x leased bytes per accepted byte at 1 KiB). One missed
   1 KiB value therefore reads a 4 KiB block.

| Case | read c1 | read c16 | read c64 | read c256 | mix50 c16 |
|---|---:|---:|---:|---:|---:|
| dist 1+5, 1 KiB: field | 0.00 | 0.00 | 0.00 | 0.00 | 0.00 |
| dist 1+5, 1 KiB: device/requested | 2.521 | 2.518 | 2.510 | 2.521 | 2.566 |
| dist 1+5, 1 KiB: estimated miss | 0.630 | 0.629 | 0.627 | 0.630 | 0.642 |
| dist 1+5, 64 KiB: field / device | 1.00 / 0.000 | 1.00 / 0.000 | 1.00 / 0.000 | 1.00 / 0.000 | 0.795 / 0.205 |
| native -16, 1 KiB: field | 0.00 | 0.00 | 0.00 | 0.00 | 0.00 |
| native -16, 1 KiB: device/requested | 20.23 | 7.08 | 5.94 | 5.49 | 9.99 |
| native -16, 64 KiB: field | 0.000 | 0.108 | 0.086 | 0.056 | 0.00 |
| native -48, 1 KiB: field | 0.411 | 0.413 | 0.464 | 0.511 | 0.252 |
| native -48, 1 KiB: device/requested | 0.589 | 0.587 | 0.536 | 0.489 | 0.748 |
| native -48, 64 KiB: field | 0.992 | 0.992 | 0.993 | 0.994 | 0.837 |

The estimated miss is `(device/requested)/4`, and it holds only where one miss
reads 4 KiB: distributed 1 KiB, from the block layout [INFERENCE with that
premise]. The native rows do not have that layout, so a miss rate is not
derivable from this field for them.

1. **The 64 KiB distributed reads are fully cache-served** (device bytes 0 at all
   four read points) while the -16 row is 5.6-10.8% served. This is the whole
   64 KiB read win: aggregate owner memory. Each owner holds 71.96 GB of values
   (359.8 GB / 5) against an 85.9 GB cap, so they fit.
2. **The 1 KiB distributed reads miss because the block layout inflates the
   footprint past the owner cache, not because the read path bypasses it.** With
   `frame_packing` absent (`Off`, `remote_db/frame_packing_tests.rs:34`),
   `group.rs:144-155` rounds every frame up to 4,096 B, and `PACK.md` §2 measures
   4.00x at 1 KiB for a one-value frame. The case's own counters give the
   realised figure. Each owner wrote 237.4-238.0 GB of device bytes
   (`case-host-N-end` minus `-start`, sectors written) for 76.4 GB of values
   (fill plus write cells): 3.11-3.12x, or 3.1 KiB per value. The 64 KiB control
   wrote 163.0 GB for 154.4 GB (1.06x). Against the same 85.9 GB cap, 36% of the
   237.7 GB fits, so a uniform random read misses 0.64; the device ratio at 4 KiB
   per miss gives 0.63. The two agree within 2%.
3. **The -48 1 KiB rows show a 0.49-0.59 device-byte ratio, which is not a miss
   rate.** Its values are stored packed: device writes are 582.5 GB
   (`case-host-0-end` minus `-start`) against a 347.2 GB fill plus about 155.3 GB
   of write-cell payload, 1.16x, not the 3.1x of the distributed layout. The -16
   row is 1.05x (526.5 GB), so the padding does not extend to native. The ratio
   is also measurement-clean (a fixed reopen part would make the c1 row far
   higher than c64; it is not). If a native miss also reads a 4 KiB page, the
   0.49-0.59 ratio is a 12-15% miss rate at c64-c256, i.e. that cache does not
   retain the packed dataset even though it fits [INFERENCE: the native read
   granularity is not recorded]. Its 64 KiB rows are 99.2-99.4% cache-served and
   are the all-resident reference.

### What holds and what does not

Claims that hold:
1. Distributed throughput is 1.4-2.7x one native host at 64 KiB when the
   dataset exceeds the native cache: read c64 1.378x, overwrite c64 2.714x,
   mix50 c16 2.062x. The mechanism is the one campaign B named (five owner caches and
   five write paths), and it is confirmed at 360 GB with one uniform client.
2. Distributed scaling from c1 to c64 is real and monotone at 64 KiB: read
   15.1x (11,598 to 175,341), overwrite 7.4x, mix50 8.7x (c1 to c16). At 1 KiB
   c1 to c64 gains 13.2x (4,697 to 61,866) read, 10.9x overwrite and 12.6x
   mix50, then c256 falls 43% on read.
3. The 200 s reopen bound holds, and the distributed open is 53-62x cheaper
   than the native open at 1 KiB and 12-18x cheaper at 64 KiB.
4. The Sui replay requalification holds: 12/12 rows complete with memory
   `qualified` (see below).
5. No paper row crosses the 95% client bound, and 66 of 69 carry
   `engine_share_ok`. The 1 KiB rows are 0.81-1.00, so their rates are engine
   rates, not client artifacts. Three rows carry `client_overhead_dominates`
   (see the crossover table).

Claims that do not hold:
1. **"Distributed must deliver 6x native to win per dollar" is not met at any
   point.** The best per-dollar ratio is 0.452x (64 KiB overwrite c64) against
   the -16. The fleet never reaches parity per host either (best 0.452x).
2. **The campaign-B "distributed is equal or better" set does not transfer to
   1 KiB at θ 0.** The 1 KiB read ratio is 0.25-0.08 at c16-c64, and the
   coordinator's 1 GiB read cache served 0 bytes (`hits` 0, `served_bytes` 0),
   so the campaign-B cache tie has no analogue here.
3. **The 1 KiB distributed read does not scale past c16.** c16 60,658, c64
   61,866 (+2.0%), c256 35,369 (-43%) while p50 rises 264 → 690 → 5,409 µs and
   in-flight rises 15.8 → 63.7 → 255. The engine consumed the whole closed loop
   (`engine_share` 0.99-1.00) at 0.42-0.53 of client CPU, and owner device
   traffic is only 159 MB/s over five owners and 63% of the reads fetch a 4 KiB
   block from the owner SSD (hit-ratio section), so the limit is per-operation
   service on the miss path, not bandwidth or client CPU [INFERENCE; no
   per-queue floor was measured in these cells, so the plan's E2a question is
   still open].
4. **The 64 KiB read curve falls at c256** (175,341 → 105,616, -40% with
   p50 149 → 1,697 µs), so the fleet is not a throughput-scalable reader either;
   its best read point is c64.
5. **The put path does not scale past c64 on the -16** (670,930 at c16 →
   419,440 at c64, -37%) and the -48 (710,812 → 600,375, -16%). The distributed
   put keeps rising to c64 (237,461) but stays at 0.57x of one host.
6. **A single -48 host is a better buy than the 6-host fleet for reads.** Per
   dollar it is 1.47x the -16 at 1 KiB read c64 and 1.90-1.97x at 64 KiB read
   c64/c256, and 111x the fleet at 1 KiB read c64 (1,253.8M against 11.3M ops
   per USD-hour). It loses or ties per dollar only on writes (1 KiB overwrite
   c64 0.48x, 64 KiB overwrite c64 0.33x) and on 64 KiB mix50 c16 (parity,
   1.000x).

### Sui mainnet replay (measured after offline requalification)

Every replay cell ran 6,144 repetitions of checkpoint 345683547 after the
archived window receipts (package `package-parallel2`, pre-PR #349). All 12
rows classified `exploratory` (`replay_memory`, `qualified_peak_bytes` null) in
their archived `case-summary.json`. The offline requalification then ran on the
desktop against the reviewed table (`replay_review.py`, code `9bb80ba0`,
reviewed shapes in `spec.replay_memory`): 4/4 distributed and 8/8 native rows
requalified, and all 12 are now `completed` with memory `qualified`
(`replay-requalification.json` next to each window). Only the admission and
its bindings changed; the cgroup samples are byte-identical. Peaks: distributed
8,949,317,632-8,955,699,200 B against reviewed 8,959,832,064 B; native
10,244,308,992-10,379,640,832 B against reviewed 10,560,966,656 B; both keep
3.2-3.8x headroom to the 32 GiB client cap. The measured gate held: distributed
elapsed 22.4-31.1 s against a 10 s gate, native 10.0-13.0 s against 2 s.

| Backend | Depth | Callers | Calls/s | Keys/s | MiB/s | In flight | Elapsed s | get p50 / p99 µs | commit p50 / p99 µs |
|---|---:|---:|---:|---:|---:|---:|---:|---|---|
| dist 1+5 | k4 | 8 | 139,764 | 318,169 | 191.7 | 7.88 | 22.4 | 34.1 / 869.5 | 475.7 / 2,325.7 |
| dist 1+5 | k4 | 64 | 100,811 | 229,494 | 138.3 | 9.15 | 31.1 | 50.0 / 1,118.9 | 484.2 / 2,083.4 |
| dist 1+5 | k16 | 8 | 138,194 | 314,594 | 189.5 | 7.86 | 22.7 | 34.4 / 876.0 | 474.7 / 2,336.8 |
| dist 1+5 | k16 | 64 | 111,863 | 254,652 | 153.4 | 21.50 | 28.0 | 66.2 / 2,151.8 | 636.5 / 3,126.6 |
| native -16 | k4 | 8 | 268,789 | 611,890 | 368.6 | 1.63 | 11.7 | 2.95 / 6.94 | 307.0 / 1,404.1 |
| native -16 | k4 | 16 | 247,815 | 564,144 | 339.9 | 1.47 | 12.6 | 2.85 / 6.99 | 303.2 / 1,379.2 |
| native -16 | k4 | 32 | 244,142 | 555,783 | 334.8 | 1.47 | 12.8 | 2.95 / 7.24 | 298.1 / 1,356.9 |
| native -16 | k4 | 64 | 240,942 | 548,497 | 330.5 | 1.44 | 13.0 | 2.87 / 7.12 | 300.6 / 1,395.9 |
| native -16 | k16 | 8 | 314,769 | 716,563 | 431.7 | 1.96 | 10.0 | 2.95 / 7.19 | 260.9 / 1,498.5 |
| native -16 | k16 | 16 | 306,936 | 698,730 | 421.0 | 1.92 | 10.2 | 3.08 / 7.33 | 236.4 / 1,477.1 |
| native -16 | k16 | 32 | 270,672 | 616,177 | 371.2 | 1.64 | 11.6 | 2.97 / 7.09 | 222.8 / 1,419.3 |
| native -16 | k16 | 64 | 250,494 | 570,242 | 343.6 | 1.53 | 12.5 | 3.02 / 7.25 | 230.8 / 1,400.3 |

1. Distributed replay is 0.439-0.520x native at c8 and 0.418-0.447x at c64;
   per host that is 0.073-0.087x. The 6-host fleet delivers 11-14x fewer replay
   operations per dollar than one host.
2. Distributed replay does not scale with callers: k4 139,764 at c8 → 100,811
   at c64 (-28%), k16 138,194 → 111,863 (-19%), while p50 get doubles at k16
   (34.4 → 66.2 µs) and the commit p50 rises at k16 c64 (636.5 µs). Native is
   flat (k4 268,789 → 240,942, -10%) with 1.4-1.6 in flight at c64, so the
   driver paces it rather than the engine [INFERENCE: the cells carry no engine
   CPU or queue counters].
3. The get price is the whole gap: 34-66 µs distributed against 2.9-3.1 µs
   native, 11-22x, which is the NVMe-oF round trip the gap analysis already
   names (`GAPS.md` R1). The commit p50 is 1.5-2.7x native, not the driver of
   the ratio.
4. Depth 16 beats depth 4 at c64 distributed (111,863 against 100,811) and is
   equal at c8 (138,194 against 139,764). Native prefers depth 16 at c8
   (314,769 against 268,789) and loses that lead by c32.

### Inferences and limits

1. The distributed 1 KiB read plateau (about 62k/s) is per-operation service,
   not bandwidth, CPU or memory capacity [INFERENCE]. The cells hold no
   per-queue floor, no owner CPU counters and no per-lane completion histogram,
   so the plan's E2a/E2c diagnosis is still open.
2. The 1 KiB distributed read runs at 0.63 misses because the block layout
   rounds frames to 4 KiB and the fill measured 3.1 KiB per value, so one owner
   cache holds 36% of its share [INFERENCE from the layout and the device ratio;
   the field itself is clamped]. Packing the frames would move those reads into
   the owner cache; the all-cached 64 KiB curve (175,341 ops/s at c64, p50
   149 µs) is the bound, 2.8x the 1 KiB rate, not native parity [INFERENCE].
3. The cheap distributed reopen defers index and WAL work into the measured
   phase [INFERENCE]; the client's open span is the only stamp.
4. The -48 64 KiB read c64/c256 rows use 44.4-44.6 of 48 vCPU (0.92-0.93), so
   their 753,187 and 723,666 ops/s are lower bounds [INFERENCE]. The 95% CPU
   rule does not fire on either: c64 is `client_overhead_dominates` (engine
   share 0.464) and c256 is `engine_share_ok` (0.530).
5. All per-dollar statements use the linear -48 rate (3x -16). The campaign's
   own table holds only the -16 and -32 rates; window 3 spent at 9.861/h and
   `spend-window.py` resolves the rate from the machine type.
6. The paper's 1 TB, 48-thread, 10 min rows are not reproduced. This section
   reports a 2.8-2.9x smaller memory-scaled replica (349-360 GB against 1 TB)
   on 112 GiB or 350 GiB of page cache, and its absolute rates are not
   comparable with paper §6.2.

## Campaign status

| Item | Status |
|---|---|
| Windows 1-3, distributed | complete 99/99 (43 + 27 + 29) |
| Windows 4-5, native | complete 92/92 (64 + 16 + 12); Q6 in the out15 remainder |
| Q1, Q2, Q5, Q6, pack, owner scaling, memory | analysed above |
| Dropped or deferred | listed in "Findings by question" |
| Reduced window R1b | complete: 18 + 36 + 12 distributed cells (3 repetitions each) and 42 native cells; kernel r1/r2 measured |
| Campaign spend | USD 257.34 measured after the R1b window (requalifications included), USD 390 stop and USD 400 cap |
| Fleets, disks, policies | all deleted; no `bench-*` resource remains |

No planned cell is missing. The option D Q6 rows are `exploratory` on both
sides because their planned admission has no reviewed peak; the R1b replay rows
are measured/qualified after PR #349 (code `9bb80ba0`).

Native memory-budget check: done for cap and peak on all 92 native cells in
"Native memory budget vs the owner cap" (same 16.00 GiB per-cgroup cap;
aggregate budgets differ). Native cells have no `device_counters.json`; the
cgroup `IOReadBytes` is 0 on all 92 native cells, which is unit-level
device-read evidence, not owner-device read operations.

