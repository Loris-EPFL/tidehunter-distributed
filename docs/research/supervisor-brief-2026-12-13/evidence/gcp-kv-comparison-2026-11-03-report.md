# GCP distributed-KV comparison, 3 November 2026

## Outcome and retained evidence

All **273 planned cases completed** on the same six `z4m-highmem-16` VMs in
`mysten-research/us-central1-a`: one coordinator and five storage hosts, each
with its own instance Local SSD allocation. The fleet used compact placement
(maximum distance 3), GVNIC management interfaces and IRDMA/Falcon interfaces.
Real cross-host RDMA READ/SEND and Valkey RDMA operations were qualified before
measurement. AWS EFA is not a GCP transport and was not selected.

All six VMs, six boot disks and the placement policy returned 404 during cleanup.
The matching global campaign lease was released. Cleanup was confirmed at
**2026-11-03 04:56:38 UTC**, before the original 05:31:57 UTC DELETE deadline.
Other users' resources, the shared guest image and retained GCS artifacts were
not deleted. Retained images and GCS objects still have storage costs.

- Run: `bench-b35a62e24b47faaf`.
- Actual VM names: `bench-fa1260058c577ebf-0` through `-5`; these were upgraded in
  place before measurements rather than replaced with a second fleet.
- Frozen source snapshot SHA-256:
  `98cc1eb67e1d2c269294a391acf0bcdfc9ef029813ef348a89e92939f10d6c0a`.
- Benchmark binary SHA-256:
  `34bb9d91cf9bf3c2e343827cd20ee8b1526cdcd764bc16800c4c54476de1c065`.
- Final controller archive SHA-256:
  `1d5fa9c1f6f1b75ca721861d9f2a718932b89f672280710503297c1ff824417d`.
- Final archive: 226,260,269 bytes, GCS generation `1793681498632498`.
- All **6,999 files** in that archive matched the independently exported file
  inventory, including byte counts and SHA-256 digests.

The immutable final cloud export is under
`gs://mysten-research-bench-artifacts/bench-b35a62e24b47faaf/results/nofile-recovery-2/`.
The local full archive, inventory and retrieval receipts are in
[`priority-exports/nofile-recovery-2`](../gcp-manual-run-b35a62e24b47faaf/priority-exports/nofile-recovery-2/).
[Cleanup evidence](../gcp-manual-run-b35a62e24b47faaf/cleanup-complete.json).

## Measurement contract

This is a synthetic API comparison, **not Sui checkpoint replay**. The matrix
contains five value sizes: 64 B, 256 B, 1 KiB, 8 KiB and 64 KiB. It includes
single-caller mixed operations, concurrent reads and writes, 32-value reads,
uniform and Zipf reads, and offered rates of 1,000, 10,000 and 50,000 calls/s.
Separate cohorts exercise configured coordinator caches, native page cache,
cold OS cache, and sampled read/write diagnostics.

Each case has **one independent repetition**. Per-case operation counts,
preload/warm-up, concurrency, correctness checks and measurement samples were
not reduced. There are no run-to-run error bars, confidence intervals or
statistical-significance claims. All 6,262,400 offered calls remain accounted
for, including 323,195 rejected arrivals in overloaded cases. Completion of a
case does not imply that every offered arrival was accepted.

The primary RF1 cohorts disable Tidehunter's explicit coordinator value cache.
They do **not** bypass Linux page cache. A remote WAL read in this cohort must
not be described as a physical NVMe read without additional device evidence.
Cold OS-cache eviction also does not remove another engine's private caches;
Valkey values remain RAM-resident. These are distinct populations, not one
combined disk benchmark.

RF1 aligns the replica count, not all consistency, durability, transaction,
security or failure guarantees. Native and distributed Tidehunter use the
stated value-WAL barrier setting; external stores retain their exported
backend contracts. Native uses one host rather than five storage hosts plus a
coordinator. The full evidence must accompany any publication comparison.

## Matched 1 KiB results

The following are API-call latencies in **microseconds**, from the primary RF1
cohort with concurrency 16. Read, write and batch-read columns come from separate
matched workload cases. A batch latency covers **all 32 values**, not one value.
Successful-operation latency excludes rejected arrivals; those remain in the
accounting and offered-load exports.

| Backend | Read p50 | Read p99 | Write p50 | Write p99 | Read-32 p50 |
|---|---:|---:|---:|---:|---:|
| Native Tidehunter | 1.58 | 2.56 | 189.34 | 304.79 | 58.84 |
| Distributed Tidehunter TCP | 66.72 | 269.74 | 357.69 | 8,411.26 | 2,395.62 |
| Distributed Tidehunter Falcon/verbs | 38.63 | 180.80 | 337.95 | 8,824.48 | 2,144.30 |
| Valkey TCP | 49.35 | 112.07 | 170.96 | 430.73 | 356.46 |
| Valkey RDMA | 36.84 | 55.47 | 166.24 | 397.09 | 273.19 |
| Garnet | 84.10 | 124.77 | 140.08 | 63,619.97 | 2,230.42 |
| Kvrocks | 84.11 | 123.34 | 255.51 | 897.90 | 1,981.36 |
| Cassandra | 92.24 | 167.97 | 299.84 | 1,311.12 | 1,932.36 |
| TiKV | 191.18 | 318.43 | 277.44 | 549.91 | 3,633.67 |
| FoundationDB | 276.80 | 398.37 | 986.47 | 1,224.14 | 5,053.06 |

The table does not establish a universal ranking. For example, a favorable
median can coexist with poor tails, rejection under load or different storage
semantics. The Garnet write tail is an observation from this repetition, not a
claim about the distribution across repeated runs.

## What the results establish

**Coordinator-local lookup is no longer the large latency gap.** In the
cache-configured cohorts, TCP medians were 0.538 µs for 256 B and 0.598 µs for
8 KiB; Falcon/verbs medians were 0.525 µs and 0.692 µs. The 8 KiB verbs counter
receipt records cache hits with zero misses and zero read RPCs. These are
coordinator-cache observations, not remote-read performance.

**Remote point reads benefit from Falcon, but are not native local reads.**
In the concurrency-one 1 KiB mixed workload, successful read medians were
1.113 µs native, 44.575 µs distributed TCP and 26.527 µs distributed verbs.
The concurrent table above shows the different, more contended population.
Do not pool these two concurrency levels or use their difference as a network
latency decomposition.

**Batch reads and write tails remain the important weaknesses.** The matched
1 KiB batch result is much farther from Valkey than the point-read median is.
At 8 KiB, the complete 32-value batch median was 97.074 µs native, 2,285.889 µs
Tidehunter TCP, 2,328.105 µs Tidehunter verbs and 304.934 µs Valkey RDMA.
The small TCP/verbs ordering difference in that single repetition is not
proof of regression. The persistent millisecond-scale batch path and long
write tails are stronger targets for investigation than another transport
switch. This is a prioritization from the observations, not proof that all
remaining time is coordination, transport or disk.

**Offered-load rejection must remain visible.** At the requested 50,000 calls/s,
Tidehunter TCP completed 43,892 calls/s with 48,668 rejected arrivals; verbs
completed 44,454 calls/s with 44,291 rejected arrivals. The corresponding
Valkey RDMA case had 1,385 rejected arrivals. Valkey TCP, Cassandra, Kvrocks,
TiKV and native had none in that case. These are bounded workload exposures,
not maximum sustainable throughput under indefinite aging.

## Monitoring failure and local repairs

**Prometheus/Grafana did not capture a usable live session.** The observer
validator accepted only `th-*` run IDs and rejected the valid GCP `bench-*`
identity before starting the collector. The final receipt correctly reports
`monitoring_complete=false`. There is no dashboard-derived CPU, network or disk
conclusion to report. Raw API/scheduling/response timings, diagnostic receipts,
per-case metrics files and exported process/cgroup observations remain
available independently; they are not a replacement for a complete live scrape.

After cloud cleanup, the local observer validator was corrected to admit the
exact `bench-<16 lowercase hex>` form while preserving ownership and path
checks. A regression test verifies that a second run cannot adopt the first
run's session. The captured production observer configuration now passes the
real validator. A complete online observer session still requires cloud
validation; no second campaign was launched for it.

The native cold-corpus case initially hit `EMFILE`: systemd provided a soft
file-descriptor limit of 1,024 despite a hard limit of 524,288. All six guests
were corrected without rebooting, and a new transient process on each verified
the higher limit. Future local source now explicitly sets that limit on
benchmark units. An actual local transient service also verified the setting.

The first manual recovery used system Python, which lacked YAML; the corrected
operator used the prepared `/opt/tidehunter-python/bin/python3`. The original
213 successes, successful native-cold retry and final 59 successes make up the
273 unique completed cases. Both failed premeasurement attempts are preserved
separately. No successful case was rerun or silently discarded. All recovery
work used the same frozen engine binary/source, original jobs and DELETE
boundary. The post-campaign source fixes are not the source snapshot benchmarked
above.

Local post-campaign suites ran 642 tests: 637 passed and 5 were skipped, with no
failures. These checks do not establish online Prometheus/Grafana readiness.
No Git commit or push was made in this task.

## Costs

[Cost calculation and exclusions](cost-estimate.json).

The successful fleet's observed lifetime upper-bound proxy is **$56.40** for
compute plus mandatory Local SSD, using 17.158635 host-hours at the reviewed
$3.287109973/host-hour rate. It is **not an invoice** or verified billable
interval. Including the earlier failed fleet and two sequential diagnostic
windows gives a known compute/Local-SSD upper proxy of **$63.34**. Boot disks,
retained images, GCS, network and other charges are excluded.

The current campaign used one **$90 conservative reservation**, not one charge
per source revision. The stored aggregate conservative budget report is
$184 daily and $188 weekly/monthly/lifetime; these figures include earlier
reservations and are **not actual cloud spending**. The editable weekly limit
is $200. The budget and observed usage must not be conflated.

## Complete data and figures

- [All 273 cases and operation populations](input/comparison.md).
- [Complete machine-readable comparison](input/comparison.json).
- [Every population's API, scheduling and response metrics](metrics-all-populations.csv):
  1,446 rows, exact source nanoseconds, p50/p95/p99/p99.9, mean, standard
  deviation, maximum, sample counts, tail warnings and throughput/accounting.
  Missing clocks remain missing, not zero.
- [Provenance and integrity record](evidence.json).
- [Matched 1 KiB summary](matched-1kib-summary.json).
- [Figure manifest and exact plotted observations](figures/plots.json).
- [Figure CSV](figures/plot-data.csv).

Thirteen PNG/PDF figure pairs were generated with the existing plan-aware
reporter. They retain cache/cohort and workload boundaries and have no
single-repetition error bars:

[Concurrent reads](figures/primary-read-concurrent.png),
[concurrent writes](figures/primary-write-concurrent.png),
[32-value reads](figures/primary-read-many32.png),
[mixed latency](figures/primary-point-mixed-latency.png),
[mixed throughput](figures/primary-point-mixed-goodput.png),
[offered-load accounting](figures/offered-load-accounting.png),
[offered-load tails](figures/offered-load-tails.png),
[Zipf versus uniform](figures/zipf-versus-uniform.png),
[cache cohorts](figures/cache-cohorts.png),
[cold OS cache](figures/cold-os-cache.png),
[native page-cache latency](figures/native-pagecache-latency.png),
[native page-cache throughput](figures/native-pagecache-goodput.png),
[coverage](figures/coverage.png).
