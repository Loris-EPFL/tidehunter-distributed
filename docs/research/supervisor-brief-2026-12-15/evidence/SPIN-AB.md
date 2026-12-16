# Hand-off spin arm (PR #318): desktop and GCP A/B

Status: desktop A/B (2026-12-13) plus the GCP A/B of the reduced window R1b
(2026-12-14, three repetitions). The desktop numbers below are single-run,
host-shared, uncontrolled order; they establish that the mechanism works and
what it costs. The GCP result is the one to quote.

## Desktop A/B, binary 9f5cf4ac (snapshot 9c8607e1 = head 1dafb30c)

Both arms one run each in one host window, arm 0 first then arm 20.

| cell | rate/s | p50 / p99 us | CPU us/op | inbox hits/skips | ack hits/skips |
|---|---|---|---|---|---|
| put c1, spin 0 | 22,172 | 65.5 / 65.5 | 35.0 | 0 / 0 | 0 / 0 |
| put c1, spin 20 us | 23,960 | 65.5 / 65.5 | 71.1 | 33,500 / 130,726 | 13 / 178,910 |
| put c16, spin 0 | 89,732 | 131 / 2,097 | 41.3 | 0 / 0 | 0 / 0 |
| put c16, spin 20 us | 129,259 | 131 / 524 | 63.9 | 106,324 / 38,289 | 13,075 / 933,456 |

Read cells are unaffected by the knob (c1: 40.1k vs 39.3k/s, CPU 12.3 vs 12.7
us/op); the c16 read rows differ 27.1k vs 83.7k/s for the same cell, which is
order and warm-cache confound, not a spin effect.

Conclusions:
- The inbox spin engages: 73% hit rate at c16, 20% at c1.
- It buys throughput at c16 (+44%) and c1 (+8%) and costs CPU/op (+55% at c16,
  +103% at c1), from measurement-phase op counts; p50/p99 are histogram
  bucket upper bounds; single run per arm, so only the CPU rise is outside
  run-to-run noise. On the project metric (CPU/op down) it is a loss; as a
  throughput knob at c16 it is real.
- The ack spin at 20 us is a no-op (1.4% hit at c16, 0.007% at c1) while it
  burns its budget on misses. Default 0 stays; do not enable it at 20 us.

## GCP spin arm: measured (R1b, three repetitions)

Plan executed: inbox only (`inbox_spin_us = 20`, `ack_spin_us = 0`) on put-new
at c16, against its poll-0 control, three repetitions (r0, r1, r2), one owner,
revision `3e6a0a89` (binary `82c511c4…`), `z4m-highmem-16`, kernel
`5.14.0-687.49.1+2.1.el9_8_ciq.x86_64`. The matrix alternates the arms inside
each repetition (r0 control, r0 arm, r1 control, r1 arm, r2 control, r2 arm).
The case receipts do not export the desktop inbox hit/skip counters, so those
are not extracted here; throughput, latency and CPU/op are. CPU/op is the sum
of the `client` and `storage-0` cgroup `cpu_seconds` over the
measurement-boundary interval, divided by the 1,000,000 measured operations.
Every value is the mean of the three cases, with the min-max range.

| Arm | Calls/s | p50 / p99 us | CPU/op us |
|---|---|---|---|
| control, `live_poll_queues` 0 | 95,404.0 [94,653.4, 96,468.9] | 151.785 / 400.063 | 35.14 [34.76, 35.56] |
| `inbox_spin_us` 20 | 95,893.8 [94,167.9, 97,331.7] | 151.181 / 401.247 | 35.10 [34.81, 35.26] |

The arm is a no-op at c16 on GCP: +0.5% calls/s, -0.4% p50, +0.3% p99, -0.1%
CPU/op. Every difference is smaller than the 1.9-3.4% per-arm spread, so no
repetition ordering or significance claim is needed: the two ranges overlap on
every metric. The desktop +44% throughput at c16 does not reproduce; the desktop
run was one arm per window with host-shared history, and its CPU rise (+55%) has
no GCP counterpart. The arm stays off.

Rationale pointers: `docs/RUST_GUIDELINES.md` (measure what changes), the
Rustonomicon happens-before rule for the `Release`/`Acquire` outcome flag, and
`scratch/W4/fair-cloud/RESULTS.md` for the campaign context.
