# Distributed read tuning

This document describes the read parallelism knobs of the distributed
NVMe-oF client. All knobs are optional. The derived defaults stay the
defaults.

## 1. Knobs

| Knob | Default | Controls |
| --- | --- | --- |
| `read_lanes` | half the coordinator vCPU count, clamped to 1..=16 | Client read threads per owner. Each lane has its own `io_uring` ring. |
| `live_nvme.queue_geometry.io_queues` | 4 | Current-generation controller I/O queues per owner. |
| `live_nvme.queue_geometry.queue_size` | 128 | Current-generation controller queue size. |
| `live_nvme.archive_io_queues` | `io_queues` (base geometry) | Archive controller I/O queues per owner. |
| `live_nvme.archive_queue_size` | 128 | Archive controller queue size. |
| `live_nvme.archive_shards` | unset (one shard per 1024 files) | Maximum archive controllers per owner, 1..=8. Retained files split into near-equal contiguous shards, never more than 1024 files per shard. |
| `live_nvme.archive_read_io_cap` | none | Upper cap on the archive I/O queue count. |
| `pin_read_lanes` | false | Pin each lane thread to a hardware-queue CPU. |

A lane is a client thread with its own `io_uring` ring. A queue is one
NVMe-oF I/O queue pair: one RDMA QP, one CQ, and its MRs. Each owner has one
current controller and one archive controller per archive shard. The archive
shard count is `ceil(retained_files / 1024)` when `archive_shards` is unset.
When `archive_shards` is set to `K`, the shard count is
`max(ceil(retained_files / 1024), min(K, retained_files))`; retained files are
split into near-equal contiguous shards, never more than 1024 files per shard.
The MR/QP cost is `shards x (queues + 1) x queue_size` per owner.

The open validates the values. I/O queues must be in 1..=16. Queue size must
be in 2..=128. Archive shards must be in 1..=8. An invalid explicit value
fails the open with a typed configuration error. An explicit
`archive_io_queues` overrides the base geometry; lanes above the archive queue
count share archive queues round-robin. An unset `archive_queue_size` uses
128, not the base queue size.
The RDMA MR/QP budget gate is the only reduction after validation. It logs the
reduced queue count.

## 2. Rules

- Keep archive queues at the base geometry (`archive_io_queues` unset). On
  interrupt-driven RDMA (irdma), more queues spread completions over more
  completion queues, so each interrupt reaps fewer CQEs and the client spends
  more time in interrupt handling. More queues raise interrupts per key and
  lower throughput.
- Raise `archive_io_queues` only when the client CPU is idle, the link is
  below line rate, and queue slots are exhausted (`in_flight per owner >
  queues x (queue_size - 1)`).
- Keep `archive_queue_size` at the default 128. All namespaces of one archive
  controller share one blk-mq tag set, with `queue_size - 1` tags per hardware
  context. The old per-generation layout had several tag sets per owner. A
  shallow depth parks batch reads in io-wq workers and raises the tail.
- Do not lower `archive_queue_size` to the base queue size. The measured 4 x 32
  arm raised p99.9 to 13,100-14,300 us; 4 x 128 restored it to 9,513 us.
- Keep `read_lanes <= vCPU / 2` when the client also runs the application.
- Estimate the in-flight keys per owner: `offered keys in flight / owners`.
  Little's law gives `in_flight = throughput x latency`.
- Total slots per owner are `queues x (queue_size - 1)`. Keep this at or above
  the in-flight keys per owner. Do not make it much larger: extra depth adds
  queueing delay when the network is saturated.
- Lane `i` maps to queue `i % queues`. With `queues == lanes` the mapping is
  1:1. With fewer queues the mapping is balanced round-robin: lanes per queue
  differ by at most one.
- The lane CPU is the first CPU of the archive queue that also belongs to the
  balanced current queue. The open logs the lane -> CPU -> (archive queue,
  current queue) map.
- `pin_read_lanes` defaults to false; it is opt-in. Enable it when the client
  has dedicated CPUs and the lane count is at most the queue count. Pinning
  maps lane `i` to queue `i % queues` and balances the current queues.

## 3. Find the limiting resource

- Network: compare `keys/s x value size` with the NIC line rate. Example:
  W1-a on `z4m-highmem-16` runs 965k keys/s x 4 KiB = 31.6 Gb/s against a
  32 Gb/s NIC. It is network-bound. Do not add queues.
- Client CPU: if utilisation is near 100%, more lanes do not help. Use fewer
  callers or more vCPU.
- Device: check owner NVMe IOPS and latency.
- RDMA budget: check the QP and MR limits. The #413 gate logs the reduction.
  Per owner, QPs are the current queues plus the archive queues plus one admin
  queue per controller. MRs are about `queues x queue_size` per controller.
  The measured irdma limit on `z4m` is 16383 MR and 2043 QP.

## 4. Recommended picks

| Case | Lanes | Archive queues | Archive queue size |
| --- | --- | --- | --- |
| Network-bound (link near line rate) | vCPU / 2 | base geometry (4) | 128 (default) |
| Not network-bound, many cores (32-64 vCPU, 100-200 Gb/s NIC) | up to vCPU / 2 | base geometry (4) | 128 (default) |
| Small host or TCP transport | 2-4 | base geometry (4) | 128 (default) |

Keep the base `queue_geometry.queue_size` at 32 or 64 as measured; the archive
default is 128.

RDMA budget per owner: `QPs = current_queues + current_poll_queues +
archive_queues + archive_poll_queues + 2` (one admin queue per controller).
`MRs = (current_queues + current_poll_queues + 1) x current_queue_size +
(archive_queues + archive_poll_queues + 1) x archive_queue_size`. The open
also reserves one reconnect controller and one extra current controller.

## 5. Measurement: archive queue count on irdma

Host setup: `z4m-highmem-16`, 16 vCPU, 32 Gb/s NIC, irdma RDMA, 5 owners,
10M x 4 KiB dataset, `queue_size = 32`, `read_lanes = 8` (auto),
`pin_read_lanes = false` (default). Same-fleet A/B results against the old
baseline `5fb06ec6`
(`read-batch-k64-c16` = 16 callers x 64-key multi-get; `read-c64` = 64
callers single get):

| archive io_queues | read-batch-k64-c16 | read-c64 | client RDMA interrupts per key (batch) |
| --- | --- | --- | --- |
| 4 (= base geometry, attempt 6) | -4% | +6% (noisy baseline) | 0.074 |
| 8 (= read_lanes, PR #437 default, attempt 7) | -7.3% | -2.6% | n/a |
| 16 (explicit, attempt 8) | -13.4% | -10.7% | 0.111 |
| old per-generation controllers | baseline | baseline | 0.057-0.062 |

Writes are equal in all arms. Each extra queue spreads completions over more
completion queues, so each interrupt reaps fewer CQEs, and the client spends
more time in interrupt handling. Keep archive queues at the base geometry.

### 5.1 Archive queue depth on irdma (6 hosts)

Host setup: 6 x `z4m-highmem-16`, irdma RDMA, kernel
`5.14.0-687.49.1.el9_8`, reduced W1-a 10M x 4 KiB dataset,
`queue_geometry = 4 x 32`, `read_lanes = 8` (auto), `pin_read_lanes = false`
(default). Same-fleet A/B results against the old baseline `5fb06ec6`
(`read-batch-k64-c16` = 16 callers x 64-key multi-get):

| arm | batch k64 c16 ops/s | p99 us | p99.9 us | io-wq workers (iou-wrk) |
| --- | --- | --- | --- | --- |
| old design `5fb06ec6` (per-generation controllers) | 14,865 | 2,262 | 9,301 | 207 |
| new `45f86dc6` default archive 4 x 32 (earlier runs) | -4..-7% | +19% | 13,100-14,300 | 558-593 |
| new archive 2 x 64 | 11,921 | 3,612 | 13,199 | 0 |
| new archive 4 x 128 | 13,946 | 2,230 | 9,513 | 13 |

All namespaces of one archive controller share one blk-mq tag set, with
`queue_size - 1` tags per hardware context. The old design had 3-4 controllers
(tag sets) per owner. With 4 x 32 the per-hctx 31 tags run out under batch
reads (about 205 in flight per owner), io_uring gets EAGAIN and parks reads in
io-wq workers, which raises the tail. Depth 128 restores the tail. Fewer queues
cost throughput (2 x 64 is -20%). On this hardware the MR budget gate reduced
16 x 128 to 6 x 128.

## 6. Reference example: W1-a attempt 6

Host setup: `z4m-highmem-16`, 16 vCPU, 5 owners, 32 Gb/s NIC, native tier,
`queue_size = 32`, `read_lanes = 8` (auto), `pin_read_lanes = false` (default).

- Offered load: 16 callers x 64 keys = 1024 keys, about 205 keys per owner
  (`regress-audit.md`, attempt 6 follow-up (a)).
- Archive controller: 4 queues x 127 = 508 SQEs per owner (default queue size
  128). The current controller stays at 4 queues x 31 = 124 SQEs per owner.
- RDMA budget for 5 owners: 5440 MR and 80 QP against 16383 MR and 2043 QP.
  The reconnect reserve is charged once, not per owner.
- The link is near line rate. Do not raise archive queues: the measured
  8-queue and 16-queue arms regressed (section 5).
