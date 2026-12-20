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
| `live_nvme.archive_io_queues` | `min(max(io_queues, read_lanes), 16)` | Archive controller I/O queues per owner. |
| `live_nvme.archive_queue_size` | `queue_size` | Archive controller queue size. |
| `live_nvme.archive_read_io_cap` | none | Upper cap on the archive I/O queue count. |
| `pin_read_lanes` | false | Pin each lane thread to a hardware-queue CPU. |

A lane is a client thread with its own `io_uring` ring. A queue is one
NVMe-oF I/O queue pair: one RDMA QP, one CQ, and its MRs. Each owner has one
current controller and one archive controller.

The open validates the values. I/O queues must be in 1..=16. Queue size must
be in 2..=128. An invalid explicit value fails the open with a typed
configuration error. The derived `archive_io_queues` is clamped to 16; lanes
above 16 share archive queues round-robin. An explicit `archive_io_queues <=
16` below the lane count also gives the balanced round-robin mapping. The RDMA
MR/QP budget gate is the only reduction after validation. It logs the reduced
queue count.

## 2. Rules

- Set `archive_io_queues = read_lanes`. One archive queue per lane gives each
  lane its own queue and no shared submission lock.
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

| Case | Lanes | Archive queues | Queue size |
| --- | --- | --- | --- |
| Network-bound (link near line rate) | vCPU / 2 | lanes | 32 |
| Not network-bound, many cores (32-64 vCPU, 100-200 Gb/s NIC) | up to vCPU / 2 | lanes | 64 if slots < in-flight |
| Small host or TCP transport | 2-4 | lanes | 32 |

RDMA budget per owner: `QPs = current_queues + current_poll_queues +
archive_queues + archive_poll_queues + 2` (one admin queue per controller).
`MRs = (current_queues + current_poll_queues + 1) x current_queue_size +
(archive_queues + archive_poll_queues + 1) x archive_queue_size`. The open
also reserves one reconnect controller and one extra current controller.

## 5. Reference example: W1-a attempt 6

Host setup: `z4m-highmem-16`, 16 vCPU, 5 owners, 32 Gb/s NIC, native tier,
`queue_size = 32`, `read_lanes = 8` (auto), `pin_read_lanes = false` (default).

- Offered load: 16 callers x 64 keys = 1024 keys, about 205 keys per owner
  (`regress-audit.md`, attempt 6 follow-up (a)).
- Before: one archive controller with 4 queues x 31 = 124 SQEs per owner.
  The old per-generation controllers gave 3 x 124 = 372 SQEs per owner.
- After: archive controller with 8 queues x 31 = 248 SQEs per owner. The
  current controller stays at 4 queues x 31 = 124 SQEs per owner.
- RDMA budget for 5 owners: 3328 MR and 104 QP against 16383 MR and 2043 QP.
  The reconnect reserve is charged once, not per owner.
- Observed regression before the fix: read-batch-k64-c16 was 5-8% lower,
  p99 20-30% higher, and p999 50% higher than 5fb06ec6 (`regress-audit.md`).
- The link is near line rate, but the archive controller's 124 SQEs were
  below the offered 205 keys per owner. The queue depth, not the link rate,
  limited the in-flight keys.
