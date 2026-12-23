# Distributed read tuning

Every calling thread reads directly on its own `io_uring` ring. A read
service keeps a bounded pool of rings, one per in-flight call at most, and a
call checks out one ring for the duration of one scalar read or one complete
page read. There are no read-lane threads, grants, or settings.

## 1. Knobs

| Knob | Default | Controls |
| --- | --- | --- |
| `max_pending_reads` | 256 | Number of private read rings. |
| `max_pending_read_bytes` | 64 MiB | Block bytes of the reads in flight. |
| `read_memory_allowance_bytes` | 512 MiB | Upper bound validated at open for rings, grant and pin metadata, value cache and pending read bytes. |
| `read_grants_per_owner` | 32 | Cached subsystem grants per owner, shared by every reader. A database whose archive and current shards need more gets more at open, within the allowance. |
| `live_nvme.queue_geometry.io_queues` | 4 | Current-generation controller I/O queues per owner. |
| `live_nvme.queue_geometry.queue_size` | 128 | Current-generation controller queue size. |
| `live_nvme.queue_geometry.poll_queues` | 0 | Current-generation IOPOLL queues. |
| `live_nvme.archive_io_queues` | `io_queues` (base geometry) | Archive controller I/O queues per owner. |
| `live_nvme.archive_queue_size` | 128 | Archive controller queue size. |
| `live_nvme.archive_read_io_cap` | none | Upper cap on the archive I/O queue count. |

A ring is created lazily on first use and reused by later calls from the same
thread. A read service needs no ring while no call runs. Each retained ring is
charged at open as 32 KiB of kernel state plus 64 KiB for its block cache and
64 KiB for its return channel. The 256 default rings are charged as 40 MiB.
Read blocks are bounded by `max_pending_read_bytes`, plus one value larger
than the gate, apart from the rings.

Each ring holds up to 64 KiB of blocks (less when the budget is below twice
that per ring) without any shared accounting. A read with more block bytes
takes the rest from a byte gate before it claims a ring; the gate holds the
budget less what the rings hold. It grants in arrival order; with two or more
owners, an owner that holds bytes takes more only up to half the gate. A value
larger than the gate is read alone, so every value the frame bound admits can
be read: its record is at most 64 MiB less 288 bytes.

With two or more owners, each keeps `max_pending_reads / (4 * owners)` rings,
at least one while there are `2 * owners` rings, for its own reads (12 of 256
for 5 owners); the rest are shared, so one owner can use the shared rings and
its reserve (208 of 256). With fewer than `2 * owners` rings there is no
reserve. A dead or slow owner can hold the shared rings and its own reserve,
never another's, until its reads reach their deadline; a ring whose I/O the
kernel holds stays with the reaper until the completion, at most 30 s, after
which the process stops. It can
also hold the whole byte gate that long with one value above half of it, which
an owner holding nothing may take; other large reads then wait behind it. A
page of several owners claims a shared ring, or else splits so that each
owner's part uses its reserve.

A queue is one NVMe-oF I/O queue pair: one RDMA QP, one CQ, and its MRs. Each
owner has one current controller and one archive controller. The open
validates the values. I/O queues must be in 1..=16, queue size in 2..=128, and
poll queues in 0..=4. An invalid explicit value fails the open with a typed
configuration error. An explicit `archive_io_queues` overrides the base
geometry. An unset `archive_queue_size` uses 128, not the base queue size. The
RDMA MR/QP budget gate is the only reduction after validation; it logs the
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
  context. A shallow depth parks batch reads in io-wq workers and raises the
  tail.
- Estimate the in-flight keys per owner: `offered keys in flight / owners`.
  Little's law gives `in_flight = throughput x latency`.
- Total slots per owner are `queues x (queue_size - 1)`. Keep this at or above
  the in-flight keys per owner. Do not make it much larger: extra depth adds
  queueing delay when the network is saturated.
- Keep the base `queue_geometry.queue_size` at 32 or 64 as measured when the
  device tier needs it. The archive default is 128.
- Size the ring pool from caller concurrency: `max_pending_reads` should cover
  the threads that issue reads concurrently. More rings than active callers
  add retained memory only; fewer rings park excess callers on the pool.

## 3. Find the limiting resource

- Network: compare `keys/s x value size` with the NIC line rate. Example:
  W1-a on `z4m-highmem-16` runs 965k keys/s x 4 KiB = 31.6 Gb/s against a
  32 Gb/s NIC. It is network-bound.
- Client CPU: if utilisation is near 100%, more rings do not help. Use fewer
  callers or more vCPU.
- Device: check owner NVMe IOPS and latency.
- RDMA budget: check the QP and MR limits. The #413 gate logs the reduction.
  Per owner, QPs are the current queues plus the archive queues plus one admin
  queue per controller. MRs are about `queues x queue_size` per controller.
  The measured irdma limit on `z4m` is 16383 MR and 2043 QP.

### Writes per open under an RDMA budget

The writer keeps a controller for every subsystem (1,024 WAL files) it writes
until the next open. The open shares the controllers left after its own needs
equally among the owners, and an owner's stream ends where its share does. A
write that no owner has room for is refused before it gets a version; the
database stays open and readable. The error is `StorageFull`:

    every owner WAL stream is at the RDMA controller limit of this device; a
    reopen starts new streams, larger wal_file_bytes or fewer owners per device
    raise the limit

On irdma (16383 MR, 2043 QP), no archive and the default 4 queues of 128
(640 MR per controller), each owner can write this much per open:

| `wal_file_bytes` | 1 owner | 5 owners | 10 owners |
| --- | --- | --- | --- |
| 256 MiB | 4 TiB (file limit) | 1 TiB | 512 GiB |
| 1 GiB | 16 TiB (file limit) | 4 TiB | 2 TiB |
| 10 GiB | no limit below 32 TiB | no limit below 32 TiB | 20 TiB |

An owner also holds at most 16,384 unretired WAL files. With one owner that
limit comes before the controller limit; relocation frees files, and the error
is then `every owner WAL stream is full; relocation frees files, a reopen starts
new streams`.

The refusal starts one write reserve, `4 x (max_pending_bytes +
fragment_bytes)`, before these sizes. Archived data takes controllers from the
same budget, so the limit falls as the archive grows. To raise it, use a larger
`wal_file_bytes` or fewer owners per RDMA device. TCP has no such limit.

A reopen starts new streams, but the archive must still fit: each owner needs
one archive controller per 1,024 archived files, and an open whose archive does
not fit even with one queue each is refused with `live controller resource bound
exhausted`. With 10 owners and the setup above, 11 archive controllers fit in
all, so relocate or add RDMA devices before the archive grows past that.

## 4. Measurement: archive queue count on irdma

Host setup: `z4m-highmem-16`, 16 vCPU, 32 Gb/s NIC, irdma RDMA, 5 owners,
10M x 4 KiB dataset, `queue_size = 32`. Same-fleet A/B results against the old
baseline `5fb06ec6` (`read-batch-k64-c16` = 16 callers x 64-key multi-get;
`read-c64` = 64 callers single get):

| archive io_queues | read-batch-k64-c16 | read-c64 | client RDMA interrupts per key (batch) |
| --- | --- | --- | --- |
| 4 (= base geometry, attempt 6) | -4% | +6% (noisy baseline) | 0.074 |
| 16 (explicit, attempt 8) | -13.4% | -10.7% | 0.111 |
| old per-generation controllers | baseline | baseline | 0.057-0.062 |

Writes are equal in all arms. Each extra queue spreads completions over more
completion queues, so each interrupt reaps fewer CQEs, and the client spends
more time in interrupt handling. Keep archive queues at the base geometry.

### 4.1 Archive queue depth on irdma (6 hosts)

Host setup: 6 x `z4m-highmem-16`, irdma RDMA, kernel
`5.14.0-687.49.1.el9_8`, reduced W1-a 10M x 4 KiB dataset,
`queue_geometry = 4 x 32`. Same-fleet A/B results against the old baseline
`5fb06ec6`:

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

## 5. RDMA budget

Per owner: `QPs = current_queues + current_poll_queues + archive_queues +
archive_poll_queues + 2` (one admin queue per controller). `MRs =
(current_queues + current_poll_queues + 1) x current_queue_size +
(archive_queues + archive_poll_queues + 1) x archive_queue_size`. The open
also reserves one reconnect controller and one extra current controller.

Example: 5 owners, 4 current queues x 128, 4 archive queues x 128, no poll
queues. Per owner QPs = 4 + 4 + 2 = 10, MRs = 5 x 128 + 5 x 128 = 1280.
