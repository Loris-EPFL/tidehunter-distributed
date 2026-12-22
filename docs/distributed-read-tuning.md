# Distributed read tuning

Every calling thread reads directly on a private `io_uring` ring. A read
service keeps a bounded pool of rings. A call checks out one ring for one
scalar read or one page of a multi-key read, and a thread gets the same ring
again when it is free. There are no read lanes and no read worker threads.
Paths below are under `tidehunter/src/distributed/`.

## 1. Knobs

| Knob | Default | Controls |
| --- | --- | --- |
| `max_pending_reads` | 256 | Number of private read rings in the pool, and the parked admission bound. |
| `max_pending_read_bytes` | 64 MiB | Global byte credit for admitted member reads. |
| `read_memory_allowance_bytes` | 512 MiB | Upper bound checked at open for rings, grant and pin metadata, value cache and pending read bytes. |
| `read_grants_per_owner` | 32 | Cached subsystem grants per owner, shared by every reader. |
| `read_cache_bytes` | 8 MiB | Coordinator cache of verified values. |
| `live_nvme.queue_geometry.io_queues` | 4 | Current-generation controller I/O queues per owner. |
| `live_nvme.queue_geometry.queue_size` | 128 | Current-generation controller queue size. |
| `live_nvme.queue_geometry.poll_queues` | 0 | Current-generation IOPOLL queues. |
| `live_nvme.archive_io_queues` | `io_queues` (base geometry) | Archive controller I/O queues. |
| `live_nvme.archive_queue_size` | 128 | Archive controller queue size. |
| `live_nvme.archive_read_io_cap` | none | Upper cap on the archive I/O queue count. |

Defaults: `remote_db.rs:674-724`, `nvmeof/mod.rs:67-75`,
`tcp/live_client.rs:57,90-105`.

The open charges each ring of the pool as 32 KiB of kernel state plus 64 KiB
for its block cache and 64 KiB for its return channel
(`remote_db.rs:855-895`, `nvmeof/live_io.rs:31`). The 256 default rings are
charged as 40 MiB. Active read bytes are charged against
`max_pending_read_bytes`. An open whose total exceeds
`read_memory_allowance_bytes` fails.

A queue is one NVMe-oF I/O queue pair. The open validates the values: I/O
queues 1 to 16, queue size 2 to 128, poll queues 0 to 4
(`nvmeof/mod.rs:77-85`). An explicit `archive_io_queues` overrides the base
geometry. An unset `archive_queue_size` uses 128, not the base queue size.

## 2. Rules

- Size the ring pool from caller concurrency: `max_pending_reads` should cover
  the threads that read at the same time. More rings than active callers only
  add retained memory. Fewer rings make excess callers wait for one until
  their deadline (`remote_db/pending_read/direct.rs:1151-1162`).
- Leave the queue geometry at its default unless a measurement on your
  hardware shows that queue slots are the limit.

## 3. Find the limiting resource

- Network: compare `keys/s x value size` with the NIC line rate.
- Client CPU: if utilisation is near 100 %, more rings do not help. Use fewer
  callers or more vCPU.
- Device: check owner NVMe IOPS and latency.
- RDMA budget: see section 4. When the planned controllers do not fit, the
  open reduces the archive I/O queue count and logs
  `live archive budget gate reduced io_queues from <a> to <b> ...`
  (`tcp/live_archive.rs:98-118`). If one queue still does not fit, the open
  fails.

## 4. RDMA budget

One controller with `q` I/O queues, `p` poll queues and queue size `s` costs
`q + p + 1` QPs and `(q + p + 1) x s` MRs (`nvmeof/target_accounting.rs:81-95`).
The open charges (`tcp/live_archive.rs:129-176`):

- for each owner: its current controllers plus one extra current controller,
  its archive controllers (one per 1024 archived files), and its old attached
  controllers;
- once: one reconnect controller.

The recorded irdma limit is 16383 MRs and 2044 QPs, with one QP held back
(`nvmeof/target_accounting.rs:30-35`).

Example: one current and one archive controller, both 4 I/O queues x 128, no
poll queues. Each controller costs 5 QPs and 640 MRs.
