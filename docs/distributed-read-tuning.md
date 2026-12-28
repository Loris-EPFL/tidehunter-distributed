# Distributed read tuning

Every calling thread reads on a private `io_uring` ring from a bounded pool.
A call takes one ring for one read or one page of a multi-key read. There are
no read threads. Paths are under `tidehunter/src/distributed/`.

## 1. Settings

| Setting | Default | Controls |
| --- | --- | --- |
| `max_pending_reads` | 256 | Number of read rings |
| `max_pending_read_bytes` | 64 MiB | Bytes of read blocks in flight |
| `read_memory_allowance_bytes` | 512 MiB | Limit checked at open for rings, grants, pins, value cache and read bytes |
| `read_grants_per_owner` | 32 | Cached file grants per owner; raised at open when the database needs more, taken from the value cache if the allowance is full |
| `read_cache_bytes` | 8 MiB | Coordinator value cache |
| `live_nvme.queue_geometry.io_queues` | 4 | I/O queues of the current controller, 1 to 16 |
| `live_nvme.queue_geometry.queue_size` | 128 | Queue size, 2 to 128 |
| `live_nvme.archive_io_queues` | `io_queues`; RDMA: at least `min(16, CPUs)`, or `min(8, CPUs)` when 16 cost too much (section 5) | I/O queues of the archive controller, 1 to 48; they read the sealed data |
| `live_nvme.archive_queue_size` | 128; RDMA: 64 above 4 archive queues | Archive queue size, 2 to 128 |
| `live_nvme.archive_read_io_cap` | none | Cap on the archive I/O queues |

Sources: `remote_db.rs`, `nvmeof/mod.rs`, `tcp/live_client.rs`.

The open charges each ring 32 KiB plus 2 x 64 KiB, 40 MiB for 256 rings. An
open above the allowance fails.

## 2. Admission

`remote_db/pending_read/admission.rs`, `tidehunter-sync-core/src/admission.rs`:

- Each ring holds up to 64 KiB of blocks without asking (less when the budget
  is small). A call with more takes the rest from a byte gate before it takes a
  ring. The gate holds what the rings do not.
- The gate grants in arrival order. A read larger than the gate runs alone.
  With two or more owners, an owner that already holds bytes takes more only up
  to half the gate; a waiter held back by this rule can be passed by waiters of
  other owners.
- With two or more owners, each owner keeps `max_pending_reads / (4 x owners)`
  rings of its own (at least one when there are two rings per owner); the rest
  are shared. A page of several owners that finds no shared ring is split.
- A call that reaches its deadline leaves its ring with a reaper until the
  device completes, at most 30 s; then the process aborts.

So one slow or dead owner can hold the shared rings, its own rings and large
reads for that long, but not the other owners' own rings.

## 3. Rules

- `max_pending_reads` should cover the threads that read at once. More rings
  only hold memory; fewer make callers wait until their deadline.
- Keep the queue geometry unless a measurement shows queue slots are the limit.
- On RDMA, the archive queue count limits the reads of sealed data of one owner.
  A host that must use few queues sets `archive_io_queues`, or
  `archive_read_io_cap`; a low `queue_geometry.io_queues` alone does not.
- Each archive controller of 16 queues of 64 takes 16 queue pairs and 1,024
  queue entries on its owner, twice as many as 8 queues of 64.
- More than 16 archive queues come only with `archive_io_queues`. A host grants
  at most one queue per online CPU, and an explicit count must be granted in
  full: 48 needs a coordinator with 48 CPUs.
- With 3 owners, one archive shard each and the default write queues, irdma
  takes 32 queues of 64 (12,288 of 16,383 MRs). 48 of 64 is 1 MR too many: the
  open then plans 48 of 32 and logs the reduction. With
  `queue_geometry.queue_size` 64, 48 of 64 fits and leaves each writer 3 WAL
  subsystems. A queue holds in-capsule data of 16 KiB per entry on its owner,
  so 48 of 64 pins 48 MiB per owner and shard, 16 of 64 pins 16 MiB.
- A host or a target can grant fewer queues than asked. Without
  `archive_io_queues`, the coordinator takes the granted count if it is at
  least `max(queue_geometry.io_queues, min(8, CPUs))`, and logs it. With an
  explicit `archive_io_queues`, or below that count, the open fails: set
  `archive_io_queues` to the granted count, and `queue_geometry.io_queues` too
  if it is higher.

### Memory on a storage owner

A new RDMA queue pair needs contiguous memory on the owner: with irdma and
queue size 128, a 2 MiB block. An owner whose page cache fills memory can lack
one for a moment. The kernel then logs `nvmet_rdma: failed to create_qp
ret= -12` and the coordinator sees `Connection reset by peer` on the connect.
Raise `vm.min_free_kbytes` on the owner to keep such blocks free; no value is
measured here.

The coordinator retries a refused connect (`ECONNRESET`, `ECONNREFUSED`,
`ENOMEM`), with a backoff of 1 to 100 ms, and logs `live controller connect
refused, retrying` once per series:

- writes: at the first write, on a resume and when the writer moves to a new
  subsystem, until `connect_timeout_ms` passes or the coordinator lease ends;
  one write can do this twice, so set the database `timeout` above
  `2 x connect_timeout_ms`;
- the archive connects of an open, until `connect_timeout_ms` passes.

A refused connect of a read during operation is not retried: that read fails
with a transient error, and the database stays open.

## 4. Find the limit

- Network: keys/s x value size against the NIC rate.
- Coordinator CPU near 100 %: use fewer callers or more CPUs.
- Owner device: NVMe IOPS and latency.
- RDMA budget, below.

## 5. RDMA budget

A controller with `q` I/O queues, `p` poll queues and queue size `s` costs
`q + p + 1` QPs and `(q + p + 1) x s` MRs: an archive controller of 16 x 64
costs 1,088 MRs and 17 QPs, one of 8 x 64 costs 576 and 9. The open charges, for each owner,
its current controllers plus one spare and one archive controller per 1,024
archived files; and one reconnect controller (`tcp/live_archive.rs`,
`nvmeof/target_accounting.rs`). The controllers of the previous open are
deleted before the plan. The coordinator and each RDMA owner read `max_mr` and
`max_qp` from `ibv_devinfo -v` of the device with a GID of their address (the
weakest device when none names it, as on iWARP and InfiniBand), and keep one QP
back. The coordinator takes the device on its route to the first owner, so
reaching owners over a second card with smaller limits can exceed them. An RDMA
owner that cannot read its limits does not start. On irdma the limits are
16,383 MRs and 2,044 QPs. A TCP owner checks no budget.

Without `archive_io_queues` the plan takes 16 archive queues only when they fit
the coordinator and every owner, and leave each writer 3 WAL subsystems (the one
it writes, the next, and one more) or as many as 8 queues leave it. With 3
owners this is so at 1 archive shard each (6 subsystems, 7 with 8 queues) and
not at 3 shards each (8 queues keep 5 subsystems, 16 would leave 2).

Else it takes the plan of 8 queues. When that does not fit, the open shrinks the
queues only as far as needed: shallower archive queues down to 32, then fewer
archive I/O queues, then archive queues of 16, then fewer and shallower queues
of the current controllers. In both cases it logs `live archive budget gate
reduced the queues` with the reason. It fails only when one queue of 16 for
every controller does not fit.

The coordinator also applies each owner's limits, reported at the fence: a
smaller owner device gets fewer queues. An explicit `archive_io_queues` is not
lowered for an owner; the owner refuses what it cannot take.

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

The gate keeps as many archive queues as fit, and the writers get what is left.
With many archive shards this can leave an owner only its current subsystem and
one spare (2,048 WAL files) until a reopen: 2 instead of 23 subsystems for 2
owners with 34 shards each at write queues 4 x 32, and 2 instead of 5 for 1
owner with 24 shards at 4 x 128. The refusal is the `StorageFull` error above.
A smaller `archive_io_queues` or `archive_queue_size` leaves the writers more.
The default of 16 queues never leaves a writer fewer than 3 subsystems where 8
queues leave 3 or more, nor fewer than 8 queues leave otherwise.

Each open also bounds the writers so that the next open fits with everything
they write archived: what an open accepted can always be opened again. As the
archive fills the device, the limit falls to zero; the database then opens and
reads, and every write is refused, relocation and cell drops too, so nothing
in the database shrinks the archive. Only a device with more MRs, or fewer
owners per device, raises the limit again.

## 6. NVMe/TCP host settings

The engine changes no host setting. This section states what was measured; it
claims no best set of host settings. Set the application host setting before a
database serves load over NVMe/TCP.

### Application host: `nvme_tcp wq_unbound=1`

By default the kernel's `nvme_tcp` I/O worker of a queue is bound to one CPU.
Callers that keep that CPU busy starve it, and replies wait in the socket. In a
diagnosis run (three storage hosts, 4 KiB values, 64 callers, el9 5.14 kernel)
the unbound worker raised single reads from 242,000 to 440,000 per second and
lowered their p99 from 3.9 ms to 0.64 ms. In two full runs of the store
comparison, the same row was 270,000 per second without it and 362,000 with it.

The kernel reads the parameter when the module loads. Set it before the first
connection:

```text
# /etc/modprobe.d/nvme-tcp.conf
options nvme_tcp wq_unbound=1
```

On a running host, with no NVMe/TCP controller connected:

```sh
modprobe -r nvme_tcp && modprobe nvme_tcp wq_unbound=1
```

A later write to `/sys/module/nvme_tcp/parameters/wq_unbound` does not change
the workqueue, but the parameter then reads `Y`. When it reads `N`, the open of
a database over NVMe/TCP logs a warning; the open does not fail. The check
misses two cases: a parameter written later, and an open without sealed data on
a host that has not loaded `nvme_tcp` yet.

### Storage hosts: the 205 ms stall of large batches

Random batches of 64 keys can stall for 205 ms, the TCP retransmission
timeout. Cause: burst loss from the storage hosts. Measured on them:

- A cap of 3 Gbit/s per connection (the qdisc `fq` with `maxrate 3gbit`)
  removed the stalls in one diagnosis run. It also slowed single reads at 64
  callers, from 440,000 to 380,000 per second.
- Plain `fq` does not remove them: in a full run with it on every storage host,
  the p99 of random batches of 64 stayed at 206 ms.

The best storage host setting is not known, so none is advised.
