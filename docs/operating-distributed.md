
# Operating distributed Tidehunter

Settings and costs that matter when you run it. How it works, what it guarantees and how to start
it are in [distributed.md](distributed.md).

## Storage hosts

**Access times.** A storage node sets the no-access-time flag (`chattr +A`) on the WAL files it
prepares. Without it, reading a WAL file that is being written updates the file's access time, and
the read can then wait for the file system's journal: on ext4 a node took 1 to 2 s to adopt written
data, and puts waited for it. On a file system without the flag, mount the node's `root` with
`noatime`.

**Ports.** `s` is the slot of a database on the host, from 0 to `host.max_databases` - 1.

| Setting | What it is | Open it for the coordinator |
|---|---|---|
| `listen` | Control connections (TCP) | yes |
| `live_target_pool.public_service_base` + `s` | Values: the NVMe-oF port on `address` (TCP port, or RDMA service) | yes |
| `live_target_pool.commissioning_service_base` + `s` | The node's own NVMe/TCP connection to itself, on 127.0.0.1 | no |
| `live_target_pool.public_port_base`, `commissioning_port_base` + `s` | Numbers of `nvmet` ports in configfs, not network ports | - |

Keep both `nvmet` port number ranges free of other users of the kernel target.

## Coordinator hosts

With NVMe/TCP, set `wq_unbound=1` before the first connection, for example with
`options nvme_tcp wq_unbound=1` in `/etc/modprobe.d/`.

## Opening time

An open reads the log written since the index was last stored, and connects every sealed WAL file
that relocation has not deleted.

* In a run of many short sessions on two storage hosts, each open was about 0.5 to 0.6 s longer
  per 100 more WAL files (both hosts together, measured up to about 300 files). Most of that,
  about 0.4 s, was more log to replay; the files themselves cost about 0.2 s per 100.
* `storage.wal_file_bytes` sets how many files a given amount of data takes: 1 TiB is 1,024 files
  of 1 GiB. It is fixed when the database is created. Larger files mean fewer of them, and
  relocation frees space in larger steps, since it deletes whole files.
* The index is stored after a process has written `index.snapshot_written_bytes` of values
  (8 GiB by default), after an hour, and by relocation; closing the database does not store it. A
  process that stops before that leaves its writes to be replayed again by the next open. An
  application that restarts often can call
  `Db::force_rebuild_control_region()` after `open`: the next open then replays only what was
  written after that call.

## Relocation and SSD writes

Every pass writes the live values it keeps a second time. The bytes written to the storage SSDs
therefore grow with the number of passes, not only with the data you write.

* The application asks for passes (`start_relocation`). A pass frees at most
  `index.relocation_max_reclaim_pct` percent of each owner's log, and copies what is live in it.
* At 100 percent, each pass copies all live data below its target. In one 30 minute test with a
  pass every minute over about 4 GB of live data per host, each host's SSD took 139 GB, while the
  load wrote at most about 30 GB of new values to each.
* Ask for passes by the amount written (after every N bytes of new values) rather than by the
  clock: by the clock, the longer the same work takes, the more passes there are and the more is
  written. Fewer passes write less and keep more. In one application run on two storage hosts, a
  pass every 30 s wrote 1.99 bytes per stored byte and kept 1.36 bytes of disk per live byte; a
  pass after every 2.6 GB written wrote 1.34 and kept 2.07.
* With a pass after every N bytes written to a log, the log settles near its live data plus
  N × 100 / percent. Choose N from the space you can spare, as a share of the log rather than a
  fixed number.

## What a returned write means

It is in the page cache of a storage host, not on its disk, and after a crash the database is a
prefix of the write order. An application that records elsewhere that a write happened, for
example in a second database, should first call
[`Db::wait_confirmed_prefix`](distributed.md#waiting-for-earlier-writes). Call `flush` for what
must survive a power failure.
