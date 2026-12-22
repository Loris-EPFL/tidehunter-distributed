# Live owner WALs over NVMe-oF

This path writes the final Tidehunter WAL file of each owner through a Linux
nvmet target. It is distinct from the sealed-image experiment in
[README.md](README.md). Neither an accepted configuration nor an ordinary-file
test proves a kernel or RDMA path.

The [distributed architecture](../../docs/distributed/ARCHITECTURE.md)
describes the write path (section 2), durability (section 3), reads (section 4)
and recovery (section 5). This page holds the target rules, the source map and
the reading of the timing counters. Paths below are under
`tidehunter/src/distributed/` unless they start with another directory.

## Leased writes

The coordinator leases an extent of an owner WAL file, writes complete frames
into it, and confirms each frame when its write completes. It reports the
contiguous written prefix to the owner (`AdoptLiveExtent`); the owner records
those frames and its syncer makes them durable. With `lease_ahead` (default
on) the coordinator leases the next extent before the current one is full
(`PreleaseLiveExtent`).

`polled_writes` (default off) makes the writer ring use IOPOLL. It needs
`queue_geometry.poll_queues >= 1` (`tcp/live_client.rs:350`).

## Target rules

- A namespace is a WAL file exported with `buffered_io=1`
  (`nvmeof/live_target.rs:877`). A completed write is in the owner host's page
  cache. The initiator opens the block device with `O_DIRECT`
  (`nvmeof/live_namespace.rs:287-291`), which does not bypass the page cache of
  the target.
- One subsystem holds up to 1024 files (`nvmeof/live_storage.rs:27`).
- There is no target journal. Recovery scans the configfs objects of the
  owner's NQN scope, seals every enabled namespace, disables it and removes
  every owned object before the target is commissioned again. An `flock` on the
  scope stops two processes from scanning the same objects
  (`nvmeof/live_target.rs:1-16`).
- The data path assumes trusted, non-Byzantine initiators: an authorized
  controller can change namespace write protection
  (`nvmeof/live_target.rs:13-16`). NQN lists are not cryptographic
  authentication.

## Source map

| Source | Responsibility |
|---|---|
| `group.rs`, `group/packed.rs` | Complete-group encoding, decode and packed page writes. |
| `storage.rs`, `storage/leased_member.rs` | Extent adoption, durable frontier, recovery, member resolution and retirement. |
| `nvmeof/live_storage.rs` | Extent and pinned-location data types. |
| `nvmeof/live_target.rs` | Owned configfs lifecycle, fencing and restart reconciliation. |
| `nvmeof/live_namespace.rs`, `live_connect.rs`, `live_pool.rs`, `live_io.rs` | Verified block devices, controller ownership and bounded `io_uring` I/O. |
| `tcp/live_control.rs`, `live_client.rs`, `live_read.rs`, `live_recovery.rs` | Authenticated metadata, frame writes, member reads and payload recovery. |
| `tcp/control.rs`, `tcp/inventory.rs` | Owner authority, persistence and target publication. |
| `remote_db.rs`, `remote_db/pending_read/direct.rs` | Dispatch, direct reads and controller ownership. |
| `nvmeof/live_metrics.rs`, `live_prometheus.rs` | Counters and Prometheus collection. |
| `benchmarks/kv-research/src/backends/tidehunter/live_qualification.rs` | Component and kernel operation and crash-recovery qualification. |
| `experiments/gcp-rdma/gcp_live_qualification.py`, `gcp_qualify_bootstrap.py`, `manual_campaign.py` | Two-host transport qualification and cloud lifecycle. |

## Timing interpretation

The Prometheus names start with `tidehunter_nvmeof_live_`. Timing sums are in
seconds and have explicit sample counters. A timing with zero samples is
unavailable, not zero latency (`nvmeof/live_prometheus.rs:548`).

Submission-to-completion spans include initiator scheduling, kernel work,
fabric, target execution and storage. They are not pure transport time. A
`delivery` or in-flight mean needs both the sum and its sample count.
