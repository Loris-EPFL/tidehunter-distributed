# Live owner WALs over NVMe-oF

This path writes the final Tidehunter WAL file of each owner through a Linux
nvmet target. It is distinct from the sealed-image experiment in
[README.md](README.md). Neither an accepted configuration nor an ordinary-file
test proves a kernel or RDMA path.

The [distributed architecture](../../docs/distributed/ARCHITECTURE.md)
describes writes (section 2), durability (3), reads (4), recovery (5) and fence
(6). This page holds the target rules, the source map and the timing counters.
Paths below are under `tidehunter/src/distributed/` unless they start with
another directory.

## Leased writes

The coordinator leases an extent of an owner WAL file, writes complete frames
into it and confirms each frame when its write completes. It reports the
written prefix to the owner (`AdoptLiveExtent`); the owner checks the frames,
publishes them to its frontier and syncs them. The reply carries a running
CRC-32 over the frame CRCs, which the coordinator compares with its own. The
next extent is leased before the current one is full (`PreleaseLiveExtent`).

## Target rules

- A namespace is a WAL file exported with `buffered_io=1`
  (`nvmeof/live_target.rs`). A completed write is in the owner host's page
  cache. The initiator opens the block device with `O_DIRECT`
  (`nvmeof/live_namespace.rs`), which does not bypass the target's page cache.
- An owner asks for 16 KiB of in-capsule data on its public RDMA port, so a
  write up to that size needs no RDMA READ (`nvmeof/live_target.rs`). The
  kernel sizes the receive buffers of one RDMA card after the port that
  connects there first. The owner therefore keeps the kernel default (4 KiB)
  when another RDMA port in configfs has another size. It cannot see a smaller
  port that is created after its own: if such a port connects while the owner
  has no queue on the card, writes above 4 KiB fail and the controller reports
  a fatal error. No write is confirmed falsely. On one card, run one engine
  version and no other nvmet RDMA export with a smaller size.
- One subsystem holds up to 1,024 files (`nvmeof/live_storage.rs`
  `FILES_PER_SUBSYSTEM`).
- There is no target journal. A restarted owner scans the configfs objects of
  its NQN scope, seals and disables every enabled namespace and removes what it
  owns. An `flock` stops two processes from scanning the same objects
  (`nvmeof/live_target.rs`).
- The data path trusts its initiators: an authorized controller can change
  namespace write protection. NQN lists are not authentication.
- After an owner restart, a final target shutdown is refused until a
  coordinator fences the owner, which seals the latest epoch.

## Source map

| Source | Responsibility |
|---|---|
| `frame.rs`, `group.rs`, `group/packed.rs` | Log frames, the batches of a frame and packed page writes. |
| `storage.rs`, `storage/` | Extent adoption, durable frontier, recovery, seals and retirement. |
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
unavailable, not zero latency (`nvmeof/live_prometheus.rs`).

Submission-to-completion spans include initiator scheduling, kernel work,
fabric, target execution and storage. They are not pure transport time. A
`delivery` mean needs both the sum and its sample count.
