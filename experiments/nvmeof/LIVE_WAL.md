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
  connects there first, for all ports of the card. A writer therefore sends one
  write of the advertised size past the end of the namespace, which the target
  refuses, before the first real write on a controller
  (`nvmeof/live_connect/inline.rs`). If the controller dies in it, most likely
  another port on the card takes less: the writer then limits the next
  controller's namespace disks, and under multipath their path disks, to 4 KiB
  per command, and logs a warning. The controller after that one tries 16 KiB
  again, and no limit is raised on a disk that stays: on a card that stays
  small every second connect loses one controller, which on a resume uses one
  of its attempts. The limit holds
  for reads too. A batch or value of N KiB then takes N/4 commands instead of
  one (64 KiB: 16), which costs throughput and CPU; not measured. To avoid it,
  run one engine version on an owner host and no other nvmet RDMA export with
  a smaller size. The counters are
  `tidehunter_nvmeof_live_inline_16k_proven_controllers_total`,
  `..._inline_below_16k_controllers_total` and `..._inline_fallbacks_total`.
- A path disk that a second controller of one subsystem adds to a capped
  namespace is limited only when the engine opens that controller. The engine
  keeps one controller per subsystem on a host; do not connect another by hand.
- The probe needs a device that sends four data segments in the capsule
  (irdma, mlx5). A `nvme reset` of a controller by hand reconnects its queues
  without a new probe; the engine never resets a controller.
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
