# Five-owner launch rehearsal: cloud-boundary map

## STATUS: NON-RUNNABLE

Commit `9353c8e9` is **marked non-runnable**. Do not execute the live path and
do not use the root steps below as a run instruction. `--dry-run` is the only
supported mode on this branch; the live path refuses with `NON_RUNNABLE`.

Two independent hard blockers make the one-kernel container design invalid for
the unchanged probes:

1. **`_route` rejects every peer.** All six guests share the host network
   namespace, so `ip route get <peer> from <source>` returns a `local` route on
   `lo` (or a local type), while `gcp_live_qualification._route` requires a
   unicast route on a non-loopback interface. The live pair qualification can
   never pass, and the address scheme cannot be made remote on one kernel.
2. **nvmet port ids are host-global.** The five owners concurrently create the
   same global configfs port ids: public/commissioning `1000-1009` and the
   headroom probe's `19001`. The first owner wins; the rest collide in the
   single `/sys/kernel/config/nvmet`. Separate kernels are required.

The unchanged probes need **isolated kernels**, i.e. six KVM VMs with their own
network namespace and nvmet configfs. The container roadmap is retained only as
a reference implementation for that port. Do not reduce the probes or invent
per-owner offsets to hide the collision.

Two defects found during review are fixed in this branch even though the path
stays marked non-runnable:

- teardown now removes and checks the actual guest containers
  (`bench-<run>-<index>`) as well as the driver, instead of filtering only the
  driver prefix;
- the rehearsal `snapshot` no longer writes the host-global
  `/proc/sys/vm/drop_caches`; it records `drop_caches_skipped` and the
  `cgroup_accounting` gap.

## Command

`--dry-run` prints the plan, the 70-cell matrix digest and the intended root
steps without touching a kernel object:

```
python3 experiments/gcp-rdma/rehearse_launch.py --dry-run --tag <tag>
```

The five-owner live command is refused before the engine worktree, seal or any
container:

```
python3 experiments/gcp-rdma/rehearse_launch.py --tag <tag>
# RehearsalError: this container launch rehearsal is marked NON-RUNNABLE: ...
```

The native twin's single-shot command remains refused with
`NATIVE_NON_RUNNABLE`; the supported path is the staged `N1`-`N3` plan below,
whose N2 drives the real `manual_campaign.run` against the fakes.

```
python3 experiments/gcp-rdma/rehearse_launch.py --campaign native-twin --dry-run
# live single-shot: refused; use --staged --only N1 / N2 / N3
```

The one-instance contract is exercised end to end by N1 (bootstrap) and N2
(fleet creation, campaign, cleanup).

The dry-run plan is still supported and prints the 68-cell native matrix
(`d4b8409215c91904e3655084caa630758d2d0d9942095e80bfc8ac41f67c7663`, ceiling
1612) with no root steps.

The intended (KVM) live sequence remains: detached engine worktree, tracked
seal at that commit, fake metadata/control plane, six isolated guests, real
`manual_campaign.run` through the 70-cell matrix, export, fleet delete and
scoped teardown.

## Staged, resumable plan

`--staged` runs risk-ordered stages, stops at the first failure, and writes a
receipt per stage (inputs digest + outputs) to `<work>/stage-receipts.json`.
A rerun reuses a passed stage only while its inputs digest is unchanged;
`--from <stage>` resumes, `--only <stage>` runs one stage, `--force` reruns a
passed stage, and `--dry-run` prints the plan with the reuse decision.

| Stage | Content | Kernel lock |
|---|---|---|
| S1 | seal all three campaigns; `admit_package(..., 'full')`; package/runtime inventory (`valkey-server`, Valkey RDMA linkage, `kv-research`, libs, `ib_read_lat`, `fio`) | no (build under `/tmp/th-cargo.lock`, 10g) |
| S2 | replay launch #2 pair diagnostics through `_admit_live_pair` and the PR #191 `prepared_live_client` binding; report reused vs re-derived fields | no |
| S3 | six real guest bootstraps in 2g containers with the fakes, package unpack, runtime install, pair probe skipped, receipt mint/admit against the S1 package | no |
| S4 | live qualification per owner, both tiers, real nvmet with the rehearse_kv per-owner port scheme | yes |
| S5 | risk-ordered cells: one per distinct shape/canary first, then the rest | yes |
| S6 | export, checkpoint uploads, delete, empty teardown | yes |
| N1 | solo native bootstrap; S3 pair receipt when present, else the declared `rehearsal-solo` receipt | no |
| N2 | risk-first lab smoke (64 KiB write-concurrent + cold-os-large), then the real `manual_campaign.run`: one-host fleet, guest bootstrap, `Controller.run` 68 cells with solo proofs/CPU intervals, checkpoint uploads, terminal export, `Compute.cleanup` | no |
| N3 | verify every terminal-export and checkpoint generation from the stopped store, remove the N1 guest, empty teardown | no |

S4-S6 take `/var/lib/th-reh/.kv-rehearsal.lock` and refuse a non-empty target
before starting. S1-S3 and N1-N3 do not take the kernel lock. N1-N3 run the
native twin only: one privileged 2 GiB guest through the real bootstrap, the
real campaign (the 68 cells run inside that guest under `Controller.run`), and
a teardown that owns only that guest. N1 uses a passed S3 five-owner receipt
when one exists; otherwise it mints a pinned `rehearsal-solo` receipt that
declares no evidence, `admissible_as_cloud_receipt: false`, and is admitted
only while `TIDEHUNTER_REHEARSAL_API` is set. The stage inputs include the
native harness and production file digests plus the upstream native receipt,
so a code change or a new N1 run invalidates N2/N3 instead of reusing stale
results.

Current findings (run against dcf14765):

- **S1 PASSED.** Seal at dcf built all three campaign roots; full-profile gate
  admitted the Valkey RDMA runtime; package manifest
  `06d8d1dc1191671568ab55b6a49d70fd401216d2e42d55dd2f1c61958ce1711f`.
  `valkey-server`, `valkey-cli`, `valkey-benchmark`, `kv-research`,
  `runtime/valkey-rdma.json` and the sealed libfabric are present; the launch
  image provides `ib_read_lat`, `ib_send_lat`, `fio`, `nvme` and `rdma`.
- **S2 FAILED as expected.** Launch #2 evidence
  (`bench-328ca80343ce475f`) predates PR #191 and contains no
  `prepared_live_client`; `_admit_live_pair` refuses with
  `prepared live owner identity missing or altered`. Reused fields: instance
  ids, RDMA addresses, owner launch/receipt, live proof and counters. Not
  re-derivable: the owner's prepared live client; it must be published by a
  new qualification guest. S2 cannot be made to pass by re-hashing evidence.
- **S3 bootstrap/worker-ready under a synthetic reference; receipt FAILED.**
  Six 2g guests ran the real gate, package unpack, preparation/bake, runtime
  install and worker-ready with the pair probe skipped. The runtime reference
  is a synthetic, unwritten object (generation `1`, zero SHA), not a pinned
  pair receipt; worker-ready therefore does not verify the live runtime gate.
  Receipt admission then failed because launch #2 evidence binds package
  `cc22f7d6...` while S1 sealed `06d8d1dc...`; a new seal needs a new pair
  qualification. S3 records `bootstrap: true`,
  `synthetic_runtime_reference: true`, `live_runtime_gate_verified: false` and
  both package digests.

S2 replacement (prepared, not run): five sequential pairs, each coordinator
+ owner in its own network namespace on a dedicated 198.18.<10+k>.0/24 bridge
with static .10/.11 addresses, so `ip route get <peer> from <source>` is a
unicast non-loopback route. `rehearse_pairs.sequence` runs the real pair + live
qualification, requires `prepared_live_client` for both transports/tiers,
calls `_admit_live_pair`, cleans all targets/controllers/hosts/ports, checks
the target is empty, then starts the next pair. `stage_s2` writes
`S2/pair-plan.json` and root steps; execution is deferred until the kernel
lock is free. RDMA uses rxe in each container namespace after
`rdma system set netns exclusive`; if that is not workable the executor uses
the TCP live probe and records the RDMA gap without changing the probe.

Consequence: S4 is blocked until a new pair qualification publishes
`prepared_live_client` and binds the S1 package. The staged harness stops at S2
in the ordered run; `--only S3` was run separately to exercise the bootstrap.

## Cloud boundary and fakes

| Cloud surface | Production caller | Rehearsal answer | Static gate |
|---|---|---|---|
| `metadata.google.internal` instance identity, project, zone, numeric ID, service account, token, `bench-*` attributes, disk listing | `gcp_image_prepare.metadata`, `gcp_api.metadata_token`, `gcp_worker.identify`, `gcp_qualify_bootstrap` recovery | `rehearse_fakes.MetadataTable` / `MetadataFleet`: one HTTP server on a distinct `127.0.0.X:80`, bound by each container's `/etc/hosts` (`--add-host`); guests share the host network namespace because nvmet listens in the initial namespace | `gate_image_boot`, identity checks in `verify_fleet`/`identify` |
| GCE Compute JSON API: policy create/describe/list/delete, instance create/describe/list/delete, disk describe/list/delete, operations, images, machine types, subnets, networks, network profiles, regional quotas | `gcp_manual_compute.Compute`, `gcp_manual_preflight`, `gcp_runtime.verify_fleet`, `gcp_qualify_bootstrap._pair`, `gcp_live_qualification._run`, `gcp_worker.admit_scratch` | `rehearse_fakes.FakeCloud` + `ControlPlane`: one state object answers both the driver's `gcloud` callback and the guests' HTTP `GoogleApi`; create starts the guest container | `gate_gce_placement`, `gate_image_boot`, `gate_irdma_nic` |
| IAM `testIamPermissions`, `generateAccessToken`, Cloud Resource Manager permissions, bucket permissions | `gcp_manual_preflight.permission_preflight`, `gcp_api.require_paid_credentials`, `delegated_token` | same `ControlPlane`; returns the requested permissions and a one-hour delegated token | `gate_image_boot` (preflight reaches the fake) |
| `gcloud auth print-access-token` | `gcp_api.local_token` | `rehearse_fakes.gcloud_shim`: a PATH `gcloud` that prints a rehearsal token | credentials gate in `manual_campaign.run` |
| GCS object store: immutable objects, generations, `ifGenerationMatch`, resumable uploads, SHA-256 metadata, listing | `gcp_api.ObjectStore`, `mailbox_exec`, `gcp_lease`, `gcp_budget`, `_stage`, `_collect`, `Controller.export` | `rehearse_store.Server` (the existing free store), unchanged production client | store unit tests, `test_rehearse_store` |
| GCE boot, image capture, local SSD, IRDMA NIC, systemd, CIQ IRDMA RPM, cloud nvmet module | hardware probes and `kernel_fix.install` | documented substitutes below | one gate per gap |

## Launch-chain functions

| Step | Production code | What runs in the rehearsal |
|---|---|---|
| Seal | `seal/seal.sh` -> `seal_prepare.py` -> `prepare.py`/`cloud_package.py` | real, at the detached engine commit; three campaign roots (`five-owner`, `perf`, `native-twin`), admission and dry-run maps, per-campaign surcharge (native <= 297) |
| Package admission | `manual_campaign._admit_package`, `prepare.cloud_package.admit_source`, `_check_snapshot` | real; the engine worktree is detached and clean at the seal revision |
| Budget/lease/quota | `gcp_budget`, `gcp_lease`, `gcp_manual_preflight.quota_preflight` | real against the store and the fake region quota |
| Placement | `Compute.create_policy`, `gcp_campaign.policy_body` | real `Compute` path against the fake policy API; the fake stores COLLOCATED/maxDistance=3 |
| Fleet creation | `Compute.create_vm`, `launch_spec`, `_ready_vm`, `_boot`, `admit_guests`, `_admit_boot_images` | real, including ownership, disk token, labels, metadata, expiry and boot-disk checks; the fake starts the container and returns RUNNING |
| Guest gate and package | `manual_campaign._gate`, `_release_gate`, real bootstrap steps | `rehearse_launch_guest.wait_gate` + `rehearse_guest.unpack_package`: the same identity-bound script checksum, runtime/package binding, source inventory and safe archive bounds |
| Guest qualification | `gcp_qualify_bootstrap.guest` (fleet mode), `_fleet_nvmet_fix`, `_bake`, `_fleet_pair`, `_pair` | real, with only the cloud-boundary probes substituted; preparation proof, pair barrier, cleanup and status are produced |
| Pair qualification | `_pair`: `ib_read_lat`/`ib_send_lat` servers, `valkey-server --rdma-bind --rdma-port`, `rdma -j resource show cm_id`, peer ready/done barriers, `gcp_image_qualify.guest` | real over `rxe0`: both perftest servers and Valkey RDMA server, the real client commands, the peer barriers and the diagnostic upload |
| Live qualification | `gcp_live_qualification.run` for rdma and tcp at `native` and `synchronous` | real kernel nvmet target and nvme initiator over rxe/tcp; real counters from `/sys/class/infiniband/rxe0` and `/sys/class/net/<dummy>`; real TLS capsule, owner receipt, crash recovery, fence and member transition |
| Receipt | `_admit_live_pair`, `gcp_image_receipt.make_receipt`, `gcp_image.admit_image`, `admit_nvme_transports`, `admit_abi` | real, with the `rehearsal` qualification profile: every reproducible `validate_pair` check remains; the declared gaps are exact and the receipt can never qualify a cloud image |
| Runtime | `_fleet_runtime`, `gcp_runtime.build_runtime_config`, `validate_runtime`, `serve`, `worker-ready` | real; the runtime carries the rehearsal nvmet identity |
| Campaign | `_suite`, `RemoteMailbox`, `gcp_runtime.execute_campaign`, `cloud_controller.Controller.run`, `_headroom` | real 70-cell matrix on five owners; the controller's transient units run through the local supervisor shim |
| Uploads/export | `Controller.checkpoint_case`, `Controller.export`, `_terminal_export`, `_collect` | real GCS JSON API path into the local store; exported tree lands in `output/` |
| Deletion | `manual_campaign._cleanup`, `Compute.cleanup`, `_cleanup_live_capsules` | real; fake instance/disk/policy delete stops the containers and proves absence |
| Teardown | `rehearse_kv.cleanup_plan`/`apply_cleanup`/`teardown_report` | scoped nvmet ports 1000-1009 and 19001, linked subsystems and hosts, containers, dummy link and rxe device; `teardown.json.empty` must be true |

## Guest startup mapping

The cloud guest runs `gcp_qualify_bootstrap.fleet_startup_script`, a bash script
that waits for the gate, unpacks the package, uses `systemd-run` for the
qualification module, waits for the runtime and starts the worker and idle
guard. `rehearse_launch_guest.py` runs the same Python steps in the same order:

1. `wait_gate` (same checksum and identity binding);
2. `unpack_package` (same archive, source and inventory bounds);
3. `gcp_qualify_bootstrap.guest(cfg, package)` in `fleet` mode;
4. `wait_runtime` and the same runtime/package binding check;
5. write `runtime.json`, start the recorded idle guard, run `gcp_worker.serve`.

The generated bash's systemd half is replaced by `rehearse_systemd.py`,
installed at `/usr/local/sbin/systemd-run` and `/usr/local/sbin/systemctl` in
each guest. It implements the exact `systemd_argv`/`unit_status` surface the
controller reads: unit name, `LimitNOFILE`, `LimitMEMLOCK`, `ControlGroup`,
`MainPID`, `ActiveState`, `SubState`, `Result`, `ExecMainStatus`, `RuntimeMaxSec`
and the accounting fields. It never powers off the host.

## Files

| File | Role |
|---|---|
| `rehearse_launch.py` | one command: outer seal/worktree/driver container and inner fake control plane + campaign + teardown |
| `rehearse_launch_guest.py` | per-guest entrypoint: gate, package, qualification, runtime, worker |
| `rehearse_launch_site.py` | guest-side cloud-boundary patches, installed by `sitecustomize` in every guest Python process |
| `rehearsal-harness/sitecustomize.py` | loads the patches in worker/controller/owner RPC subprocesses |
| `rehearse_fakes.py` | metadata servers, GCE/IAM/CRM fake, gcloud shim |
| `rehearse_systemd.py` | transient-unit supervisor shim |
| `Dockerfile.launch-rehearsal` | adds perftest, nvme-cli, fio and rdma-core to the guest-ABI image |
| `rehearse_guest.py` | extended with `unpack_package`; still the Sui rehearsal guest |
| `seal/` | the tracked seal imported from `ci/seal` |

Changes to production modules are narrow seams:

- `gcp_api.py`: `TIDEHUNTER_REHEARSAL_API` routes only Compute/CRM/IAM URLs to a
  loopback/private plain-HTTP endpoint; unset behaviour is byte-for-byte the
  cloud URL. The store endpoint seam already existed.
- `gcp_image.py` / `gcp_image_receipt.py`: a `rehearsal` qualification profile
  that requires the exact gap declaration and then runs the same
  `validate_pair` checks.
- `manual_campaign.py`: `rehearsal=` keyword, rehearsal fleet/runtime metadata,
  rehearsal nvmet proof branch.
- `gcp_runtime.py`: the guest-side rehearsal nvmet proof.

## Native twin

- Spec: `manual_campaign.native_twin_spec()`, 68 native cells, digest
  `d4b8409215c91904e3655084caa630758d2d0d9942095e80bfc8ac41f67c7663`,
  one-host `z4m-highmem-16` fleet, ceiling 1612 cents, compute 1315, surcharge
  <= 297.
- Staged path (supported): N1 starts one privileged 2 GiB guest under the same
  metadata/control fakes and local store and runs the real
  `gcp_qualify_bootstrap.guest` solo preparation (no pair). N2 then runs the
  **real cloud path**: `manual_campaign.run` with the native-twin spec and the
  `rehearsal` keyword (so `TIDEHUNTER_REHEARSAL_API` must be set), against the
  same fakes. The driver creates the one-host fleet, uploads the package and
  runtime, and the guest runs the real bootstrap and `gcp_worker.serve`;
  `gcp_runtime.execute_campaign` then runs `cloud_controller.Controller.run`,
  which executes all 68 cells through `run_case` with solo physical proofs and
  solo CPU intervals, uploads a checkpoint per case, exports the terminal
  receipt/archive/inventory, and `Compute.cleanup` deletes the instance (the
  fake stops and removes the guest container). N3 verifies the terminal export
  and every checkpoint generation from the stopped store, removes the N1 guest,
  and requires `teardown.json.empty`.
- N2 first runs the 64 KiB group-barrier write and the two cold-OS-large cells
  through the same sealed binary (lab runner, about a minute) as a risk-first
  smoke check; the reviewed matrix order itself is not changed.
- No RDMA modules, no dummy link, no rxe device, no nvmet ports, no kernel
  lock. Teardown owns only the guest container. Native stages use metadata
  addresses 127.0.0.50+ so they never collide with the five-owner driver's
  127.0.0.2-7.
- Image qualification: a passed S3 five-owner receipt is re-admitted against
  the original S3 store, preserving its generation, SHA-256 and both
  generation-pinned evidence objects, then re-minted into the campaign store.
  Without S3, N1 mints the declared `rehearsal-solo` document
  (`gcp_image.SOLO_REHEARSAL_PROFILE`): it binds the exact image, the sealed
  runtime manifest, the recipe hashes and the exact gap map, carries no
  evidence, is admissible only while `TIDEHUNTER_REHEARSAL_API` is set, and is
  never admissible as a cloud receipt (`admit_abi` also refuses to treat it as
  a physical guest record). This is the production seam the one-host path
  needed: a pair receipt cannot be produced by a one-host fleet.
- The guest executes the **harness worktree's** production modules, which carry
  the `TIDEHUNTER_REHEARSAL_API`/store routing, while it verifies and runs the
  sealed package artifacts. The S1 seal antedates the routing seam, so binding
  the guest to the sealed copies would send real Compute requests with a fake
  token. `sitecustomize` therefore fails closed: after installing the patches
  it requires the imported `gcp_api` to expose `rehearsal_api` and both
  endpoints to be set, and on any failure it terminates the process with
  `os._exit(97)` (a raised `RuntimeError` is swallowed by CPython's site
  machinery and would not stop the process). It also blocks egress in every
  patched Python process: `OpenerDirector.open` refuses any scheme other than
  `http` to loopback, a private address, `localhost` or
  `metadata.google.internal`. Negative tests cover the hard exit, blocked
  HTTPS, blocked public HTTP and permitted loopback.
- Rehearsal-only substitutions the one-host real path needs: the fake fleet's
  admitted addresses are RFC1918 (`10.128.0.x`/`10.129.0.x`) for the native
  campaign because `cloud_layout.validate_fleet` refuses a physical fleet on
  the 198.18/19 pair-bridge space; the observer spec rewrites those identities
  to loopback (`127.0.0.1`, `127.0.0.x`) so the monitoring containers and
  readiness probes bind a local address; the observer state's root-volume
  device check is replaced by the same owned state creation, because the
  container root is an overlay and the state is a root-volume substitute; the
  collector scope is raised to 300 s because a fresh Grafana database runs
  700+ migrations and registers 51 plugins on the shared host (the probes and
  evidence are unchanged). Collector and unit logs are kept in the observer
  state before a failed container is removed.
- Disk: the controller already removes each owned case database after
  confirmed client quiescence and retains it when shutdown is unconfirmed; the
  rehearsal does not prune case databases itself. It adds a before-cell guard:
  `free - estimate >= 100.5e9`, where a cold-os-large cell is estimated at 9e9
  and other cells at `keys x value_size x 1.2`; a cell that does not fit
  waits (60 s poll, up to 20 min) and then stops the run. The driver refuses to
  start N2 below 100.5e9 free.
- Run on the dcf14765 package with the lab cell runner: N1 passed (solo guest,
  `nvmet_guard` no mutators), N2 passed 68/68 in 34 min (2031 s cell time), N3
  passed 68 checkpoints with an empty teardown; no kernel lock was taken. The
  real `manual_campaign.run` path is the current N2.

## Host safety

- One machine-wide lock: `/var/lib/th-reh/.kv-rehearsal.lock`, acquired inside
  the privileged driver container before any kernel object exists.
- One scoped dummy link `reh<tag>` with the exact control and fabric /32s.
- One scoped `rxe` device created by the driver on that link; it refuses a
  pre-existing device and deletes only what it created.
- nvmet ownership is proved from the port side: ports 1000-1009 (public and
  commissioning on both transports) and the 135-controller headroom port 19001.
  Only subsystems linked from those ports and hosts linked from those
  subsystems are removed; a foreign link refuses the removal.
- The driver refuses to run if any rehearsal address already exists or if the
  interface already exists.
- The owner database is the loop ext4 image
  `/var/lib/th-reh/img/lab-ext4.img`. The image and the rehearsal trees live in
  the nested Btrfs subvolumes `/var/lib/th-reh` and `/var/lib/th-reh/img`,
  which no Snapper config covers, so a root snapshot pins neither the image nor
  the stores. `rehearse_kv.preflight` refuses an image inside a snapshotted
  subvolume and a run with less than `TH_DISK_FLOOR_GIB` (20 GiB) free on the
  backing filesystem; `experiments/gcp-rdma/provision_lab_image.py` creates or
  checks the image with the same preflight. The mount keeps loop discard and
  `fstrim /var/lib/th-reh/ext4` returns the freed ext4 blocks to Btrfs.
- `teardown.json` records containers, subsystems, ports, hosts, controllers,
  interfaces, owner storage, the rxe device and `empty`. A non-empty report
  fails the command.

## Root steps (KVM design only; not authorized on this branch)

Five-owner (currently non-runnable; KVM design only):

```
modprobe nvmet nvmet_tcp nvmet_rdma nvme_fabrics nvme_tcp nvme_rdma rdma_cm rdma_rxe
```

Native twin: **none**. It selects no RDMA backend, starts no nvmet target and
needs no module, dummy link or rxe device.

These are retained for the future isolated-kernel design. Confirm, before any KVM run:

- `/sys/kernel/config/nvmet` is a mounted configfs directory;
- `/dev/nvme-fabrics` and `/dev/infiniband/rdma_cm` are character devices;
- the loaded `nvmet` is the patched local build whose srcversion the driver
  reads (`D4BE96343C142F2DC876061` on the current machine);
- no `rxe0` exists and no `198.18.0.10-.15` or `198.19.0.10-.15` address is in
  use;
- `docker` can run privileged containers and the campaign images exist.

The driver does the rest as root inside its own container: dummy link, /32s,
`rdma link add rxe0 type rxe netdev reh<tag>`, containers, teardown.

## Expected wall time and resources

| Phase | Estimate |
|---|---|
| Seal (clean Cargo cache) | 20-40 min |
| Six guest preparations + reciprocal pair + live rdma/tcp at two tiers | 30-50 min |
| Headroom probe (135 controllers, five owners) | 5-10 min |
| 70 cells | 2.2 min/cell modelled = 154.0 min; expect 3-5 h over soft-RoCE |
| Export and teardown | 10-20 min |
| **Five-owner total** | **5-8 h** |
| **Native twin total** | **3-5 h** (194.6 min modelled, one host) |

Resources: 20 CPUs, 24-31 GiB RAM, 60-100 GiB free disk (the package, store,
guest data roots and exports), one `rxe` device, and the campaign images already
present.

Machine memory rule (2026-11-29): every container has a hard memory limit and
swap disabled. The driver and each guest run with `--memory 2g --memory-swap
2g`; the seal build and image build use 10g under `/tmp/th-cargo.lock`;
monitoring containers keep their production `--memory` and gain an equal
`--memory-swap`. The driver reads `memory.peak` from
`/sys/fs/cgroup/system.slice/docker-<id>.scope/memory.peak` for the driver and
every guest into `memory-peaks.json`, and an OOM-killed guest fails the run
with its peak and exit code recorded. `teardown.json` carries the peaks of any
leftover container. The controller advertises 16 GiB per owner/client; the
unit shim records those properties but does not reserve six such budgets on the
one host. This is a declared gap, not a silent override.

## Gaps and static gates

Every gap is declared in each guest diagnostic (`gcp_image.rehearsal_annotation`)
with `reproduced: false`, a substitute and the exact gate name. The receipt
carries the same gap map. A full cloud receipt cannot carry this profile, and a
rehearsal receipt cannot be admitted as a cloud receipt.

| Gap | Substitute | Gate | What the gate checks |
|---|---|---|---|
| `image_boot` | fake image describe with a rehearsal numeric ID; no boot | `gate_image_boot` | READY, numeric ID, selfLink ends with the exact image path |
| `gce_placement` | fake collocated policy | `gate_gce_placement` | `COLLOCATED`, `maxDistance=3` |
| `irdma_nic` | `rdma_rxe` on the scoped dummy link | `gate_irdma_nic` | device exists after fabric creation and port state is ACTIVE |
| (pair readiness) | `ib_read_lat -R` RDMA-CM listener | `gate_rdma_cm_listener` | a real perftest listener appears in `rdma -j resource show cm_id` on the rxe device |
| `local_ssd` | host filesystem directory | `gate_local_ssd` | writable data root; the guest evidence records the substitute |
| `docker_memlock` | recorded infinity | `gate_docker_memlock` | the shim returns `infinity` for `systemctl show docker` |
| `systemd` | local unit supervisor | `gate_systemd` | a real `systemd-run` shape exits, reports active/exited, LimitNOFILE=524288 and MainPID=0 |
| `ciq_irdma_rpm` | host RPM inventory without the CIQ package | `gate_ciq_irdma_rpm` | the host does not claim `kmod-idpf-irdma-` |
| `nvmet_fix` | local patched nvmet build | `gate_nvmet_fix` | local srcversion/build ID readable and different from the cloud candidate |
| `trace_ring` | per-case block-trace diagnostics recorded unavailable | `gate_trace_ring` | the host boot has no `trace_buf_size` reservation |
| `cgroup_accounting` | process IO from `/proc`; no per-unit systemd cgroup | `gate_cgroup_accounting` | the rehearsal process is not in a `kvcloud-` systemd slice |

Additional gate: `gate_monitoring_images` requires every image the controller
and guest bootstrap inspect (`gcp_image.required_containers()`), because a
missing observer image aborts the campaign after the fleet exists.

Non-reproduced behaviours, explicitly listed:

- GCE boot and the captured custom image (no VM, no image capture).
- Real IRDMA hardware and Falcon placement; rxe has no `hw_counters`, so only
  the `ib_pma` counter family can advance. `_delta` admits that set.
- GCE local SSD model/serial and the API scratch inventory.
- systemd as PID 1 and the systemd-managed Docker service.
- The CIQ `idpf`/`irdma` modules and RPM.
- The cloud nvmet candidate; the local kernel already runs its own patched
  build, and the driver records the cloud candidate only as a gap.
- The boot-time `trace_buf_size=4K` reservation; the host did not boot with it,
  so the startup trace-ring bound is recorded unavailable and per-case block
  trace diagnostics are allowed to report themselves unavailable.
- The per-unit systemd slice cgroup. `snapshot` still reports the real
  `/proc/<pid>/io`, diskstats, vmstat and CPU counters, but `cgroup` is null
  with the gap note instead of a fabricated slice hierarchy.
- Six VMs' independent memory/CPU budgets; the single host runs all roles.
- The TCP live qualification is recorded under
  `qualification/rehearsal-live-tcp/` and is deliberately excluded from
  `live_nvmeof`, because the reviewed 70-cell spec selects RDMA only and
  `_admit_live_pair` requires the receipt to name exactly the selected
  transports.

## What is unit-tested without kernel objects

`test_rehearse_launch.py` (17 tests) covers:

- the fake `gcloud` dict-flag round trip against `gcp_manual_compute._dict_flag`;
- a real `launch_spec` create parsed by the fake, with the exact instance,
  disk, token, labels, metadata, NIC and scratch identities the production
  ownership predicates read;
- describe/list/delete/operation and preflight views;
- the HTTP Compute/CRM/IAM/storage surfaces through the production
  `GoogleApi`, including delegated token mint and bucket permissions;
- the unset-env cloud URLs and the refusal of a public rehearsal endpoint;
- the exact rehearsal annotation and its refusal when tampered;
- the systemd shim's exit, NOFILE, stop, runtime bound and poweroff refusal;
- the 70-cell plan and the teardown scope for all ports and both transports.

`test_rehearse_guest`, `test_rehearse_store`, `test_gcp_live_qualification`,
`test_runtime`, `test_gcp_lifecycle` and `test_manual_campaign` still pass.

The live rehearsal is not run here and must not be run from this branch: the
machine-wide kernel lock is held by another agent, and the container design is
marked non-runnable above. `--cells` accepts only `all`/`60`; a shortened matrix
would not be the reviewed campaign. The next action is the KVM port, not an
owner run of this code.
