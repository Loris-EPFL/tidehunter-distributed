# Fair benchmark cloud launch plan

Status 2026-12-11. Update branch `feat/fair-launch` on `eb592a4b` (PR #289);
the launch checkout is `scratch/W4/e2a-measurement` at clean `eb592a4b`. No GCP
resource was created. `gcloud` auth is active (read-only checks only).

## 1. What is ready

- `fair_campaign.matrix("cloud")`: the full approved Q1-Q6 matrix, 1,118 cells
  (Q3 closed/open reads with sealed datasets, Q4 memory-matched, the frame
  packing arm). Every distributed cell has its native twin on the same
  `z4m-highmem-16` host type; the replay builder now takes the cell's
  repetitions and minimum window (`cloud_campaign.make_run_config`), so the
  cloud replay uses 60 s and the desktop keeps 15 s.
- `fair_campaign.plan(<profile>)`: prices every fleet and window through the
  route's own `manual_campaign.reservation_quote`. It prints the order, the
  cells, the reservation, the estimated USD, the ceiling USD and the budget
  decision. It validates the matrix, twin parity and pack parity before it
  prints.
- The pack arm (distributed only): `frame_packing: "pack"` on the pack cells,
  absent everywhere else. It mirrors the Off put-new cells at 64 B and 1 KiB:
  Q1 c1/c4/c8/c16 and the Q2 put-new-64 ladder, owners 1 and 5 where the Off
  cell exists, same repetitions. 40 pack cells in `cloud`, 12 in `cloud-fit`.
  A pack cell has no twin; the Off control's twin is its comparison. Parity
  proves only `frame_packing` differs.
- Budget: `budget.json` gained a `fair` block (cap USD 300, watch stop USD 290,
  spent 0). The campaign-B block is untouched.
- One standard package serves every window. Distributed windows are
  `standard-with-live-nvmeof`; one-host windows are `native-twin` with
  `owner_hosts: 0`. `prepare.py --spec <a distributed window spec>` therefore
  builds the standard seven-backend package, and no focused package is needed.

## 2. Dry run

Command (read-only):

```sh
python3 experiments/gcp-rdma/manual_campaign.py --dry-run --fair \
  --fair-profile cloud-fit
```

Outputs are in `dry-run/cloud-fit.txt` (text, every cell in order) and
`dry-run/cloud-fit-plan.json`. The full approved matrix does not fit:
**USD 673.69 estimated**, 1,118 cells; the guard refuses to start window 8
(`fair_cloud_mem_5`): USD 282.21 estimated + USD 120.84 ceiling > 290.
Regenerate the full plan JSON with `fair_campaign.plan("cloud")` (the command
is in section 4).

### `cloud-fit` (selected launch)

| # | fleet | hosts | owners | SSD/host | reserve h | modeled h | estimate USD | ceiling USD | cells |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | `fair_cloudfit_mem_1` | 2 | 1 | 1 | 5 | 4.23 | 40.15 | 40.29 | 67 |
| 2 | `fair_cloudfit_mem_1` | 2 | 1 | 1 | 2 | 0.18 | 7.52 | 16.12 | 1 |
| 3 | `fair_cloudfit_mem_2` | 3 | 2 | 1 | 5 | 3.33 | 49.29 | 60.42 | 48 |
| 4 | `fair_cloudfit_mem_5` | 6 | 5 | 1 | 5 | 3.54 | 103.57 | 120.84 | 52 |
| 5 | `fair_cloudfit_q4_5` | 6 | 5 | 1 | 2 | 0.11 | 20.79 | 48.34 | 2 |
| 6 | `fair_cloudfit_mem_native` | 1 | 0 | 1 | 5 | 4.22 | 20.03 | 20.15 | 112 |
| 7 | `fair_cloudfit_mem_native` | 1 | 0 | 1 | 5 | 3.76 | 18.18 | 20.15 | 44 |
| 8 | `fair_cloudfit_q4_native` | 1 | 0 | 1 | 2 | 0.07 | 3.32 | 8.07 | 2 |
| | **total** | | | | 31 | | **262.85** | **334.38** | **328** |

Per question (cell time only, no window overhead): Q1 248 cells / 31.8 host-hours /
USD 128.86; Q2 36 / 5.0 / USD 20.40; Q4 4 / 0.7 / USD 2.98; Q5 16 / 1.0 /
USD 4.04; Q6 24 / 10.3 / USD 41.44.

Reserved host-hours 83.0. The estimate is the modeled time at the reviewed
price (USD 3.287109973 per host-hour, 14500/11834 compute-to-ceiling ratio).
The 290 stop uses the estimate: `estimated spent + window estimate <= 290`.
The route's own gate uses the reservation ceiling and the same stop:
`spent_usd + this window's ceiling <= min(cap, stop) = 290`, so a full overrun
of a started window cannot cross 300; 300 is the absolute cap that no admitted
window can reach. The dry run calls the same two rules per window. Windows are
ordered so that each large-ceiling window starts while the estimate is low;
`cloud-fit` leaves the margin shown by the `fits` line.

### Deviations from the approved plan, with numbers

The approved plan does not fit USD 300. The selected `cloud-fit` removes:

- Q3 (sealed 0.5x/2x/4x host-RAM datasets): 42 cells, 104.4 host-hours,
  **USD 420.33 estimated**. The live NVMe-oF route cannot own a sealed dataset
  (`cloud_controller.require_supported_nvme_route`), and no fleet harness
  prepares one per fleet; emitting these cells would fail mid-fleet. Q3 is
  costed in `dry-run/cloud-plan.json` under `family: q3` and is not emitted
  into any launch spec.
- Q1 repetitions 3 to 1, and Q1 fan-out c1/c4/c8/c16 to c1/c8. This is the
  remaining cost cut that brings the launchable plan to USD 262.85.

The pack arm adds 12 cells, 4.0 reserved host-hours and USD 14.84 estimated
in `cloud-fit` (40 cells in the full matrix); the dry run prints this exact
`pack_delta`. It is included; nothing was cut to fit the arm.

**The full approved matrix at USD 673.69 is over the cap. Approve the cut
above, or raise the cap, before launch.**

## 3. Budget guard

Code:

- `budget.json` `fair` block: cap 300, watch stop 290, spent 0.
- `fair_campaign.admit_window` (`experiments/kv-comparison/fair_campaign.py`):
  refuses a window when `spent + window estimate > 290` (stop starting cells)
  and when `spent + window ceiling > 300` (tear-down bound).
- `fair_campaign.estimated_cents`: modeled window time + 45 min fleet overhead,
  at `budget.json` prices.
- `fair_campaign.admit_window_budget` (called by the wrapper and by `run()` for
  every `fair_*` spec): a fair window must carry its own `budget_document`;
  the document's `watch_stop_usd` must equal 290; `spent_usd` must not be below
  the plan's cumulative estimate for that exact window (same spec and same
  skip set). A missing document, a stop of 495, or a lower spend is refused
  before any output directory, lease or reservation exists. Campaign B's
  document is never a fallback for a fair window.
- `manual_campaign.admit_campaign_cap` / `admit_planned_cap`: the same gate
  with the fair budget document.
- `run-focused-gcp-campaign.py`: loads `go['budget_document']` and passes it to
  both gates. It refuses before the output directory, lease or reservation.
- `manual_campaign.run`: repeats the gate before any resource exists.
- `gcp_lease.acquire`: one active fleet per run and the aggregate reservation
  ceiling; `gcp_budget.reserve` and `gcp_budget.record_spend` hold the
  conservative GCS ledger.
- VM lifetime: each instance carries `terminationTime = window deadline` and
  `instanceTerminationAction = DELETE`; `run_campaign` deletes the fleet and
  verifies deletion, then releases the lease. A window that reaches its
  deadline is torn down by construction.

Before each window, update its `-budget.json` `campaign.spent_usd` with the
estimated spend of the finished windows (sum of their elapsed fleet time at the
same price). The dry-run GOs carry the plan estimate; the launch must use the
measured elapsed value, which is what `budget-report.json` and the launcher
control logs record.

## 4. Launch sequence

Prerequisites (all must be true):

1. `w4/e2a-measurement` is at `eb592a4b` (write EIO retry, frame counters and
   `frame_packing`, the fair matrix, the pack fixes); the launch checkout is
   clean at that commit.
2. `gcloud auth` is valid on the launching host (checked: `loris.tran@epfl.ch`,
   project `mysten-research`).
3. The guest image is READY and its ID matches the GO (checked below).
4. The sealed package for `eb592a4b` is on the launching host (built below).

Build the package on the desktop from a clean checkout of the merged branch
(`eb592a4b`), then copy it to the launching host. The launch checkout is
`scratch/W4/e2a-measurement` at clean `eb592a4b` on branch
`w4/e2a-measurement`: `_check_snapshot` compares its HEAD, branch and inventory
with the package source admission.

```sh
# desktop, clean clone at eb592a4b on branch w4/e2a-measurement
python3 experiments/gcp-rdma/prepare.py --engine "$PWD" --revision eb592a4bde4ffee7af86b24d9eee79df55e2c45e \
  --output "$HOME/th/fc/package" --spec /tmp/fair-window-01-spec.json \
  --deadline 7200 --build-container tidehunter-gcp-build \
  --nvmet-fix-prefix "$HOME/th/seal/inputs/nvmet-fix-prefix"
# the build container gets --cpuset-cpus 0-4,6-12,16-20,22-28 (docker update watcher)
scp -r "$HOME/th/fc/package" <launch-host>:/home/hybr1d/th/fl/package
```

The window-01 spec is the first distributed `cloud-fit` window
(`standard-with-live-nvmeof`, 68 cells); every window runs on its standard
package. Record `package-receipt.json` (`sha256`, `manifest_sha256`,
`source_sha256`, `binary_sha256`), `package/manifest.json`
(`source_tree_sha256`) and the binary digest.

The template is built from the receipt (`/home/hybr1d/th/fl/template.json`):

```json
{
 "repo": "/home/hybr1d/Desktop/PDM/TideHunter/scratch/W4/e2a-measurement",
 "config": {
  "bucket": "mysten-research-bench-artifacts",
  "candidates": [{"network_profile": "projects/mysten-research/global/networkProfiles/us-central1-a-vpc-falcon",
                  "ordinary_subnet": "projects/mysten-research/regions/us-central1/subnetworks/default",
                  "rdma_subnet": "projects/mysten-research/regions/us-central1/subnetworks/falcon-rdma-us-central1-a",
                  "zone": "us-central1-a"}],
  "image": "", "image_qualification": null, "machine_type": "z4m-highmem-16",
  "max_distance": 3, "project_id": "mysten-research", "project_number": "514867804006",
  "service_account": "bench-guest@mysten-research.iam.gserviceaccount.com", "version": 1},
 "package_dir": "/home/hybr1d/th/fl/package",
 "revision": "eb592a4bde4ffee7af86b24d9eee79df55e2c45e",
 "wheels": [
  {"path": "/home/hybr1d/th/seal/seal-9a577802/preparation-assets/PyYAML-6.0.2-cp310-cp310-manylinux_2_17_x86_64.manylinux2014_x86_64.whl",
   "sha256": "ec031d5d2feb36d1d1a24380e4db6d43695f3748343d99434e6f5f9156aaa2ed"},
  {"path": "/home/hybr1d/th/seal/seal-9a577802/preparation-assets/PyYAML-6.0.2-cp311-cp311-manylinux_2_17_x86_64.manylinux2014_x86_64.whl",
   "sha256": "3ad2a3decf9aaba3d29c8f537ac4b243e36bef957511b4766cb0057d32b0be85"},
  {"path": "/home/hybr1d/th/seal/seal-9a577802/preparation-assets/PyYAML-6.0.2-cp312-cp312-manylinux_2_17_x86_64.manylinux2014_x86_64.whl",
   "sha256": "80bab7bfc629882493af4aa31a4cfa43a4c57c83813253626916b8c7ada83476"}],
 "base_image": "projects/mysten-research/global/images/bench-img-3012611b9ce24218-image",
 "base_image_id": "1937849582956621267",
 "rdma_device": "irdma0",
 "qualified_package": {
  "sha256": "f0e81a2d3ad09313f0dfb4572adeb5761916d7dfa3670800ee88b5224d0fa992",
  "manifest_sha256": "f0b806b6abdce1b09375225040350abb607839c801f620ce1d1f8cd95d3be695",
  "source_sha256": "cdb2b575ff817e5e418a7803a7ad62872c374ee59b4eb317482bd21be004970c",
  "binary_sha256": "5d3f8dc1d8c0b4a9f43b78888f4ff460ea645d4f3526a65043405d0f0c13e03e"},
 "source_tree_sha256": "c1fa806b283432a64d4c8f52acc595b20f4d9a6f85a78f5094b697c0ddaa052d",
 "output_root": "/home/hybr1d/th/fl/out"}
```

Emit the launch files (run on the desktop from `~/th/fc/final`; the paths are
the launch host's):

```sh
python3 experiments/kv-comparison/fair_campaign.py --profile cloud-fit \
  --emit-launch /home/hybr1d/th/fl/launch \
  --launch-template /home/hybr1d/th/fl/template.json
```

The template holds `repo` (`scratch/W4/e2a-measurement`), `config` (the
reviewed campaign-B configuration below), `package_dir`,
`revision eb592a4bde4ffee7af86b24d9eee79df55e2c45e`, `wheels` (the three
PyYAML wheels with full digests),
`base_image`, `base_image_id`, `rdma_device irdma0`,
`qualified_package` and `source_tree_sha256` from the package receipt, and
`output_root /home/hybr1d/th/fl/out`. `emit_launch` writes `plan.json`,
`launch-order.json`, one `NN-<fleet>-spec.json`, one `NN-<fleet>-budget.json`
and one `NN-<fleet>-go.json` per window. The GO stays `"DRAFT"`; only the
owner changes it to `"AUTHORIZED"`.

Per window, make the exact package root and launch **from the launch checkout**
(`scratch/W4/e2a-measurement`, clean at `eb592a4b`):

```sh
mkdir -p /home/hybr1d/th/fl/launch/package-roots
cp -al /home/hybr1d/th/fl/package /home/hybr1d/th/fl/launch/package-roots/NN-<fleet>
cp /home/hybr1d/th/fl/launch/NN-<fleet>-spec.json \
   /home/hybr1d/th/fl/launch/package-roots/NN-<fleet>/spec.json
cd /home/hybr1d/Desktop/PDM/TideHunter/scratch/W4/e2a-measurement
python3 experiments/gcp-rdma/run-focused-gcp-campaign.py \
  --go /home/hybr1d/th/fl/launch/NN-<fleet>-go.json
```

The GO files are `"execution_status": "DRAFT"`. The owner changes a GO to
`"AUTHORIZED"` immediately before its window; the wrapper refuses otherwise.
The package root must contain `package/`, `package-receipt.json` and
`qualification/`; the copied `/home/hybr1d/th/fl/package` holds exactly those.

Monitoring during a window:

```sh
gcloud compute instances list --project mysten-research \
  --filter='name~^bench-' --format='value(name,status,zone,machineType)'
tail -f /home/hybr1d/th/fl/out/NN-<fleet>-control-log/*.json 2>/dev/null
python3 -c "import json; s=json.load(open('/home/hybr1d/th/fl/out/NN-<fleet>/state.json')); print(s['phase'], s.get('children',{}).get('fleet',{}).get('phase'))"
```

`full-result.json` in the window output is the terminal record; the coordinator
receipt is `campaign-receipt.json`. Any failed cell in a window aborts that
window; the plan's `skip_case_ids` sets the window's cells.

Order: windows 1 to 8 in `launch-order.json`. Window 1 mints the full image
receipt. Before the first native window, copy that reference into every native
GO:

```sh
python3 - <<'PY'
import glob, json
result = json.load(open('/absolute/path/fair-output/01-<fleet>/full-result.json'))
reference = result['image_qualification']
for path in glob.glob('/absolute/path/fair-launch/*-native-go.json'):
    go = json.load(open(path))
    go['arguments']['config']['image_qualification'] = reference
    go['arguments']['config']['qualification_profile'] = 'full'
    json.dump(go, open(path, 'w'), indent=2, sort_keys=True)
PY
```

The first distributed window is standard-with-live-nvmeof, so
`gcp_image_receipt.make_receipt` mints the default `full` profile, which the
one-host windows require.

`manual_campaign.run` admits the full receipt for a native window and checks
its runtime SHA-256 against the package manifest and its image against the
boot image.

After every window: read `full-result.json`, `budget-report.json`,
`campaign-receipt.json`, and update the next window's `spent_usd`.

## 5. Evidence and kernel checks per host

Per window and host, after the window:

- Kernel: `journalctl -k --since "<window start>"` must have 0 lines matching
  `Bad page|BUG:|Oops|general protection`; record the count of `Internal Error`
  lines (must be 0; a non-zero count fails the window).
- Case artifacts for every cell: `summary.json`, `samples.csv`, `manifest.json`,
  `thread-cpu.json`, `measurement-read-evidence.json`, and for time-bound cells
  `rate-trace.csv` and the steady-state verdict.
- CPU per operation: `thread-cpu.json` (coordinator, every owner, native
  process) next to every rate.
- Native residency: `measurement-read-evidence.json` Value-WAL resident
  fraction at the measurement end gate.
- Relocation: `cloud_campaign.RELOCATION_EVIDENCE` is the single source. It is
  identical on native and owner value WALs (`WalBased`, 5 % reclaim, 15 %
  index occupancy, 64 GiB stripe, no cell requests a pass); the coordinator
  index alone uses the hybrid default. It is written in every row of
  `comparison.csv` (`relocation` column).
- Write shape and space (`comparison.csv` columns):
  - distributed: `leased_bytes / payload_bytes` (write amplification),
    `leased_frame_encoded_bytes` and `block_padding_share`,
    `leased_payload_bytes` and `total_amplification`, `frame_members_mean`,
    `frame_batches_per_frame`, `frame_inflight_mean`,
    `leased_packed_overlapped_writes` and `packed_overlap_share` (packed pages
    written while an older page write was in flight) (measurement-window
    deltas from `measurement-read-evidence.json`), and the three frame-shape
    histograms from `live_nvmeof_histograms.buckets`
    (`leased_frame_member_buckets`, `leased_frame_batch_buckets`,
    `leased_frame_last_block_buckets`).
  - native: `native_logical_wal_bytes / payload_bytes` from
    `native-wal-evidence.json` (sampled on every write twin),
    `native_wal_file_bytes` (Value-WAL registered files) and
    `space_amplification` = that / payload.
  - **Gap:** the distributed owner Value-WAL on-disk bytes have no end-gate
    probe. The CSV states `space_amplification_gap` for those rows; do not
    read the logical leased bytes as on-disk bytes.
- Pack arm: report both arms per value size, fan-out and owner count, with the
  Off control's native twin beside them; `frame_packing` is in every row.

## 6. Teardown

Each run's cleanup verifies instance and disk deletion and releases the lease;
`cleanup-receipt.json` is the proof. After the last window:

```sh
gcloud compute instances list --project mysten-research \
  --filter='name~^bench-' --format='value(name,status,zone)'
gcloud compute disks list --project mysten-research \
  --filter='name~^bench-' --format='value(name,status,zone)'
gcloud compute resource-policies list --project mysten-research --region us-central1
```

All three must be empty for the fair run IDs. Do not touch `fi-f17-*` or the
`skiplist-experiments` resources: they are not this campaign.

## 7. Verified artifacts and digests

Live read-only checks on 2026-12-11 (project `mysten-research`, account
`loris.tran@epfl.ch`):

- Image `projects/mysten-research/global/images/bench-img-3012611b9ce24218-image`
  is **READY**, numeric ID `1937849582956621267`, 80 GiB boot disk, created
  2026-11-02. It is reused, not rebuilt.
- `z4m-highmem-16` in `us-central1-a`: 16 vCPU, 124,928 MiB RAM, one bundled
  NVMe local SSD with one partition (14,000 GiB, `CLOUD_LOCAL_SSD_GIB`).
- Quotas in `us-central1` (limit / usage): CPUS 5000 / 4; INSTANCES 24000 / 3;
  IN_USE_ADDRESSES 2300 / 2; LOCAL_SSD_TOTAL_GB 9.22e18 / 0; DISKS_TOTAL_GB
  204800 / 0. The largest fleet (6 hosts) needs 96 vCPU, 6 instances,
  12 addresses, 84,000 GiB local SSD and 480 GiB boot disk. Headroom is ample.
- Network inputs: profile `us-central1-a-vpc-falcon`, subnets `default`
  (10.128.0.0/20) and `falcon-rdma-us-central1-a` (10.20.0.0/20), zone
  `us-central1-a`.
- Current on-demand Iowa prices from the Cloud Billing Catalog
  (service `6F81-5844-456A`): Z4M Instance Core `F649-D74E-44C7`
  USD 0.03465 per vCPU-hour; Z4M Instance Ram `A4A1-7772-3536`
  USD 0.003938 per GiB-hour; Z4M Instance Local SSD `A292-0BED-E525`
  USD 0.11744 per GiB-month. Per `z4m-highmem-16` host-hour:
  16 x 0.03465 = 0.5544; 122 x 0.003938 = 0.4804;
  14,000 x 0.11744 / 730 = 2.2521; **total 3.2869**, which matches the
  reviewed USD 3.287109973 in `budget.json`.
- The previous image receipt
  (`runs/bench-4f9e14da3f4041cf/qualification/image-receipt.json`) carries
  `prepare_sha256 6b33370c37aced93f0688389b7428f826086d6358282cd6b66d984d1e6157f25`,
  `qualify_sha256 17568c8d1e1228b36f80a885b5dfcfd63eeb56133d48fbf6f60478e04f15a5a4`,
  `scratch_sha256 b62c213b7e16ed0d4782d3f4bcaab0c34f2ed70aa6bac3aa15bcd701e785f99a`;
  the current code hashes the worker as
  `b8355602b916790db9b4fb30daa4333ecbc354a712e1853720f9acd70b7b0133`, so that
  receipt is stale. The first distributed window mints
  a fresh `full` receipt with the current recipes; the native windows pin it.

Final package built from clean `eb592a4b` on branch `w4/e2a-measurement`
(2026-12-11; standard profile, all seven backends qualified):

- revision `eb592a4bde4ffee7af86b24d9eee79df55e2c45e`
- source inventory `source_sha256` `cdb2b575ff817e5e418a7803a7ad62872c374ee59b4eb317482bd21be004970c`
- source tree `source_tree_sha256` `c1fa806b283432a64d4c8f52acc595b20f4d9a6f85a78f5094b697c0ddaa052d`
- binary `package/runtime/bin/kv-research` SHA-256
  `5d3f8dc1d8c0b4a9f43b78888f4ff460ea645d4f3526a65043405d0f0c13e03e`,
  BLAKE2b-512 `25da8d3a3e3bebe614f83881355c36e3c9b3df176eb9075c3f71297ccec7f8403ed7d0e0c7caf93fffb85705d6d81053495efcd0f8abfc7616cc5fc6a672c1be`
- manifest `manifest_sha256` `f0b806b6abdce1b09375225040350abb607839c801f620ce1d1f8cd95d3be695`
- `bundle.tar.gz` SHA-256 `f0e81a2d3ad09313f0dfb4572adeb5761916d7dfa3670800ee88b5224d0fa992`
  (36,622,401 bytes; the guest download bound is 512 MiB)
- ABI: GLIBC requirements end at 2.34, no GLIBCXX requirement, `libfdb_c.so`
  and `libfabric.so.1` present; the EFA section is unchanged.
- The binary digest differs from the `0441c4bd` build (`569b49fa...`) even
  though `git diff 0441c4bd eb592a4b -- tidehunter benchmarks Cargo.toml
  Cargo.lock` is empty: panic-location strings embed the build output path
  (`~/th/fc/package2/container-home/...`), so the bytes are path-dependent.
  Behaviour and engine source are identical; this digest is the eb592a4b
  build.
- nvmet fix module `5ba7b96c3b232e7fc0d1200b674d6210324d87ed406f8b51f4b323609ccc233a`;
  the package records its scope as offline ABI admission only. The guest
  fleet qualification checks the loaded module before the suite.
- Build container `tidehunter-gcp-build` image
  `sha256:937c2429cbded2c8f8fda23dc6f0d3e2912899c31af4048c39e767b49fb99172`,
  started with `--cpuset-cpus 0-4,6-12,16-20,22-28` and `--cpu-shares 2` set by
  a watcher after start (the container's blkio write cap is a run-only flag and
  could not be applied to the running container; `CARGO_BUILD_JOBS=2` bounds
  the compile).
- **All 8 window specs admit the package** from a clean `eb592a4b` checkout.
  The earlier `0441c4bd` package was refused first for every window
  (`sealed source snapshot differs from the executing checkout`) because #288
  changed the experiment source closure; the package above was rebuilt from
  `eb592a4b` and re-admitted:
  `manual_campaign._admit_package` returned the source tree
  `c1fa806b283432a64d4c8f52acc595b20f4d9a6f85a78f5094b697c0ddaa052d` for every window (package roots under
  `/home/hybr1d/th/fc/admit2/NN-<fleet>` on the desktop). The final dry run from
  the same checkout reports 328 cells, 8 windows, 83.0 reserved host-hours,
  USD 262.85 estimated, USD 334.38 worst-case ceiling, `fits: True`, pack
  12 cells / 4.0 host-hours / USD 14.84, and no cell carries `frame_packing`
  unless it is a pack cell.

## 8. Blockers and gates

1. **Q3 is deferred by the user.** Its 42 cells and about USD 420 are not in
   the launch. Do not emit Q3 cells into a paid window.
2. **Owner on-disk WAL bytes are not collected.** The CSV reports
   `space_amplification_gap` for distributed rows; native rows have Value-WAL
   file bytes. If on-disk owner space is required, add the post-measurement
   owner `stat` before the completion gate and re-run.
3. **Pack desktop pass gate.** #286 merged and the pack cells carry
   `frame_packing: pack`; the packed path uses the fresh-page overlap bounded by
   `target_inflight` (default 2). Before the paid pack cells run, the desktop
   rehearsal must pass all four pack cells on the final package (it was 1 of 4
   before #286). The pack arm is 12 cells and USD 14.84; if it fails, skip it
   with `skip_case_ids` and keep the rest of the campaign.
4. **Native image receipt pin.** The first distributed window mints the full
   receipt; the native windows must pin it in `config.image_qualification`
   before they start (section 4).
5. **No GCP resource exists yet.** The launch is the owner's explicit
   `AUTHORIZED` GO and the first `run-focused-gcp-campaign.py` call.
6. **A rerun costs a window ceiling.** If a window must be rerun, it buys its
   own reservation again (for example USD 120.84 for the six-host `mem_5`
   window); the remaining budget after the plan is 290 - 262.85 = USD 27.15, so
   a rerun needs a new owner decision or a skipped window.

## 9. Resume a window from its failed cell

A resumed window never restarts completed cases. The launcher keeps each
attempt in its own output directory (`<output_root>/<stem>`), and the controller
exports a controller archive at `<attempt>/results/controller.tar.gz` whose
members are `cases/<case_id>/receipt.json` (some attempts also leave an
extracted `results/cases/` tree; admission reads either).

1. List the completed cases of the failed attempt and the plan's own skip set:

   ```sh
   PREV=/home/hybr1d/th/fl/out/01-fair_cloudfit_mem_1
   python3 - <<'PY'
   import glob, json
   import tarfile
   with tarfile.open("/home/hybr1d/th/fl/out/01-fair_cloudfit_mem_1/results/controller.tar.gz") as stream:
       done = [json.load(stream.extractfile(m)) for m in stream.getmembers()
               if m.name.startswith("cases/") and m.name.endswith("/receipt.json")]
   print(sorted(r["job"]["case_id"] for r in done if r.get("status") == "completed"))
   PY
   jq '.windows[] | select(.fleet=="fair_cloudfit_mem_1" and .reservation_hours==5) | .skip_case_ids' \
     /home/hybr1d/th/fl/launch/plan.json
   ```

2. Edit only that window's GO: set `arguments.skip_case_ids` to the plan skip
   set plus the completed case IDs, and set `arguments.resume_from` to the
   previous attempt directory (`$PREV`). Do not change the spec, package,
   revision, budget document or `max_distance`. Keep the old attempt.

3. Admission accepts the superset only when every added ID belongs to this
   window and `$PREV` holds a completed receipt for the same job document, the
   same binary Blake2b and the same package tree; any other added ID, a missing
   receipt, a mismatched job or a changed package is refused before a lease.
   The budget floor stays the plan's cumulative estimate.

4. After the resumed attempt finishes, merge the attempts into one results tree
   and one `comparison.csv`. The expected IDs are the window's `cases` from
   `plan.json`:

   ```sh
   jq '.windows[] | select(.fleet=="fair_cloudfit_mem_1" and .reservation_hours==5) | .cases' \
     /home/hybr1d/th/fl/launch/plan.json > /tmp/window-cases.json
   NEW=/home/hybr1d/th/fl/out/01-fair_cloudfit_mem_1-resume
   for attempt in "$PREV" "$NEW"; do
     mkdir -p "$attempt/results-extracted"
     tar -xzf "$attempt/results/controller.tar.gz" -C "$attempt/results-extracted"
   done
   python3 experiments/kv-comparison/cloud_campaign.py merge-attempts \
     --attempt "$PREV/results-extracted" --attempt "$NEW/results-extracted" \
     --expected /tmp/window-cases.json --output /home/hybr1d/th/fl/out/01-merged
   ```

   Duplicates with differing evidence and missing expected cases are refused;
   identical duplicates are kept once. The merged tree holds `cases/`,
   `comparison.csv`, and `placement.json` when the attempts carry it.

## 10. Compact placement fallback

Every emitted GO pins `arguments.config.max_distance: 1`; admission accepts 1,
2 or 3. Raise it only for a GCP capacity/placement refusal at create time:

1. The failure must be `ZONE_RESOURCE_POOL_EXHAUSTED` or `RESOURCE_EXHAUSTED`
   from `instances.create`, or a resource-policy placement refusal. Any other
   error, or a failure after a host exists, is not a fallback: run the normal
   teardown.
2. Verify the window state: `cleanup_verified: true`, no `bench-*` instance or
   disk from the run, and no `bench-<run>-placement` policy. If any host
   existed, complete teardown and record its spend first.
3. Delete that window's `state.json` (keep the control log as evidence), edit
   only `arguments.config.max_distance` to 2 (then 3) and rerun the same GO.
   `campaign_identity` binds the spec, revision and package, not the config, so
   the ledger identity is unchanged; the budget gate does not read the distance.
4. The code refuses a recorded state whose policy distance differs from the
   GO, so a stale policy cannot be reused. If the policy or a host cannot be
   verified absent, stop. If distance 3 is refused, stop and report.
