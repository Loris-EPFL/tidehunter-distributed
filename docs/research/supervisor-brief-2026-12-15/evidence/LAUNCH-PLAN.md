# Fair benchmark cloud launch plan

Status 2026-12-12. Merged head `b384cbfd` (#303/#304); window 1 executed
(43/43 cells, USD 37.79 measured) and its fleet is torn down. The launch
checkout is `/home/hybr1d/th/fc/final12` at clean `b384cbfd`. Remaining windows
2-5 are DRAFT; no other GCP resource exists. `gcloud` auth is active.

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
| 1 | `fair_cloudfit_mem_1` | 2 | 1 | 1 | 6 | 4.44 | 41.85 | 48.34 | 43 | executed |
| 2 | `fair_cloudfit_mem_2` | 3 | 2 | 1 | 4 | 3.19 | 47.56 | 48.34 | 27 | next |
| 3 | `fair_cloudfit_mem_5` | 6 | 5 | 1 | 5 | 3.37 | 99.66 | 120.84 | 29 | |
| 4 | `fair_cloudfit_mem_native` | 1 | 0 | 1 | 6 | 4.45 | 20.95 | 24.18 | 64 | |
| 5 | `fair_cloudfit_mem_native` | 1 | 0 | 1 | 5 | 3.86 | 18.57 | 20.15 | 28 | |
| | **total** | | | | 26 | | **228.59** | **261.85** | **191** | |

Window 1 completed 43/43 cells under the previous package; its measured spend is
USD 37.79. Remaining windows 2-5: USD 186.74 estimated and USD 213.51 ceiling,
so cumulative 37.79 + 186.74 = USD 224.53 estimated and 37.79 + 213.51 =
USD 251.30 ceiling. Both are below the USD 290 stop and USD 300 cap.

Per question (cell time only, no window overhead): Q1 191 cells over the
option-D cut; Q2 27; Q5 29; Q6 64 (distributed and native). Reserved
host-hours 18. The estimate is the modeled time at the reviewed price
(USD 3.287109973 per host-hour, 14500/11834 compute-to-ceiling ratio).
The plan's per-cell time includes the 100 s case overhead and, for packing and
cost, a 90 s per-cell slot overhead fitted to the window-1 observations
(585.8 s slot vs 496.4 s case span; CAMPAIGN-LOG.md). The 290 stop uses the
estimate and 300 the window ceiling; the dry run calls the same two rules.

### Deviations from the approved plan, with numbers

The approved plan does not fit USD 300 at the measured durations. Option D of
the sample-cut search (PR #301) removes:

- Q3 (sealed 0.5x/2x/4x host-RAM datasets): 42 cells, 104.4 host-hours,
  **USD 420.33 estimated**. The live NVMe-OF route cannot own a sealed dataset
  (`cloud_controller.require_supported_nvme_route`); Q3 stays deferred.
- Q4 equal-resource variant: 4 cells, USD 5.35 estimated; dropped.
- Q1 concurrency 8 (distributed and native twins): Q2 keeps the capacity
  answer.
- Q2 20k ladder step: the ladder keeps 10k, 50k, 100k.
- Q1 measured operations 4,000,000 -> 1,000,000 per cell; warm-up stays
  262,144. 1,000,000 member operations still give more than 1,000 samples above
  p999; `get_many-32` is divided by its width (31,250 calls).

The pack arm stays (7 cells, USD 8.24 estimated in option D). Q1 c1, Q2, Q5,
Q6 and native twins stay.

## 3. Budget guard

Code:

- `budget.json` `fair` block: cap 300, watch stop 290. Measured spend after
  window 1 is USD 37.79. The window budgets use the gate's minimum
  cumulative plan estimate: 41.85, 89.41, 189.07, 210.02. These include
  window 1's 41.85 estimate rather than its measured 37.79, so they are
  conservative by USD 4.06. Before each window, replace `spent_usd` with the
  measured cumulative spend when it is higher.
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

1. `w4/e2a-measurement` is at `b384cbfd` (write EIO retry, frame counters and
   `frame_packing`, the fair matrix, the pack fixes); the launch checkout is
   clean at that commit.
2. `gcloud auth` is valid on the launching host (checked: `loris.tran@epfl.ch`,
   project `mysten-research`). The launching host is the laptop; the desktop
   has no `gcloud`. Both hosts hold identical copies of the engine, package,
   launch tree and wheels (sha256 compared file by file).
3. The guest image is READY and its ID matches the GO (checked below).
4. The sealed package for `b384cbfd` is on the launching host (built below).

Build the package on the desktop from a clean checkout of the merged branch
(`b384cbfd`), then copy it to the launching host. The launch checkout is
`/home/hybr1d/th/fc/final12` at clean `b384cbfd` on branch
`w4/e2a-measurement`: `_check_snapshot` compares its HEAD, branch and inventory
with the package source admission.

```sh
# desktop, clean clone at b384cbfd on branch w4/e2a-measurement
python3 experiments/gcp-rdma/prepare.py --engine "$PWD" --revision b384cbfdeef18a78354d7119dee654cb0eebf415 \
  --output "$HOME/th/fc/package11" --spec /tmp/fair-window-01-spec11.json \
  --deadline 7200 --build-container tidehunter-gcp-build \
  --nvmet-fix-prefix "$HOME/th/seal/inputs/nvmet-fix-prefix"
# the build container gets --cpuset-cpus 0-4,6-12,16-20,22-28 (docker update watcher)
scp -r "$HOME/th/fc/package" <launch-host>:/home/hybr1d/th/fc/package12
```

The window-01 spec is the first distributed `cloud-fit` window
(`standard-with-live-nvmeof`, 68 cells); every window runs on its standard
package. Record `package-receipt.json` (`sha256`, `manifest_sha256`,
`source_sha256`, `binary_sha256`), `package/manifest.json`
(`source_tree_sha256`) and the binary digest.

The template is built from the receipt (`/home/hybr1d/th/fc/template11.json`):

```json
{
 "repo": "/home/hybr1d/th/fc/final12",
 "config": {
  "bucket": "mysten-research-bench-artifacts",
  "candidates": [{"network_profile": "projects/mysten-research/global/networkProfiles/us-central1-a-vpc-falcon",
                  "ordinary_subnet": "projects/mysten-research/regions/us-central1/subnetworks/default",
                  "rdma_subnet": "projects/mysten-research/regions/us-central1/subnetworks/falcon-rdma-us-central1-a",
                  "zone": "us-central1-a"}],
  "image": "", "image_qualification": null, "machine_type": "z4m-highmem-16",
  "max_distance": 1, "project_id": "mysten-research", "project_number": "514867804006",
  "service_account": "bench-guest@mysten-research.iam.gserviceaccount.com", "version": 1},
 "package_dir": "/home/hybr1d/th/fc/package12",
 "revision": "b384cbfdeef18a78354d7119dee654cb0eebf415",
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
  "sha256": "57367b87c7c6afa4170dd7b819fd218e8559f8eca14bb07a4e0bc00f22e7e586",
  "manifest_sha256": "72fe0e1645d74727bd704f405332a33d2311bb74f1ad6af1f95e54df071a2238",
  "source_sha256": "620a670b96675d289db5b4f99be0acdf371e160c757a7a2c67e2c8ea905ba3de",
  "binary_sha256": "8cd36aff88e9439c551c90d12c9d40b8f4a5b3ebd9980a7b50d6624e4c1da0ad"},
 "source_tree_sha256": "95d778fa882c0e28a29a221e42e73c74743aebf126e1e14ef638715850464f50",
 "output_root": "/home/hybr1d/th/fc/out12"}
```

Emit the launch files (run on the desktop from `~/th/fc/final`; the paths are
the launch host's):

```sh
python3 experiments/kv-comparison/fair_campaign.py --profile cloud-fit \
  --emit-launch /home/hybr1d/th/fc/launch12 \
  --launch-template /home/hybr1d/th/fc/template11.json
for go in /home/hybr1d/th/fc/launch12/*-go.json; do
  root=$(python3 -c "import json,sys;print(json.load(open(sys.argv[1]))['arguments']['package_dir'])" "$go")
  cp -a /home/hybr1d/th/fc/package12 "$root"
  cp "${go%-go.json}-spec.json" "$root/spec.json"
done
```

The template holds `repo` (`/home/hybr1d/th/fc/final12`), `config` (the
reviewed campaign-B configuration below), `package_dir`,
`revision b384cbfdeef18a78354d7119dee654cb0eebf415`, `wheels` (the three
PyYAML wheels with full digests),
`base_image`, `base_image_id`, `rdma_device irdma0`,
`qualified_package` and `source_tree_sha256` from the package receipt, and
`output_root /home/hybr1d/th/fc/out12`. `emit_launch` writes `plan.json`,
`launch-order.json`, one `NN-<fleet>-spec.json`, one `NN-<fleet>-budget.json`
and one `NN-<fleet>-go.json` per window. The GO stays `"DRAFT"`; only the
owner changes it to `"AUTHORIZED"`.

Per window, make the exact package root and launch **from the launch checkout**
(`/home/hybr1d/th/fc/final12`, clean at `b384cbfd`):

```sh
mkdir -p /home/hybr1d/th/fc/launch12/package-roots/NN-<fleet>
cp -a /home/hybr1d/th/fc/package12/package /home/hybr1d/th/fc/package12/qualification /home/hybr1d/th/fc/package12/package-receipt.json /home/hybr1d/th/fc/launch12/package-roots/NN-<fleet>/
cp /home/hybr1d/th/fc/launch12/NN-<fleet>-spec.json \
   /home/hybr1d/th/fc/launch12/package-roots/NN-<fleet>/spec.json
cd /home/hybr1d/th/fc/final12
python3 experiments/gcp-rdma/run-focused-gcp-campaign.py \
  --go /home/hybr1d/th/fc/launch12/NN-<fleet>-go.json
```

The GO files are `"execution_status": "DRAFT"`. The owner changes a GO to
`"AUTHORIZED"` immediately before its window; the wrapper refuses otherwise.
The package root must contain `package/`, `package-receipt.json` and
`qualification/`; the copied `/home/hybr1d/th/fc/package12` holds exactly those.

Monitoring during a window:

```sh
gcloud compute instances list --project mysten-research \
  --filter='name~^bench-' --format='value(name,status,zone,machineType)'
tail -f /home/hybr1d/th/fc/out12/NN-<fleet>-control-log/*.json 2>/dev/null
python3 -c "import json; s=json.load(open('/home/hybr1d/th/fc/out12/NN-<fleet>/state.json')); print(s['phase'], s.get('children',{}).get('fleet',{}).get('phase'))"
```

`full-result.json` in the window output is the terminal record; the coordinator
receipt is `campaign-receipt.json`. Any failed cell in a window aborts that
window; the plan's `skip_case_ids` sets the window's cells.

Order: windows 2 to 5 (`02-mem_2`, `03-mem_5`, `04-native`, `05-native`);
window 1 is already executed and must not be relaunched. Window 2 (`mem_2`)
mints the new package's full image receipt. The old window-1 receipt is bound
to the previous package manifest (`runtime_sha256 dd339f86...`), so it cannot
pin the new natives. Before the first native window, copy the reference from
`out12/02-<fleet>/results/startup.json`
(`config.platform.runtime.live_qualification.image_qualification`) into every
native GO:

```sh
python3 - <<'PY'
import glob, json
startup = json.load(open('/home/hybr1d/th/fc/out12/02-fair_cloudfit_mem_2/results/startup.json'))
reference = startup['config']['platform']['runtime']['live_qualification']['image_qualification']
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

Final package built from clean `b384cbfd` on branch `w4/e2a-measurement`
(2026-12-12; option D profile, all seven backends qualified):

- revision `b384cbfdeef18a78354d7119dee654cb0eebf415`
- source inventory `source_sha256` `620a670b96675d289db5b4f99be0acdf371e160c757a7a2c67e2c8ea905ba3de`
- source tree `source_tree_sha256` `95d778fa882c0e28a29a221e42e73c74743aebf126e1e14ef638715850464f50`
- binary `package/runtime/bin/kv-research` SHA-256
  `8cd36aff88e9439c551c90d12c9d40b8f4a5b3ebd9980a7b50d6624e4c1da0ad`,
  BLAKE2b-512 `b007776748efafaefea8549e6f1a6f5bf58aabc99985fd21f00baf52b98974ca9cccae9adfd6f533a9104f03508659d4efefd69cc5bab76ee8fc9d3618ec16be`
- manifest `manifest_sha256` `72fe0e1645d74727bd704f405332a33d2311bb74f1ad6af1f95e54df071a2238`
- `bundle.tar.gz` SHA-256 `57367b87c7c6afa4170dd7b819fd218e8559f8eca14bb07a4e0bc00f22e7e586`
- ABI: GLIBC requirements end at 2.34, no GLIBCXX requirement, `libfdb_c.so`
  and `libfabric.so.1` present.
- nvmet fix module `5ba7b96c3b232e7fc0d1200b674d6210324d87ed406f8b51f4b323609ccc233a`;
  the package records its scope as offline ABI admission only. The guest
  fleet qualification checks the loaded module before the suite.
- Build container `tidehunter-gcp-build`, started with
  `--cpuset-cpus 0-4,6-12,16-20,22-28` and `--cpu-shares 2` set by a watcher
  after start; `CARGO_BUILD_JOBS=2` bounds the compile.
- **All 5 window specs admit the package** from a clean `b384cbfd` checkout.
  The plan reports 191 cells, 5 windows, USD 228.59 estimated and USD 261.85
  worst-case ceiling (window 1 included). Windows 2-5 alone are USD 186.74
  estimated / USD 213.51 ceiling; with the measured USD 37.79 that is
  USD 224.53 / USD 251.30, `fits: True`; pack 7 cells / USD 8.24.
  Launch files are in `/home/hybr1d/th/fc/launch12` with one package root per
  window under `package-roots/`; every GO is `DRAFT` and `max_distance` 1.

## 8. Blockers and gates

1. The owner's GCP auth is re-established; image and quota checks passed.
2. **Q3 is deferred by the user.** Its 42 cells and about USD 420 are not in
   the launch. Do not emit Q3 cells into a paid window.
3. **Owner on-disk WAL bytes are not collected.** The CSV reports
   `space_amplification_gap` for distributed rows; native rows have Value-WAL
   file bytes. If on-disk owner space is required, add the post-measurement
   owner `stat` before the completion gate and re-run.
4. **Pack desktop pass gate.** The final package pack cells must pass the
   desktop rehearsal before the paid pack arm. If one fails, skip it with
   `skip_case_ids` and keep the rest of the campaign.
5. **Native image receipt pin.** The first distributed window mints the full
   receipt; the native windows must pin it in `config.image_qualification`
   before they start (section 4).
6. **No GCP resource exists yet.** The launch is the owner's explicit
   `AUTHORIZED` GO and the first `run-focused-gcp-campaign.py` call.
7. **A rerun costs a window ceiling.** The plan keeps about USD 70 of margin
   below the cap for reruns; any rerun needs the owner's decision.

## 9. Deferred and dropped (follow-up list)

The launch runs option D of the sample-cut search (PR #301, merged at
`b384cbfd`): 1,000,000 measured member operations per cell, a three-step Q2
ladder (10k/50k/100k) and no Q4. The cut costs these plan items. Each is a
follow-up run, not a silent omission.

- **Q3 large datasets** (0.5x, 2x, 4x host RAM): not launchable on the current
  controller because the sealed dataset has no live NVMe route. Needs the
  sealed-image transport first; its USD 420.33 stays outside this launch.
- **Q1 concurrency 8** (distributed and native twins): dropped to fit the cap.
  Q2 keeps the capacity answer (open-loop rate ladder); Q1 answers the
  zero-queue service cost at c1 only.
- **Q4 equal-resources variant** (page-cache cap so total RAM matches the owner
  size): dropped. The Q2/Q6 native twins still run on the same host type and
  the same acknowledgement tier.
- **Q2 20k step**: dropped; the three-step ladder keeps 10k, 50k and 100k.

## 9. Resume a window from its failed cell

A resumed window never restarts completed cases. The launcher keeps each
attempt in its own output directory (`<output_root>/<stem>`), and the controller
exports a controller archive at `<attempt>/results/controller.tar.gz` whose
members are `cases/<case_id>/receipt.json` (some attempts also leave an
extracted `results/cases/` tree; admission reads either).

1. List the completed cases of the failed attempt and the plan's own skip set:

   ```sh
   PREV=/home/hybr1d/th/fc/out12/01-fair_cloudfit_mem_1
   python3 - <<'PY'
   import glob, json
   import tarfile
   with tarfile.open("/home/hybr1d/th/fc/out12/01-fair_cloudfit_mem_1/results/controller.tar.gz") as stream:
       done = [json.load(stream.extractfile(m)) for m in stream.getmembers()
               if m.name.startswith("cases/") and m.name.endswith("/receipt.json")]
   print(sorted(r["job"]["case_id"] for r in done if r.get("status") == "completed"))
   PY
   jq '.windows[] | select(.fleet=="fair_cloudfit_mem_1" and .reservation_hours==5) | .skip_case_ids' \
     /home/hybr1d/th/fc/launch12/plan.json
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
     /home/hybr1d/th/fc/launch12/plan.json > /tmp/window-cases.json
   NEW=/home/hybr1d/th/fc/out12/01-fair_cloudfit_mem_1-resume
   for attempt in "$PREV" "$NEW"; do
     mkdir -p "$attempt/results-extracted"
     tar -xzf "$attempt/results/controller.tar.gz" -C "$attempt/results-extracted"
   done
   python3 experiments/kv-comparison/cloud_campaign.py merge-attempts \
     --attempt "$PREV/results-extracted" --attempt "$NEW/results-extracted" \
     --expected /tmp/window-cases.json --output /home/hybr1d/th/fc/out12/01-merged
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
