# Fair benchmark cloud launch plan

Status 2026-12-11. Branch `feat/fair-cloud` on `abd22565` (plus the uncommitted
changes of this branch). No GCP resource was created. `gcloud` auth is expired
(see "Blockers").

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

### `cloud-fit` (proposed launch)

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

The approved plan does not fit USD 300. The proposed `cloud-fit` removes:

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

1. `WriteRetry`, `FrameEvidence` and `PackOverlap` merged into
   `w4/e2a-measurement`; the final branch built as a clean commit.
2. `gcloud auth login` on the launching host (currently expired).
3. The guest image is READY and its path/ID match the GO.
4. A sealed package for the exact commit exists (`prepare.py` route below).

Build the package (clean checkout at the final commit; local only):

```sh
docker build -f experiments/gcp-rdma/Dockerfile.build -t tidehunter-gcp-build experiments/gcp-rdma
python3 experiments/gcp-rdma/prepare.py --engine "$PWD" --revision "$(git rev-parse HEAD)" \
  --output /absolute/path/fair-package --spec /absolute/path/fair-window-01-spec.json \
  --deadline 7200 --build-container tidehunter-gcp-build \
  --nvmet-fix-prefix "$HOME/th/seal/inputs/nvmet-fix-prefix"
sha256sum /absolute/path/fair-package/package/bundle.tar.gz
sha256sum /absolute/path/fair-package/package/runtime/bin/kv-research
```

Record the manifest SHA-256 and the binary SHA-256; they go into
`qualified_package` and `source_tree_sha256` of the launch template.

Emit the launch files:

```sh
python3 experiments/kv-comparison/fair_campaign.py --profile cloud-fit \
  --emit-launch /absolute/path/fair-launch --launch-template /absolute/path/fair-template.json
```

The template holds `repo`, `config`, `package_dir`, `revision`, `wheels`,
`base_image`, `base_image_id`, `rdma_device`, `qualified_package`,
`source_tree_sha256`, `output_root`. `emit_launch` writes `plan.json`,
`launch-order.json`, one `NN-<fleet>-spec.json`, one `NN-<fleet>-budget.json`
and one `NN-<fleet>-go.json` per window. The GO stays `"DRAFT"`; only the
owner changes it to `"AUTHORIZED"`.

Per window, make the exact package root and launch:

```sh
cp -al /absolute/path/fair-package /absolute/path/fair-launch/package-roots/NN-<fleet>
cp /absolute/path/fair-launch/NN-<fleet>-spec.json \
   /absolute/path/fair-launch/package-roots/NN-<fleet>/spec.json
python3 experiments/gcp-rdma/run-focused-gcp-campaign.py \
  --go /absolute/path/fair-launch/NN-<fleet>-go.json
```

Order: windows 1 to 8 in `launch-order.json`. Window 1 mints the focused image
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

`manual_campaign.run` admits a focused receipt for a fair native window and
still checks its runtime SHA-256 against the package manifest and its image
against the boot image.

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
    `frame_batches_per_frame`, `frame_inflight_mean` (measurement-window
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

- Guest binary of the current Rust source (unchanged since the rehearsal):
  `~/th/fr/out/runtime/bin/kv-research`, SHA-256
  `f6238d83a47006b9699fe8e9cbcf2cc0299ee4ee61d085ab90df963e44493ff0`.
  Provenance: `git diff 067ab6b1..abd22565 -- '*.rs' Cargo.toml Cargo.lock` is
  empty; the rehearsal recorded the same digest.
- Build image: `tidehunter-gcp-build:latest`,
  `sha256:937c2429cbded2c8f8fda23dc6f0d3e2912899c31af4048c39e767b49fb99172`.
- Pinned nvmet module: `~/th/seal/inputs/nvmet-fix-prefix/nvmet.ko`, SHA-256
  `5ba7b96c3b232e7fc0d1200b674d6210324d87ed406f8b51f4b323609ccc233a`
  (matches `kernel_fix.MODULE_SHA`).
- Image route: `projects/mysten-research/global/images/bench-img-3012611b9ce24218-image`,
  numeric ID `1937849582956621267` (from the campaign-B W4-K GO; **not verified
  now**, because `gcloud` auth is expired). It is reused, not rebuilt.
  `manual_campaign.run` re-checks READY, ID and self link before any VM. Current image recipe hashes: prepare
  `6b33370c37aced93f0688389b7428f826086d6358282cd6b66d984d1e6157f25`,
  qualify `17568c8d1e1228b36f80a885b5dfcfd63eeb56133d48fbf6f60478e04f15a5a4`,
  worker `b8355602b916790db9b4fb30daa4333ecbc354a712e1853720f9acd70b7b0133`.

The final binary and package must be rebuilt after the three open PRs merge.
The digests above are the route proof, not the final package.

## 8. Blockers

1. **GCP auth expired.** `gcloud auth list` returns an active account but every
   read fails with "Reauthentication failed". Image existence, quota and the
   launch cannot be verified until the owner runs `gcloud auth login`.
2. **Three PRs not merged** (`WriteRetry`, `FrameEvidence`, `PackOverlap`): the
   final binary and package do not exist yet; the pack cells target the
   `PackOverlap` path.
3. **Q3 is not launchable** on the current controller (sealed dataset on the
   live NVMe route). Its USD 420.33 is excluded from the proposed launch.
4. **The approved matrix does not fit USD 300** (USD 673.69). The `cloud-fit`
   cut is proposed above; the owner must approve it or raise the cap.
5. **Distributed on-disk space amplification** has no end-gate probe; the CSV
   reports the gap instead of a number. Add an owner storage-bytes field to
   `measurement-read-evidence.json` if this is required before launch.
6. The image receipt: a fresh full-profile receipt is minted by the first
   distributed window of the final package. Native windows must pin it before
   they start; `emit_launch` writes `config.image` and the `full` profile, and
   leaves `image_qualification` null until the operator copies the reference
   from window 1's `full-result.json`.
