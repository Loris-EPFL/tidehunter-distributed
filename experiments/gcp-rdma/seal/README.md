# Campaign seal

This directory holds the tracked KV campaign seal. The seal is built by GitHub
Actions from a tag. The operator downloads one artifact and launches with the
existing local path. CI makes no cloud call. The operator keeps the same Google
Cloud permissions.

## What the seal proves

The seal builds one guest-ABI package at one commit and then runs these gates:

- the 7-backend same-build qualification,
- `manual_campaign._admit_package` for each requested campaign (default all
  three; `SEAL_CAMPAIGNS="five-owner native-twin"` seals only the next pair),
- `gcp_image_qualify.admit_package(manifest, proof, 'full')` and `ldd` of every
  runtime binary,
- the offline matrix plan of each sealed campaign,
- the campaign cap and watch-stop gate (the native twin carries every ceiling of
  its combined plan).

The job stops on the first failed gate.

## What the artifact holds

`campaign-seal-<full-sha>` holds:

```
SEAL.json                 revision, package digests, binary digest, GLIBC
                          ceiling, matrix digests, gate lines, workflow run id,
                          and a SHA-256 for every sealed file
seal/                     the seal directory
  package/                the qualified package
  package-receipt.json
  qualification/          the 7-backend evidence
  preparation-assets/     the three PyYAML wheels
  fabric/                 libfabric 2.6.0, for the local gate re-run
  campaigns/NAME/package-root/{package,...,spec.json}   (one per sealed campaign)
  admission-*.json dry-run-*.json
  full-profile-gate.json full-profile-ldd.txt
  campaign-manifest.json
```

The artifact is kept for 30 days.

## One-time step: create the nvmet-fix release

CI cannot reach the workstation nvmet module. The four admitted files are a
public GitHub release asset. Their digests and the asset digest are pinned in
`nvmet-fix-release.json`.

Run this once on a machine that has the admitted prefix and an authenticated
`gh` client:

```bash
python3 experiments/gcp-rdma/seal/create_nvmet_release.py \
  --prefix /home/hybr1d/Desktop/PDM/TideHunter/checkpoint-work/cluster-campaign-2026-11-25/nvmet-fix-prefix \
  --print      # check the asset digest against nvmet-fix-release.json
python3 experiments/gcp-rdma/seal/create_nvmet_release.py \
  --prefix /home/hybr1d/Desktop/PDM/TideHunter/checkpoint-work/cluster-campaign-2026-11-25/nvmet-fix-prefix \
  --create
```

`--print` must show the pinned `asset_sha256`. If it differs, stop. Do not
replace the pin to accept a different module. The `--create` step fails if the
release tag exists.

The workflow downloads this asset and verifies the asset digest and all four
file digests before the seal starts. The `.ko` file is not in git.

Valkey is not an asset. The build clones the pinned public commit
`fe8d406c0b5a64ec897f6455e4de684629883764` (tag 9.0.7) inside the guest-ABI
container and checks the commit.

## Build a seal

Push a tag that matches `seal/*`:

```bash
git tag seal/<label> <full-sha>
git push origin seal/<label>
```

The workflow runs from the tagged commit. The tag does not need to be on main.
`workflow_dispatch` also starts the workflow from the selected ref; it accepts
`stage_date` (default `2026-11-30`).

The job needs about 60 to 120 minutes. It fails if the disk floor, a gate, or a
digest check fails.

## Download a seal

```bash
python3 experiments/gcp-rdma/seal/fetch_seal.py <full-sha>
```

The command does these steps:

1. Finds the successful `campaign-seal.yaml` run for the commit.
2. Downloads the `campaign-seal-<full-sha>` artifact.
3. Verifies every digest in `SEAL.json`, the package receipt, every dry-run
   matrix digest, every spec digest, and the gate binding.
4. Rewrites the recorded absolute paths to this workstation. Only
   `campaign-manifest.json`, `package-receipt.json`, and the campaign admission
   and dry-run files change. Package files keep their digests.
5. Creates the clean worktree `scratch/SealKV/worktrees/<full-sha>`.
6. Reruns the full-profile gate in the guest-ABI container. It builds
   `tidehunter-gcp-build` from the sealed source if the image is absent.
7. Writes the seal to `<project>/scratch/SealKV/seal-<sha8>/`.
8. Runs `manual_campaign._admit_package` for every campaign root, with the
   worktree code, exactly as the launch path does.
9. Writes `<project>/scratch/SealKV/seal-<sha8>.fetch.json` with the rewritten
   file digests and every admission.

The default root is derived from the git common directory. It is
`<project>/scratch/SealKV` for the bare-repository layout. Use `--root` to set
another base. Use `--run-id` to select a run. Use `--artifact-dir` to verify an
artifact that is already extracted. The local gate result goes to
`seal-<sha8>.local-gate/` next to the seal.

If admission or the local gate fails, the command moves the seal to
`seal-<sha8>.rejected`. The launch path name never holds a failed seal.

## Launch

The launch path does not change. Make the GO file from the seal:

Set `SEAL` and `WT` to the absolute paths that `fetch_seal.py` prints:

```bash
SEAL=/home/hybr1d/Desktop/PDM/TideHunter/scratch/SealKV/seal-<sha8>
WT=/home/hybr1d/Desktop/PDM/TideHunter/scratch/SealKV/worktrees/<full-sha>
jq -n \
  --slurpfile m "$SEAL/campaign-manifest.json" \
  --slurpfile s "$SEAL/campaigns/five-owner/package-root/spec.json" \
  --slurpfile a "$SEAL/admission-five-owner.json" \
  --arg repo "$WT" \
  '{
    execution_status: "AUTHORIZED",
    repo: $repo,
    watch_stop_usd: 495.0,
    source_tree_sha256: $a[0].source.tree_sha256,
    qualified_package: {
      binary_sha256: $a[0].receipt.binary_sha256,
      manifest_sha256: $a[0].receipt.manifest_sha256,
      sha256: $a[0].receipt.sha256,
      source_sha256: $a[0].receipt.source_sha256
    },
    arguments: (
      $m[0].campaigns["five-owner"].run_arguments
      | del(.spec_path)
      | . + {spec: $s[0]}
    )
  }' > GO-five-owner.json
python3 "$WT/experiments/gcp-rdma/run-focused-gcp-campaign.py" --go GO-five-owner.json
```

Set `watch_stop_usd` to the owner-approved value. Set `execution_status` to
`AUTHORIZED` only when the owner authorizes the run. Use `perf` in place of
`five-owner` for the perf campaign.

`run-focused-gcp-campaign.py` uses the local `gcloud` identity. Do not add CI
cloud credentials.

## Local seal run

The tracked entry point needs the same inputs as CI:

```bash
export SEAL_NVMET_FIX=/path/to/nvmet-fix-prefix
export SEAL_WHEELS_DIR=/path/to/preparation-assets
export SEAL_MIN_FREE_BYTES=100000000000
bash experiments/gcp-rdma/seal/seal.sh <full-sha> scratch/SealKV/seal-<sha8>
```

The checkout that holds `seal.sh` must be clean at `<full-sha>`. The script
uses a detached checkout directly. It creates a detached worktree when the
checkout is on a branch. A branch checkout supplied with `SEAL_WORKTREE` is
refused before the build, because the launch path compares the sealed branch
with a detached worktree. To make the release artifact from a local seal:

```bash
python3 experiments/gcp-rdma/seal/assemble_artifact.py \
  --seal scratch/SealKV/seal-<sha8> \
  --output scratch/SealKV/artifact-<sha8> \
  --revision <full-sha> \
  --engine-root "$PWD" \
  --run-id local
```

## Tests

```bash
python3 -B -m unittest discover -s experiments/gcp-rdma/seal -p 'test_*.py'
```

The tests cover digest verification on a sealed tree, tampered-file rejection,
path rewriting, the deterministic release asset, and release-pin consistency.

## Known limits

- Binaries from two builds can differ because the build source path is in the
  binary. The seal binds the CI binary in `SEAL.json` and the package receipt.
  The digest check does not compare two builds byte for byte.
- The seal does not load the nvmet module. The guest does that. The package
  admission is only an offline ABI check.
- The seal does not prove cloud behavior. The in-fleet qualification stays part
  of `manual_campaign.run`.
