#!/usr/bin/env bash
# Cloud-free seal of the KV campaign packages.
#
#   seal.sh <full-revision-sha> <outdir>
#
# The engine checkout that holds this script is used directly when it is clean
# at <revision>. Otherwise the script creates a detached worktree from that
# checkout. The package is built in the guest-ABI Rocky 9 container, staged,
# qualified, admitted for the requested KV campaigns, and every offline matrix
# plan of that set is written. It never calls gcloud and never writes to a bucket.
#
# Output layout under <outdir>, with one group per sealed campaign NAME:
#   package/ package-receipt.json qualification/ preparation-assets/ fabric/
#   campaigns/NAME/package-root/{package,package-receipt.json,spec.json}
#   admission-NAME.json dry-run-NAME.json
#   full-profile-gate.json full-profile-ldd.txt
#   campaign-manifest.json (its `campaign_set` names the sealed campaigns)
#
# Required inputs that CI cannot obtain from git:
#   SEAL_NVMET_FIX   pinned nvmet-fix prefix (four files); fetch it with
#                    fetch_nvmet_fix.py or set the local prefix
#   SEAL_WHEELS_DIR  the three PyYAML 6.0.2 manylinux wheels pinned in
#                    preparation-wheels.json
#
# Environment overrides:
#   SEAL_CAMPAIGNS       campaigns to seal, space or comma separated
#                        (default "five-owner perf native-twin"; the seal and its
#                        manifest then cover only the named campaigns)
#   SEAL_BUILD_IMAGE     guest-ABI container image (default tidehunter-gcp-build:latest)
#   SEAL_STAGE_DATE      launch date used in the proposed budget stage keys
#                        (default 2026-11-30; override at rerun time)
#   SEAL_VALKEY_SOURCE   clean checkout at the pinned Valkey commit; empty
#                        clones the pinned public commit inside the container
#   SEAL_SURCHARGE_CENTS reviewed non-compute surcharge in the GO arguments
#                        (default 889, the six-host KV precedent)
#   SEAL_NATIVE_SURCHARGE_CENTS native-twin surcharge (default 297; must be
#                        <= 1612 ceiling - 1315 compute)
#   SEAL_DEADLINE        prepare.py absolute deadline in seconds (default 10800)
#   SEAL_WORKTREE        existing clean checkout at <revision>
#   SEAL_STATE_DIR       cache and worktree root for this seal
#   SEAL_CARGO_TARGET    existing Cargo target cache, reused and never deleted
#   SEAL_CONTAINER_HOME  existing container HOME cache, reused and never deleted
#   SEAL_MIN_FREE_BYTES  free-space floor (default 100000000000)
#   SEAL_KEEP_INTERMEDIATES=1  keep build/, snapshot/ and the worktree
#   SEAL_DROP_FABRIC=1   remove fabric/ (fetch_seal.py then cannot rerun the gate)
set -euo pipefail

if [[ $# -ne 2 ]]; then
    echo "usage: $0 <full-revision-sha> <outdir>" >&2
    exit 2
fi
REV=$1
OUT_ARG=$2
SEAL_ROOT=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)
ENGINE=$(git -C "$SEAL_ROOT" rev-parse --show-toplevel)
BUILD_IMAGE=${SEAL_BUILD_IMAGE:-tidehunter-gcp-build:latest}
STAGE_DATE=${SEAL_STAGE_DATE:-2026-11-30}
SURCHARGE=${SEAL_SURCHARGE_CENTS:-889}
NATIVE_SURCHARGE=${SEAL_NATIVE_SURCHARGE_CENTS:-297}
DEADLINE=${SEAL_DEADLINE:-10800}
MIN_FREE_BYTES=${SEAL_MIN_FREE_BYTES:-100000000000}
NVMET_FIX=${SEAL_NVMET_FIX:-}
WHEELS_SOURCE=${SEAL_WHEELS_DIR:-}
VALKEY_COMMIT=fe8d406c0b5a64ec897f6455e4de684629883764
WHEELS_PIN=$SEAL_ROOT/preparation-wheels.json

[[ $REV =~ ^[0-9a-f]{40}$ ]] || { echo "a full lowercase commit SHA is required" >&2; exit 2; }
[[ $SURCHARGE =~ ^[0-9]+$ ]] || { echo "SEAL_SURCHARGE_CENTS must be an integer" >&2; exit 2; }
[[ $NATIVE_SURCHARGE =~ ^[0-9]+$ ]] || { echo "SEAL_NATIVE_SURCHARGE_CENTS must be an integer" >&2; exit 2; }
(( NATIVE_SURCHARGE <= 297 )) || { echo "SEAL_NATIVE_SURCHARGE_CENTS must be <= 297 (ceiling 1612 - compute 1315)" >&2; exit 2; }
[[ $MIN_FREE_BYTES =~ ^[0-9]+$ ]] || { echo "SEAL_MIN_FREE_BYTES must be an integer" >&2; exit 2; }
[[ -n $NVMET_FIX ]] || { echo "SEAL_NVMET_FIX must name the pinned nvmet-fix prefix" >&2; exit 2; }
[[ -n $WHEELS_SOURCE ]] || { echo "SEAL_WHEELS_DIR must name the pinned PyYAML wheel directory" >&2; exit 2; }
NVMET_FIX=$(realpath -e "$NVMET_FIX")
WHEELS_SOURCE=$(realpath -e "$WHEELS_SOURCE")

# The sealed campaign set, in reviewed order. The default keeps the earlier seal
# of all three campaigns; a launch that runs fewer passes a subset.
SEAL_CAMPAIGNS=${SEAL_CAMPAIGNS:-five-owner perf native-twin}
SEAL_CAMPAIGNS=$(python3 - "$SEAL_ROOT" "$SEAL_CAMPAIGNS" <<'PYCAMPAIGNS'
import sys
from pathlib import Path
seal_root = Path(sys.argv[1])
sys.path[:0] = [str(seal_root), str(seal_root.parent)]
sys.dont_write_bytecode = True
import seal_plan
try:
    print(' '.join(seal_plan.parse(sys.argv[2])))
except ValueError as error:
    raise SystemExit('SEAL_CAMPAIGNS: ' + str(error))
PYCAMPAIGNS
) || { echo "invalid SEAL_CAMPAIGNS" >&2; exit 2; }
read -r -a CAMPAIGN_ARRAY <<<"$SEAL_CAMPAIGNS"
echo "seal_campaigns=$SEAL_CAMPAIGNS" >&2

OUT=$(realpath -m "$OUT_ARG")
[[ $OUT == /* ]] || { echo "outdir must resolve to an absolute path" >&2; exit 2; }
if [[ -e $OUT && ! -f $OUT/package-receipt.json ]]; then
    echo "refusing existing outdir without a sealed package receipt: $OUT" >&2
    exit 2
fi

mkdir -p "$(dirname "$OUT")"
STATE=${SEAL_STATE_DIR:-$(dirname "$OUT")/.seal-state-$REV}
STATE=$(realpath -m "$STATE")
mkdir -p "$STATE"
if [[ -n ${SEAL_CARGO_TARGET:-} ]]; then
    TARGET_DIR=$(realpath -m "$SEAL_CARGO_TARGET")
    TARGET_OWNED=0
else
    TARGET_DIR=$STATE/target
    TARGET_OWNED=1
fi
if [[ -n ${SEAL_CONTAINER_HOME:-} ]]; then
    HOME_CACHE=$(realpath -m "$SEAL_CONTAINER_HOME")
    HOME_OWNED=0
else
    HOME_CACHE=$STATE/container-home
    HOME_OWNED=1
fi
mkdir -p "$TARGET_DIR" "$HOME_CACHE"

LOGS=$STATE/logs
STAGE=$STATE/stage/$REV
mkdir -p "$LOGS" "$STAGE"
LOG=$LOGS/${REV}-$(basename "$OUT").prepare.log

free_bytes() { df -B1 --output=avail "$(dirname "$OUT")" | tail -1 | tr -d ' '; }
BEFORE_BYTES=$(free_bytes)
echo "disk_before_bytes=$BEFORE_BYTES" | tee -a "$LOG"
if (( BEFORE_BYTES < MIN_FREE_BYTES )); then
    echo "refusing: ${BEFORE_BYTES} free bytes is below the ${MIN_FREE_BYTES} floor" | tee -a "$LOG" >&2
    exit 1
fi

# 1. Clean checkout at the exact revision. Use the engine checkout when it is
#    already the sealed revision; else create an owned detached worktree.
git -C "$ENGINE" cat-file -e "$REV^{commit}"
OWN_WT=0
if [[ -n ${SEAL_WORKTREE:-} ]]; then
    WT=$(realpath -e "$SEAL_WORKTREE")
elif [[ $(git -C "$ENGINE" rev-parse HEAD) == "$REV" && -z $(git -C "$ENGINE" branch --show-current) ]]; then
    WT=$ENGINE
else
    WT=$STATE/worktrees/$REV
    if [[ ! -e $WT ]]; then
        git -C "$ENGINE" worktree add --detach "$WT" "$REV"
    fi
    OWN_WT=1
fi
[[ -z $(git -C "$WT" status --porcelain) ]] || { echo "worktree is dirty: $WT" >&2; exit 2; }
[[ $(git -C "$WT" rev-parse HEAD) == "$REV" ]] || { echo "worktree head differs from $REV" >&2; exit 2; }
# The launch path compares the sealed branch with a detached fetch worktree.
# Refuse a branch checkout before the build instead of after it.
[[ -z $(git -C "$WT" branch --show-current) ]] || {
    echo "worktree is on branch '$(git -C "$WT" branch --show-current)'; use a detached checkout at $REV" >&2
    exit 2
}
[[ $WT != *','* && $OUT != *','* && $TARGET_DIR != *','* && $HOME_CACHE != *','* ]] || {
    echo "docker bind paths cannot contain commas" >&2; exit 2; }

# 2. Exact submitted specifications, generated from the sealed module so the
#    packaged profile and the campaign spec cannot drift.
python3 - "$WT" "$STAGE" "${SEAL_CAMPAIGNS}" <<'PY'
import json
import sys
from pathlib import Path

worktree, stage = Path(sys.argv[1]), Path(sys.argv[2])
sys.path[:0] = [str(worktree / 'experiments/gcp-rdma/seal'),
                str(worktree / 'experiments/gcp-rdma'),
                str(worktree / 'experiments/kv-comparison')]
sys.dont_write_bytecode = True
import seal_plan

for name in seal_plan.parse(sys.argv[3]):
    (stage / (name + '.json')).write_text(
        json.dumps(seal_plan.spec(name), indent=2, sort_keys=True) + '\n')
# The full qualification profile starts a Valkey RDMA server, so the package
# build spec requests the valkey_rdma backend. The campaign specs stay exact.
build = dict(seal_plan.spec('five-owner'))
build['backends'] = sorted(set(build['backends']) | {'valkey_rdma'})
(stage / 'build-spec.json').write_text(json.dumps(build, indent=2, sort_keys=True) + '\n')
print('specs_written', sorted(path.name for path in stage.iterdir()))
PY

# 3. Build and qualify the package in the guest-ABI container. The driver keeps
#    prepare.py's snapshot, ABI, staging, qualification and receipt steps and
#    replaces only the low-level build with cloud_package.py --target-dir.
if [[ -n ${SEAL_VALKEY_SOURCE:-} ]]; then
    if [[ $(git -C "$SEAL_VALKEY_SOURCE" rev-parse HEAD 2>/dev/null || true) != "$VALKEY_COMMIT" ]]; then
        echo "refusing Valkey source that is not at $VALKEY_COMMIT: $SEAL_VALKEY_SOURCE" >&2
        exit 2
    fi
    export SEAL_VALKEY_SOURCE
else
    unset SEAL_VALKEY_SOURCE
fi
export SEAL_MIN_FREE_BYTES="$MIN_FREE_BYTES"

cd "$WT"
if [[ -f $OUT/package-receipt.json ]]; then
    echo "resume: sealed package receipt already present; skipping the build step" | tee -a "$LOG"
else
    paper_args=()
    case " $SEAL_CAMPAIGNS " in
        *" b-w4-paper-"*) paper_args=(--paper-client) ;;
    esac
    python3 "$SEAL_ROOT/seal_prepare.py" \
        --worktree "$WT" --output "$OUT" --revision "$REV" \
        --spec "$STAGE/build-spec.json" \
        --nvmet-fix "$NVMET_FIX" \
        --deadline "$DEADLINE" \
        --target-dir "$TARGET_DIR" \
        --container-home "$HOME_CACHE" \
        --image "$BUILD_IMAGE" "${paper_args[@]}" 2>&1 | tee -a "$LOG"
fi

AFTER_BUILD_BYTES=$(free_bytes)
echo "disk_after_build_bytes=$AFTER_BUILD_BYTES" | tee -a "$LOG"
if (( AFTER_BUILD_BYTES < MIN_FREE_BYTES )); then
    echo "stopping: ${AFTER_BUILD_BYTES} free bytes is below the ${MIN_FREE_BYTES} floor" | tee -a "$LOG" >&2
    exit 1
fi

# 3b. Full-profile gate in the guest-ABI container.
if [[ -f $OUT/fabric/lib/libfabric.so.1 ]]; then
    docker run --rm --user 0:0 \
        --memory 10g --memory-swap 10g \
        --mount "type=bind,src=$OUT,dst=$OUT" \
        --mount "type=bind,src=$SEAL_ROOT,dst=$SEAL_ROOT,readonly" \
        --workdir "$OUT" --env PYTHONDONTWRITEBYTECODE=1 \
        "$BUILD_IMAGE" bash "$SEAL_ROOT/full_gate.sh" \
        "$OUT/package" "$OUT/fabric" "$OUT/full-profile-gate.json" \
        "$OUT/full-profile-ldd.txt" 2>&1 | tee -a "$LOG"
else
    echo "full-profile gate cannot run: $OUT/fabric/lib/libfabric.so.1 is missing" | tee -a "$LOG" >&2
    exit 1
fi
python3 - "$OUT" <<'PYGATE'
import json
import sys
from pathlib import Path
out = Path(sys.argv[1])
gate = json.loads((out / 'full-profile-gate.json').read_text())
receipt = json.loads((out / 'package-receipt.json').read_text())
binding = {
    'manifest_sha256': gate.get('proof', {}).get('manifest_sha256') == receipt.get('manifest_sha256'),
    'binary_sha256': gate.get('proof', {}).get('binary_sha256') == receipt.get('binary_sha256'),
}
if gate.get('admit_package_full') != 'pass' or 'valkey-rdma' not in gate.get('features', []):
    raise SystemExit('full-profile gate did not admit the Valkey RDMA runtime')
if not all(binding.values()):
    raise SystemExit('full-profile gate does not bind the current package: %r' % binding)
print('gate_full_pass', gate['runtime_abi_max_glibc'], sorted(gate['runtime']))
PYGATE

# 3c. Carry the pinned preparation wheels inside the seal so a downloaded seal
#     needs no workstation-only input.
python3 - "$WHEELS_PIN" "$WHEELS_SOURCE" "$OUT/preparation-assets" <<'PYWHEELS'
import hashlib
import json
import shutil
import sys
from pathlib import Path

pin_path, source, destination = Path(sys.argv[1]), Path(sys.argv[2]), Path(sys.argv[3])
pin = json.loads(pin_path.read_text())
if pin.get('kind') != 'seal-preparation-wheels' or not pin.get('files'):
    raise SystemExit('invalid preparation wheel pin')
destination.mkdir(mode=0o700)
for name, digest in sorted(pin['files'].items()):
    wheel = source / name
    if not wheel.is_file():
        raise SystemExit('missing preparation wheel: ' + name)
    if hashlib.sha256(wheel.read_bytes()).hexdigest() != digest:
        raise SystemExit('preparation wheel digest mismatch: ' + name)
    shutil.copy2(wheel, destination / name)
print('wheels_staged', sorted(path.name for path in destination.iterdir()))
PYWHEELS

# 4. Three campaign package roots. run() refuses unless package_dir/spec.json
#    is byte-equal to the submitted spec, so each campaign gets its own root;
#    the sealed package is hardlinked, never copied.
for name in "${CAMPAIGN_ARRAY[@]}"; do
    root=$OUT/campaigns/$name/package-root
    rm -rf "$OUT/campaigns/$name"
    mkdir -p "$root"
    cp -al "$OUT/package" "$root/package"
    cp -al "$OUT/package-receipt.json" "$root/package-receipt.json"
    cp -al "$OUT/qualification" "$root/qualification"
    [[ -f $OUT/observer-admission.json ]] && cp -al "$OUT/observer-admission.json" "$root/observer-admission.json"
    cp "$STAGE/$name.json" "$root/spec.json"
done

# 5. Package admission plus all offline plans; write the seal manifest.
python3 - "$WT" "$REV" "$OUT" "$SURCHARGE" "$NATIVE_SURCHARGE" "$STAGE_DATE" "${SEAL_CAMPAIGNS}" <<'PY'
import hashlib
import json
import sys
from pathlib import Path

worktree, revision, out, surcharge, native_surcharge, stage_date = (
    Path(sys.argv[1]), sys.argv[2], Path(sys.argv[3]), int(sys.argv[4]),
    int(sys.argv[5]), sys.argv[6])
sys.path[:0] = [str(worktree / 'experiments/gcp-rdma/seal'),
                str(worktree / 'experiments/gcp-rdma'),
                str(worktree / 'experiments/kv-comparison')]
sys.dont_write_bytecode = True
import manual_campaign
import prepare
import seal_plan

def digest_bytes(data):
    return hashlib.sha256(data).hexdigest()

def file_digest(path):
    return hashlib.sha256(Path(path).read_bytes()).hexdigest()

def version_tuple(text):
    return tuple(int(part) for part in text.split('.'))

# Only the requested campaigns are planned, admitted and recorded, and each is
# admitted at the spend this seal reads. A completed run's older arithmetic is
# never replayed.
names = seal_plan.parse(sys.argv[7])
specs = {name: seal_plan.spec(name) for name in names}
plans = {name: seal_plan.plan(name) for name in names}
surcharges = seal_plan.surcharges(names, surcharge, native_surcharge)
stage_keys = {name: seal_plan.stage_key(name, stage_date) for name in names}
gate_line = seal_plan.gate_line

receipt = json.loads((out / 'package-receipt.json').read_text())
manifest = json.loads((out / 'package' / 'manifest.json').read_text())
build = json.loads((out / 'package' / 'build.json').read_text())
gate = json.loads((out / 'full-profile-gate.json').read_text())
valkey = build.get('valkey_rdma') or {}
if (gate.get('proof', {}).get('manifest_sha256') != receipt.get('manifest_sha256')
        or gate.get('proof', {}).get('binary_sha256') != receipt.get('binary_sha256')):
    raise SystemExit('full-profile gate does not bind the sealed package receipt')
glibc = max(receipt['abi']['version_requirements']['GLIBC'], key=version_tuple)
assert glibc == '2.34', glibc
assert receipt['binary_sha256'] == manifest['binary_sha256']

# The reviewed standard (unfocused) launch config: no stale focused receipt and
# no qualification_profile override; run() replaces image_qualification with the
# in-fleet pair receipt it mints.
config = json.loads((worktree / 'experiments/gcp-rdma/config.json').read_text())
config['image'] = ''
config['image_qualification'] = None
config.pop('qualification_profile', None)
base_image = 'projects/mysten-research/global/images/bench-img-3012611b9ce24218-image'
configs = {name: dict(config) for name in specs}
if 'native-twin' in configs:
    # The native twin boots the already-qualified image; its GO injects the
    # five-owner campaign's pinned image_qualification, which the seal cannot mint.
    configs['native-twin'] = dict(config, image=base_image,
                                  qualification_profile='full')
if 'b-twin' in configs:
    # The campaign-B twin boots the same already-qualified image; its GO injects
    # the pinned full-profile image_qualification, which the seal cannot mint.
    configs['b-twin'] = dict(config, image=base_image,
                             qualification_profile='full')
for name, spec in specs.items():
    manual_campaign._check_config(configs[name], spec, surcharges[name])
    root = out / 'campaigns' / name / 'package-root'
    assert json.loads((root / 'spec.json').read_text()) == spec
    admitted, source = manual_campaign._admit_package(root, revision, spec)
    binding = {
        'source_revision': admitted['source_revision'] == revision,
        'binary_sha256': admitted['binary_sha256'] == receipt['binary_sha256'],
        'manifest_sha256': admitted['manifest_sha256'] == receipt['manifest_sha256'],
        'source_inventory': source['snapshot_sha256'] == receipt['source_sha256'],
        'clean': source['dirty'] is False,
    }
    if not all(binding.values()):
        raise SystemExit('package admission does not bind the seal: %s %r' % (name, binding))
    (out / ('admission-' + name + '.json')).write_text(json.dumps({
        'package_dir': str(root), 'receipt': admitted, 'source': source}, indent=2, sort_keys=True) + '\n')
    (out / ('dry-run-' + name + '.json')).write_text(json.dumps(plans[name], indent=2, sort_keys=True) + '\n')

wheels = []
for wheel in sorted((out / 'preparation-assets').glob('PyYAML-6.0.2-*.whl')):
    wheels.append({'path': str(wheel), 'sha256': file_digest(wheel)})
assert len(wheels) == 3, wheels

campaigns = {}
for name in names:
    plan = plans[name]
    root = out / 'campaigns' / name / 'package-root'
    ids = plan['ids']
    campaigns[name] = {
        'stage_key': stage_keys[name],
        'spec_path': str(root / 'spec.json'),
        'package_dir': str(root),
        'matrix_sha256': plan['matrix_sha256'],
        'spec_sha256': plan['spec_sha256'],
        'cell_count': plan['cells'],
        'ids_sha256': digest_bytes(json.dumps(ids, sort_keys=True).encode()),
        'reservation_seconds': plan['reservation_seconds'],
        'reservation_hours': plan['reservation_hours'],
        'compute_cents': plan['compute_cents'],
        'ceiling_cents': plan['ceiling_cents'],
        'modeled_minutes': plan['modeled_minutes'],
        'gate_line': gate_line(plan['campaign']),
        'gate': plan['campaign'],
        'dry_run_file': str(out / ('dry-run-' + name + '.json')),
        **({'pinned_image_qualification_required': True}
           if name in ('native-twin', 'b-twin') else {}),
        'run_arguments': {
            'config': configs[name],
            'spec_path': str(root / 'spec.json'),
            'package_dir': str(root),
            'revision': revision,
            'output': str(out / ('launch-' + name)),
            'surcharge_cents': surcharges[name],
            'wheels': wheels,
            'base_image': base_image,
            'base_image_id': '1937849582956621267',
            'rdma_device': 'irdma0',
        },
    }

print('campaign_gates', json.dumps(
    {name: campaigns[name]['gate_line'] for name in campaigns}, sort_keys=True))

document = {
    'schema_version': 1,
    'kind': 'kv-campaign-seal',
    'revision': revision,
    'branch': prepare.cloud_package.command(['git', 'branch', '--show-current'], cwd=worktree),
    'dirty': bool(prepare.cloud_package.command(['git', 'status', '--porcelain', '--untracked-files=all'], cwd=worktree)),
    'directories': {
        'worktree': str(worktree),
        'prepare_root': str(out),
        'package': str(out / 'package'),
        'package_roots': {name: campaigns[name]['package_dir'] for name in campaigns},
        'specs': {name: campaigns[name]['spec_path'] for name in campaigns},
        'dry_runs': {name: campaigns[name]['dry_run_file'] for name in campaigns},
    },
    'package': {
        'bundle_sha256': receipt['sha256'],
        'manifest_sha256': receipt['manifest_sha256'],
        'source_sha256': receipt['source_sha256'],
        'binary_sha256': receipt['binary_sha256'],
        'binary_blake2b512': receipt['binary_blake2b512'],
        'max_glibc': glibc,
        'build_profile': manifest.get('build_profile'),
        'features': manifest['features'],
        'builder_image': build.get('builder_image'),
        'nvmet_fix_module_sha256': (receipt.get('nvmet_fix') or {}).get('module_sha256'),
        'archive_path': receipt['archive_path'],
        'valkey_rdma': {
            'source_commit': valkey.get('source_commit'),
            'binaries': {name: value for name, value in gate['runtime'].items()
                         if name.startswith('valkey-')},
        },
        'full_profile_gate': {
            'admit_package_full': gate['admit_package_full'],
            'file': str(out / 'full-profile-gate.json'),
            'ldd_file': str(out / 'full-profile-ldd.txt'),
            'runtime_abi_max_glibc': gate['runtime_abi_max_glibc'],
            'static_dependency_sites': sorted(gate['static_dependencies']),
        },
    },
    'campaign_set': names,
    'campaigns': campaigns,
    'image': {
        'base_image': 'projects/mysten-research/global/images/bench-img-3012611b9ce24218-image',
        'base_image_id': '1937849582956621267',
        'build_guest_required': False,
        'reason': ('KV-only cells need the admitted guest kernel, libfabric 2.6.0 and the '
                   'guest worker already in this image; run() mints a fresh pair image '
                   'receipt for the new package at launch. No Sui fixture or guest bundle is used.'),
    },
    'launch_time_checks': [
        'confirm no object exists under the freshly minted runs/<run-id>/ prefix in gs://mysten-research-bench-artifacts',
        'confirm the chosen stage keys %s have no budget reservation or spend object for that run id'
        % ', '.join(stage_keys[name] for name in names),
        'confirm no instance, disk or placement policy remains for the campaign label before create',
        'gcloud compute images describe bench-img-3012611b9ce24218-image: READY, numeric id 1937849582956621267',
        're-run manual_campaign.admit_campaign_cap against the live budget.json spent_usd (the seal recorded the spent value it read)',
        'review surcharge_cents=%d (six-host precedent) against ceiling-compute headroom' % surcharge,
        'image pair qualification and admission happen in-fleet in run(); no pre-existing image receipt is reused',
    ],
}
(out / 'campaign-manifest.json').write_text(json.dumps(document, indent=2, sort_keys=True) + '\n')

summary = {
    'revision': revision,
    'campaign_set': names,
    'package_bundle_sha256': document['package']['bundle_sha256'],
    'package_manifest_sha256': document['package']['manifest_sha256'],
    'binary_sha256': document['package']['binary_sha256'],
    'max_glibc': glibc,
    'manifest_sha256': file_digest(out / 'campaign-manifest.json'),
    'campaigns': {name: {'cells': campaigns[name]['cell_count'],
                         'matrix_sha256': campaigns[name]['matrix_sha256'],
                         'ceiling_cents': campaigns[name]['ceiling_cents'],
                         'gate_line': campaigns[name]['gate_line']}
                  for name in campaigns},
}
print(json.dumps(summary, indent=2, sort_keys=True))
PY

# 6. Drop build intermediates. The sealed package, receipts, dry runs, manifest,
#    same-build qualification evidence, preparation wheels and the fabric prefix
#    stay, because fetch_seal.py reruns the full-profile gate from them.
cd /
if [[ ${SEAL_KEEP_INTERMEDIATES:-0} != 1 ]]; then
    rm -rf "$OUT/build" "$OUT/snapshot" "$OUT/fdb-client" \
           "$OUT/container-home" "$OUT/qualification-raw" "$OUT/valkey-source"
    if (( OWN_WT == 1 )); then
        git -C "$ENGINE" worktree remove --force "$WT" 2>/dev/null || true
    fi
    if (( TARGET_OWNED == 1 && HOME_OWNED == 1 )); then
        # The prepare log lives in the state directory. Keep it next to the
        # seal, outside the sealed tree, so the last lines still have a file.
        KEPT_LOG=$(dirname "$OUT")/$(basename "$LOG")
        mv "$LOG" "$KEPT_LOG"
        LOG=$KEPT_LOG
        rm -rf "$STATE"
    fi
fi
if [[ ${SEAL_DROP_FABRIC:-0} == 1 ]]; then
    rm -rf "$OUT/fabric"
fi

AFTER_BYTES=$(free_bytes)
echo "disk_after_bytes=$AFTER_BYTES" | tee -a "$LOG"
echo "seal_complete out=$OUT" | tee -a "$LOG"
