#!/usr/bin/env python3
"""Fetch, verify and lay out a campaign seal from GitHub Actions.

  fetch_seal.py <revision-sha> [--root <scratch/SealKV>] [--destination <dir>]

The command finds the successful campaign-seal workflow run for the revision,
downloads the campaign-seal-<sha> artifact, verifies every digest in SEAL.json,
reruns the full-profile gate in the guest-ABI container, rewrites the recorded
paths to this workstation, and lays the seal out like a local seal:

  <root>/seal-<sha8>/
  <root>/worktrees/<sha>/          clean checkout for manual_campaign.run

The package and every sealed file keep their digests. Only the recorded path
fields in campaign-manifest.json, package-receipt.json and the campaign
admission files change. The launch path then uses the seal unchanged.
"""
import argparse
import hashlib
import json
import os
import shutil
import subprocess
import sys
import tempfile
from pathlib import Path

SEAL_ROOT = Path(__file__).resolve().parent
KIND = 'campaign-seal-artifact'
CAMPAIGNS = ('five-owner', 'perf', 'native-twin', 'b-w1', 'b-w2', 'b-twin',
             'b-w3', 'b-w3-rehearsal', 'b-w4-k', 'b-w4-k-rehearsal',
             'b-w4-k-twin', 'b-w4-k-twin-k3', 'b-w4-paper-native',
             'b-w4-paper-dist', 'b-w4-paper-rehearsal')
PACKAGE_FILES = ('campaign-manifest.json', 'package-receipt.json')


def sealed_campaigns(manifest):
    """The campaigns one seal covers. An older seal without the key covered all three."""
    names = manifest.get('campaign_set', ['five-owner', 'perf', 'native-twin'])
    if (not isinstance(names, list) or not names or len(set(names)) != len(names)
            or set(names) - set(CAMPAIGNS)
            or set(names) != set(manifest.get('campaigns') or {})):
        raise ValueError('seal campaign set differs from its campaign records')
    return [name for name in CAMPAIGNS if name in names]


def rewrite_files(names):
    """Metadata files whose recorded absolute paths are rewritten on download."""
    files = list(PACKAGE_FILES)
    for name in names:
        files.extend(['admission-' + name + '.json',
                      'dry-run-' + name + '.json',
                      'campaigns/' + name + '/package-root/package-receipt.json'])
    return tuple(files)
REPO = 'Loris-EPFL/tidehunter-distributed'


def sha256_file(path):
    digest = hashlib.sha256()
    with Path(path).open('rb') as stream:
        for block in iter(lambda: stream.read(1 << 20), b''):
            digest.update(block)
    return digest.hexdigest()


def canonical(value):
    return hashlib.sha256(json.dumps(value, sort_keys=True, separators=(',', ':')).encode()).hexdigest()


def ids_digest(ids):
    return hashlib.sha256(json.dumps(ids, sort_keys=True).encode()).hexdigest()


def safe_link(root, path):
    if os.path.isabs(os.readlink(path)):
        raise ValueError('seal symlink must be relative: ' + str(path))
    target = path.resolve(strict=True)
    try:
        target.relative_to(Path(root).resolve(strict=True))
    except ValueError:
        raise ValueError('seal symlink escapes the tree: ' + str(path)) from None
    if not target.is_file():
        raise ValueError('seal symlink is not a regular file: ' + str(path))
    return target


def regular_files(root):
    root = Path(root)
    files = {}
    for path in root.rglob('*'):
        if path.is_symlink():
            files[path.relative_to(root).as_posix()] = safe_link(root, path)
        elif path.is_file():
            files[path.relative_to(root).as_posix()] = path
    return files


def verify_record(seal, record, revision):
    """Verify every digest SEAL.json records against the downloaded files."""
    seal = Path(seal)
    if record.get('kind') != KIND or record.get('schema_version') != 1:
        raise ValueError('not a campaign seal artifact record')
    if record.get('status') != 'pass':
        raise ValueError('seal record did not pass')
    if record.get('revision') != revision:
        raise ValueError('seal revision differs from the requested revision')
    files = record.get('files')
    if not isinstance(files, dict) or not files:
        raise ValueError('seal record has no file digest map')
    observed = regular_files(seal)
    if set(observed) != set(files):
        extra = sorted(set(observed) - set(files))[:5]
        missing = sorted(set(files) - set(observed))[:5]
        raise ValueError('seal file inventory differs; extra=%r missing=%r' % (extra, missing))
    for relative, digest in files.items():
        if relative.startswith('/') or '..' in Path(relative).parts:
            raise ValueError('unsafe sealed path: ' + relative)
        if sha256_file(observed[relative]) != digest:
            raise ValueError('sealed file digest mismatch: ' + relative)

    receipt = json.loads((seal / 'package-receipt.json').read_text())
    manifest = json.loads((seal / 'campaign-manifest.json').read_text())
    gate = json.loads((seal / 'full-profile-gate.json').read_text())
    package = record.get('package') or {}
    if manifest.get('kind') != 'kv-campaign-seal' or manifest.get('revision') != revision:
        raise ValueError('campaign manifest is not the sealed revision')
    if manifest.get('dirty') is not False:
        raise ValueError('campaign manifest records a dirty worktree')
    if receipt.get('source_revision') != revision:
        raise ValueError('package receipt is not the sealed revision')
    expected = {
        'bundle_sha256': receipt.get('sha256'),
        'manifest_sha256': receipt.get('manifest_sha256'),
        'source_sha256': receipt.get('source_sha256'),
        'binary_sha256': receipt.get('binary_sha256'),
        'binary_blake2b512': receipt.get('binary_blake2b512'),
    }
    for key, value in expected.items():
        if package.get(key) != value:
            raise ValueError('record %s differs from the package receipt' % key)
    if (manifest['package']['bundle_sha256'] != receipt.get('sha256')
            or manifest['package']['manifest_sha256'] != receipt.get('manifest_sha256')
            or manifest['package']['binary_sha256'] != receipt.get('binary_sha256')
            or manifest['package']['source_sha256'] != receipt.get('source_sha256')
            or manifest['package']['binary_blake2b512'] != receipt.get('binary_blake2b512')):
        raise ValueError('campaign manifest does not bind the package receipt')
    if package.get('max_glibc') != manifest['package']['max_glibc']:
        raise ValueError('record GLIBC ceiling differs from the campaign manifest')
    if package.get('max_glibc') != '2.34':
        raise ValueError('unexpected runtime GLIBC ceiling')
    if record.get('campaign_manifest_sha256') != sha256_file(seal / 'campaign-manifest.json'):
        raise ValueError('campaign manifest digest differs from the record')
    if gate.get('admit_package_full') != 'pass' or 'valkey-rdma' not in gate.get('features', []):
        raise ValueError('full-profile gate did not pass')
    if (gate.get('proof', {}).get('manifest_sha256') != receipt.get('manifest_sha256')
            or gate.get('proof', {}).get('binary_sha256') != receipt.get('binary_sha256')):
        raise ValueError('full-profile gate does not bind the package receipt')
    if gate.get('runtime_abi_max_glibc') != package.get('max_glibc'):
        raise ValueError('gate GLIBC ceiling differs from the record')
    if record['gate'].get('admit_package_full') != 'pass' or not record['gate'].get('valkey_rdma'):
        raise ValueError('gate record did not pass')
    module = (receipt.get('nvmet_fix') or {}).get('module_sha256')
    if package.get('nvmet_fix_module_sha256') != module or not module:
        raise ValueError('nvmet fix module digest is not bound')
    compiled = (manifest.get('package') or {}).get('features')
    if compiled != package.get('features'):
        raise ValueError('package features differ')

    for name in sealed_campaigns(manifest):
        campaign = manifest['campaigns'][name]
        recorded = record['campaigns'][name]
        for key in ('matrix_sha256', 'spec_sha256', 'ids_sha256', 'gate_line'):
            if campaign.get(key) != recorded.get(key):
                raise ValueError('%s %s differs from the record' % (name, key))
        plan = json.loads((seal / ('dry-run-' + name + '.json')).read_text())
        if plan.get('matrix_sha256') != campaign['matrix_sha256']:
            raise ValueError('%s dry run matrix digest differs' % name)
        if ids_digest(plan.get('ids')) != campaign['ids_sha256']:
            raise ValueError('%s dry run id digest differs' % name)
        spec = json.loads((seal / 'campaigns' / name / 'package-root' / 'spec.json').read_text())
        if canonical(spec) != campaign['spec_sha256']:
            raise ValueError('%s spec digest differs' % name)
        if not campaign.get('gate_line'):
            raise ValueError('%s gate line is empty' % name)
    return receipt, manifest, gate


def rewrite_value(value, mapping):
    if isinstance(value, str):
        for old, new in mapping:
            if value == old or value.startswith(old + '/'):
                return new + value[len(old):]
        return value
    if isinstance(value, list):
        return [rewrite_value(item, mapping) for item in value]
    if isinstance(value, dict):
        return {key: rewrite_value(item, mapping) for key, item in value.items()}
    return value


def rewrite_metadata(seal, mapping):
    """Rewrite recorded absolute paths. Package files stay byte-identical."""
    names = sealed_campaigns(json.loads((Path(seal) / 'campaign-manifest.json').read_text()))
    for relative in rewrite_files(names):
        path = Path(seal) / relative
        if not path.is_file():
            raise ValueError('seal metadata missing: ' + relative)
        value = json.loads(path.read_text())
        path.write_text(json.dumps(rewrite_value(value, mapping), indent=2, sort_keys=True) + '\n')


def bind_layout(seal, record):
    seal = Path(seal)
    manifest = json.loads((seal / 'campaign-manifest.json').read_text())
    receipt = json.loads((seal / 'package-receipt.json').read_text())
    paths = [manifest['directories']['worktree'], manifest['directories']['prepare_root'],
             manifest['directories']['package'], receipt['archive_path']]
    for group in ('package_roots', 'specs', 'dry_runs'):
        paths.extend(manifest['directories'][group].values())
    for name in sealed_campaigns(manifest):
        campaign = manifest['campaigns'][name]
        paths.extend([campaign['spec_path'], campaign['package_dir'], campaign['dry_run_file']])
        paths.extend(item['path'] for item in campaign['run_arguments']['wheels'])
    paths.extend([manifest['package']['full_profile_gate']['file'],
                  manifest['package']['full_profile_gate']['ldd_file']])
    for value in paths:
        if not Path(value).exists():
            raise ValueError('rewritten seal path does not exist: ' + value)
    for name in sealed_campaigns(manifest):
        campaign = manifest['campaigns'][name]
        if campaign['matrix_sha256'] != record['campaigns'][name]['matrix_sha256']:
            raise ValueError('matrix digest changed while rewriting: ' + name)
        spec = json.loads(Path(campaign['spec_path']).read_text())
        if canonical(spec) != campaign['spec_sha256']:
            raise ValueError('spec digest changed while rewriting: ' + name)
    for name in sealed_campaigns(manifest):
        admission = json.loads((seal / ('admission-' + name + '.json')).read_text())
        if not Path(admission['package_dir']).is_dir():
            raise ValueError('admission package root missing: ' + name)
    return manifest


ADMIT_SCRIPT = """
import json
import sys
from pathlib import Path

worktree, root, revision = Path(sys.argv[1]), Path(sys.argv[2]), sys.argv[3]
sys.path[:0] = [str(worktree / 'experiments/gcp-rdma'),
                str(worktree / 'experiments/kv-comparison')]
sys.dont_write_bytecode = True
import manual_campaign
spec = json.loads((Path(root) / 'spec.json').read_text())
receipt, source = manual_campaign._admit_package(root, revision, spec)
print(json.dumps({'package_dir': str(root),
                  'bundle_sha256': receipt['sha256'],
                  'manifest_sha256': receipt['manifest_sha256'],
                  'binary_sha256': receipt['binary_sha256'],
                  'source_sha256': receipt['source_sha256'],
                  'source_tree_sha256': source['tree_sha256'],
                  'source_revision': receipt['source_revision'],
                  'branch': source['branch'],
                  'dirty': source['dirty']}, sort_keys=True))
"""


def admit_campaigns(seal, worktree, revision):
    """Run the exact package admission the launch path runs, for every sealed root."""
    results = {}
    manifest = json.loads((Path(seal) / 'campaign-manifest.json').read_text())
    for name in sealed_campaigns(manifest):
        root = Path(seal) / 'campaigns' / name / 'package-root'
        process = subprocess.run([sys.executable, '-B', '-c', ADMIT_SCRIPT,
                                  str(worktree), str(root), revision],
                                 capture_output=True, text=True)
        if process.returncode:
            raise ValueError('%s package admission failed: %s' % (name, (process.stderr or process.stdout).strip()))
        results[name] = json.loads(process.stdout.strip().splitlines()[-1])
        if results[name]['source_revision'] != revision or results[name]['dirty'] is not False:
            raise ValueError('%s admission is not a clean sealed source' % name)
    return results


def docker_image(image):
    result = subprocess.run(['docker', 'image', 'inspect', '--format', '{{.Id}}', image],
                            capture_output=True, text=True)
    return result.returncode == 0


def rerun_gate(seal, image):
    seal = Path(seal)
    source = seal / 'package' / 'source'
    if not docker_image(image):
        recipe = source / 'experiments/gcp-rdma/Dockerfile.build'
        if not recipe.is_file():
            raise ValueError('guest-ABI build image is absent and the package has no recipe')
        subprocess.run(['docker', 'build', '-f', str(recipe), '-t', image,
                        str(recipe.parent)], check=True, stdout=sys.stderr)
    work = seal.parent / (seal.name + '.local-gate')
    if work.exists():
        shutil.rmtree(work)
    work.mkdir()
    gate_path = work / 'full-profile-gate.json'
    ldd_path = work / 'full-profile-ldd.txt'
    script = SEAL_ROOT / 'full_gate.sh'
    subprocess.run(['docker', 'run', '--rm', '--user', '0:0',
                    '--mount', 'type=bind,src=%s,dst=%s' % (seal, seal),
                    '--mount', 'type=bind,src=%s,dst=%s' % (work, work),
                    '--mount', 'type=bind,src=%s,dst=%s,readonly' % (SEAL_ROOT, SEAL_ROOT),
                    '--workdir', str(seal), '--env', 'PYTHONDONTWRITEBYTECODE=1',
                    image, 'bash', str(script), str(seal / 'package'), str(seal / 'fabric'),
                    str(gate_path), str(ldd_path)], check=True, stdout=sys.stderr)
    gate = json.loads(gate_path.read_text())
    receipt = json.loads((seal / 'package-receipt.json').read_text())
    if gate.get('admit_package_full') != 'pass' or 'valkey-rdma' not in gate.get('features', []):
        raise ValueError('local full-profile gate did not pass')
    if (gate.get('proof', {}).get('manifest_sha256') != receipt.get('manifest_sha256')
            or gate.get('proof', {}).get('binary_sha256') != receipt.get('binary_sha256')):
        raise ValueError('local full-profile gate does not bind the package')
    return {'gate': str(gate_path), 'ldd': str(ldd_path),
            'admit_package_full': 'pass',
            'runtime_abi_max_glibc': gate.get('runtime_abi_max_glibc'),
            'runtime': sorted(gate.get('runtime', {}))}


def finalize(destination, record, worktree, revision, image, *, skip_admit=False, skip_gate=False):
    """Bind, admit and gate the seal. Move it aside if any step fails."""
    destination = Path(destination)
    rejected = destination.parent / (destination.name + '.rejected')
    try:
        bind_layout(destination, record)
        admissions = None if skip_admit else admit_campaigns(destination, worktree, revision)
        local_gate = None if skip_gate else rerun_gate(destination, image)
    except BaseException:
        # Never leave a seal that failed admission or the gate at the name the
        # launch path uses.
        if rejected.exists():
            shutil.rmtree(rejected)
        os.replace(destination, rejected)
        raise
    return admissions, local_gate


def locate_run(revision, run_id=None):
    if run_id:
        return str(run_id)
    result = subprocess.run(['gh', 'run', 'list', '--repo', REPO,
                             '--commit', revision, '--limit', '50', '--json',
                             'databaseId,headSha,status,conclusion,createdAt,workflowName'],
                            capture_output=True, text=True)
    if result.returncode:
        raise RuntimeError('gh run list failed: ' + result.stderr.strip())
    runs = [run for run in json.loads(result.stdout)
            if run.get('headSha') == revision and run.get('status') == 'completed'
            and run.get('conclusion') == 'success'
            and run.get('workflowName') == 'Campaign seal']
    if not runs:
        raise RuntimeError('no successful Campaign seal run for %s; pass --run-id' % revision)
    return str(max(runs, key=lambda run: run['createdAt'])['databaseId'])


def download(run_id, revision, destination):
    destination = Path(destination)
    destination.mkdir(parents=True, exist_ok=True)
    subprocess.run(['gh', 'run', 'download', run_id, '--repo', REPO,
                    '-n', 'campaign-seal-' + revision, '-D', str(destination)],
                   check=True, stdout=sys.stderr)
    return destination


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('revision')
    parser.add_argument('--root', type=Path,
                        help='scratch/SealKV root (default: <engine>/scratch/SealKV)')
    parser.add_argument('--destination', type=Path)
    parser.add_argument('--run-id')
    parser.add_argument('--artifact-dir', type=Path,
                        help='use an extracted artifact instead of gh run download')
    parser.add_argument('--image', default='tidehunter-gcp-build:latest')
    parser.add_argument('--skip-gate', action='store_true')
    parser.add_argument('--skip-admit', action='store_true',
                        help='tooling tests only; the launch path always admits')
    args = parser.parse_args(argv)
    revision = args.revision
    if len(revision) != 40 or any(c not in '0123456789abcdef' for c in revision):
        raise SystemExit('a full lowercase commit SHA is required')
    engine = Path(subprocess.run(['git', '-C', str(SEAL_ROOT), 'rev-parse', '--show-toplevel'],
                                 capture_output=True, text=True, check=True).stdout.strip())
    common = Path(subprocess.run(['git', '-C', str(engine), 'rev-parse', '--path-format=absolute',
                                  '--git-common-dir'], capture_output=True, text=True,
                                 check=True).stdout.strip())
    base = common.parent
    candidates = [base / 'scratch/SealKV', base.parent / 'scratch/SealKV']
    default_root = next((path for path in candidates if path.is_dir()), candidates[0])
    root = (args.root or default_root).resolve()
    destination = (args.destination or root / ('seal-' + revision[:8])).resolve()
    if destination.exists():
        raise SystemExit('destination already exists: ' + str(destination))
    with tempfile.TemporaryDirectory(prefix='campaign-seal-') as temporary:
        temporary = Path(temporary)
        if args.artifact_dir:
            artifact = args.artifact_dir.resolve(strict=True)
        else:
            artifact = download(locate_run(revision, args.run_id), revision, temporary / 'artifact')
        record_path = artifact / 'SEAL.json'
        if not record_path.is_file():
            candidates = sorted(path for path in artifact.glob('*/SEAL.json') if path.is_file())
            if len(candidates) != 1:
                raise SystemExit('artifact has no unique SEAL.json')
            record_path = candidates[0]
            artifact = record_path.parent
        record = json.loads(record_path.read_text())
        seal = artifact / 'seal'
        receipt, manifest, gate = verify_record(seal, record, revision)
        worktree = root / 'worktrees' / revision
        if not worktree.exists():
            root.mkdir(parents=True, exist_ok=True)
            subprocess.run(['git', '-C', str(engine), 'worktree', 'add', '--detach',
                            str(worktree), revision], check=True, stdout=sys.stderr)
        elif subprocess.run(['git', '-C', str(worktree), 'rev-parse', 'HEAD'],
                            capture_output=True, text=True).stdout.strip() != revision:
            raise SystemExit('existing worktree is not at the requested revision')
        mapping = [(record['engine_root'], str(worktree)), (record['seal_root'], str(destination))]
        root.mkdir(parents=True, exist_ok=True)
        staged = root / ('.fetch-' + revision)
        if staged.exists():
            shutil.rmtree(staged)
        # Copy first so the downloaded artifact stays pristine and can be
        # verified again. Only the copy is rewritten to local paths.
        shutil.copytree(seal, staged, symlinks=True)
        rewrite_metadata(staged, mapping)
        os.replace(staged, destination)
        admissions, local_gate = finalize(
            destination, record, worktree, revision, args.image,
            skip_admit=args.skip_admit, skip_gate=args.skip_gate)
        sidecar = {
            'revision': revision,
            'workflow_run_id': record.get('workflow', {}).get('run_id'),
            'verified_files': len(record['files']),
            'rewritten': {relative: sha256_file(destination / relative)
                          for relative in rewrite_files(
                              sealed_campaigns(json.loads(
                                  (destination / 'campaign-manifest.json').read_text())))},
            'admissions': admissions,
            'local_gate': local_gate,
        }
        sidecar_path = root / (destination.name + '.fetch.json')
        sidecar_path.write_text(json.dumps(sidecar, indent=2, sort_keys=True) + '\n')
        summary = {
            'revision': revision,
            'seal': str(destination),
            'worktree': str(worktree),
            'workflow_run_id': record.get('workflow', {}).get('run_id'),
            'bundle_sha256': record['package']['bundle_sha256'],
            'manifest_sha256': record['package']['manifest_sha256'],
            'binary_sha256': record['package']['binary_sha256'],
            'max_glibc': record['package']['max_glibc'],
            'matrix_sha256': {name: value['matrix_sha256'] for name, value in record['campaigns'].items()},
            'gate_line': {name: value['gate_line'] for name, value in record['campaigns'].items()},
            'local_gate': local_gate,
            'admissions': admissions,
            'fetch_receipt': str(sidecar_path),
        }
        print(json.dumps(summary, indent=2, sort_keys=True))
    return 0


if __name__ == '__main__':
    sys.exit(main())
