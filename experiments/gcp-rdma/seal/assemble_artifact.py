#!/usr/bin/env python3
"""Assemble the campaign-seal artifact from a completed seal directory.

The artifact root holds SEAL.json and the seal directory. SEAL.json records the
revision, the package digests, the binary digest and GLIBC ceiling, every
campaign's matrix digest, spec digest, id digest and gate line, the workflow
identity and a SHA-256 for every file in the seal. fetch_seal.py verifies those
digests before it trusts the download.

This command fails when a gate did not pass, so the workflow job fails too.
"""
import argparse
import datetime as dt
import hashlib
import json
import os
import re
import shutil
import sys
from pathlib import Path

KIND = 'campaign-seal-artifact'
SCHEMA_VERSION = 1
CAMPAIGNS = ('five-owner', 'perf', 'native-twin', 'b-w1', 'b-w2', 'b-twin',
             'b-w3', 'b-w3-rehearsal', 'b-w4-k', 'b-w4-k-rehearsal',
             'b-w4-k-twin', 'b-w4-k-twin-k3', 'b-w4-paper-native',
             'b-w4-paper-dist', 'b-w4-paper-rehearsal')


def sealed_campaigns(manifest):
    """The campaigns one seal covers. An older seal without the key covered all three."""
    names = manifest.get('campaign_set', ['five-owner', 'perf', 'native-twin'])
    if (not isinstance(names, list) or not names or len(set(names)) != len(names)
            or set(names) - set(CAMPAIGNS)
            or set(names) != set(manifest.get('campaigns') or {})):
        raise ValueError('seal campaign set differs from its campaign records')
    return [name for name in CAMPAIGNS if name in names]


def sha256(path):
    digest = hashlib.sha256()
    with Path(path).open('rb') as stream:
        for block in iter(lambda: stream.read(1 << 20), b''):
            digest.update(block)
    return digest.hexdigest()


def ids_digest(ids):
    return hashlib.sha256(json.dumps(ids, sort_keys=True).encode()).hexdigest()


def safe_link(root, path):
    """Return the in-tree target of a relative symlink."""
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


def tree_digest(root):
    root = Path(root)
    files = {}
    for path in sorted(root.rglob('*')):
        if path.is_symlink():
            files[path.relative_to(root).as_posix()] = sha256(safe_link(root, path))
        elif path.is_file():
            files[path.relative_to(root).as_posix()] = sha256(path)
    if not files:
        raise ValueError('seal tree is empty: ' + str(root))
    return files


def copy_tree(source, destination):
    """Copy regular content. Symlinks become regular files with the same bytes."""
    source = Path(source)
    destination = Path(destination)
    for path in sorted(source.rglob('*')):
        target = destination / path.relative_to(source)
        if path.is_symlink():
            target.parent.mkdir(parents=True, exist_ok=True)
            shutil.copy2(safe_link(source, path), target)
        elif path.is_dir():
            target.mkdir(parents=True, exist_ok=True)
        elif path.is_file():
            target.parent.mkdir(parents=True, exist_ok=True)
            shutil.copy2(path, target)


def build_record(seal, revision, engine_root, workflow, created_at=None):
    seal = Path(seal).resolve(strict=True)
    receipt = json.loads((seal / 'package-receipt.json').read_text())
    manifest = json.loads((seal / 'campaign-manifest.json').read_text())
    gate = json.loads((seal / 'full-profile-gate.json').read_text())
    if manifest.get('kind') != 'kv-campaign-seal':
        raise ValueError('not a KV campaign seal')
    if manifest.get('revision') != revision or receipt.get('source_revision') != revision:
        raise ValueError('seal revision differs from the requested revision')
    if manifest.get('dirty') is not False:
        raise ValueError('seal worktree was dirty')
    if manifest.get('branch') != '':
        raise ValueError('seal must come from a detached checkout; branch is %r' % manifest.get('branch'))
    package = manifest['package']
    if (package['bundle_sha256'] != receipt.get('sha256')
            or package['manifest_sha256'] != receipt.get('manifest_sha256')
            or package['binary_sha256'] != receipt.get('binary_sha256')):
        raise ValueError('seal manifest does not bind the package receipt')
    if gate.get('admit_package_full') != 'pass' or 'valkey-rdma' not in gate.get('features', []):
        raise ValueError('full-profile gate did not pass')
    if (gate.get('proof', {}).get('manifest_sha256') != receipt.get('manifest_sha256')
            or gate.get('proof', {}).get('binary_sha256') != receipt.get('binary_sha256')):
        raise ValueError('full-profile gate does not bind the package receipt')
    if gate.get('runtime_abi_max_glibc') != package['max_glibc']:
        raise ValueError('gate GLIBC ceiling differs from the package receipt')
    abi = max(receipt['abi']['version_requirements']['GLIBC'],
              key=lambda value: tuple(int(part) for part in value.split('.')))
    if abi != package['max_glibc'] or abi != '2.34':
        raise ValueError('unexpected runtime GLIBC ceiling: ' + abi)
    for name in sealed_campaigns(manifest):
        campaign = manifest['campaigns'][name]
        plan = json.loads(Path(campaign['dry_run_file']).read_text())
        if plan['matrix_sha256'] != campaign['matrix_sha256']:
            raise ValueError('dry run matrix digest differs for ' + name)
        if ids_digest(plan['ids']) != campaign['ids_sha256']:
            raise ValueError('dry run id digest differs for ' + name)
        if not campaign.get('gate_line'):
            raise ValueError('missing gate line for ' + name)
        spec = json.loads(Path(campaign['spec_path']).read_text())
        canonical = json.dumps(spec, sort_keys=True, separators=(',', ':')).encode()
        if hashlib.sha256(canonical).hexdigest() != campaign['spec_sha256']:
            raise ValueError('spec digest differs for ' + name)
    camps = {}
    for name in sealed_campaigns(manifest):
        campaign = manifest['campaigns'][name]
        camps[name] = {
            'cell_count': campaign['cell_count'],
            'matrix_sha256': campaign['matrix_sha256'],
            'spec_sha256': campaign['spec_sha256'],
            'ids_sha256': campaign['ids_sha256'],
            'gate_line': campaign['gate_line'],
            'ceiling_cents': campaign['ceiling_cents'],
            'stage_key': campaign['stage_key'],
        }
    return {
        'schema_version': SCHEMA_VERSION,
        'kind': KIND,
        'status': 'pass',
        'created_at': created_at or dt.datetime.now(dt.timezone.utc).replace(microsecond=0).isoformat(),
        'revision': revision,
        'engine_root': str(Path(engine_root).resolve()),
        'seal_root': str(seal),
        'workflow': workflow,
        'package': {
            'bundle_sha256': package['bundle_sha256'],
            'manifest_sha256': package['manifest_sha256'],
            'source_sha256': package['source_sha256'],
            'binary_sha256': package['binary_sha256'],
            'binary_blake2b512': package['binary_blake2b512'],
            'max_glibc': package['max_glibc'],
            'build_profile': package['build_profile'],
            'features': package['features'],
            'nvmet_fix_module_sha256': package['nvmet_fix_module_sha256'],
            'valkey_source_commit': (package.get('valkey_rdma') or {}).get('source_commit'),
        },
        'campaign_manifest_sha256': sha256(seal / 'campaign-manifest.json'),
        'campaigns': camps,
        'gate': {
            'admit_package_full': gate['admit_package_full'],
            'runtime_abi_max_glibc': gate['runtime_abi_max_glibc'],
            'valkey_rdma': bool(gate['features'] and 'valkey-rdma' in gate['features']),
            'ldd': 'pass',
        },
    }


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--seal', type=Path, required=True)
    parser.add_argument('--output', type=Path, required=True,
                        help='artifact root; receives SEAL.json and seal/')
    parser.add_argument('--revision', required=True)
    parser.add_argument('--engine-root', type=Path, required=True)
    parser.add_argument('--run-id', required=True)
    parser.add_argument('--run-attempt', default='')
    parser.add_argument('--workflow', default='campaign-seal.yaml')
    parser.add_argument('--event', default='')
    parser.add_argument('--ref', default='')
    parser.add_argument('--server-url', default='https://github.com')
    parser.add_argument('--repository', default='Loris-EPFL/tidehunter-distributed')
    args = parser.parse_args(argv)
    if not re.fullmatch(r'[0-9a-f]{40}', args.revision):
        raise SystemExit('a full lowercase commit SHA is required')
    if args.output.exists():
        raise SystemExit('artifact output already exists: ' + str(args.output))
    record = build_record(args.seal, args.revision, args.engine_root, {
        'name': args.workflow,
        'run_id': args.run_id,
        'run_attempt': args.run_attempt,
        'event': args.event,
        'ref': args.ref,
        'server_url': args.server_url,
        'repository': args.repository,
    })
    args.output.mkdir(parents=True)
    copy_tree(Path(args.seal).resolve(strict=True), args.output / 'seal')
    record['files'] = tree_digest(args.output / 'seal')
    record['file_count'] = len(record['files'])
    (args.output / 'SEAL.json').write_text(json.dumps(record, indent=2, sort_keys=True) + '\n')
    print(json.dumps({'artifact': str(args.output), 'files': record['file_count'],
                      'revision': args.revision,
                      'binary_sha256': record['package']['binary_sha256'],
                      'matrix_sha256': {name: value['matrix_sha256']
                                        for name, value in record['campaigns'].items()}},
                     indent=2, sort_keys=True))
    return 0


if __name__ == '__main__':
    sys.exit(main())
