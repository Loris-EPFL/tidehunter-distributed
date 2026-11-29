#!/usr/bin/env python3
"""Full-profile package gate for the KV campaigns.

Runs inside the guest-ABI container with libfabric 2.6.0 installed at
/usr/local/lib (the guest image layout). Calls the exact guest admission
(gcp_image_qualify.admit_package(..., 'full')), verifies every runtime path the
full qualification profile uses, and records the static dependency walk.
"""
import hashlib
import json
import os
import subprocess
import sys
from pathlib import Path

package = Path(sys.argv[1]).resolve(strict=True)
output = Path(sys.argv[2]).resolve()
sys.path[:0] = [str(package / 'source/experiments/kv-comparison'),
                str(package / 'source/experiments/gcp-rdma')]
sys.dont_write_bytecode = True
import cloud_package
import gcp_image_qualify

RUNTIME_BINARIES = ('kv-research', 'valkey-server', 'valkey-cli', 'valkey-benchmark')
STATIC_DEPENDENCIES = {
    'gcp_qualify_bootstrap._pair': [
        'runtime/bin/valkey-server', 'runtime/bin/valkey-cli', 'runtime/lib',
        'manifest.json', 'source/experiments/kv-comparison',
    ],
    'gcp_qualify_bootstrap._bake': [
        'source/experiments/kv-comparison', 'runtime/lib',
    ],
    'gcp_qualify_bootstrap._fleet_nvmet_fix': [
        'nvmet-fix', 'source/experiments/kv-comparison',
    ],
    'gcp_live_qualification.run(standard-with-live-nvmeof)': [
        'runtime/bin/kv-research', 'runtime/lib', 'manifest.json',
        'source/experiments/kv-comparison/nvme_campaign_owner.py',
    ],
    'gcp_image_qualify.guest(full)': [
        'runtime/bin/kv-research', 'runtime/bin/valkey-cli', 'runtime/lib',
        'runtime/valkey-rdma.json', 'manifest.json',
        'source/experiments/kv-comparison', 'source/experiments/gcp-rdma',
    ],
    'cloud_package.verify_directory(full, runtime=gcp)': [
        'source.zip', 'source.json', 'build.json', 'build.log',
        'runtime/bin/kv-research', 'runtime/bin/valkey-server',
        'runtime/bin/valkey-cli', 'runtime/bin/valkey-benchmark',
        'runtime/valkey-rdma.json', 'runtime/lib/libfdb_c.so',
        'runtime/fdb-client.json', 'nvmet-fix/nvmet.ko',
        'nvmet-fix/abi-admission.json', 'nvmet-fix/source.json',
        'nvmet-fix/partial-nowait-read.patch',
    ],
}

def sha(path):
    return hashlib.sha256(Path(path).read_bytes()).hexdigest()

def max_glibc(elf):
    versions = elf.get('version_requirements', {}).get('GLIBC', [])
    return max(versions, key=lambda v: tuple(int(x) for x in v.split('.'))) if versions else None

manifest = json.loads((package / 'manifest.json').read_text())
proof = cloud_package.verify_directory(package, runtime=True, provider='gcp')
# The exact function the guest runs before it starts the Valkey RDMA probe.
gcp_image_qualify.admit_package(manifest, proof, 'full')

build = json.loads((package / 'build.json').read_text())
valkey = build.get('valkey_rdma') or {}
runtime = {}
for name in RUNTIME_BINARIES:
    path = package / 'runtime/bin' / name
    if not path.is_file() or not path.stat().st_mode & 0o111:
        raise SystemExit('runtime binary missing or not executable: ' + name)
    environment = dict(os.environ, LD_LIBRARY_PATH=str(package / 'runtime/lib'))
    result = subprocess.run(['ldd', str(path)], capture_output=True, text=True,
                            timeout=60, env=environment)
    text = result.stdout + result.stderr
    if result.returncode or 'not found' in text:
        raise SystemExit('unresolved runtime library for %s:\n%s' % (name, text))
    elf_keys = {'kv-research': 'binary', 'valkey-server': 'server_elf',
                'valkey-cli': 'cli_elf', 'valkey-benchmark': 'benchmark_elf'}
    if elf_keys[name] == 'binary':
        elf = build.get('binary') or {}
    else:
        elf = valkey.get(elf_keys[name]) or {}
    runtime[name] = {
        'sha256': sha(path),
        'bytes': path.stat().st_size,
        'max_glibc': max_glibc(elf),
        'needed': elf.get('needed'),
        'ldd_ok': True,
    }
for name, flag in (('valkey-cli', '--rdma'), ('valkey-benchmark', '--rdma')):
    help_text = subprocess.run([str(package / 'runtime/bin' / name), '--help'],
                               capture_output=True, text=True, timeout=30)
    if flag not in help_text.stdout + help_text.stderr:
        raise SystemExit(name + ' lacks ' + flag)

static = {}
for site, paths in STATIC_DEPENDENCIES.items():
    checked = {}
    for relative in paths:
        path = package / relative
        checked[relative] = {
            'exists': path.exists(),
            'executable': bool(path.is_file() and path.stat().st_mode & 0o111),
        }
        if not path.exists():
            raise SystemExit('full profile needs missing package path: ' + relative)
    static[site] = checked

abi_glibc = max(proof['abi']['version_requirements']['GLIBC'],
                key=lambda v: tuple(int(x) for x in v.split('.')))
if tuple(int(x) for x in abi_glibc.split('.')) > (2, 34):
    raise SystemExit('runtime ABI exceeds guest glibc 2.34: ' + abi_glibc)

result = {
    'admit_package_full': 'pass',
    'features': manifest['features'],
    'runtime_abi_max_glibc': abi_glibc,
    'runtime': runtime,
    'static_dependencies': static,
    'proof': {key: proof[key] for key in ('manifest_sha256', 'binary_sha256', 'fabric_library', 'fabric_version')},
}
output.write_text(json.dumps(result, indent=2, sort_keys=True) + '\n')
print(json.dumps({'admit_package_full': 'pass', 'max_glibc': abi_glibc,
                  'valkey_binaries': sorted(name for name in runtime if name.startswith('valkey-'))},
                 sort_keys=True))
