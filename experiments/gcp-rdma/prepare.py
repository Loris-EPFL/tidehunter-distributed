#!/usr/bin/env python3
"""Build and qualify a sealed engine checkout without cloud credentials.

Campaign reseal (the Sui fleet package). Every campaign guest must load the
pinned nvmet module; a package without it cannot pass the S1-0 admission cells,
because a short `IOCB_NOWAIT` read on the buffered target can return
`-EREMOTEIO` on the stock module. The reviewed reseal command is:

    python3 experiments/gcp-rdma/prepare.py \
        --engine <clean checkout> --output <package-dir> --revision <full sha> \
        --spec checkpoint-work/cluster-campaign-2026-11-25/package-spec.json \
        --build-container <rocky9 build image> \
        --nvmet-fix-prefix checkpoint-work/benchmark-results/pinned-artifacts/nvmet-fix

`--nvmet-fix-prefix` is admitted statically: exactly the four reviewed files,
the pinned patch, and `nvmet.ko` with SHA-256 `5ba7b96c...`
(`experiments/nvmeof/kernel_fix.MODULE_SHA`). `mailbox_exec.publish` refuses a
Sui campaign package whose receipt carries no nvmet fix, so a reseal that omits
the flag stops before a host is rented.
"""
import argparse
import json
import os
from pathlib import Path
import re
import shutil
import subprocess
import sys
import time
import uuid

ROOT = Path(__file__).resolve().parents[2]
# The pinned campaign module (experiments/nvmeof/kernel_fix.MODULE_SHA). A
# campaign package that stages another nvmet.ko is not this review's module.
NVMET_FIX_MODULE_SHA256 = '5ba7b96c3b232e7fc0d1200b674d6210324d87ed406f8b51f4b323609ccc233a'
sys.path.insert(0, str(ROOT / 'experiments/kv-comparison'))
import cloud_package
import ci_prepare
import gcp_runtime


def checkout(repo, revision, allow_dirty=False):
    if not re.fullmatch(r'[0-9a-f]{40}', revision):
        raise ValueError('a full lowercase commit SHA is required')
    actual = cloud_package.command(['git', 'rev-parse', 'HEAD'], cwd=repo)
    dirty = cloud_package.command(['git', 'status', '--porcelain', '--untracked-files=all'], cwd=repo)
    if actual != revision or (dirty and not allow_dirty):
        raise ValueError(f'checkout {repo} must be clean and at the requested commit')

def admit_selected_features(spec, manifest):
    profile = 'focused_valkey' if spec.get('selection') == 'valkey_rdma_reads' else 'focused'
    if spec.get('mode') == 'focused':
        features = (cloud_package.FOCUSED_VALKEY_FEATURES if profile == 'focused_valkey'
                    else cloud_package.FOCUSED_FEATURES)
        if manifest.get('build_profile') != profile or manifest.get('features') != features:
            raise ValueError('focused package requires exact selected build features')
    required = set(spec['backends']) & {'tikv', 'cassandra', 'foundationdb', 'garnet', 'kvrocks'}
    if not required <= set(manifest.get('features', [])):
        raise ValueError('packaged binary lacks selected industry backend features')
    artifacts = set()
    if 'valkey_rdma' in spec['backends']:
        if 'valkey-rdma' not in manifest.get('features', []):
            raise ValueError('packaged binary lacks selected Valkey RDMA feature')
        if profile == 'focused_valkey':
            artifacts |= {'runtime/bin/valkey-server', 'runtime/bin/valkey-cli',
                          'runtime/bin/valkey-benchmark', 'runtime/valkey-rdma.json'}
    if gcp_runtime.live_mode(spec):
        artifacts.add('source/experiments/kv-comparison/nvme_campaign_owner.py')
    if spec.get('valkey_reproduction_profiles'):
        artifacts |= {'runtime/bin/valkey-benchmark', 'runtime/valkey-rdma.json',
                      'source/experiments/kv-comparison/valkey_cloud.py',
                      'source/experiments/kv-comparison/valkey_reproduction.py',
                      'source/experiments/kv-comparison/valkey-public-reproduction.json'}
    if not artifacts <= set(manifest.get('files', {})):
        raise ValueError('runtime omits selected leased or native Valkey artifacts')

def valkey_source_required(spec, focused):
    """The full-profile guest qualification starts Valkey for every standard package."""
    if not focused:
        return True
    return ("valkey_rdma" in spec["backends"]
            or ("valkey_tcp" in spec["backends"]
                and spec.get("diagnostics", {}).get("valkey_profile_limit", 0) != 0))


def admit_rocky9_abi(abi):
    for family, maximum in (('GLIBC', (2, 34)), ('GLIBCXX', (3, 4, 29))):
        for version in abi['version_requirements'][family]:
            if cloud_package.version_tuple(version) > maximum:
                raise ValueError(f'Rocky 9 build requires unsupported {family}_{version}')


def admit_sui_tool_abi(path):
    admit_rocky9_abi(cloud_package.abi_requirements(
        [cloud_package.elf_identity(Path(path).resolve(strict=True),
                                     provider='gcp')]))

def qualification_backend_arguments(focused, admitted):
    """`--backends` for the packaged qualification run.

    The shared CI manifest also names local-only IDs (the leased ordinary-file
    hybrid fixture). Cloud admission requires exactly `ci_prepare.BACKENDS`, so
    the unfocused run passes that explicit set instead of every manifest ID.
    """
    backends = ['native'] if focused else sorted(admitted)
    return ['--backends', ','.join(backends)]

def remove_build_container(name, owner):
    inspected = subprocess.run(['docker', 'container', 'inspect', name],
                               capture_output=True, text=True, timeout=30)
    if inspected.returncode:
        if any(f'No such {kind}: {name}' in inspected.stderr for kind in ('container', 'object')):
            return
        raise RuntimeError(f'cannot establish build container ownership: {inspected.stderr}')
    containers = json.loads(inspected.stdout)
    if len(containers) != 1:
        raise ValueError('ambiguous build container identity')
    container = containers[0]
    if (container.get('Name') != '/' + name
            or container.get('Config', {}).get('Labels', {}).get('io.tidehunter.gcp-build.owner') != owner
            or not re.fullmatch(r'[0-9a-f]{64}', container.get('Id', ''))):
        raise ValueError('refusing to remove an unowned build container')
    removed = subprocess.run(['docker', 'container', 'rm', '--force', container['Id']],
                             capture_output=True, text=True, timeout=30)
    if removed.returncode and not any(f'No such {kind}: {container["Id"]}' in removed.stderr
                                      for kind in ('container', 'object')):
        raise RuntimeError(f'build container cleanup failed: {removed.stderr}')


# Limits of a build container on the shared desktop, passed by `--desktop-limits`.
# The systemd scope of run-slot.sh holds only the docker client, not the daemon's
# container cgroup, so docker itself gets the bounds.
DESKTOP_CONTAINER_LIMITS = (
    "--memory", "16g",
    "--memory-swap", "16g",
    "--cpuset-cpus", "0-4,6-12,16-20,22-28",
    "--cpu-shares", "2",
    "--device-read-bps", "/dev/nvme0n1:20mb",
    "--device-write-bps", "/dev/nvme0n1:20mb",
    "--device-read-iops", "/dev/nvme0n1:300",
    "--device-write-iops", "/dev/nvme0n1:300",
)


def container_build(engine, output, image_name, timeout, deadline, with_valkey, *, focused=False, focused_valkey=False, admission_options=False, paper_client=False, desktop_limits=False):
    image = cloud_package.command(['docker', 'image', 'inspect', '--format', '{{.Id}}', image_name])
    if not re.fullmatch(r'sha256:[0-9a-f]{64}', image):
        raise ValueError('Docker did not resolve the build image to an immutable image ID')
    for path in (engine, output):
        if ',' in str(path):
            raise ValueError('Docker mount paths cannot contain commas')
    owner = uuid.uuid4().hex
    name = 'tidehunter-gcp-build-' + owner
    expiry = int(time.time() + deadline - time.monotonic() - 1200)
    cloud_package.dump(output / 'build-container-owner.json', {'name': name, 'owner': owner, 'deadline_epoch': expiry})
    argv = ['docker', 'run', '--rm', '--name', name, '--label', 'io.tidehunter.gcp-build.owner=' + owner,
            *(DESKTOP_CONTAINER_LIMITS if desktop_limits else ()),
            '--user', f'{os.getuid()}:{os.getgid()}',
            '--mount', f'type=bind,src={engine},dst={engine},readonly',
            '--mount', f'type=bind,src={output},dst={output}',
            '--workdir', str(engine),
            '--env', 'CARGO_BUILD_JOBS=2', '--env', 'CARGO_PROFILE_RELEASE_DEBUG=0',
            '--env', f'CLOUD_PACKAGE_BUILDER_IMAGE={image}',
            '--env', 'CLOUD_PACKAGE_BUILDER_RECIPE=experiments/gcp-rdma/Dockerfile.build',
            '--env', f'TIDEHUNTER_GCP_BUILD_DEADLINE_EPOCH={expiry}',
            '--env', 'TIDEHUNTER_GCP_BUILD_CHILD=0',
            image, 'bash', str(engine / 'experiments/gcp-rdma/build-container.sh'),
            str(engine), str(output), str(timeout), '1' if with_valkey else '0']
    if focused or focused_valkey or admission_options:
        argv.append('2' if focused_valkey else ('1' if focused else '0'))
    if admission_options:
        argv.append('1')
    if paper_client:
        # paper_client is positional argument 7 of build-container.sh; positions
        # 5 and 6 must be present for it to align, so fill them when the earlier
        # flags are off.
        if not (focused or focused_valkey or admission_options):
            argv.append('0')
        if not admission_options:
            argv.append('0')
        argv.append('1')
    try:
        ci_prepare.bounded(argv, deadline - 1200)
    finally:
        remove_build_container(name, owner)





def wants_paper_client(spec, paper_client=None):
    """Whether this build stages the paper stress client.

    An explicit driver decision wins (a seal can serve several windows); else
    every paper window, campaign-B or parallel-regime, states it.
    """
    if paper_client is not None:
        if type(paper_client) is not bool:
            raise ValueError('paper_client must be a boolean')
        return paper_client
    import cloud_campaign
    return cloud_campaign.requires_paper_client(spec.get('selection'))


def prepare(engine, output, revision, fabric, deadline_seconds, spec_path=None, build_container=None,
            manual_allow_dirty=False, nvmet_fix_prefix=None, paper_client=None, sui_tool=None,
            sui_tool_native=None, desktop_limits=False):
    engine = Path(engine).resolve(strict=True)
    if engine != ROOT:
        raise ValueError('preparer must execute from the selected engine checkout')
    checkout(engine, revision, allow_dirty=manual_allow_dirty)
    sui_tool_paths = {}
    if sui_tool is not None:
        sui_tool_paths["sui-tool"] = Path(sui_tool).resolve(strict=True)
    if sui_tool_native is not None:
        sui_tool_paths["sui-tool-native"] = Path(sui_tool_native).resolve(strict=True)
    sui_tool_engine = (cloud_package.admit_sui_tool_engines(sui_tool_paths, revision, engine)
                       if sui_tool_paths else None)
    frozen_inventory = cloud_package.inventory(engine)
    if manual_allow_dirty:
        import manual_campaign
        if spec_path is None:
            raise ValueError('manual dirty preparation requires the exact reviewed manual spec')
        try:
            manual_campaign._reviewed_jobs(json.loads(Path(spec_path).read_text()))
        except ValueError as exc:
            raise ValueError('manual dirty preparation requires the exact reviewed manual spec') from exc
    spec = json.loads(Path(spec_path).read_text()) if spec_path is not None else {}
    focused = spec.get('mode') == 'focused'
    focused_valkey = spec.get('selection') == 'valkey_rdma_reads'
    focused = focused or focused_valkey
    admission_options = spec.get('selection') == 'nvmeof_f9_tools'
    if admission_options and not build_container:
        raise ValueError('F9 admission-options requires --build-container for guest-compatible glibc')
    # A seal builds one package for several windows from a non-paper build
    # spec, so its driver states the paper client explicitly. The parallel fair
    # windows run the same client and need the same staged binary.
    paper_client = wants_paper_client(spec, paper_client)
    build_args = {}
    if admission_options:
        build_args['admission_options'] = True
    if paper_client:
        build_args['paper_client'] = True
    profile_args = {'focused_valkey': True} if focused_valkey else ({'focused': True} if focused else {})
    if focused:
        import manual_campaign
        manual_campaign._reviewed_jobs(spec)
    if not 1800 <= deadline_seconds <= 14400:
        raise ValueError('deadline must be 1800..14400 seconds')
    output = Path(output).absolute()
    output.mkdir(mode=0o700, parents=True, exist_ok=False)
    deadline = time.monotonic() + deadline_seconds
    if build_container:
        if fabric is not None:
            raise ValueError('--fabric-prefix cannot be combined with --build-container')
        fabric = output / 'fabric'
    else:
        fabric = Path(fabric).resolve(strict=True)
    valkey_source = None
    spec = None
    if spec_path is not None:
        spec = json.loads(Path(spec_path).read_text())
        if valkey_source_required(spec, focused):
            if focused_valkey:
                valkey_source = engine.parent / 'checkpoint-work/gcp-manual-qualified-b35a62e24b47faaf/valkey-source'
                cloud_package.valkey_source_identity(valkey_source)
                if build_container:
                    shutil.copytree(valkey_source, output / 'valkey-source')
                    valkey_source = output / 'valkey-source'
            else:
                valkey_source = output / 'valkey-source'
                if not build_container:
                    ci_prepare.bounded([sys.executable, engine / 'experiments/kv-comparison/prepare_valkey_rdma.py',
                                        '--output', valkey_source, '--cq-diagnostics'], deadline)
    fdb = None if focused else output / 'fdb-client'
    if not focused:
        ci_prepare.bounded([sys.executable, engine / 'experiments/kv-comparison/local.py', 'prepare-fdb', '--prefix', fdb], deadline)
    snapshot = output / 'snapshot'
    frozen_source = cloud_package.snapshot(engine, snapshot)
    if frozen_source['sha256'] != frozen_inventory:
        raise ValueError('checkout changed before source snapshot')
    build = output / 'build'
    remaining = min(7200, int(deadline - time.monotonic()) - 1200)
    if remaining <= 0:
        raise TimeoutError('no build and qualification reserve remains')
    if build_container:
        # seal.sh replaces `container_build` and takes no desktop limits.
        limits = {'desktop_limits': True} if desktop_limits else {}
        container_build(engine, output, build_container, remaining, deadline, valkey_source is not None,
                        **profile_args, **build_args, **limits)
    else:
        cloud_package.build(snapshot, build, fdb, fabric, timeout=remaining, valkey_source=valkey_source,
                            **profile_args, **build_args)
    if build_container:
        built = json.loads((build / 'build.json').read_text())
        admit_rocky9_abi(cloud_package.abi_requirements(
            ([built['binary'], built['fabric_build']] if focused else
             [built['binary'], built['fdb']['elf'], built['fabric_build']]) +
            ([built['valkey_rdma']['server_elf'], built['valkey_rdma']['cli_elf'],
              built['valkey_rdma']['benchmark_elf']] if valkey_source else []) +
            ([built['admission_options']['binary']] if admission_options else []) +
            ([built['paper_client']['binary']] if paper_client else [])))
    if sui_tool is not None:
        admit_sui_tool_abi(sui_tool)
    if sui_tool_native is not None:
        admit_sui_tool_abi(sui_tool_native)
    package = output / 'package'
    cloud_package.stage(engine, snapshot, build, fdb, package,
                        valkey_source=valkey_source, nvmet_fix_prefix=nvmet_fix_prefix,
                        sui_tool=sui_tool, sui_tool_native=sui_tool_native, **profile_args)
    if nvmet_fix_prefix is not None:
        staged = json.loads((package / 'manifest.json').read_text()).get('nvmet_fix') or {}
        if staged.get('module_sha256') != NVMET_FIX_MODULE_SHA256:
            raise ValueError(
                'the staged nvmet fix is not the pinned module '
                + NVMET_FIX_MODULE_SHA256)
    if (package / 'bundle.tar.gz').stat().st_size > 512 << 20:
        raise ValueError('compressed KV runtime exceeds guest download limit')
    env = cloud_package.clean_environment()
    if focused:
        for key in ('FDB_CLIENT_LIB_DIR', 'FDB_CLIENT_LIB_PATH', 'LIBRARY_PATH'):
            env.pop(key, None)
        env.update({'LD_LIBRARY_PATH': str(fabric / 'lib'), 'FI_PROVIDER': 'tcp;ofi_rxm'})
    else:
        shutil.copy2((fabric / 'lib/libfabric.so.1').resolve(strict=True), fdb / 'lib/libfabric.so.1')
        env.update({'FDB_CLIENT_LIB_DIR': str(fdb / 'lib'), 'FDB_CLIENT_LIB_PATH': str(fdb / 'lib'),
                    'LD_LIBRARY_PATH': f'{fdb}/lib:{fabric}/lib', 'FI_PROVIDER': 'tcp;ofi_rxm'})
    raw = output / 'qualification-raw'
    qualification_command = [sys.executable, engine / 'experiments/kv-comparison/campaign.py', '--manifest',
                             engine / 'experiments/kv-comparison/ci.json', '--binary', package / 'runtime/bin/kv-research',
                             '--qualification', '--output', raw]
    qualification_command.extend(qualification_backend_arguments(focused, ci_prepare.BACKENDS))
    ci_prepare.bounded(qualification_command, deadline, environment=env, cwd=engine)
    proof = output / 'qualification'
    proof.mkdir()
    for receipt in sorted(raw.glob('*/receipt.json')):
        dest = proof / receipt.parent.name
        dest.mkdir()
        for name in ('receipt.json', 'config.json', 'normalized-config.json', 'run.log', 'client-resources.jsonl'):
            shutil.copy2(receipt.parent / name, dest / name)
        (dest / 'result').mkdir()
        for name in ('manifest.json', 'summary.json', 'samples.csv', 'metrics.prom'):
            shutil.copy2(receipt.parent / 'result' / name, dest / 'result' / name)
    if valkey_source is not None:
        ci_prepare.bounded([sys.executable, engine / 'experiments/kv-comparison/qualify_valkey_tcp.py',
                            '--runtime', package / 'runtime', '--binary', package / 'runtime/bin/kv-research',
                            '--example', engine / 'benchmarks/kv-research/example.json',
                            '--output', proof / 'valkey-libvalkey-tcp'], deadline, environment=env, cwd=engine)
    manifest = json.loads((package / 'manifest.json').read_text())
    if spec is not None:
        admit_selected_features(spec, manifest)
    ready = {'schema_version': 1, 'engine_sha': revision, 'binary_sha256': manifest['binary_sha256'],
             'binary_blake2b512': manifest['binary_blake2b512'],
             'qualification_files': ci_prepare.proof_inventory(proof)}
    ci_prepare.admit_qualification(proof, ready, **({'focused': True} if focused else {}))
    verified = cloud_package.verify_directory(package)
    source = cloud_package.admit_source(package)
    checkout(engine, revision, allow_dirty=manual_allow_dirty)
    if (source['revision'] != revision or (source['dirty'] and not manual_allow_dirty)
            or source['dirty'] != frozen_source['dirty'] or source['branch'] != frozen_source['branch']
            or source['sha256'] != frozen_inventory or source['sha256'] != cloud_package.inventory(engine)):
        raise ValueError('packaged source no longer matches frozen checkout')
    receipt = {'archive_path': str((package / 'bundle.tar.gz').resolve()),
               'sha256': ci_prepare.sha(package / 'bundle.tar.gz'), 'source_sha256': verified['source_sha256'],
               'source_revision': revision, 'binary_sha256': verified['binary_sha256'],
               'binary_blake2b512': verified['binary_blake2b512'], 'qualification': ready,
               'manifest_sha256': verified['manifest_sha256'], 'abi': verified['abi']}
    if 'nvmet_fix' in verified:
        receipt['nvmet_fix'] = verified['nvmet_fix']
    if sui_tool_engine is not None:
        receipt['sui_tool_engine'] = sui_tool_engine
    cloud_package.dump(output / 'package-receipt.json', receipt)
    return receipt

def admit_transfer(output, revision):
    output = Path(output).resolve(strict=True)
    checkout(ROOT, revision)
    receipt_path = output / 'package-receipt.json'
    receipt = json.loads(receipt_path.read_text())
    package = output / 'package'
    verified = cloud_package.verify_directory(package)
    source = cloud_package.admit_source(package)
    if (source['revision'] != revision or source['dirty'] or source['sha256'] != cloud_package.inventory(ROOT)
            or receipt.get('source_revision') != revision
            or any(receipt.get(k) != verified[k] for k in ('source_sha256', 'binary_sha256', 'binary_blake2b512', 'manifest_sha256', 'abi'))
            or receipt.get('sha256') != ci_prepare.sha(package / 'bundle.tar.gz')):
        raise ValueError('transferred package does not match the current checkout and binary')
    archive = package / 'bundle.tar.gz'
    if archive.stat().st_size > 512 << 20:
        raise ValueError('compressed KV runtime exceeds guest download limit')
    archive_identity = cloud_package.verify_archive(archive, receipt['sha256'])
    if any(archive_identity.get(k) != verified[k] for k in ('source_sha256', 'binary_sha256', 'binary_blake2b512')):
        raise ValueError('transferred runtime archive differs from qualified directory')
    proof = receipt.get('qualification', {})
    if proof.get('engine_sha') != revision or proof.get('binary_sha256') != verified['binary_sha256'] or proof.get('binary_blake2b512') != verified['binary_blake2b512']:
        raise ValueError('qualification does not match transferred source and binary')
    admit_selected_features(json.loads((output / 'spec.json').read_text()),
                            json.loads((package / 'manifest.json').read_text()))
    ci_prepare.admit_qualification(output / 'qualification', proof)
    receipt['archive_path'] = str((package / 'bundle.tar.gz').resolve())
    cloud_package.dump(receipt_path, receipt)
    return receipt


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--engine', type=Path, default=ROOT)
    parser.add_argument('--output', type=Path, required=True)
    parser.add_argument('--revision', required=True)
    parser.add_argument('--fabric-prefix', type=Path)
    parser.add_argument('--build-container', help='local Rocky 9 build image; builds fabric and Valkey inside it')
    parser.add_argument('--desktop-limits', action='store_true',
                        help='required for a container build on the shared desktop (20 MB/s, 300 IOPS); '
                             'start the command through ~/th/run-slot.sh')
    parser.add_argument('--deadline', type=int, default=10800)
    parser.add_argument('--spec', type=Path)
    parser.add_argument('--sui-tool', type=Path,
                        help='optional Sui fork sui-tool binary to seal at runtime/bin/sui-tool')
    parser.add_argument('--sui-tool-native', type=Path,
                        help='optional native single-host Sui tool to seal at runtime/bin/sui-tool-native')
    parser.add_argument(
        '--nvmet-fix-prefix', type=Path,
        help='statically admitted nvmet kernel fix prefix; the campaign reseal uses '
             'checkpoint-work/benchmark-results/pinned-artifacts/nvmet-fix (nvmet.ko '
             'SHA-256 5ba7b96c...) and a campaign package without it is refused')
    parser.add_argument('--admit-transfer', action='store_true')
    parser.add_argument('--manual-allow-dirty', action='store_true',
                        help='allow a frozen dirty checkout only for the reviewed manual KV campaign')
    args = parser.parse_args()
    # `~/th/run-slot.sh` marks the shared desktop; it sets TH_SLOT_HELD for its job.
    if args.build_container and (Path.home() / 'th/run-slot.sh').is_file() and not args.desktop_limits:
        parser.error('a container build on the shared desktop requires --desktop-limits')
    if args.desktop_limits and not (args.build_container and os.environ.get('TH_SLOT_HELD') == '1'):
        parser.error('--desktop-limits requires --build-container and a start through ~/th/run-slot.sh')
    if args.manual_allow_dirty and args.admit_transfer:
        parser.error('--manual-allow-dirty is only for manual KV preparation')
    if args.nvmet_fix_prefix and args.admit_transfer:
        parser.error('--nvmet-fix-prefix is only for KV package preparation')
    if args.admit_transfer:
        result = admit_transfer(args.output, args.revision)
    else:
        if bool(args.fabric_prefix) == bool(args.build_container):
            parser.error('KV preparation requires exactly one of --fabric-prefix and --build-container')
        result = prepare(args.engine, args.output, args.revision, args.fabric_prefix, args.deadline, args.spec,
                         args.build_container, manual_allow_dirty=args.manual_allow_dirty,
                         nvmet_fix_prefix=args.nvmet_fix_prefix, sui_tool=args.sui_tool,
                         sui_tool_native=args.sui_tool_native, desktop_limits=args.desktop_limits)
    print(json.dumps(result, sort_keys=True))


if __name__ == '__main__':
    main()
