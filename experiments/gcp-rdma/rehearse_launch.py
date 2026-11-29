#!/usr/bin/env python3
"""One local command for the five-owner campaign launch path.

The command rehearses the reviewed five-owner KV campaign through the same
chain the cloud uses:

    seal -> package admission -> manual_campaign.run -> Compute create
    -> guest fleet bootstrap -> pair + live NVMe-oF qualification
    -> image receipt mint/admit -> gcp_runtime -> Controller.run (68 cells)
    -> terminal export -> fleet delete -> scoped kernel teardown

Only the cloud boundary is faked: the GCE metadata identity and JSON API, the
IAM/CRM permission calls, the GCS object store, and the host facilities a
container cannot own (GCE local SSD, IRDMA NIC, systemd, the CIQ RPM and the
cloud nvmet candidate). Each substitution is a named gap with a static gate.

The host stays unprivileged. A privileged driver container performs the
scoped kernel work (one dummy link, one rxe device, nvmet cleanup) exactly as
`rehearse_kv.py` does, and reuses its ownership proof and teardown report.
"""
import argparse
import asyncio
import hashlib
import json
import os
from pathlib import Path
import re
import shutil
import subprocess
import sys
import time
import traceback
import uuid

HERE = Path(__file__).resolve().parent
ENGINE = HERE.parents[1]
for _relative in ('experiments/gcp-rdma', 'experiments/kv-comparison',
                  'experiments/sui-checkpoint'):
    _path = str(ENGINE / _relative)
    if _path not in sys.path:
        sys.path.insert(0, _path)
DRIVER_WORK = '/var/lib/th-reh'
BUCKET = 'mysten-research-bench-artifacts'
PROJECT = 'mysten-research'
SERVICE_ACCOUNT = 'bench-guest@mysten-research.iam.gserviceaccount.com'
ZONE = 'us-central1-a'
MACHINE_TYPE = 'z4m-highmem-16'
IMAGE_ID = '900000000000000001'
FLEET = 6
CONTAINER_PREFIX = 'reh-launch-'
NODE_MEMORY = '2g'
BUILD_MEMORY = '10g'
DEFAULT_REHEARSAL_IMAGE = 'tidehunter-launch-rehearsal:latest'
DEFAULT_BUILD_IMAGE = 'tidehunter-gcp-build:latest'


NON_RUNNABLE = (
    'this container launch rehearsal is marked NON-RUNNABLE: all six guests '
    'share one kernel and one network namespace, so gcp_live_qualification._route '
    'sees every peer as a local/loopback route and rejects it, and the global '
    'nvmet port ids (1000-1009 and the headroom 19001) collide across the five '
    'owners. The unchanged probes need isolated kernels (KVM VMs). Do not run '
    'this path; dry-run only.')


NATIVE_NON_RUNNABLE = (
    'this native-twin live rehearsal is marked NON-RUNNABLE: it consumes the '
    'pair evidence of the five-owner rehearsal, whose live path is itself '
    'disabled, and its guest bootstrap contract has not been exercised on a '
    'real one-instance fleet. Dry-run only until those are resolved.')


class RehearsalError(RuntimeError):
    pass


def run(argv, *, check=True, timeout=600, capture=True, env=None):
    result = subprocess.run([str(item) for item in argv], text=True, capture_output=capture,
                            timeout=timeout, env=env)
    if check and result.returncode != 0:
        raise RehearsalError('command failed: ' + ' '.join(map(str, argv)) + '\n'
                             + ((result.stderr or '')[-4000:]))
    return result


def docker(*argv, check=True, timeout=600):
    return run(['docker', *argv], check=check, timeout=timeout)


def sha256_file(path):
    digest = hashlib.sha256()
    with Path(path).open('rb') as stream:
        for block in iter(lambda: stream.read(1 << 20), b''):
            digest.update(block)
    return digest.hexdigest()


def sanitize_tag(tag):
    value = re.sub(r'[^a-z0-9-]', '-', str(tag).lower()).strip('-')
    value = value[:12].strip('-')
    if not value:
        raise RehearsalError('a nonempty lowercase tag is required')
    return value


def git(*argv, cwd=HERE):
    return run(['git', '-C', str(cwd), *argv]).stdout.strip()


def local_nvmet():
    srcversion = Path('/sys/module/nvmet/srcversion').read_text().strip()
    note = Path('/sys/module/nvmet/notes/.note.gnu.build-id').read_bytes()
    import struct
    namesz, descsz, kind = struct.unpack_from('<III', note)
    start = 12 + ((namesz + 3) & ~3)
    if kind != 3 or descsz != 20 or len(note) < start + descsz:
        raise RehearsalError('loaded nvmet build ID note is invalid')
    return {'nvmet_srcversion': srcversion,
            'nvmet_build_id': note[start:start + descsz].hex()}


# ---------------------------------------------------------------------------
# Outer command: prepare the detached engine and seal, then enter the driver.
# ---------------------------------------------------------------------------

def ensure_engine(work, revision):
    engine = work / 'engine'
    if (engine / '.git').exists() or engine.is_dir():
        head = run(['git', '-C', str(engine), 'rev-parse', 'HEAD'], check=False).stdout.strip()
        if head == revision:
            return engine
        raise RehearsalError('the rehearsal engine worktree is not at ' + revision)
    engine.parent.mkdir(parents=True, exist_ok=True)
    git('worktree', 'add', '--detach', str(engine), revision)
    if git('rev-parse', 'HEAD', cwd=engine) != revision:
        raise RehearsalError('detached engine worktree revision mismatch')
    if git('status', '--porcelain', cwd=engine):
        raise RehearsalError('detached engine worktree is dirty')
    return engine


def seal_package(args, engine, revision):
    seal = args.package or (args.work / 'seal')
    seal = Path(seal).resolve()
    if (seal / 'package-receipt.json').exists():
        return seal
    nvmet = args.nvmet_fix or Path(
        '/home/hybr1d/Desktop/PDM/TideHunter/scratch/SealKV/ci-seal-ed7e5ef1/package/nvmet-fix')
    wheels = args.wheels or Path(
        '/home/hybr1d/Desktop/PDM/TideHunter/scratch/SealKV/ci-seal-ed7e5ef1/preparation-assets')
    for path, what in ((nvmet, 'SEAL_NVMET_FIX'), (wheels, 'SEAL_WHEELS_DIR')):
        if not Path(path).exists():
            raise RehearsalError(what + ' is absent: ' + str(path))
    script = engine / 'experiments/gcp-rdma/seal/seal.sh'
    if not script.exists():
        raise RehearsalError('the tracked seal is absent at the rehearsed commit: ' + str(script))
    environment = dict(os.environ,
                       SEAL_WORKTREE=str(engine),
                       SEAL_NVMET_FIX=str(nvmet),
                       SEAL_WHEELS_DIR=str(wheels),
                       SEAL_STATE_DIR=str(args.work / 'seal-state'),
                       SEAL_CARGO_TARGET=str(args.cargo_target or (args.work / 'seal-target')),
                       SEAL_CONTAINER_HOME=str(args.container_home or (args.work / 'seal-home')),
                       SEAL_BUILD_IMAGE=args.build_image)
    print('seal: ' + ' '.join([str(script), revision, str(seal)]), flush=True)
    result = subprocess.run(['/usr/bin/flock', '/tmp/th-cargo.lock',
                             str(script), revision, str(seal)], env=environment)
    if result.returncode != 0:
        raise RehearsalError('the tracked seal failed; see ' + str(args.work / 'seal-state/logs'))
    return seal


def ensure_image(engine, image):
    if docker('image', 'inspect', image, check=False).returncode == 0:
        return
    dockerfile = Path(engine) / 'experiments/gcp-rdma/Dockerfile.launch-rehearsal'
    if not dockerfile.exists():
        raise RehearsalError('the launch rehearsal Dockerfile is absent: ' + str(dockerfile))
    run(['/usr/bin/flock', '/tmp/th-cargo.lock', 'docker', 'build',
         '--memory', BUILD_MEMORY, '--memory-swap', BUILD_MEMORY,
         '-f', str(dockerfile), '-t', image, str(dockerfile.parent)], timeout=3600)


def outer(argv):
    args = parse_args(argv)
    if not args.dry_run:
        raise RehearsalError(NATIVE_NON_RUNNABLE
                             if args.campaign == 'native-twin' else NON_RUNNABLE)
    args.tag = sanitize_tag(args.tag or uuid.uuid4().hex[:8])
    revision = args.revision or git('rev-parse', 'HEAD')
    args.work = Path(args.work).resolve() / ('launch-' + args.tag)
    args.work.mkdir(parents=True, exist_ok=True)
    engine = ensure_engine(args.work, revision)
    seal = seal_package(args, engine, revision)
    image = args.driver_image or args.image
    ensure_image(engine, image)
    docker('image', 'inspect', image)
    docker('image', 'inspect', args.build_image)
    git_dirs = sorted({git('rev-parse', '--absolute-git-dir', cwd=engine),
                       git('rev-parse', '--path-format=absolute', '--git-common-dir',
                           cwd=engine)})
    for path in git_dirs:
        if not Path(path).is_dir():
            raise RehearsalError('the engine git directory is absent: ' + path)
    inner = [str(Path(engine) / 'experiments/gcp-rdma/rehearse_launch.py'),
             '--inside', '--work', str(args.work), '--engine', str(engine),
             '--tag', args.tag, '--revision', revision, '--seal', str(seal),
             '--campaign', args.campaign,
             '--image', args.image, '--driver-image', image,
             '--build-image', args.build_image,
             '--rdma-device', args.rdma_device,
             '--cells', str(args.cells), '--keep' if args.keep else '--no-keep']
    if args.image_receipt is not None:
        inner += ['--image-receipt', str(args.image_receipt)]
    if args.dry_run:
        inner.append('--dry-run')
    extra = ([str(Path(args.image_receipt).resolve())]
             if args.image_receipt is not None else [])
    command = driver_argv(image=image, engine=engine, work=args.work, tag=args.tag,
                          inner=inner, docker_socket=True, git_dirs=git_dirs,
                          extra_mounts=extra)
    print('driver: ' + ' '.join(command), flush=True)
    return subprocess.run(command).returncode


def driver_argv(*, image, engine, work, tag, inner, docker_socket, git_dirs=(),
                extra_mounts=()):
    name = CONTAINER_PREFIX + tag + '-driver'
    mounts = [
        '-v', '/sys/kernel/config:/sys/kernel/config',
        '-v', '/sys:/sys:ro',
        '-v', '/dev:/dev',
        '-v', '/lib/modules:/lib/modules:ro',
        '-v', '/sys/fs/cgroup:/sys/fs/cgroup:ro',
        '-v', f'{DRIVER_WORK}:{DRIVER_WORK}',
        '-v', f'{engine}:{engine}:ro',
        '-v', f'{work}:{work}',
    ]
    for path in git_dirs:
        mounts += ['-v', f'{path}:{path}:ro']
    for path in extra_mounts:
        mounts += ['-v', f'{path}:{path}:ro']
    if docker_socket:
        mounts += ['-v', '/var/run/docker.sock:/var/run/docker.sock']
    return ['docker', 'run', '--rm', '-i', '--name', name,
            '--privileged', '--network', 'host', '--pid', 'host', '--cgroupns', 'host',
            '--memory', NODE_MEMORY, '--memory-swap', NODE_MEMORY,
            '-e', 'PYTHONDONTWRITEBYTECODE=1',
            '-e', 'GIT_OPTIONAL_LOCKS=0',
            *mounts, image,
            '/opt/tidehunter-python/bin/python3', *inner]


# ---------------------------------------------------------------------------
# Inner command: the cloud-free campaign.
# ---------------------------------------------------------------------------

def parse_args(argv):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--work', type=Path,
                        default=Path('/home/hybr1d/Desktop/PDM/TideHunter/scratch/LaunchRehearsal'))
    parser.add_argument('--tag', default=None)
    parser.add_argument('--revision', default=None)
    parser.add_argument('--seal', type=Path, default=None)
    parser.add_argument('--package', type=Path, default=None)
    parser.add_argument('--nvmet-fix', type=Path, default=None)
    parser.add_argument('--wheels', type=Path, default=None)
    parser.add_argument('--cargo-target', type=Path, default=None)
    parser.add_argument('--container-home', type=Path, default=None)
    parser.add_argument('--image', default=DEFAULT_REHEARSAL_IMAGE)
    parser.add_argument('--driver-image', default=None)
    parser.add_argument('--build-image', default=DEFAULT_BUILD_IMAGE)
    parser.add_argument('--engine', type=Path, default=None)
    parser.add_argument('--campaign', choices=('five-owner', 'native-twin'),
                        default='five-owner')
    parser.add_argument('--staged', action='store_true',
                        help='run the risk-ordered resumable stage plan')
    parser.add_argument('--from', dest='from_stage', default=None)
    parser.add_argument('--only', default=None)
    parser.add_argument('--force', action='store_true')
    parser.add_argument('--evidence', type=Path, default=None,
                        help='launch #2 diagnostic directory for S2')
    parser.add_argument('--image-receipt', type=Path, default=None,
                        help='five-owner rehearsal output tree carrying pair diagnostics')
    parser.add_argument('--rdma-device', default='rxe0')
    parser.add_argument('--cells', default='all')
    parser.add_argument('--keep', dest='keep', action='store_true')
    parser.add_argument('--no-keep', dest='keep', action='store_false')
    parser.add_argument('--inside', action='store_true')
    parser.add_argument('--dry-run', action='store_true')
    parser.set_defaults(keep=False)
    return parser.parse_args(argv)


def main(argv=None):
    argv = list(sys.argv[1:] if argv is None else argv)
    args = parse_args(argv)
    if args.staged or args.from_stage or args.only:
        return staged(args)
    if args.dry_run and not args.inside:
        # Dry run stays on the host: no kernel object, no container.
        args.tag = sanitize_tag(args.tag or 'dryrun')
        revision = args.revision or git('rev-parse', 'HEAD')
        print(json.dumps(plan(args, revision), indent=2, sort_keys=True))
        return 0
    if not args.inside:
        return outer(argv)
    return inner(args)


def plan(args, revision):
    import manual_campaign
    if args.campaign == 'native-twin':
        return native_plan(revision)
    matrix = manual_campaign.dry_run(None)
    spec = {'suite': 'kv', 'owners': 5, 'cells': matrix['cells'],
            'tiers': ['synchronous', 'native'],
            'backends': ['tidehunter_nvme_rdma'], 'window_hours': 4,
            'matrix_sha256': matrix['matrix_sha256'],
            'modeled_minutes': matrix['modeled_minutes']}
    return {
        'schema_version': 1,
        'revision': revision,
        'work': str(args.work),
        'image': args.image,
        'rdma_device': args.rdma_device,
        'spec': spec,
        'fleet': FLEET,
        'root_steps': [
            'modprobe nvmet nvmet_tcp nvmet_rdma nvme_fabrics nvme_tcp nvme_rdma rdma_cm rdma_rxe',
            'confirm /sys/kernel/config/nvmet, /dev/nvme-fabrics and /dev/infiniband/rdma_cm',
        ],
        'fakes': ['GCE metadata + JSON API', 'IAM/CRM permissions', 'GCS object store'],
        'expected_wall_time': '5-8 h (seal 20-40 min, pair/live 30-50 min, 68 cells)',
        'expected_resources': '20 CPUs, 24-31 GiB RAM, 60-100 GiB free disk, one rxe device',
    }


def native_plan(revision):
    import manual_campaign
    matrix = manual_campaign.dry_run(manual_campaign.native_twin_spec())
    return {
        'schema_version': 1,
        'campaign': 'native-twin',
        'revision': revision,
        'cells': matrix['cells'],
        'matrix_sha256': matrix['matrix_sha256'],
        'spec_sha256': matrix['spec_sha256'],
        'modeled_minutes': matrix['modeled_minutes'],
        'reservation_hours': matrix['reservation_hours'],
        'ceiling_cents': matrix['ceiling_cents'],
        'compute_cents': matrix['compute_cents'],
        'expected_wall_time': '3-5 h (194.6 min modelled, one host)',
        'expected_resources': '1 guest container 2g, 10-20 GiB RAM, 40-60 GiB disk',
        'root_steps': [],
        'root_note': ('none: the native twin selects no RDMA backend, starts no '
                      'nvmet target, and needs no kernel module or rxe device'),
    }


def require_native_surface():
    problems = []
    for tool in ('docker', 'ip', 'git'):
        if shutil.which(tool) is None:
            problems.append('missing tool: ' + tool)
    if problems:
        raise RehearsalError('; '.join(problems))


def pinned_receipt(seal, base_image, source, store, work):
    """Re-mint a rehearsal image receipt from a five-owner pair's diagnostics.

    The native twin boots the same image and reuses the pair receipt; it does
    not run a pair qualification of its own. The cloud campaign also consumes a
    pinned receipt. The two diagnostic files are re-uploaded into this run's
    store, then the rehearsal receipt is minted and pinned at a fresh run key.
    """
    import gcp_image_receipt
    source = Path(source)
    diagnostics = sorted(source.glob('*-diagnostic.json'))
    if len(diagnostics) != 2:
        diagnostics = sorted(source.glob('qualification/*/*/diagnostic.json'))
    if len(diagnostics) != 2:
        raise RehearsalError(
            'the native twin needs the two pair diagnostics from a five-owner '
            'rehearsal output tree under --image-receipt: ' + str(source))
    package_receipt = json.loads((seal / 'package-receipt.json').read_text())
    receipt_run = 'bench-' + uuid.uuid4().hex[:16]
    entries = []
    for index, path in enumerate(diagnostics):
        data = path.read_bytes()
        record = json.loads(data)
        if record.get('image') != base_image:
            raise RehearsalError('image receipt diagnostics name another image: ' + str(path))
        key = f'runs/{receipt_run}/qualification/rehearsal-evidence-{index}.json'
        meta = store.put(key, data, content_type='application/json', if_generation_match=0)
        entries.append({'file': str(path),
                        'reference': {'bucket': BUCKET, 'object': key,
                                      'generation': str(meta['generation']),
                                      'sha256': hashlib.sha256(data).hexdigest()}})
    receipt = gcp_image_receipt.make_receipt(
        {'image': {'path': base_image, 'id': IMAGE_ID},
         'runtime_sha256': package_receipt['manifest_sha256'],
         'service_account': SERVICE_ACCOUNT, 'evidence': entries},
        qualification_profile='rehearsal')
    raw = json.dumps(receipt, indent=2, sort_keys=True).encode()
    key = f'runs/{receipt_run}/qualification/image-receipt.json'
    meta = store.put(key, raw, content_type='application/json', if_generation_match=0)
    reference = {'bucket': BUCKET, 'object': key,
                 'generation': str(meta['generation']),
                 'sha256': hashlib.sha256(raw).hexdigest()}
    (work / 'native-pinned-receipt.json').write_text(
        json.dumps({'reference': reference, 'receipt': receipt}, indent=2,
                   sort_keys=True) + '\n')
    return reference


class NativeTeardown:
    """The native twin owns containers only; no nvmet, link or rxe object."""

    def __init__(self, work):
        self.work = Path(work)
        self.guest_names = []

    def teardown(self):
        container_peaks = {}
        for name in list(dict.fromkeys(name for name in self.guest_names if name)):
            if docker('inspect', '-f', '{{.Id}}', name, check=False).returncode != 0:
                continue
            container = docker('inspect', '-f', '{{.Id}}', name,
                               check=False).stdout.strip()
            oom = docker('inspect', '-f', '{{.State.OOMKilled}}', name,
                         check=False).stdout.strip() == 'true'
            peak = None
            if container:
                try:
                    peak = int((Path('/sys/fs/cgroup/system.slice',
                                     'docker-' + container + '.scope',
                                     'memory.peak').read_text()).strip())
                except (OSError, ValueError):
                    peak = None
            container_peaks[name] = {'memory_peak_bytes': peak, 'oom_killed': oom}
            docker('rm', '-f', name, check=False)
        remaining = sorted(name for name in self.guest_names
                           if docker('inspect', '-f', '{{.Id}}', name,
                                     check=False).returncode == 0)
        report = {'campaign': 'native-twin', 'containers': remaining,
                  'memory_peaks': container_peaks, 'interfaces': [],
                  'rxe_device': None, 'nvmet': 'not admitted for native-twin',
                  'empty': not remaining and not any(
                      row.get('oom_killed') for row in container_peaks.values())}
        (self.work / 'teardown.json').write_text(
            json.dumps(report, indent=2, sort_keys=True) + '\n')
        if not report['empty']:
            raise RehearsalError('native teardown is not empty: '
                                 + json.dumps(report, sort_keys=True))
        return report


def native_inner(args, work, engine, seal, revision, output, guest_root, store_dir):
    import manual_campaign
    import gcp_api
    import rehearse_store
    import rehearse_fakes
    spec = manual_campaign.native_twin_spec()
    package_root = seal / 'campaigns' / 'native-twin' / 'package-root'
    if not (package_root / 'spec.json').exists():
        raise RehearsalError('the seal has no native-twin package root: ' + str(package_root))
    if json.loads((package_root / 'spec.json').read_text()) != spec:
        raise RehearsalError('sealed spec differs from the reviewed native-twin matrix')
    if args.cells not in ('all', '68'):
        raise RehearsalError('the native twin runs the full reviewed 68-cell matrix')
    base_image = f'projects/{PROJECT}/global/images/bench-img-rehearsal'
    if args.dry_run:
        print(json.dumps({'plan': native_plan(revision)}, indent=2, sort_keys=True))
        return 0
    raise RehearsalError(NATIVE_NON_RUNNABLE)
    # The remainder is the reference implementation for the one-instance
    # bootstrap: remove this guard only after the pair-evidence dependency and
    # the solo bootstrap contract are both resolved.
    require_native_surface()
    gates = static_gates(work, seal, engine, args, live=False)
    (work / 'gates.json').write_text(json.dumps(gates, indent=2, sort_keys=True) + '\n')
    if not all(row['ok'] for row in gates.values()):
        raise RehearsalError('a static rehearsal gate failed: '
                             + ', '.join(name for name, row in gates.items() if not row['ok']))
    config = json.loads((engine / 'experiments/gcp-rdma/config.json').read_text())
    config.update(image=base_image, image_qualification=None,
                  machine_type=MACHINE_TYPE, max_distance=3,
                  qualification_profile='full',
                  candidates=[{
                      'zone': ZONE,
                      'ordinary_subnet': f'projects/{PROJECT}/regions/us-central1/subnetworks/default',
                      'rdma_subnet': f'projects/{PROJECT}/regions/us-central1/subnetworks/falcon-rdma-us-central1-a',
                      'network_profile': f'projects/{PROJECT}/global/networkProfiles/us-central1-a-vpc-falcon'}])
    nvmet = local_nvmet()
    rehearsal = {'nvmet_srcversion': nvmet['nvmet_srcversion'],
                 'nvmet_build_id': nvmet['nvmet_build_id'],
                 'rdma_device': args.rdma_device, 'machine_type': MACHINE_TYPE}
    server = control = guests = metadata = None
    teardown = NativeTeardown(work)
    try:
        server = rehearse_store.Server(store_dir, BUCKET, host='127.0.0.1', port=0)
        server.__enter__()
        os.environ[gcp_api.REHEARSAL_ENDPOINT] = f'http://127.0.0.1:{server.port}'
        os.environ['TIDEHUNTER_REHEARSAL_STORE'] = f'http://127.0.0.1:{server.port}'
        shim = rehearse_fakes.gcloud_shim(work / 'bin')
        os.environ['PATH'] = str(shim) + ':' + os.environ['PATH']
        store = gcp_api.GoogleApi(PROJECT, token_provider=lambda: 'rehearsal',
                                  endpoint=os.environ['TIDEHUNTER_REHEARSAL_STORE']).objects(BUCKET)
        source = args.image_receipt
        if source is None:
            raise RehearsalError(
                'the native twin reuses the five-owner pair receipt; pass '
                '--image-receipt <five-owner output tree> (it contains '
                'qualification/*/*-diagnostic.json)')
        config['image_qualification'] = pinned_receipt(seal, base_image, source, store, work)
        guests = GuestStarter(work, guest_root, engine, seal, args)
        teardown.guest_names = guests.names
        fake = rehearse_fakes.FakeCloud(
            start_guest=guests.start, stop_guest=guests.stop,
            image=base_image, image_id=IMAGE_ID)
        control = rehearse_fakes.ControlPlane(fake)
        control.__enter__()
        os.environ[gcp_api.REHEARSAL_API] = control.endpoint
        metadata = rehearse_fakes.MetadataFleet([])
        metadata.__enter__()
        guests.metadata = metadata
        guests.cloud = fake

        async def execute(argv):
            return await asyncio.to_thread(fake.execute, argv)

        result = asyncio.run(manual_campaign.run(
            config, package_dir=package_root, revision=revision, spec=spec,
            wheels=sealed_wheels(seal), base_image=base_image, base_image_id=IMAGE_ID,
            rdma_device=args.rdma_device, output=output,
            execute=execute, artifacts=store, surcharge_cents=297,
            rehearsal=rehearsal))
        (work / 'full-result.json').write_text(json.dumps(result, indent=2, sort_keys=True) + '\n')
        peaks = guests.write_peaks(work / 'memory-peaks.json')
        if peaks['oom']:
            raise RehearsalError('a native container was OOM-killed: '
                                 + json.dumps(peaks['oom'], sort_keys=True))
        print(json.dumps({'complete': True, 'campaign': 'native-twin',
                          'output': str(output)}, sort_keys=True), flush=True)
        return 0
    finally:
        failures = []
        if guests is not None:
            try:
                guests.write_peaks(work / 'memory-peaks.json')
            except Exception as error:
                failures.append(error)
        if control is not None:
            try:
                control.__exit__(None, None, None)
            except Exception as error:
                failures.append(error)
        if not args.keep:
            try:
                teardown.teardown()
            except Exception as error:
                failures.append(error)
        if server is not None:
            try:
                server.__exit__(None, None, None)
            except Exception as error:
                failures.append(error)
        if failures and sys.exc_info()[0] is None:
            raise failures[0]


def inner(args):
    import manual_campaign
    import gcp_api
    import rehearse_store
    import rehearse_fakes
    import gcp_image

    work = Path(args.work).resolve()
    engine = Path(args.engine or work / 'engine').resolve()
    seal = Path(args.seal or work / 'seal').resolve()
    output = work / 'output'
    guest_root = work / 'guests'
    store_dir = work / 'store'
    tag = sanitize_tag(args.tag)
    revision = args.revision or git('rev-parse', 'HEAD', cwd=engine)
    if args.campaign == 'native-twin':
        return native_inner(args, work, engine, seal, revision, output, guest_root, store_dir)
    # Config and package root come from the seal's own five-owner campaign.
    package_root = seal / 'campaigns' / 'five-owner' / 'package-root'
    if not (package_root / 'spec.json').exists():
        raise RehearsalError('the seal has no five-owner package root: ' + str(package_root))
    config = json.loads((engine / 'experiments/gcp-rdma/config.json').read_text())
    config.update(image='', image_qualification=None, machine_type=MACHINE_TYPE,
                  max_distance=3, candidates=[{
                      'zone': ZONE,
                      'ordinary_subnet': f'projects/{PROJECT}/regions/us-central1/subnetworks/default',
                      'rdma_subnet': f'projects/{PROJECT}/regions/us-central1/subnetworks/falcon-rdma-us-central1-a',
                      'network_profile': f'projects/{PROJECT}/global/networkProfiles/us-central1-a-vpc-falcon'}])
    config.pop('qualification_profile', None)
    base_image = f'projects/{PROJECT}/global/images/bench-img-rehearsal'
    spec = manual_campaign.two_tier_spec()
    if json.loads((package_root / 'spec.json').read_text()) != spec:
        raise RehearsalError('sealed spec differs from the reviewed five-owner matrix')
    if args.cells not in ('all', '60'):
        raise RehearsalError('the launch rehearsal runs the full reviewed 60-cell matrix')
    nvmet = local_nvmet()
    rehearsal = {'nvmet_srcversion': nvmet['nvmet_srcversion'],
                 'nvmet_build_id': nvmet['nvmet_build_id'],
                 'rdma_device': args.rdma_device, 'machine_type': MACHINE_TYPE}
    if args.dry_run:
        gates = static_gates(work, seal, engine, args, live=False)
        print(json.dumps({'gates': gates, 'plan': plan(args, revision)},
                         indent=2, sort_keys=True))
        return 0
    raise RehearsalError(NON_RUNNABLE)

    # The remainder is retained as the reference implementation for the KVM
    # port: replace containers with isolated-kernel VMs, then delete this guard.
    # Root-only host setup is refused before any kernel object exists.
    lock = None
    server = None
    control = None
    fabric = None
    guests = None
    try:
        from rehearse_kv import acquire_global_lock, release_global_lock
        lock = acquire_global_lock(DRIVER_WORK)
        require_kernel_surface(args.rdma_device)
        fabric = Fabric(tag, work, args.rdma_device)
        fabric.create()
        gates = static_gates(work, seal, engine, args, live=True)
        (work / 'gates.json').write_text(json.dumps(gates, indent=2, sort_keys=True) + '\n')
        if not all(row['ok'] for row in gates.values()):
            raise RehearsalError('a static rehearsal gate failed: '
                                 + ', '.join(name for name, row in gates.items() if not row['ok']))
        server = rehearse_store.Server(store_dir, BUCKET, host='127.0.0.1', port=0)
        server.__enter__()
        os.environ[gcp_api.REHEARSAL_ENDPOINT] = f'http://127.0.0.1:{server.port}'
        os.environ['TIDEHUNTER_REHEARSAL_STORE'] = f'http://127.0.0.1:{server.port}'
        shim = rehearse_fakes.gcloud_shim(work / 'bin')
        os.environ['PATH'] = str(shim) + ':' + os.environ['PATH']
        guests = GuestStarter(work, guest_root, engine, seal, args)
        fabric.guest_names = guests.names
        fake = rehearse_fakes.FakeCloud(
            start_guest=guests.start, stop_guest=guests.stop,
            image=base_image, image_id=IMAGE_ID)
        control = rehearse_fakes.ControlPlane(fake)
        control.__enter__()
        os.environ[gcp_api.REHEARSAL_API] = control.endpoint
        metadata = rehearse_fakes.MetadataFleet([])
        metadata.__enter__()
        guests.metadata = metadata
        guests.cloud = fake
        store = gcp_api.GoogleApi(PROJECT, token_provider=lambda: 'rehearsal',
                                  endpoint=os.environ['TIDEHUNTER_REHEARSAL_STORE']).objects(BUCKET)

        async def execute(argv):
            return await asyncio.to_thread(fake.execute, argv)

        result = asyncio.run(manual_campaign.run(
            config, package_dir=package_root, revision=revision, spec=spec,
            wheels=sealed_wheels(seal), base_image=base_image, base_image_id=IMAGE_ID,
            rdma_device=args.rdma_device, output=output,
            execute=execute, artifacts=store, surcharge_cents=889,
            rehearsal=rehearsal))
        fleet_run = result['children']['fleet']['run_id']
        tcp = {}
        for tier in ('native', 'synchronous'):
            key = ('runs/' + fleet_run + '/qualification/rehearsal-live-tcp/'
                   + fleet_run + '-0-' + tier + '.json')
            meta = store.head(key)
            tcp[tier] = {'object': key, 'generation': str(meta['generation']),
                         'sha256': meta.get('metadata', {}).get('sha256')}
        (work / 'tcp-live-evidence.json').write_text(
            json.dumps(tcp, indent=2, sort_keys=True) + '\n')
        peaks = guests.write_peaks(work / 'memory-peaks.json')
        if peaks['oom']:
            raise RehearsalError('a rehearsal container was OOM-killed: '
                                 + json.dumps(peaks['oom'], sort_keys=True))
        (work / 'full-result.json').write_text(json.dumps(result, indent=2, sort_keys=True) + '\n')
        print(json.dumps({'complete': True, 'output': str(output)}, sort_keys=True), flush=True)
        return 0
    except BaseException as error:
        (work / 'rehearsal-error.json').write_text(json.dumps(
            {'type': type(error).__name__, 'message': str(error),
             'traceback': traceback.format_exc()}, indent=2) + '\n')
        raise
    finally:
        failures = []
        if guests is not None:
            try:
                peaks = guests.write_peaks(work / 'memory-peaks.json')
                if peaks['oom'] and sys.exc_info()[0] is None:
                    failures.append(RehearsalError(
                        'a rehearsal container was OOM-killed: '
                        + json.dumps(peaks['oom'], sort_keys=True)))
            except Exception as error:
                failures.append(error)
        if control is not None:
            try:
                control.__exit__(None, None, None)
            except Exception as error:
                failures.append(error)
        if not args.keep and fabric is not None:
            try:
                report = fabric.teardown()
                (work / 'teardown.json').write_text(
                    json.dumps(report, indent=2, sort_keys=True) + '\n')
            except Exception as error:
                failures.append(error)
        elif args.keep:
            print('keep: scoped containers, rxe and interface retained', flush=True)
        if server is not None:
            try:
                server.__exit__(None, None, None)
            except Exception as error:
                failures.append(error)
        release_global_lock(lock)
        if failures and sys.exc_info()[0] is None:
            raise failures[0]


def sealed_wheels(seal):
    wheels = []
    for path in sorted((seal / 'preparation-assets').glob('PyYAML-6.0.2-*.whl')):
        wheels.append({'path': str(path), 'sha256': sha256_file(path)})
    if len(wheels) != 3:
        raise RehearsalError('the seal must carry three preparation wheels')
    return wheels


def require_kernel_surface(rdma_device):
    problems = []
    if not Path('/sys/kernel/config/nvmet').is_dir():
        problems.append('/sys/kernel/config/nvmet is absent')
    if not Path('/dev/nvme-fabrics').is_char_device():
        problems.append('/dev/nvme-fabrics is absent')
    if not Path('/sys/module/nvmet').is_dir():
        problems.append('nvmet is not loaded')
    for name in ('nvmet_rdma', 'nvme_rdma', 'rdma_rxe'):
        if not Path('/sys/module', name).is_dir():
            problems.append(name + ' is not loaded')
    if not Path('/dev/infiniband/rdma_cm').is_char_device():
        problems.append('/dev/infiniband/rdma_cm is absent')
    if re.fullmatch(r'rxe[0-9]+', rdma_device) and Path('/sys/class/infiniband', rdma_device).exists():
        problems.append(rdma_device + ' already exists; refusing a foreign device')
    for tool in ('docker', 'ip', 'rdma', 'ib_read_lat', 'ib_send_lat', 'git'):
        if shutil.which(tool) is None:
            problems.append('missing tool: ' + tool)
    if problems:
        raise RehearsalError('; '.join(problems))


class Fabric:
    """One scoped dummy link and one soft-RoCE device owned by this run."""

    def __init__(self, tag, work, rdma_device):
        self.tag = tag
        self.work = Path(work)
        self.rdma_device = rdma_device
        self.interface = ('reh' + re.sub(r'[^a-z0-9]', '', tag))[:15]
        self.control = [f'198.18.0.{10 + index}' for index in range(FLEET)]
        self.rdma = [f'198.19.0.{10 + index}' for index in range(FLEET)]
        self.created = False
        self.rxe_created = False
        self.guest_names = []

    def create(self):
        if self.interface_present():
            raise RehearsalError('interface already exists: ' + self.interface)
        existing = run(['ip', '-o', '-4', 'addr', 'show'], timeout=10).stdout
        conflicts = [address for address in self.control + self.rdma
                     if re.search(r'(?<![\d.])' + re.escape(address) + r'/', existing)]
        if conflicts:
            raise RehearsalError('rehearsal addresses already exist: ' + ', '.join(conflicts))
        run(['ip', 'link', 'add', self.interface, 'type', 'dummy'], timeout=15)
        self.created = True
        try:
            for address in self.control + self.rdma:
                run(['ip', 'addr', 'add', address + '/32', 'dev', self.interface], timeout=15)
            run(['ip', 'link', 'set', self.interface, 'up'], timeout=15)
            run(['rdma', 'link', 'add', self.rdma_device, 'type', 'rxe',
                 'netdev', self.interface], timeout=30)
            self.rxe_created = True
            state = Path('/sys/class/infiniband', self.rdma_device, 'ports/1/state')
            if not state.read_text().strip().startswith('4:'):
                raise RehearsalError('soft-RoCE device is not ACTIVE')
        except BaseException:
            self.teardown()
            raise
        return self.interface

    def interface_present(self):
        return run(['ip', 'link', 'show', self.interface], check=False, timeout=10).returncode == 0

    def teardown(self):
        import rehearse_kv
        errors = []
        if self.rxe_created:
            run(['rdma', 'link', 'delete', self.rdma_device], check=False, timeout=15)
            self.rxe_created = False
        if self.created:
            run(['ip', 'link', 'del', self.interface], check=False, timeout=15)
            self.created = False
        containers = docker('ps', '-a', '--format', '{{.Names}}',
                            '--filter', 'name=' + CONTAINER_PREFIX + self.tag,
                            check=False).stdout.splitlines()
        names = list(dict.fromkeys([name for name in containers if name]
                                   + [name for name in self.guest_names if name]))
        container_peaks = {}
        for name in names:
            if docker('inspect', '-f', '{{.Id}}', name, check=False).returncode != 0:
                continue
            container = docker('inspect', '-f', '{{.Id}}', name,
                               check=False).stdout.strip()
            oom = docker('inspect', '-f', '{{.State.OOMKilled}}', name,
                         check=False).stdout.strip() == 'true'
            peak = None
            if container:
                try:
                    peak = int((Path('/sys/fs/cgroup/system.slice',
                                     'docker-' + container + '.scope',
                                     'memory.peak').read_text()).strip())
                except (OSError, ValueError):
                    peak = None
            container_peaks[name] = {'memory_peak_bytes': peak, 'oom_killed': oom}
            docker('rm', '-f', name, check=False)
        scope = LaunchScope(self.tag, self.work, self.control, self.rdma)
        try:
            plan = rehearse_kv.cleanup_plan(Path('/sys/kernel/config/nvmet'),
                                            Path('/sys/class/nvme'), scope)
            if not plan.empty():
                rehearse_kv.apply_cleanup(plan)
        except Exception as error:
            errors.append('scoped nvmet cleanup: ' + str(error))
        report = rehearse_kv.teardown_report(
            Path('/sys/kernel/config/nvmet'), Path('/sys/class/nvme'), scope,
            interfaces=([self.interface] if self.interface_present() else []))
        report['containers'] = sorted(name for name in names
                                      if docker('inspect', '-f', '{{.Id}}', name,
                                                check=False).returncode == 0)
        report['rxe_device'] = (self.rdma_device
                                if Path('/sys/class/infiniband', self.rdma_device).exists() else None)
        report['cleanup_errors'] = errors
        report['memory_peaks'] = container_peaks
        report['empty'] = (report.get('empty', False) and not report['containers']
                           and not report['rxe_device'] and not errors
                           and not any(row.get('oom_killed') for row in container_peaks.values()))
        (self.work / 'teardown.json').write_text(json.dumps(report, indent=2, sort_keys=True) + '\n')
        if not report['empty']:
            errors.append(json.dumps({key: value for key, value in report.items()
                                      if key != 'empty' and value}, sort_keys=True))
        if errors:
            raise RehearsalError('teardown is not empty: ' + '; '.join(errors))
        return report


class LaunchScope:
    """The exact nvmet port surface of both live transports."""

    def __init__(self, tag, work, control, rdma):
        self.tag = tag
        self.work = Path(work)
        self.control = tuple(control)
        self.rdma = tuple(rdma)
        self.container_prefix = CONTAINER_PREFIX + tag + '-'
        self.interface = ('reh' + re.sub(r'[^a-z0-9]', '', tag))[:15]
        self.image_root = self.work / 'images'

    def ports(self):
        values = []
        for index in range(5):
            for address in (self.control[1 + index], self.rdma[1 + index],
                            '127.0.0.1'):
                values.append((1000 + 2 * index, address, 4420 + 2 * index))
                values.append((1001 + 2 * index, address, 4421 + 2 * index))
            # The 135-controller headroom probe owns one disposable port per
            # owner; a crashed probe must not leave objects outside the scope.
            values.append((19001, self.rdma[1 + index], 19420))
        return tuple(values)

    def port_ids(self):
        return tuple(sorted({port for port, _, _ in self.ports()}))

    def containers(self):
        return tuple(self.container_prefix + name for name in
                     ('coordinator', *(f'o{index}' for index in range(5))))


class GuestStarter:
    """Start one privileged guest per fake instance create."""

    def __init__(self, work, guest_root, engine, seal, args):
        self.work = Path(work)
        self.guest_root = Path(guest_root)
        self.engine = Path(engine)
        self.seal = Path(seal)
        self.args = args
        self.metadata = None
        self.cloud = None
        self.addresses = []
        self.nvmet = local_nvmet()
        self.peaks = {}
        self.oom = []
        self.names = []
        self.extra_env = {}

    def _container_id(self, name):
        return docker('inspect', '-f', '{{.Id}}', name, check=False).stdout.strip()

    def _peak(self, name):
        container = self._container_id(name)
        if not container:
            return None
        path = Path('/sys/fs/cgroup/system.slice',
                    'docker-' + container + '.scope', 'memory.peak')
        try:
            return int(path.read_text().strip())
        except (OSError, ValueError):
            return None

    def record_state(self, name):
        oom = docker('inspect', '-f', '{{.State.OOMKilled}}', name,
                     check=False).stdout.strip()
        exit_code = docker('inspect', '-f', '{{.State.ExitCode}}', name,
                           check=False).stdout.strip()
        return {'memory_peak_bytes': self._peak(name),
                'oom_killed': oom == 'true',
                'exit_code': int(exit_code) if exit_code.lstrip('-').isdigit() else None}

    def identity_path(self, name):
        return self.guest_root / name / 'identity.json'

    def start(self, *, index, name, control_ip, rdma_ip, instance_id, owner_nonce,
              network=None, gateway=None):
        import rehearse_fakes
        directory = self.guest_root / name
        for leaf in ('mnt', 'data', 'units', 'gcp-control', 'kv-control',
                     'observation', 'headroom'):
            (directory / leaf).mkdir(parents=True, exist_ok=True)
        metadata_ip = gateway or f'127.0.0.{2 + index}'
        identity = {'index': index, 'name': name, 'id': str(instance_id),
                    'zone': ZONE, 'internal_ip': control_ip, 'rdma_ip': rdma_ip,
                    'project_id': PROJECT, 'project_number': '514867804006',
                    'bucket': BUCKET, 'service_account': SERVICE_ACCOUNT,
                    'machine_type': MACHINE_TYPE,
                    'rdma_device': self.args.rdma_device,
                    'nvmet_srcversion': self.nvmet['nvmet_srcversion'],
                    'nvmet_build_id': self.nvmet['nvmet_build_id'],
                    'metadata_ip': metadata_ip,
                    'host_observation_root': str(directory / 'observation'),
                    'host_mnt_root': str(directory / 'mnt'),
                    'host_data_root': str(directory / 'data'),
                    'owner_nonce': owner_nonce}
        # The run/source/deadline are read back from the fake instance so the
        # identity cannot drift from the admitted create command.
        instance = self.cloud.describe_instance(name)
        items = {item['key']: item['value'] for item in instance['metadata']['items']}
        identity.update(run_id=items['bench-run'], source_sha256=items['bench-source'],
                        deadline_utc=items['bench-expiry'])
        path = self.identity_path(name)
        path.write_text(json.dumps(identity, sort_keys=True) + '\n')
        self.metadata.add(metadata_ip, identity)
        self.addresses.append(metadata_ip)
        fabric = self.seal / 'fabric'
        shim = self.engine / 'experiments/gcp-rdma/rehearse_systemd.py'
        for path, what in ((fabric / 'bin/fi_info', 'fi_info'),
                           (fabric / 'lib/libfabric.so.1', 'libfabric'),
                           (shim, 'the systemd shim')):
            if not Path(path).exists():
                raise RehearsalError('the rehearsal needs ' + what + ': ' + str(path))
        host_mount = ['-v', f'{self.engine}:{self.engine}:ro',
                      '-v', f'{self.engine}/experiments/gcp-rdma/rehearsal-harness:/rehearsal/harness:ro',
                      '-v', f'{directory}:/rehearsal/work',
                      '-v', f'{directory}/mnt:/mnt/tidehunter',
                      '-v', f'{directory}/data:/mnt/tidehunter-kv-comparison',
                      '-v', f'{directory}/units:/run/tidehunter-rehearsal-units',
                      '-v', f'{fabric}/bin/fi_info:/usr/local/bin/fi_info:ro',
                      '-v', f'{fabric}/lib/libfabric.so.1:/usr/lib64/libfabric.so.1:ro',
                      '-v', f'{fabric}/lib/libfabric.so.1:/usr/local/lib/libfabric.so.1:ro',
                      '-v', f'{shim}:/usr/local/sbin/systemd-run:ro',
                      '-v', f'{shim}:/usr/local/sbin/systemctl:ro',
                      '-v', f'{directory}/gcp-control:/var/lib/tidehunter-gcp-control',
                      '-v', f'{directory}/kv-control:/var/lib/tidehunter-kv-control',
                      '-v', f'{directory}/observation:/var/lib/tidehunter-observation']
        network_argv = (['--network', network, '--ip', control_ip,
                         '--cap-add', 'NET_ADMIN']
                        if network else ['--network', 'host'])
        command = ['docker', 'run', '-d', '--name', name,
                   *network_argv, '--privileged',
                   '--init',
                   '--memory', NODE_MEMORY, '--memory-swap', NODE_MEMORY,
                   '--cap-drop=SYS_BOOT', '--cap-drop=SYS_MODULE',
                   '--hostname', name,
                   '--ulimit', 'nofile=1048576:1048576', '--ulimit', 'memlock=-1:-1',
                   '--add-host', 'metadata.google.internal:' + metadata_ip,
                   *host_mount,
                   '-v', '/sys:/sys:ro',
                   '-v', '/sys/kernel/config:/sys/kernel/config',
                   '-v', '/dev:/dev',
                   '-v', '/lib/modules:/lib/modules:ro',
                   '-v', '/var/run/docker.sock:/var/run/docker.sock',
                   '-e', 'TIDEHUNTER_REHEARSAL=1',
                   '-e', 'TIDEHUNTER_REHEARSAL_GUEST=/rehearsal/work/identity.json',
                   '-e', 'TIDEHUNTER_REHEARSAL_STORE=' + (
                       ('http://' + gateway + ':' + os.environ['REHEARSAL_STORE_PORT'])
                       if gateway else os.environ['TIDEHUNTER_REHEARSAL_STORE']),
                   '-e', 'TIDEHUNTER_REHEARSAL_API=' + (
                       ('http://' + gateway + ':' + os.environ['REHEARSAL_API_PORT'])
                       if gateway else os.environ['TIDEHUNTER_REHEARSAL_API']),
                   '-e', 'TIDEHUNTER_REHEARSAL_UNITS=/run/tidehunter-rehearsal-units',
                   '-e', 'PYTHONPATH=/rehearsal/harness',
                   '-e', 'TIDEHUNTER_REHEARSAL_SOURCE='
                   + str(Path(self.engine) / 'experiments' / 'gcp-rdma'),
                   *[item for key, value in self.extra_env.items()
                     for item in ('-e', key + '=' + value)],
                   self.args.image,
                   '/opt/tidehunter-python/bin/python3',
                   str(Path(self.engine) / 'experiments/gcp-rdma/rehearse_launch_guest.py')]
        docker(*command[1:])
        self.names.append(name)
        self._wait_container(name)

    def _wait_container(self, name):
        deadline = time.monotonic() + 60
        while time.monotonic() < deadline:
            running = docker('inspect', '-f', '{{.State.Running}}', name,
                             check=False).stdout.strip()
            if running == 'true':
                return
            time.sleep(1)
        raise RehearsalError('guest container did not start: ' + name)

    def stop(self, *, name):
        state = self.record_state(name)
        self.peaks[name] = state
        if state['oom_killed']:
            self.oom.append({'name': name, **state})
        docker('rm', '-f', name, check=False)

    def write_peaks(self, path):
        driver_cgroup = Path('/proc/self/cgroup').read_text()
        driver = None
        for line in driver_cgroup.splitlines():
            if line.startswith('0::'):
                relative = line.split('::', 1)[1].strip().lstrip('/')
                try:
                    driver = int((Path('/sys/fs/cgroup') / relative
                                  / 'memory.peak').read_text().strip())
                except (OSError, ValueError):
                    driver = None
                break
        document = {'guests': self.peaks,
                    'driver': {'memory_peak_bytes': driver},
                    'oom': self.oom}
        Path(path).write_text(json.dumps(document, indent=2, sort_keys=True) + '\n')
        return document


def static_gates(work, seal, engine, args, *, live):
    """Check every declared gap against the local substitute, before the run."""
    import rehearse_fakes
    gates = {}

    def gate(name, function):
        try:
            detail = function()
        except Exception as error:
            gates[name] = {'ok': False, 'detail': type(error).__name__ + ': ' + str(error)}
        else:
            gates[name] = {'ok': True, 'detail': detail}

    def image_boot():
        cloud = rehearse_fakes.FakeCloud(start_guest=lambda **kw: None,
                                         stop_guest=lambda **kw: None,
                                         image=f'projects/{PROJECT}/global/images/bench-img-rehearsal',
                                         image_id=IMAGE_ID)
        info = cloud.describe_image('bench-img-rehearsal')
        assert info['status'] == 'READY' and info['id'].isdigit()
        assert info['selfLink'].endswith('/projects/' + PROJECT + '/global/images/bench-img-rehearsal')
        return 'fake image READY with numeric ID; no boot'

    def gce_placement():
        cloud = rehearse_fakes.FakeCloud(start_guest=lambda **kw: None,
                                         stop_guest=lambda **kw: None,
                                         image=f'projects/{PROJECT}/global/images/bench-img-rehearsal',
                                         image_id=IMAGE_ID)
        policy = cloud.create_policy('probe-placement', '{}', 'us-central1')
        assert policy['groupPlacementPolicy'] == {'collocation': 'COLLOCATED', 'maxDistance': 3}
        return 'fake policy collocated maxDistance=3'

    def irdma_nic():
        device = Path('/sys/class/infiniband', args.rdma_device)
        if not device.exists():
            if live:
                raise RehearsalError('soft-RoCE device is absent after fabric creation')
            return 'not checked in a dry run'
        state = (device / 'ports/1/state').read_text().strip()
        if not state.startswith('4:'):
            raise RehearsalError('soft-RoCE device is not ACTIVE')
        return 'soft-RoCE device ACTIVE: ' + str(device)

    def local_ssd():
        root = work / 'data-probe'
        root.mkdir(parents=True, exist_ok=True)
        probe = root / '.rehearsal-write'
        probe.write_text('ok')
        probe.unlink()
        return 'writable rehearsal data root; no GCE local SSD'

    def docker_memlock():
        shim = work / 'gate-bin' / 'systemctl'
        if not shim.exists():
            systemd()
        result = run([shim, 'show', 'docker', '--property=LimitMEMLOCK', '--value'],
                     timeout=10)
        if result.stdout.strip() != 'infinity':
            raise RehearsalError('docker memlock substitute is not infinity')
        return 'shim returns infinity for systemctl show docker'

    def systemd():
        state = work / 'gate-units'
        if state.exists():
            shutil.rmtree(state)
        environment = dict(os.environ, TIDEHUNTER_REHEARSAL_UNITS=str(state))
        shim = work / 'gate-bin'
        shim.mkdir(exist_ok=True)
        for name in ('systemd-run', 'systemctl'):
            link = shim / name
            if link.exists() or link.is_symlink():
                link.unlink()
            link.symlink_to(Path(rehearse_systemd.__file__))
        run([shim / 'systemd-run', '--unit=gate-probe', '--property=RemainAfterExit=yes',
             '--property=LimitNOFILE=524288', '--', '/bin/true'], env=environment, timeout=30)
        time.sleep(0.3)
        shown = run([shim / 'systemctl', 'show', 'gate-probe',
                     '--property=ActiveState,SubState,LimitNOFILE,MainPID'],
                    env=environment, timeout=10).stdout
        values = dict(line.split('=', 1) for line in shown.splitlines() if '=' in line)
        assert values.get('ActiveState') == 'active' and values.get('SubState') == 'exited'
        assert values.get('LimitNOFILE') == '524288' and values.get('MainPID') == '0'
        run([shim / 'systemctl', 'stop', 'gate-probe'], env=environment, timeout=10)
        return 'transient unit shim observes exit and NOFILE'

    def ciq_irdma_rpm():
        text = run(['rpm', '-qa'], check=False, timeout=30).stdout
        if 'kmod-idpf-irdma-' in text:
            raise RehearsalError('the host claims the CIQ IRDMA RPM; the gap declaration is wrong')
        return 'host RPM inventory has no kmod-idpf-irdma'

    def nvmet_fix():
        local = local_nvmet()
        candidate = json.loads(
            (seal / 'package/nvmet-fix/source.json').read_text())
        if local['nvmet_srcversion'] == candidate.get('candidate_srcversion'):
            raise RehearsalError('the host claims the cloud candidate; the gap declaration is wrong')
        return ('local nvmet ' + local['nvmet_srcversion']
                + ' differs from the cloud candidate as declared')

    def rdma_cm_listener():
        if not live:
            return 'not checked in a dry run'
        process = subprocess.Popen(
            ['ib_read_lat', '-R', '-d', args.rdma_device, '-p', '18615',
             '-s', '1024', '-n', '1'], stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL, start_new_session=True)
        try:
            deadline = time.monotonic() + 10
            while time.monotonic() < deadline:
                raw = run(['rdma', '-j', 'resource', 'show', 'cm_id'],
                          check=False, timeout=10).stdout
                try:
                    rows = json.loads(raw or '[]')
                except ValueError:
                    rows = []
                if any(row.get('ifname') == args.rdma_device
                       and row.get('state') == 'LISTEN'
                       and str(row.get('src-addr', '')).endswith(':18615')
                       for row in rows):
                    return 'soft-RoCE RDMA-CM listener visible on ' + args.rdma_device
                time.sleep(0.2)
            raise RehearsalError('ib_read_lat -R listener is not visible in rdma cm_id')
        finally:
            import signal
            try:
                os.killpg(process.pid, signal.SIGKILL)
            except ProcessLookupError:
                pass
            process.wait(timeout=5)

    def trace_ring():
        if 'trace_buf_size=' in Path('/proc/cmdline').read_text():
            raise RehearsalError('the host reserves a trace ring; the gap declaration is wrong')
        return 'host boot has no trace_buf_size reservation'

    def cgroup_accounting():
        text = Path('/proc/self/cgroup').read_text()
        if 'kvcloud-' in text:
            raise RehearsalError('the host exposes a kvcloud systemd slice; the gap is wrong')
        return 'rehearsal processes are not in a per-unit systemd cgroup'

    def images():
        import gcp_image
        names = sorted(gcp_image.required_containers())
        missing = []
        for name in names:
            if run(['docker', 'image', 'inspect', name], check=False,
                   timeout=30).returncode != 0:
                missing.append(name)
        if missing:
            raise RehearsalError('missing campaign images: ' + ', '.join(missing))
        return str(len(names)) + ' campaign images present'

    gate('gate_image_boot', image_boot)
    gate('gate_gce_placement', gce_placement)
    gate('gate_irdma_nic', irdma_nic)
    gate('gate_local_ssd', local_ssd)
    gate('gate_docker_memlock', docker_memlock)
    gate('gate_systemd', systemd)
    gate('gate_ciq_irdma_rpm', ciq_irdma_rpm)
    gate('gate_nvmet_fix', nvmet_fix)
    gate('gate_trace_ring', trace_ring)
    gate('gate_cgroup_accounting', cgroup_accounting)
    gate('gate_rdma_cm_listener', rdma_cm_listener)
    gate('gate_monitoring_images', images)
    return gates

# ---------------------------------------------------------------------------
# Staged rehearsal (S1-S6, N1-N3).
# ---------------------------------------------------------------------------

EVIDENCE_DEFAULT = Path('/home/hybr1d/Desktop/PDM/TideHunter/checkpoint-work/'
                        'cluster-campaign-2026-11-25/five-owner-2026-11-30b/evidence')


def _stage_work(args):
    work = Path(args.work).resolve()
    engine = Path(args.engine or work / 'engine').resolve()
    seal = Path(args.seal or work / 'S1' / 'seal').resolve()
    revision = args.revision or git('rev-parse', 'HEAD', cwd=engine)
    return work, engine, seal, revision


def stage_inputs(args, work, engine, seal, revision):
    import manual_campaign

    def value(stage):
        base = {'stage': stage, 'revision': revision}
        if stage == 'S1':
            base.update(seal_script=sha256_file(HERE / 'seal' / 'seal.sh'),
                        image=args.image)
            for path, key in ((args.nvmet_fix, 'nvmet_fix'),
                              (args.wheels, 'wheels')):
                if path is not None and Path(path).exists():
                    base[key] = (sha256_file(Path(path) / 'nvmet.ko')
                                 if Path(path).is_dir() and (Path(path) / 'nvmet.ko').exists()
                                 else sorted(p.name for p in Path(path).iterdir())
                                 if Path(path).is_dir() else sha256_file(path))
        elif stage == 'S2':
            base['package_manifest'] = (json.loads(
                (seal / 'package-receipt.json').read_text())['manifest_sha256']
                if (seal / 'package-receipt.json').exists() else None)
            base['pairs'] = 5
        elif stage == 'S3':
            base.update(evidence_dir=str(Path(args.evidence or EVIDENCE_DEFAULT)),
                        package_manifest=(json.loads(
                            (seal / 'package-receipt.json').read_text())['manifest_sha256']
                            if (seal / 'package-receipt.json').exists() else None))
        elif stage in ('N1', 'N2', 'N3'):
            base['native_spec'] = manual_campaign._digest(
                manual_campaign._json(manual_campaign.native_twin_spec()))
        return base
    return value


def stage_s1(args, work, engine, seal, revision):
    import gcp_image_qualify
    import cloud_package
    seal_dir = work / 'S1' / 'seal'
    if not (seal_dir / 'package-receipt.json').exists():
        old = (args.package, args.work)
        args.package, args.work = seal_dir, work / 'S1'
        try:
            seal_dir = seal_package(args, engine, revision)
        finally:
            args.package, args.work = old
    receipt = json.loads((seal_dir / 'package-receipt.json').read_text())
    if receipt.get('source_revision') != revision:
        raise RehearsalError('seal revision differs from the staged revision')
    package = seal_dir / 'package'
    manifest = json.loads((package / 'manifest.json').read_text())
    gcp_image_qualify.admit_package(manifest, {}, 'full')
    gate = json.loads((seal_dir / 'full-profile-gate.json').read_text())
    if gate.get('admit_package_full') != 'pass' or 'valkey-rdma' not in gate.get('features', []):
        raise RehearsalError('full-profile gate did not admit the Valkey RDMA runtime')
    files = manifest.get('files', {})
    required = ('runtime/bin/kv-research', 'runtime/bin/valkey-server',
                'runtime/bin/valkey-cli', 'runtime/bin/valkey-benchmark',
                'runtime/valkey-rdma.json')
    missing = [name for name in required if name not in files]
    if missing:
        raise RehearsalError('sealed package lacks required runtime files: '
                             + ', '.join(missing))
    valkey = json.loads((package / 'runtime/valkey-rdma.json').read_text())
    artifacts = valkey.get('artifacts', {})
    if not isinstance(artifacts, dict) or any(
            'src/' + name not in artifacts for name in
            ('valkey-server', 'valkey-cli', 'valkey-benchmark')):
        raise RehearsalError('sealed Valkey RDMA runtime inventory is incomplete')
    fabric = seal_dir / 'fabric' / 'lib' / 'libfabric.so.1'
    if not fabric.is_file():
        raise RehearsalError('sealed libfabric is absent')
    ensure_image(HERE.parents[1], args.image)
    tools = run(['docker', 'run', '--rm', '--network', 'none',
                 '--memory', NODE_MEMORY, '--memory-swap', NODE_MEMORY,
                 args.image, 'sh', '-c',
                 'command -v ib_read_lat ib_send_lat fio nvme rdma'],
                timeout=120)
    inventory = {'manifest_sha256': receipt['manifest_sha256'],
                 'features': manifest['features'],
                 'required_files': {name: files[name]['sha256'] for name in required},
                 'valkey_linkage': sorted(artifacts),
                 'gate_runtime': gate.get('runtime'),
                 'fabric_sha256': sha256_file(fabric),
                 'tools': tools.stdout.split()}
    (work / 'S1' / 'inventory.json').write_text(
        json.dumps(inventory, indent=2, sort_keys=True) + '\n')
    return {'seal': str(seal_dir), 'package_manifest': receipt['manifest_sha256'],
            'inventory': str(work / 'S1' / 'inventory.json')}


def _load_evidence(args):
    evidence = Path(args.evidence or EVIDENCE_DEFAULT)
    files = sorted(evidence.glob('*-diagnostic.json'))
    if len(files) != 2:
        raise RehearsalError('S2 needs two launch #2 diagnostics under ' + str(evidence))
    return evidence, [json.loads(path.read_text()) for path in files]


def stage_s2(args, work, engine, seal, revision):
    """Prepare the five sequential local pair qualifications.

    Execution needs the kernel lock and the root steps below; until they are
    taken this stage writes the plan and refuses to claim admission. No probe
    is reduced: each pair runs the real guest pair + live qualification and
    `_admit_live_pair`, and cleanup/empty check separates consecutive pairs.
    """
    import rehearse_pairs
    import uuid
    receipt = json.loads((seal / 'package-receipt.json').read_text())
    manifest = receipt['manifest_sha256']
    run = 'bench-' + uuid.uuid4().hex[:16]
    plans = rehearse_pairs.plan_pairs(run)
    plan = []
    for pair in plans:
        plan.append({
            'index': pair.index, 'network': pair.network,
            'subnet': pair.subnet, 'gateway': pair.gateway,
            'coordinator': {
                'name': pair.coordinator_name, 'id': pair.coordinator_id,
                'ip': pair.coordinator_ip,
                'argv': rehearse_pairs.container_network_argv(pair, 'coordinator')},
            'owner': {
                'name': pair.owner_name, 'id': pair.owner_id,
                'ip': pair.owner_ip,
                'argv': rehearse_pairs.container_network_argv(pair, 'owner')},
        })
    document = {'run_id': run, 'package_manifest': manifest,
                'pairs': plan, 'root_steps': rehearse_pairs.root_steps(),
                'probes': ['pair qualification', 'live qualification',
                           'prepared_live_client', '_admit_live_pair'],
                'rdma_fallback': ('TCP live probe if rxe cannot be created in '
                                  'the container network namespace; record the '
                                  'RDMA gap instead of changing the probe')}
    path = work / 'S2' / 'pair-plan.json'
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(document, indent=2, sort_keys=True) + '\n')
    return {'prepared': True, 'executed': False, 'run_id': run,
            'package_manifest': manifest, 'pairs': len(plans),
            'plan': str(path), 'root_steps': rehearse_pairs.root_steps()}


def files_run(evidence):
    name = sorted(Path(evidence).glob('*-diagnostic.json'))[0].name
    return name.split('-diagnostic')[0].rsplit('-', 1)[0].removeprefix('bench-')


def _wait_object(store, key, deadline):
    import gcp_api
    import time
    while time.time() < deadline:
        try:
            meta = store.head(key)
            return json.loads(store.get(key, generation=meta['generation'],
                                        max_bytes=4 * 1024 * 1024))
        except gcp_api.ApiError as error:
            if error.status != 404:
                raise
            time.sleep(1)
    raise RehearsalError('stage object not published before deadline: ' + key)


def stage_s3(args, work, engine, seal, revision):
    """Six real guest bootstraps with the pair probe skipped."""
    import gcp_api
    import rehearse_fakes
    import rehearse_store
    import mailbox_exec
    import uuid
    import time
    import manual_campaign
    seal_dir = work / 'S1' / 'seal'
    receipt = json.loads((seal_dir / 'package-receipt.json').read_text())
    ensure_image(HERE.parents[1], args.image)
    run = 'bench-' + uuid.uuid4().hex[:16]
    deadline = time.strftime('%Y-%m-%dT%H:%M:%SZ', time.gmtime(time.time() + 7200))
    hosts = [{'index': i, 'role': 'coordinator' if i == 0 else 'owner',
              'name': run + '-' + str(i), 'id': str(9100 + i), 'zone': ZONE,
              'internal_ip': f'198.18.0.{10 + i}', 'rdma_ip': f'198.19.0.{10 + i}'}
             for i in range(6)]
    spec = manual_campaign.two_tier_spec()
    server = control = metadata = None
    guests = None
    try:
        server = rehearse_store.Server(work / 'S3' / 'store', BUCKET,
                                       host='127.0.0.1', port=0)
        server.__enter__()
        os.environ[gcp_api.REHEARSAL_ENDPOINT] = f'http://127.0.0.1:{server.port}'
        os.environ['TIDEHUNTER_REHEARSAL_STORE'] = os.environ[gcp_api.REHEARSAL_ENDPOINT]
        shim = rehearse_fakes.gcloud_shim(work / 'S3' / 'bin')
        os.environ['PATH'] = str(shim) + ':' + os.environ['PATH']
        store = gcp_api.GoogleApi(PROJECT, token_provider=lambda: 'rehearsal',
                                  endpoint=os.environ['TIDEHUNTER_REHEARSAL_STORE']).objects(BUCKET)
        evidence, records = _load_evidence(args)
        pair = [{'name': run + '-0', 'id': str(records[0]['instance_id']),
                 'zone': records[0]['zone'], 'internal_ip': '10.128.0.1',
                 'rdma_ip': records[0]['local_rdma']},
                {'name': run + '-1', 'id': str(records[1]['instance_id']),
                 'zone': records[1]['zone'], 'internal_ip': '10.128.0.2',
                 'rdma_ip': records[1]['local_rdma']}]
        # Synthetic runtime reference: the object is not written and is not a
        # pinned pair receipt. It only satisfies validate_runtime's shape so the
        # six bootstraps can run; it is never treated as live runtime gate
        # verification.
        receipt_ref = {'bucket': BUCKET,
                       'object': 'runs/' + run + '/qualification/image-receipt.json',
                       'generation': '1', 'sha256': '0' * 64}
        config = {'project_id': PROJECT, 'project_number': '514867804006',
                  'bucket': BUCKET, 'service_account': SERVICE_ACCOUNT,
                  'machine_type': MACHINE_TYPE, 'idle_stop_seconds': 1800,
                  'image': f'projects/{PROJECT}/global/images/bench-img-rehearsal',
                  'image_qualification': receipt_ref,
                  'live_qualification': {
                      'image': f'projects/{PROJECT}/global/images/bench-img-rehearsal',
                      'image_qualification': receipt_ref, 'pair_hosts': pair,
                      'rdma_device': 'irdma0', 'service_account': SERVICE_ACCOUNT}}
        state = {'run_id': run, 'campaign': 'rehearsal', 'role': 'campaign',
                 'source_sha256': receipt['source_sha256'], 'deadline': deadline,
                 'host_count': 6, 'bucket': BUCKET, 'owner_nonce': uuid.uuid4().hex,
                 'instances': [{'name': host['name'], 'fleet': host} for host in hosts],
                 'workers_released': []}
        import prepare
        prepare.ROOT = Path(engine)
        prepare.cloud_package.ROOT = Path(engine)
        entries = []
        for item in sealed_wheels(seal_dir):
            key = 'runs/' + run + '/preparation/' + Path(item['path']).name
            meta = store.upload(key, item['path'],
                                content_type='application/octet-stream',
                                if_generation_match=0)
            entries.append({'path': Path(item['path']).name,
                            'sha256': item['sha256'], 'object_key': key,
                            'generation': str(meta['generation'])})
        store.put('runs/' + run + '/preparation.json',
                  json.dumps({'wheels': entries}, sort_keys=True).encode(),
                  content_type='application/json', if_generation_match=0)
        runtime, _ref = mailbox_exec.publish(store, config, state, seal_dir, revision,
                                            spec, hosts,
                                            guest_roots=['/mnt/tidehunter-kv-comparison/rehearsal'])
        runtime['rehearsal'] = {**local_nvmet(), 'rdma_device': args.rdma_device,
                                'machine_type': MACHINE_TYPE,
                                'owner_nonce': state['owner_nonce']}
        store.put('runs/' + run + '/runtime.json',
                  gcp_runtime_encode(runtime), content_type='application/json')
        gate = mailbox_exec.gate_script(BUCKET, state)
        for host in hosts:
            mailbox_exec.release(store, state, host, gate)
        # The guest harness comes from this branch (the staged entrypoint and
        # site patches); the sealed package is built from the dcf engine.
        guests = GuestStarter(work / 'S3', work / 'S3' / 'guests',
                              HERE.parents[1], seal_dir, args)
        guests.extra_env = {'TIDEHUNTER_SKIP_PAIR': '1'}
        fake = rehearse_fakes.FakeCloud(start_guest=guests.start,
                                        stop_guest=guests.stop,
                                        image=args.image if args.image.startswith('projects/')
                                        else f'projects/{PROJECT}/global/images/bench-img-rehearsal',
                                        image_id=IMAGE_ID)
        fake.create_policy(run + '-placement', '{}', 'us-central1')
        control = rehearse_fakes.ControlPlane(fake)
        control.__enter__()
        os.environ[gcp_api.REHEARSAL_API] = control.endpoint
        metadata = rehearse_fakes.MetadataFleet([])
        metadata.__enter__()
        guests.cloud = fake
        guests.metadata = metadata
        for host in hosts:
            fake.start(index=host['index'], name=host['name'], run_id=run,
                       source=receipt['source_sha256'], deadline=deadline,
                       owner_nonce=state['owner_nonce'], startup=gate)
        for host in hosts:
            prefix = 'runs/' + run + '/qualification/' + host['name'] + '/'
            _wait_object(store, prefix + 'preparation.json', time.time() + 1800)
            _wait_object(store, prefix + 'status.json', time.time() + 1800)
        # Worker readiness proves the runtime install and the rehearsal nvmet
        # branch; the pair probe itself was skipped.
        for host in hosts:
            _wait_object(store, 'runs/' + run + '/qualification/' + host['name']
                         + '/worker-ready.json', time.time() + 600)
        for host in hosts:
            guests.stop(name=host['name'])
        # Receipt mint/admit: the launch #2 pair evidence must bind the S1
        # package. A new seal with another manifest is the expected failure.
        evidence, records = _load_evidence(args)
        evidence_manifest = records[0]['outputs']['package']['manifest_sha256']
        if evidence_manifest != receipt['manifest_sha256']:
            import rehearse_stages
            raise rehearse_stages.StageFailure(
                'S3',
                'launch #2 pair evidence binds package ' + evidence_manifest
                + ' but S1 sealed ' + receipt['manifest_sha256']
                + '; the receipt cannot be admitted against a different package',
                {'bootstrap': True, 'worker_ready': True, 'run': run,
                 'synthetic_runtime_reference': True,
                 'live_runtime_gate_verified': False,
                 'evidence_package': evidence_manifest,
                 'sealed_package': receipt['manifest_sha256']})
        return {'run': run, 'guests': [host['name'] for host in hosts],
                'pair_skipped': True, 'bootstrap': True,
                'worker_ready': True, 'synthetic_runtime_reference': True,
                'live_runtime_gate_verified': False}
    finally:
        if control is not None:
            control.__exit__(None, None, None)
        if metadata is not None:
            metadata.__exit__(None, None, None)
        if server is not None:
            server.__exit__(None, None, None)


def gcp_runtime_encode(value):
    import gcp_runtime
    return gcp_runtime._encode(value)


def stage_n2(args, work, engine, seal, revision):
    """Run the reviewed native cells on this host; no lock, no nvmet, no RDMA."""
    import manual_campaign
    import rehearse_kv
    import uuid
    spec = manual_campaign.native_twin_spec()
    root = seal / 'campaigns' / 'native-twin' / 'package-root'
    if json.loads((root / 'spec.json').read_text()) != spec:
        raise RehearsalError('native seal spec differs from the reviewed matrix')
    binary = root / 'package' / 'runtime' / 'bin' / 'kv-research'
    libs = root / 'package' / 'runtime' / 'lib'
    if not binary.is_file() or not libs.is_dir():
        raise RehearsalError('native sealed binary or libraries are missing')
    jobs = manual_campaign._reviewed_jobs(spec)
    cells = [job['case_id'] for job in jobs]
    tag = 'n2-' + uuid.uuid4().hex[:8]
    out = work / 'N2' / 'native' / tag
    out.mkdir(parents=True, exist_ok=False)
    ports_before = sorted(p.name for p in Path('/sys/kernel/config/nvmet/ports').iterdir())
    receipts = [rehearse_kv.run_native_cell(
        binary, job, out, revision=revision,
        seconds=int(spec.get('case_deadline_seconds', 600))) for job in jobs]
    ports_after = sorted(p.name for p in Path('/sys/kernel/config/nvmet/ports').iterdir())
    if ports_after != ports_before:
        raise RehearsalError('native stage changed nvmet ports')
    result = {'schema_version': 1, 'kind': 'native-twin-rehearsal', 'tag': tag,
              'matrix_sha256': manual_campaign.NATIVE_TWIN_MATRIX_SHA256,
              'cells': receipts, 'complete': True,
              'nvmet_ports_before': ports_before,
              'nvmet_ports_after': ports_after}
    (out / 'native-rehearsal.json').write_text(
        json.dumps(result, indent=2, sort_keys=True) + '\n')
    return {'complete': True, 'cells': len(receipts), 'output': str(out),
            'lock': 'none', 'nvmet_ports': ports_after}


def _kernel_stage(args, stage):
    import rehearse_kv
    lock = rehearse_kv.acquire_global_lock(DRIVER_WORK)
    try:
        rehearse_kv.require_root_setup(True)
        raise RehearsalError(stage + ': the kernel live engine is not implemented in '
                            'this staged port; run this stage only after S3 passes')
    finally:
        rehearse_kv.release_global_lock(lock)


def staged(args):
    import rehearse_stages
    work, engine, seal, revision = _stage_work(args)
    inputs = stage_inputs(args, work, engine, seal, revision)
    handlers = {
        'S1': lambda _d: stage_s1(args, work, engine, seal, revision),
        'S2': lambda _d: stage_s2(args, work, engine, seal, revision),
        'S3': lambda _d: stage_s3(args, work, engine, seal, revision),
        'S4': lambda _d: _kernel_stage(args, 'S4'),
        'S5': lambda _d: _kernel_stage(args, 'S5'),
        'S6': lambda _d: _kernel_stage(args, 'S6'),
        'N1': lambda _d: (_ for _ in ()).throw(RehearsalError(
            'N1: the solo native bootstrap is not implemented in this staged port')),
        'N2': lambda _d: stage_n2(args, work, engine, seal, revision),
        'N3': lambda _d: _kernel_stage(args, 'N3'),
    }
    return rehearse_stages.run(args, inputs=inputs, handlers=handlers)


if __name__ == '__main__':
    raise SystemExit(main())
