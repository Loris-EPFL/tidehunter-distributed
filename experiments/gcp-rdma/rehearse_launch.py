#!/usr/bin/env python3
"""One local command for the five-owner campaign launch path.

The command rehearses the reviewed five-owner KV campaign through the same
chain the cloud uses:

    seal -> package admission -> manual_campaign.run -> Compute create
    -> guest fleet bootstrap -> pair + live NVMe-oF qualification
    -> image receipt mint/admit -> gcp_runtime -> Controller.run (the reviewed
       five-owner launch cells)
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
import fcntl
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


def seal_campaign_set(args):
    """The seal campaigns one rehearsal plans and admits."""
    sys.path[:0] = [str(Path(__file__).resolve().parent / 'seal')]
    import seal_plan
    return seal_plan.parse(args.seal_campaigns)


# A rehearsal-only campaign is never sealed; it runs the package of the sealed
# campaign it rehearses.
SEALED_FOR_REHEARSAL = {'b-twin-rehearsal': 'b-twin'}


def require_sealed_campaign(seal, campaign):
    """A completed seal must cover the campaign this rehearsal launches.

    Stage S1 gates on the final campaign manifest, so a fresh seal and a reused
    one are checked once, after the last seal step has written the manifest.
    """
    manifest = Path(seal) / 'campaign-manifest.json'
    if not manifest.is_file():
        raise RehearsalError('seal has no campaign manifest: ' + str(manifest))
    sealed = json.loads(manifest.read_text()).get('campaign_set')
    if not isinstance(sealed, list) or SEALED_FOR_REHEARSAL.get(campaign, campaign) not in sealed:
        raise RehearsalError('seal campaigns %r do not cover the %s launch'
                             % (sealed, campaign))


def seal_package(args, engine, revision):
    seal = args.package or (args.work / 'seal')
    seal = Path(seal).resolve()
    names = seal_campaign_set(args)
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
                       SEAL_BUILD_IMAGE=args.build_image,
                       SEAL_CAMPAIGNS=' '.join(names))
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
            # The read-only bind mounts are owned by the host user; the
            # driver runs as root and git refuses them as dubious otherwise.
            '-e', 'GIT_CONFIG_COUNT=1',
            '-e', 'GIT_CONFIG_KEY_0=safe.directory',
            '-e', 'GIT_CONFIG_VALUE_0=*',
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
    parser.add_argument('--campaign', choices=('five-owner', 'native-twin', 'b-twin-rehearsal'),
                        default='five-owner')
    parser.add_argument('--skip-case-ids', default=None,
                        help='comma-separated case ids a rehearsal N2 run skips')
    parser.add_argument('--seal-campaigns', default='five-owner native-twin',
                        help='campaigns the seal plans and admits (space separated); '
                             'the next launch runs the five-owner fleet with its '
                             'native twin, and a three-campaign seal also needs the '
                             'perf ceiling inside the cap')
    parser.add_argument('--staged', action='store_true',
                        help='run the risk-ordered resumable stage plan')
    parser.add_argument('--from', dest='from_stage', default=None)
    parser.add_argument('--through', dest='through_stage', default=None,
                        help='last stage of an inclusive --from range')
    parser.add_argument('--only', default=None)
    parser.add_argument('--inside-driver', action='store_true',
                        help='internal: the privileged kernel-stage driver')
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
    parser.add_argument('--signals', action='store_true',
                        help='desktop signal rehearsal of the launcher teardown path; '
                             'no cloud call, container or kernel object')
    parser.set_defaults(keep=False)
    return parser.parse_args(argv)


def main(argv=None):
    argv = list(sys.argv[1:] if argv is None else argv)
    args = parse_args(argv)
    if args.signals:
        import rehearse_signals
        return rehearse_signals.main(['--work', str(args.work / 'signals')])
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
    if args.campaign == 'b-twin-rehearsal':
        return campaign_b_rehearsal_plan(revision)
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
        'expected_wall_time': '5-8 h (seal 20-40 min, pair/live 30-50 min, '
                              f'{manual_campaign.TWO_TIER_CELLS} cells)',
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


def campaign_b_rehearsal_plan(revision):
    import manual_campaign
    matrix = manual_campaign.dry_run(manual_campaign.REHEARSAL_SPECS['b-twin-rehearsal'])
    return {
        'schema_version': 1,
        'campaign': 'b-twin-rehearsal',
        'revision': revision,
        'cells': matrix['cells'],
        'ids': matrix['ids'],
        'matrix_sha256': matrix['matrix_sha256'],
        'spec_sha256': matrix['spec_sha256'],
        'executed_keys': matrix['executed_keys'],
        'case_limits': matrix['case_limits'],
        'modeled_minutes': matrix['modeled_minutes'],
        'reservation_hours': matrix['reservation_hours'],
        'ceiling_cents': matrix['ceiling_cents'],
        'compute_cents': matrix['compute_cents'],
        'expected_wall_time': '30-60 min (5 native cells on one host)',
        'expected_resources': '1 guest container 2g, 10-20 GiB RAM, 40-60 GiB disk',
        'root_steps': [],
        'root_note': ('none: the rehearsal twin selects no RDMA backend and needs '
                      'no kernel module or rxe device'),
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
    if args.cells not in ('all', str(manual_campaign.NATIVE_TWIN_LAUNCH_CELLS)):
        raise RehearsalError(
            f'the native twin runs the full reviewed '
            f'{manual_campaign.NATIVE_TWIN_LAUNCH_CELLS}-cell matrix')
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
    if args.campaign == 'b-twin-rehearsal':
        raise RehearsalError('the campaign B rehearsal runs only through --staged N1-N3')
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
    if args.cells not in ('all', str(manual_campaign.TWO_TIER_CELLS)):
        raise RehearsalError('the launch rehearsal runs the full reviewed matrix')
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
        self.extra_identity = {}
        # The five-owner driver's guests own 127.0.0.2-7 for their metadata
        # servers. The native stages run beside it, so they use a distinct base.
        self.metadata_base = 2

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
              network=None, gateway=None, rdma_device=None):
        import rehearse_fakes
        directory = self.guest_root / name
        for leaf in ('mnt', 'data', 'units', 'gcp-control', 'kv-control',
                     'observation', 'headroom'):
            (directory / leaf).mkdir(parents=True, exist_ok=True)
        metadata_ip = gateway or f'127.0.0.{self.metadata_base + index}'
        identity = {'index': index, 'name': name, 'id': str(instance_id),
                    'zone': ZONE, 'internal_ip': control_ip, 'rdma_ip': rdma_ip,
                    'project_id': PROJECT, 'project_number': '514867804006',
                    'bucket': BUCKET, 'service_account': SERVICE_ACCOUNT,
                    'machine_type': MACHINE_TYPE,
                    'rdma_device': rdma_device or self.args.rdma_device,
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
        identity.update(self.extra_identity)
        path = self.identity_path(name)
        path.write_text(json.dumps(identity, sort_keys=True) + '\n')
        self.metadata.add(metadata_ip, identity)
        if network:
            self.metadata.add(control_ip, identity)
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
                      '-v', f'{shim}:/usr/local/sbin/journalctl:ro',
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
                   '-v', '/sys:/sys',
                   '-v', '/sys/kernel/config:/sys/kernel/config',
                   '-v', '/dev:/dev',
                   '-v', '/dev/infiniband:/dev/infiniband',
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


def _receipt_inputs(work, stage):
    """Digest of an upstream stage's receipt, so a rerun invalidates dependents."""
    import rehearse_stages
    path = Path(work) / 'stage-receipts.json'
    if not path.exists():
        return None
    row = json.loads(path.read_text()).get(stage) or {}
    if row.get('status') != 'passed':
        return None
    return rehearse_stages.digest({'inputs': row.get('inputs_digest'),
                                   'outputs': row.get('outputs') or {}})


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
        elif stage in ('S4', 'S5', 'S6'):
            base['image'] = args.image
            base['package_manifest'] = (json.loads(
                (seal / 'package-receipt.json').read_text())['manifest_sha256']
                if (seal / 'package-receipt.json').exists() else None)
            base['harness_files'] = {
                name: sha256_file(HERE / name) for name in (
                    'rehearse_launch.py', 'rehearse_kv.py',
                    'rehearse_stages.py', 'manual_campaign.py',
                    'risk_order.py', 'gcp_runtime.py')}
            base['harness_revision'] = git('rev-parse', 'HEAD', cwd=HERE)
            upstream = {'S4': 'S3', 'S5': 'S4', 'S6': 'S5'}[stage]
            base[upstream.lower()] = _receipt_inputs(work, upstream)
        elif stage in ('N1', 'N2', 'N3'):
            campaign_name, campaign_spec = _campaign_spec(args)
            base['campaign'] = campaign_name
            base['native_spec'] = manual_campaign._digest(manual_campaign._json(campaign_spec))
            base['image'] = args.image
            base['harness_files'] = {
                name: sha256_file(HERE / name) for name in (
                    'rehearse_launch.py', 'rehearse_launch_guest.py',
                    'rehearse_launch_site.py', 'rehearse_kv.py',
                    'rehearse_pairs.py', 'rehearse_stages.py',
                    'gcp_qualify_bootstrap.py', 'gcp_image.py',
                    'gcp_image_receipt.py', 'manual_campaign.py',
                    'rehearse_fakes.py', 'rehearse_guest.py',
                    'rehearse_systemd.py',
                    'rehearsal-harness/sitecustomize.py')}
            if (seal / 'package-receipt.json').exists():
                sealed = json.loads((seal / 'package-receipt.json').read_text())
                base['seal_manifest'] = sealed.get('manifest_sha256')
                base['seal_revision'] = sealed.get('source_revision')
            base['harness_revision'] = git('rev-parse', 'HEAD', cwd=HERE)
            if stage == 'N1':
                base['s3'] = _receipt_inputs(work, 'S3')
            elif stage == 'N2':
                base['n1'] = _receipt_inputs(work, 'N1')
                base['skip_case_ids'] = args.skip_case_ids or ''
            elif stage == 'N3':
                base['n2'] = _receipt_inputs(work, 'N2')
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
    # One gate over the final seal manifest: a fresh and a reused seal must both
    # cover the campaign this rehearsal launches.
    require_sealed_campaign(seal_dir, args.campaign)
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
    """Five sequential local pairs through the real driver admission.

    Each pair runs in its own bridge/netns; RDMA is shared-mode rxe per guest
    (unique device), pair probes use RDMA, live NVMe-oF uses TCP because
    nvmet-rdma creates its CM id in init_net. Every pair publishes
    prepared_live_client and is admitted by _admit_live_pair.
    """
    import gcp_api
    import rehearse_fakes
    import rehearse_pairs
    import rehearse_store
    import mailbox_exec
    import manual_campaign
    import gcp_runtime
    import uuid
    import time
    import subprocess
    ports = Path('/sys/kernel/config/nvmet/ports')
    if ports.exists() and any(ports.iterdir()):
        raise RehearsalError('S2 refuses a non-empty nvmet target: ' + str(ports))
    links = subprocess.run(['rdma', 'link', 'show'], capture_output=True, text=True)
    if links.returncode != 0 or 'rxe' in links.stdout:
        raise RehearsalError('S2 refuses existing rxe links')
    names = subprocess.run(['docker', 'ps', '-a', '--format', '{{.Names}}'],
                          capture_output=True, text=True).stdout.split()
    if any(name.startswith('bench-') for name in names):
        raise RehearsalError('S2 refuses existing bench containers')
    nets = subprocess.run(['docker', 'network', 'ls', '--format', '{{.Name}}'],
                          capture_output=True, text=True).stdout.split()
    if any(name.startswith('reh-pair') for name in nets):
        raise RehearsalError('S2 refuses existing pair networks')
    seal_dir = work / 'S1' / 'seal'
    receipt = json.loads((seal_dir / 'package-receipt.json').read_text())
    manifest = receipt['manifest_sha256']
    ensure_image(HERE.parents[1], args.image)
    run = 'bench-' + uuid.uuid4().hex[:16]
    deadline = time.strftime('%Y-%m-%dT%H:%M:%SZ', time.gmtime(time.time() + 7200))
    plans = rehearse_pairs.plan_pairs(run)
    spec = manual_campaign.m3_spec(1)
    pair_spec = {**spec, 'backends': ['tidehunter_nvme_tcp']}
    server = rehearse_store.Server(work / 'S2' / 'store', BUCKET,
                                   host='0.0.0.0', port=0)
    server.__enter__()
    os.environ[gcp_api.REHEARSAL_ENDPOINT] = f'http://127.0.0.1:{server.port}'
    os.environ['TIDEHUNTER_REHEARSAL_STORE'] = os.environ[gcp_api.REHEARSAL_ENDPOINT]
    os.environ['REHEARSAL_STORE_PORT'] = str(server.port)
    shim = rehearse_fakes.gcloud_shim(work / 'S2' / 'bin')
    os.environ['PATH'] = str(shim) + ':' + os.environ['PATH']
    store = gcp_api.GoogleApi(PROJECT, token_provider=lambda: 'rehearsal',
                              endpoint=os.environ['TIDEHUNTER_REHEARSAL_STORE']).objects(BUCKET)
    admitted = []
    try:
        for pair in plans:
            run_id = 'bench-' + uuid.uuid4().hex[:16]
            names = [run_id + '-0', run_id + '-1']
            hosts = [{'index': 0, 'role': 'coordinator', 'name': names[0],
                      'id': str(9100), 'zone': ZONE,
                      'internal_ip': pair.coordinator_ip,
                      'rdma_ip': pair.subnet.rsplit('.', 1)[0] + '.20'},
                     {'index': 1, 'role': 'owner', 'name': names[1],
                      'id': str(9101), 'zone': ZONE,
                      'internal_ip': pair.owner_ip,
                      'rdma_ip': pair.subnet.rsplit('.', 1)[0] + '.21'}]
            network = pair.network + '-' + run_id[-8:]
            docker('network', 'create', network, '--subnet', pair.subnet,
                   '--gateway', pair.gateway)
            fake = None
            control = metadata = guests = None
            try:
                ref = {'bucket': BUCKET,
                       'object': f'runs/{run_id}/qualification/image-receipt.json',
                       'generation': '1', 'sha256': '0' * 64}
                config = {'project_id': PROJECT, 'project_number': '514867804006',
                          'bucket': BUCKET, 'service_account': SERVICE_ACCOUNT,
                          'machine_type': MACHINE_TYPE, 'idle_stop_seconds': 1800,
                          'image': f'projects/{PROJECT}/global/images/bench-img-rehearsal',
                          'image_qualification': ref,
                          'live_qualification': {
                              'image': f'projects/{PROJECT}/global/images/bench-img-rehearsal',
                              'image_qualification': ref,
                              'pair_hosts': [{key: host[key] for key in
                                              ('name', 'id', 'zone', 'internal_ip', 'rdma_ip')}
                                             for host in hosts],
                              'rdma_device': 'rxe0', 'service_account': SERVICE_ACCOUNT}}
                state = {'run_id': run_id, 'campaign': 'rehearsal', 'role': 'campaign',
                         'source_sha256': receipt['source_sha256'], 'deadline': deadline,
                         'host_count': 2, 'bucket': BUCKET,
                         'owner_nonce': uuid.uuid4().hex,
                         'instances': [{'name': host['name'], 'fleet': host}
                                       for host in hosts],
                         'workers_released': []}
                import prepare
                prepare.ROOT = Path(engine)
                prepare.cloud_package.ROOT = Path(engine)
                entries = []
                for item in sealed_wheels(seal_dir):
                    key = 'runs/' + run_id + '/preparation/' + Path(item['path']).name
                    meta = store.upload(key, item['path'],
                                        content_type='application/octet-stream',
                                        if_generation_match=0)
                    entries.append({'path': Path(item['path']).name,
                                    'sha256': item['sha256'], 'object_key': key,
                                    'generation': str(meta['generation'])})
                store.put('runs/' + run_id + '/preparation.json',
                          json.dumps({'wheels': entries}, sort_keys=True).encode(),
                          content_type='application/json', if_generation_match=0)
                package_key = 'runs/' + run_id + '/package.tar'
                meta = store.upload(package_key, receipt['archive_path'],
                                    content_type='application/gzip',
                                    if_generation_match=0)
                package = dict(receipt, object_key=package_key,
                               generation=str(meta['generation']))
                store.put('runs/' + run_id + '/package.json',
                          gcp_runtime._encode(package),
                          content_type='application/json', if_generation_match=0)
                runtime = gcp_runtime.build_runtime_config(
                    dict(config, run_id=run_id), hosts, package, spec, deadline,
                    run_id=run_id,
                    guest_roots=['/mnt/tidehunter-kv-comparison/rehearsal'])
                runtime['rehearsal'] = {**local_nvmet(),
                                        'rdma_device': 'rxe0',
                                        'machine_type': MACHINE_TYPE,
                                        'owner_nonce': state['owner_nonce']}
                store.put('runs/' + run_id + '/runtime.json',
                          gcp_runtime_encode(runtime),
                          content_type='application/json')
                gate = mailbox_exec.gate_script(BUCKET, state)
                for host in hosts:
                    mailbox_exec.release(store, state, host, gate)
                guests = GuestStarter(work / 'S2' / 'pairs' / str(pair.index),
                                      work / 'S2' / 'pairs' / str(pair.index) / 'guests',
                                      HERE.parents[1], seal_dir, args)
                guests.extra_identity = {'rehearsal_live_transports': ['tcp'],
                                         'create_rxe': True}
                fake = rehearse_fakes.FakeCloud(
                    start_guest=(lambda **kw: guests.start(
                        **kw, network=network, gateway=pair.gateway,
                        rdma_device='rx' + str(pair.index) + str(kw['index']))),
                    stop_guest=guests.stop,
                    image=f'projects/{PROJECT}/global/images/bench-img-rehearsal',
                    image_id=IMAGE_ID, control_base=10, rdma_base=20)
                fake.third_octet = 10 + pair.index
                fake.same_ip = True
                fake.create_policy(run_id + '-placement', '{}', 'us-central1')
                control = rehearse_fakes.ControlPlane(fake, host='0.0.0.0', port=0)
                control.__enter__()
                os.environ[gcp_api.REHEARSAL_API] = control.endpoint
                os.environ['REHEARSAL_API_PORT'] = str(control.server.server_address[1])
                metadata = rehearse_fakes.MetadataBridge(pair.gateway)
                metadata.__enter__()
                guests.cloud = fake
                guests.metadata = metadata
                for host in hosts:
                    fake.start(index=host['index'], name=host['name'], run_id=run_id,
                               source=receipt['source_sha256'], deadline=deadline,
                               owner_nonce=state['owner_nonce'], startup=gate)
                records = []
                for host in hosts:
                    prefix = 'runs/' + run_id + '/qualification/' + host['name'] + '/'
                    _wait_object(store, prefix + 'preparation.json', time.time() + 1800)
                    _wait_object(store, prefix + 'diagnostic.json', time.time() + 1800)
                    records.append(_wait_object(store, prefix + 'diagnostic.json',
                                                time.time() + 1800))
                manual_campaign._admit_live_pair(
                    records, hosts, pair_spec, 'rx' + str(pair.index) + '0', run_id)
                rehearse_pairs.check_binding(records, manifest)
                admitted.append({'run_id': run_id, 'pair': pair.index,
                                 'network': network, 'hosts': [h['name'] for h in hosts],
                                 'hosts_data': hosts,
                                 'diagnostic': [f'runs/{run_id}/qualification/{h["name"]}/diagnostic.json'
                                                for h in hosts]})
            finally:
                if guests is not None:
                    for host in hosts:
                        docker('exec', host['name'], 'rdma', 'link', 'del',
                               'rx' + str(pair.index) + str(host['index']),
                               check=False)
                        guests.stop(name=host['name'])
                if metadata is not None:
                    metadata.__exit__(None, None, None)
                if control is not None:
                    control.__exit__(None, None, None)
                docker('network', 'rm', network, check=False)
                if docker('network', 'inspect', network, check=False).returncode == 0:
                    raise RehearsalError('pair network was not removed: ' + network)
    finally:
        server.__exit__(None, None, None)
    report = {'run_id': run, 'pairs': admitted, 'package_manifest': manifest,
              'rdma_netns_mode': 'shared',
              'rdma_devices': ['rx' + str(p.index) + str(i)
                               for p in plans for i in (0, 1)],
              'rdma_live_target_gap': ('nvmet-rdma creates its CM id in init_net; '
                                       'live NVMe-oF RDMA target was not rehearsed '
                                       'locally, TCP live proof used'),
              'backend_libfabric_gap': (
                  'the submitted five-owner campaign uses backend '
                  'tidehunter_nvme_rdma (kernel NVMe-oF RDMA data path, TCP '
                  'control), not the OFI verbs backend '
                  '(tidehunter_verbs_native). The sealed CI libfabric has no '
                  'verbs provider (built --enable-only --enable-tcp '
                  '--enable-rxm); it is used only by the fi_info image probe, '
                  'which records -61 FI_ENODATA and the debug reason in its '
                  'substitutions. The cloud probe uses the image\'s '
                  'verbs-enabled libfabric (launch #2 passed on irdma).'),
              'backend_execution_gap': (
                  'the rehearsal rewrites every reviewed live cell to '
                  'tidehunter_nvme_tcp (rehearse_kv.prepare_cell), because '
                  'nvmet-rdma creates its CM id in init_net; the RDMA data '
                  'path is not exercised by the local cells')}
    path = work / 'S2' / 'pair-receipt.json'
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(report, indent=2, sort_keys=True) + '\n')
    return {'report': str(path), 'pairs': len(admitted),
            'package_manifest': manifest, 'admitted': True,
            'rdma_netns_mode': 'shared'}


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


def _s2_records(work):
    """The two diagnostics of the first admitted S2 pair, from the S2 store."""
    import rehearse_store
    path = work / 'S2' / 'pair-receipt.json'
    if not path.exists():
        raise RehearsalError('S3 needs the S2 pair receipt: ' + str(path))
    receipt = json.loads(path.read_text())
    pairs = receipt.get('pairs') or []
    if not pairs:
        raise RehearsalError('S2 admitted no pair')
    store = rehearse_store.Store(work / 'S2' / 'store', BUCKET)
    records = []
    for key in pairs[0]['diagnostic']:
        raw = store.read(key, max_bytes=4 * 1024 * 1024)
        records.append(json.loads(raw))
    return receipt, records


def _synthetic_runtime_reference(pair_run):
    """The unwritten runtime reference bound to the S2 pair's own run id."""
    if not re.fullmatch(r'bench-[0-9a-f]{16}', str(pair_run)):
        raise RehearsalError('S2 pair run id is invalid')
    return {'bucket': BUCKET,
            'object': 'runs/' + pair_run + '/qualification/image-receipt.json',
            'generation': '1', 'sha256': '0' * 64}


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
        s2_receipt, records = _s2_records(work)
        pair = [{key: host[key] for key in
                 ('name', 'id', 'zone', 'internal_ip', 'rdma_ip')}
                for host in s2_receipt['pairs'][0]['hosts_data']]
        # Synthetic runtime reference: the object is not written and is not a
        # pinned pair receipt. It only satisfies validate_runtime's shape so the
        # six bootstraps can run; it is never treated as live runtime gate
        # verification.
        # The runtime validator binds the pair guests to the receipt object's
        # run id, so the synthetic reference names the S2 pair run that the
        # pair_hosts came from (it is never written).
        receipt_ref = _synthetic_runtime_reference(s2_receipt['pairs'][0]['run_id'])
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
        # Receipt admission against the new S2 pair evidence.
        import rehearse_pairs
        s2_receipt, records = _s2_records(work)
        evidence_manifest = rehearse_pairs.record_package(records[0])['manifest_sha256']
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


def _stage_outputs(work, stage):
    """The outputs of one passed stage receipt, or an empty mapping."""
    path = Path(work) / 'stage-receipts.json'
    if not path.exists():
        return {}
    row = json.loads(path.read_text()).get(stage) or {}
    return row.get('outputs') or {} if row.get('status') == 'passed' else {}


def _offline_object(store_dir, key, generation):
    """Read one generation-pinned object from a stopped rehearsal store."""
    root = Path(store_dir) / BUCKET
    index = json.loads((root / 'index.json').read_text())
    row = (index.get('objects') or {}).get(key)
    if not isinstance(row, dict) or str(row.get('generation')) != str(generation):
        raise RehearsalError('staged store has no pinned object: ' + key
                             + ' generation ' + str(generation))
    data = (root / 'objects' / row['sha256']).read_bytes()
    if (len(data) != row.get('size')
            or hashlib.sha256(data).hexdigest() != row.get('sha256')):
        raise RehearsalError('staged store object checksum mismatch: ' + key)
    return data


def native_cell_order(jobs):
    """Risk-first native order: 64 KiB group-barrier write, then cold OS cache."""
    def rank(job):
        if (job.get('native_durability') == 'value_wal_group_barrier'
                and job.get('profile') == 'write-concurrent'
                and job.get('value_size') == 65536):
            return 0
        if job.get('profile') == 'cold-os-large':
            return 1
        return 2

    ordered = sorted(jobs, key=rank)
    original = [job['case_id'] for job in jobs]
    cases = [job['case_id'] for job in ordered]
    if len(cases) != len(original) or set(cases) != set(original):
        raise RehearsalError('native risk order is not a matrix permutation')
    return cases


def native_image_receipt(*, work, seal_dir, receipt, run, base_image,
                         image_id, store, api, image_info):
    """Bind the S3 five-owner receipt when present; else mint the solo one.

    A passed S3 receipt is re-admitted here against the fake image and the
    sealed package, with the receipt's own qualification profile. Without it,
    the native twin has no pair evidence: the driver pins the declared
    ``rehearsal-solo`` document, which admission accepts only inside this local
    control plane and never as a cloud receipt.
    """
    import gcp_image
    import gcp_image_receipt
    outputs = _stage_outputs(work, 'S3')
    reference = next((outputs[key] for key in
                      ('image_qualification', 'receipt', 'pinned_receipt')
                      if isinstance(outputs.get(key), dict)
                      and set(outputs[key]) == {'bucket', 'object', 'generation', 'sha256'}), None)
    if reference is not None:
        import gcp_api
        import rehearse_store
        if reference['bucket'] != BUCKET:
            raise RehearsalError('the S3 receipt names another bucket')
        store_dir = Path(outputs.get('store') or (Path(work) / 'S3' / 'store'))
        if not (store_dir / BUCKET / 'index.json').is_file():
            raise RehearsalError('the passed S3 receipt store is absent: ' + str(store_dir))
        # Admit against the S3 store itself, keeping the original generation,
        # SHA and evidence objects; copying only the receipt would orphan its
        # two generation-pinned diagnostics.
        server = rehearse_store.Server(store_dir, BUCKET, host='127.0.0.1', port=0)
        server.__enter__()
        try:
            s3_api = gcp_api.GoogleApi(PROJECT, token_provider=lambda: 'rehearsal',
                                       endpoint=f'http://127.0.0.1:{server.port}')
            s3_store = s3_api.objects(BUCKET)
            raw = s3_store.get(reference['object'],
                               generation=reference['generation'])
            if hashlib.sha256(raw).hexdigest() != reference['sha256']:
                raise RehearsalError('the S3 receipt bytes differ from its pinned SHA-256')
            profile = json.loads(raw).get('qualification_profile', 'full')
            config = {'project_id': PROJECT, 'bucket': BUCKET, 'image': base_image,
                      'image_qualification': reference,
                      'service_account': SERVICE_ACCOUNT,
                      'qualification_profile': profile}
            qualification = gcp_image.admit_image(s3_api, config, image_info)
            expected = {'path': base_image, 'id': str(image_id)}
            if (qualification.get('runtime_sha256') != receipt['manifest_sha256']
                    or qualification.get('image') != expected):
                raise RehearsalError(
                    'the S3 receipt does not bind the sealed package and image')
            gcp_image.admit_nvme_transports(qualification, ['native'], live=False)
            gcp_image.admit_abi(qualification, receipt['abi'])
        finally:
            server.__exit__(None, None, None)
        return {'source': 'S3', 'admitted': True, 'profile': profile,
                'reference': reference, 'source_store': str(store_dir),
                'admissible_as_cloud_receipt': True}
    reason = ('no passed S3 five-owner receipt on this revision; a one-host '
              'fleet cannot mint two-guest pair evidence, so the native twin '
              'declares a solo rehearsal qualification')
    document = gcp_image_receipt.make_solo_rehearsal_receipt(
        image={'path': base_image, 'id': str(image_id)},
        runtime_sha256=receipt['manifest_sha256'], reason=reason,
        nvmet_srcversion=local_nvmet()['nvmet_srcversion'], run_id=run)
    raw = json.dumps(document, indent=2, sort_keys=True).encode()
    key = 'runs/' + run + '/qualification/native-solo-rehearsal-receipt.json'
    meta = store.put(key, raw, content_type='application/json', if_generation_match=0)
    return {'source': 'solo', 'admitted': False,
            'profile': gcp_image.SOLO_REHEARSAL_PROFILE,
            'admissible_as_cloud_receipt': False, 'reason': reason,
            'reference': {'bucket': BUCKET, 'object': key,
                          'generation': str(meta['generation']),
                          'sha256': hashlib.sha256(raw).hexdigest()}}


def _campaign_spec(args):
    """The spec of the selected native campaign, else the reviewed twin."""
    import manual_campaign
    if args.campaign in manual_campaign.REHEARSAL_SPECS:
        return args.campaign, manual_campaign.REHEARSAL_SPECS[args.campaign]
    return 'native-twin', manual_campaign.native_twin_spec()


def _expected_cells(spec):
    """The launched cell count of the selected native campaign."""
    import manual_campaign
    campaign = manual_campaign.workflow_input.cloud_campaign
    if spec.get('selection') in (*campaign.CAMPAIGN_B_SELECTIONS,
                                 campaign.CAMPAIGN_B_REHEARSAL_SELECTION):
        return spec['job_count']
    return manual_campaign.NATIVE_TWIN_LAUNCH_CELLS


def stage_n1(args, work, engine, seal, revision):
    """One privileged 2 GiB native guest through the real solo bootstrap.

    No kernel lock, no nvmet target, no RDMA device, no pair probe. The guest
    runs the same fake metadata/control plane and the real
    `gcp_qualify_bootstrap.guest` solo path. It is left running for N3's
    teardown; a failure removes it immediately.
    """
    import gcp_api
    import mailbox_exec
    import manual_campaign
    import rehearse_fakes
    import rehearse_pairs
    import rehearse_store
    import uuid

    seal_dir = Path(seal)
    receipt = json.loads((seal_dir / 'package-receipt.json').read_text())
    if receipt.get('source_revision') != revision:
        raise RehearsalError('N1 seal revision ' + str(receipt.get('source_revision'))
                             + ' differs from the staged engine ' + revision)
    campaign_name, spec = _campaign_spec(args)
    package_root = seal_dir / 'campaigns' / campaign_name / 'package-root'
    if json.loads((package_root / 'spec.json').read_text()) != spec:
        raise RehearsalError('the native package root names another matrix')
    if args.cells not in ('all', str(_expected_cells(spec))):
        raise RehearsalError(
            f'the {campaign_name} campaign runs the full reviewed '
            f'{_expected_cells(spec)}-cell matrix')
    jobs = manual_campaign._reviewed_jobs(spec)
    guard = rehearse_pairs.assert_native_no_nvmet(spec, jobs)
    ensure_image(HERE.parents[1], args.image)

    run = 'bench-' + uuid.uuid4().hex[:16]
    base_image = f'projects/{PROJECT}/global/images/bench-img-rehearsal'
    deadline = time.strftime('%Y-%m-%dT%H:%M:%SZ', time.gmtime(time.time() + 7200))
    host = {'index': 0, 'role': 'coordinator', 'name': run + '-0',
            'id': str(9100), 'zone': ZONE,
            'internal_ip': '198.18.0.10', 'rdma_ip': '198.19.0.10'}
    state = {'run_id': run, 'campaign': 'rehearsal', 'role': 'campaign',
             'source_sha256': receipt['source_sha256'], 'deadline': deadline,
             'host_count': 1, 'bucket': BUCKET, 'owner_nonce': uuid.uuid4().hex,
             'instances': [{'name': host['name'], 'fleet': host}],
             'workers_released': []}
    config = {'project_id': PROJECT, 'project_number': '514867804006',
              'bucket': BUCKET, 'service_account': SERVICE_ACCOUNT,
              'machine_type': MACHINE_TYPE, 'idle_stop_seconds': 1800,
              'image': base_image}
    server = control = metadata = None
    guests = None
    try:
        server = rehearse_store.Server(work / 'N1' / 'store', BUCKET,
                                       host='127.0.0.1', port=0)
        server.__enter__()
        os.environ[gcp_api.REHEARSAL_ENDPOINT] = f'http://127.0.0.1:{server.port}'
        os.environ['TIDEHUNTER_REHEARSAL_STORE'] = os.environ[gcp_api.REHEARSAL_ENDPOINT]
        shim = rehearse_fakes.gcloud_shim(work / 'N1' / 'bin')
        os.environ['PATH'] = str(shim) + ':' + os.environ['PATH']
        api = gcp_api.GoogleApi(PROJECT, token_provider=lambda: 'rehearsal',
                                endpoint=os.environ['TIDEHUNTER_REHEARSAL_STORE'])
        store = api.objects(BUCKET)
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
        runtime, runtime_ref = mailbox_exec.publish(
            store, config, state, package_root, revision, spec, [host],
            guest_roots=['/mnt/tidehunter-kv-comparison/native'])
        runtime['rehearsal'] = {**local_nvmet(), 'rdma_device': 'none',
                                'machine_type': MACHINE_TYPE,
                                'owner_nonce': state['owner_nonce']}
        store.put('runs/' + run + '/runtime.json',
                  gcp_runtime_encode(runtime), content_type='application/json')
        gate = mailbox_exec.gate_script(BUCKET, state)
        mailbox_exec.release(store, state, host, gate)
        native_args = type(args)(**vars(args))
        native_args.rdma_device = 'none'
        guests = GuestStarter(work / 'N1', work / 'N1' / 'guests',
                              HERE.parents[1], seal_dir, native_args)
        guests.metadata_base = 50
        fake = rehearse_fakes.FakeCloud(
            start_guest=guests.start,
            stop_guest=guests.stop, image=base_image, image_id=IMAGE_ID)
        fake.create_policy(run + '-placement', '{}', 'us-central1')
        control = rehearse_fakes.ControlPlane(fake)
        control.__enter__()
        os.environ[gcp_api.REHEARSAL_API] = control.endpoint
        metadata = rehearse_fakes.MetadataFleet([])
        metadata.__enter__()
        guests.cloud = fake
        guests.metadata = metadata
        fake.start(index=0, name=host['name'], run_id=run,
                   source=receipt['source_sha256'], deadline=deadline,
                   owner_nonce=state['owner_nonce'], startup=gate)
        prefix = 'runs/' + run + '/qualification/' + host['name'] + '/'
        preparation = _wait_object(store, prefix + 'preparation.json', time.time() + 1800)
        status = _wait_object(store, prefix + 'status.json', time.time() + 1800)
        if (status.get('complete') is not True
                or status.get('cleanup_complete') is not True
                or status.get('pair') is not False):
            raise RehearsalError('the solo guest did not prove pair-free cleanup: '
                                 + json.dumps(status, sort_keys=True))
        ready = _wait_object(store, prefix + 'worker-ready.json', time.time() + 900)
        manual_campaign._admit_nvmet_proof(
            ready.get('nvmet_fix'), receipt.get('nvmet_fix'), host,
            {**state, 'rehearsal': runtime['rehearsal']})
        guest_runtime = json.loads(
            (work / 'N1' / 'guests' / host['name'] / 'mnt' / run
             / 'runtime.json').read_text())
        if guest_runtime != runtime:
            raise RehearsalError('the guest runtime differs from the admitted runtime')
        image_info = fake.describe_image(base_image.rsplit('/', 1)[-1])
        pinned = native_image_receipt(
            work=work, seal_dir=seal_dir, receipt=receipt, run=run,
            base_image=base_image, image_id=IMAGE_ID, store=store, api=api,
            image_info=image_info)
        # Stop, never remove, the guest: N3's teardown owns the removal. The
        # driver's store server ends with this stage, so the worker must not
        # keep polling it; worker-ready above already proves the bootstrap.
        docker('stop', '-t', '5', host['name'], check=False)
        stopped = guests.record_state(host['name'])
        if stopped['oom_killed']:
            raise RehearsalError('the native guest was OOM-killed: '
                                 + json.dumps(stopped, sort_keys=True))
        return {'run_id': run, 'guest': host['name'], 'guest_names': [host['name']],
                'guest_stopped': stopped,
                'store': str(work / 'N1' / 'store'),
                'bootstrap': True, 'pair': False, 'worker_ready': True,
                'lock': 'none', 'package_manifest': receipt['manifest_sha256'],
                'seal_revision': revision,
                'harness_revision': git('rev-parse', 'HEAD', cwd=HERE),
                'preparation': {'complete': preparation.get('complete'),
                                'proof_kind': (preparation.get('proof') or {}).get('kind')},
                'status': status, 'runtime_object': runtime_ref,
                'nvmet_guard': guard, 'image_receipt': pinned}
    except BaseException:
        if guests is not None:
            for name in guests.names:
                guests.stop(name=name)
        raise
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


def _bind_native_receipt(n1, work, store):
    """Copy the N1-pinned qualification into this campaign's own store.

    A passed S3 pair receipt keeps its two generation-pinned diagnostics; they
    are re-uploaded and the receipt is re-minted against them. The solo
    declaration has no evidence and is copied byte for byte.
    """
    import gcp_image_receipt
    outputs = n1.get('image_receipt') or {}
    reference = outputs.get('reference')
    if not isinstance(reference, dict) or set(reference) != {'bucket', 'object',
                                                             'generation', 'sha256'}:
        raise RehearsalError('N1 recorded no pinned image qualification')
    if outputs.get('source') == 'S3':
        source_dir = Path(outputs.get('source_store') or (Path(work) / 'S3' / 'store'))
        raw = _offline_object(source_dir, reference['object'], reference['generation'])
        if hashlib.sha256(raw).hexdigest() != reference['sha256']:
            raise RehearsalError('the N1 S3 receipt differs from its pinned SHA-256')
        document = json.loads(raw)
        temporary = work / 'N2' / 'receipt-evidence'
        temporary.mkdir(parents=True, exist_ok=True)
        entries = []
        for index, item in enumerate(document.get('evidence') or []):
            data = _offline_object(source_dir, item['object'], item['generation'])
            if hashlib.sha256(data).hexdigest() != item['sha256']:
                raise RehearsalError('the N1 S3 evidence differs from its pinned SHA-256')
            path = temporary / ('evidence-' + str(index) + '.json')
            path.write_bytes(data)
            key = 'receipts/native-evidence-' + str(index) + '.json'
            meta = store.put(key, data, content_type='application/json',
                             if_generation_match=0)
            entries.append({'file': str(path),
                            'reference': {'bucket': BUCKET, 'object': key,
                                          'generation': str(meta['generation']),
                                          'sha256': hashlib.sha256(data).hexdigest()}})
        profile = document.get('qualification_profile', 'full')
        receipt = gcp_image_receipt.make_receipt(
            {'image': document['image'], 'runtime_sha256': document['runtime_sha256'],
             'service_account': SERVICE_ACCOUNT, 'evidence': entries},
            qualification_profile=profile)
        raw = json.dumps(receipt, indent=2, sort_keys=True).encode()
    elif outputs.get('source') == 'solo':
        if outputs.get('profile') != 'rehearsal-solo':
            raise RehearsalError('the N1 solo receipt carries another profile')
        raw = _offline_object(Path(n1['store']), reference['object'],
                              reference['generation'])
        if hashlib.sha256(raw).hexdigest() != reference['sha256']:
            raise RehearsalError('the N1 solo receipt differs from its pinned SHA-256')
    else:
        raise RehearsalError('N1 recorded an unknown image qualification source')
    key = 'receipts/native-image-receipt.json'
    meta = store.put(key, raw, content_type='application/json', if_generation_match=0)
    return {'bucket': BUCKET, 'object': key,
            'generation': str(meta['generation']),
            'sha256': hashlib.sha256(raw).hexdigest()}


DISK_FLOOR_BYTES = 100_500_000_000


def require_disk(path, floor=DISK_FLOOR_BYTES):
    """Refuse a writing stage while the filesystem is below the disk floor."""
    free = shutil.disk_usage(path).free
    if free < floor:
        raise RehearsalError('disk guard: %d bytes free under %s, floor %d'
                             % (free, path, floor))
    return free


def native_quick_check(seal, spec, jobs, work, revision):
    """Risk-first lab check of the three first cells before the real campaign.

    The reviewed matrix order is fixed, so the real path cannot run cells out of
    order. This precheck runs the 64 KiB group-barrier write and the two
    cold-OS-large cells through the same sealed binary, so a binary-level
    regression stops in about a minute instead of after the bootstrap.
    """
    import rehearse_kv
    root = Path(seal) / 'campaigns' / 'native-twin' / 'package-root'
    binary = root / 'package' / 'runtime' / 'bin' / 'kv-research'
    libs = root / 'package' / 'runtime' / 'lib'
    ordered = native_cell_order(jobs)
    by_id = {job['case_id']: job for job in jobs}
    out = Path(work) / 'N2' / 'quick'
    receipt = out / 'quick.json'
    if receipt.is_file():
        document = json.loads(receipt.read_text())
        if (document.get('revision') == revision
                and document.get('risk_order') == ordered[:3]
                and document.get('complete') is True):
            print('[N2] quick check reused', flush=True)
            return document
        shutil.rmtree(out, ignore_errors=True)
    out.mkdir(parents=True, exist_ok=False)
    library_path = ':'.join((str(libs), str(Path(seal) / 'fabric' / 'lib')))
    previous = os.environ.get('LD_LIBRARY_PATH')
    os.environ['LD_LIBRARY_PATH'] = (library_path + ':' + previous
                                     if previous else library_path)
    receipts = []
    try:
        for index, case in enumerate(ordered[:3], 1):
            print(f'[N2] quick cell {index}/3 {case}', flush=True)
            receipts.append(rehearse_kv.run_native_cell(
                binary, by_id[case], out, revision=revision,
                seconds=int(spec.get('case_deadline_seconds', 600))))
            # The receipt keeps the summary; each cell database is several
            # gigabytes on a host filesystem that also has to hold the real
            # campaign. Reclaim it before the next cell.
            shutil.rmtree(out / case / 'database', ignore_errors=True)
    finally:
        if previous is None:
            os.environ.pop('LD_LIBRARY_PATH', None)
        else:
            os.environ['LD_LIBRARY_PATH'] = previous
    document = {'schema_version': 1, 'kind': 'native-twin-quick-check',
                'revision': revision, 'risk_order': ordered[:3],
                'cells': receipts, 'complete': True}
    (out / 'quick.json').write_text(json.dumps(document, indent=2, sort_keys=True) + '\n')
    return document


def stage_n2(args, work, engine, seal, revision):
    """The real one-host cloud campaign, driven end to end against the fakes.

    `manual_campaign.run` creates the one-host fleet, boots the real guest
    bootstrap and `gcp_worker.serve`, writes the admitted runtime, and the
    guest's `gcp_runtime.execute_campaign` runs `Controller.run`: every reviewed
    native-twin cell
    through `run_case` with solo physical proofs and solo CPU intervals, per-case
    checkpoint uploads, the terminal export, `Compute.cleanup` and an empty
    teardown. Only the cloud boundary is substituted.
    """
    import asyncio
    import gcp_api
    import manual_campaign
    import prepare
    import rehearse_fakes
    import rehearse_pairs
    import rehearse_store
    import uuid

    n1 = _stage_outputs(work, 'N1')
    if not n1:
        raise RehearsalError('N2 needs a passed N1 receipt')
    require_disk(work)
    seal_dir = Path(seal)
    receipt = json.loads((seal_dir / 'package-receipt.json').read_text())
    campaign_name, spec = _campaign_spec(args)
    package_root = seal_dir / 'campaigns' / campaign_name / 'package-root'
    if json.loads((package_root / 'spec.json').read_text()) != spec:
        raise RehearsalError('the native package root names another matrix')
    expected_cells = _expected_cells(spec)
    if args.cells not in ('all', str(expected_cells)):
        raise RehearsalError(
            f'the {campaign_name} campaign runs the full reviewed '
            f'{expected_cells}-cell matrix')
    jobs = manual_campaign._reviewed_jobs(spec)
    guard = rehearse_pairs.assert_native_no_nvmet(spec, jobs)
    ensure_image(HERE.parents[1], args.image)
    quick = (native_quick_check(seal_dir, spec, jobs, work, revision)
             if campaign_name == 'native-twin' else {'cells': [], 'output': None})

    tag = 'n2-' + uuid.uuid4().hex[:8]
    base = work / 'N2' / tag
    output = base / 'output'
    output.parent.mkdir(parents=True, exist_ok=False)
    store_dir = base / 'store'
    base_name = f'projects/{PROJECT}/global/images/bench-img-rehearsal'
    config = json.loads((Path(engine) / 'experiments/gcp-rdma/config.json').read_text())
    config.update(image=base_name, image_qualification=None,
                  machine_type=MACHINE_TYPE, max_distance=3,
                  qualification_profile='rehearsal-solo',
                  candidates=[{
                      'zone': ZONE,
                      'ordinary_subnet': f'projects/{PROJECT}/regions/us-central1/subnetworks/default',
                      'rdma_subnet': f'projects/{PROJECT}/regions/us-central1/subnetworks/falcon-rdma-us-central1-a',
                      'network_profile': f'projects/{PROJECT}/global/networkProfiles/us-central1-a-vpc-falcon'}])
    rehearsal = {**local_nvmet(), 'rdma_device': 'none',
                 'machine_type': MACHINE_TYPE}
    native_args = type(args)(**vars(args))
    native_args.rdma_device = 'none'
    server = control = metadata = guests = None
    teardown = NativeTeardown(base)
    try:
        server = rehearse_store.Server(store_dir, BUCKET, host='127.0.0.1', port=0)
        server.__enter__()
        os.environ[gcp_api.REHEARSAL_ENDPOINT] = f'http://127.0.0.1:{server.port}'
        os.environ['TIDEHUNTER_REHEARSAL_STORE'] = os.environ[gcp_api.REHEARSAL_ENDPOINT]
        shim = rehearse_fakes.gcloud_shim(base / 'bin')
        os.environ['PATH'] = str(shim) + ':' + os.environ['PATH']
        api = gcp_api.GoogleApi(PROJECT, token_provider=lambda: 'rehearsal',
                                endpoint=os.environ['TIDEHUNTER_REHEARSAL_STORE'])
        store = api.objects(BUCKET)
        config['image_qualification'] = _bind_native_receipt(n1, work, store)
        prepare.ROOT = Path(engine)
        prepare.cloud_package.ROOT = Path(engine)
        guests = GuestStarter(base, base / 'guests', HERE.parents[1], seal_dir,
                              native_args)
        guests.metadata_base = 60
        teardown.guest_names = guests.names
        fake = rehearse_fakes.FakeCloud(
            start_guest=guests.start, stop_guest=guests.stop,
            image=base_name, image_id=IMAGE_ID,
            control_prefix='10.128', rdma_prefix='10.129')
        control = rehearse_fakes.ControlPlane(fake)
        control.__enter__()
        os.environ[gcp_api.REHEARSAL_API] = control.endpoint
        metadata = rehearse_fakes.MetadataFleet([])
        metadata.__enter__()
        guests.metadata = metadata
        guests.cloud = fake

        async def execute(argv):
            return await asyncio.to_thread(fake.execute, argv)

        skip_ids = tuple(part.strip() for part in (args.skip_case_ids or '').split(',')
                         if part.strip())
        unknown = [case_id for case_id in skip_ids
                   if case_id not in {job['case_id'] for job in jobs}]
        if unknown:
            raise RehearsalError('skip_case_ids names an unknown case: ' + ', '.join(unknown))
        result = asyncio.run(manual_campaign.run(
            config, package_dir=package_root, revision=revision, spec=spec,
            wheels=sealed_wheels(seal_dir), base_image=base_name,
            base_image_id=IMAGE_ID, rdma_device='none', output=output,
            execute=execute, artifacts=store, surcharge_cents=297,
            rehearsal=rehearsal, skip_case_ids=skip_ids))
        (base / 'full-result.json').write_text(
            json.dumps(result, indent=2, sort_keys=True) + '\n')
        peaks = guests.write_peaks(base / 'memory-peaks.json')
        if peaks['oom']:
            raise RehearsalError('a native container was OOM-killed: '
                                 + json.dumps(peaks['oom'], sort_keys=True))
        fleet = result['children']['fleet']
        fleet_run = fleet['run_id']
        terminal = json.loads((output / 'campaign-receipt.json').read_text())
        payload = json.loads(terminal['stdout'].strip().splitlines()[-1])
        kv = payload.get('kv') or {}
        if terminal.get('exit_code') != 0:
            raise RehearsalError('the real coordinator exited nonzero: '
                                 + json.dumps({'exit': terminal.get('exit_code')}, sort_keys=True))
        failed_ids = {row['case_id'] for row in kv.get('failed_cases') or []}
        skipped_ids = set(kv.get('skipped_case_ids') or ())
        if campaign_name == 'native-twin':
            reviewed_cells = manual_campaign.NATIVE_TWIN_LAUNCH_CELLS
            if (kv.get('complete') is not True or kv.get('planned_cases') != reviewed_cells
                    or kv.get('completed_cases') != reviewed_cells):
                raise RehearsalError(
                    f'the real coordinator did not complete {reviewed_cells} cells: '
                    + json.dumps({'exit': terminal.get('exit_code'),
                                  'kv': kv}, sort_keys=True))
        else:
            if (kv.get('planned_cases') != expected_cells
                    or (kv.get('completed_cases') or 0) + len(failed_ids) + len(skipped_ids)
                    != expected_cells):
                raise RehearsalError('the rehearsal outcome accounting differs: '
                                     + json.dumps({'kv': kv}, sort_keys=True))
            if skipped_ids != set(skip_ids):
                raise RehearsalError('the terminal report skips another set than requested: '
                                     + json.dumps(sorted(skipped_ids)))
            injected = next((job['case_id'] for job in jobs if 'T0-fail' in job['case_id']), None)
            if injected is not None and injected not in skipped_ids and injected not in failed_ids:
                raise RehearsalError('the injected failing case did not fail: ' + injected)
        prefix = fleet_run + '/results/'
        checkpoints = sorted(meta['name'] for meta in store.list(prefix + 'case-checkpoints/')
                             if meta['name'].endswith('.tar.gz'))
        if len(checkpoints) != expected_cells - len(skipped_ids):
            raise RehearsalError(
                'the controller uploaded ' + str(len(checkpoints))
                + f' case checkpoints, not {expected_cells - len(skipped_ids)}')
        controller_receipt = json.loads(store.get(prefix + 'receipt.json'))
        expected_status = 'completed' if not failed_ids else 'incomplete'
        if controller_receipt.get('status') != expected_status:
            raise RehearsalError('the terminal controller receipt is not ' + expected_status)
        if campaign_name != 'native-twin':
            progress = json.loads(store.get(prefix + 'progress.json'))
            if (sorted(row['case_id'] for row in progress.get('failed_cases') or [])
                    != sorted(failed_ids)):
                raise RehearsalError('progress.json failed_cases differs from the terminal report')
        terminal_export = fleet.get('terminal_export') or {}
        for key in (prefix + 'receipt.json', prefix + 'controller.tar.gz',
                    prefix + 'controller-inventory.json'):
            if key not in terminal_export:
                raise RehearsalError('the terminal export omits ' + key)
        manifest = json.loads((output / 'results' / 'receipt.json').read_text())
        if manifest.get('status') != expected_status:
            raise RehearsalError('the collected terminal receipt is not ' + expected_status)
        report = teardown.teardown()
        if not report.get('empty'):
            raise RehearsalError('native teardown is not empty: '
                                 + json.dumps(report, sort_keys=True))
        return {'complete': True, 'campaign': campaign_name,
                'cells': expected_cells, 'checkpoints': len(checkpoints),
                'planned_cases': expected_cells,
                'failed_case_ids': sorted(failed_ids),
                'skipped_case_ids': sorted(skipped_ids),
                'parent_run_id': result['parent_run_id'], 'run_id': fleet_run,
                'output': str(output), 'store': str(store_dir), 'tag': tag,
                'guest_names': guests.names, 'teardown': report,
                'teardown_path': str(base / 'teardown.json'),
                'terminal_export': sorted(terminal_export),
                'image_receipt': result.get('image_qualification'),
                'quick': ({'cells': len(quick['cells']),
                           'output': str(Path(work) / 'N2' / 'quick')}
                          if campaign_name == 'native-twin' else {'skipped': True}),
                'lock': 'none', **guard}
    finally:
        failures = []
        if guests is not None:
            try:
                guests.write_peaks(base / 'memory-peaks.json')
            except Exception as error:
                failures.append(error)
        if control is not None:
            try:
                control.__exit__(None, None, None)
            except Exception as error:
                failures.append(error)
        if metadata is not None:
            try:
                metadata.__exit__(None, None, None)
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


def stage_n3(args, work, engine, seal, revision):
    """Verify the real terminal export and checkpoints, then remove the guest.

    The controller already uploaded a checkpoint per case and the terminal
    archive. This stage verifies every generation from the stopped store, copies
    the terminal receipt and inventory into `N3/export`, removes the N1 guest,
    and requires an empty teardown. No kernel lock and no nvmet access.
    """
    import manual_campaign
    import rehearse_pairs

    n1 = _stage_outputs(work, 'N1')
    n2 = _stage_outputs(work, 'N2')
    if not n1 or not n2:
        raise RehearsalError('N3 needs passed N1 and N2 receipts')
    campaign_name, spec = _campaign_spec(args)
    expected_cells = _expected_cells(spec)
    if n2.get('complete') is not True or n2.get('cells') != expected_cells:
        raise RehearsalError(
            f'N2 did not complete the reviewed '
            f'{expected_cells}-cell campaign')
    skipped_ids = set(n2.get('skipped_case_ids') or ())
    failed_ids = set(n2.get('failed_case_ids') or ())
    run = n2['run_id']
    store_dir = Path(n2['store'])
    out = Path(n2['output'])
    jobs = manual_campaign._reviewed_jobs(spec)
    guard = rehearse_pairs.assert_native_no_nvmet(spec, jobs)
    index = json.loads((store_dir / BUCKET / 'index.json').read_text())
    objects = index.get('objects') or {}
    prefix = run + '/results/'
    # The controller receipt and every checkpoint manifest bind the package
    # *source* digest, exactly as manual_campaign._terminal_export requires of
    # state['source_sha256']. The seal's manifest_sha256 is a different digest
    # (the package manifest), so it cannot prove the export's provenance.
    sealed = json.loads((Path(seal) / 'package-receipt.json').read_text())
    sealed_source = sealed.get('source_sha256')
    if (not isinstance(sealed_source, str)
            or not re.fullmatch(r'[0-9a-f]{64}', sealed_source)):
        raise RehearsalError('the seal names no package source digest')

    def pinned(key):
        row = objects.get(key)
        if not isinstance(row, dict):
            raise RehearsalError('the terminal export omits ' + key)
        data = _offline_object(store_dir, key, row['generation'])
        return row, data

    receipt_row, receipt_raw = pinned(prefix + 'receipt.json')
    receipt = json.loads(receipt_raw)
    expected_status = 'completed' if not failed_ids else 'incomplete'
    if (receipt.get('schema_version') != 2 or receipt.get('status') != expected_status
            or receipt.get('source_sha256') != sealed_source
            or not isinstance(receipt.get('inventory'), dict)):
        raise RehearsalError('the terminal controller receipt is not a ' + expected_status + ' export')
    inventory_row, inventory_raw = pinned(prefix + 'controller-inventory.json')
    inventory = json.loads(inventory_raw)
    # The controller writes a path -> {bytes, sha256} map; the receipt keeps a
    # string generation while the stopped store's index keeps an integer.
    if (not isinstance(inventory, dict) or not inventory
            or not all(isinstance(entry, dict)
                       and type(entry.get('bytes')) is int
                       and isinstance(entry.get('sha256'), str)
                       and re.fullmatch(r'[0-9a-f]{64}', entry['sha256'])
                       for entry in inventory.values())
            or str(receipt['inventory'].get('generation'))
            != str(inventory_row['generation'])
            or receipt['inventory'].get('sha256') != inventory_row['sha256']):
        raise RehearsalError('the terminal inventory is not the receipt-bound inventory')
    archive_row, archive_raw = pinned(prefix + 'controller.tar.gz')
    if (len(archive_raw) != archive_row['size']
            or receipt.get('bytes') != archive_row['size']
            or receipt.get('sha256') != archive_row['sha256']):
        raise RehearsalError('the terminal controller archive differs from its receipt')
    checkpoints = sorted(key for key in objects
                         if key.startswith(prefix + 'case-checkpoints/')
                         and key.endswith('.tar.gz'))
    if len(checkpoints) != expected_cells - len(skipped_ids):
        raise RehearsalError(
            'the store holds ' + str(len(checkpoints))
            + f' case checkpoints, not {expected_cells - len(skipped_ids)}')
    cases = set()
    for key in checkpoints:
        row = objects[key]
        data = _offline_object(store_dir, key, row['generation'])
        manifest_key = key.removesuffix('.tar.gz') + '.json'
        manifest_row, manifest_raw = pinned(manifest_key)
        document = json.loads(manifest_raw)
        archive = document.get('archive') or {}
        status_ok = (document.get('status') == 'completed'
                     or (document.get('status') == 'failed'
                         and document.get('case_id') in failed_ids))
        if (archive.get('key') != key
                or archive.get('sha256') != row['sha256']
                or archive.get('bytes') != row['size']
                or not status_ok
                or document.get('source_sha256') != sealed_source):
            raise RehearsalError('case checkpoint manifest mismatch: ' + key)
        cases.add(document['case_id'])
        if len(data) != row['size']:
            raise RehearsalError('case checkpoint bytes differ from the store: ' + key)
    if len(cases) != expected_cells - len(skipped_ids):
        raise RehearsalError('the checkpoints name ' + str(len(cases)) + ' distinct cases')
    expected = {job['case_id'] for job in jobs} - skipped_ids
    if cases != expected:
        raise RehearsalError('the checkpoints differ from the reviewed matrix minus the skipped cases')
    export = work / 'N3' / 'export'
    export.mkdir(parents=True, exist_ok=True)
    (export / 'receipt.json').write_bytes(receipt_raw)
    (export / 'controller-inventory.json').write_bytes(inventory_raw)
    teardown_path = Path(n2.get('teardown_path') or (Path(n2['output']).parent / 'teardown.json'))
    if teardown_path.exists():
        (export / 'teardown.json').write_bytes(teardown_path.read_bytes())
    review = {'schema_version': 1, 'kind': campaign_name + '-terminal-export-review',
              'status': 'completed', 'run_id': run,
              'package_manifest': n1.get('package_manifest'),
              'package_source_sha256': sealed_source,
              'cells': expected_cells, 'checkpoints': len(checkpoints),
              'controller_archive': {'generation': archive_row['generation'],
                                     'size': archive_row['size'],
                                     'sha256': archive_row['sha256']},
              'receipt_sha256': hashlib.sha256(receipt_raw).hexdigest(),
              'inventory_sha256': hashlib.sha256(inventory_raw).hexdigest()}
    (export / 'review.json').write_text(json.dumps(review, indent=2, sort_keys=True) + '\n')
    teardown = NativeTeardown(work / 'N3')
    teardown.guest_names = list(n1.get('guest_names') or [n1['guest']])
    report = teardown.teardown()
    if not report.get('empty'):
        raise RehearsalError('native teardown is not empty')
    (export / 'teardown.json').write_text(
        json.dumps(report, indent=2, sort_keys=True) + '\n')
    return {'run_id': run, 'campaign': campaign_name,
            'cells': expected_cells, 'checkpoints': len(checkpoints),
            'export': str(export), 'teardown': report, 'lock': 'none', **guard}


_KERNEL_SESSIONS = {}


def _kernel_scope(tag, work):
    """The kernel scope with the production per-owner port mapping.

    The owner's public target binds its own RDMA address; the commissioning
    port is always TCP on 127.0.0.1. Each port id maps to exactly one
    (address, service), so strict cleanup never sees two candidates for one
    occupied port.
    """
    import rehearse_kv
    return rehearse_kv.scope_for(tag, work)


def _free_disk_bytes(path='/home'):
    stat = os.statvfs(path)
    return stat.f_bavail * stat.f_frsize


def _kernel_scope_tag(stage, revision):
    return sanitize_tag('k' + stage.lower() + revision[:6])


class KernelSession:
    """One live five-owner fleet for the staged kernel stages S4-S6.

    The containers share the host network namespace because nvmet listens in
    the initial namespace; each owner owns its own nvmet port ids through
    `rehearse_kv.Scope`. S4 runs the live qualification on both durability
    tiers, S5 runs every reviewed cell risk-first, S6 exports the terminal
    controller artifact, verifies every checkpoint, deletes the fleet and
    proves an empty teardown.
    """

    MIN_FREE_BYTES = 100_500_000_000

    def __init__(self, args, work, seal, revision, stage, backend='rdma'):
        import rehearse_kv
        self.kv = rehearse_kv
        self.args = args
        self.stage = stage
        self.backend = backend
        suffix = 'r' if backend == 'rdma' else 't'
        self.work = Path(work) / 'kernel' / (stage.lower() + '-' + backend)
        self.seal = Path(seal)
        self.revision = revision
        self.tag = _kernel_scope_tag(stage, revision)[:11] + suffix
        self.scope = _kernel_scope(self.tag, self.work)
        self.store_dir = self.scope.work / 'store'
        self.fixture = self.scope.work / 'fixture'
        self.rxe = 'rxreh' + self.tag[-6:]
        self.rdma_device = self.rxe
        self.server = None
        self.fleet = None
        self.mode = None
        self.controller = None
        self.clients = None
        self.interface = None
        self.cells = []
        self.spec = {}
        self.backends = {}
        self.monitoring_gap = (
            'container_monitoring: the observer stack is not started in the '
            'container rehearsal; cells and export are otherwise exact')
        self.config = None
        self.closed = False

    # ---- inputs ------------------------------------------------------
    def _runtime(self):
        package = self.seal / 'package'
        binary = (package / 'runtime' / 'bin' / 'kv-research').resolve(strict=True)
        libs = self.work / 'libs'
        libs.mkdir(parents=True, exist_ok=True)
        shutil.copy2(package / 'runtime' / 'lib' / 'libfdb_c.so',
                     libs / 'libfdb_c.so')
        fabric = (self.seal / 'fabric' / 'lib' / 'libfabric.so.1').resolve(strict=True)
        target = libs / 'libfabric.so.1'
        if target.exists():
            target.unlink()
        shutil.copy2(fabric, target)
        return binary, libs

    def _cells(self):
        import manual_campaign
        import risk_order
        spec = json.loads((self.seal / 'campaigns' / 'five-owner'
                           / 'package-root' / 'spec.json').read_text())
        jobs = manual_campaign._reviewed_jobs(spec)
        order = risk_order.generate_order(jobs)
        by_id = {job['case_id']: job for job in jobs}
        cells = []
        for case_id in order['case_ids']:
            job = by_id[case_id]
            cell = self.kv.prepare_cell(job, self.tag, 4096)
            if self.backend == 'rdma':
                # Reviewed cells run unchanged on the kernel NVMe-oF RDMA
                # route; only the local tag/keys budget is rehearsed.
                cell['backend'] = job['backend']
            cells.append(cell)
        if len(cells) != manual_campaign.TWO_TIER_CELLS:
            raise RehearsalError('the risk order does not cover the reviewed matrix')
        reviewed = sorted({str(job.get('backend')) for job in jobs})
        executed = sorted({str(cell.get('backend')) for cell in cells})
        self.backends = {
            'reviewed': reviewed, 'executed': executed,
            'requested': 'rdma' if self.backend == 'rdma' else 'tcp',
            'rdma_data_path_exercised': any(
                'rdma' in backend for backend in executed),
            'fallback_error': None,
            'monitoring_gap': self.monitoring_gap,
            'substitution': (
                None if self.backend == 'rdma' else
                'the requested RDMA route failed; cells were rerun on the '
                'kernel TCP target (recorded fallback_error)'),
        }
        self.spec = spec
        return cells, order

    def _upload_block_sizes(self):
        """Upload this host's real block sizes where the controller reads them.

        The production readiness phase uploads `<run_id>/block-sizes.json`; the
        controller reads `config['prefix'] + '/block-sizes.json'` and
        `gcp_runtime` sets that prefix to the run id, so the same key is used
        here. Without it the controller silently skips the per-case artifact.
        """
        import mailbox_exec
        local_sizes = mailbox_exec.local_block_sizes()
        artifact = {'schema_version': 1, 'scope': 'fleet_readiness',
                    'hosts': [{'name': 'rehearsal-host', 'index': 0,
                               'role': 'coordinator', 'available': True, **local_sizes}],
                    'limitations': [
                        'campaign NVMe-oF namespaces are created per case after '
                        'readiness and are not in this artifact',
                        'kernel NVMe-oF RDMA read latency is measured from Tidehunter '
                        'read_io / read_io_inline stage counters (submit to CQE) in '
                        'every read cell, and from the per-flight trace in the two '
                        'diagnostic cells']}
        self.clients['objects'].put(self.config['prefix'] + '/block-sizes.json',
                                    json.dumps(artifact, sort_keys=True).encode(),
                                    content_type='application/json')
        return artifact

    # ---- lifecycle ---------------------------------------------------
    def open(self):
        import gcp_api
        import rehearse_store
        import rehearse_kv
        import cloud_controller
        if _free_disk_bytes() < self.MIN_FREE_BYTES:
            raise RehearsalError('free disk fell below the rehearsal floor: '
                                 + str(_free_disk_bytes()) + ' bytes')
        self.work.mkdir(parents=True, exist_ok=True)
        interfaces = ([self.scope.interface]
                      if rehearse_kv.interface_present(self.scope.interface) else ())
        previous, errors, decision = rehearse_kv.settle_previous(
            self.scope, False, interfaces=interfaces)
        if decision != 'clear' or errors:
            raise RehearsalError('the kernel rehearsal scope is not clean: '
                                 + json.dumps({'teardown': previous,
                                               'errors': errors}, sort_keys=True))
        for path in (self.fixture, self.store_dir):
            if path.exists():
                shutil.rmtree(path)
        self.fixture.mkdir(parents=True)
        self.server = rehearse_store.Server(self.store_dir, BUCKET,
                                            host='127.0.0.1', port=0)
        self.server.__enter__()
        os.environ[gcp_api.REHEARSAL_ENDPOINT] = (
            'http://127.0.0.1:' + str(self.server.port))
        binary, libs = self._runtime()
        cells, order = self._cells()
        self.cells = cells
        env = {'LD_LIBRARY_PATH': str(libs),
               'FDB_CLIENT_LIB_DIR': str(libs),
               'FDB_CLIENT_LIB_PATH': str(libs)}
        self.interface = rehearse_kv.create_dummy_interface(self.scope)
        if self.backend == 'rdma':
            self._create_rxe()
        self.fleet = rehearse_kv.ContainerFleet(
            self.scope, self.args.image, self.fixture,
            [(HERE.parents[1], str(HERE.parents[1]), 'ro'),
             (binary.parent, str(binary.parent), 'ro'),
             (libs, str(libs), 'ro')], env)
        self.fleet.start()
        self.clients = {'objects': gcp_api.campaign_client(
            {'project_id': PROJECT}).objects(BUCKET)}
        deadline = time.strftime('%Y-%m-%dT%H:%M:%SZ',
                                 time.gmtime(time.time() + 6 * 3600))
        receipt = json.loads((self.seal / 'package-receipt.json').read_text())
        spec = (self.spec if self.backend == 'rdma'
                else rehearse_kv.normalise_spec(self.spec))
        self.config = rehearse_kv.build_config(
            scope=self.scope, spec=spec,
            cells=cells, binary=binary, libs=libs,
            engine=HERE.parents[1], revision=self.revision,
            deadline=deadline, source_sha256=receipt['source_sha256'])
        self._upload_block_sizes()
        self.mode = rehearse_kv.ContainerMode(
            self.fleet, self.config, self.fixture,
            record=lambda: rehearse_kv.record_owned_hosts(rehearse_kv.NVMET,
                                                          self.scope),
            record_launch=lambda launch: rehearse_kv.record_launch_identity(
                self.scope, launch))
        self.controller = cloud_controller.Controller(
            self.config, self.clients, local_mode=self.mode)
        self.mode.controller = self.controller
        self.controller.root.mkdir(mode=0o700)
        self.controller.root_owned = True
        self.controller.package = {}
        self.controller.monitoring_attempted = False
        (self.controller.root / 'matrix.json').write_text(json.dumps(
            {'schema_version': 1, 'spec': self.spec, 'jobs': cells},
            indent=2) + '\n')
        (self.controller.root / 'image-receipt.json').write_text(json.dumps(
            {'image': self.args.image}, indent=2) + '\n')
        import manual_campaign
        (self.work / 'cells.json').write_text(json.dumps(
            {'spec_matrix_sha256': manual_campaign.TWO_TIER_MATRIX_SHA256,
             'order_sha256': normalised_digest(order['case_ids']),
             'order': order['case_ids'],
             'case_ids': [cell['case_id'] for cell in cells],
             'backends': self.backends},
            indent=2, sort_keys=True) + '\n')

    def _create_rxe(self):
        import rehearse_kv
        if Path('/sys/class/infiniband', self.rxe).exists():
            raise RehearsalError('the rehearsal RDMA device already exists: '
                                 + self.rxe)
        rehearse_kv.run(['rdma', 'link', 'add', self.rxe, 'type', 'rxe',
                         'netdev', self.scope.interface], timeout=30)
        state = Path('/sys/class/infiniband', self.rxe, 'ports/1/state')
        if not state.read_text().strip().startswith('4:'):
            raise RehearsalError('the rehearsal RDMA device is not ACTIVE')
        self._rxe_created = True

    def close(self):
        import rehearse_kv
        if self.closed:
            return None
        self.closed = True
        live = []
        errors = []
        if self.mode is not None:
            try:
                live = self.mode.stop_owners(rehearse_kv.OWNER_STOP_SECONDS)
            except Exception as error:
                errors.append('stop_owners: ' + repr(error))
                live = [{'error': errors[-1]}]
        if self.controller is not None and not live:
            try:
                self.controller.stop_tide()
            except Exception as error:
                errors.append('stop_tide: ' + repr(error))
        if self.mode is not None:
            try:
                self.mode.close()
            except Exception as error:
                errors.append('mode.close: ' + repr(error))
        if self.fleet is not None and not self.args.keep:
            try:
                self.fleet.stop()
            except Exception as error:
                errors.append('fleet.stop: ' + repr(error))
        if self.server is not None:
            try:
                self.server.__exit__(None, None, None)
            except Exception as error:
                errors.append('store: ' + repr(error))
        if not live:
            try:
                rehearse_kv.record_owned_hosts(rehearse_kv.NVMET, self.scope)
            except Exception as error:
                errors.append('record hosts: ' + repr(error))
            if not rehearse_kv.root_setup_problems():
                try:
                    errors += rehearse_kv.apply_cleanup(rehearse_kv.cleanup_plan(
                        rehearse_kv.NVMET, Path('/sys/class/nvme'), self.scope))
                except Exception as error:
                    errors.append('configfs cleanup: ' + repr(error))
        if getattr(self, '_rxe_created', False):
            try:
                rehearse_kv.run(['rdma', 'link', 'delete', self.rxe],
                                check=False, timeout=15)
            except Exception as error:
                errors.append('rxe delete: ' + repr(error))
            self._rxe_created = False
        leftover = (rehearse_kv.remove_dummy_interface(self.scope.interface)
                    if self.interface is not None else None)
        try:
            report = rehearse_kv.teardown_report(
                rehearse_kv.NVMET, Path('/sys/class/nvme'), self.scope,
                interfaces=([leftover] if leftover else ()), live_owners=live)
        except Exception as error:
            report = {'empty': False, 'error': repr(error)}
        report['cleanup_errors'] = errors
        if errors:
            report['empty'] = False
        path = self.work / 'teardown.json'
        path.write_text(json.dumps(report, indent=2, sort_keys=True) + '\n')
        if report['empty'] and not self.args.keep:
            shutil.rmtree(self.fixture, ignore_errors=True)
        if not report['empty']:
            raise RehearsalError('the kernel teardown is not empty: '
                                 + json.dumps({key: value for key, value in
                                               report.items() if key != 'empty'},
                                              sort_keys=True)[:2000])
        return report

    # ---- stages ------------------------------------------------------
    def qualify(self):
        receipts = []
        for tier in ('native', 'synchronous'):
            job = next(cell for cell in self.cells
                       if cell['durability_tier'] == tier)
            receipts.append(self.kv.run_qualification(
                self.controller, self.mode, job, transport=self.backend))
        document = {'schema_version': 1, 'scope': self.tag,
                    'owners': 5, 'tiers': ['native', 'synchronous'],
                    'receipts': receipts}
        path = self.work / 'qualification.json'
        path.write_text(json.dumps(document, indent=2, sort_keys=True) + '\n')
        return receipts

    def _ensure_qualification(self):
        """The fresh fleet owns its live route proof before cell 1.

        The cloud path admits every live cell through the campaign's live
        qualification; the local controller mirrors that with
        `ContainerMode.qualification`. A new block/fleet has none, so it runs
        the same real qualification the cloud uses (both tiers, RDMA).
        """
        proof = getattr(self.mode, 'qualification', None)
        if isinstance(proof, dict) and proof.get('complete') is True:
            return proof
        receipts = self.qualify()
        proof = receipts[0] if receipts else None
        if not isinstance(proof, dict) or proof.get('complete') is not True:
            raise RehearsalError(
                'the S5 fleet live qualification did not complete')
        self.mode.qualification = proof
        return proof

    def _declare_monitoring_gap(self):
        """Record the container rehearsal's inert observer stack in the export.

        Monitoring stays *unattempted*: claiming an attempt would enable the
        real observer select/export/stop calls without a collector. The gap is
        recorded as an inactive event and accepted by the S6 verifier only.
        """
        controller = self.controller
        if controller is None or controller.monitoring_attempted:
            return
        controller.monitoring_events.append({
            'operation': 'monitor_start', 'complete': True, 'inactive': True,
            'rehearsal_gap': self.monitoring_gap})

    def run_all(self):
        self._ensure_qualification()
        self._declare_monitoring_gap()
        progress = []
        for cell in self.cells:
            self.kv.run_cell(self.controller, self.mode, cell, progress)
        path = self.work / 'cells-complete.json'
        path.write_text(json.dumps(progress, indent=2, sort_keys=True) + '\n')
        return progress

    def finish(self):
        """Export the terminal controller artifact, verify it, then delete."""
        prefix = self.config['prefix']
        self.controller.export(None)
        document = verify_kernel_export(self.clients['objects'], prefix,
                                        [cell['case_id'] for cell in self.cells])
        document['run_id'] = prefix
        path = self.work / 'export.json'
        path.write_text(json.dumps(document, indent=2, sort_keys=True) + '\n')
        report = self.close()
        document['teardown'] = report
        return document


def normalised_digest(value):
    """The digest of an exact JSON value, as the campaign digests its matrix."""
    raw = json.dumps(value, sort_keys=True, separators=(',', ':'))
    return hashlib.sha256(raw.encode()).hexdigest()


def _store_bytes(store, key, max_bytes=8 << 20):
    head = store.head(key)
    generation = head.get('generation')
    reader = getattr(store, 'read', None)
    if reader is not None:
        return head, reader(key, generation=generation, max_bytes=max_bytes)
    return head, store.get(key, generation=generation, max_bytes=max_bytes)


def verify_kernel_export(store, prefix, case_ids):
    """Verify every terminal export object and checkpoint of one store."""

    def fetch(key, max_bytes=8 << 20):
        return _store_bytes(store, key, max_bytes)

    receipt_head, receipt_raw = fetch(prefix + '/results/receipt.json')
    receipt = json.loads(receipt_raw)
    status = receipt.get('status')
    monitoring_gap = None
    if status != 'completed':
        # The container rehearsal never starts the observer stack, so the
        # controller honestly writes "incomplete" with a null error. Accept
        # that state only for the declared, unattempted monitoring gap; every
        # cell, checkpoint, archive and inventory is still verified below.
        if (status != 'incomplete' or receipt.get('error') is not None
                or receipt.get('monitoring_complete') is not False):
            raise RehearsalError('the terminal receipt did not complete: '
                                 + json.dumps(status))
        monitoring_gap = ('container_monitoring: the observer stack is not '
                          'started in the container rehearsal')
    inventory_head, inventory_raw = fetch(prefix + '/results/controller-inventory.json')
    archive_head, archive_raw = fetch(prefix + '/results/controller.tar.gz',
                                      1 << 30)
    if (len(archive_raw) != int(archive_head['size'])
            or receipt.get('sha256') != archive_head.get('metadata', {}).get('sha256')
            or receipt.get('bytes') != int(archive_head['size'])):
        raise RehearsalError('the controller archive differs from its receipt')
    if monitoring_gap is not None:
        import io
        import tarfile
        observed = None
        with tarfile.open(fileobj=io.BytesIO(archive_raw)) as archive:
            for member in archive.getmembers():
                if member.name.endswith('observability/receipt.json'):
                    observed = json.loads(archive.extractfile(member).read())
                    break
        if (not isinstance(observed, dict) or observed.get('attempted') is not False
                or observed.get('complete') is not False):
            raise RehearsalError('the terminal receipt is incomplete for an '
                                 'undeclared reason')
    checkpoints = []
    for case_id in case_ids:
        key = prefix + '/results/case-checkpoints/' + case_id + '.tar.gz'
        head = store.head(key)
        stack_head, stack_raw = fetch(key.removesuffix('.tar.gz') + '.json')
        manifest = json.loads(stack_raw)
        if (manifest.get('case_id') != case_id
                or manifest.get('archive', {}).get('key') != key
                or manifest.get('archive', {}).get('bytes') != int(head['size'])
                or manifest.get('archive', {}).get('sha256')
                != head.get('metadata', {}).get('sha256')
                or manifest.get('status') != 'completed'):
            raise RehearsalError('case checkpoint mismatch: ' + case_id)
        checkpoints.append({'case_id': case_id, 'bytes': int(head['size']),
                            'sha256': head['metadata']['sha256']})
    if len(checkpoints) != len(case_ids):
        raise RehearsalError('the store holds fewer checkpoints than cells')
    return {'schema_version': 1, 'prefix': prefix,
            'receipt': {'generation': receipt_head.get('generation'),
                        'sha256': hashlib.sha256(receipt_raw).hexdigest()},
            'inventory': {'generation': inventory_head.get('generation'),
                          'sha256': hashlib.sha256(inventory_raw).hexdigest()},
            'controller_archive': {
                'generation': archive_head.get('generation'),
                'bytes': int(archive_head['size']),
                'sha256': archive_head['metadata']['sha256']},
            'status': status, 'monitoring_gap': monitoring_gap,
            'checkpoints': checkpoints, 'cells': len(checkpoints)}


def _kernel_session(args, work, seal, revision, stage, backend='rdma'):
    session = KernelSession(args, work, seal, revision, stage, backend)
    try:
        session.open()
    except BaseException:
        # A half-open session owns a fleet, interface and rxe; it is not
        # registered for the block's finalizer, so it must close here.
        _close_session(session, suppress=True)
        raise
    return session


ROUTE_TOKENS = ('rdma', 'rxe', 'nvmet', 'nvme-rdma', 'nvme_rdma',
                'connect', 'route', 'link', 'infiniband', 'ibv')


def _rdma_route_error(stage, error):
    """The recorded route failure, or None when this is not a route error.

    Only the S4 route proof may fall back: a workload, checkpoint or interrupt
    failure stops the stage instead of being relabelled as a route gap.
    """
    if stage != 'S4' or isinstance(error, KeyboardInterrupt):
        return None
    if isinstance(error, (ConnectionError, TimeoutError, OSError)):
        route = True
    else:
        message = str(error).lower()
        route = any(token in message for token in ROUTE_TOKENS)
    if not route:
        return None
    return ('rdma route: ' + type(error).__name__ + ': ' + str(error))


def _s4_backend(work):
    """The backend S4 proved: TCP only if it recorded the route fallback."""
    outputs = _stage_outputs(work, 'S4') or {}
    backends = outputs.get('backends') or {}
    executed = backends.get('executed') or []
    return 'tcp' if executed == ['tidehunter_nvme_tcp'] else 'rdma'


def _kernel_session_with_fallback(args, work, seal, revision, stage):
    """Open the S4 RDMA session; a typed route failure falls back to TCP once.

    Teardown must be verified empty before the fallback session starts; a
    failed teardown propagates and stops the stage.
    """
    session = KernelSession(args, work, seal, revision, stage, 'rdma')
    try:
        session.open()
    except BaseException as error:
        route = _rdma_route_error(stage, error)
        if route is None:
            _close_session(session, suppress=True)
            raise
        _close_session(session)
        session = KernelSession(args, work, seal, revision, stage, 'tcp')
        session.open()
        session.backends['fallback_error'] = route
        return session, route
    return session, None


def _kernel_scope_empty(tag, revision):
    """Prove no container, port, rxe device or interface of a scope remains."""
    import rehearse_kv
    if not tag:
        return False
    scope = _kernel_scope(tag, Path('/tmp/no-kernel-work'))
    names = docker('ps', '-a', '--format', '{{.Names}}', check=False).stdout.split()
    leftovers = [name for name in names if name in scope.containers()]
    ports = rehearse_kv.owned_ports(rehearse_kv.NVMET, scope, strict=False)
    interface = rehearse_kv.interface_present(scope.interface)
    rxe = Path('/sys/class/infiniband', 'rxreh' + scope.tag[-6:]).exists()
    if leftovers or ports or interface or rxe:
        raise RehearsalError('a stopped kernel scope still owns '
                             + json.dumps({'containers': leftovers,
                                           'ports': [tuple(row) for row in ports],
                                           'interface': interface,
                                           'rxe': rxe},
                                          sort_keys=True))
    return True


def _close_kernel_session():
    for stage in list(_KERNEL_SESSIONS):
        session = _KERNEL_SESSIONS.pop(stage)
        try:
            session.close()
        except Exception:
            traceback.print_exc()


def _close_session(session, *, suppress=False):
    try:
        return session.close()
    except BaseException:
        if not suppress:
            raise
        traceback.print_exc()
        return None


def _kernel_stage(args, stage):
    import rehearse_kv
    lock = getattr(args, '_kernel_lock', None)
    owned = lock is None
    if owned:
        lock = rehearse_kv.acquire_global_lock(DRIVER_WORK)
    try:
        rehearse_kv.require_root_setup(True)
        work, engine, seal, revision = _stage_work(args)
        if stage == 'S4':
            session, fallback = _kernel_session_with_fallback(
                args, work, seal, revision, 'S4')
            try:
                receipts = session.qualify()
            except BaseException as error:
                route = _rdma_route_error('S4', error)
                if session.backend != 'rdma' or route is None:
                    _close_session(session, suppress=True)
                    raise
                # The fallback needs a verified-empty teardown first.
                _close_session(session)
                session = _kernel_session(args, work, seal, revision, 'S4', 'tcp')
                session.backends['fallback_error'] = route
                try:
                    receipts = session.qualify()
                except BaseException:
                    # The fallback session is not registered either; a second
                    # failure must not release the flock with a live fleet.
                    _close_session(session, suppress=True)
                    raise
            _close_session(session)
            return {'scope': session.tag, 'owners': 5,
                    'tiers': ['native', 'synchronous'],
                    'qualification': str(session.work / 'qualification.json'),
                    'cells': [row['cell'] for row in receipts],
                    'backends': session.backends,
                    'teardown': str(session.work / 'teardown.json')}
        if stage == 'S5':
            # S4 proved the route (or recorded its fallback); a cell failure is
            # never relabelled as a route gap and never retried on TCP.
            session = _kernel_session(args, work, seal, revision, 'S5',
                                      _s4_backend(work))
            _KERNEL_SESSIONS['S5'] = session
            try:
                progress = session.run_all()
            except BaseException:
                _KERNEL_SESSIONS.pop('S5', None)
                _close_session(session, suppress=True)
                raise
            return {'scope': session.tag, 'cells': len(progress),
                    'order': [row['case_id'] for row in progress],
                    'store': str(session.store_dir),
                    'prefix': session.config['prefix'],
                    'work': str(session.work),
                    'backends': session.backends}
        if stage == 'S6':
            session = _KERNEL_SESSIONS.get('S5')
            if session is not None:
                try:
                    document = session.finish()
                except BaseException:
                    _KERNEL_SESSIONS.pop('S5', None)
                    _close_session(session, suppress=True)
                    raise
                _KERNEL_SESSIONS.pop('S5', None)
                return {'scope': session.tag, 'cells': document['cells'],
                        'export': document['controller_archive'],
                        'checkpoints': len(document['checkpoints']),
                        'teardown': document['teardown'],
                        'teardown_path': str(session.work / 'teardown.json')}
            # A resumed run has no live fleet: verify the stopped S5 store and
            # prove the scope holds no object.
            import rehearse_store
            outputs = _stage_outputs(work, 'S5')
            if not outputs.get('store') or not outputs.get('order'):
                raise RehearsalError('S6 needs the S5 receipt store and cell order')
            store = rehearse_store.Store(Path(outputs['store']), BUCKET)
            document = verify_kernel_export(store, outputs['prefix'],
                                            outputs['order'])
            return {'scope': outputs.get('scope'), 'cells': document['cells'],
                    'export': document['controller_archive'],
                    'checkpoints': len(document['checkpoints']),
                    'resumed': True,
                    'empty_scope': _kernel_scope_empty(outputs.get('scope'),
                                                       revision)}
        raise RehearsalError('unknown kernel stage: ' + stage)
    finally:
        if owned:
            rehearse_kv.release_global_lock(lock)


LIGHT_STAGES = frozenset({'S2', 'S3'})


def _acquire_staged_lock():
    """Block on the machine-wide rehearsal lock for a whole stage block.

    Main's ordering is S2/S3 first, then the perf gate, then S4-S6: every
    nvmet object of a block exists only while this lock is held, so a waiter
    (the gate or the next block) never starts beside one.
    """
    import rehearse_kv
    path = Path(DRIVER_WORK) / rehearse_kv.GLOBAL_LOCK
    path.parent.mkdir(parents=True, exist_ok=True)
    handle = path.open('a+')
    try:
        fcntl.flock(handle.fileno(), fcntl.LOCK_EX)
    except BaseException:
        handle.close()
        raise
    return handle


def _staged_driver_argv(*, image, engine, work, seal, tag, inner, git_dirs,
                        kernel):
    """The privileged container that hosts an unprivileged-host stage block."""
    name = CONTAINER_PREFIX + tag + '-driver'
    mounts = [
        '-v', '/sys:/sys:ro',
        '-v', '/sys/fs/cgroup:/sys/fs/cgroup:ro',
        '-v', '/dev:/dev',
        '-v', f'{DRIVER_WORK}:{DRIVER_WORK}',
        '-v', f'{engine}:{engine}:ro',
        '-v', f'{work}:{work}',
        '-v', '/var/run/docker.sock:/var/run/docker.sock',
    ]
    if kernel:
        mounts[0:0] = ['-v', '/sys/kernel/config:/sys/kernel/config',
                       '-v', '/sys/class/nvme:/sys/class/nvme']
        mounts += ['-v', '/lib/modules:/lib/modules:ro']
    if Path(seal).resolve() != (Path(work) / 'S1' / 'seal').resolve():
        mounts += ['-v', f'{seal}:{seal}:ro']
    for path in git_dirs:
        mounts += ['-v', f'{path}:{path}:ro']
    memory = '10g' if kernel else '6g'
    pid = ['--pid', 'host', '--cgroupns', 'host'] if kernel else []
    return ['docker', 'run', '--rm', '-i', '--name', name,
            '--privileged', '--network', 'host', *pid,
            '--memory', memory, '--memory-swap', memory,
            '-e', 'PYTHONDONTWRITEBYTECODE=1',
            '-e', 'GIT_OPTIONAL_LOCKS=0',
            # The read-only bind mounts are owned by the host user; the
            # driver runs as root and git refuses them as dubious otherwise.
            '-e', 'GIT_CONFIG_COUNT=1',
            '-e', 'GIT_CONFIG_KEY_0=safe.directory',
            '-e', 'GIT_CONFIG_VALUE_0=*',
            *mounts, image,
            '/opt/tidehunter-python/bin/python3', *inner]


def _staged_driver(args, work, engine, seal, revision, first, last, *,
                   kernel):
    """Run one stage block in a privileged container (root / port 80 / nvmet)."""
    tag = sanitize_tag(('km' if kernel else 'kl') + revision[:6])
    image = args.driver_image or args.image
    ensure_image(HERE.parents[1], image)
    docker('image', 'inspect', image)
    git_dirs = sorted({git('rev-parse', '--absolute-git-dir', cwd=engine),
                       git('rev-parse', '--path-format=absolute',
                           '--git-common-dir', cwd=engine)})
    inner = [str(Path(engine) / 'experiments/gcp-rdma/rehearse_launch.py'),
             '--staged', '--inside-driver', '--from', first, '--through', last,
             '--work', str(work), '--engine', str(engine), '--seal', str(seal),
             '--tag', tag, '--revision', revision,
             '--campaign', args.campaign, '--image', args.image,
             '--driver-image', image, '--build-image', args.build_image,
             '--rdma-device', args.rdma_device, '--cells', str(args.cells),
             '--keep' if args.keep else '--no-keep']
    command = _staged_driver_argv(image=image, engine=engine, work=work,
                                  seal=seal, tag=tag, inner=inner,
                                  git_dirs=git_dirs, kernel=kernel)
    print(('kernel' if kernel else 'light') + ' driver: '
          + ' '.join(command), flush=True)
    return subprocess.run(command).returncode


def _kernel_driver(args, work, engine, seal, revision, first, last):
    """Run S4-S6 in one privileged container so the fleet stays live."""
    return _staged_driver(args, work, engine, seal, revision, first, last,
                          kernel=True)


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
        'N1': lambda _d: stage_n1(args, work, engine, seal, revision),
        'N2': lambda _d: stage_n2(args, work, engine, seal, revision),
        'N3': lambda _d: stage_n3(args, work, engine, seal, revision),
    }
    stages = rehearse_stages.selected(args)
    kernel = [stage for stage in stages
              if stage in rehearse_stages.KERNEL_STAGES]
    privileged = bool(kernel) or any(stage in LIGHT_STAGES for stage in stages)
    if args.dry_run or getattr(args, 'inside_driver', False):
        if getattr(args, 'inside_driver', False) and privileged:
            # S2/S3 run real live NVMe-oF targets and S4-S6 one live fleet:
            # every nvmet object's whole life is under the machine-wide lock.
            import rehearse_kv
            args._kernel_lock = _acquire_staged_lock()
            try:
                return rehearse_stages.run(args, inputs=inputs,
                                           handlers=handlers, stages=stages)
            finally:
                _close_kernel_session()
                rehearse_kv.release_global_lock(args._kernel_lock)
        try:
            return rehearse_stages.run(args, inputs=inputs,
                                       handlers=handlers, stages=stages)
        finally:
            _close_kernel_session()

    def klass(stage):
        if stage in rehearse_stages.KERNEL_STAGES:
            return 'kernel'
        if stage in LIGHT_STAGES:
            return 'light'
        return 'host'

    runs = []
    for stage in stages:
        kind = klass(stage)
        if runs and runs[-1][0] == kind:
            runs[-1][1].append(stage)
        else:
            runs.append([kind, [stage]])
    try:
        for kind, group in runs:
            if kind == 'host':
                code = rehearse_stages.run(args, inputs=inputs,
                                           handlers=handlers, stages=group)
            else:
                code = _staged_driver(args, work, engine, seal, revision,
                                      group[0], group[-1],
                                      kernel=(kind == 'kernel'))
            if code:
                return code
        return 0
    finally:
        _close_kernel_session()


if __name__ == '__main__':
    raise SystemExit(main())
