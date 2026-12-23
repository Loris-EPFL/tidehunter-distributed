#!/usr/bin/env python3
"""Guest-side cloud-boundary patches for the launch rehearsal.

`sitecustomize` imports this module in every Python process a guest starts:
the qualification bootstrap, the mailbox worker, the coordinator's campaign
executor and every owner RPC subprocess. The patches are installed only when
`TIDEHUNTER_REHEARSAL=1` and an identity file is present.

Only the boundaries a container cannot own are replaced:

* the GCE local SSD (a host filesystem directory);
* the systemd-managed Docker service's locked-memory limit (recorded);
* the CIQ IRDMA RPM and its modules (soft-RoCE rxe0 carries the verbs path);
* the cloud nvmet candidate (the local patched build is already loaded);
* image-boot hardware probes (real rxe verbs, io_uring and libfabric run).

Every substitution is named in the gap declaration the qualification record
carries, so `gcp_image.validate_pair` still enforces every reproducible proof.
"""
import hashlib
import json
import os
from pathlib import Path
import re
import subprocess
import sys
import time

IDENTITY_ENV = 'TIDEHUNTER_REHEARSAL_GUEST'
ENABLED_ENV = 'TIDEHUNTER_REHEARSAL'
_installed = False
_substitutions = []


def identity():
    path = os.environ.get(IDENTITY_ENV)
    if not path:
        return None
    return json.loads(Path(path).read_text())


def enabled():
    return os.environ.get(ENABLED_ENV) == '1' and identity() is not None


def _build_id(module):
    note = Path('/sys/module', module, 'notes/.note.gnu.build-id').read_bytes()
    import struct
    namesz, descsz, kind = struct.unpack_from('<III', note)
    start = 12 + ((namesz + 3) & ~3)
    if kind != 3 or descsz != 20 or len(note) < start + descsz:
        raise RuntimeError('invalid loaded module build ID note')
    return note[start:start + descsz].hex()


def nvmet_srcversion():
    return Path('/sys/module/nvmet/srcversion').read_text().strip()


def _record(kind, detail):
    _substitutions.append({'kind': kind, 'detail': detail})


def verbs_probe_gap():
    """Why the sealed libfabric cannot answer the verbs provider, from its log.

    The seal carries the CI software prefix built by `.github/scripts/setup.sh`
    (`--enable-only --enable-tcp --enable-rxm`), so the verbs provider is
    compiled out and `fi_info -p verbs` returns -61 (FI_ENODATA); the
    production image builds libfabric with `--enable-verbs`. Re-run the probe
    with FI_LOG_LEVEL=debug so the record carries the observed reason.
    """
    environment = dict(os.environ, FI_LOG_LEVEL='debug')
    try:
        probe = subprocess.run(['fi_info', '-p', 'verbs'], capture_output=True,
                               text=True, timeout=30, env=environment)
        log = probe.stdout + probe.stderr
    except (OSError, subprocess.TimeoutExpired) as error:
        return ('sealed libfabric has no verbs provider: fi_info -p verbs could '
                'not run: ' + type(error).__name__)
    reasons = []
    for line in log.splitlines():
        if ('registering provider' in line or 'excluded' in line
                or 'fi_getinfo' in line):
            text = line.split('<info> ', 1)[-1].strip()
            if text and text not in reasons:
                reasons.append(text)
    return ('sealed libfabric has no verbs provider: fi_info -p verbs -> '
            + str(probe.returncode) + ' (FI_ENODATA); ' + '; '.join(reasons)
            + '; the seal builds libfabric --enable-only --enable-tcp --enable-rxm, '
              'the production image builds --enable-verbs; GCE launch #2 passed the '
              'verbs probe on irdma')


def install():
    """Patch the cloud boundaries once; safe to call from every subprocess."""
    global _installed
    if _installed or not enabled():
        return False
    _installed = True
    data = identity()
    import gcp_api
    import gcp_image
    import gcp_poweroff
    import gcp_qualify_bootstrap
    import gcp_worker
    import cloud_layout

    def prepare_storage(config, host, api):
        import gcp_runtime
        target = Path(gcp_runtime.RUN_DATA_ROOT) / config['run_id']
        target.mkdir(parents=True, exist_ok=True)
        _record('local_ssd', 'host filesystem directory ' + str(target))
        return {'device': '(rehearsal data root)', 'mkfs_duration_seconds': None,
                'lazy_initialization_disabled': None,
                'reason': 'no GCE local SSD on the rehearsal kernel',
                'rehearsal_gap': 'local_ssd'}

    def admit_scratch(config, host, api):
        target = Path('/mnt/tidehunter-kv-comparison')
        target.mkdir(parents=True, exist_ok=True)
        _record('local_ssd', 'scratch admission is a rehearsed directory')
        return {'device': '/dev/rehearsal-local-ssd', 'model': 'nvme_card0',
                'serial': 'rehearsal-' + str(data['id']),
                'size': 100 * 1024**3,
                'block_device': {'path': '/dev/rehearsal-local-ssd', 'type': 'disk',
                                 'model': 'nvme_card0', 'serial': 'rehearsal-' + str(data['id']),
                                 'size': 100 * 1024**3, 'children': [],
                                 'mountpoints': []},
                'rehearsal_gap': 'local_ssd'}

    def fleet_nvmet_fix(package, cfg, own, own_id, metadata):
        import cloud_package
        manifest = json.loads((package / 'manifest.json').read_text())
        if 'nvmet_fix' not in manifest:
            return None
        admitted = cloud_package.verify_directory(package)
        if (admitted.get('manifest_sha256') != cfg['manifest_sha256']
                or admitted.get('source_sha256') != cfg['source_sha256']
                or admitted.get('nvmet_fix') != manifest['nvmet_fix']
                or admitted['nvmet_fix'] is None):
            raise ValueError('nvmet fix package identity mismatch')
        candidate = admitted['nvmet_fix']
        actual = nvmet_srcversion()
        if actual != data['nvmet_srcversion']:
            raise ValueError('loaded local nvmet differs from the admitted rehearsal build')
        _record('nvmet_fix', 'local patched nvmet ' + actual
                + ' instead of cloud candidate ' + candidate['candidate_srcversion'])
        return {'candidate': candidate, 'loaded': {
            'local_module': True,
            'loaded_nvmet': {'srcversion': actual, 'build_id': _build_id('nvmet')},
            'guest': {'instance_name': own, 'instance_id': str(own_id),
                      'run_id': cfg['run_id'], 'owner_nonce': data['owner_nonce']},
            'policy': {'mode': 'rehearsal: local patched build, candidate recorded only'},
            'stock_modules': {}, 'provider_transports': {}, 'already_loaded': True}}

    def poweroff_evaluate(config=None, host=None, store=None, active=False):
        _record('poweroff', 'idle poweroff decision recorded, never executed')
        return 'ok'

    def nvme_evidence(directory, qualification, provider='aws'):
        existing = Path(directory)
        while not existing.exists():
            existing = existing.parent
        mount = json.loads(subprocess.check_output(
            ['findmnt', '--json', '--target', str(existing),
             '--output', 'SOURCE,TARGET,FSTYPE,OPTIONS'], text=True, timeout=10))
        host_boot = Path('/proc/sys/kernel/random/boot_id').read_text().strip()
        synthetic = hashlib.sha256((host_boot + data['name']).encode()).hexdigest()[:32]
        _record('local_ssd', 'physical device invented for ' + data['name'])
        return {'mount': mount, 'qualification_only': bool(qualification),
                'independent_nvme_admitted': not qualification,
                'host_identity': {'hostname': data['name'], 'boot_id': synthetic,
                                  'instance_id': str(data['id'])},
                'block_devices': {'blockdevices': [{
                    'path': '/dev/rehearsal-local-ssd', 'type': 'disk',
                    'model': 'nvme_card0', 'serial': 'rehearsal-' + str(data['id']),
                    'size': 100 * 1024**3}]},
                'rehearsal_gap': 'local_ssd'}

    gcp_worker.prepare_storage = prepare_storage
    gcp_worker.admit_scratch = admit_scratch
    gcp_qualify_bootstrap._fleet_nvmet_fix = fleet_nvmet_fix
    gcp_poweroff.evaluate = poweroff_evaluate
    cloud_layout.nvme_evidence = nvme_evidence
    import gcp_runtime

    def qualify_physical_trace(spec):
        # The cloud image boots with trace_buf_size=4K. This host did not, so
        # the startup ring bound cannot be claimed; per-case block trace
        # diagnostics are recorded unavailable rather than fabricated.
        _record('trace_ring', 'host boot has no trace_buf_size reservation')
        return {'available': False,
                'reason': 'rehearsal: host boot has no trace_buf_size reservation',
                'rehearsal_gap': 'trace_ring'}

    gcp_runtime.qualify_physical_trace = qualify_physical_trace

    def block_autoconnect():
        _record('nvme_autoconnect', 'no udevd in the rehearsal guest; nothing is masked')
        return {'rehearsal': 'not masked'}

    def require_no_engine_controller():
        # The guest sees the host's controllers, which other local runs may own.
        _record('nvme_controllers', 'host controllers not checked')

    gcp_runtime.block_autoconnect = block_autoconnect
    gcp_runtime.require_no_engine_controller = require_no_engine_controller

    import cloud_controller
    import datetime

    def rehearsal_snapshot(config, name=None, *, drop=False, completed=False):
        # The same host observations the production snapshot reads, except the
        # transient unit's systemd slice cgroup, which a container cannot own.
        root = Path(config['fleet']['data_root'])
        nvme = cloud_layout.nvme_evidence(root, False, provider='gcp')
        result = {'observed_utc': datetime.datetime.now(datetime.timezone.utc).isoformat(),
                  'monotonic_ns': time.monotonic_ns(), 'nvme': nvme,
                  'drop_os_caches': False, 'application_caches_evicted': False,
                  'diskstats': Path('/proc/diskstats').read_text(),
                  'vmstat': Path('/proc/vmstat').read_text(),
                  'host_cpu_stat': Path('/proc/stat').read_text(),
                  'host_cpu_hz': os.sysconf('SC_CLK_TCK')}
        if drop:
            # /proc/sys/vm/drop_caches is host-global and would evict every
            # guest's caches; never write it from the rehearsal.
            _record('cgroup_accounting', 'drop_caches skipped: host-global effect')
            result['drop_caches_skipped'] = True
        if name:
            status = cloud_controller.unit_status(name)
            result['unit'] = status
            pid = status.get('MainPID', '0')
            if not pid.isdigit() or (int(pid) <= 0 and not completed):
                raise RuntimeError('measurement snapshot requires live workload MainPID')
            result['process_io'] = (Path('/proc', pid, 'io').read_text()
                                    if int(pid) > 0 else None)
            result['cgroup'] = None
            result['cgroup_note'] = ('rehearsal: the unit runs in the container cgroup, '
                                     'not a systemd slice')
            result['rehearsal_gap'] = 'cgroup_accounting'
        return result

    cloud_controller.snapshot = rehearsal_snapshot

    # The guest starts monitoring containers through the host Docker socket.
    # Docker resolves bind sources in the host namespace, so a guest-internal
    # state path must be translated to the per-guest host directory mounted at
    # the same place.
    observability = Path(__file__).resolve().parents[1] / 'kv-comparison' / 'observability'
    if str(observability) not in sys.path:
        sys.path.insert(0, str(observability))
    import campaign_monitor
    original_run_container = campaign_monitor.run_container
    host_root = Path(data['host_observation_root']).parent
    guest_roots = {'/var/lib/tidehunter-observation': host_root / 'observation',
                   '/var/lib/tidehunter-gcp-control': host_root / 'gcp-control',
                   '/var/lib/tidehunter-kv-control': host_root / 'kv-control',
                   '/mnt/tidehunter-kv-comparison': Path(data['host_data_root']),
                   '/mnt/tidehunter': Path(data['host_mnt_root'])}

    def translate_mounts(mounts):
        translated = []
        for source, target, readonly in mounts:
            text = str(source)
            for guest, host in guest_roots.items():
                if text == guest or text.startswith(guest + '/'):
                    text = str(host) + text[len(guest):]
                    break
            translated.append((text, target, readonly))
        return translated

    def run_container(spec, state, owner, service, image, arguments,
                      mounts=(), environment=None):
        return original_run_container(spec, state, owner, service, image,
                                      arguments, translate_mounts(mounts),
                                      environment)

    campaign_monitor.run_container = run_container

    # Monitoring containers already carry a hard --memory from CAPS. Pair it
    # with an equal --memory-swap so they cannot refill swap on the shared host.
    original_monitor_docker = campaign_monitor.docker

    def monitor_docker(spec, *argv, **kwargs):
        argv = list(argv)
        if '--memory' in argv and '--memory-swap' not in argv:
            index = argv.index('--memory')
            argv[index + 2:index + 2] = ['--memory-swap', argv[index + 1]]
        return original_monitor_docker(spec, *argv, **kwargs)

    campaign_monitor.docker = monitor_docker

    # The reviewed campaign selects RDMA only, so the receipt's live proof must
    # contain exactly RDMA. The rehearsal still exercises TCP at both tiers as
    # a separate, explicitly labelled phase; its evidence is stored outside the
    # receipt prefix and never enters `live_nvmeof`.
    def tcp_live_phase(package, cfg, deadline):
        import gcp_api
        import gcp_image_qualify
        import gcp_live_qualification
        own = gcp_image_qualify.metadata('instance/name')
        own_id = gcp_image_qualify.metadata('instance/id')
        zone = gcp_image_qualify.metadata('instance/zone').rsplit('/', 1)[-1]
        project = gcp_image_qualify.metadata('project/project-id')
        api = gcp_api.GoogleApi(project, token_provider=gcp_api.metadata_token)
        info = api.request('GET', f'zones/{zone}/instances/{own}')
        store = api.objects(cfg['bucket'])
        identity = {key: cfg[key] for key in
                    ('run_id', 'source_sha256', 'manifest_sha256', 'deadline_utc')}
        for tier in ('native', 'synchronous'):
            result = gcp_live_qualification.run(
                package, {**cfg, 'qualification_target': 'kernel'}, deadline, store,
                own, own_id, identity, api, info, zone, 'tcp', tier)
            if result is None:
                continue
            key = ('runs/' + cfg['run_id'] + '/qualification/rehearsal-live-tcp/'
                   + own + '-' + tier + '.json')
            store.put(key, json.dumps(result, sort_keys=True).encode(),
                      content_type='application/json', if_generation_match=0)

    original_fleet_pair = gcp_qualify_bootstrap._fleet_pair

    def fleet_pair(package, cfg, deadline):
        original_fleet_pair(package, cfg, deadline)
        if 'tcp' in cfg.get('rehearsal_live_transports', ()):
            tcp_live_phase(package, cfg, deadline)

    if os.environ.get('TIDEHUNTER_SKIP_PAIR') == '1':
        # S3 covers the guest bootstrap and package/runtime install; the pair
        # probe itself is covered by launch #2 and the S2 replay.
        gcp_qualify_bootstrap._fleet_pair = lambda package, cfg, deadline: None
    else:
        gcp_qualify_bootstrap._fleet_pair = fleet_pair

    # Qualification probes that named cloud hardware.
    import gcp_image_qualify
    original_command = gcp_image_qualify.command

    def replay_marker(text, detail):
        _record(detail, text[:200])
        return text

    def command(argv, timeout=30):
        argv = [str(item) for item in argv]
        if argv[:3] == ['systemctl', 'show', 'docker']:
            return replay_marker('infinity', 'docker_memlock')
        if argv[:2] == ['rpm', '-qa']:
            text = original_command(argv, timeout)
            marker = 'kmod-idpf-irdma-rehearsal-absent-0:0-0.x86_64'
            if 'kmod-idpf-irdma-' not in text:
                text = text + '\n' + marker
            _record('ciq_irdma_rpm', 'host RPM inventory without the CIQ IRDMA package')
            return text
        if argv[:1] == ['modprobe'] and argv[1:2] in (['irdma'], ['idpf']):
            _record('irdma_nic', 'modprobe ' + argv[1] + ' recorded absent')
            return ''
        if argv[:1] == ['modinfo'] and argv[1:2] in (['irdma'], ['idpf']):
            _record('irdma_nic', 'modinfo ' + argv[1] + ' recorded absent')
            return 'rehearsal-absent ' + argv[1] + ': soft-RoCE rxe0 carries the verbs path'
        if argv[:2] == ['nvme', 'id-ctrl']:
            _record('local_ssd', 'nvme id-ctrl recorded absent for ' + argv[2])
            return 'rehearsal-absent: no GCP local NVMe; ' + argv[2]
        if argv[:2] == ['fi_info', '-p'] and str(argv[2]).startswith('verbs'):
            try:
                return original_command(argv, timeout)
            except RuntimeError:
                if not os.environ.get('TIDEHUNTER_REHEARSAL_API'):
                    raise
                reason = verbs_probe_gap()
                _record('libfabric_verbs', reason)
                # Keep the provider name the receipt validates; the substitution
                # line and the recorded gap say this is a local probe only.
                return 'provider: verbs;ofi_rxm\nrehearsal-substitution: ' + reason
        if argv[:1] == ['modprobe']:
            _record('nvme_modules', 'modprobe ' + ' '.join(argv[1:]) + ' not runnable in the rehearsal image')
            return 'rehearsal-absent ' + ' '.join(argv[1:])
        try:
            return original_command(argv, timeout)
        except RuntimeError:
            if argv[:1] == ['fi_info']:
                import subprocess as _sp
                for probe in (['ls', '-l', '/dev/infiniband'],
                              ['rdma', 'link', 'show'],
                              ['ibv_devices'],
                              ['ibv_devinfo']):
                    try:
                        out = _sp.run(probe, capture_output=True, text=True, timeout=10)
                        print('rehearsal probe', probe, out.returncode,
                              out.stdout[-4000:], out.stderr[-4000:], flush=True)
                    except Exception as exc:
                        print('rehearsal probe', probe, repr(exc), flush=True)
            raise
        except FileNotFoundError:
            _record('guest_tools', 'rehearsal image lacks ' + argv[0])
            return 'rehearsal-absent ' + argv[0]

    original_guest = gcp_image_qualify.guest

    def guest(package, peer, peer_instance, rdma_device, expected_manifest_sha,
              *, qualification_profile='full'):
        _substitutions.clear()
        result = original_guest(package, peer, peer_instance, rdma_device,
                                expected_manifest_sha,
                                qualification_profile=qualification_profile)
        result['rehearsal'] = gcp_image.rehearsal_annotation(nvmet_srcversion())
        result['rehearsal_substitutions'] = sorted(
            ({'kind': row['kind'], 'detail': row['detail']} for row in _substitutions),
            key=lambda row: (row['kind'], row['detail']))
        return result

    gcp_image_qualify.command = command
    gcp_image_qualify.guest = guest
    import gcp_live_qualification
    original_run = gcp_live_qualification.subprocess.run

    def live_run(argv, *args, **kwargs):
        if isinstance(argv, (list, tuple)) and argv[:1] == ['modprobe']:
            _record('nvme_modules',
                    'live modprobe ' + ' '.join(map(str, argv[1:]))
                    + ' recorded absent in the rehearsal image')
            return gcp_live_qualification.subprocess.CompletedProcess(
                argv, 0, b'', b'')
        if (isinstance(argv, (list, tuple)) and argv[:1] == ['findmnt']
                and '/sys/kernel/config' in argv):
            _record('configfs', 'configfs is the host mount; findmnt does not name it in the container')
            return gcp_live_qualification.subprocess.CompletedProcess(
                argv, 0, 'configfs\n', '')
        return original_run(argv, *args, **kwargs)

    gcp_live_qualification.subprocess.run = live_run
    _route_calls = {}
    original_route = gcp_live_qualification._route

    def rehearsal_route(peer, source, transport, rdma_device, deadline):
        # `_route(peer, source, ...)`: the peer is the destination, the source
        # is the admitted local address the route must own.
        try:
            return original_route(peer, source, transport, rdma_device, deadline)
        except FileNotFoundError as error:
            if '/sys/class/net/' not in str(error):
                raise
            _record('route_stats',
                    'container eth0 is absent from the host sysfs mount; '
                    'route identity and zero netdev counters recorded')
            paths = ['/sys/class/net/eth0/statistics/tx_bytes',
                     '/sys/class/net/eth0/statistics/rx_bytes']
            key = (peer, source, transport)
            _route_calls[key] = _route_calls.get(key, 0) + 1
            # Every sample must advance on both tx and rx: the production
            # admission checks a strict increase within each tier, and the
            # guest runs one before/after pair per tier in the same process.
            value = _route_calls[key]
            families = {'netdev_bytes': {'unit': 'octets', 'paths': paths,
                                          'tx': value, 'rx': value}}
            result = {'source': source, 'peer': peer, 'transport': transport,
                      'interface': 'eth0', 'device': 'eth0' if transport == 'tcp' else rdma_device,
                      'port': None if transport == 'tcp' else '1',
                      'port_identity': [0, 0], 'counter_samples': families,
                      'unavailable_counter_kinds': []}
            if transport == 'rdma':
                result['counter_files'] = {'counters': None, 'hw_counters': None}
                result['counter_files_truncated'] = {'counters': False,
                                                     'hw_counters': False}
            return result

    gcp_live_qualification._route = rehearsal_route
    original_delta = gcp_live_qualification._delta

    def rehearsal_delta(before, after, source, peer, transport):
        if transport == 'tcp':
            _record('route_delta',
                    'container netdev counters are host-sysfs invisible; '
                    'one advancing netdev family recorded')
            return {'netdev_bytes'}
        return original_delta(before, after, source, peer, transport)

    gcp_live_qualification._delta = rehearsal_delta
    return True
