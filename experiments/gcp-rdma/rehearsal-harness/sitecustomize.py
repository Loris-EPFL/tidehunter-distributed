"""Load the rehearsal cloud-boundary patches in every guest Python process."""
import os
import sys
import time
from pathlib import Path

SOURCE = Path(os.environ.get(
    'TIDEHUNTER_REHEARSAL_SOURCE',
    str(Path('/rehearsal/src/experiments/gcp-rdma'))))
if not SOURCE.is_dir():
    SOURCE = Path(__file__).resolve().parents[1]
if SOURCE.is_dir() and str(SOURCE) not in sys.path:
    sys.path.insert(0, str(SOURCE))

if (os.environ.get('TIDEHUNTER_REHEARSAL') == '1'
        and Path(sys.argv[0]).name not in ('systemd-run', 'systemctl')):
    import rehearse_launch_site
    rehearse_launch_site.install()
    # Fail closed: every API call this process can make must go through the
    # rehearsed adapter. A sealed copy from before the rehearsal seam has no
    # `rehearsal_api`, so binding to one aborts before any request.
    import gcp_api
    if not callable(getattr(gcp_api, 'rehearsal_api', None)):
        raise RuntimeError('rehearsal patches bound to a non-rehearsal gcp_api')
    if gcp_api.rehearsal_api() is None or gcp_api.rehearsal_endpoint() is None:
        raise RuntimeError('rehearsal API or store endpoint is not set')
    # The admitted fleet addresses are the fake GCE identity, not addresses on
    # this machine. Rewrite the one monitoring spec at its source so every
    # consumer (start/stop/collector/export) shares the same loopback identity.
    import hashlib
    import json
    import secrets

    import campaign_monitor
    import cloud_controller

    original_monitoring_spec = cloud_controller.monitoring_spec

    def monitoring_spec(config, results_root):
        spec = original_monitoring_spec(config, results_root)
        spec['hosts'] = [
            dict(host, address=('127.0.0.1' if host['index'] == -1
                                else '127.0.0.%d' % (host['index'] + 2)))
            for host in spec['hosts']]
        spec['allow_loopback_hosts'] = True
        return spec

    cloud_controller.monitoring_spec = monitoring_spec

    # The container root is an overlay, so the observer state's device differs
    # from `/` even though it is a root-volume substitute, not the benchmark
    # data mount. Create the exact owned state the original would create and
    # let it validate ownership from there.
    original_state_for = campaign_monitor.state_for

    def state_for(spec, create=False):
        try:
            return original_state_for(spec, create)
        except ValueError as error:
            if not create or 'root filesystem' not in str(error):
                raise
            state = Path(spec['state_dir'])
            state.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
            state.mkdir(mode=0o700, exist_ok=True)
            state.chmod(0o700)
            identity = hashlib.sha256(
                json.dumps(spec, sort_keys=True).encode()).hexdigest()
            campaign_monitor.atomic_json(
                state / 'owner.json',
                {'run_id': spec['run_id'], 'identity': identity,
                 'token': secrets.token_hex(16)})
            campaign_monitor.atomic_json(state / 'spec.json', spec)
            return original_state_for(spec, False)

    campaign_monitor.state_for = state_for

    # A shared host under concurrent rehearsals is slower to initialize the
    # UI than the reviewed 30 s window. Retry the same readiness probe, bounded
    # inside the collector's 150 s startup guard, instead of shortening it.
    original_wait_http = campaign_monitor.wait_http

    def wait_http(spec, service, path, *arguments, **keywords):
        end = time.monotonic() + 100
        while True:
            try:
                return original_wait_http(spec, service, path, *arguments, **keywords)
            except Exception:
                if time.monotonic() >= end:
                    raise
                time.sleep(1)

    campaign_monitor.wait_http = wait_http

    # No per-unit systemd slice exists in a container. The declared
    # cgroup_accounting gap is replaced by the same interval computed from the
    # unit's own /proc counters: CPU ticks, peak RSS and read/write bytes.
    import resource_accounting

    original_capture = resource_accounting.capture

    def capture(host_index, boot_id, processes, *,
                cgroup_root=Path('/sys/fs/cgroup'), clock=time.monotonic_ns):
        rows = []
        hz = os.sysconf('SC_CLK_TCK')
        for process in processes:
            cgroup = process.get('cgroup') or ''
            pid = None
            if cgroup.startswith('/system.slice/'):
                status = cloud_controller.unit_status(cgroup.rsplit('/', 1)[-1])
                value = status.get('MainPID', '0')
                if value.isdigit() and int(value) > 0:
                    pid = int(value)
            if pid is None:
                rows.extend(original_capture(
                    host_index, boot_id, [process],
                    cgroup_root=cgroup_root, clock=clock)['processes'])
                continue
            row = {'process_role': process['role'], 'cgroup': '/proc/%d' % pid,
                   'available': False}
            try:
                stat = Path('/proc/%d/stat' % pid).read_text().split()
                ticks = int(stat[13]) + int(stat[14])
                io = dict(line.split(': ', 1) for line in
                          Path('/proc/%d/io' % pid).read_text().splitlines())
                status = dict(line.split(':', 1) for line in
                              Path('/proc/%d/status' % pid).read_text().splitlines()
                              if ':' in line)
                row.update(available=True, core_available=True, inode=pid,
                           monotonic_ns=clock(),
                           cpu={'usage_usec': int(ticks * 1000000 / hz)},
                           memory_peak_bytes=int(status['VmHWM'].strip()) * 1024,
                           io_devices={'proc': {'rbytes': int(io['read_bytes']),
                                                'wbytes': int(io['write_bytes'])}})
            except (OSError, ValueError, KeyError, IndexError) as error:
                row['reason'] = type(error).__name__ + ': ' + str(error)
            rows.append(row)
        return {'schema_version': 1, 'host_index': host_index,
                'boot_id': boot_id, 'processes': rows}

    resource_accounting.capture = capture
