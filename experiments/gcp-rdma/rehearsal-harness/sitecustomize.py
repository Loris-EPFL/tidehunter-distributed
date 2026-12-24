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
        and Path(sys.argv[0]).name not in ('systemd-run', 'systemctl', 'journalctl')):
    # A raised exception here is logged and swallowed by CPython's site
    # machinery, so the guard terminates the process instead: a guest process
    # that cannot bind the rehearsed adapters must never run an API call.
    try:
        import ipaddress
        import socket
        import urllib.parse
        import urllib.request

        import rehearse_launch_site
        rehearse_launch_site.install()
        import gcp_api
        if not callable(getattr(gcp_api, 'rehearsal_api', None)):
            raise RuntimeError('rehearsal patches bound to a non-rehearsal gcp_api')
        if gcp_api.rehearsal_api() is None or gcp_api.rehearsal_endpoint() is None:
            raise RuntimeError('rehearsal API or store endpoint is not set')
        import resource_accounting  # noqa: F401  (imported by the patch above)
        import campaign_monitor
        import cloud_controller
    except BaseException:
        import traceback
        traceback.print_exc()
        os._exit(97)

    # Real egress block: no Python process may reach a public host in this
    # rehearsal. Loopback, private addresses and the fake metadata name are the
    # only permitted targets; the store and control plane are both loopback.
    _original_open = urllib.request.OpenerDirector.open

    def _guarded_open(self, fullurl, data=None,
                      timeout=socket._GLOBAL_DEFAULT_TIMEOUT):
        url = (fullurl.full_url if isinstance(fullurl, urllib.request.Request)
               else str(fullurl))
        parsed = urllib.parse.urlsplit(url)
        host = parsed.hostname or ''
        allowed = False
        if parsed.scheme == 'http':
            if host in ('localhost', 'metadata.google.internal'):
                allowed = True
            else:
                try:
                    address = ipaddress.ip_address(host)
                except ValueError:
                    allowed = False
                else:
                    allowed = address.is_loopback or address.is_private
        if not allowed:
            raise PermissionError('rehearsal egress blocked: ' + url)
        return _original_open(self, fullurl, data=data, timeout=timeout)

    urllib.request.OpenerDirector.open = _guarded_open

    # The admitted fleet addresses are the fake GCE identity, not addresses on
    # this machine. Rewrite the one monitoring spec at its source so every
    # consumer (start/stop/collector/export) shares the same loopback identity.
    import hashlib
    import json
    import secrets
    import shutil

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
        end = time.monotonic() + 240
        while True:
            try:
                return original_wait_http(spec, service, path, *arguments, **keywords)
            except Exception:
                if time.monotonic() >= end:
                    raise
                time.sleep(1)

    campaign_monitor.wait_http = wait_http

    # A fresh Grafana database runs 700+ migrations and registers 51 plugins
    # on a shared, loaded host; the reviewed 120 s collector window is not
    # enough. Keep the same probes, with a rehearsal-only 300 s scope.
    original_start_collector = campaign_monitor.start_collector

    def _collector_probe(spec):
        import subprocess
        result = {}
        for name, port in (('benchmark', spec['ports']['benchmark']),
                           ('prometheus', spec['ports']['prometheus']),
                           ('grafana', spec['ports']['grafana'])):
            try:
                connection = socket.create_connection(('127.0.0.1', port), timeout=2)
                connection.close()
                result[name] = 'connect'
            except Exception as error:
                result[name] = type(error).__name__ + ': ' + str(error)
        try:
            result['addresses'] = subprocess.run(
                ['ip', '-o', 'addr'], capture_output=True, text=True, timeout=10).stdout
            result['routes'] = subprocess.run(
                ['ip', 'route'], capture_output=True, text=True, timeout=10).stdout
        except Exception as error:
            result['netns_error'] = repr(error)
        try:
            state, _ = campaign_monitor.state_for(spec)
            (state / 'collector-probe.json').write_text(
                json.dumps(result, indent=2, sort_keys=True))
        except Exception as error:
            print('rehearsal probe failed: ' + repr(error), file=sys.stderr, flush=True)

    def start_collector(spec, *, timeout_seconds=150):
        try:
            return original_start_collector(
                spec, timeout_seconds=max(300, int(timeout_seconds)))
        except BaseException:
            try:
                _collector_probe(spec)
            except BaseException:
                pass
            raise

    campaign_monitor.start_collector = start_collector

    # Keep the container logs the startup guard would otherwise destroy with
    # the container, so a failed readiness probe is diagnosable.
    original_stop_services = campaign_monitor.stop_services

    def stop_services(spec, names):
        try:
            state, _ = campaign_monitor.state_for(spec)
        except Exception:
            state = None
        if state is not None:
            for name in names:
                try:
                    logs = campaign_monitor.docker(spec, 'logs', name)
                except Exception as error:
                    logs = 'docker logs failed: ' + repr(error)
                try:
                    (state / ('logs-' + name + '.txt')).write_text(
                        str(logs)[-200000:])
                except OSError:
                    pass
        return original_stop_services(spec, names)

    campaign_monitor.stop_services = stop_services

    # No per-unit systemd slice exists in a container. The declared
    # cgroup_accounting gap is replaced by the same interval computed from the
    # unit's own /proc counters: CPU ticks, peak RSS and read/write bytes.
    import resource_accounting

    original_capture = resource_accounting.capture

    def _unit_record(cgroup):
        if not cgroup.startswith('/system.slice/'):
            return None
        name = cgroup.rsplit('/', 1)[-1]
        key = name[:-8] if name.endswith('.service') else name
        state = Path(os.environ.get(
            'TIDEHUNTER_REHEARSAL_UNITS', '/run/tidehunter-rehearsal-units'))
        try:
            return json.loads((state / (key + '.json')).read_text())
        except (OSError, ValueError):
            return None

    def capture(host_index, boot_id, processes, *,
                cgroup_root=Path('/sys/fs/cgroup'), clock=time.monotonic_ns):
        rows = []
        hz = os.sysconf('SC_CLK_TCK')
        for process in processes:
            cgroup = process.get('cgroup') or ''
            record = _unit_record(cgroup)
            pid = None
            if cgroup.startswith('/system.slice/'):
                status = cloud_controller.unit_status(cgroup.rsplit('/', 1)[-1])
                value = status.get('MainPID', '0')
                if value.isdigit() and int(value) > 0:
                    pid = int(value)
            if pid is None and record is not None:
                pid = record.get('pid')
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
                           memory_peak_bytes=int(status['VmHWM'].split()[0]) * 1024,
                           io_devices={'proc': {'rbytes': int(io['read_bytes']),
                                                'wbytes': int(io['write_bytes'])}})
            except (OSError, ValueError, KeyError, IndexError):
                sample = (record or {}).get('sampled')
                if sample is None:
                    row['reason'] = 'owned process exited without a sampled counter'
                else:
                    row.update(available=True, core_available=True, inode=pid,
                               monotonic_ns=sample['monotonic_ns'],
                               cpu={'usage_usec': sample['usage_usec']},
                               memory_peak_bytes=sample['vmhwm_kb'] * 1024,
                               io_devices={'proc': {
                                   'rbytes': sample['read_bytes'],
                                   'wbytes': sample['write_bytes']}})
            rows.append(row)
        return {'schema_version': 1, 'host_index': host_index,
                'boot_id': boot_id, 'processes': rows}

    resource_accounting.capture = capture

    # Disk rule: the controller already removes each owned database after
    # confirmed quiescence. Before a cell, require free - estimate >= 100.5 GB;
    # wait up to 20 min for space, then stop.
    disk_floor = 100_500_000_000

    def estimated_cell_bytes(job):
        if job.get('profile') == 'cold-os-large' or job.get('cohort') == 'cold_os_cache':
            return 9_000_000_000
        try:
            return int(job.get('keys', 0) * job.get('value_size', 0) * 1.2)
        except (TypeError, ValueError):
            return 0

    # The controller already removes its owned case database after confirmed
    # client quiescence and deliberately retains it when shutdown is
    # unconfirmed. Only the before-cell space guard belongs to the rehearsal.

    original_run_case = cloud_controller.Controller.run_case

    def run_case(self, job):
        estimate = estimated_cell_bytes(job)
        deadline = time.monotonic() + 1200
        while True:
            free = shutil.disk_usage(self.root).free
            if free - estimate >= disk_floor:
                break
            if time.monotonic() >= deadline:
                raise RuntimeError(
                    'rehearsal disk guard: %d bytes free, %d estimated for %s, '
                    'floor %d; waited 20 min'
                    % (free, estimate, job.get('case_id'), disk_floor))
            print('rehearsal disk guard: waiting for space (free %d, estimate %d)'
                  % (free, estimate), file=sys.stderr, flush=True)
            time.sleep(60)
        return original_run_case(self, job)

    cloud_controller.Controller.run_case = run_case
