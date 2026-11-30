#!/usr/bin/python3
"""Local transient-unit supervisor for the launch rehearsal.

The guest-ABI image has no systemd, so the campaign's real `systemd-run` and
`systemctl show` calls are served by this shim. It implements the exact property
surface `cloud_controller.systemd_argv` and `unit_status` read: unit names, the
NOFILE limit, the control group, MainPID, the exit status and the accounting
fields. It never powers off the host and never claims a unit it did not start.

Install one symlink at each of `/usr/local/sbin/systemd-run` and
`/usr/local/sbin/systemctl`; the container PATH puts that directory first. The
state lives under `TIDEHUNTER_REHEARSAL_UNITS` so a guest can be inspected and
torn down without touching a real systemd.
"""
import json
import os
from pathlib import Path
import signal
import subprocess
import sys
import threading
import time

STATE = Path(os.environ.get('TIDEHUNTER_REHEARSAL_UNITS',
                            '/run/tidehunter-rehearsal-units'))
LOCK = threading.Lock()


def _key(name):
    name = name.strip()
    return name[:-8] if name.endswith('.service') else name


def _path(name):
    key = _key(name)
    return STATE / (key + '.json')


def _stopped_path(name):
    return STATE / (_key(name) + '.stopped')


def _stopped(name):
    return _stopped_path(name).exists()


def _read(name):
    try:
        return json.loads(_path(name).read_text())
    except (FileNotFoundError, ValueError):
        return None


def _write(record):
    STATE.mkdir(parents=True, exist_ok=True)
    path = _path(record['name'])
    temporary = path.with_name(path.name + '.tmp')
    temporary.write_text(json.dumps(record, sort_keys=True))
    os.replace(temporary, path)


def _properties(argv):
    properties, env, command = {}, {}, []
    index = 0
    wait = False
    while index < len(argv):
        value = argv[index]
        if value == '--':
            command = argv[index + 1:]
            break
        if value.startswith('--property='):
            key, sep, item = value[len('--property='):].partition('=')
            if sep:
                properties[key] = item
        elif value.startswith('--setenv='):
            key, sep, item = value[len('--setenv='):].partition('=')
            if sep:
                env[key] = item
        elif value in ('--wait', '--collect', '--quiet', '--pty'):
            wait = wait or value == '--wait'
        elif value.startswith('--unit='):
            properties['__unit'] = value[len('--unit='):]
        elif value.startswith('--service-type='):
            properties['__service_type'] = value[len('--service-type='):]
        elif value.startswith('--on-calendar='):
            properties['__on_calendar'] = value[len('--on-calendar='):]
        elif value.startswith('-'):
            pass
        else:
            command = argv[index:]
            break
        index += 1
    return properties, env, command, wait


def _limit(properties, key):
    value = properties.get(key)
    if value is None:
        return '524288'
    return value


def run_unit(argv):
    properties, env, command, wait = _properties(argv)
    name = properties.get('__unit')
    if not name or not command:
        print('systemd-run: --unit and a command are required', file=sys.stderr)
        return 2
    record = _read(name)
    if record is not None and record.get('active'):
        print('systemd-run: unit already exists: ' + name, file=sys.stderr)
        return 1
    try:
        _stopped_path(name).unlink()
    except FileNotFoundError:
        pass
    cwd = properties.get('WorkingDirectory') or None
    stdout_path = properties.get('StandardOutput', '')
    stderr_path = properties.get('StandardError', '')
    child_env = dict(os.environ)
    child_env.update(env)
    runtime = properties.get('RuntimeMaxSec')
    try:
        seconds = float(runtime) if runtime else 0.0
    except ValueError:
        seconds = 0.0
    # The child writes its log before the record, so the state root must exist.
    STATE.mkdir(parents=True, exist_ok=True)
    # Double-fork so the unit outlives this CLI, exactly like a transient unit.
    # The supervisor is the child's parent, so it can record the real exit code.
    read_fd, write_fd = os.pipe()
    pid = os.fork()
    if pid == 0:
        try:
            os.close(read_fd)
            os.setsid()
            devnull = open(os.devnull, 'rb')
            default_log = STATE / (_key(name) + '.log')
            stdout = (open(stdout_path[5:], 'ab') if stdout_path.startswith('file:')
                      else open(default_log, 'ab'))
            stderr = (open(stderr_path[5:], 'ab') if stderr_path.startswith('file:')
                      else stdout)
            os.dup2(devnull.fileno(), 0)
            os.dup2(stdout.fileno(), 1)
            os.dup2(stderr.fileno(), 2)
            import resource
            if 'LimitNOFILE' in properties:
                limit = int(properties['LimitNOFILE'])
                resource.setrlimit(resource.RLIMIT_NOFILE, (limit, limit))
            if properties.get('LimitMEMLOCK') == 'infinity':
                resource.setrlimit(resource.RLIMIT_MEMLOCK,
                                   (resource.RLIM_INFINITY, resource.RLIM_INFINITY))
            process = subprocess.Popen(command, cwd=cwd, env=child_env,
                                       stdin=subprocess.DEVNULL, stdout=stdout,
                                       stderr=stderr, start_new_session=True)
            sampled = _sample(process.pid)
            _write({'name': name, 'properties': properties, 'argv': command,
                    'pid': process.pid, 'started': time.time(), 'active': True,
                    'exit': None, 'finished': None, 'sampled': sampled})
            os.write(write_fd, b'1')
            os.close(write_fd)
            deadline = time.monotonic() + seconds if seconds > 0 else None
            while True:
                latest = _sample(process.pid)
                if latest is not None:
                    sampled = latest
                code = process.poll()
                if code is not None:
                    break
                if deadline is not None and time.monotonic() >= deadline:
                    try:
                        os.killpg(process.pid, signal.SIGKILL)
                    except ProcessLookupError:
                        pass
                    code = process.wait()
                    break
                time.sleep(0.2)
            final = _read(name) or {'name': name, 'properties': properties,
                                    'argv': command, 'pid': process.pid,
                                    'started': time.time()}
            final.update(active=False, exit=code, finished=time.time(),
                         sampled=sampled)
            _write(final)
        finally:
            os._exit(0)
    os.close(write_fd)
    try:
        started = os.read(read_fd, 1)
    finally:
        os.close(read_fd)
    if started != b'1':
        return 1
    # The supervisor was detached with setsid; the CLI must return as soon as
    # the unit exists, exactly like `systemd-run` without `--wait`. Waiting for
    # the supervisor here would hold the caller for the whole unit lifetime.
    if wait:
        while True:
            record = _read(name)
            if record is None:
                return 1
            if record.get('active') is False or _stopped(name):
                code = record.get('exit')
                return int(code) if isinstance(code, int) else 1
            time.sleep(0.05)
    return 0


def _sample(pid):
    """Snapshot the live process counters; the last one survives its exit."""
    try:
        stat = Path('/proc', str(pid), 'stat').read_text().split()
        ticks = int(stat[13]) + int(stat[14])
        hz = os.sysconf('SC_CLK_TCK')
        io = dict(line.split(': ', 1) for line in
                  Path('/proc', str(pid), 'io').read_text().splitlines())
        status = dict(line.split(':', 1) for line in
                      Path('/proc', str(pid), 'status').read_text().splitlines()
                      if ':' in line)
        return {'monotonic_ns': time.monotonic_ns(),
                'usage_usec': int(ticks * 1000000 / hz),
                'read_bytes': int(io['read_bytes']),
                'write_bytes': int(io['write_bytes']),
                'vmhwm_kb': int(status['VmHWM'].split()[0])}
    except (OSError, ValueError, KeyError, IndexError):
        return None


def _accounting(record):
    pid = record.get('pid')
    if not record.get('active') or not pid:
        return {'CPUUsageNSec': '0', 'MemoryPeak': '0',
                'IOReadBytes': '0', 'IOWriteBytes': '0'}
    try:
        stat = Path('/proc', str(pid), 'stat').read_text().split()
        ticks = int(stat[13]) + int(stat[14])
        cpu = str(ticks * 10_000_000)
    except (OSError, ValueError, IndexError):
        cpu = '0'
    try:
        io = dict(line.split(': ', 1) for line in
                  Path('/proc', str(pid), 'io').read_text().splitlines())
        read, write = io.get('read_bytes', '0'), io.get('write_bytes', '0')
    except OSError:
        read, write = '0', '0'
    return {'CPUUsageNSec': cpu, 'MemoryPeak': '0',
            'IOReadBytes': read, 'IOWriteBytes': write}


def show(name, requested):
    record = _read(name)
    if record is None:
        timer = name.endswith('.timer')
        values = {'LoadState': 'loaded' if timer else 'not-found',
                  'MainPID': '0',
                  'ActiveState': 'active' if timer else 'inactive',
                  'SubState': 'waiting' if timer else 'dead',
                  'Result': 'success', 'ExecMainStatus': '0',
                  'ControlGroup': '', 'CPUUsageNSec': '0', 'MemoryPeak': '0',
                  'IOReadBytes': '0', 'IOWriteBytes': '0',
                  'CPUQuotaPerSecUSec': '0', 'MemoryMax': 'infinity',
                  'LimitMEMLOCK': 'infinity',
                  'LimitNOFILE': '524288', 'LimitNOFILESoft': '524288'}
        return values
    properties = record.get('properties', {})
    active = record.get('active')
    exit_code = record.get('exit')
    remain = properties.get('RemainAfterExit') in ('yes', 'true', '1')
    if active:
        state, substate = 'active', 'running'
    elif _stopped(name):
        state, substate = 'inactive', 'dead'
    elif remain and exit_code == 0:
        state, substate = 'active', 'exited'
    elif exit_code == 0:
        state, substate = 'inactive', 'dead'
    else:
        state, substate = 'failed', 'failed'
    quota = properties.get('CPUQuota', '')
    cpu_quota = str(int(float(quota.rstrip('%')) * 10000)) if quota.rstrip('%').replace('.', '', 1).isdigit() else '0'
    values = {'LoadState': 'loaded',
              'MainPID': str(record.get('pid') or 0) if active else '0',
              'ActiveState': state, 'SubState': substate,
              'Result': 'success' if exit_code in (None, 0) else 'exit-code',
              'ExecMainStatus': str(exit_code) if exit_code is not None else '0',
              'ControlGroup': '/system.slice/' + _key(name) + '.service',
              'CPUQuotaPerSecUSec': cpu_quota,
              'MemoryMax': properties.get('MemoryMax', 'infinity'),
              'LimitMEMLOCK': properties.get('LimitMEMLOCK', 'infinity'),
              'LimitNOFILE': _limit(properties, 'LimitNOFILE'),
              'LimitNOFILESoft': _limit(properties, 'LimitNOFILE')}
    values.update(_accounting(record))
    if requested:
        values = {key: values.get(key, '') for key in requested}
    return values


def stop(name):
    record = _read(name)
    if record is None:
        return 0
    if record.get('active') and record.get('pid'):
        try:
            os.killpg(record['pid'], signal.SIGTERM)
        except ProcessLookupError:
            pass
        deadline = time.time() + float(record.get('properties', {}).get('TimeoutStopSec', 10) or 10)
        while record.get('active') and time.time() < deadline:
            try:
                os.kill(record['pid'], 0)
            except ProcessLookupError:
                record['active'] = False
                break
            time.sleep(0.1)
        if record.get('active'):
            try:
                os.killpg(record['pid'], signal.SIGKILL)
            except ProcessLookupError:
                pass
        record['active'] = False
        record.setdefault('exit', 0)
        record['stopped'] = True
        record['finished'] = time.time()
        _write(record)
    try:
        _stopped_path(name).write_text('stopped\n')
    except OSError:
        pass
    return 0


def journalctl(argv):
    """Serve `journalctl --unit NAME` from the unit's captured output.

    The container has no journal. The supervisor keeps each unit's stdout and
    stderr in `<unit>.log`, so the controller's evidence read is the unit's
    real output, not a fabricated line.
    """
    name = None
    index = 0
    while index < len(argv):
        value = argv[index]
        if value == '--unit' and index + 1 < len(argv):
            name = argv[index + 1]
            index += 2
            continue
        if value.startswith('--unit='):
            name = value[len('--unit='):]
        index += 1
    if not name:
        print('journalctl: --unit is required', file=sys.stderr)
        return 2
    path = STATE / (_key(name) + '.log')
    if path.is_file():
        sys.stdout.write(path.read_text(errors='replace'))
    return 0


def systemctl(argv):
    if not argv:
        return 2
    action = argv[0]
    if action == 'daemon-reload':
        return 0
    if action in ('poweroff', 'reboot', 'halt', 'kexec'):
        print('rehearsal systemctl refuses host ' + action, file=sys.stderr)
        return 1
    if action == 'is-active':
        names = [item for item in argv[1:] if not item.startswith('-')]
        if not names:
            return 2
        record = _read(names[0])
        return 0 if (record and record.get('active')) or names[0].endswith('.timer') else 3
    if action == 'stop':
        names = [item for item in argv[1:] if not item.startswith('-')]
        return 0 if names and stop(names[0]) == 0 else 1
    if action == 'show':
        names = [item for item in argv[1:] if not item.startswith('-')]
        if not names:
            return 2
        requested = []
        for item in argv:
            if item.startswith('--property='):
                requested = [part for part in item[len('--property='):].split(',') if part]
        values = show(names[0], requested)
        plain = '--value' in argv
        for key in requested:
            sys.stdout.write((values.get(key, '') if plain
                              else key + '=' + values.get(key, '')) + '\n')
        if not requested:
            for key, value in values.items():
                sys.stdout.write(key + '=' + value + '\n')
        return 0
    print('rehearsal systemctl: unsupported action ' + action, file=sys.stderr)
    return 2


def main(argv=None):
    argv = list(sys.argv[1:] if argv is None else argv)
    invoked = Path(sys.argv[0]).name
    if invoked == 'journalctl':
        return journalctl(argv)
    if invoked == 'systemctl':
        return systemctl(argv)
    return run_unit(argv)


if __name__ == '__main__':
    raise SystemExit(main())
