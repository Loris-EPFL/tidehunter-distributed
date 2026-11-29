#!/usr/bin/env python3
"""Kernel proof: C1 adoption crash consistency on a real nvmet-tcp target.

The proof runs the real `kv-research --experimental-storage-node` owner and a
coordinator child (`--experimental-adoption-crash-child`, `test-utils` build).
The owner pauses at the validated-before-publish rendezvous of one coalesced
adoption round (`TIDEHUNTER_TEST_ADOPTION_PAUSE`), and the driver SIGKILLs it
there. The coordinator child is killed with it.

After the crash the owner is restarted on the same launch and the coordinator
reopens the same database root:

1. the recovery audit reports the recovered tail and durable-cut position; it
   must not exceed the synced prefix the owner reported at the pause, and every
   visible row must equal its deterministic value;
2. the unadopted suffix is rewritten by the same deterministic writer starting
   at the recovered batch count;
3. the final audit must equal the crash-free deterministic row digest exactly.

Run as root on a machine with nvmet-tcp/nvme-tcp loaded and an empty nvmet
configfs. The caller owns the kernel rehearsal lock.
"""
import argparse
import hashlib
import json
import os
import shutil
import signal
import socket
import stat
import subprocess
import sys
import time
from pathlib import Path

NVMET = Path('/sys/kernel/config/nvmet')
SYSFS_NVME = Path('/sys/class/nvme')
PORT_STATE = Path('/run/tidehunter-kernel-live-ports')
NQN_PREFIX = 'nqn.2026-01.local.tidehunter:db-'
READY_SECONDS = 60
EXIT_SECONDS = 120
PAUSE_SECONDS = 180
CHILD_SECONDS = 600


class ProofError(RuntimeError):
    pass


def dump(path, value):
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(value, indent=2, sort_keys=True) + '\n')


def trusted_dir(path):
    path = Path(path)
    if not path.is_absolute() or '..' in path.parts:
        raise ProofError('absolute canonical directory required')
    for part in (path, *path.parents):
        st = part.lstat()
        if not stat.S_ISDIR(st.st_mode) or st.st_uid != 0 or st.st_mode & 0o022:
            raise ProofError('untrusted directory: ' + str(part))
    return path


def inventory():
    def names(sub):
        try:
            return sorted(path.name for path in (NVMET / sub).iterdir())
        except OSError:
            return None
    return {'subsystems': names('subsystems'), 'ports': names('ports'),
            'hosts': names('hosts')}


def preflight():
    values = inventory()
    for key, items in values.items():
        if items != []:
            raise ProofError(f'nvmet {key} is not empty before the proof: {items}')
    return values


def residual(scope):
    found = []
    for subsystem in (NVMET / 'subsystems').iterdir():
        if subsystem.name.startswith(NQN_PREFIX + scope):
            found.append(str(subsystem))
    for host in (NVMET / 'hosts').iterdir():
        if host.name.startswith(NQN_PREFIX + scope):
            found.append(str(host))
    for port in (NVMET / 'ports').iterdir():
        for link in (port / 'subsystems').iterdir():
            if link.name.startswith(NQN_PREFIX + scope):
                found.append(str(link))
    return found


def controllers(scope):
    owned = []
    for path in SYSFS_NVME.glob('nvme[0-9]*'):
        try:
            subsys = (path / 'subsysnqn').read_text().strip()
            transport = (path / 'transport').read_text().strip()
        except OSError:
            continue
        if transport == 'tcp' and subsys.startswith(NQN_PREFIX + scope):
            owned.append({'controller': path.name, 'subsysnqn': subsys})
    return owned


def claim_services(deadline):
    PORT_STATE.mkdir(mode=0o700, exist_ok=True)
    trusted_dir(PORT_STATE)
    import fcntl
    with (PORT_STATE / 'allocate.lock').open('a') as lock:
        while True:
            try:
                fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
                break
            except BlockingIOError:
                if time.monotonic() > deadline:
                    raise ProofError('kernel NVMe port pool lock deadline expired')
                time.sleep(0.05)
        for service in range(20480, 60000, 2):
            if time.monotonic() > deadline:
                raise ProofError('kernel NVMe port allocation deadline expired')
            commission = service + 1
            claim = PORT_STATE / f'{service}.claim'
            if claim.exists():
                continue
            if (NVMET / 'ports' / str(service)).exists():
                continue
            try:
                with socket.socket() as public, socket.socket() as private:
                    public.bind(('127.0.0.1', service))
                    private.bind(('127.0.0.1', commission))
            except OSError:
                continue
            claim.write_text('kernel_owner_adoption_crash_proof\n')
            return service, commission, claim
    raise ProofError('no free adjacent kernel NVMe services')


def cleanup_scope(scope, *, ports=(1000, 1016)):
    """Remove only this proof's scoped objects after a failed run."""
    prefix = NQN_PREFIX + scope

    def attempt(action, tries=50):
        for _ in range(tries):
            try:
                action()
                return True
            except OSError:
                time.sleep(0.02)
        return False

    for controller in list(SYSFS_NVME.glob('nvme[0-9]*')):
        try:
            nqn = (controller / 'subsysnqn').read_text().strip()
        except OSError:
            continue
        if nqn.startswith(prefix):
            try:
                (controller / 'delete_controller').write_text('1\n')
            except OSError:
                pass
    deadline = time.monotonic() + 5
    while time.monotonic() < deadline:
        remaining = []
        for path in SYSFS_NVME.glob('nvme[0-9]*'):
            try:
                if (path / 'subsysnqn').read_text().strip().startswith(prefix):
                    remaining.append(path)
            except OSError:
                continue
        if not remaining:
            break
        time.sleep(0.02)
    for port in ports:
        links = NVMET / 'ports' / str(port) / 'subsystems'
        if links.is_dir():
            for link in list(links.iterdir()):
                if link.name.startswith(prefix):
                    attempt(lambda link=link: link.unlink())
    for subsystem in list((NVMET / 'subsystems').iterdir()):
        if not subsystem.name.startswith(prefix):
            continue
        for namespace in list((subsystem / 'namespaces').iterdir()):
            attempt(lambda namespace=namespace: (namespace / 'enable').write_text('0\n'))
            attempt(namespace.rmdir)
        for host in list((subsystem / 'allowed_hosts').iterdir()):
            attempt(host.unlink)
        attempt(subsystem.rmdir)
    for host in list((NVMET / 'hosts').iterdir()):
        if host.name.startswith(prefix):
            attempt(host.rmdir)
    for port in ports:
        attempt((NVMET / 'ports' / str(port)).rmdir)


def free_control_port():
    with socket.socket() as probe:
        probe.bind(('127.0.0.1', 0))
        return probe.getsockname()[1]


def run(argv, *, timeout, log):
    with log.open('ab') as stream:
        stream.write(('$ ' + ' '.join(map(str, argv)) + '\n').encode())
        stream.flush()
        result = subprocess.run([str(part) for part in argv], stdin=subprocess.DEVNULL,
                                stdout=stream, stderr=subprocess.STDOUT, timeout=timeout)
    if result.returncode != 0:
        raise ProofError(f'command failed ({result.returncode}): {argv}; log {log}')
    return result


def spawn(argv, *, log):
    stream = log.open('ab')
    return subprocess.Popen([str(part) for part in argv], stdin=subprocess.DEVNULL,
                            stdout=stream, stderr=subprocess.STDOUT,
                            start_new_session=True)


def yaml_load(path):
    import yaml
    return yaml.safe_load(Path(path).read_text())


def yaml_dump(path, value):
    import yaml
    Path(path).write_text(yaml.safe_dump(value, sort_keys=False))


def copy_tls(prepared, guest_root, remote, launch, partition):
    pairs = [(remote.get('tls') or {}, guest_root),
             (launch.get('tls') or {}, guest_root / f'node-{partition}')]
    for tls, root in pairs:
        for name in ('ca', 'cert', 'key'):
            value = tls.get(name)
            if not value:
                continue
            dest = Path(value)
            source = prepared / dest.relative_to(guest_root)
            if not source.is_file():
                raise ProofError(f'TLS source missing: {source}')
            dest.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
            if dest.exists():
                if dest.read_bytes() != source.read_bytes():
                    raise ProofError(f'TLS destination differs: {dest}')
                continue
            fd = os.open(dest, os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o600)
            with os.fdopen(fd, 'wb') as stream:
                stream.write(source.read_bytes())


def owner_identity(pid, launch_path):
    raw = Path(f'/proc/{pid}/stat').read_text()
    fields = raw.rsplit(')', 1)
    if len(fields) != 2:
        raise ProofError('invalid owner process stat')
    ticks = int(fields[1].split()[19])
    return {'process_id': pid, 'process_start_ticks': ticks,
            'launch_blake2b512': hashlib.blake2b(launch_path.read_bytes()).hexdigest()}


class Owner:
    def __init__(self, binary, launch, log, env=None):
        self.launch = launch
        self.log = log
        self.stream = log.open('ab')
        environment = dict(os.environ)
        environment.update(env or {})
        self.process = subprocess.Popen(
            [str(binary), '--experimental-storage-node', str(launch)],
            stdin=subprocess.DEVNULL, stdout=self.stream, stderr=subprocess.STDOUT,
            start_new_session=True, env=environment)
        self.pid = self.process.pid

    def wait_ready(self):
        ready = Path(yaml_load(self.launch)['ready_file'])
        deadline = time.monotonic() + READY_SECONDS
        while True:
            if self.process.poll() is not None:
                raise ProofError(f'owner exited {self.process.returncode} before readiness')
            if ready.is_file():
                return ready.read_text().strip()
            if time.monotonic() > deadline:
                raise ProofError('owner did not publish its ready file')
            time.sleep(0.02)

    def wait_exit(self, timeout):
        deadline = time.monotonic() + timeout
        while True:
            code = self.process.poll()
            if code is not None:
                self.stream.close()
                return code
            if time.monotonic() > deadline:
                raise ProofError(f'owner did not exit within {timeout}s')
            time.sleep(0.005)

    def kill(self):
        if self.process.poll() is None:
            try:
                os.killpg(self.pid, signal.SIGKILL)
            except ProcessLookupError:
                pass
        self.process.wait(timeout=30)
        self.stream.close()


def child_input(remote, coordinator, namespace, *, role, operations,
                start_operation, value_bytes, status, expect_full=False):
    return {
        'remote_config': remote,
        'coordinator_path': str(coordinator),
        'namespace': list(namespace),
        'value_bytes': value_bytes,
        'operations': operations,
        'start_operation': start_operation,
        'expect_full': expect_full,
        'role': role,
        'status': str(status),
    }


def run_child(binary, run_root, name, payload, log, timeout=CHILD_SECONDS):
    input_path = run_root / f'{name}.json'
    output = run_root / f'{name}-out'
    if output.exists():
        raise ProofError(f'{output}: child output must be fresh')
    dump(input_path, payload)
    run([binary, '--experimental-adoption-crash-child', input_path,
         '--output', output], timeout=timeout, log=log)
    status = Path(payload['status'])
    if not status.is_file():
        raise ProofError(f'{status}: child wrote no status record')
    return json.loads(status.read_text())


def wait_file(path, deadline, process):
    while not path.is_file():
        if process.poll() is not None:
            raise ProofError(f'writer child exited {process.returncode} before the pause')
        if time.monotonic() > deadline:
            raise ProofError(f'{path}: adoption pause did not arrive')
        time.sleep(0.02)


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--binary', type=Path, required=True,
                        help='kv-research built with --features test-utils')
    parser.add_argument('--work-root', type=Path, required=True)
    parser.add_argument('--evidence', type=Path, required=True)
    parser.add_argument('--operations', type=int, default=192)
    parser.add_argument('--value-bytes', type=int, default=4096)
    parser.add_argument('--deadline', type=float, default=1800)
    args = parser.parse_args(argv)
    if os.geteuid() != 0:
        raise SystemExit('kernel adoption crash proof requires root')
    args.binary = args.binary.resolve(strict=True)
    args.work_root = args.work_root.resolve()
    args.evidence = args.evidence.resolve()
    args.evidence.mkdir(mode=0o700, parents=True, exist_ok=True)
    pre = preflight()
    result = {'schema': 1, 'scope': 'kernel_owner_adoption_crash_proof',
              'binary': str(args.binary),
              'binary_sha256': hashlib.sha256(args.binary.read_bytes()).hexdigest(),
              'operations': args.operations, 'preflight': pre,
              'claims': {}, 'complete': False}
    claims = result['claims']
    scope = None
    service = None
    commission = None
    deadline = time.monotonic() + args.deadline
    log = args.evidence / 'proof.log'
    owner = None
    writer = None
    claim = None
    try:
        run_root = args.work_root
        if run_root.exists():
            raise ProofError(f'{run_root}: work root must be fresh')
        run_root.mkdir(mode=0o700)
        guest_root = run_root / 'guest'
        prepared = run_root / 'prepared'
        coordinator = run_root / 'coordinator'
        service, commission, claim = claim_services(deadline)
        control = f'127.0.0.1:{free_control_port()}'
        prep = {
            'guest_root': str(guest_root),
            'addresses': [control],
            'transport': {'kind': 'tcp'},
            'durability_tier': 'native',
            'owner_wal_geometry': 'research',
            'max_batches_per_partition': 16384,
            'max_admitted_batches': 16384,
            'coordinator_cache_bytes': 4 * 1024 * 1024,
            'owner_wal_member_read': 'async',
            'polling': 'adaptive',
            'live_nvmeof': {
                'transport': 'tcp',
                'addresses': ['127.0.0.1'],
                'service': service,
                'port_id': service,
                'max_databases': 1,
                'max_inflight_requests': 32,
                'queue_geometry': {'io_queues': 4, 'queue_size': 128, 'poll_queues': 0},
                'max_inflight_bytes': 16 * 1024 * 1024,
                'connect_timeout_ms': 30000,
                'io_timeout_ms': 30000,
            },
        }
        prep_path = run_root / 'prepare.json'
        dump(prep_path, prep)
        run([args.binary, '--prepare-external-case', prep_path, '--output', prepared],
            timeout=180, log=log)
        remote = json.loads((prepared / 'remote.json').read_text())
        launch = yaml_load(prepared / 'node-0' / 'launch.yaml')
        launch['launch_nonce'] = hashlib.sha256(f'crash:{time.time_ns()}'.encode()).hexdigest()[:32]
        partition = launch['partition']
        host_root = Path(launch['host']['root'])
        host_root.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
        launch_path = run_root / 'launch.yaml'
        yaml_dump(launch_path, launch)
        launch_path.chmod(0o600)
        copy_tls(prepared, guest_root, remote, launch, partition)
        namespace = os.urandom(16)
        while not any(namespace):
            namespace = os.urandom(16)
        pause_path = run_root / 'adoption-pause.json'
        owner_log = run_root / 'owner.log'
        owner = Owner(args.binary, launch_path, owner_log,
                      {'TIDEHUNTER_TEST_ADOPTION_PAUSE': str(pause_path)})
        owner.wait_ready()
        identity_before = owner_identity(owner.pid, launch_path)
        result['owner'] = {'partition': partition, 'root': str(host_root),
                           'pid_before': owner.pid, 'identity_before': identity_before,
                           'service': service, 'database_hex': namespace.hex()}
        writer_status = run_root / 'write-status.json'
        write_payload = child_input(
            remote, coordinator, namespace, role='write',
            operations=args.operations, start_operation=0,
            value_bytes=args.value_bytes, status=writer_status)
        write_input = run_root / 'write.json'
        write_output = run_root / 'write-out'
        dump(write_input, write_payload)
        writer = spawn([args.binary, '--experimental-adoption-crash-child',
                        write_input, '--output', write_output], log=log)
        wait_file(pause_path, min(time.monotonic() + PAUSE_SECONDS, deadline), writer)
        pause = json.loads(pause_path.read_text())
        # The coordinator chose the database id at provisioning; the live
        # subsystem NQN names it, and cleanup may only touch that scope.
        subsystems = [path.name for path in (NVMET / 'subsystems').iterdir()
                      if path.name.startswith(NQN_PREFIX)]
        if len(subsystems) != 1:
            raise ProofError(f'expected one provisioned subsystem, found {subsystems}')
        rest = subsystems[0][len(NQN_PREFIX):]
        scope = rest[:rest.index('sub-')]
        result['scope'] = scope
        status_before = (json.loads(writer_status.read_text())
                         if writer_status.is_file() else None)
        summary = pause['summary_before']
        claims['owner stopped at validated-before-publish'] = (
            pause.get('planned_frames', 0) >= 8
            and pause.get('process_id') == owner.pid
            and isinstance(summary, dict))
        claims['reported prefix was durable'] = (
            summary['adopted_end'] <= pause['synced_end'])
        dump(args.evidence / 'adoption-pause.json', pause)
        dump(args.evidence / 'writer-status-before-kill.json', status_before or {})
        # Kill the owner exactly in the paused window; the writer dies with its
        # route and must never be allowed to settle the adoption.
        try:
            os.kill(owner.pid, signal.SIGKILL)
            killed = 'delivered'
        except ProcessLookupError:
            killed = 'esrch'
        owner_code = owner.wait_exit(30)
        owner = None
        writer.kill()
        writer.wait(timeout=30)
        writer = None
        claims['owner killed with SIGKILL'] = (
            killed == 'delivered' and owner_code == -signal.SIGKILL)
        result['kill'] = {'signal': 'SIGKILL', 'exit_code': owner_code,
                          'delivered': killed, 'pause': pause,
                          'status_before': status_before}

        # A new owner incarnation on the same launch/roots; the recovery audit
        # reopens the same coordinator root.
        Path(launch['ready_file']).unlink(missing_ok=True)
        Path(str(launch['ready_file']) + '.durability.json').unlink(missing_ok=True)
        owner = Owner(args.binary, launch_path, owner_log)
        owner.wait_ready()
        identity_after = owner_identity(owner.pid, launch_path)
        result['restart'] = {'pid': owner.pid, 'identity': identity_after}

        # The killed coordinator's lease and kernel controller may need a
        # moment to lapse; the reopen is fenced and retried, never forced.
        recovery_error = None
        for attempt in range(30):
            try:
                recovery_status = run_child(
                    args.binary, run_root, f'recovery-audit-{attempt}',
                    child_input(remote, coordinator, namespace, role='audit',
                                operations=args.operations, start_operation=0,
                                value_bytes=args.value_bytes,
                                status=run_root / f'recovery-audit-{attempt}-status.json'),
                    log)
                recovery_error = None
                break
            except ProofError as error:
                recovery_error = error
                time.sleep(2.0)
        if recovery_error is not None:
            raise recovery_error
        dump(args.evidence / 'recovery-audit.json', recovery_status)
        recovered = recovery_status.get('recovery') or {}
        durable = recovery_status.get('durable_cut') or {}
        recovered_batches = recovered.get('tail_batches')
        persisted_next = durable.get('persisted_next')
        synced_sequence = pause.get('synced_sequence') or {}
        claims['recovered rows are contiguous valid values'] = (
            recovery_status.get('wrong') == 0
            and recovery_status.get('extra') == 0
            and (recovery_status.get('rows') or {}).get('observed', {}).get('rows', 0)
            <= args.operations * 2)
        claims['durable position within the synced prefix'] = (
            isinstance(persisted_next, int)
            and isinstance(synced_sequence.get('sequence'), int)
            and persisted_next <= synced_sequence['sequence'])
        observed_rows = ((recovery_status.get('rows') or {}).get('observed') or {}).get('rows')
        claims['every reported receipt is visible after recovery'] = (
            isinstance(observed_rows, int)
            and isinstance(summary.get('receipt_count'), int)
            and observed_rows >= summary['receipt_count'] * 2)
        result['recovery'] = {'owner_summary': summary,
                              'recovered_batches': recovered_batches,
                              'observed_rows': observed_rows,
                              'persisted_next': persisted_next,
                              'synced_sequence': synced_sequence}

        visible_rows = ((recovery_status.get('rows') or {}).get('observed') or {}).get('rows', 0)
        start = min(visible_rows // 2, args.operations)
        rewrite_status = run_child(
            args.binary, run_root, 'rewrite',
            child_input(remote, coordinator, namespace, role='write',
                        operations=args.operations, start_operation=start,
                        value_bytes=args.value_bytes,
                        status=run_root / 'rewrite-status.json'),
            log)
        dump(args.evidence / 'rewrite.json', {'start_operation': start,
                                              'status': rewrite_status})
        final_status = run_child(
            args.binary, run_root, 'final-audit',
            child_input(remote, coordinator, namespace, role='audit',
                        operations=args.operations, start_operation=0,
                        value_bytes=args.value_bytes, expect_full=True,
                        status=run_root / 'final-audit-status.json'),
            log)
        dump(args.evidence / 'final-audit.json', final_status)
        claims['final digest equals a crash-free run'] = (
            final_status.get('complete') is True
            and final_status.get('digests_equal') is True
            and final_status.get('wrong') == 0
            and final_status.get('missing') == 0
            and final_status.get('extra') == 0)
        result['final_digest'] = final_status.get('rows')

        Path(launch['stop_file']).write_text('stop\n')
        stop_code = owner.wait_exit(EXIT_SECONDS)
        owner = None
        result['stop'] = {'exit_code': stop_code}
        claims['owner restarted and stopped cleanly'] = identity_after['process_id'] != identity_before['process_id'] and stop_code == 0
        result['residual_configfs'] = residual(scope)
        result['controllers_left'] = controllers(scope)
        claims['crash left no configfs or controller object'] = (
            result['residual_configfs'] == [] and result['controllers_left'] == [])
        result['complete'] = all(claims.values())
    except BaseException as error:
        result['error'] = repr(error)
        result['traceback'] = __import__('traceback').format_exc()
    finally:
        for process in (writer, owner):
            if process is None:
                continue
            try:
                process.kill()
            except BaseException:
                pass
        if claim is not None:
            claim.unlink(missing_ok=True)
        if scope is not None:
            cleanup_scope(scope, ports=((service, commission) if service is not None else (1000, 1016)))
        try:
            result['postflight'] = inventory()
        except OSError as error:
            result['postflight'] = {'error': str(error)}
        dump(args.evidence / 'proof.json', result)
    print(json.dumps({key: result.get(key) for key in ('complete', 'error')}, sort_keys=True))
    return 0 if result.get('complete') else 1


if __name__ == '__main__':
    sys.exit(main())
