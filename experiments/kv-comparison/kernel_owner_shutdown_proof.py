#!/usr/bin/env python3
"""Kernel proof: a SIGTERM storage owner revokes a provisioned live target.

The proof starts the real `kv-research --experimental-storage-node` owner from
the deployment the Sui campaign prepares, provisions one database over TCP with
the campaign's coordinator run, records the kernel objects of that database, and
then stops the owner with SIGTERM. A second run stops the same
kind of owner through the stop file and the two teardown windows are compared.
The SIGTERM run also sends a second SIGTERM during teardown.

Run as root on a machine with `nvmet-tcp`/`nvme-tcp` loaded, an empty nvmet
configfs, and no other owner on the chosen services. The caller owns the
kernel rehearsal lock; this script never takes it.

Evidence is written as JSON plus the owner/coordinator logs under `--evidence`.
"""
import argparse
import hashlib
import json
import os
import signal
import socket
import stat
import subprocess
import sys
import time
from pathlib import Path

NVMET = Path('/sys/kernel/config/nvmet')
SYSFS_NVME = Path('/sys/class/nvme')
NQN_PREFIX = 'nqn.2026-01.local.tidehunter:db-'
READY_SECONDS = 60
EXIT_SECONDS = 120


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


def configfs_inventory():
    def names(sub):
        directory = NVMET / sub
        try:
            return sorted(path.name for path in directory.iterdir())
        except OSError:
            return None
    return {'subsystems': names('subsystems'), 'ports': names('ports'),
            'hosts': names('hosts')}


def empty_target_preflight():
    inventory = configfs_inventory()
    for key, value in inventory.items():
        if value != []:
            raise ProofError(f'nvmet {key} is not empty before the proof: {value}')
    return inventory


def empty_target_postflight(scopes):
    residual = []
    for scope in scopes:
        for subsystem in (NVMET / 'subsystems').iterdir():
            if subsystem.name.startswith(NQN_PREFIX + scope):
                residual.append(str(subsystem))
        for host in (NVMET / 'hosts').iterdir():
            if host.name.startswith(NQN_PREFIX + scope):
                residual.append(str(host))
        for port in (NVMET / 'ports').iterdir():
            for link in (port / 'subsystems').iterdir():
                if link.name.startswith(NQN_PREFIX + scope):
                    residual.append(str(link))
    return residual


def owned_controllers(scope):
    owned = []
    for path in SYSFS_NVME.glob('nvme[0-9]*'):
        try:
            subsys = (path / 'subsysnqn').read_text().strip()
            transport = (path / 'transport').read_text().strip()
        except OSError:
            continue
        if transport == 'tcp' and subsys.startswith(NQN_PREFIX + scope):
            owned.append({'controller': path.name, 'subsysnqn': subsys,
                          'sysfs_device': path.stat().st_dev,
                          'sysfs_inode': path.stat().st_ino})
    return owned


def run(argv, *, timeout, log):
    with log.open('ab') as stream:
        stream.write(('$ ' + ' '.join(map(str, argv)) + '\n').encode())
        stream.flush()
        result = subprocess.run([str(part) for part in argv], stdin=subprocess.DEVNULL,
                                stdout=stream, stderr=subprocess.STDOUT, timeout=timeout)
    if result.returncode != 0:
        raise ProofError(f'command failed ({result.returncode}): {argv}; log {log}')
    return result


def owner_identity(pid, launch_path):
    raw = Path(f'/proc/{pid}/stat').read_text()
    fields = raw.rsplit(')', 1)
    if len(fields) != 2:
        raise ProofError('invalid owner process stat')
    ticks = int(fields[1].split()[19])
    if ticks <= 0:
        raise ProofError('invalid owner process start time')
    return {'process_id': pid, 'process_start_ticks': ticks,
            'launch_blake2b512': hashlib.blake2b(launch_path.read_bytes()).hexdigest()}


def copy_tls(prepared, guest_root, remote, launch, partition):
    """Copy every TLS file the remote config and this launch name."""
    pairs = [(remote.get('tls') or {}, guest_root),
             (launch.get('tls') or {}, guest_root / f'node-{partition}')]
    for tls, root in pairs:
        for name in ('ca', 'cert', 'key'):
            value = tls.get(name)
            if not value:
                continue
            dest = Path(value)
            relative = dest.relative_to(guest_root)
            source = prepared / relative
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


def object_evidence(scope, service, commission, host_nqn):
    subsystem_entries = [path for path in (NVMET / 'subsystems').iterdir()
                         if path.name.startswith(NQN_PREFIX + scope)]
    namespaces = []
    for subsystem in subsystem_entries:
        for namespace in (subsystem / 'namespaces').iterdir():
            namespaces.append({
                'subsystem': subsystem.name,
                'namespace': namespace.name,
                'device_path': (namespace / 'device_path').read_text().strip(),
                'enable': (namespace / 'enable').read_text().strip(),
            })
    allowed = []
    for subsystem in subsystem_entries:
        for host in (subsystem / 'allowed_hosts').iterdir():
            allowed.append({'subsystem': subsystem.name, 'host': host.name})
    ports = {}
    for port_id in (service, commission):
        directory = NVMET / 'ports' / str(port_id)
        ports[str(port_id)] = {
            'exists': directory.is_dir(),
            'address': ((directory / 'addr_trsvcid').read_text().strip()
                        if (directory / 'addr_trsvcid').is_file() else None),
            'links': sorted(path.name for path in (directory / 'subsystems').iterdir())
            if (directory / 'subsystems').is_dir() else [],
        }
    hosts = sorted(path.name for path in (NVMET / 'hosts').iterdir()
                   if path.name.startswith(NQN_PREFIX + scope))
    return {'subsystems': sorted(path.name for path in subsystem_entries),
            'namespaces': namespaces, 'allowed_hosts': allowed,
            'ports': ports, 'hosts': hosts,
            'expected_host_nqn': host_nqn,
            'controllers': owned_controllers(scope)}


def admit_objects(evidence, scope, service, host_nqn):
    claim = [('subsystems exist', bool(evidence['subsystems'])),
             ('namespaces enabled', bool(evidence['namespaces']) and all(
                 row['enable'] == '1' and row['device_path'] for row in evidence['namespaces'])),
             ('public port holds the subsystem', evidence['ports'][str(service)]['exists']
              and bool(evidence['ports'][str(service)]['links'])),
             ('allowed host linked', any(
                 row['host'] == host_nqn for row in evidence['allowed_hosts'])),
             ('host object exists', host_nqn in evidence['hosts'])]
    return {name: bool(value) for name, value in claim}


def shutdown_proof(path, partition, root, launch_hash, identity, database):
    proof = json.loads(path.read_text())
    targets = proof.get('targets')
    checks = {
        'schema 2': proof.get('schema_version') == 2,
        'kernel scope': proof.get('scope') == 'kernel_live_target_shutdown',
        'complete': proof.get('complete') is True,
        'owner partition/root': proof.get('owner') == {'partition': partition, 'root': str(root)},
        'process identity': all(proof.get(key) == identity[key] for key in
                                ('process_id', 'process_start_ticks', 'launch_blake2b512')),
        'launch hash': proof.get('launch_blake2b512') == launch_hash,
        'serve error null': proof.get('serve_error') is None,
        'cleanup error null': proof.get('cleanup_error') is None,
        'one target': isinstance(targets, list) and len(targets) == 1,
    }
    if isinstance(targets, list) and len(targets) == 1:
        entry = targets[0]
        target = entry.get('target') or {}
        checks['target database'] = entry.get('database') == list(database)
        checks['fixture-only false'] = target.get('fixture_only') is False
        checks['target errors zero'] = target.get('errors') == 0
        checks['owned namespaces zero'] = target.get('owned_namespace_count') == 0
    else:
        for name in ('target database', 'fixture-only false', 'target errors zero',
                     'owned namespaces zero'):
            checks[name] = False
    return checks, proof


class Owner:
    def __init__(self, binary, launch, log):
        self.launch = launch
        self.log = log
        self.stream = log.open('ab')
        self.process = subprocess.Popen(
            [str(binary), '--experimental-storage-node', str(launch)],
            stdin=subprocess.DEVNULL, stdout=self.stream, stderr=subprocess.STDOUT,
            start_new_session=True)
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

    def surface(self, signum):
        """Send a signal only while the owner is alive; ESRCH is not a failure."""
        try:
            os.kill(self.pid, signum)
            return 'delivered'
        except ProcessLookupError:
            return 'esrch'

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


def yaml_load(path):
    import yaml
    return yaml.safe_load(Path(path).read_text())


def yaml_dump(path, value):
    import yaml
    Path(path).write_text(yaml.safe_dump(value, sort_keys=False))

def _controller_nqn(path):
    try:
        return (path / 'subsysnqn').read_text().strip()
    except OSError:
        return ''


def cleanup_scope(scope, *, ports=(1000, 1016)):
    """Remove only this proof's scoped objects after a failed run."""
    prefix = NQN_PREFIX + scope
    for port in ports:
        directory = NVMET / 'ports' / str(port)
        links = directory / 'subsystems'
        if links.is_dir():
            for link in list(links.iterdir()):
                if link.name.startswith(prefix):
                    link.unlink(missing_ok=True)
    for subsystem in list((NVMET / 'subsystems').iterdir()):
        if not subsystem.name.startswith(prefix):
            continue
        for namespace in list((subsystem / 'namespaces').iterdir()):
            try:
                (namespace / 'enable').write_text('0\n')
            except OSError:
                pass
            try:
                namespace.rmdir()
            except OSError:
                pass
        for host in list((subsystem / 'allowed_hosts').iterdir()):
            host.unlink(missing_ok=True)
        try:
            subsystem.rmdir()
        except OSError:
            pass
    for host in list((NVMET / 'hosts').iterdir()):
        if host.name.startswith(prefix):
            try:
                host.rmdir()
            except OSError:
                pass
    for port in ports:
        try:
            (NVMET / 'ports' / str(port)).rmdir()
        except OSError:
            pass
    for controller in SYSFS_NVME.glob('nvme[0-9]*'):
        try:
            nqn = (controller / 'subsysnqn').read_text().strip()
        except OSError:
            continue
        if nqn.startswith(prefix):
            try:
                (controller / 'delete_controller').write_text('1\n')
            except OSError:
                pass


def free_control_port():
    for candidate in range(24000, 25000):
        if (NVMET / 'ports' / str(candidate)).exists():
            continue
        try:
            with socket.socket() as probe:
                probe.bind(('127.0.0.1', candidate))
        except OSError:
            continue
        return candidate
    raise ProofError('no free control port in 24000..24999')


def load_kernel_ci(root):
    import importlib.util
    path = root / '.github' / 'scripts' / 'kernel_nvme_tcp_ci.py'
    spec = importlib.util.spec_from_file_location('kernel_nvme_tcp_ci_proof', path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def one_run(args, *, label, stop_by):
    deadline = time.monotonic() + args.deadline
    root = trusted_dir(Path(args.work_root))
    run_root = root / label
    if run_root.exists():
        raise ProofError(f'{run_root}: run root must be fresh')
    run_root.mkdir(mode=0o700)
    log = run_root / f'{label}.log'
    evidence = run_root / 'evidence'
    evidence.mkdir(mode=0o700)
    # The prepared deployment's one database slot uses port ids 1000/1016 and
    # services 4420/4421; the kernel lock makes that pair exclusive.
    for port in (1000, 1016):
        if (NVMET / 'ports' / str(port)).exists():
            raise ProofError(f'prepared target port {port} already exists')

    kernel = load_kernel_ci(args.repo_root)
    deployment, specs = kernel.campaign_modules()
    namespace = 'live/checkpoints'
    prepared_root = run_root / 'deployment'
    prepared_root.mkdir(mode=0o700)
    config, nodes = deployment.prepare(
        prepared_root / 'deployment', {namespace: {'key_spaces': []}},
        prepared_root / 'remote',
        shape_yamls={namespace: 'key_spaces: []\n'},
        hosts=['127.0.0.1'], owners=1, port=free_control_port(),
        transport='tcp', coordinator_cache=0, live_transport='tcp')
    node = nodes[0]
    launch = yaml_load(node['launch'])
    partition = launch['partition']
    host_root = Path(launch['host']['root'])
    launch_path = Path(node['launch'])
    owner = Owner(args.binary, launch_path, log)
    scope = None
    try:
        address = owner.wait_ready()
        identity = owner_identity(owner.pid, launch_path)
        kernel.copy_receipts(nodes, specs, prepared_root, namespace, owners=1)
        document = config['databases'][namespace]
        # The prepared document's 128 MiB allowance predates the benchmark
        # client's 16 MiB ring charge; one lane and 512 MiB admit the run.
        document['read_memory_allowance_bytes'] = 512 * 1024 * 1024
        document['read_lanes'] = 1
        spec = kernel.layout_spec(specs, document,
                                  prepared_root, 0, reopen=False)
        # One owner: the shared builder defaults to the campaign's two owners
        # and would name an endpoint and receipt this deployment does not have.
        spec['backend']['options']['owners'] = 1
        spec['backend']['options']['external_owner_durability_receipts'] = [
            str(specs.receipt_path(prepared_root, 'native', 0))]
        completed, _path, _output = kernel.run_coordinator(
            args.binary, spec, prepared_root, 'provision')
        error = kernel.coordinator_error(completed, 'provision')
        if error is not None:
            raise ProofError(error)
        scope_database = kernel.database_scope(nodes)[kernel.owner_name(node)]
        scope = f'{scope_database}-p{partition:08x}-'
        observed = object_evidence(scope, 1000, 1016, '')
        allowed_names = sorted({row['host'] for row in observed['allowed_hosts']})
        host_nqn = next((name for name in allowed_names if name.endswith('-host')), None)
        if host_nqn is None:
            dump(evidence / 'debug-configfs.json', {
                'inventory': configfs_inventory(),
                'scope': scope,
                'observed': observed,
            })
            raise ProofError(f'no public allowed host among {allowed_names}')
        objects = object_evidence(scope, 1000, 1016, host_nqn)
        object_checks = admit_objects(objects, scope, 1000, host_nqn)
        dump(evidence / 'kernel-objects-before.json', objects)
        if not all(object_checks.values()):
            raise ProofError(f'kernel objects missing before shutdown: {object_checks}')
        launch_hash = hashlib.blake2b(launch_path.read_bytes()).hexdigest()
        started = time.monotonic()
        duplicate = None
        if stop_by == 'sigterm':
            sent = owner.surface(signal.SIGTERM)
            if sent != 'delivered':
                raise ProofError('SIGTERM did not reach the owner')
            # Wait until the monitor has consumed the first signal: two
            # standard signals pending together coalesce and only one is
            # delivered, which would not exercise the duplicate refusal.
            marker = 'storage_node_shutdown=started source=sigterm'
            wait_deadline = time.monotonic() + 1.0
            while marker not in log.read_text(errors='replace'):
                if owner.process.poll() is not None or time.monotonic() > wait_deadline:
                    break
                time.sleep(0.001)
            duplicate = owner.surface(signal.SIGTERM)
            time.sleep(0.002)
            owner.surface(signal.SIGTERM)
        else:
            Path(launch['stop_file']).write_text('stop\n')
        code = owner.wait_exit(EXIT_SECONDS)
        elapsed = time.monotonic() - started
        shutdown_path = launch_path.with_suffix('.live-target-shutdown.json')
        if not shutdown_path.is_file():
            raise ProofError(f'{shutdown_path}: no shutdown record')
        shutdown_checks, shutdown = shutdown_proof(
            shutdown_path, partition, host_root, launch_hash, identity,
            bytes.fromhex(scope_database))
        dump(evidence / 'live-target-shutdown.json', shutdown)
        after = object_evidence(scope, 1000, 1016, host_nqn)
        dump(evidence / 'kernel-objects-after.json', after)
        residual = empty_target_postflight([scope])
        controllers = owned_controllers(scope)
        stdout = log.read_text(errors='replace')
        already = 'storage_node_shutdown=already_started source=sigterm action=ignored' in stdout
        return {
            'label': label,
            'stop_by': stop_by,
            'address': address,
            'service': 4420,
            'commissioning_service': 4421,
            'partition': partition,
            'host_root': str(host_root),
            'database_hex': scope_database,
            'owner_pid': owner.pid,
            'owner_exit_code': code,
            'teardown_seconds': round(elapsed, 6),
            'duplicate_sigterm': duplicate,
            'duplicate_ignored_log': already,
            'kernel_objects_before': object_checks,
            'shutdown_proof': shutdown_checks,
            'residual_configfs': residual,
            'controllers_left': controllers,
            'log': str(log),
            'evidence': str(evidence),
        }
    finally:
        if owner.process.poll() is None:
            owner.kill()
        if scope is not None:
            cleanup_scope(scope, ports=(1000, 1016))


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--binary', type=Path, required=True,
                        help='kv-research built from this branch')
    parser.add_argument('--work-root', type=Path, required=True,
                        help='fresh root under the locked rehearsal disk')
    parser.add_argument('--evidence', type=Path, required=True)
    parser.add_argument('--deadline', type=float, default=1800)
    parser.add_argument('--repo-root', type=Path,
                        default=Path(__file__).resolve().parents[2],
                        help='checkout holding .github/scripts and experiments')
    args = parser.parse_args(argv)
    if os.geteuid() != 0:
        raise SystemExit('kernel owner shutdown proof requires root')
    args.binary = args.binary.resolve(strict=True)
    args.work_root = args.work_root.resolve()
    args.evidence = args.evidence.resolve()
    args.work_root.mkdir(mode=0o700, parents=True, exist_ok=True)
    args.evidence.mkdir(mode=0o700, parents=True, exist_ok=True)
    pre = empty_target_preflight()
    result = {'schema': 1, 'scope': 'kernel_owner_sigterm_live_target_proof',
              'binary': str(args.binary),
              'binary_sha256': hashlib.sha256(args.binary.read_bytes()).hexdigest(),
              'preflight': pre, 'runs': {}, 'complete': False}
    try:
        sigterm = one_run(args, label='sigterm', stop_by='sigterm')
        result['runs']['sigterm'] = sigterm
        control = one_run(args, label='stopfile', stop_by='stopfile')
        result['runs']['stopfile'] = control
        delay = sigterm['teardown_seconds'] - control['teardown_seconds']
        result['teardown_delta_seconds'] = round(delay, 6)
        result['teardown_comparable'] = (
            sigterm['teardown_seconds']
            <= max(control['teardown_seconds'] * 3, control['teardown_seconds'] + 2.0))
        result['complete'] = (
            sigterm['owner_exit_code'] == 0 and control['owner_exit_code'] == 0
            and all(sigterm['shutdown_proof'].values())
            and all(control['shutdown_proof'].values())
            and all(sigterm['kernel_objects_before'].values())
            and all(control['kernel_objects_before'].values())
            and not sigterm['residual_configfs'] and not control['residual_configfs']
            and not sigterm['controllers_left'] and not control['controllers_left']
            and result['teardown_comparable'])
        result['duplicate_ignored'] = sigterm['duplicate_ignored_log']
    except BaseException as error:
        result['error'] = repr(error)
        result['traceback'] = __import__('traceback').format_exc()
    finally:
        try:
            result['postflight'] = configfs_inventory()
        except OSError as error:
            result['postflight'] = {'error': str(error)}
        dump(args.evidence / 'proof.json', result)
    print(json.dumps({key: result.get(key) for key in
                      ('complete', 'teardown_delta_seconds', 'teardown_comparable',
                       'duplicate_ignored', 'error')}, sort_keys=True))
    return 0 if result.get('complete') else 1


if __name__ == '__main__':
    sys.exit(main())
