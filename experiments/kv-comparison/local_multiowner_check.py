#!/usr/bin/env python3
"""Run host-local kernel NVMe/TCP owners through cloud harness helpers.

Functional evidence only: one host, file backing, TCP control, no RDMA claim.
Run in the documented privileged host namespace with the project Python.
"""
import argparse
import copy
import csv
from datetime import datetime, timedelta, timezone
import json
import os
from pathlib import Path
import re
import shutil
import subprocess
import threading
import time
import traceback
import uuid

import cloud_campaign
import cloud_controller as cloud
from local_dry_run import LocalMode, LocalObjects, save_json


class MultiownerMode(LocalMode):
    def __init__(self, *args):
        super().__init__(*args)
        self.prewrite_receipts = {}

    def stop_owner(self, index, request, case):
        proof = super().stop_owner(index, request, case)
        self.prewrite_receipts[index] = proof.get('live_target_shutdown', {}).get('preparation', {})
        return proof

    def request(self, index, request, *, case, timeout, export):
        if request['action'] == 'tide_slice_cleanup':
            return cloud.cleanup_owner_slice(self.config, case, index)
        logical = request.get('owner_index', index)
        return super().request(logical, request, case=case, timeout=timeout, export=export)

    def start_owner(self, index, request, case, timeout):
        cloud.configure_owner_slice(self.config, case)
        proof = super().start_owner(index, request, case, timeout)
        name = cloud.unit_name(self.config, case, f'storage-{index}')
        proof['slice_observed'] = cloud.command(['systemctl', 'show', name,
            '--property=Slice,ControlGroup,MemoryMax,CPUQuotaPerSecUSec'], timeout=10)
        return proof


def validate_prewrite_receipts(receipts, owners):
    if set(receipts) != set(range(owners)):
        raise ValueError('wal-prewrite requires preparation evidence from every owner')
    for owner, receipt in receipts.items():
        for field in ('wal_prewrite_bytes', 'wal_prewrite_ns', 'wal_prewrite_files'):
            if type(receipt.get(field)) is not int or receipt[field] <= 0:
                raise ValueError(f'wal-prewrite owner {owner} has no positive {field} evidence')


def capture_kernel_log(path, errors):
    """A diagnostic failure must not prevent the one-shot run's final proof."""
    try:
        text = subprocess.check_output(['dmesg', '--raw'], text=True, errors='replace',
                                       stderr=subprocess.STDOUT)
        path.write_text(text)
        return text
    except (OSError, subprocess.CalledProcessError) as error:
        errors.append(f'kernel capture {path.name} failed: {error}; '
                      + str(getattr(error, 'output', ''))[-2000:])
        return None


def kernel_log_interval(before, after):
    """Use the last pre-run timestamp; rotation of older records is harmless."""
    def timestamp(line):
        match = re.match(r'^(?:<\d+>)?\[\s*(\d+)(?:\.(\d+))?\]', line)
        return (int(match[1]) * 1_000_000_000
                + int((match[2] or '').ljust(9, '0')[:9])) if match else None
    before_times = [value for line in (before or '').splitlines()
                    if (value := timestamp(line)) is not None]
    after_times = []
    added = []
    boundary = before_times[-1] if before_times else None
    current = None
    for line in (after or '').splitlines():
        value = timestamp(line)
        if value is not None:
            after_times.append(value)
            current = value
        if boundary is not None and current is not None and current > boundary:
            added.append(line)
    errors = [line for line in added if re.search(
        r'starting error recovery|Property Set error|no (?:available|usable) path|'
        r'buffer I/O error|nvme.*(?:I/O error|controller.*(?:reset|recovery))', line, re.IGNORECASE)]
    fatal = [line for line in added if re.search(
        r'Bad page|BUG:|Oops|general protection|nvme.*(?:reset|timeout|error)', line, re.IGNORECASE)]
    return {'boundary_monotonic_ns': boundary,
            'complete_interval': bool(boundary is not None and after_times
                                      and after_times[0] <= boundary <= after_times[-1]),
            'io_errors_or_controller_recovery': errors,
            'fatal_errors': fatal}


SYS_NVME = Path('/sys/class/nvme')
SYS_NVME_SUBSYSTEM = Path('/sys/class/nvme-subsystem')
SYS_BLOCK = Path('/sys/block')
NVMET_CONFIGFS = Path('/sys/kernel/config/nvmet')
NVME_CONTROLLER_NAME = re.compile(r'^nvme\d+$')
NVME_HEAD_NAME = re.compile(r'^nvme\d+n\d+$')
MIN_READ_PHASE_TOTAL = 20


def read_trim(path):
    try:
        return path.read_text().strip()
    except OSError:
        return ''


def stat_read_ios(path):
    try:
        fields = (path / 'stat').read_text().split()
        return int(fields[0]) if fields else None
    except (OSError, ValueError):
        return None


def controller_snapshot():
    controllers = {}
    try:
        entries = sorted(SYS_NVME.iterdir(), key=lambda p: p.name)
    except OSError:
        entries = []
    for entry in entries:
        if not NVME_CONTROLLER_NAME.match(entry.name):
            continue
        subsysnqn = read_trim(entry / 'subsysnqn')
        if not subsysnqn:
            continue
        controllers[entry.name] = {
            'subsysnqn': subsysnqn,
            'hostnqn': read_trim(entry / 'hostnqn'),
            'transport': read_trim(entry / 'transport'),
            'state': read_trim(entry / 'state'),
        }
    subsystems = {}
    try:
        entries = sorted(SYS_NVME_SUBSYSTEM.iterdir(), key=lambda p: p.name)
    except OSError:
        entries = []
    for entry in entries:
        subsysnqn = read_trim(entry / 'subsysnqn')
        if subsysnqn:
            subsystems[subsysnqn] = {
                'device': entry.name,
                'iopolicy': read_trim(entry / 'iopolicy'),
            }
    return {'controllers': controllers, 'subsystems': subsystems}


def archive_disk_state():
    state = {}
    try:
        entries = sorted(SYS_BLOCK.glob('nvme*'), key=lambda p: p.name)
    except OSError:
        entries = []
    for entry in entries:
        subsysnqn = read_trim(entry / 'device' / 'subsysnqn')
        if 'sub-arch-' not in subsysnqn:
            continue
        name = entry.name
        if 'c' in name:
            state.setdefault(subsysnqn, {}).setdefault('paths', {})[name] = {
                'read_ios': stat_read_ios(entry),
                'nsid': read_trim(entry / 'nsid'),
            }
        elif NVME_HEAD_NAME.match(name):
            multipath = entry / 'multipath'
            try:
                names = sorted(p.name for p in multipath.iterdir()) if multipath.is_dir() else []
            except OSError:
                names = []
            state.setdefault(subsysnqn, {}).setdefault('heads', {})[name] = {
                'read_ios': stat_read_ios(entry),
                'nsid': read_trim(entry / 'nsid'),
                'multipath': names,
            }
    return state


def read_counter_heads(state):
    """Yield (archive_nqn, head_name, {path_name: read_ios}) for each head."""
    for nqn, data in sorted(state.items()):
        heads = data.get('heads', {})
        paths = data.get('paths', {})
        if heads:
            for head_name, head in sorted(heads.items()):
                names = head.get('multipath') or []
                if not names:
                    nsid = head.get('nsid')
                    names = sorted(name for name, disk in paths.items() if disk.get('nsid') == nsid)
                if not names:
                    names = [head_name]
                values = {}
                for name in names:
                    if name == head_name:
                        values[name] = head.get('read_ios')
                    else:
                        values[name] = paths.get(name, {}).get('read_ios')
                yield nqn, head_name, values
        elif paths:
            yield nqn, None, {name: disk.get('read_ios') for name, disk in sorted(paths.items())}


def read_counter_deltas(before_state, after_state):
    before_map = {(nqn, head): values for nqn, head, values in read_counter_heads(before_state)}
    results = []
    for nqn, head, after_values in read_counter_heads(after_state):
        before_values = before_map.get((nqn, head), {})
        deltas = {}
        absolute = {}
        for path_name, after_value in after_values.items():
            if after_value is None:
                continue
            absolute[path_name] = after_value
            before_value = before_values.get(path_name)
            deltas[path_name] = after_value - before_value if isinstance(before_value, int) else after_value
        results.append({'archive_nqn': nqn, 'head': head, 'deltas': deltas, 'absolute': absolute})
    return results


def validate_archive_reads(results, archive_paths, archive_nqns):
    errors = []
    by_nqn = {}
    for result in results:
        by_nqn.setdefault(result['archive_nqn'], []).append(result)
    for nqn in sorted(archive_nqns):
        if nqn not in by_nqn:
            errors.append(f'archive {nqn}: no archive head observed')
    for nqn, heads in sorted(by_nqn.items()):
        if archive_nqns and nqn not in archive_nqns:
            continue
        read_heads = [head for head in heads if sum(head['deltas'].values()) > 0]
        if not read_heads:
            errors.append(f'{nqn}: no archive head had read I/Os during the read phase')
        meaningful = [head for head in read_heads
                      if sum(head['deltas'].values()) >= MIN_READ_PHASE_TOTAL]
        if not meaningful:
            errors.append(f'{nqn}: no archive head reached {MIN_READ_PHASE_TOTAL} read-phase I/Os')
        for head in read_heads:
            deltas = head['deltas']
            if archive_paths >= 2:
                if len(deltas) != archive_paths:
                    errors.append(f'{nqn} head {head["head"]}: {len(deltas)} path disks, expected {archive_paths}')
                for path_name, delta in sorted(deltas.items()):
                    if delta <= 0:
                        errors.append(f'{nqn} head {head["head"]} path {path_name}: read-phase delta {delta}, expected > 0')
                total = sum(deltas.values())
                if total >= MIN_READ_PHASE_TOTAL and len(deltas) >= 2:
                    share = min(deltas.values()) / total
                    if share < 0.30:
                        errors.append(f'{nqn} head {head["head"]}: path split {deltas} worse than 70/30')
            else:
                if not deltas:
                    errors.append(f'{nqn} head {head["head"]}: no path disk counters')
                for path_name, delta in sorted(deltas.items()):
                    if delta <= 0:
                        errors.append(f'{nqn} head {head["head"]} path {path_name}: read-phase delta {delta}, expected > 0')
    return errors


def route_owners(routes):
    owners = {}
    for route in routes or []:
        if not isinstance(route, dict):
            continue
        ns = route.get('namespace_identity')
        if not isinstance(ns, dict):
            continue
        nqn = ns.get('nqn')
        host = route.get('host_nqn')
        if not isinstance(nqn, str) or not isinstance(host, str) or not host:
            continue
        info = owners.setdefault(host, {'current': set(), 'archive': set(), 'transports': set()})
        if 'sub-arch-' in nqn:
            info['archive'].add(nqn)
        else:
            info['current'].add(nqn)
        transport = route.get('transport')
        if isinstance(transport, str) and transport:
            info['transports'].add(transport)
    return owners


def summarize_owners(owners):
    return {host: {'current': sorted(info['current']), 'archive': sorted(info['archive']),
                   'transports': sorted(info['transports'])}
            for host, info in sorted(owners.items())}


def validate_controllers(snapshot, routes, archive_paths, expected_owners, require_archive):
    errors = []
    owners = route_owners(routes)
    if expected_owners is not None and len(owners) != expected_owners:
        errors.append(f'route owners {len(owners)} != expected {expected_owners}')
    if require_archive and not any(info['archive'] for info in owners.values()):
        errors.append('phase routes contain no archive subsystem')
    controllers = snapshot.get('controllers', {})
    subsystems = snapshot.get('subsystems', {})
    scopes = set()
    for host, info in sorted(owners.items()):
        owner_controllers = {name: c for name, c in controllers.items() if c.get('hostnqn') == host}
        expected_nqns = info['current'] | info['archive']
        for nqn in expected_nqns:
            scopes.add(nqn.split('sub-', 1)[0])
        for nqn in sorted(info['current']):
            matched = [name for name, c in owner_controllers.items() if c['subsysnqn'] == nqn]
            if len(matched) != 1:
                errors.append(f'{host} current {nqn}: {len(matched)} controllers, expected 1')
            for name in matched:
                c = owner_controllers[name]
                if c['state'] != 'live':
                    errors.append(f'{host} current {nqn} {name}: state {c["state"]!r}, expected live')
                if info['transports'] and c['transport'] not in info['transports']:
                    errors.append(f'{host} current {nqn} {name}: transport {c["transport"]!r} not in {sorted(info["transports"])}')
        for nqn in sorted(info['archive']):
            matched = [name for name, c in owner_controllers.items() if c['subsysnqn'] == nqn]
            if len(matched) != archive_paths:
                errors.append(f'{host} archive {nqn}: {len(matched)} controllers, expected {archive_paths}')
            for name in matched:
                c = owner_controllers[name]
                if c['state'] != 'live':
                    errors.append(f'{host} archive {nqn} {name}: state {c["state"]!r}, expected live')
                if info['transports'] and c['transport'] not in info['transports']:
                    errors.append(f'{host} archive {nqn} {name}: transport {c["transport"]!r} not in {sorted(info["transports"])}')
            if archive_paths >= 2:
                iopolicy = subsystems.get(nqn, {}).get('iopolicy')
                if iopolicy != 'round-robin':
                    errors.append(f'{host} archive {nqn}: iopolicy {iopolicy!r}, expected round-robin')
        for name, c in owner_controllers.items():
            if c['subsysnqn'] not in expected_nqns:
                errors.append(f'{host}: unexpected controller {name} for {c["subsysnqn"]}')
    for name, c in controllers.items():
        if any(c['subsysnqn'].startswith(scope) for scope in scopes) and c.get('hostnqn') not in owners:
            errors.append(f'controller {name} {c["subsysnqn"]} host {c.get("hostnqn")!r} has no owner route')
    return errors, owners


class ControllerMonitor:
    def __init__(self, interval=0.01):
        self.interval = interval
        self.samples = []
        self._stop = threading.Event()
        self._thread = threading.Thread(target=self._run, daemon=True)

    def _run(self):
        while not self._stop.is_set():
            self.samples.append((time.monotonic(), controller_snapshot()))
            self._stop.wait(self.interval)

    def start(self):
        self._thread.start()

    def stop(self):
        self._stop.set()
        self._thread.join(timeout=5)
        return self.samples


def measurement_routes(result_dir):
    evidence = json.loads((result_dir / 'measurement-read-evidence.json').read_text())
    live = (evidence.get('end') or {}).get('live_nvmeof') or {}
    return live.get('routes', []), live


def validate_fill_phase(snapshots, result_dir, archive_paths, owners):
    routes, live = measurement_routes(result_dir)
    if live.get('errors', 0) != 0:
        raise RuntimeError(f'admission live_nvmeof errors: {live.get("errors")!r}')
    best_errors = None
    best_snapshot = None
    best_owners = None
    for _, snapshot in snapshots:
        check_errors, owner_map = validate_controllers(
            snapshot, routes, archive_paths, owners, require_archive=False)
        if not check_errors:
            best_snapshot, best_owners = snapshot, owner_map
            best_errors = None
            break
        if best_errors is None or len(check_errors) < len(best_errors):
            best_errors, best_snapshot, best_owners = check_errors, snapshot, owner_map
    if best_snapshot is None or best_errors is not None:
        raise RuntimeError('fill phase controller checks failed: '
                           + '; '.join(best_errors or ['no controller samples captured']))
    return {
        'name': 'fill',
        'samples': len(snapshots),
        'controller_snapshot': best_snapshot,
        'owners': summarize_owners(best_owners),
        'routes': len(routes),
        'archive_nqns': sorted(nqn for info in best_owners.values() for nqn in info['archive']),
    }, best_owners


def gate_paths(phase_dir):
    return {
        'measurement': {
            'ready_file': str(phase_dir / 'measurement.ready'),
            'release_file': str(phase_dir / 'measurement.release'),
            'timeout_seconds': 240,
        },
        'completion': {
            'ready_file': str(phase_dir / 'measurement.complete'),
            'release_file': str(phase_dir / 'measurement.observed'),
            'timeout_seconds': 240,
        },
    }


def build_read_config(admission_config, namespace, mix, measurement_operations,
                      key_namespace_hex, gates, batch_size=32, key_sweep=False):
    config = copy.deepcopy(admission_config)
    config['namespace'] = namespace
    config['key_namespace_hex'] = key_namespace_hex
    config['workload']['mix'] = mix
    config['workload']['batch_size'] = batch_size
    config['phases'].update(
        preload=False,
        verify_existing_dataset=True,
        warmup_operations=0,
        warmup_key_sweep=False,
        aging_operations=0,
        measurement_operations=measurement_operations,
        measurement_key_sweep=key_sweep,
    )
    config['measurement_gate'] = gates['measurement']
    config['measurement_completion_gate'] = gates['completion']
    keys = config['dataset']['keys']
    value_size = max(int(config['dataset'].get('value_size', 1)), 1)
    config['limits']['max_keys'] = max(config['limits'].get('max_keys', 0), keys)
    config['limits']['max_operations'] = max(config['limits'].get('max_operations', 0), 8 * keys)
    config['limits']['max_bytes'] = max(config['limits'].get('max_bytes', 0),
                                        8 * keys * value_size)
    return config


def log_tail(path, limit=2000):
    try:
        return path.read_text(errors='replace')[-limit:]
    except OSError:
        return ''


def wait_for_marker(path, proc, timeout, log_path):
    marker = Path(path)
    deadline = time.monotonic() + timeout
    while not marker.exists():
        if proc.poll() is not None:
            raise RuntimeError(f'coordinator exited with {proc.returncode} before {marker.name}: '
                               + log_tail(log_path))
        if time.monotonic() >= deadline:
            raise RuntimeError(f'coordinator did not reach {marker.name} within {timeout}s: '
                               + log_tail(log_path))
        time.sleep(0.02)


def validate_measurement_samples(path, expected_operation):
    with path.open(newline='') as stream:
        rows = list(csv.DictReader(stream))
    measurement = [row for row in rows if row.get('phase') == 'measurement']
    errors = []
    if not measurement:
        errors.append('no measurement samples')
    bad = [row for row in measurement if row.get('outcome') not in ('ok', 'success')]
    if bad:
        errors.append(f'{len(bad)} unsuccessful measurement samples')
    operations = {}
    for row in measurement:
        operation = row.get('operation')
        operations[operation] = operations.get(operation, 0) + 1
    if operations.get(expected_operation, 0) == 0:
        errors.append(f'measurement has no {expected_operation} operations: {operations}')
    return errors, {'measurement_samples': len(measurement), 'operations': operations}


def run_gated_read_phase(phase_dir, run_config, binary, local_config, owners, archive_paths,
                         expected_operation, known_hosts, known_nqns):
    phase_dir.mkdir(parents=True, exist_ok=False)
    save_json(phase_dir / 'config.json', run_config)
    gates = gate_paths(phase_dir)
    ready = Path(gates['measurement']['ready_file'])
    release = Path(gates['measurement']['release_file'])
    complete = Path(gates['completion']['ready_file'])
    observed = Path(gates['completion']['release_file'])
    log_path = phase_dir / 'coordinator.log'
    timeout = 300
    with log_path.open('wb') as log:
        proc = subprocess.Popen(
            [str(binary), '--config', str(phase_dir / 'config.json'),
             '--output', str(phase_dir / 'result')],
            env=cloud.environment(local_config), stdout=log, stderr=subprocess.STDOUT)
        try:
            wait_for_marker(ready, proc, timeout, log_path)
            snapshot_ready = controller_snapshot()
            counters_before = archive_disk_state()
            release.touch()
            wait_for_marker(complete, proc, timeout, log_path)
            snapshot_complete = controller_snapshot()
            counters_after = archive_disk_state()
            observed.touch()
            try:
                rc = proc.wait(timeout=timeout)
            except subprocess.TimeoutExpired:
                proc.kill()
                proc.wait()
                raise RuntimeError(f'{phase_dir.name}: coordinator did not exit after the completion gate')
        except BaseException:
            if proc.poll() is None:
                proc.kill()
                proc.wait()
            raise
    if rc != 0:
        raise RuntimeError(f'{phase_dir.name}: coordinator exited {rc}: ' + log_tail(log_path))
    result = phase_dir / 'result'
    summary = json.loads((result / 'summary.json').read_text())
    if summary.get('status') != 'completed':
        raise RuntimeError(f'{phase_dir.name}: status {summary.get("status")!r}')
    routes, live = measurement_routes(result)
    errors = []
    if live.get('errors', 0) != 0:
        errors.append(f'live_nvmeof errors: {live.get("errors")!r}')
    ready_errors, ready_owners = validate_controllers(
        snapshot_ready, routes, archive_paths, owners, require_archive=True)
    errors.extend(f'after open: {error}' for error in ready_errors)
    complete_errors, complete_owners = validate_controllers(
        snapshot_complete, routes, archive_paths, owners, require_archive=True)
    errors.extend(f'after reads: {error}' for error in complete_errors)
    sample_errors, sample_summary = validate_measurement_samples(
        result / 'samples.csv', expected_operation)
    errors.extend(sample_errors)
    archive_nqns = {nqn for info in ready_owners.values() for nqn in info['archive']}
    read_results = read_counter_deltas(counters_before, counters_after)
    errors.extend(validate_archive_reads(read_results, archive_paths, archive_nqns))
    save_json(phase_dir / 'phase.json', {
        'name': phase_dir.name,
        'expected_operation': expected_operation,
        'owners': summarize_owners(ready_owners),
        'controller_snapshot': snapshot_ready,
        'controller_snapshot_after_reads': snapshot_complete,
        'archive_reads': read_results,
        'samples': sample_summary,
        'routes': len(routes),
        'archive_nqns': sorted(archive_nqns),
        'errors': errors,
    })
    if errors:
        raise RuntimeError(f'{phase_dir.name} failed: ' + '; '.join(errors))
    known_hosts.update(ready_owners)
    known_nqns.update(nqn for info in ready_owners.values() for nqn in info['current'] | info['archive'])
    return {
        'name': phase_dir.name,
        'expected_operation': expected_operation,
        'owners': summarize_owners(ready_owners),
        'controller_snapshot': snapshot_ready,
        'controller_snapshot_after_reads': snapshot_complete,
        'archive_reads': read_results,
        'samples': sample_summary,
        'routes': len(routes),
        'archive_nqns': sorted(archive_nqns),
    }


def parse_remote_overrides(raw):
    if raw is None:
        return {}
    value = json.loads(raw)
    if not isinstance(value, dict):
        raise ValueError('--remote-config-overrides must be a JSON object')
    return value


def deep_merge(target, updates):
    for key, value in updates.items():
        if isinstance(value, dict) and isinstance(target.get(key), dict):
            deep_merge(target[key], value)
        else:
            target[key] = value


def effective_archive_paths(options):
    remote = options.get('external_remote_config')
    live = remote.get('live_nvme') if isinstance(remote, dict) else None
    if not isinstance(live, dict):
        raise ValueError('prepared external_remote_config.live_nvme is missing')
    raw = live.get('archive_paths', 1)
    if raw is None:
        raw = 1
    if type(raw) is not int or not 1 <= raw <= 4:
        raise ValueError(f'archive_paths must be 1..=4, got {raw!r}')
    return raw


def configfs_inventory():
    inventory = {}
    for name in ('ports', 'subsystems', 'hosts'):
        path = NVMET_CONFIGFS / name
        try:
            inventory[name] = sorted(entry.name for entry in path.iterdir()) if path.is_dir() else []
        except OSError as error:
            inventory[name] = [f'error: {error}']
    return inventory


def run_controllers(snapshot, host_nqns, nqns):
    return {name: controller for name, controller in snapshot.get('controllers', {}).items()
            if controller.get('hostnqn') in host_nqns or controller.get('subsysnqn') in nqns}


def parse_args(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--binary', type=Path, required=True)
    parser.add_argument('--libs', type=Path, required=True)
    parser.add_argument('--output', type=Path, required=True)
    parser.add_argument('--owners', type=int, choices=(4, 16), default=16)
    parser.add_argument('--wal-prewrite', action=argparse.BooleanOptionalAction, default=True,
                        help='pre-write and sync owner WAL files before grants (default); '
                             '--no-wal-prewrite keeps fallocated, unwritten WAL extents')
    parser.add_argument('--remote-config-overrides', default=None,
                        help='JSON object deep-merged into external_remote_config before '
                             'the coordinator runs (for example {"live_nvme":{"archive_paths":2}})')
    return parser.parse_args(argv)


def local_config(token, binary, libs, fixture, owners, wal_prewrite,
                 backends=('tidehunter_nvme_tcp',)):
    """Build the local functional case from the reviewed colocated topology.

    The reviewed topology supplies cloud slice/owner mapping only. The local
    workload below is deliberately not a reviewed RDMA campaign cell. The test
    suite calls this builder, so a change here also reaches the tests.
    """
    topology = next(j for j in cloud_campaign.make_focused_matrix('nvmeof_m3_t1')
                    if j.get('owner_count') == 16 and j.get('owner_topology') == 'colocated')
    case = topology['case_id']
    job = dict(topology)
    job.update(owner_count=owners, owner_topology='colocated')
    for key in ('case_kind', 'measurement_sizing', 'device_counters', 'thread_cpu_sampling'):
        job.pop(key, None)
    job.update(selection='local_functional', backend='tidehunter_nvme_tcp', keys=owners,
               warmup_operations=0, measurement_operations=owners, concurrency=owners,
               owner_wal_geometry='research', owner_wal_file_bytes=8388608)
    now = datetime.now(timezone.utc)
    config = {'prefix': token, 'binary': str(binary), 'binary_sha256': cloud.digest(binary),
              'source_revision': 'local-functional-unsealed',
              'wal_prewrite': wal_prewrite,
              'repository_root': str(Path(__file__).resolve().parents[2]),
              'fdb_library_dir': str(libs), 'deadline_utc': (now + timedelta(seconds=600)).isoformat(),
              'fleet': {'run_id': token, 'data_root': str(fixture),
                        'coordinator': {'instance_id': 'local-client', 'address': '127.0.0.1'},
                        'nodes': [{'index': 0, 'instance_id': 'local-owner-host', 'address': '127.0.0.1'}],
                        # The reviewed M3 cells pin four lanes with 64 MiB
                        # rings, so the read charge needs over 2 GiB.
                        'client_cpus': 4, 'client_memory_mib': 4096,
                        'server_cpus': 4, 'server_memory_mib': 8192},
              'spec': {'mode': 'standard-with-live-nvmeof', 'selection': 'nvmeof_m3_t1',
                       'backends': list(backends), 'hard_deadline_seconds': 600,
                       'case_deadline_seconds': 180, 'export_reserve_seconds': 120},
              'jobs': [job]}
    return config, case, job


def main():
    args = parse_args()
    if os.geteuid() != 0:
        raise SystemExit('requires the privileged host namespace wrapper')
    overrides = parse_remote_overrides(args.remote_config_overrides)
    uptime = subprocess.check_output(['uptime'], text=True).strip()
    load = os.getloadavg()
    if max(load) >= 6:
        raise SystemExit('local functional execution requires all load averages below 6: ' + uptime)
    binary = args.binary.resolve(strict=True)
    libs = args.libs.resolve(strict=True)
    os.environ['LD_LIBRARY_PATH'] = str(libs)
    output = args.output.absolute()
    output.mkdir(mode=0o700, parents=True, exist_ok=False)
    token = 'th-' + uuid.uuid4().hex[:16]
    fixture = Path('/mnt/tidehunter-kv-comparison') / token
    fixture.mkdir(mode=0o700, parents=True)
    config, case, job = local_config(token, binary, libs, fixture, args.owners, args.wal_prewrite)
    objects = fixture / 'objects'
    objects.mkdir()
    mode = MultiownerMode(fixture, config, libs)
    controller = cloud.Controller(config, {'objects': LocalObjects(objects)}, local_mode=mode)
    mode.controller = controller
    controller.root.mkdir()
    directory = controller.root / 'cases' / case
    directory.mkdir(parents=True)
    evidence = {'scope': __doc__, 'uptime_before': uptime, 'load_before': load,
                'binary': str(binary), 'binary_sha256': cloud.digest(binary),
                'route': 'kernel NVMe/TCP leased per-owner writes; buffered kernel target reads; TCP/TLS control',
                'owner_count': args.owners, 'complete': False, 'cleanup_complete': False,
                'wal_prewrite': args.wal_prewrite, 'remote_config_overrides': overrides,
                'phases': {}, 'fixture': str(fixture), 'errors': []}
    known_hosts = set()
    known_nqns = set()
    save_json(output / 'input.json', {'config': config, 'job': job})
    kernel_before = capture_kernel_log(output / 'dmesg-before.txt', evidence['errors'])
    try:
        options = controller.prepare_tide(job, directory)
        live = options.get('external_remote_config', {}).get('live_nvme')
        if not isinstance(live, dict):
            raise RuntimeError('prepared external_remote_config has no live_nvme')
        if overrides:
            deep_merge(options['external_remote_config'], overrides)
        archive_paths = effective_archive_paths(options)
        evidence['archive_paths'] = archive_paths
        identities = live.get('owner_identities')
        if (not isinstance(identities, dict) or len(identities) != args.owners
                or len({x['host_nqn'] for x in identities.values()}) != args.owners):
            raise RuntimeError('one unique initiator identity required per owner')
        database = (options.get('external_remote_config', {}).get('storage') or {}).get('database')
        for index, owner in identities.items():
            host_nqn = owner.get('host_nqn')
            if isinstance(host_nqn, str):
                known_hosts.add(host_nqn)
            if database is not None:
                try:
                    effective = cloud_campaign.effective_live_owner(owner, database, int(index))
                    known_hosts.add(effective['host_nqn'])
                except (KeyError, TypeError, ValueError):
                    pass
        # Build a generic TCP config, then use the exact cloud admission runner.
        # The matrix job supplies only the shared slice/placement topology.
        cell = directory / 'owner-admission'
        cell.mkdir()
        selected = copy.deepcopy(options)
        selected.update(path=str(directory / 'database'), evidence=str(cell / 'read-evidence'),
                        coordinator_read_cache_bytes=0)
        template = {key: job[key] for key in ('repeat', 'case_id', 'keys', 'value_size', 'mix',
                    'concurrency', 'measurement_operations', 'warmup_operations',
                    'offered_ops_per_second', 'distribution', 'durability_tier')}
        template['backend'] = 'tidehunter_nvme_tcp'
        admission_config = cloud_campaign.make_run_config(template, cell, selected,
            config['source_revision'], cloud_campaign.M3_OWNER_ADMISSION_TIMEOUT_SECONDS)
        monitor = ControllerMonitor()
        monitor.start()
        try:
            controller.run_logical_owner_admission(job, directory, admission_config)
        finally:
            snapshots = monitor.stop()
        evidence['admission'] = json.loads((directory / 'owner-admission.json').read_text())
        fill_evidence, fill_owners = validate_fill_phase(
            snapshots, cell / 'result', archive_paths, args.owners)
        evidence['phases']['fill'] = fill_evidence
        known_hosts.update(fill_owners)
        known_nqns.update(nqn for info in fill_owners.values()
                          for nqn in info['current'] | info['archive'])
        # Read-only reopen phases use the exact key namespace and dataset that
        # the admission coordinator preloaded, so their reads hit archived data.
        admission_cell_config = json.loads((cell / 'config.json').read_text())
        manifest = json.loads((cell / 'result/manifest.json').read_text())
        key_namespace_hex = (manifest.get('run') or {}).get('run_namespace_hex')
        if not isinstance(key_namespace_hex, str) or len(key_namespace_hex) != 32:
            raise RuntimeError('admission manifest has no valid run_namespace_hex')
        dataset_keys = admission_cell_config['dataset']['keys']
        single_dir = directory / 'second-open'
        single_gates = gate_paths(single_dir)
        single_config = build_read_config(
            admission_cell_config, 'local-second-open', cloud_campaign.mix(read=100),
            4 * dataset_keys, key_namespace_hex, single_gates)
        single_evidence = run_gated_read_phase(
            single_dir, single_config, binary, config, args.owners, archive_paths,
            'read', known_hosts, known_nqns)
        evidence['phases']['single_read'] = single_evidence
        evidence['second_open'] = {
            'status': 'completed',
            'authority_database': options['path'],
            'owners_remained_live': True,
            'archive_reads': single_evidence['archive_reads'],
        }
        batch_size = min(32, dataset_keys)
        batch_operations = max(4, (4 * dataset_keys) // batch_size)
        batch_dir = directory / 'batch-open'
        batch_gates = gate_paths(batch_dir)
        batch_config = build_read_config(
            admission_cell_config, 'local-batch-open', cloud_campaign.mix(get_many=100),
            batch_operations, key_namespace_hex, batch_gates, batch_size=batch_size)
        batch_evidence = run_gated_read_phase(
            batch_dir, batch_config, binary, config, args.owners, archive_paths,
            'get_many', known_hosts, known_nqns)
        evidence['phases']['batch_read'] = batch_evidence
        slice_name, expected_limits = cloud.owner_slice_limits(config, case)
        evidence['slice'] = {'name': slice_name, 'expected_limits': expected_limits,
            'observed': cloud.command(['systemctl', 'show', slice_name,
                '--property=ControlGroup,CPUQuotaPerSecUSec,MemoryMax,MemorySwapMax,ActiveState'], timeout=10)}
        evidence['complete'] = True
    except Exception:
        evidence['errors'].append(traceback.format_exc())
    finally:
        cleanup_errors = []
        try:
            controller.stop_tide()
            evidence['cleanup_complete'] = True
        except Exception:
            evidence['errors'].append(traceback.format_exc())
        configfs = configfs_inventory()
        evidence['configfs_after'] = configfs
        if any(configfs.get(name) for name in ('ports', 'subsystems', 'hosts')):
            cleanup_errors.append(f'configfs not empty after cleanup: {configfs}')
        snapshot = controller_snapshot()
        remaining = run_controllers(snapshot, known_hosts, known_nqns)
        evidence['remaining_controllers_after_close'] = remaining
        if remaining:
            cleanup_errors.append(f'{len(remaining)} run controllers remain after close: {sorted(remaining)}')
        if cleanup_errors:
            evidence['complete'] = False
            evidence['cleanup_complete'] = False
            evidence['errors'].extend(cleanup_errors)
        if args.wal_prewrite:
            evidence['wal_prewrite_owners'] = mode.prewrite_receipts
            try:
                validate_prewrite_receipts(mode.prewrite_receipts, args.owners)
            except ValueError as error:
                evidence['complete'] = False
                evidence['errors'].append(str(error))
        kernel_after = capture_kernel_log(output / 'dmesg-after.txt', evidence['errors'])
        kernel = kernel_log_interval(kernel_before, kernel_after)
        evidence['kernel_log'] = {'before': 'dmesg-before.txt', 'after': 'dmesg-after.txt', **kernel}
        if (not kernel['complete_interval'] or kernel['io_errors_or_controller_recovery']
                or kernel.get('fatal_errors')):
            evidence['complete'] = False
            evidence['errors'].append('kernel log interval incomplete or contains errors: '
                                      + json.dumps(kernel.get('fatal_errors', [])[:5]))
        evidence['uptime_after'] = subprocess.check_output(['uptime'], text=True).strip()
        evidence['load_after'] = os.getloadavg()
        shutil.copytree(controller.root, output / 'harness-results')
        evidence['fixture_removed'] = False
        if evidence['cleanup_complete']:
            shutil.rmtree(fixture)
            evidence['fixture_removed'] = not fixture.exists()
        save_json(output / 'proof.json', evidence)
    print(json.dumps(evidence, indent=2))
    return 0 if evidence['complete'] and evidence['cleanup_complete'] else 1


if __name__ == '__main__':
    raise SystemExit(main())
