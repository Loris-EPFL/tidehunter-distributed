#!/usr/bin/env python3
"""Stage-3 cell driver: the cluster campaign and the labelled local rehearsal.

Each cell is one `kv-research` process on a fresh database and a fresh output
directory. Before a rerun, the previous output (and every local database) is
moved to `stage3/stale/<case>-attempt-<n>`; never reused. The ledger is saved
after every transition, locally and, when `--bucket-prefix` is given, to the
campaign ledger key in the bucket.

Cluster mode (default): arm A runs on the coordinator host against the two
NVMe-oF owners of the tier's `prepare_external.py` preparation; arm B runs on
the owner host, whose Local SSD holds the native database. The `kv-research`
native backend is in-process, so arm B's driver shares that host; every arm-B
record says so. Before an arm-A cell the driver installs the tier's owner
archive on each owner host, starts only the selected database's owner process
group, waits for its ready file, and copies each owner's
`ready.durability.json` to the coordinator host where the spec names it. Arm B
starts only after every owner process group is stopped. Every cell's results are
copied back to the campaign root, uploaded under the campaign prefix, and
verified by size and SHA-256 before the ledger may pass the cell: `passed`
means uploaded and verified.

In cluster mode the two tier preparations are made on the coordinator host from
`--build` and `--schema` when `--external` is absent, with the fleet's TCP
control and RDMA live-target addresses (coordinator read cache off); a retry in
the same fleet reuses them.

Each cell's coordinator directory is fresh, so the engine mints a new database
identity per cell and provisions it on the tier's owners. `kv-research` closes
without a drop and the scenario owner admits one database, so an owner that
stayed up would refuse the second identity (`owner database limit 1 reached`).
Every arm-A cell therefore runs on a freshly installed owner set: the driver
stops the owners, removes each guest root (catalogue and databases) and
reinstalls the tier's archive before it starts them. The
local rehearsal fixture cannot reach the target configfs, so it cannot prove
that path: the evidence is the CI owner-layout step's restart pass, which kills
every owner of a three-database, two-owner deployment and restarts them on the
same preparation; startup reconcile removes only each owner's own objects and
the second coordinator reopens and republishes every namespace.

Rehearsal mode (`--mode rehearsal`): every cell runs the single-host trusted TCP
ordinary-file fixture on this host. The results and the ledger entry say
`rehearsal`; the mode is not a campaign measurement.

The stage runs in the plan's phases. Phase A is one arm-B synchronous write
probe cell (`stage3_specs.probe_case`): it installs the native owner archive,
runs the cell on the owner host, and writes `stage3/probe.json` with the measured
per-write barrier rate and the projection for the eight arm-B synchronous grid
cells, so the watch sees the real cost before the grid. Phase B (`--calibrate`,
once, when `stage3/calibration.json` is absent) runs the three point cells at
total C=16 and freezes `measurement_operations = 40 s x rate` per operation
family in `stage3/calibration.json`; every later run reads that file, so the
counts never move under the grid. Phase C/D is the 72-cell grid.

Every cell also gets `resources.csv` and `resources.json` in its output: per
2 s `/proc` samples of the cell's process (CPU, RSS, VmHWM, swap, io counters)
and of each host that ran or owned the cell (`/proc/vmstat` swap,
`/sys/block/*/stat` device bytes), written with the same parser as
`proc_sampler`, the module `manual_sui` uses too, plus the cell's payload bytes
and the device-write ratio.

`--resume` skips passed cells whose config hash matches and reruns failed,
pending, invalid and interrupted ones in plan order: arm A native and
synchronous cells first, then arm B; each arm-A cell runs on a freshly
installed owner set. `--only` and
`--from` narrow the plan; unit members always run together.
"""
import argparse
import csv
import io
from pathlib import Path
import shlex
import shutil
import socket
import subprocess
import sys
import tarfile
import threading
import time
import json
import yaml

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))
sys.path.insert(0, str(HERE.parent / 'gcp-rdma'))
import campaign_ledger as ledger_module
import campaign_upload
import gcp_manual_storage
import gcp_runtime
import host_exec
import mailbox_exec
import manual_sui
import owner_lifecycle
import proc_sampler
import stage2_mechanism as mechanism
import stage3_specs

STAGE = 'stage3'
OWNER_READY_SECONDS = 120
# An owner is not the measured process: its close path tears down every live
# NVMe-oF target, then writes and syncs a shutdown proof per database. The old
# proven controller allowed 90 s for that (`cleanup_timeout`); the 30 s cell
# bound is the coordinator's own `shutdown_grace_seconds`, not the owner's.
OWNER_STOP_SECONDS = owner_lifecycle.OWNER_STOP_SECONDS
OWNER_KILL_SECONDS = owner_lifecycle.OWNER_KILL_SECONDS
TIER_ORDER = {'native': 0, 'synchronous': 1}


class CellFailure(RuntimeError):
    """A cell process failed; the record carries what did run."""

    def __init__(self, message, record):
        super().__init__(message)
        self.record = record


class WindowOutOfBand(ValueError):
    """A cell whose window cannot reach the plan's 9.1 band is invalid (9.4).

    The one allowed rescale either cannot move a floor- or cap-bound count or
    leaves the window outside 20-120 s; plan 9.9 then stops Stage 3.
    """


def quote(value):
    return shlex.quote(str(value))


def cell_label(cell):
    """What the run record states about where the drivers and the store ran."""
    if cell['arm'] == 'B':
        return ('native arm: the native backend is in-process, so the driver and '
                'the store share the owner host')
    return ('distributed arm: coordinator and callers on the coordinator host; '
            'two owners on their own hosts over RDMA NVMe-oF')


def spec_hash(path):
    return ledger_module.sha256_file(path)


def cells_for(root, *, engine_rev, sui_rev, binary_ids, spec_dir=None):
    root = Path(root)
    spec_dir = Path(spec_dir) if spec_dir else root / 'stage3' / 'spec'
    cells = []
    for case in stage3_specs.cells():
        path = spec_dir / f'{case["case_id"]}.json'
        if not path.is_file():
            raise ValueError(f'missing generated spec: {path}')
        cells.append(dict(id=case['case_id'], stage=STAGE,
                          unit=case['case_id'], arm=case['arm'], tier=case['tier'],
                          config_hash=ledger_module.config_hash(
                              spec=spec_hash(path),
                              knobs=dict(case=case, data_device=gcp_runtime.DATA_DEVICE),
                              engine_rev=engine_rev, sui_rev=sui_rev,
                              binary_ids=binary_ids),
                          path=str(path)))
    return cells


def failure_artifacts(output):
    """Every file a failed attempt did write, named under its output tree."""
    output = Path(output)
    rows = []
    for path in sorted(output.rglob('*')):
        if path.is_file() and not path.is_symlink():
            rows.append(dict(path=str(path),
                             name=path.relative_to(output).as_posix(),
                             size=path.stat().st_size,
                             sha256=ledger_module.sha256_file(path)))
    return rows


def artifacts(output):
    rows = failure_artifacts(output)
    if not (Path(output) / 'summary.json').is_file():
        raise ValueError('cell produced no summary.json')
    return rows


def archive_previous(path, stale_root, case, attempt):
    if not Path(path).exists():
        return None
    target = Path(stale_root) / f'{case}-attempt-{attempt}'
    target.parent.mkdir(parents=True, exist_ok=True)
    if target.exists():
        shutil.rmtree(target)
    shutil.move(str(path), str(target))
    return str(target)


def write_record(output, record):
    output.mkdir(parents=True, exist_ok=True)
    path = Path(output) / 'run.json'
    path.write_text(json.dumps(record, indent=2, sort_keys=True) + '\n')
    return path


class LocalRunner:
    """`kv-research` in this process's host: arm A on the coordinator and every rehearsal cell."""

    def __init__(self, *, binary, data_root, stale_root, mode='cluster', remote=None):
        self.binary = Path(binary)
        self.data_root = Path(data_root)
        self.stale_root = Path(stale_root)
        self.mode = mode
        self.remote = remote

    def run(self, cell, *, output, attempt, timeout=stage3_specs.DEFAULT_CELL_TIMEOUT,
            watchers=()):
        database = self.data_root / 'stage3' / 'db' / cell['id']
        archived = archive_previous(database, self.stale_root, cell['id'] + '-db', attempt)
        command = [str(self.binary), '--config', cell['path'], '--output', str(output)]
        sampler = proc_sampler.Sampler(self.remote)
        for host, pid, role in watchers:
            sampler.watch_host(host, pid, role)
        # The measurement window is binary-gated: the driver answers each ready
        # marker with its release, so the window is never inferred from rows.
        gates = mechanism.LocalGates(cell['path'])
        gates.prepare()
        started = time.time_ns()
        begun = time.monotonic()
        process = subprocess.Popen(command, stdout=subprocess.PIPE,
                                   stderr=subprocess.PIPE, text=True)
        gate_stop = threading.Event()
        gate_thread = threading.Thread(target=gates.run, args=(gate_stop,), daemon=True)
        gate_thread.start()
        sampler.watch_local(process.pid, 'coordinator' if cell['arm'] == 'A' else 'store')
        sampler.start()
        try:
            stdout, stderr = process.communicate(timeout=timeout)
        except subprocess.TimeoutExpired:
            process.kill()
            stdout, stderr = process.communicate()
            sampler.stop()
            resources = sampler.write(output, case=cell['id'], mode=self.mode,
                                      label=cell_label(cell))
            raise CellFailure(f'cell exceeded {timeout} s', self.record(
                cell, output, command, None, started, archived, stdout=stdout,
                stderr=stderr, resources=resources, stop=self.stop_record(
                    process, begun, forced=True))) from None
        finally:
            gate_stop.set()
            gate_thread.join(timeout=5)
        sampler.stop()
        resources = sampler.write(output, case=cell['id'], mode=self.mode,
                                  label=cell_label(cell))
        record = self.record(cell, output, command, process.returncode, started,
                             archived, stdout=stdout, stderr=stderr,
                             resources=resources, stop=self.stop_record(process, begun))
        if process.returncode != 0:
            raise CellFailure(f'exit {process.returncode}: {record["stderr_tail"]}', record)
        collect_evidence(database / 'evidence', output / 'evidence')
        return record

    def stop_record(self, process, begun, *, forced=False):
        """The cell process's exit code and the time it took to close.

        A process the driver had to kill after its bound is a failed stop, never
        a clean one. The exit code is the real one the child returned.
        """
        return dict(process='coordinator', signal='SIGKILL' if forced else None,
                    grace_seconds=stage3_specs.SHUTDOWN_GRACE_SECONDS,
                    duration_seconds=round(time.monotonic() - begun, 3),
                    forced=forced, still_alive=process.poll() is None,
                    exit_code=process.returncode)

    def record(self, cell, output, command, exit_code, started, archived, *,
               stdout=None, stderr=None, resources=None, stop=None):
        return dict(cell=cell['id'], mode=self.mode, execution='local',
                    label=cell_label(cell), resources=resources,
                    host=socket.gethostname(), client_host=socket.gethostname(),
                    store_host=socket.gethostname(), command=command,
                    exit_code=exit_code, stop=stop, started_unix_ns=started,
                    finished_unix_ns=time.time_ns(), archived_database=archived,
                    database=str(self.data_root / 'stage3' / 'db' / cell['id']),
                    output=str(output),
                    stdout_tail=(stdout or '')[-4000:], stderr_tail=(stderr or '')[-4000:])


class HostRunner:
    """`kv-research` on one cluster host; the output tree is copied back here."""

    def __init__(self, *, remote, host, binary, data_root, mode='cluster'):
        self.remote = remote
        self.host = host
        self.binary = Path(binary)
        self.data_root = Path(data_root)
        self.mode = mode

    def _pid(self, remote_spec):
        """The newest process whose command line names this cell's spec."""
        deadline = time.monotonic() + 30
        while time.monotonic() < deadline:
            code, out, _ = self.remote.shell(
                self.host, f'pgrep -n -f -- {quote(str(remote_spec))}', check=False)
            if code == 0:
                text = out.decode().strip()
                if text.isdigit():
                    return int(text)
            time.sleep(0.1)
        return None

    def run(self, cell, *, output, attempt, timeout=stage3_specs.DEFAULT_CELL_TIMEOUT,
            watchers=()):
        spec = Path(cell['path']).read_bytes()
        remote_spec = self.data_root / 'stage3' / 'spec' / f'{cell["id"]}.json'
        database = self.data_root / 'stage3' / 'db' / cell['id']
        remote_output = self.data_root / 'stage3' / 'out' / cell['id']
        self.remote.shell(self.host,
                          f'rm -rf {quote(database)} {quote(remote_output)} && '
                          f'mkdir -p {quote(remote_spec.parent)} {quote(remote_output)}')
        self.remote.shell(self.host, f'cat > {quote(remote_spec)}', stdin=spec)
        command = [str(self.binary), '--config', str(remote_spec),
                   '--output', str(remote_output)]
        result = {}

        def call():
            result['value'] = self.remote.shell(
                self.host, ' '.join(quote(part) for part in command), check=False)

        gates = mechanism.RemoteGates(cell['path'], self.remote, self.host)
        gates.prepare()
        thread = threading.Thread(target=call, daemon=True)
        sampler = proc_sampler.Sampler(self.remote)
        started = time.time_ns()
        begun = time.monotonic()
        thread.start()
        gate_stop = threading.Event()
        gate_thread = threading.Thread(target=gates.run, args=(gate_stop,), daemon=True)
        gate_thread.start()
        pid = self._pid(remote_spec)
        if pid is not None:
            sampler.watch_host(self.host, pid, 'store')
        sampler.start()
        thread.join(timeout)
        timed_out = thread.is_alive()
        if timed_out and pid is not None:
            self.remote.shell(self.host, f'kill -KILL {pid}', check=False)
            thread.join(60)
        gate_stop.set()
        gate_thread.join(timeout=5)
        sampler.stop()
        if timed_out:
            resources = sampler.write(output, case=cell['id'], mode=self.mode,
                                      label=cell_label(cell))
            raise CellFailure(
                f'{self.host}: cell exceeded {timeout} s', dict(
                    cell=cell['id'], mode=self.mode, execution='host',
                    label=cell_label(cell), resources=resources, host=self.host,
                    client_host=self.host, store_host=self.host, command=command,
                    sampled_pid=pid, exit_code=None, stop=dict(
                        process='coordinator', signal='SIGKILL',
                        grace_seconds=stage3_specs.SHUTDOWN_GRACE_SECONDS,
                        duration_seconds=round(time.monotonic() - begun, 3),
                        forced=True, still_alive=thread.is_alive(), exit_code=None),
                    started_unix_ns=started,
                    finished_unix_ns=time.time_ns(), archived_database='remote-fresh',
                    database=str(database), output=str(remote_output),
                    local_output=str(output), timeout_seconds=timeout,
                    stdout_tail='', stderr_tail='cell timed out; the process was killed'))
        code, out, err = result['value']
        record = dict(cell=cell['id'], mode=self.mode, execution='host',
                      label=cell_label(cell), resources=None, host=self.host,
                      client_host=self.host, store_host=self.host, command=command,
                      sampled_pid=pid, exit_code=code, stop=dict(
                          process='coordinator', signal=None,
                          grace_seconds=stage3_specs.SHUTDOWN_GRACE_SECONDS,
                          duration_seconds=round(time.monotonic() - begun, 3),
                          forced=False, still_alive=False, exit_code=code),
                      started_unix_ns=started,
                      finished_unix_ns=time.time_ns(), archived_database='remote-fresh',
                      database=str(database), output=str(remote_output),
                      local_output=str(output),
                      stdout_tail=out.decode(errors='replace')[-4000:],
                      stderr_tail=err.decode(errors='replace')[-4000:])
        if code != 0:
            raise CellFailure(f'{self.host}: exit {code}: {record["stderr_tail"]}', record)
        self.remote.shell(
            self.host, f'if [ -d {quote(database / "evidence")} ]; then '
                       f'mv {quote(database / "evidence")} {quote(remote_output / "evidence")}; fi')
        archive = self.remote.run(
            self.host, f'tar -czf - -C {quote(remote_output)} .')[1]
        extract_archive(archive, output)
        # Written after the copy-back so the payload bytes are in the output tree.
        resources = sampler.write(output, case=cell['id'], mode=self.mode,
                                  label=cell_label(cell))
        record['resources'] = resources
        return record


def collect_evidence(source, target):
    """Move the backend's read-evidence export into the uploaded output tree."""
    if Path(source).is_dir():
        shutil.move(str(source), str(target))
    return Path(target)


def extract_archive(data, target):
    """Extract a regular-file-only tar held in memory under `target`."""
    target = Path(target)
    target.mkdir(parents=True, exist_ok=True)
    with tarfile.open(fileobj=io.BytesIO(data), mode='r:gz') as archive:
        for member in archive.getmembers():
            relative = Path(member.name)
            if (relative.is_absolute() or '..' in relative.parts
                    or not (member.isfile() or member.isdir())):
                raise ValueError(f'unsafe archive member: {member.name}')
        if hasattr(tarfile, 'data_filter'):
            archive.extractall(target, filter='data')
        else:
            archive.extractall(target)
    return target


class Bucket:
    """Verified artifact upload under the campaign prefix; passed means uploaded."""

    def __init__(self, objects, prefix):
        self.objects = objects
        self.prefix = prefix
        self.evidence = campaign_upload.Evidence(objects, prefix)
        self.ledger_store = self.evidence.ledger_store

    def key(self):
        return self.evidence.ledger_key

    def publish_file(self, cell_id, path, attempt=1):
        """Upload one compact file and verify the stored size and SHA-256."""
        path = Path(path)
        row = campaign_upload.artifact(path, path.name)
        receipts = self.evidence.upload([row], stage=STAGE, cell_id=cell_id,
                                        attempt=attempt)
        return receipts[0]['key']

    def publish(self, case_id, produced, output, attempt=1):
        for artifact in produced:
            artifact['name'] = Path(artifact['path']).relative_to(output).as_posix()
        receipts = self.evidence.upload(produced, stage=STAGE, cell_id=case_id,
                                        attempt=attempt)
        keys = {row['path']: row['key'] for row in receipts}
        for artifact in produced:
            artifact['key'] = keys[artifact['path']]
        return produced

    def save(self, ledger):
        return self.evidence.save(ledger)[0]

    def merge(self, ledger):
        """Read the campaign ledger so a resume on another host starts from it."""
        return self.evidence.merge(ledger)


class Owners:
    """The stage-3 owner process groups of one tier's external preparation."""

    def __init__(self, remote, preparations, *, root, guest_root,
                 cleanup_root=None):
        self.remote = remote
        self.preparations = preparations
        self.root = Path(root)
        self.guest_root = Path(guest_root)
        self.cleanup_root = Path(cleanup_root) if cleanup_root else None
        self.active = None
        self.installed = None
        self.namespaces = {}
        self.receipts = []
        self.stops = []
        self.cleanups = []

    def _previous_owners(self, host):
        """`(pid, pidfile)` of owners of an earlier installation still alive."""
        script = owner_lifecycle.PREVIOUS_OWNERS_SCRIPT
        code, out, err = self.remote.shell(
            host, f'sh -c {quote(script)} -- {quote(self.guest_root)}', check=False)
        if code != 0:
            raise ValueError(f'{host}: cannot check for a previous owner: '
                             f'{err.decode(errors="replace")[-300:]}')
        found = []
        for line in out.decode().splitlines():
            parts = line.split()
            if len(parts) != 2 or not parts[0].isdigit():
                continue
            pid = int(parts[0])
            command = self.remote.read_bytes(host, f'/proc/{pid}/cmdline')
            if (str(self.guest_root).encode() not in command
                    and b'--experimental-storage-node' not in command):
                continue
            found.append((pid, parts[1]))
        return found

    def _stop_previous(self, host):
        """Never delete a guest root under a live owner of an earlier install."""
        records = []
        for pid, pidfile in self._previous_owners(host):
            record = owner_lifecycle.stop_owner(
                self.remote, host=host, pid=pid, process_group=pid,
                source='previous install', grace=OWNER_STOP_SECONDS,
                kill_grace=OWNER_KILL_SECONDS)
            record['pidfile'] = pidfile
            records.append(record)
            if record['still_alive']:
                self.stops.extend(records)
                raise ValueError(f'{host}: previous owner {pid} is still alive; '
                                 'refusing to remove its guest root')
        self.stops.extend(records)
        return records

    def _install(self, prepared):
        for record in prepared['manifest']['hosts']:
            archive = Path(record['archive'])
            if ledger_module.sha256_file(archive) != record['archive_sha256']:
                raise ValueError(f'owner archive changed after preparation: {archive}')
            host = record['host']
            self._stop_previous(host)
            self.remote.shell(host, f'rm -rf {quote(self.guest_root)} && '
                                    f'mkdir -p {quote(self.guest_root)}')
            self.remote.shell(host, f'tar -xzf - -C {quote(self.guest_root)}',
                              stdin=archive.read_bytes())
            self.remote.shell(host, f'chmod +x {quote(self.guest_root / "storage-node")}')

    def _verify(self, prepared):
        """The selected commands start the selected database's owners.

        `prepare_external.py` writes one command and one ready file per host in
        database order, so the database's index selects them. Its launch file's
        `listen` address must be that database's endpoint for the partition.
        """
        index = prepared['index']
        addresses = {endpoint['partition']: endpoint['address']
                     for endpoint in prepared['document']['endpoints']}
        for record in prepared['manifest']['hosts']:
            command = record['commands'][index]
            launch = Path(command[2])
            try:
                local = prepared['directory'] / launch.relative_to(self.guest_root)
            except ValueError:
                raise ValueError(f'owner command is outside the guest root: {launch}') from None
            listen = yaml.safe_load(local.read_text())['listen']
            if listen != addresses[record['partition']]:
                raise ValueError(
                    f'owner command for partition {record["partition"]} listens on '
                    f'{listen}, not {addresses[record["partition"]]}')

    def install(self, tier):
        """Put one tier's owner archive on its hosts without starting a process."""
        if self.installed == tier:
            return self.preparations[tier]
        failures = self.stop()
        if failures:
            raise ValueError('owner stop or configfs cleanup failed on '
                             + ', '.join(sorted(set(failures)))
                             + '; refusing to install the next tier')
        prepared = self.preparations[tier]
        self._verify(prepared)
        self._install(prepared)
        self.installed = tier
        return prepared

    def watchers(self):
        """`(host, pid, role)` for the running owner processes."""
        return [(host, entry['pid'], 'owner')
                for host, entry in self.namespaces.items()
                if not entry.get('stopped')]

    def cleanup(self, *, required=True):
        """Remove every tidehunter-prefixed configfs object on each owner host."""
        hosts = sorted({record['host']
                        for prepared in self.preparations.values()
                        for record in prepared['manifest']['hosts']})
        records = owner_lifecycle.cleanup_hosts(
            self.remote, hosts, root=self.cleanup_root)
        self.cleanups.extend(records)
        failed = [row['host'] for row in records if not row['complete']]
        if failed and required:
            raise ValueError('owner configfs cleanup failed on '
                             + ', '.join(sorted(failed)))
        return failed

    def reset(self, tier):
        """Meet the next arm-A cell with an empty owner root.

        Every cell's coordinator mints a new database identity, an owner keeps
        every provisioned database in its persisted catalogue, `kv-research`
        closes without a drop and the preparation admits `max_databases=1`.
        A running owner therefore cannot take the next cell's database; stop
        it, remove the guest root `install` reinstalls, and start it again.
        """
        failures = self.stop()
        if failures:
            raise ValueError('owner stop or configfs cleanup failed on '
                             + ', '.join(sorted(set(failures)))
                             + '; refusing to reset the owner root')
        self.installed = None
        return self.start(tier)

    def start(self, tier):
        if self.active == tier:
            return self.receipts
        prepared = self.install(tier)
        # The previous cell may have died before its owner teardown. This gate
        # runs after its owners are stopped and before this cell's owners start.
        self.cleanup()
        index = prepared['index']
        # Published per host as it starts, so a partial start is still stopped.
        self.namespaces = {}
        for record in prepared['manifest']['hosts']:
            host = record['host']
            command = record['commands'][index]
            partition = record['partition']
            pidfile = self.guest_root / f'owner-{partition}.pid'
            log = self.guest_root / f'owner-{partition}.log'
            quoted = ' '.join(quote(part) for part in command)
            self.remote.shell(host, f'cd {quote(self.guest_root)} && '
                                    f'setsid sh -c {quote(f"echo $$ > {pidfile}; exec {quoted}")} '
                                    f'</dev/null >>{quote(log)} 2>&1 &')
            deadline = time.monotonic() + 30
            while not self.remote.exists(host, pidfile):
                if time.monotonic() > deadline:
                    raise manual_sui.LaunchError(f'{host}: owner did not publish a PID')
                time.sleep(0.1)
            pid = int(self.remote.read_bytes(host, pidfile).strip())
            self.namespaces[host] = dict(partition=partition, command=command, pid=pid,
                                         process_group=pid, log=str(log), stopped=False,
                                         stop=record['stop_files'][index])
        for record in prepared['manifest']['hosts']:
            ready = record['ready_files'][index]
            deadline = time.monotonic() + OWNER_READY_SECONDS
            while not self.remote.exists(record['host'], ready):
                if time.monotonic() > deadline:
                    raise manual_sui.LaunchError(f'{record["host"]}: owner readiness expired')
                time.sleep(0.2)
        self.active = tier
        self.receipts = self._copy_receipts(prepared)
        return self.receipts

    def _copy_receipts(self, prepared):
        index = prepared['index']
        rows = []
        for record in prepared['manifest']['hosts']:
            host = record['host']
            partition = record['partition']
            published = str(record['ready_files'][index]) + '.durability.json'
            data = self.remote.read_bytes(host, published)
            receipt = json.loads(data)
            # The owner publishes its own PID; a receipt from another
            # incarnation (a stale ready file) carries a different one. The
            # launch nonce is optional, so an empty one is the declared value.
            started = (self.namespaces.get(host) or {}).get('pid')
            if (receipt.get('partition') != partition
                    or receipt.get('durability', {}).get('tier') != self.active
                    or receipt.get('pid') != started):
                raise ValueError(f'{host}: owner receipt differs from the '
                                 'partition, tier or running incarnation')
            target = stage3_specs.receipt_path(self.root, self.active, partition)
            target.parent.mkdir(parents=True, exist_ok=True)
            target.write_bytes(data)
            rows.append(dict(host=host, partition=partition, published=published,
                             path=str(target), sha256=ledger_module.sha256_bytes(data),
                             launch_nonce=receipt.get('launch_nonce', '')))
        return rows

    def stop(self):
        """Close every owner group with the declared owner grace.

        The engine leaves `serve` when its typed stop marker appears, then tears
        down every live target and syncs a shutdown proof per database; the
        grace covers that path. A group still alive after it gets SIGTERM, then
        SIGKILL, and a forced kill is a failed stop, never a clean one. A
        detached owner is reaped by init, so its exit code is not readable;
        the record names the signal, the wait and whether it survived.
        """
        failures = []
        for host, entry in self.namespaces.items():
            if entry.get('stopped'):
                continue
            record = owner_lifecycle.stop_owner(
                self.remote, host=host, pid=entry['pid'],
                process_group=entry['process_group'], stop_path=entry.get('stop'),
                partition=entry['partition'], grace=OWNER_STOP_SECONDS,
                kill_grace=OWNER_KILL_SECONDS)
            entry['stopped'] = not record['still_alive']
            self.stops.append(record)
            if not entry['stopped']:
                failures.append(host)
        survivors = sorted(set(failures))
        if survivors:
            for host in survivors:
                self.cleanups.append(dict(
                    host=host, root=str(self.cleanup_root) if self.cleanup_root
                    else owner_lifecycle.CONFIGFS,
                    prefix=owner_lifecycle.NQN_PREFIX, before=[], removed=[],
                    remains=[], unavailable=False, complete=False, exit_code=None,
                    error='owner still alive; cleanup refused'))
        else:
            failures.extend(self.cleanup(required=False))
        self.active = None if not failures else self.active
        return failures

    def forced(self, since=0):
        """Hosts whose stop since `since` needed SIGKILL; that is a failure."""
        return [row['host'] for row in self.stops[since:] if row.get('forced')]


ARM_B_SYNCHRONOUS_CELLS = 8
CALIBRATION_FAMILIES = stage3_specs.FAMILIES


def calibration_case(family, tier):
    """Plan section 9.4: one point cell of the family at total C=16 per tier.

    The tier is calibrated, not assumed: Synchronous acknowledges on the disk,
    so its rate is not the Native rate and a Native count would overrun the
    cell bound on a Synchronous write family.
    """
    return dict(case_id=f'S3-CAL-{family}-c16-{tier}', arm='A', mix=family, size=8192,
                distribution='uniform', tier=tier, concurrency=16, batch=None,
                cache=stage3_specs.GRID_CACHE_ENTRIES, reference=False)


def write_calibration_specs(root, *, external):
    root = Path(root)
    written = []
    for tier in stage3_specs.TIERS:
        for family in CALIBRATION_FAMILIES:
            case = calibration_case(family, tier)
            written.append((case, stage3_specs.write_one(
                root / 'stage3' / 'calibration' / 'spec' / f'{case["case_id"]}.json',
                stage3_specs.run_config(
                    case, root, external=external,
                    measurement_operations=stage3_specs.PILOT_OPERATIONS))))
    return written


def entry_identity(path, *, knobs, engine_rev, sui_rev, binary_ids):
    # The placement is part of the identity: a cell that passed with its data
    # on the boot disk is not the same measurement as one on the local SSD.
    return ledger_module.config_hash(spec=spec_hash(path),
                                     knobs=dict(knobs, data_device=gcp_runtime.DATA_DEVICE),
                                     engine_rev=engine_rev, sui_rev=sui_rev,
                                     binary_ids=binary_ids)


def phase_cell(*, path, case, identity, group):
    return dict(id=case['case_id'], stage=STAGE, unit=group, arm=case['arm'],
                tier=case['tier'], config_hash=identity, path=str(path))


def run_phase_cell(cell, runner, *, root, ledger, bucket, stale_root, timeout,
                   watchers=(), stops=(), cleanups=(), allow_local_ledger=False):
    """One phase-A/B cell under the same ledger and upload rules as the grid."""
    if bucket is None and not allow_local_ledger:
        raise ValueError('a passed cell needs a verified evidence upload; '
                         'add --bucket-prefix, or --allow-local-ledger for a rehearsal')
    entry = ledger.begin(stage=STAGE, cell_id=cell['id'],
                         config_hash=cell['config_hash'], unit=cell['unit'],
                         start_from='fresh')
    save(ledger, bucket)
    output = Path(root) / 'stage3' / cell['unit'] / 'out' / cell['id']
    try:
        produced = run_cell(cell, runner, output=output, stale_root=stale_root,
                            attempt=entry['attempts'], timeout=timeout, watchers=watchers,
                            stops=stops, cleanups=cleanups)
        if bucket is not None:
            bucket.publish(cell['id'], produced, output, attempt=entry['attempts'])
            ledger.mark_passed(entry, produced, store=bucket.ledger_store)
        else:
            campaign_upload.pass_local(ledger, entry, produced)
        save(ledger, bucket)
    except Exception as error:
        # A failed phase cell uploads what it did write before the ledger says
        # failed, so the fleet DELETE cannot destroy the only copy.
        write_lifecycle(output, stops=stops, cleanups=cleanups)
        ledger.fail(entry, error)
        if bucket is not None:
            bucket.evidence.persist_failure(entry, failure_artifacts(output), error)
        save(ledger, bucket)
        raise
    return output


def preflight(output, *, cell):
    """Fail at the first cell when a parsed column or key is renamed.

    It runs the same parsers as the verdicts: the gate counter over
    `samples.csv`, the manifest keys `verify` reads and the summary's realized
    mix. The probe and the calibration cells run before the grid, so a renamed
    field is named here, not in cell 40.
    """
    problems = mechanism.preflight(output)
    if problems:
        raise ValueError(f'{cell} preflight: ' + '; '.join(problems))


def run_probe(*, path, identity, runner, owners, root, ledger, bucket, timeout,
              allow_local_ledger=False):
    """Phase A: one arm-B synchronous write cell before anything else runs."""
    cell = phase_cell(path=path, case=stage3_specs.probe_case(), identity=identity,
                      group='probe')
    # Arm B only needs the storage binary on its host; the native archive is the
    # one the first grid tier uses, so it is installed once, not twice.
    owners.install('native')
    output = run_phase_cell(cell, runner, root=root, ledger=ledger, bucket=bucket,
                            stale_root=Path(root) / 'stage3' / 'stale', timeout=timeout,
                            allow_local_ledger=allow_local_ledger)
    preflight(output, cell=cell['id'])
    totals = proc_sampler.sample_totals(output / 'samples.csv')
    record = json.loads((output / 'run.json').read_text())
    return dict(cell=cell['id'], host=record.get('host'), output=str(output),
                wall_seconds=(record['finished_unix_ns'] - record['started_unix_ns']) / 1e9,
                measurement_calls=totals['calls'],
                measurement_window_seconds=totals['window_seconds'],
                calls_per_second=totals['calls_per_second'],
                preload_seconds=max(0.0, (record['finished_unix_ns']
                                          - record['started_unix_ns']) / 1e9
                                    - totals['window_seconds']))


def projection(measurements, counts, *, counts_source):
    """What one probe cell predicts for the synchronous arm-B grid cells.

    The probe is an arm-B `synchronous` write cell, so its projection uses the
    `synchronous` write count; the Native count is a different freeze.
    """
    rate = measurements['calls_per_second']
    value = dict(measurements, counts_source=counts_source,
                 grid_measurement_operations=counts['synchronous']['write'],
                 arm_b_synchronous_cells_in_plan=ARM_B_SYNCHRONOUS_CELLS,
                 note=('arm B is one in-process native database with a per-write WAL '
                       'barrier; the projection replaces the probe measurement window '
                       'by 1.1 x the frozen synchronous write count at the measured rate '
                       'and keeps the measured preload time'))
    if not rate:
        value['error'] = 'the probe measurement window was empty'
        return value
    grid_calls = counts['synchronous']['write'] * (1 + stage3_specs.WARMUP_FRACTION)
    value['projected_grid_cell_seconds'] = (
        measurements['preload_seconds'] + grid_calls / rate)
    value['projected_arm_b_synchronous_seconds'] = (
        value['projected_grid_cell_seconds'] * ARM_B_SYNCHRONOUS_CELLS)
    return value


def calibrate(*, root, runner, owners, ledger, bucket, external, identity_for,
              timeout, allow_local_ledger=False):
    """Phase B: one sustained pilot per family and tier, then the frozen counts."""
    root = Path(root)
    paths = write_calibration_specs(root, external=external)
    rates, cells = {}, []
    for case, path in paths:
        tier, family = case['tier'], case['mix']
        cell = phase_cell(path=path, case=case, group='calibration',
                          identity=identity_for(path, dict(calibration=f'{tier}-{family}')))
        # One fresh database per cell on an owner set that admits one database.
        before = len(owners.stops)
        cleanups_before = len(owners.cleanups)
        owners.reset(tier)
        forced = owners.forced(before)
        if forced:
            raise ValueError('owner stop needed a forced kill on '
                             + ', '.join(sorted(forced)))
        output = run_phase_cell(cell, runner, root=root, ledger=ledger, bucket=bucket,
                                stale_root=root / 'stage3' / 'stale', timeout=timeout,
                                watchers=owners.watchers(),
                                stops=owners.stops[before:],
                                cleanups=owners.cleanups[cleanups_before:],
                                allow_local_ledger=allow_local_ledger)
        preflight(output, cell=cell['id'])
        totals = proc_sampler.sample_totals(output / 'samples.csv')
        if not totals['calls'] or not totals['window_seconds']:
            raise ValueError(f'{cell["id"]}: the pilot measured no calls')
        rate = totals['calls'] / totals['window_seconds']
        rates.setdefault(tier, {})[family] = rate
        cells.append(dict(cell=cell['id'], tier=tier, family=family,
                          keys_per_call=stage3_specs.KEYS_PER_CALL[family],
                          measurement_calls=totals['calls'],
                          measurement_window_seconds=totals['window_seconds'],
                          calls_per_second=rate,
                          expected_window_seconds=stage3_specs.WINDOW_SECONDS))
    counts = stage3_specs.calibration_counts(rates)
    lowered = {tier: [family for family, count in families.items()
                      if count < stage3_specs.FLOOR]
               for tier, families in counts.items()}
    document = dict(schema=2, window_seconds=stage3_specs.WINDOW_SECONDS,
                    pilot_operations=stage3_specs.PILOT_OPERATIONS,
                    family_rates=rates, counts=counts,
                    floor_lowered=lowered,
                    floor_reason='floor lowered to keep the plan 9.1 band',
                    cells=cells)
    path = root / 'stage3' / 'calibration.json'
    path.write_text(json.dumps(document, indent=2, sort_keys=True) + '\n')
    if bucket is not None:
        bucket.publish_file('calibration', path)
    return counts


def write_projection(root, bucket, document):
    root = Path(root)
    path = root / 'stage3' / 'probe.json'
    path.write_text(json.dumps(document, indent=2, sort_keys=True) + '\n')
    if bucket is not None:
        bucket.publish_file('probe', path)
    return path


def schedule(cells):
    """Arm A before arm B; every arm-A cell gets a fresh owner installation."""
    return sorted(cells, key=lambda cell: (cell.get('arm') == 'B',
                                           TIER_ORDER[cell['tier']]))


def run_cell(cell, runner, *, output, stale_root, attempt, timeout=None, watchers=(),
             stops=(), cleanups=()):
    """Run one cell from a fresh database and output; return its artifacts."""
    if timeout is None:
        timeout = stage3_specs.cell_timeout(cell['path'])
    archive_previous(output, stale_root, cell['id'], attempt)
    try:
        record = runner.run(cell, output=output, attempt=attempt, timeout=timeout,
                            watchers=watchers)
    except CellFailure as error:
        write_record(output, dict(error.record, failure=str(error)))
        write_lifecycle(Path(output), stops=stops, cleanups=cleanups)
        raise
    write_record(output, record)
    write_lifecycle(Path(output), stops=stops, cleanups=cleanups)
    return artifacts(output)


def write_lifecycle(output, *, stops=(), cleanups=()):
    """Owner closes and between-cell cleanups travel with the cell they gate."""
    if stops:
        write_stops(Path(output) / 'owner-stops.json', stops)
    if cleanups:
        write_stops(Path(output) / 'owner-cleanup.json', cleanups)


def write_rescale(output, record):
    """Plan 9.4 step 4 evidence: both attempts, the count and the reason."""
    path = Path(output) / 'rescale.json'
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(record, indent=2, sort_keys=True) + '\n')
    return path


def is_reference(cell):
    """The plan 9.3 cache-on reference pair (S3-C1, S3-C2, value cache 1,000)."""
    return stage3_specs.declared_cache(cell['id']) >= stage3_specs.REFERENCE_CACHE_ENTRIES


def cap_bound(rescale):
    """The call ceiling is what binds this cell's count, not a floor or a byte cap."""
    return max(rescale['count'], rescale['scaled']) >= stage3_specs.CEILING


def measure_window(output):
    """The measurement window of one finished cell, from its own samples."""
    return proc_sampler.sample_totals(Path(output) / 'samples.csv')['window_seconds']


def run_campaign(cells, *, local, root, ledger, remote=None, owners=None, bucket=None,
                 only=None, from_=None, stop_on_failure=True, timeout=None,
                 allow_local_ledger=False):
    if bucket is None and not allow_local_ledger:
        raise ValueError('a passed cell needs a verified evidence upload; '
                         'add --bucket-prefix, or --allow-local-ledger for a rehearsal')
    root = Path(root)
    ledger.path = Path(ledger.path) if ledger.path else root / 'campaign-ledger.json'
    stale_root = root / 'stage3' / 'stale'
    planned = schedule(ledger_module.plan(list(cells), ledger, only=only, from_=from_))
    if local.remote is None and owners is not None:
        # Owner processes are sampled through the same SSH callback.
        local.remote = owners.remote
    results = []
    try:
        for cell in planned:
            entry = ledger.begin(stage=cell['stage'], cell_id=cell['id'],
                                 config_hash=cell['config_hash'], unit=cell.get('unit'),
                                 start_from='fresh')
            save(ledger, bucket)
            runner = local if cell['arm'] == 'A' else remote
            if runner is None and local.mode == 'rehearsal':
                runner = local
            output = root / 'stage3' / 'out' / cell['id']
            before = len(owners.stops) if owners is not None else 0
            cleanups_before = len(owners.cleanups) if owners is not None else 0

            def gate_owners(cell):
                """The per-attempt owner gate: stop, wipe the root, start again.

                Every arm-A attempt mints a new database identity and the
                scenario owner admits one database, so a rescale's rerun needs
                the same reset the first attempt got; a forced stop fails it.
                """
                if owners is None:
                    return ()
                if cell['arm'] == 'B':
                    owners.stop()
                else:
                    owners.reset(cell['tier'])
                forced = owners.forced(before)
                if forced:
                    raise ValueError('owner stop needed a forced kill on '
                                     + ', '.join(sorted(forced)))
                return owners.watchers() if cell['arm'] == 'A' else ()

            try:
                if runner is None:
                    raise ValueError(f'arm {cell["arm"]} cell {cell["id"]} has no runner')
                watchers = gate_owners(cell)
                produced = run_cell(
                    cell, runner, output=output, stale_root=stale_root,
                    attempt=entry['attempts'], timeout=timeout,
                    watchers=watchers,
                    stops=owners.stops[before:] if owners is not None else (),
                    cleanups=(owners.cleanups[cleanups_before:]
                              if owners is not None else ()))
                # Plan 9.4 step 4: one rescale of a cell whose own measured
                # window left the 9.1 band. The attempt that left the band is
                # published and recorded as superseded, never passed. A cell
                # that still cannot reach the band is invalid and Stage 3 stops
                # (plan 9.9), and so is a cell whose bounded count cannot move.
                rescale = stage3_specs.rescale_for(cell, measure_window(output))
                if rescale is not None:
                    write_rescale(output, rescale)
                    # The record is written after run_cell scanned the
                    # evidence; re-scan so it is published and verified.
                    produced = artifacts(output)
                    if not rescale['rerun']:
                        # The floor or a cap already binds: a second identical
                        # attempt measures the same cell. The cache-on reference
                        # pair is the one labelled exception (plan 9.3) when the
                        # call ceiling is what binds; anything else is invalid.
                        if not (is_reference(cell) and cap_bound(rescale)):
                            raise WindowOutOfBand(rescale['reason'])
                        rescale['band_exception'] = (
                            'cache-on reference, window below 20 s by the call ceiling')
                        write_rescale(output, rescale)
                        produced = artifacts(output)
                        entry['band_exception'] = rescale['band_exception']
                        rescale = None
                    if rescale is not None:
                        if bucket is not None:
                            bucket.publish(cell['id'], produced, output,
                                           attempt=entry['attempts'])
                        ledger.supersede(entry, rescale['reason'],
                                         count=rescale['count'], window=rescale['window'],
                                         scaled=rescale['scaled'])
                        save(ledger, bucket)
                        cell = dict(cell, path=rescale['path'])
                        entry = ledger.begin(stage=cell['stage'], cell_id=cell['id'],
                                             config_hash=cell['config_hash'],
                                             unit=cell.get('unit'), start_from='fresh')
                        save(ledger, bucket)
                        watchers = gate_owners(cell)
                        produced = run_cell(
                            cell, runner, output=output, stale_root=stale_root,
                            attempt=entry['attempts'], timeout=timeout,
                            watchers=watchers,
                            stops=owners.stops[before:] if owners is not None else (),
                            cleanups=(owners.cleanups[cleanups_before:]
                                      if owners is not None else ()))
                        final = measure_window(output)
                        rescale.update(final_window_seconds=final,
                                       final_in_band=stage3_specs.window_in_band(final))
                        if not rescale['final_in_band']:
                            rescale['final_reason'] = (
                                f'the one rescale kept a {final:.1f} s window outside '
                                f'{stage3_specs.MIN_WINDOW_SECONDS}-'
                                f'{stage3_specs.MAX_WINDOW_SECONDS} s')
                            # The real cache-on path starts at the frozen read
                            # count (~6.4M), corrects to the 10M ceiling and still
                            # measures below 20 s: the same labelled exception,
                            # gated on the ceiling being what binds, passes the pair.
                            if is_reference(cell) and cap_bound(rescale):
                                rescale['band_exception'] = (
                                    'cache-on reference, window below 20 s by the '
                                    'call ceiling')
                                write_rescale(output, rescale)
                                produced = artifacts(output)
                                entry['band_exception'] = rescale['band_exception']
                            else:
                                write_rescale(output, rescale)
                                produced = artifacts(output)
                                raise WindowOutOfBand(rescale['final_reason'])
                        write_rescale(output, rescale)
                        produced = artifacts(output)
                if bucket is not None:
                    bucket.publish(cell['id'], produced, output, attempt=entry['attempts'])
                    ledger.mark_passed(entry, produced, store=bucket.ledger_store)
                else:
                    campaign_upload.pass_local(ledger, entry, produced)
                save(ledger, bucket)
                results.append(dict(id=cell['id'], status='passed', mode=runner.mode,
                                    rescaled=bool(rescale and rescale['rerun'])))
            except WindowOutOfBand as error:
                # Plan 9.1/9.4: a window outside the band is invalid, never a
                # passed cell, and Stage 3 stops on the first one (9.9).
                write_lifecycle(
                    output,
                    stops=owners.stops[before:] if owners is not None else (),
                    cleanups=(owners.cleanups[cleanups_before:]
                              if owners is not None else ()))
                ledger.invalidate(entry, error)
                if bucket is not None:
                    bucket.evidence.persist_failure(
                        entry, failure_artifacts(output), error)
                save(ledger, bucket)
                results.append(dict(id=cell['id'], status='invalid', mode=runner.mode,
                                    failure=str(error)))
                if stop_on_failure:
                    break
            except Exception as error:
                # The failure upload keeps the attempt's receipt, run.json and
                # samples: a fleet DELETE must not destroy the only copy. A
                # failed pre-cell gate still writes its close and cleanup rows.
                write_lifecycle(
                    output,
                    stops=owners.stops[before:] if owners is not None else (),
                    cleanups=(owners.cleanups[cleanups_before:]
                              if owners is not None else ()))
                ledger.fail(entry, error)
                if bucket is not None:
                    bucket.evidence.persist_failure(
                        entry, failure_artifacts(output), error)
                save(ledger, bucket)
                results.append(dict(id=cell['id'], status='failed', mode=runner.mode,
                                    failure=str(error)))
                if stop_on_failure:
                    break
    finally:
        if owners is not None:
            before = len(owners.stops)
            failed = owners.stop()
            forced = owners.forced(before)
            results.append(dict(id='owner-processes',
                                status='failed' if failed or forced else 'stopped',
                                detail=sorted(failed), forced=sorted(forced)))
            write_stops(root / 'stage3' / 'owner-stops.json', owners.stops)
            if owners.cleanups:
                write_stops(root / 'stage3' / 'owner-cleanup.json', owners.cleanups)
    return results, planned


def write_stops(path, stops):
    """One durable owner-stop record per stop, on the campaign root."""
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(list(stops), indent=2, sort_keys=True) + '\n')
    return path


def save(ledger, bucket):
    """Write the merged ledger locally, then to the campaign object.

    The local copy is the resume state of this host: a coordinator-host loss
    must not take the whole ledger with it.
    """
    ledger.save()
    if bucket is not None:
        bucket.save(ledger)


def bucket_store(prefix, account, deadline_seconds, *, guest=False):
    """One reviewed credential path: the delegated guest ObjectStore."""
    if account != gcp_manual_storage.ACCOUNT:
        raise SystemExit('only the reviewed guest identity is delegated: '
                         + gcp_manual_storage.ACCOUNT)
    if not prefix.startswith('gs://'):
        raise SystemExit('--bucket-prefix must be gs://<bucket>/<campaign prefix>')
    bucket, _, key_prefix = prefix[len('gs://'):].partition('/')
    if bucket != gcp_manual_storage.BUCKET or not key_prefix.strip('/'):
        raise SystemExit('--bucket-prefix must name '
                         f'gs://{gcp_manual_storage.BUCKET}/<campaign prefix>')
    if type(deadline_seconds) is not int or deadline_seconds <= 0:
        raise SystemExit('--bucket-deadline-seconds must be a positive integer')
    store = gcp_manual_storage.DelegatedArtifacts(
        bucket, deadline=time.time() + deadline_seconds, guest=guest)
    return Bucket(store, key_prefix.strip('/'))


def plan_hosts(owners):
    if owners is None or len(owners) != stage3_specs.OWNERS:
        raise SystemExit(f'--owners needs exactly {stage3_specs.OWNERS} owner hosts')
    if len(set(owners)) != len(owners):
        raise SystemExit('owner hosts must be distinct')
    return list(owners)


def fleet_addresses(state_path, owners):
    """The fleet's TCP control and RDMA live-target addresses, in owner order.

    A created fleet records each admitted host under its instance record, so
    the top-level `fleet` key is only present in a same-process preview.
    """
    state = json.loads(Path(state_path).read_text())
    fleet = state.get('fleet') or [record['fleet'] for record in state.get('instances', [])
                                   if record.get('fleet')]
    if not fleet:
        raise SystemExit(f'the fleet state names no admitted hosts: {state_path}')
    return manual_sui.fleet_hosts(fleet, owners,
                                  transport='tcp', live_transport='rdma')


def prepare_externals(*, root, build, schema, fleet_state, owners, guest_root):
    """Prepare one external NVMe-oF deployment per acknowledgement tier here.

    The workstation cannot reach the owners, so the tiers that name their
    control and live-target addresses are prepared next to the fleet state:
    mTLS TCP control, RDMA data path, coordinator read cache off. A tier
    directory that already loads is the preparation this fleet's owners were
    built from, so a retry reuses it instead of re-preparing.
    """
    root, build, schema = Path(root), Path(build), Path(schema)
    guest_root = Path(guest_root)
    source = (build / 'sources' / 'tidehunter-sharded-wal' / 'experiments'
              / 'sui-checkpoint' / 'prepare_external.py')
    if not source.is_file():
        raise SystemExit(f'the build bundle has no prepare_external.py: {source}')
    control, live = fleet_addresses(fleet_state, owners)
    # `deployment.prepare` creates only the tier directory, not its parent, and
    # a fresh campaign root has no `external` directory yet.
    (root / 'external').mkdir(parents=True, exist_ok=True)
    items = []
    for tier in stage3_specs.TIERS:
        directory = root / 'external' / tier
        if directory.is_dir():
            stage3_specs.load_external(directory, tier=tier)
        else:
            command = [sys.executable, str(source),
                       '--build', str(build), '--schema', str(schema),
                       '--output', str(directory),
                       '--db-root', str(root / 'stage3' / 'db'),
                       '--guest-root', str(guest_root),
                       '--hosts', ','.join(control), '--live-hosts', ','.join(live),
                       '--owners', str(len(owners)),
                       '--port', str(manual_sui.OWNER_CONTROL_PORT),
                       '--transport', 'tcp', '--live-transport', 'rdma',
                       '--durability-tier', tier,
                       '--coordinator-cache-mib', '0', '--shard-cache-mib', '0']
            subprocess.run(command, check=True, timeout=600)
            stage3_specs.load_external(directory, tier=tier)
        items.append((tier, directory))
    return items


def check_binary(binary, external):
    """Every tier preparation and the driven binary must be one frozen build."""
    expected = {preparation['manifest']['storage_binary_sha256']
                for preparation in external.values()}
    if len(expected) != 1 or ledger_module.sha256_file(binary) not in expected:
        raise SystemExit('--binary is not the storage binary the external '
                         'preparation was built from')


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--root', type=Path, required=True,
                        help='campaign root with stage3/{spec,db,out,stale}')
    parser.add_argument('--binary', type=Path, required=True,
                        help='kv-research (the campaign bundle calls it storage-node)')
    parser.add_argument('--ledger', type=Path)
    parser.add_argument('--resume', action='store_true',
                        help='accepted for older command lines; the ledger is always '
                             'merged and a passed cell is always skipped')
    parser.add_argument('--only', action='append', default=[])
    parser.add_argument('--from', dest='from_')
    parser.add_argument('--continue-on-failure', action='store_true')
    parser.add_argument('--engine-rev', default='unknown')
    parser.add_argument('--sui-rev', default='unknown')
    parser.add_argument('--timeout', type=int,
                        help='bound on one cell; default: its deadline plus the grace')
    parser.add_argument('--measurement-operations', type=int,
                        default=stage3_specs.MEASUREMENT_OPERATIONS,
                        help='one count for every family when nothing is calibrated')
    parser.add_argument('--calibrate', action='store_true',
                        help='run the three phase-B calibration cells and freeze their counts')
    parser.add_argument('--skip-probe', action='store_true',
                        help='do not run the phase-A arm-B synchronous probe cell')
    parser.add_argument('--mode', choices=('cluster', 'rehearsal'), default='cluster')
    parser.add_argument('--external', action='append', default=[], metavar='TIER=DIR',
                        help='prepare_external.py output per tier, repeated; '
                             'prepared here from --build/--schema when absent')
    parser.add_argument('--external-database', help='config.json database key every cell uses')
    parser.add_argument('--build', type=Path,
                        help='build bundle with build-manifest.json and binaries; '
                             'needed to prepare the tier externals')
    parser.add_argument('--schema', type=Path,
                        help='native schema of a source-identical run; needed to '
                             'prepare the tier externals')
    parser.add_argument('--native-root', type=Path,
                        help='absolute store root of the owner host (cluster arm B)')
    parser.add_argument('--guest-root', type=Path,
                        help='absolute external deployment root, identical on every host')
    parser.add_argument('--owners', help='owner hosts, comma separated (H1,H2)')
    parser.add_argument('--native-host', help='owner host that runs arm B; defaults to owners[0]')
    parser.add_argument('--zone', help='zone of the three hosts, for the SSH callback')
    parser.add_argument('--iap', action='store_true',
                        help='rehearsal only: tunnel remote commands through IAP')
    parser.add_argument('--fleet-state', type=Path,
                        help='gcp_manual_compute.py fleet state; the campaign mailbox executor')
    parser.add_argument('--fleet-config', type=Path,
                        help='gcp-rdma config.json that names the project and bucket')
    parser.add_argument('--gcloud-ssh', action='store_true',
                        help='rehearsal only: run through `gcloud compute ssh`')
    parser.add_argument('--on-coordinator', action='store_true',
                        help=argparse.SUPPRESS)
    parser.add_argument('--guest-token', action='store_true',
                        help=argparse.SUPPRESS)
    parser.add_argument('--coordinator-seconds', type=int,
                        help='bound on the coordinator run; defaults to the fleet deadline')
    parser.add_argument('--bucket-prefix',
                        help='gs://mysten-research-bench-artifacts/<campaign prefix>')
    parser.add_argument('--impersonate-service-account', default=gcp_manual_storage.ACCOUNT)
    parser.add_argument('--bucket-deadline-seconds', type=int, default=7200)
    parser.add_argument('--allow-local-ledger', action='store_true',
                        help='labelled local rehearsal only: pass a cell without an '
                             'uploaded bundle')
    args = parser.parse_args()
    root = args.root.resolve()
    cluster = args.mode == 'cluster'
    if cluster:
        manual_sui.kernel_gate(args.fleet_state, stage3_specs.LIVE_TRANSPORT)
        run_id = gcp_runtime.fleet_run_id(args.fleet_state)
        if run_id is not None:
            # Both roots default under the run's local-SSD data root, the
            # directory gcp_worker.prepare_storage mounted for this run.
            data = gcp_runtime.run_data_root(run_id)
            args.guest_root = args.guest_root or data / 'stage3-guest'
            args.native_root = args.native_root or data / 'native'
        required = dict(guest_root=args.guest_root, owners=args.owners,
                        native_root=args.native_root, bucket_prefix=args.bucket_prefix)
        if not args.external:
            # The two tier preparations are made on the coordinator host from
            # the build bundle and the native schema of this campaign.
            required.update(build=args.build, schema=args.schema)
        missing = [name for name, value in required.items() if not value]
        if missing:
            raise SystemExit('cluster mode needs --' + ', --'.join(
                name.replace('_', '-') for name in missing)
                + '; pass --mode rehearsal for the labelled single-host fixture')
        if not args.guest_root.is_absolute() or not args.native_root.is_absolute():
            raise SystemExit('--guest-root and --native-root must be absolute')
        mailbox_exec.admit_data_roots(args, [('--guest-root', args.guest_root),
                                             ('--native-root', args.native_root)])
        if args.bucket_prefix and not args.bucket_prefix.startswith('gs://'):
            raise SystemExit('--bucket-prefix must be gs://<bucket>/<campaign prefix>')
    elif args.external or args.guest_root or args.owners or args.native_root:
        raise SystemExit('rehearsal mode runs the local fixture and takes no '
                         '--external, --guest-root, --owners or --native-root')
    elif not args.allow_local_ledger:
        raise SystemExit('a passed cell needs a verified evidence upload; give '
                         '--bucket-prefix, or --allow-local-ledger for a labelled rehearsal')
    external = (stage3_specs.external_map(stage3_specs.external_items(args.external),
                                          database=args.external_database)
                if cluster and args.external else None)
    if external is not None:
        check_binary(args.binary, external)
    owner_hosts = plan_hosts(args.owners.split(',')) if cluster else []
    if cluster and not args.gcloud_ssh and not args.on_coordinator:
        # Stage-3 arm A and the probe are local children of this driver and must
        # dial the owners, so the campaign runs on the coordinator host. Arm B
        # already runs on `--native-host` through the same seam.
        remote = mailbox_exec.open_executor(args)
        coordinator = mailbox_exec.coordinator_of(args.fleet_state)
        state = json.loads(Path(args.fleet_state).read_text())
        campaign = gcp_runtime.run_data_root(state['run_id']) / 'campaign'
        if mailbox_exec.cloud_run(args):
            mailbox_exec.require_data_root(
                remote, state['run_id'],
                [campaign, args.guest_root, args.native_root])
        binary = Path(args.binary)
        remote.send_file(coordinator, campaign / 'binaries' / binary.name, binary,
                         mode=0o755)
        external = []
        for item in args.external or []:
            tier, _, local = item.partition('=')
            remote.stage_tree(coordinator, Path(local), campaign / 'external' / tier)
            external.append(tier + '=' + str(campaign / 'external' / tier))
        rewrite_tree = {}
        if not args.external:
            # The tier preparations are made on the coordinator from these two
            # trees; the coordinator has no other copy of them.
            for flag, local in (('--build', args.build), ('--schema', args.schema)):
                remote.stage_tree(coordinator, Path(local),
                                  campaign / flag.lstrip('-'))
                rewrite_tree[flag] = campaign / flag.lstrip('-')
        remote.send_file(coordinator, campaign / 'fleet-state.json', Path(args.fleet_state))
        remote.send_file(coordinator, campaign / 'config.json', Path(args.fleet_config).resolve())
        stale = set(args.external or [])
        argv = [item for item in sys.argv[1:]
                if item not in stale and item not in ('--external', '--on-coordinator')]
        argv = mailbox_exec.rewrite(
            argv, {'--root': campaign / 'root',
                   '--binary': campaign / 'binaries' / binary.name,
                   '--ledger': campaign / 'campaign-ledger.json',
                   **rewrite_tree})
        extra = ['--on-coordinator', '--guest-token',
                 '--fleet-state', str(campaign / 'fleet-state.json'),
                 '--fleet-config', str(campaign / 'config.json')]
        # One `--external` per tier: argparse takes one value per flag.
        for value in external:
            extra += ['--external', value]
        argv = mailbox_exec.with_flags(argv, extra)
        code, out, err = remote.run_driver(
            coordinator,
            f'/mnt/tidehunter/{state["run_id"]}/package/source/experiments/sui-checkpoint/stage3_campaign.py',
            argv, timeout_seconds=args.coordinator_seconds)
        sys.stdout.write(out.decode('utf-8', 'replace'))
        sys.stderr.write(err.decode('utf-8', 'replace'))
        return code
    if cluster:
        # On the coordinator, every tree this run writes is under --root. The
        # guest and native roots are checked again here, after the dispatch
        # rewrite, so the paths that actually run are the paths that passed.
        mailbox_exec.admit_data_roots(args, [('--root', root),
                                             ('--guest-root', args.guest_root),
                                             ('--native-root', args.native_root)])
    path = args.ledger or root / 'campaign-ledger.json'
    if cluster and external is None:
        if args.fleet_state is None:
            raise SystemExit('preparing the tier externals needs --fleet-state for '
                             'the owner addresses, or --external TIER=DIR')
        external = stage3_specs.external_map(
            prepare_externals(root=root, build=args.build, schema=args.schema,
                              fleet_state=args.fleet_state, owners=owner_hosts,
                              guest_root=args.guest_root),
            database=args.external_database)
        check_binary(args.binary, external)
    ledger = ledger_module.Ledger(path)
    # The bucket ledger is the campaign record: load and merge it on every run,
    # not only with --resume, so a passed cell is never rerun on a new fleet.
    if Path(path).exists():
        ledger.load()
    bucket = (bucket_store(args.bucket_prefix, args.impersonate_service_account,
                           args.bucket_deadline_seconds, guest=args.guest_token)
              if args.bucket_prefix else None)
    if bucket is not None:
        ledger = bucket.merge(ledger)
    binary_ids = {name: ledger_module.sha256_file(Path(args.binary))
                  for name in ('kv-research',)}
    native_root = args.native_root if cluster else None

    def identity_for(spec_path, knobs):
        return entry_identity(spec_path, knobs=knobs, engine_rev=args.engine_rev,
                              sui_rev=args.sui_rev, binary_ids=binary_ids)

    local = LocalRunner(binary=args.binary, data_root=root,
                        stale_root=root / 'stage3' / 'stale', mode=args.mode)
    remote = owners = None
    if cluster:
        remote_transport = mailbox_exec.open_executor(args)
        local.remote = remote_transport
        remote = HostRunner(remote=remote_transport,
                            host=args.native_host or owner_hosts[0],
                            binary=args.guest_root / 'storage-node',
                            data_root=args.native_root, mode=args.mode)
        owners = Owners(remote_transport, external, root=root,
                        guest_root=args.guest_root)

    # The probe only exists in cluster mode; the rehearsal set has no store host.
    probe_spec = (stage3_specs.write_probe(root, native_root=native_root,
                                           external=external)
                  if cluster else None)
    counts = None
    calibration_path = root / 'stage3' / 'calibration.json'
    if calibration_path.is_file():
        counts = stage3_specs.read_calibration(calibration_path)
    measurements = probe_note = None
    if cluster and owners is not None and not args.skip_probe:
        probe = phase_cell(path=probe_spec, case=stage3_specs.probe_case(),
                           identity=identity_for(probe_spec, dict(phase='probe')),
                           group='probe')
        previous = ledger.entries.get((STAGE, probe['id']))
        if (previous and previous['status'] == ledger_module.PASSED
                and previous['config_hash'] == probe['config_hash']):
            path = root / 'stage3' / 'probe.json'
            measurements = json.loads(path.read_text()) if path.is_file() else None
            if measurements is None:
                probe_note = 'the probe already passed here but probe.json is absent'
        else:
            try:
                measurements = run_probe(path=probe_spec, identity=probe['config_hash'],
                                         runner=remote, owners=owners, root=root,
                                         ledger=ledger, bucket=bucket,
                                         timeout=args.timeout,
                                         allow_local_ledger=args.allow_local_ledger)
            except BaseException as error:
                raise SystemExit(f'the phase-A probe cell failed: {error}') from error
    if counts is None and args.calibrate:
        if not cluster:
            raise SystemExit('--calibrate needs the cluster arm-A owner set')
        try:
            counts = calibrate(root=root, runner=local, owners=owners, ledger=ledger,
                               bucket=bucket, external=external,
                               identity_for=identity_for, timeout=args.timeout,
                               allow_local_ledger=args.allow_local_ledger)
        except BaseException as error:
            raise SystemExit(f'the phase-B calibration failed: {error}') from error
    if counts is None:
        counts = stage3_specs.operation_counts(args.measurement_operations)
    stage3_specs.write(root, args.measurement_operations, counts=counts,
                       native_root=native_root, external=external)
    cells = cells_for(root, engine_rev=args.engine_rev, sui_rev=args.sui_rev,
                      binary_ids=binary_ids)
    if measurements is not None:
        document = projection(measurements, counts,
                              counts_source=('frozen calibration'
                                             if calibration_path.is_file()
                                             else 'phase-B calibration of this run'))
        write_projection(root, bucket, document)
    results, planned = run_campaign(
        cells, local=local, root=root, ledger=ledger, remote=remote, owners=owners,
        bucket=bucket, only=args.only or None, from_=args.from_,
        stop_on_failure=not args.continue_on_failure, timeout=args.timeout,
        allow_local_ledger=args.allow_local_ledger)
    print(json.dumps(dict(mode=args.mode, counts=counts,
                          probe=str(root / 'stage3' / 'probe.json')
                          if measurements is not None else None,
                          probe_note=probe_note if cluster else None,
                          planned=[cell['id'] for cell in planned], results=results)))
    # A terminal invalid or failed cell stops Stage 3 (plan 9.9); the runner
    # records this rc in DONE-<phase>.json, so it must not read as success.
    stopped = [row['id'] for row in results
               if row['status'] in ('invalid', 'failed')]
    if stopped:
        sys.stderr.write('stage 3 stopped: ' + ', '.join(stopped) + '\n')
    return 3 if stopped else 0


if __name__ == '__main__':
    sys.exit(main())
