#!/usr/bin/env python3
"""Local four-validator Sui TPS runner on TideHunter.

One workstation, four `sui-node --config-path` processes for the committee and
one fullnode for the stress RPC, mirroring the shape of the paper's Sui
experiment at a LOCAL scale. Two placements share one binary:

* `native`: every Tidehunter database is local.
* `mixed`: only `store/perpetual` and `checkpoints` are remote, served by
  `kv-research --experimental-storage-node` owners over loopback NVMe-oF; the
  per-epoch store, consensus store and fullnode stay native.

The provisioning path, owner launcher, `/proc` sampler and disk inventory are
the existing `experiments/sui-checkpoint` modules. This file only adds the
committee, the phase loop and the report.

Kernel NVMe-oF work is taken under the machine-wide rehearsal lock, and every
root-side command runs through the same privileged-nsenter wrapper the local
KV rehearsal uses.
"""
from __future__ import annotations

import argparse
import datetime as dt
import fcntl
import hashlib
import json
import os
from pathlib import Path
import re
import select
import shutil
import signal
import socket
import subprocess
import sys
import threading
import time
import urllib.error
import urllib.request

sys.dont_write_bytecode = True

HERE = Path(__file__).resolve().parent
EXPERIMENTS = HERE.parent
CHECKPOINT = EXPERIMENTS / 'sui-checkpoint'
for entry in (str(HERE), str(EXPERIMENTS), str(CHECKPOINT)):
    if entry not in sys.path:
        sys.path.insert(0, entry)

import disk_collector as disk          # noqa: E402
import deployment                      # noqa: E402
import metrics                         # noqa: E402
import owner_lifecycle                 # noqa: E402
import plan as planning                # noqa: E402
import proc_sampler                    # noqa: E402
import report                          # noqa: E402

REHEARSAL_LOCK = '/var/lib/th-reh/.kv-rehearsal.lock'
REHEARSAL_ROOT = '/var/lib/th-reh'
ROOT_IMAGE = 'tidehunter-rehearsal:latest'
ROOT_PREFIX = ('docker', 'run', '--rm', '--privileged', '--network=host',
               '--pid=host', '--cgroupns=host',
               '--entrypoint', 'nsenter', ROOT_IMAGE,
               '--target', '1', '--mount', '--root', '--wd', '--')
# Docker options are inserted before the image; everything after the final
# `--` is the command nsenter execs on the host.
ROOT_SPLIT = ROOT_PREFIX.index(ROOT_IMAGE)
STOP_GRACE_SECONDS = 60
KILL_GRACE_SECONDS = 10
# A whole run's teardown is bounded even when several nodes hang: the grace of
# each service shrinks to what is left of this budget.
TEARDOWN_SECONDS = 240
READY_SECONDS = 600
SYNC_SECONDS = 600
SAMPLE_SECONDS = 1.0
FULLNODE_SETTLE_SECONDS = 20
# scratch/SuiTps/runs, derived from this file rather than from a user path.
RUNS_ROOT = HERE.parents[1].parent / 'runs'


def now_ns():
    return time.time_ns()


def sha256(path):
    with Path(path).open('rb') as stream:
        return hashlib.file_digest(stream, 'sha256').hexdigest()


def log(message):
    stamp = dt.datetime.now().strftime('%H:%M:%S')
    print(f'[{stamp}] {message}', flush=True)


def http_get(url, timeout=10.0):
    request = urllib.request.Request(url, headers={'User-Agent': 'sui-tps-harness'})
    with urllib.request.urlopen(request, timeout=timeout) as response:
        return response.read().decode(errors='replace')


def rpc(url, method='sui_getLatestCheckpointSequenceNumber', params=None, timeout=5.0):
    payload = json.dumps({'jsonrpc': '2.0', 'id': 1, 'method': method,
                          'params': list(params or [])}).encode()
    request = urllib.request.Request(url, data=payload,
                                     headers={'Content-Type': 'application/json'})
    with urllib.request.urlopen(request, timeout=timeout) as response:
        body = json.loads(response.read())
    if 'error' in body:
        raise RuntimeError(f'{url}: {body["error"]}')
    return body.get('result')


VERSION_COMMIT = re.compile(r'([0-9a-f]{7,40})$')


def binary_version(binary):
    """`<bin> --version` output, or None; a custom main may not support it."""
    try:
        result = subprocess.run([str(binary), '--version'], capture_output=True,
                                text=True, timeout=20)
    except (OSError, subprocess.TimeoutExpired):
        return None
    if result.returncode != 0:
        return None
    return (result.stdout.strip() or None)


def version_commit(version):
    """The git revision inside a Sui version string, when it reports one."""
    if not version:
        return None
    token = version.split()[-1]
    if token.endswith('-dirty'):
        token = token[:-len('-dirty')]
    if '-' not in token:
        return None
    match = VERSION_COMMIT.search(token.rsplit('-', 1)[-1])
    return match.group(1) if match else None


def machine_profile():
    """What the numbers were measured on; part of every run document."""
    import platform
    cpu_model = None
    try:
        for line in Path('/proc/cpuinfo').read_text().splitlines():
            if line.lower().startswith('model name'):
                cpu_model = line.split(':', 1)[1].strip()
                break
    except OSError:
        pass
    memory = None
    try:
        for line in Path('/proc/meminfo').read_text().splitlines():
            if line.startswith('MemTotal:'):
                memory = int(line.split()[1]) * 1024
                break
    except OSError:
        pass
    disks = []
    for device in sorted(Path('/sys/block').glob('*')):
        try:
            model = (device / 'device/model').read_text().strip()
        except OSError:
            continue
        if model:
            try:
                size = int((device / 'size').read_text().strip()) * 512
            except (OSError, ValueError):
                size = None
            disks.append(dict(name=device.name, model=model, size_bytes=size))
    try:
        load_average = os.getloadavg()
    except OSError:
        load_average = None
    return dict(hostname=socket.gethostname(), kernel=platform.release(),
                platform=platform.platform(), cpu_model=cpu_model,
                cores=os.cpu_count(), memory_bytes=memory, disks=disks,
                load_average=load_average)


def wait_for(predicate, timeout, interval=0.5, what='condition'):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if predicate():
            return True
        time.sleep(interval)
    raise TimeoutError(f'{what} did not happen within {timeout}s')


# ---- processes -----------------------------------------------------------
class Service:
    """One long-lived process, native or through the root nsenter wrapper.

    `stop` follows the owner lifecycle policy: an optional stop marker first,
    then SIGTERM, then SIGKILL; a process that needs either of the last two is
    recorded as forced so a failed teardown can never look clean.
    """

    def __init__(self, name, argv, *, run, role, root=False, env=None, log_path=None):
        self.name = name
        self.argv = [str(item) for item in argv]
        self.run = run
        self.role = role
        self.root = root
        self.env = dict(env or {})
        self.log_path = Path(log_path) if log_path else None
        self.process = None
        self.container = f'th-sui-tps-{run.run_id}-{name}'.replace('/', '-')[:63]
        self.pid = None
        self.started_unix_ns = None
        self.stopped = None
        self.stop_file = None
        self.log_stream = None

    def _command(self):
        if not self.root:
            return self.argv
        options = ['--name', self.container]
        environment = dict(self.env)
        # nsenter --root/--mount enter the host tree, so the wrapper needs an
        # explicit PATH for the host binaries it executes.
        environment.setdefault(
            'PATH', '/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin')
        environment.setdefault('HOME', '/root')
        for key, value in sorted(environment.items()):
            options += ['--env', f'{key}={value}']
        return [*ROOT_PREFIX[:ROOT_SPLIT], *options,
                *ROOT_PREFIX[ROOT_SPLIT:], *self.argv]

    def start(self):
        if self.log_path is not None:
            self.log_path.parent.mkdir(parents=True, exist_ok=True)
            self.log_stream = self.log_path.open('wb')
        if self.root:
            subprocess.run(['docker', 'rm', '-f', self.container],
                           check=False, capture_output=True, timeout=60)
        environment = None if self.root else {**os.environ, **self.env}
        log(f'start {self.name}: {" ".join(self.argv)}')
        self.process = subprocess.Popen(
            self._command(), stdout=self.log_stream or subprocess.DEVNULL,
            stderr=subprocess.STDOUT, stdin=subprocess.DEVNULL,
            start_new_session=True, env=environment)
        self.started_unix_ns = now_ns()
        if self.root:
            self.pid = self._container_pid()
        else:
            self.pid = self.process.pid
        return self

    def _container_pid(self):
        deadline = time.monotonic() + 60
        while time.monotonic() < deadline:
            result = subprocess.run(
                ['docker', 'inspect', '--format', '{{.State.Pid}}', self.container],
                capture_output=True, text=True, check=False)
            if result.returncode == 0 and result.stdout.strip().isdigit():
                pid = int(result.stdout.strip())
                if pid > 0:
                    return pid
            if self.process is not None and self.process.poll() is not None:
                raise RuntimeError(f'{self.name}: container exited before a pid appeared')
            time.sleep(0.2)
        raise TimeoutError(f'{self.name}: container pid did not appear')

    def alive(self):
        if self.process is None:
            return False
        # `poll` is the only call that reaps an exited native child; without it
        # the zombie keeps `/proc/<pid>` alive and a clean stop looks forced.
        if self.process.poll() is not None:
            return False
        if self.pid is None:
            return False
        return Path(f'/proc/{self.pid}').exists()

    def stop(self, *, grace=STOP_GRACE_SECONDS, stop_file=None):
        record = dict(name=self.name, role=self.role, pid=self.pid,
                      root=self.root, signal=None, forced=False,
                      still_alive=False, duration_seconds=0.0)
        started = time.monotonic()
        if self.process is None:
            record['still_alive'] = False
            return record
        if stop_file is not None and not Path(stop_file).exists():
            Path(stop_file).touch(exist_ok=True)
            record['signal'] = 'stop-file'
            deadline = time.monotonic() + grace
            while self.alive() and time.monotonic() < deadline:
                time.sleep(0.2)
        if self.alive():
            record['signal'] = ((record['signal'] + '+SIGTERM')
                                if record['signal'] else 'SIGTERM')
            if self.root:
                try:
                    subprocess.run(['docker', 'stop', '--time', str(grace),
                                    self.container],
                                   check=False, capture_output=True,
                                   timeout=grace + 30)
                except subprocess.TimeoutExpired:
                    pass
            else:
                try:
                    os.killpg(os.getpgid(self.pid), signal.SIGTERM)
                except ProcessLookupError:
                    pass
                deadline = time.monotonic() + grace
                while self.alive() and time.monotonic() < deadline:
                    time.sleep(0.2)
        record['forced'] = self.alive()
        if record['forced']:
            if self.root:
                subprocess.run(['docker', 'kill', self.container],
                               check=False, capture_output=True, timeout=60)
            else:
                try:
                    os.killpg(os.getpgid(self.pid), signal.SIGKILL)
                except ProcessLookupError:
                    pass
            deadline = time.monotonic() + KILL_GRACE_SECONDS
            while self.alive() and time.monotonic() < deadline:
                time.sleep(0.1)
        record['still_alive'] = self.alive()
        try:
            self.process.wait(timeout=KILL_GRACE_SECONDS)
        except subprocess.TimeoutExpired:
            record['still_alive'] = True
        if self.root:
            subprocess.run(['docker', 'rm', '-f', self.container],
                           check=False, capture_output=True, timeout=60)
        if self.log_stream is not None:
            self.log_stream.close()
            self.log_stream = None
        record['duration_seconds'] = round(time.monotonic() - started, 3)
        record['exit_code'] = self.process.returncode
        self.stopped = record
        log(f'stop {self.name}: signal={record["signal"]} '
            f'forced={record["forced"]} alive={record["still_alive"]}')
        return record


# ---- sampling ------------------------------------------------------------
def _read_int(path):
    try:
        return int(Path(path).read_text().strip())
    except (OSError, ValueError):
        return None


def _cgroup_memory(pid):
    """`memory.current`/`memory.peak` of one container process, if cgroup v2."""
    try:
        text = Path(f'/proc/{pid}/cgroup').read_text()
    except OSError:
        return None
    relative = None
    for line in text.splitlines():
        if line.startswith('0::'):
            relative = line[3:].strip()
            break
    if not relative or 'docker' not in relative:
        return None
    base = Path('/sys/fs/cgroup') / relative.lstrip('/')
    return dict(path=relative, memory_current=_read_int(base / 'memory.current'),
                memory_peak=_read_int(base / 'memory.peak'))


def host_sample(pids):
    """One 1 s host row: CPU, load, memory, PSI, block devices, loopback, cgroups.

    Everything here is world-readable, so one sample costs no root process. The
    runner reduces it per phase with `metrics.host_saturation`; the gate
    thresholds live there.
    """
    row = dict(unix_ns=now_ns())
    cpu = {}
    for line in Path('/proc/stat').read_text().splitlines():
        if not line.startswith('cpu') or len(line) < 4 or not line[3].isdigit():
            continue
        fields = line.split()
        values = [int(value) for value in fields[1:9]]
        # idle + iowait are not busy; guest time is already inside user/nice.
        cpu[fields[0]] = (sum(values), values[3] + values[4])
    row['cpu'] = cpu
    load = Path('/proc/loadavg').read_text().split()
    row['load'] = [float(load[0]), float(load[1]), float(load[2])]
    mem = {}
    for line in Path('/proc/meminfo').read_text().splitlines():
        key, _, rest = line.partition(':')
        if key in ('MemTotal', 'MemAvailable', 'Dirty', 'Writeback'):
            if rest.split():
                mem[key] = int(rest.split()[0]) * 1024
    row['mem'] = mem
    vmstat = {}
    for line in Path('/proc/vmstat').read_text().splitlines():
        parts = line.split()
        if len(parts) == 2 and parts[0] in ('pswpin', 'pswpout', 'pgmajfault'):
            vmstat[parts[0]] = int(parts[1])
    row['vmstat'] = vmstat
    psi = {}
    for name in ('cpu', 'memory', 'io'):
        try:
            psi[name] = metrics._psi(Path(f'/proc/pressure/{name}').read_text())
        except OSError:
            continue
    row['psi'] = psi
    block = {}
    for device in sorted(Path('/sys/block').glob('*')):
        try:
            fields = (device / 'stat').read_text().split()
        except OSError:
            continue
        if len(fields) < 11:
            continue
        block[device.name] = dict(
            read_ios=int(fields[0]), read_sectors=int(fields[2]),
            write_ios=int(fields[4]), write_sectors=int(fields[6]),
            io_ticks=int(fields[9]), wait_ticks=int(fields[10]),
            in_flight=int(fields[8]))
    row['block'] = block
    net = {}
    for line in Path('/proc/net/dev').read_text().splitlines()[2:]:
        name, _, data = line.partition(':')
        fields = data.split()
        if len(fields) >= 9:
            net[name.strip()] = (int(fields[0]), int(fields[8]))
    row['net'] = net
    cgroups = {}
    for pid, role in pids.items():
        memory = _cgroup_memory(pid)
        if memory is not None:
            cgroups[role] = memory
    row['cgroups'] = cgroups
    return row


class RootProcReader:
    """`/proc` blocks of root-owned processes through one persistent nsenter shell.

    Mixed mode starts every node and owner through the privileged wrapper, so
    their `/proc/<pid>/io` is root-only and a direct read returns EACCES. The
    shared sampler then sees no `io` block and reports the process as exited
    with zero bytes. One long-lived container runs the exact block script the
    local reader runs, framed per request, instead of spawning a container for
    every one-second sample (which would itself perturb the measurement).
    """

    SENTINEL = '@@END'
    TIMEOUT_SECONDS = 20.0

    def __init__(self, run):
        self.run = run
        self.name = f'th-sui-tps-{run.run_id}-proc'.replace('/', '-')[:63]
        self.process = None
        self.buffer = b''

    def start(self):
        subprocess.run(['docker', 'rm', '-f', self.name],
                       check=False, capture_output=True, timeout=60)
        argv = [*ROOT_PREFIX[:ROOT_SPLIT], '--name', self.name, '-i',
                *ROOT_PREFIX[ROOT_SPLIT:], 'sh', '-c',
                f'while IFS= read -r cmd; do eval "$cmd"; echo {self.SENTINEL}; done']
        self.process = subprocess.Popen(
            argv, stdin=subprocess.PIPE, stdout=subprocess.PIPE,
            stderr=subprocess.DEVNULL)
        return self

    def read(self, pids):
        """One `@@`-block document, byte-identical in shape to `_read_local`."""
        script = proc_sampler.sample_script(sorted(pids))
        self.process.stdin.write((script + '\n').encode())
        self.process.stdin.flush()
        deadline = time.monotonic() + self.TIMEOUT_SECONDS
        data = bytearray()
        while True:
            index = self.buffer.find((self.SENTINEL + '\n').encode())
            if index >= 0:
                data.extend(self.buffer[:index])
                self.buffer = self.buffer[index + len(self.SENTINEL) + 1:]
                return data.decode(errors='replace')
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                # A partial frame would misalign every later sample; restart the
                # shell instead of decoding a truncated block.
                self.stop()
                self.buffer = b''
                self.start()
                raise TimeoutError(f'{self.name}: /proc block reader timed out')
            ready = select.select([self.process.stdout], [], [], remaining)[0]
            if not ready:
                continue
            chunk = os.read(self.process.stdout.fileno(), 1 << 16)
            if not chunk:
                raise RuntimeError(f'{self.name}: /proc block reader closed')
            self.buffer += chunk

    def stop(self):
        if self.process is None:
            return
        try:
            self.process.stdin.close()
        except OSError:
            pass
        try:
            self.process.wait(timeout=5)
        except subprocess.TimeoutExpired:
            self.process.kill()
            self.process.wait(timeout=5)
        subprocess.run(['docker', 'rm', '-f', self.name],
                       check=False, capture_output=True, timeout=60)
        self.process = None


class Sampler:
    """1 s `/proc` + Prometheus sampling for the lifetime of the run."""

    def __init__(self, run, nodes, pids, interval=SAMPLE_SECONDS, reader=None):
        self.run = run
        self.nodes = dict(nodes)          # name -> metrics url
        self.pids = dict(pids)            # pid -> role
        self.reader = reader              # root-owned processes, or None
        self.interval = interval
        self._stop = threading.Event()
        self._thread = None
        self.snapshots = []
        self.rows = []
        self.host_stats = []
        self.errors = []
        self.error_count = 0
        self.host = socket.gethostname()
        self._lock = threading.Lock()

    def _scrape_nodes(self):
        values = {}
        for name, url in self.nodes.items():
            try:
                text = http_get(url, timeout=5)
                parsed = metrics.parse_text(text)
                if name == 'stress':
                    values[name] = metrics.select(
                        parsed, names=metrics.CLIENT_FAMILIES, prefixes=())
                else:
                    values[name] = metrics.select(parsed)
            except (urllib.error.URLError, TimeoutError, ValueError, OSError) as error:
                values[name] = None
                self._error(node=name, error=str(error))
        return values

    def watch(self, pid, role):
        """Add a short-lived process (the load client) to the sample set."""
        with self._lock:
            self.pids[int(pid)] = role

    def _sample(self):
        stamp = now_ns()
        nodes = self._scrape_nodes()
        rows = []
        with self._lock:
            pids = dict(self.pids)
        if pids:
            try:
                text = (self.reader.read(pids) if self.reader is not None
                        else proc_sampler._read_local(list(pids)))
                blocks = proc_sampler.proc_blocks(text)
                rows = proc_sampler.block_rows(blocks, pids, self.host, stamp)
            except (OSError, RuntimeError) as error:
                self._error(node='proc', error=str(error))
        try:
            host = host_sample(pids)
        except OSError as error:
            host = None
            self._error(node='host', error=str(error))
        with self._lock:
            self.snapshots.append(dict(unix_ns=stamp, nodes=nodes))
            self.rows.extend(rows)
            if host is not None:
                self.host_stats.append(host)

    def start(self):
        self._sample()
        self._thread = threading.Thread(target=self._loop, daemon=True)
        self._thread.start()
        return self

    def _loop(self):
        while not self._stop.wait(self.interval):
            try:
                self._sample()
            except BaseException as error:  # a dead scrape is a recorded error
                self._error(node='sampler', error=repr(error))

    def stop(self):
        self._stop.set()
        if self._thread is not None:
            self._thread.join(timeout=10)
            self._thread = None
        try:
            self._sample()
        except BaseException as error:
            self._error(node='sampler', error=repr(error))
        return self

    def _error(self, *, node, error):
        """Keep the first 100 failures plus a count; a per-second list is noise."""
        self.error_count += 1
        if len(self.errors) < 100:
            self.errors.append(dict(unix_ns=now_ns(), node=node, error=error))

    def await_snapshot(self, unix_ns, key, timeout=30.0):
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            with self._lock:
                for row in self.snapshots:
                    if row['unix_ns'] >= unix_ns and row['nodes'].get(key) is not None:
                        return row
            time.sleep(0.05)
        raise TimeoutError(f'no {key} scrape after {unix_ns}')

    def snapshot_with(self, key, unix_ns, *, before=True):
        """The nearest snapshot that actually carries `key`."""
        with self._lock:
            candidates = [row for row in self.snapshots
                          if (row['unix_ns'] <= unix_ns if before
                              else row['unix_ns'] >= unix_ns)
                          and row['nodes'].get(key) is not None]
        if not candidates:
            raise RuntimeError(f'the sampler has no {key} scrape in the window')
        return (max if before else min)(candidates, key=lambda row: row['unix_ns'])

    def snapshot_near(self, unix_ns, *, before=True):
        with self._lock:
            candidates = [row for row in self.snapshots
                          if (row['unix_ns'] <= unix_ns if before
                              else row['unix_ns'] >= unix_ns)]
        if not candidates:
            raise RuntimeError('the sampler has no snapshot for the requested window')
        return (max if before else min)(candidates, key=lambda row: row['unix_ns'])

    def rows_between(self, start_ns, end_ns):
        with self._lock:
            return [row for row in self.rows if start_ns <= row['unix_ns'] <= end_ns]

    def host_between(self, start_ns, end_ns):
        with self._lock:
            return [row for row in self.host_stats
                    if start_ns <= row['unix_ns'] <= end_ns]


# ---- the run -------------------------------------------------------------
class Run:
    def __init__(self, args):
        self.args = args
        self.run_id = args.run_id or self._run_id(args.mode)
        self.run_dir = Path(args.workdir).resolve() if args.workdir else (
            RUNS_ROOT / self.run_id)
        self.plan = None
        self.services = []
        self.owner_services = []
        self.sampler = None
        self.proc_reader = None
        self.lock_fd = None
        self.records = []
        self.teardown_records = []
        self.errors = []
        self.started_unix_ns = None

    @staticmethod
    def _run_id(mode):
        return f'{mode}-{dt.datetime.now().strftime("%Y%m%dT%H%M%S")}'

    # -- lock -------------------------------------------------------------
    def acquire_lock(self):
        Path(REHEARSAL_LOCK).parent.mkdir(parents=True, exist_ok=True)
        self.lock_fd = os.open(REHEARSAL_LOCK, os.O_RDONLY)
        log(f'waiting for blocking flock {REHEARSAL_LOCK}')
        fcntl.flock(self.lock_fd, fcntl.LOCK_EX)
        log('rehearsal lock held')

    def release_lock(self):
        if self.lock_fd is not None:
            fcntl.flock(self.lock_fd, fcntl.LOCK_UN)
            os.close(self.lock_fd)
            self.lock_fd = None

    # -- binaries ---------------------------------------------------------
    def resolve_binaries(self):
        args = self.args
        bin_dir = Path(args.bin_dir).resolve() if args.bin_dir else None
        if bin_dir is not None and not bin_dir.is_dir():
            raise ValueError(f'{bin_dir}: binary directory does not exist')

        def pick(explicit, *names):
            if explicit is not None:
                path = Path(explicit).resolve()
                if not path.is_file():
                    raise ValueError(f'{path}: missing binary')
                return path
            for name in names:
                candidate = (bin_dir / name) if bin_dir is not None else Path(name)
                if candidate.is_file():
                    return candidate.resolve()
            raise ValueError(f'none of {names} found in {bin_dir}')

        self.sui = pick(args.sui, 'sui')
        self.sui_node = pick(args.sui_node, 'sui-node', 'sui-node-native')
        self.stress = pick(args.stress, 'stress')
        self.storage_node = None
        if args.mode == 'mixed':
            self.storage_node = pick(args.storage_node, 'storage-node', 'kv-research')

    # -- genesis ----------------------------------------------------------
    def prepare_workdir(self):
        self.run_dir.mkdir(parents=True, exist_ok=True)
        (self.run_dir / 'data/genesis').mkdir(parents=True, exist_ok=True)
        (self.run_dir / 'logs').mkdir(parents=True, exist_ok=True)
        (self.run_dir / 'deploy').mkdir(parents=True, exist_ok=True)
        (self.run_dir / 'schema').mkdir(parents=True, exist_ok=True)

    def genesis(self):
        data = self.run_dir / 'data'
        genesis_dir = data / 'genesis'
        source = (Path(self.plan['genesis']['source'])
                  if self.plan['genesis'].get('source') else None)
        if source is not None:
            # Reuse one genesis for both arms: same committee, keys and object
            # ids; only the storage placement and the run's own paths differ.
            if not (source / 'genesis.blob').is_file():
                raise ValueError(f'{source}: no genesis.blob to reuse')
            shutil.copytree(source, genesis_dir, dirs_exist_ok=True)
            (self.run_dir / 'logs/genesis.log').write_text(
                f'reused genesis from {source}\n')
            log(f'genesis reused from {source}')
        else:
            argv = planning.genesis_argv(self.sui, genesis_dir,
                                         committee=self.plan['committee'],
                                         epoch_ms=self.args.epoch_duration_ms)
            log('genesis: ' + ' '.join(str(item) for item in argv))
            result = subprocess.run([str(item) for item in argv], capture_output=True,
                                    text=True, timeout=600)
            (self.run_dir / 'logs/genesis.log').write_text(
                f'argv: {argv}\nstdout:\n{result.stdout}\nstderr:\n{result.stderr}\n')
            if result.returncode != 0:
                raise RuntimeError(f'sui genesis failed ({result.returncode})')
        self.canonicalise_genesis(genesis_dir)
        self.patch_configs()

    def canonicalise_genesis(self, genesis_dir):
        """Rename genesis validator configs to the plan's canonical names.

        `sui genesis` names them `<host>-<port>.yaml`; the committee order is
        the `validator_configs` order in network.yaml. The plan needs stable
        names before a process starts, so the order is applied once here.
        """
        import yaml
        network = yaml.safe_load((genesis_dir / 'network.yaml').read_text())
        configs = network.get('validator_configs') or []
        committee = (self.plan or {}).get('committee', planning.COMMITTEE)
        if len(configs) != committee:
            raise ValueError(f'genesis wrote {len(configs)} validator configs')
        files = [path for path in genesis_dir.glob('*.yaml')
                 if path.name not in ('network.yaml', 'fullnode.yaml', 'client.yaml')]
        parsed = {}
        for path in files:
            document = yaml.safe_load(path.read_text())
            if isinstance(document, dict) and 'network-address' in document:
                parsed[path] = str(document['network-address'])
        if len(parsed) != committee:
            raise ValueError(f'found {len(parsed)} validator configs on disk')
        for index, config in enumerate(configs):
            address = str(config.get('network-address'))
            matches = [path for path, value in parsed.items() if value == address]
            if len(matches) != 1:
                raise ValueError(f'validator {index} has {len(matches)} config files')
            target = genesis_dir / f'validator-config-{index}.yaml'
            matches[0].rename(target)
            log(f'genesis config {index}: {target.name}')
        if not (genesis_dir / 'fullnode.yaml').is_file():
            raise ValueError('genesis wrote no fullnode.yaml')

    def patch_configs(self):
        data = self.run_dir / 'data'
        committee = (self.plan or {}).get('committee', planning.COMMITTEE)
        patches = planning.config_patches(data, committee)
        for row in patches:
            path = Path(row['path'])
            text = path.read_text()
            (path.with_suffix('.yaml.orig')).write_text(text)
            patched = planning.patch_node_config(
                text, db_path=row['db_path'], json_rpc=row['json_rpc'],
                metrics=row['metrics'], admin_port=row['admin_port'],
                p2p_listen=row['p2p_listen'],
                consensus_db_path=row['consensus_db_path'],
                genesis_path=row['genesis_path'])
            path.write_text(patched)
            log(f'patched {path.name}: db={row["db_path"]} '
                f'metrics={row["metrics"]} rpc={row["json_rpc"]}')

    # -- start ------------------------------------------------------------
    def begin(self):
        self.started_unix_ns = now_ns()
        self.sui = None
        self.sui_node = None
        self.stress = None
        self.storage_node = None
        self.resolve_binaries()
        self.binaries = dict(sui=str(self.sui), sui_node=str(self.sui_node),
                             stress=str(self.stress),
                             storage_node=(str(self.storage_node)
                                           if self.storage_node else None))
        versions = {name: binary_version(path) for name, path in self.binaries.items()
                    if path}
        self.binary_versions = versions
        if not self.args.sui_commit:
            self.args.sui_commit = version_commit(versions.get('sui_node'))
        self.plan = planning.build_plan(
            self.args.mode, workdir=str(self.run_dir),
            bin_dir=str(Path(self.args.bin_dir).resolve()) if self.args.bin_dir else '',
            committee=self.args.committee_size,
            sui_node=self.sui_node, sui=self.sui, stress=self.stress,
            storage_node=self.storage_node, targets=self.args.targets,
            seconds=self.args.phase_seconds, mix=self.args.mix,
            epoch_ms=self.args.epoch_duration_ms, gas_owner=None,
            use_fullnode=self.args.use_fullnode,
            in_flight_ratio=self.args.in_flight_ratio,
            workers=self.args.workers, client_threads=self.args.client_threads,
            server_threads=self.args.server_threads,
            transfer_accounts=self.args.transfer_accounts,
            sync_writes=self.args.sync_writes,
            sui_commit=self.args.sui_commit,
            engine_snapshot=self.args.engine_snapshot,
            machine=machine_profile(),
            target_base=(self.args.target_base
                         if not self.args.targets_explicit else None),
            genesis_from=self.args.genesis_from, label=self.args.label,
            visibility=self.args.visibility, recovery=self.args.recovery)
        self.plan['validators'] = [
            dict(row, config=f'{self.run_dir}/data/genesis/validator-config-{row["index"]}.yaml',
                 db_path=f'{self.run_dir}/data/validator-{row["index"]}',
                 live=f'{self.run_dir}/data/validator-{row["index"]}/live',
                 remote_config=f'{self.run_dir}/deploy/validator-{row["index"]}/config.json',
                 deployment_dir=(f'{self.run_dir}/deploy/validator-{row["index"]}'
                                 if self.args.mode == 'mixed' else None))
            for row in self.plan['validators']]
        self.plan['fullnode']['remote_config'] = (
            f'{self.run_dir}/deploy/fullnode/config.json')
        for row in self.plan['validators']:
            row['distributed_config'] = planning.distributed_config(
                self.args.mode, row['live'])
            row['env'] = planning.validator_env(
                self.args.mode, row['remote_config'],
                sync_writes=self.args.sync_writes)
        self.plan['binaries'] = dict(sui_node=str(self.sui_node), sui=str(self.sui),
                                     stress=str(self.stress),
                                     storage_node=str(self.storage_node)
                                     if self.storage_node else None)
        self.plan['provenance']['binaries'] = {
            name: dict(path=path, version=self.binary_versions.get(name))
            for name, path in self.binaries.items() if path}
        self.plan['provenance']['sui_commit'] = self.args.sui_commit
        self.plan['load']['gas_owner'] = None
        if self.args.genesis_from:
            source = Path(self.args.genesis_from).resolve()
            if (source / 'genesis').is_dir():
                source = source / 'genesis'
            self.plan['genesis']['source'] = str(source)
        planning.validate(self.plan)
        (self.run_dir / 'plan.json').write_text(planning.plan_json(self.plan))
        (self.run_dir / 'plan.txt').write_text(planning.plan_text(self.plan))
        (self.run_dir / 'run.json').write_text(json.dumps(
            dict(run_id=self.run_id, label=planning.LABEL, mode=self.args.mode,
                 provenance=self.plan.get('provenance'),
                 load=self.plan['load'],
                 arguments=vars(self.args), started_unix_ns=self.started_unix_ns),
            indent=2, sort_keys=True, default=str) + '\n')

    def write_native_configs(self):
        """One empty-database document per node, the same shape as mixed."""
        rows = list(self.plan['validators']) + [self.plan['fullnode']]
        for row in rows:
            path = Path(row['remote_config'])
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_text(json.dumps(
                planning.distributed_config('native', row['live']),
                indent=2, sort_keys=True) + '\n')
            log(f'native config {path}: databases={{}}')

    def preflight_mixed(self):
        """Refuse a mixed run before genesis when the host cannot host it.

        Checks the kernel target tree and `nvme` through the same root wrapper
        the owners will use, removes only this engine's leftover configfs
        objects, and proves the owner control ports are free.
        """
        script = (
            'set -e; test -d /sys/kernel/config/nvmet; '
            'test -d /sys/kernel/config/nvmet/subsystems; '
            'command -v nvme >/dev/null; '
            'stale=0; '
            'for c in /sys/class/nvme/nvme*; do '
            '  [ -e "$c/subsysnqn" ] || continue; '
            '  nqn=$(cat "$c/subsysnqn" 2>/dev/null || true); '
            f'  case "$nqn" in {owner_lifecycle.NQN_PREFIX}*) '
            '    echo "STALE $c $nqn"; '
            '    echo 1 > "$c/delete_controller" 2>/dev/null || stale=1; '
            '  esac; '
            'done; '
            '[ "$stale" -eq 0 ] || { echo STALE-CONTROLLERS; exit 3; }; '
            'echo PREFLIGHT-OK')
        result = subprocess.run(self._root_shell_argv(script), capture_output=True,
                                text=True, timeout=180)
        (self.run_dir / 'logs/preflight.log').write_text(
            f'exit {result.returncode}\n{result.stdout}\n{result.stderr}\n')
        if result.returncode != 0 or 'PREFLIGHT-OK' not in result.stdout:
            raise RuntimeError('the root wrapper cannot see nvmet/configfs/nvme')
        cleanup = subprocess.run(
            self._root_shell_argv(owner_lifecycle.cleanup_script()),
            capture_output=True, text=True, timeout=180)
        (self.run_dir / 'logs/preflight-cleanup.log').write_text(
            f'exit {cleanup.returncode}\n{cleanup.stdout}\n{cleanup.stderr}\n')
        if ('COMPLETE' not in cleanup.stdout
                or 'REMAINS' in cleanup.stdout or 'FAILED' in cleanup.stdout):
            raise RuntimeError('tidehunter configfs objects remain before the run')
        for row in self.plan['validators']:
            for slot in row['owners']:
                for process in slot['owner_processes']:
                    host, port = process['control'].rsplit(':', 1)
                    with socket.socket() as probe:
                        probe.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
                        try:
                            probe.bind((host, int(port)))
                        except OSError as error:
                            raise RuntimeError(
                                f'owner control endpoint {process["control"]} '
                                f'is not free: {error}') from error
        log('mixed preflight: configfs clean, owner control ports free')

    def schema_pass(self):
        """Export the two native key shapes from one short native open.

        The export is the fork's own `SUI_SHARDED_WAL_SCHEMA_OUTPUT` path and
        the provisioning below is `experiments/sui-checkpoint`'s deployment.
        """
        row = self.plan['validators'][0]
        schema = self.run_dir / 'schema'
        # The sharded-wal binary requires a document even when every store of
        # this short open is native, so the export uses the empty-database one.
        config = schema / 'config.json'
        config.write_text(json.dumps(
            planning.distributed_config('native', row['live']),
            indent=2, sort_keys=True) + '\n')
        env = dict(row['env'])
        env['SUI_SHARDED_WAL_CONFIG'] = str(config)
        env['SUI_SHARDED_WAL_SCHEMA_OUTPUT'] = str(schema)
        service = Service('schema-export', [self.sui_node, '--config-path', row['config']],
                          run=self, role='schema-export', root=self.args.root,
                          env=env, log_path=self.run_dir / 'logs/schema-export.log')
        service.start()
        self.services.append(service)

        def shapes():
            return all((schema / namespace / 'shape.json').is_file()
                       for namespace in planning.REMOTE_NAMESPACES)
        try:
            wait_for(shapes, READY_SECONDS, what='native schema export')
        finally:
            self.teardown_records.append(service.stop())
            if service in self.services:
                self.services.remove(service)
        log('native schema exported: '
            + ', '.join(planning.REMOTE_NAMESPACES))
        # The export opened the databases; a remote run must start from clean
        # directories because a TH directory's backend is recorded on disk.
        # Under --root the files belong to root, so the removal uses the same
        # wrapper; a user-side rmtree would leave the native markers behind.
        paths = [self.run_dir / f'data/validator-{index}'
                 for index in range(planning.COMMITTEE)]
        paths.append(self.run_dir / 'data/consensus-0')
        self.remove_paths(paths)

    def root_mkdir(self, path):
        path = Path(path)
        script = (f'mkdir -p {path} && chmod 755 {path} && '
                  f'chmod 755 {path.parent} 2>/dev/null || true')
        result = subprocess.run(self._root_shell_argv(script),
                                capture_output=True, text=True, timeout=120)
        if result.returncode != 0:
            raise RuntimeError(f'cannot create owner root {path}: '
                               f'{result.stderr[-300:]}')

    def remove_paths(self, paths):
        paths = [str(path) for path in paths if Path(path).exists()]
        if not paths:
            return
        if self.args.root:
            script = 'rm -rf ' + ' '.join(f"'{path}'" for path in paths)
            result = subprocess.run(self._root_shell_argv(script),
                                    capture_output=True, text=True, timeout=300)
            if result.returncode != 0:
                raise RuntimeError(f'root cleanup failed: {result.stderr[-500:]}')
        else:
            for path in paths:
                shutil.rmtree(path, ignore_errors=True)

    def write_fullnode_config(self):
        """The fullnode keeps every store native even in the mixed arm."""
        fullnode = self.plan['fullnode']
        path = Path(fullnode['remote_config'])
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(json.dumps(
            planning.distributed_config('native', fullnode['live']),
            indent=2, sort_keys=True) + '\n')
        log(f'fullnode config {path}: databases={{}}')

    def provision(self):
        schema_rows = deployment.schemas(self.run_dir / 'schema', 'native')
        missing = [name for name in planning.REMOTE_NAMESPACES if name not in schema_rows]
        if missing:
            raise ValueError(f'native export lacks {missing}')
        shape_yamls = {}
        for namespace in planning.REMOTE_NAMESPACES:
            shape = self.run_dir / 'schema' / namespace / 'shape.yaml'
            shape_yamls[namespace] = shape.read_text()
        selected = {name: schema_rows[name] for name in planning.REMOTE_NAMESPACES}
        for index, row in enumerate(self.plan['validators']):
            directory = Path(row['deployment_dir'])
            if directory.exists():
                # Fail closed: an existing deployment tree is evidence
                # (config.json, nodes.json) that must not be overwritten.
                # Relaunch into a fresh workdir instead.
                raise ValueError(f'{directory}: deployment directory already exists; '
                                 'choose a fresh --workdir')
            # The engine refuses a target path whose ancestors are not root
            # owned and non-writable by group/other. The coordinator tree is
            # user owned, so owner state and WALs live under the root-owned
            # rehearsal root instead.
            guest_root = (Path(REHEARSAL_ROOT) / 'sui-tps' / self.run_id
                          / f'validator-{index}')
            self.root_mkdir(guest_root)
            hosts = [slot['address'] for slot in row['owners']]
            config, nodes = deployment.prepare(
                directory, selected, row['live'], shape_yamls=shape_yamls,
                hosts=hosts, port=planning.CONTROL_PORT_BASE
                + planning.CONTROL_PORT_STRIDE * index,
                transport='tcp', coordinator_cache=self.args.coordinator_cache_mib
                * deployment.MIB, shard_cache=0,
                owners=planning.DEFAULT_OWNERS,
                owner_tier=('synchronous' if self.args.sync_writes else 'native'),
                live_transport='tcp', guest_root=guest_root,
                visibility=self.args.visibility, recovery=self.args.recovery)
            # prepare() writes TLS under the deployment directory but the
            # launch/config name the runtime root; with a separate guest root
            # the material must be copied there as root.
            if guest_root != directory:
                script = (f'mkdir -p {guest_root}/tls && '
                          f'cp -a {directory}/tls/. {guest_root}/tls/ && '
                          f'chmod -R a+rX {guest_root}/tls')
                result = subprocess.run(self._root_shell_argv(script),
                                        capture_output=True, text=True, timeout=120)
                if result.returncode != 0:
                    raise RuntimeError(f'cannot stage owner TLS: {result.stderr[-300:]}')
            namespaces = set(config['databases'])
            if namespaces != set(planning.REMOTE_NAMESPACES):
                raise ValueError(f'validator {index} provisioned {sorted(namespaces)}')
            # Production geometry: 1 GiB fragments everywhere. The native arm
            # keeps TH_FRAG_SIZE unset (prod default 1 GiB); a remote store is
            # refused at >= 1 GiB, so it uses the largest 4 KiB-aligned value
            # below it. durable_cut is left unset: the engine default is
            # owners x fragment_bytes with lag_ms 1000.
            config_path = directory / 'config.json'
            document = json.loads(config_path.read_text())
            if deployment.contract_modes(document) != (self.args.visibility, self.args.recovery):
                raise ValueError(f'validator {index} prepared contract modes differ from the plan')
            for database in document['databases'].values():
                database['storage']['fragment_bytes'] = planning.REMOTE_FRAGMENT_BYTES
                database['storage']['wal_file_bytes'] = planning.OWNER_WAL_FILE_BYTES
                # A 1 GiB WAL prewrite per owner is slow on one disk; the
                # coordinator's remote-operation deadline must admit it.
                database['timeout'] = {'secs': 120, 'nanos': 0}
                database['live_nvme']['connect_timeout_ms'] = 120000
                database['live_nvme']['io_timeout_ms'] = 120000
            config_path.write_text(json.dumps(document, indent=2) + '\n')
            self.plan['placement']['geometry'] = dict(
                native_fragment_bytes=planning.PRODUCTION_FRAGMENT_BYTES,
                native_source='TH_FRAG_SIZE unset; typed-store prod default',
                remote_fragment_bytes=planning.REMOTE_FRAGMENT_BYTES,
                remote_fragment_reason='engine rejects fragment_bytes >= 1 GiB',
                wal_file_bytes=planning.OWNER_WAL_FILE_BYTES,
                durable_cut=dict(lag_bytes='unset: owners x fragment_bytes',
                                  lag_ms=planning.DURABLE_CUT_LAG_MS,
                                  owners=planning.DEFAULT_OWNERS),
                provision_timeout_seconds=120)
            # The owner state lives under a root-owned tree, where this process
            # cannot create the stop marker. The marker stays in the
            # user-owned deployment directory; the owner reads it as root.
            import yaml
            for node in nodes:
                launch_path = Path(node['launch'])
                launch = yaml.safe_load(launch_path.read_text())
                stop = str(launch_path.parent / 'stop')
                launch['stop_file'] = stop
                launch_path.write_text(yaml.safe_dump(launch, sort_keys=False))
                node['stop'] = stop
            (directory / 'nodes.json').write_text(
                json.dumps(nodes, indent=2) + '\n')
            for node in nodes:
                # The owner publishes its ready file under the runtime root;
                # with a separate guest root that tree is ours to create.
                self.root_mkdir(Path(node['ready']).parent)
            # `prepare` sizes each validator's live-target window as if it were
            # alone on the host, but configfs port IDs are global. Shift each
            # validator's window by two partitions' worth of IDs so four
            # coordinators on one machine never share a port object.
            import yaml
            for node in nodes:
                launch_path = Path(node['launch'])
                launch = yaml.safe_load(launch_path.read_text())
                pool = launch['host']['live_target_pool']
                shift = 128 * index
                # 1 GiB prewrite per owner exceeds prepare()'s 60 s default.
                launch['limits']['io_timeout'] = {'secs': 300, 'nanos': 0}
                # The shakedown does not need prewritten WAL files, and the
                # owner's provisioning must finish inside the coordinator's
                # 120 s static limit.
                launch['host']['wal_prewrite'] = False
                for field in ('public_port_base', 'public_service_base',
                              'commissioning_port_base',
                              'commissioning_service_base'):
                    pool[field] += shift
                launch_path.write_text(yaml.safe_dump(launch, sort_keys=False))
                node['live_target_pool'] = pool
            for node in nodes:
                namespace_index = planning.REMOTE_NAMESPACES.index(node['namespace'])
                role = f'owner-{index}-ns{namespace_index}-p{node["partition"]}'
                service = Service(
                    role, [self.storage_node, '--experimental-storage-node', node['launch']],
                    run=self, role=role,
                    root=self.args.root, env={'RUST_LOG': 'warn'},
                    log_path=self.run_dir / 'logs' / f'{role}.log')
                service.stop_file = node['stop']
                service.start()
                self.owner_services.append(service)
                self.services.append(service)
                wait_for(lambda path=node['ready']: Path(path).is_file(),
                         READY_SECONDS, what=f'owner {index}/{node["partition"]} ready',
                         interval=0.1)
            log(f'validator {index}: {len(nodes)} owners ready, '
                f'namespaces {sorted(namespaces)}')
            row['distributed_config'] = dict(
                root=config['root'], databases=list(config['databases']),
                endpoints={name: [endpoint['address']
                                  for endpoint in database['endpoints']]
                           for name, database in config['databases'].items()})
        (self.run_dir / 'plan.json').write_text(planning.plan_json(self.plan))

    def start_nodes(self):
        """Start the committee; mixed mode opens one validator's remote stores at a time.

        Opening a mixed validator provisions its remote databases: every owner
        preallocates its 1 GiB WAL and exports a live target. Four coordinators
        doing that at once on one workstation contend for the same disk, which
        stretches a new-database open well past the engine's 120 s static limit
        even though one validator's provisioning is short. In the cloud each
        validator provisions on its own host, so serializing the opens here is
        what makes the local mixed arm match the per-validator cost it is meant
        to model. Native stores open locally and keep starting together.
        """
        staggered = self.args.mode == 'mixed'
        for row in self.plan['validators']:
            service = Service(
                f'validator-{row["index"]}',
                [self.sui_node, '--config-path', row['config']],
                run=self, role=f'validator-{row["index"]}', root=self.args.root,
                env=row['env'],
                log_path=self.run_dir / 'logs' / f'validator-{row["index"]}.log')
            service.start()
            self.services.append(service)
            if staggered:
                self.wait_validator_open(row)
        fullnode = self.plan['fullnode']
        service = Service('fullnode', [self.sui_node, '--config-path', fullnode['config']],
                          run=self, role='fullnode', root=self.args.root,
                          env=fullnode['env'],
                          log_path=self.run_dir / 'logs/fullnode.log')
        service.start()
        self.services.append(service)

    def wait_validator_open(self, row):
        """Block until one mixed validator's remote stores are open and serving metrics.

        `validator_ready` is the same predicate the all-validators wait uses;
        using it here means the next validator's provisioning starts only after
        this one's stores are open, so the one-disk provisioning of two
        coordinators never overlaps.
        """
        started = time.monotonic()
        last = started
        while self.validator_ready(row) is None:
            now = time.monotonic()
            if now - started > READY_SECONDS:
                raise TimeoutError(
                    f'validator-{row["index"]} open did not happen within '
                    f'{READY_SECONDS}s')
            if now - last >= 15:
                last = now
                log(f'validator-{row["index"]} open: {now - started:.0f}s')
            time.sleep(0.25)
        log(f'validator-{row["index"]} open: {time.monotonic() - started:.0f}s')

    def validator_ready(self, row):
        """A validator has no HTTP APIs; readiness is its metrics surface.

        `sui-node` returns from `build_http_servers` for non-fullnodes, so a
        JSON-RPC probe can never succeed. The scrape must instead show the
        transaction driver and the checkpoint executor, which are constructed
        after the authority and epoch stores are open.
        """
        if not self.service_for(f'validator-{row["index"]}').alive():
            raise RuntimeError(f'validator-{row["index"]} exited during startup')
        try:
            text = http_get(f'http://127.0.0.1:{row["ports"]["metrics"]}/metrics',
                            timeout=5)
        except Exception:
            return None
        samples = metrics.parse_text(text)
        families = metrics.families(samples)
        # The transaction-driver family is lazy (it appears with the first
        # observation), so readiness rests on the metrics registered when the
        # epoch store and checkpoint executor are constructed.
        if not ({'uptime', 'checkpoint_exec_epoch'} <= families
                or {'uptime', 'last_executed_checkpoint'} <= families):
            return None
        return dict(
            last_executed_checkpoint=int(
                metrics.optional_scalar(samples, 'last_executed_checkpoint') or 0),
            epoch=metrics.optional_scalar(samples, 'checkpoint_exec_epoch'),
            uptime=metrics.optional_scalar(samples, 'uptime'))

    def service_for(self, name):
        for service in self.services:
            if service.name == name:
                return service
        raise RuntimeError(f'{name}: service is not tracked')

    def wait_ready(self):
        ready = {'validators': None}

        def validators_ready():
            rows = []
            for row in self.plan['validators']:
                state = self.validator_ready(row)
                if state is None:
                    return False
                rows.append(state)
            ready['validators'] = rows
            return True

        started = time.monotonic()
        last = [started]
        def progress():
            if time.monotonic() - last[0] >= 30:
                last[0] = time.monotonic()
                log(f'validator startup: {time.monotonic() - started:.0f}s '
                    f'(allow {READY_SECONDS}s)')
            return False
        while not validators_ready():
            progress()
            if time.monotonic() - started > READY_SECONDS:
                raise TimeoutError(
                    f'validator startup did not happen within {READY_SECONDS}s')
            time.sleep(0.5)
        log(f'validators ready: {ready["validators"]}')
        fullnode = self.plan['fullnode']

        # The fullnode is the only node with JSON-RPC. Its first non-genesis
        # checkpoint proves a quorum of the committee is executing, not just
        # that each process opened its stores.
        sync_started = time.monotonic()
        last_sync = [sync_started]
        def synced():
            # `sui_getChainIdentifier` is the call the stress client makes while
            # it builds its proxy; on a fresh fullnode it fails closed with
            # "the embedded rpc-store's live index has no committed checkpoint
            # yet" until the live indexer commits its first checkpoint. Requiring
            # it here means the load never starts against an unindexed tip.
            try:
                latest = int(rpc(fullnode['rpc']))
                chain = rpc(fullnode['rpc'], 'sui_getChainIdentifier', [])
            except Exception:
                latest, chain = None, None
            if time.monotonic() - last_sync[0] >= 30:
                last_sync[0] = time.monotonic()
                log(f'fullnode sync: {time.monotonic() - sync_started:.0f}s '
                    f'latest={latest} chain={bool(chain)} '
                    f'(allow {SYNC_SECONDS}s)')
            return latest is not None and latest >= 1 and bool(chain)
        while not synced():
            if time.monotonic() - sync_started > SYNC_SECONDS:
                raise TimeoutError(
                    f'fullnode checkpoint sync did not happen within {SYNC_SECONDS}s')
            time.sleep(0.5)
        log(f'fullnode at checkpoint {rpc(fullnode["rpc"])}')
        # The index commits moments after the first checkpoint; give it a bounded
        # settle window instead of racing the load's first read-after-write.
        time.sleep(FULLNODE_SETTLE_SECONDS)
        for service in self.services:
            if not service.alive():
                raise RuntimeError(f'{service.name} exited during startup')

    def gas_owner(self):
        result = subprocess.run(
            [str(self.sui), 'keytool', '--keystore-path',
             str(self.plan['genesis']['keystore']), 'list', '--json'],
            capture_output=True, text=True, timeout=120,
            env={**os.environ, 'SUI_CONFIG_DIR': str(self.run_dir / 'data/genesis')})
        if result.returncode != 0:
            raise RuntimeError(f'sui keytool failed: {result.stderr[-500:]}')
        payload = json.loads(result.stdout)
        keys = payload.get('keys') if isinstance(payload, dict) else payload
        if not keys or not isinstance(keys[0], dict):
            raise ValueError('the genesis keystore carries no address')
        # `sui keytool list --json` serializes the address as `suiAddress`.
        owner = (keys[0].get('suiAddress') or keys[0].get('sui_address')
                 or keys[0].get('address'))
        if not owner:
            raise ValueError('the genesis keystore carries no address')
        self.plan['load']['gas_owner'] = owner
        (self.run_dir / 'plan.json').write_text(planning.plan_json(self.plan))
        log(f'primary gas owner {owner}')
        return owner

    # -- load -------------------------------------------------------------
    def stress_phase(self, phase, owner, *, warmup=False):
        stats_path = self.run_dir / 'logs' / (
            f'{"warmup" if warmup else phase["id"]}-stats.json')
        log_name = f'{"warmup" if warmup else phase["id"]}.log'
        phase = dict(phase)
        if warmup:
            phase = dict(phase, target_qps=self.args.warmup_tps,
                         duration=f'{self.args.warmup_seconds}s')
        argv = planning.stress_argv(
            self.stress, self.plan['genesis']['blob'],
            self.plan['genesis']['keystore'], owner, self.plan['fullnode']['rpc'],
            phase, in_flight_ratio=self.args.in_flight_ratio,
            workers=self.args.workers, client_threads=self.args.client_threads,
            server_threads=self.args.server_threads,
            transfer_accounts=self.args.transfer_accounts,
            stats_path=stats_path, use_fullnode=self.args.use_fullnode)
        service = Service('warmup' if warmup else f'stress-{phase["id"]}', argv,
                          run=self, role='stress', root=False,
                          env={'RUST_LOG': 'warn'},
                          log_path=self.run_dir / 'logs' / log_name)
        service.start()
        if service.process is not None:
            self.sampler.watch(service.process.pid,
                               'warmup' if warmup else f'stress-{phase["id"]}')
        # The measured window starts at the first submitted transaction. A
        # client that dies during bank setup is named here, not after 300 s.
        def started():
            if service.process.poll() is not None:
                raise RuntimeError(f'{phase["id"]}: stress exited before its '
                                   f'first submission (code {service.process.returncode})')
            try:
                text = http_get(f'http://127.0.0.1:{planning.STRESS_METRICS_PORT}/metrics')
                return _stress_submitted(text) > 0
            except RuntimeError:
                raise
            except Exception:
                return False
        wait_for(started, 300, what=f'{phase["id"]} first submission', interval=0.5)
        start_ns = now_ns()
        start = self.sampler.await_snapshot(start_ns, 'stress')
        end_wall = time.monotonic() + phase['seconds'] + 600
        while service.process.poll() is None:
            if time.monotonic() > end_wall:
                raise TimeoutError(f'{phase["id"]}: stress did not exit')
            time.sleep(0.5)
        end_ns = now_ns()
        time.sleep(SAMPLE_SECONDS)
        end = self.sampler.snapshot_with('stress', end_ns)
        window = (end['unix_ns'] - start['unix_ns']) / 1e9
        if window <= 0:
            raise RuntimeError(f'{phase["id"]}: empty measurement window')
        text = (self.run_dir / 'logs' / log_name).read_text(errors='replace')
        report_row = None
        try:
            report_row = metrics.parse_benchmark_report(text)
        except ValueError as error:
            self.errors.append(dict(phase=phase['id'], error=str(error)))
        stats = None
        if stats_path.is_file():
            try:
                stats = metrics.parse_stress_stats(stats_path.read_text())
            except (ValueError, json.JSONDecodeError) as error:
                self.errors.append(dict(phase=phase['id'], error=str(error)))
        service.stop()
        return dict(phase=phase, start=start, end=end, window=window,
                    report=report_row, stats=stats, service=service)

    def measured_phase(self, phase, owner):
        record = self.stress_phase(phase, owner)
        start, end = record['start'], record['end']
        start_client = start['nodes'].get('stress') or {}
        end_client = end['nodes'].get('stress') or {}
        client = metrics.phase_client_metrics(
            metrics.expand(start_client), metrics.expand(end_client),
            window_seconds=record['window'], target_qps=phase['target_qps'])
        if not client.get('measured_count'):
            self.errors.append(dict(phase=phase['id'],
                                    error='client scrape window is empty'))
        gauges = []
        with self.sampler._lock:
            for snapshot in self.sampler.snapshots:
                if not start['unix_ns'] <= snapshot['unix_ns'] <= end['unix_ns']:
                    continue
                compact = snapshot['nodes'].get('stress')
                if compact is None:
                    continue
                for row in compact.get('num_in_flight', []):
                    gauges.append(row['value'])
        client['mean_in_flight'] = metrics.mean_gauge(gauges)
        client['max_in_flight'] = metrics.max_gauge(gauges)
        nodes = {}
        for row in self.plan['validators']:
            name = f'validator-{row["index"]}'
            before = start['nodes'].get(name)
            after = end['nodes'].get(name)
            if before is None or after is None:
                self.errors.append(dict(phase=phase['id'], node=name,
                                        error='missing node scrape'))
                continue
            nodes[str(row['index'])] = metrics.phase_node_metrics(
                metrics.expand(before), metrics.expand(after),
                window_seconds=record['window'])
        # The fullnode keeps every store native, but it is a distinct process
        # role with its own adapter counters: report them next to a validator's.
        fullnode_before = start['nodes'].get('fullnode')
        fullnode_after = end['nodes'].get('fullnode')
        if fullnode_before is not None and fullnode_after is not None:
            nodes['fullnode'] = metrics.phase_node_metrics(
                metrics.expand(fullnode_before), metrics.expand(fullnode_after),
                window_seconds=record['window'])
        resources = metrics.resource_delta(
            self.sampler.rows_between(start['unix_ns'], end['unix_ns']),
            window_seconds=record['window'])
        host = metrics.host_saturation(
            self.sampler.host_between(start['unix_ns'], end['unix_ns']),
            window_seconds=record['window'])
        disk_rows = {}
        if self.args.mode == 'mixed':
            for row in self.plan['validators']:
                try:
                    disk_rows[row['index']] = disk.sample(
                        row['live'], list(planning.REMOTE_NAMESPACES))
                except (OSError, ValueError) as error:
                    self.errors.append(dict(phase=phase['id'], disk=str(error)))
        result = dict(
            id=record['phase']['id'], target_qps=phase['target_qps'],
            seconds=phase['seconds'], mix=phase.get('mix', self.plan['load']['mix']),
            starts_unix_ns=start['unix_ns'], ends_unix_ns=end['unix_ns'],
            measured_window_seconds=record['window'],
            client=client, nodes=nodes, resources=resources, host=host,
            stress_report=record['report'], stress_stats=record['stats'],
            disk=disk_rows)
        self.records.append(result)
        log(f'{phase["id"]}: tps={client["tps"]:.1f} target={phase["target_qps"]} '
            f'err={client["error_rate"]} inflight={client["mean_in_flight"]}')
        return result

    # -- teardown ---------------------------------------------------------
    def teardown(self):
        if self.plan is None:
            return
        deadline = time.monotonic() + TEARDOWN_SECONDS
        for service in reversed(self.services):
            if service.stopped is None:
                remaining = deadline - time.monotonic()
                grace = max(1.0, min(STOP_GRACE_SECONDS, remaining))
                try:
                    record = service.stop(stop_file=service.stop_file, grace=grace)
                    record['teardown_budget_seconds'] = TEARDOWN_SECONDS
                    self.teardown_records.append(record)
                except Exception as error:  # a failed stop is recorded, not raised
                    self.errors.append(dict(teardown=service.name, error=repr(error)))
        if self.proc_reader is not None:
            try:
                self.proc_reader.stop()
            except Exception as error:
                self.errors.append(dict(teardown='proc-reader', error=repr(error)))
            self.proc_reader = None
        if self.args.mode == 'mixed' and not self.args.keep_data:
            self.cleanup_targets()
        if self.args.root:
            self.reclaim()

    def cleanup_targets(self):
        """Remove only tidehunter-prefixed configfs objects after the owners."""
        try:
            script = owner_lifecycle.cleanup_script()
            for name in ('configfs-cleanup-before', 'configfs-cleanup-after'):
                result = subprocess.run(self._root_shell_argv(script),
                                        capture_output=True, text=True, timeout=180)
                (self.run_dir / 'logs' / f'{name}.log').write_text(
                    f'exit {result.returncode}\n{result.stdout}\n{result.stderr}\n')
        except Exception as error:
            self.errors.append(dict(cleanup='configfs', error=repr(error)))

    def _root_shell_argv(self, script):
        command = list(ROOT_PREFIX) + ['bash', '-c', script]
        return command

    def reclaim(self):
        uid, gid = os.getuid(), os.getgid()
        script = f'chown -R {uid}:{gid} {self.run_dir}'
        result = subprocess.run(self._root_shell_argv(script), capture_output=True,
                                text=True, timeout=600)
        if result.returncode != 0:
            self.errors.append(dict(reclaim=result.stderr[-500:]))

    # -- report -----------------------------------------------------------
    def write_report(self):
        genesis = self.plan['genesis']['blob']
        genesis_sha = sha256(genesis) if Path(genesis).is_file() else None
        artifacts = dict(run=str(self.run_dir), plan=str(self.run_dir / 'plan.json'),
                         logs=str(self.run_dir / 'logs'),
                         genesis=str(genesis) if Path(genesis).is_file() else None)
        document = report.build_results(
            plan=self.plan, run_id=self.run_id, created_unix_ns=now_ns(),
            binary_sha256=sha256(self.sui_node), genesis_sha256=genesis_sha,
            phases=[{**row, 'resources': row['resources']} for row in self.records],
            artifacts=artifacts)
        document['teardown'] = self.teardown_records
        document['sampler_errors'] = dict(
            total=(self.sampler.error_count if self.sampler else 0),
            first=(self.sampler.errors if self.sampler else []))
        document['errors'] = self.errors
        paths = report.write(document, self.run_dir)
        log(f'report: {paths["report"]}')
        return paths

    def cleanup_data(self):
        if self.args.keep_data:
            log('keeping database and WAL data (--keep-data)')
            return
        data = self.run_dir / 'data'
        genesis = data / 'genesis'
        if genesis.is_dir():
            # The patched node configs and the genesis blob are small evidence
            # for the document; the databases around them are bulk.
            shutil.copytree(genesis, self.run_dir / 'genesis', dirs_exist_ok=True)
        shutil.rmtree(data, ignore_errors=True)
        if self.args.mode == 'mixed':
            for storage in (self.run_dir / 'deploy').glob('*/*/node-*/storage'):
                shutil.rmtree(storage, ignore_errors=True)
            owner_root = Path(REHEARSAL_ROOT) / 'sui-tps' / self.run_id
            if owner_root.exists():
                subprocess.run(self._root_shell_argv(f'rm -rf {owner_root}'),
                               check=False, capture_output=True, timeout=300)
        log(f'removed {data} and owner storage')

    # -- driver -----------------------------------------------------------
    def execute(self):
        started = time.monotonic()
        self.prepare_workdir()
        self.begin()
        if self.args.mode == 'mixed' and not self.args.allow_unlocked:
            self.acquire_lock()
        try:
            if self.args.mode == 'mixed':
                self.preflight_mixed()
            self.genesis()
            if self.args.mode == 'mixed':
                self.schema_pass()
                self.provision()
                self.write_fullnode_config()
            else:
                self.write_native_configs()
            self.start_nodes()
            pids = {service.pid: service.role for service in self.services
                    if service.pid is not None and service.alive()}
            nodes = {f'validator-{row["index"]}':
                     f'http://127.0.0.1:{row["ports"]["metrics"]}/metrics'
                     for row in self.plan['validators']}
            nodes['fullnode'] = (f'http://127.0.0.1:'
                                 f'{self.plan["fullnode"]["ports"]["metrics"]}/metrics')
            nodes['stress'] = f'http://127.0.0.1:{planning.STRESS_METRICS_PORT}/metrics'
            if self.args.root:
                self.proc_reader = RootProcReader(self).start()
            self.sampler = Sampler(self, nodes, pids,
                                   reader=self.proc_reader).start()
            self.wait_ready()
            owner = self.gas_owner()
            if self.args.warmup_seconds > 0:
                log(f'warmup {self.args.warmup_seconds}s at {self.args.warmup_tps} TPS')
                self.stress_phase(dict(self.plan['load']['phases'][0]),
                                  owner, warmup=True)
            for phase in self.plan['load']['phases']:
                self.measured_phase(dict(phase, mix=self.plan['load']['mix']), owner)
            self.sampler.stop()
        except BaseException as error:
            # A failed run still reports every completed phase; the error is
            # part of the document instead of a traceback-only artifact.
            self.errors.append(dict(stage='run', error=repr(error)))
            if self.sampler is not None:
                try:
                    self.sampler.stop()
                except BaseException:
                    pass
            raise
        finally:
            paths = None
            try:
                self.teardown()
            finally:
                # The report is written after teardown so the document carries
                # the stop records of the services it measured.
                try:
                    if self.plan is not None and self.records:
                        paths = self.write_report()
                except BaseException as report_error:
                    self.errors.append(dict(stage='report',
                                            error=repr(report_error)))
                self.release_lock()
                self.cleanup_data()
                log(f'run finished in {time.monotonic() - started:.0f}s')
        return paths


def _port_open(host, port, timeout=0.3):
    try:
        with socket.create_connection((host, port), timeout=timeout):
            return True
    except OSError:
        return False


def _stress_submitted(text):
    """Cheap `num_submitted` probe used while waiting for the load to start."""
    for line in text.splitlines():
        if line.startswith('num_submitted'):
            try:
                return float(line.rsplit(None, 1)[-1])
            except ValueError:
                return 0.0
    return 0.0


def parse_args(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--mode', choices=planning.MODES, default='native')
    parser.add_argument('--bin-dir', help='directory holding sui, sui-node, stress, storage-node')
    parser.add_argument('--sui')
    parser.add_argument('--sui-node')
    parser.add_argument('--stress')
    parser.add_argument('--storage-node')
    parser.add_argument('--workdir', help='run directory (default scratch/SuiTps/runs/<mode>-<ts>)')
    parser.add_argument('--run-id')
    parser.add_argument('--label', default=planning.LABEL,
                        help='artifact label (LOCAL for a result, SHAKEDOWN for a wiring test)')
    parser.add_argument('--targets', default=None,
                        help='comma-separated TPS targets, one phase each; '
                             'overrides --target-base')
    parser.add_argument('--target-base', type=int, default=planning.LOCAL_BASE,
                        help='first-phase TPS; the second phase is base * 8500/6000 '
                             f'(local default {planning.LOCAL_BASE}, cloud uses 6000)')
    parser.add_argument('--sui-commit', help='Sui source revision the binary was built from')
    parser.add_argument('--engine-snapshot',
                        help='TideHunter engine revision the binary was built against')
    parser.add_argument('--phase-seconds', type=int, default=planning.DEFAULT_PHASE_SECONDS)
    parser.add_argument('--mix', choices=sorted(planning.MIXES), default='transfer')
    parser.add_argument('--committee-size', type=int, default=planning.COMMITTEE,
                        help='validators to run (1..4); genesis, ports and owners follow')
    parser.add_argument('--epoch-duration-ms', type=int, default=planning.EPOCH_MS_DEFAULT)
    parser.add_argument('--warmup-seconds', type=int, default=planning.DEFAULT_WARMUP_SECONDS)
    parser.add_argument('--warmup-tps', type=int, default=50)
    parser.add_argument('--in-flight-ratio', type=int, default=planning.IN_FLIGHT_RATIO)
    parser.add_argument('--workers', type=int, default=planning.WORKERS)
    parser.add_argument('--client-threads', type=int, default=planning.CLIENT_THREADS)
    parser.add_argument('--server-threads', type=int, default=planning.SERVER_THREADS)
    parser.add_argument('--transfer-accounts', type=int,
                        default=planning.TRANSFER_ACCOUNTS)
    parser.add_argument('--coordinator-cache-mib', type=int, default=8)
    parser.add_argument('--use-fullnode', action='store_true',
                        help='submit through the fullnode instead of the validators')
    parser.add_argument('--visibility', choices=('native', 'global_prefix'),
                        default='native',
                        help='coordinator live-visibility mode of the remote stores; '
                             'native is the single-host default')
    parser.add_argument('--recovery', choices=('native', 'committed_witness'),
                        default='native',
                        help='coordinator recovery contract of the remote stores; '
                             'native is the default')
    parser.add_argument('--sync-writes', action='store_true',
                        help='TH_SYNC_WRITES=1 (default 0, matching owner leased_durability native)')
    parser.add_argument('--root', action='store_true',
                        help='run nodes through the privileged nsenter wrapper (mixed mode)')
    parser.add_argument('--genesis-from',
                        help='reuse a genesis tree (a run directory or a genesis '
                             'directory) so the native and mixed arms share one')
    parser.add_argument('--keep-data', action='store_true')
    parser.add_argument('--allow-unlocked', action='store_true',
                        help='mixed mode without the rehearsal lock (never on a shared host)')
    parser.add_argument('--dry-run', action='store_true',
                        help='print the full plan and exit without starting anything')
    parser.add_argument('--json', action='store_true', help='dry run as JSON')
    args = parser.parse_args(argv)
    args.targets_explicit = args.targets is not None
    args.targets = (_targets(args.targets) if args.targets_explicit
                    else planning.paper_targets(args.target_base))
    if args.mode == 'mixed' and not args.root and not args.dry_run:
        parser.error('mixed mode needs --root (NVMe-oF targets and /dev/nvme* are root-only)')
    if args.root and shutil.which('docker') is None:
        parser.error('the privileged root wrapper needs docker')
    return args


def _targets(value):
    if isinstance(value, (list, tuple)):
        return tuple(value)
    result = tuple(int(part) for part in str(value).split(',') if part.strip())
    if not result:
        raise argparse.ArgumentTypeError('at least one target is required')
    return result


def dry_plan(args):
    """The plan a real run would execute, without a genesis or a process."""
    run_id = args.run_id or f'{args.mode}-dry-run'
    workdir = Path(args.workdir) if args.workdir else (RUNS_ROOT / run_id)
    bin_dir = Path(args.bin_dir).resolve() if args.bin_dir else Path('.')
    binaries = {
        'sui': args.sui or (bin_dir / 'sui'),
        'sui_node': args.sui_node or (bin_dir / 'sui-node'),
        'stress': args.stress or (bin_dir / 'stress'),
        'storage_node': args.storage_node or (bin_dir / 'storage-node'),
    }
    plan = planning.build_plan(
        args.mode, workdir=str(workdir), bin_dir=str(bin_dir),
        committee=args.committee_size,
        sui_node=binaries['sui_node'], sui=binaries['sui'],
        stress=binaries['stress'],
        storage_node=binaries['storage_node'] if args.mode == 'mixed' else None,
        targets=args.targets, seconds=args.phase_seconds, mix=args.mix,
        epoch_ms=args.epoch_duration_ms, use_fullnode=args.use_fullnode,
        in_flight_ratio=args.in_flight_ratio, sync_writes=args.sync_writes,
        visibility=args.visibility, recovery=args.recovery)
    planning.validate(plan)
    return plan


def _terminate(signum, _frame):
    # Turn an external stop into an exception so the run's `finally` bounds
    # the teardown instead of leaving nodes and targets behind.
    raise SystemExit(128 + signum)


def main(argv=None):
    args = parse_args(argv)
    if args.dry_run:
        plan = dry_plan(args)
        sys.stdout.write(planning.plan_json(plan) if args.json
                         else planning.plan_text(plan))
        return 0
    signal.signal(signal.SIGTERM, _terminate)
    run = Run(args)
    paths = run.execute()
    print(json.dumps(paths))
    return 0


if __name__ == '__main__':
    sys.exit(main())
