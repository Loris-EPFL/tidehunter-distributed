#!/usr/bin/env python3
"""One live Sui validator benchmark on a four-VM GCP fleet.

The measured validator runs alone on VM-A. Its two owners run on VM-O1 and
VM-O2. VM-N carries the three other validators, one fullnode and the load
generator. Three phases share one fleet: P1 native, P2 distributed with the
caches off, P3 distributed with the caches on.

The pure half of this module (phase plan, genesis argv, config patch, store
configuration argv, node environment, gate, level arithmetic) has no cloud
import and no cloud call. `--dry-run` prints that half and the budget result.
The driver half imports the campaign modules only when it runs.

Plan: checkpoint-work/research/VALIDATOR-BENCH-PLAN-2026-11-29.md
"""
from __future__ import annotations

import argparse
import datetime as dt
import hashlib
import ipaddress
import json
import math
import re
import shlex
import subprocess
import sys
from pathlib import Path

HERE = Path(__file__).resolve()
EXPERIMENTS = HERE.parents[1]
GCP = EXPERIMENTS / 'gcp-rdma'
CHECKPOINT = EXPERIMENTS / 'sui-checkpoint'
for _entry in (str(GCP), str(CHECKPOINT)):
    if _entry not in sys.path:
        sys.path.insert(0, _entry)

import gcp_budget

# ---- fleet ---------------------------------------------------------------
HOSTS = ('A', 'O1', 'O2', 'N')
MEASURED = 'A'
OWNERS = ('O1', 'O2')
LOAD = 'N'
COMMITTEE = 4
OWNER_COUNT = 2
MEASURED_INDEX = 0
REFERENCE_INDEXES = (1, 2, 3)

# ---- timing --------------------------------------------------------------
WINDOW_SECONDS = 900
WARMUP_SECONDS = 300
RAMP_SECONDS = 60
RAMP_RATES = (250, 500, 750, 1000)
MODERATE_FRACTION = 0.4
MODERATE_STEP = 50
MODERATE_FLOOR = 100
MIN_ACHIEVED = 0.95
MAX_ERROR_RATE = 0.01
IN_FLIGHT_RATIO = 4
SHARED_PERCENT = 50
SAMPLER_SECONDS = 10
SYNC_SECONDS = 420
DEFAULT_WINDOW_HOURS = 8
MAX_WINDOW_HOURS = 12
LAUNCHER_HOURS = 6
WATCH_STOP_USD = 495.0

# ---- caches --------------------------------------------------------------
READ_CACHE_MIB = {'P1': 0, 'P2': 0, 'P3': 1024}
VALUE_CACHE_ENV = {'P1': None, 'P2': '0', 'P3': None}
PHASE_LABEL = {
    'P1': 'native baseline',
    'P2': 'distributed, caches off',
    'P3': 'distributed, caches on',
}
PHASES = ('P1', 'P2', 'P3')

# ---- ports ---------------------------------------------------------------
EPOCH_MS = 60 * 60 * 1000
CONTROL_PORT = 24000
FULLNODE_PORTS = dict(json_rpc=9000, metrics=2502, admin=2503, p2p=2501)


def validator_ports(index):
    """The fixed port block of validator `index`, from the genesis offset."""
    if type(index) is not int or not 0 <= index < COMMITTEE:
        raise ValueError('validator index outside the committee')
    base = 2000 + 10 * index
    return dict(network=base, p2p=base + 1, metrics=base + 2,
                json_rpc=2100 + 10 * index, admin=2200 + 10 * index)


# ---- pure: phase plan ----------------------------------------------------
# One step is (id, seconds). P2 and P3 add the owner prepare and start, and
# they do not run the saturation ramp, because phase 1 already found the two
# offered rates.
_COMMON = (('reset', 90), ('genesis', 150), ('patch', 15), ('ship', 120),
           ('start_nodes', 90), ('sync', SYNC_SECONDS),
           ('warmup', WARMUP_SECONDS), ('level_l1', WINDOW_SECONDS),
           ('level_l2', WINDOW_SECONDS), ('stop_nodes', 60), ('collect', 90))
_OWNER_STEPS = (('prepare_owners', 180), ('start_owners', 120))
_RAMP_STEP = (('ramp', RAMP_SECONDS * len(RAMP_RATES)),)


def phase_plan(levels=None):
    """The ordered step list, timing and level record of every phase.

    `levels` is None for the first plan, where P1 runs the ramp, and a
    `(l1, l2)` pair for a replay plan, where every phase uses the same rates.
    """
    if levels is not None:
        levels = _levels(levels)
    plan = []
    for phase in PHASES:
        distributed = phase != 'P1'
        steps = [('reset', 90), ('genesis', 150), ('patch', 15), ('ship', 120)]
        if distributed:
            steps.extend(_OWNER_STEPS)
        steps.extend([('start_nodes', 90), ('sync', SYNC_SECONDS),
                      ('warmup', WARMUP_SECONDS)])
        ramp = phase == 'P1' and levels is None
        if ramp:
            steps.extend(_RAMP_STEP)
        steps.extend((('level_l1', WINDOW_SECONDS), ('level_l2', WINDOW_SECONDS),
                      ('stop_nodes', 60)))
        if distributed:
            steps.append(('stop_owners', 120))
        steps.append(('collect', 90))
        seconds = sum(item[1] for item in steps)
        plan.append(dict(
            id=phase, label=PHASE_LABEL[phase], distributed=distributed,
            binary='sui-node-remote' if distributed else 'sui-node-native',
            schema_export=phase == 'P1', ramp=ramp,
            read_cache_mib=READ_CACHE_MIB[phase],
            value_cache_env=VALUE_CACHE_ENV[phase],
            levels=list(levels) if levels is not None else None,
            steps=[item[0] for item in steps],
            step_seconds={name: value for name, value in steps},
            planned_seconds=seconds,
            planned_minutes=math.ceil(seconds / 60),
        ))
    return plan


def plan_minutes(plan=None):
    return sum(phase['planned_minutes'] for phase in (plan or phase_plan()))


def _levels(value):
    if isinstance(value, str):
        value = tuple(int(part) for part in value.split(','))
    if (not isinstance(value, (list, tuple)) or len(value) != 2
            or any(type(item) is not int or item <= 0 for item in value)
            or value[0] >= value[1]):
        raise ValueError('levels must be two increasing positive integers')
    return tuple(value)


def ramp_levels(probes):
    """Pick (L1, L2) from the four 60 s probes.

    L2 is the highest rate that held its own offer with a low error rate. L1 is
    40 percent of L2, rounded down to the step. Nothing is invented: a probe
    set with no passing rate raises.
    """
    if not probes:
        raise ValueError('the ramp recorded no probe')
    passing = [row for row in probes
               if row.get('passed') is True and row.get('target_qps')]
    if not passing:
        raise ValueError('no ramp rate reached 95 percent of its offer')
    l2 = max(row['target_qps'] for row in passing)
    l1 = max(MODERATE_FLOOR, int(l2 * MODERATE_FRACTION) // MODERATE_STEP * MODERATE_STEP)
    if l1 >= l2:
        l1 = max(MODERATE_FLOOR, l2 // 2)
    if l1 >= l2:
        raise ValueError('the moderate level is not below the saturation level')
    return l1, l2


def level_summary(stats, target_qps):
    """Decode one `--benchmark-stats-path` document into rates and a verdict."""
    if not isinstance(stats, dict) or type(target_qps) is not int or target_qps <= 0:
        raise ValueError('invalid level statistics')
    duration = stats.get('duration')
    if isinstance(duration, dict):
        seconds = duration.get('secs', 0) + duration.get('nanos', 0) / 1e9
    elif isinstance(duration, (int, float)):
        seconds = float(duration)
    else:
        raise ValueError('benchmark statistics carry no duration')
    if seconds <= 0:
        raise ValueError('benchmark duration must be positive')
    success = stats.get('num_success_txes')
    errors = stats.get('num_error_txes')
    if type(success) is not int or type(errors) is not int or success < 0 or errors < 0:
        raise ValueError('benchmark statistics carry no valid transaction counts')
    total = success + errors
    achieved = success / seconds
    error_rate = errors / total if total else 1.0
    return dict(target_qps=target_qps, duration_seconds=round(seconds, 3),
                success_txes=success, error_txes=errors, total_txes=total,
                achieved_tps=round(achieved, 3),
                rate_fraction=round(achieved / target_qps, 6),
                error_rate=round(error_rate, 6),
                passed=(achieved >= MIN_ACHIEVED * target_qps
                        and error_rate <= MAX_ERROR_RATE))


# ---- pure: genesis and config -------------------------------------------
def _ipv4(value):
    address = ipaddress.ip_address(value)
    if address.version != 4:
        raise ValueError('benchmark genesis needs IPv4 addresses')
    return str(address)


def genesis_argv(sui, working_dir, ips, epoch_ms=EPOCH_MS):
    """The exact `sui genesis` command of one phase."""
    ips = [_ipv4(value) for value in ips]
    if len(ips) != COMMITTEE:
        raise ValueError('the committee needs four addresses')
    if epoch_ms != EPOCH_MS:
        raise ValueError('the epoch duration is fixed at one hour')
    return [str(sui), 'genesis', '--working-dir', str(working_dir), '--force',
            '--committee-size', str(COMMITTEE), '--benchmark-ips', ','.join(ips),
            '--epoch-duration-ms', str(epoch_ms)]


def genesis_ips(host_ips):
    """The four benchmark addresses in committee order: A then N three times."""
    history = [host_ips[name] for name in HOSTS]
    return [history[0], history[3], history[3], history[3]]


def validator_config(genesis_dir, index):
    if type(index) is not int or not 0 <= index < COMMITTEE:
        raise ValueError('validator index outside the committee')
    return Path(genesis_dir) / f'validator-config-{index}.yaml'


def genesis_files(genesis_dir):
    directory = Path(genesis_dir)
    names = ['network.yaml', 'genesis.blob', 'fullnode.yaml', 'client.yaml',
             'sui.keystore', 'benchmark.keystore']
    names += [f'validator-config-{index}.yaml' for index in range(COMMITTEE)]
    return [directory / name for name in names]


def config_patches(genesis_dir):
    """The deterministic local-port patch of every node config.

    `sui genesis` takes the JSON-RPC and admin ports from the workstation's
    free-port probe. Those values can collide on a remote VM, so each one is
    replaced here. The metrics address is stated explicitly too.
    """
    directory = Path(genesis_dir)
    rows = []
    for index in range(COMMITTEE):
        ports = validator_ports(index)
        rows.append(dict(path=validator_config(directory, index),
                         json_rpc=f'0.0.0.0:{ports["json_rpc"]}',
                         metrics=f'0.0.0.0:{ports["metrics"]}',
                         admin_port=str(ports['admin']),
                         p2p_listen=None))
    rows.append(dict(path=directory / 'fullnode.yaml',
                     json_rpc=f'127.0.0.1:{FULLNODE_PORTS["json_rpc"]}',
                     metrics=f'0.0.0.0:{FULLNODE_PORTS["metrics"]}',
                     admin_port=str(FULLNODE_PORTS['admin']),
                     p2p_listen=f'0.0.0.0:{FULLNODE_PORTS["p2p"]}'))
    return rows


def _top_level(text, key, value):
    pattern = re.compile(r'^' + re.escape(key) + r':[ \t]*[^\n]*$', re.MULTILINE)
    if len(pattern.findall(text)) != 1:
        raise ValueError(f'config needs exactly one top-level {key!r}')
    return pattern.sub(f'{key}: {value}', text)


def _nested(text, section, key, value):
    lines = text.splitlines(keepends=True)
    start = None
    for number, line in enumerate(lines):
        if line.rstrip('\n').rstrip() == f'{section}:':
            start = number
            break
    if start is None:
        raise ValueError(f'config has no {section!r} section')
    pattern = re.compile(r'^([ \t]+)' + re.escape(key) + r':[ \t]*[^\n]*$')
    for number in range(start + 1, len(lines)):
        line = lines[number].rstrip('\n')
        if line and not line.startswith((' ', '\t')):
            break
        match = pattern.match(line)
        if match:
            lines[number] = f'{match.group(1)}{key}: {value}' + ('\n' if line.endswith('\n') else '')
            return ''.join(lines)
    raise ValueError(f'{section!r} has no {key!r}')


def patch_node_config(text, *, json_rpc, metrics=None, admin_port=None,
                      p2p_listen=None):
    """Replace the deterministic fields of one node config, keep everything else."""
    if not isinstance(text, str) or not text:
        raise ValueError('a node config is required')
    for name, value in (('json_rpc', json_rpc), ('metrics', metrics),
                        ('admin_port', admin_port), ('p2p_listen', p2p_listen)):
        if value is not None and (not isinstance(value, str) or not value):
            raise ValueError(f'{name} must be a nonempty string when set')
    result = _top_level(text, 'json-rpc-address', json_rpc)
    if metrics is not None:
        result = _top_level(result, 'metrics-address', metrics)
    if admin_port is not None:
        result = _top_level(result, 'admin-interface-port', admin_port)
    if p2p_listen is not None:
        result = _nested(result, 'p2p-config', 'listen-address', p2p_listen)
    return result


# ---- pure: distributed store and node environment ------------------------
def prepare_argv(python, script, *, schema_dir, build_dir, output_dir, db_root,
                 guest_root, hosts, live_hosts, read_cache_mib, port=CONTROL_PORT):
    """The exact `prepare_external.py` argv of one distributed phase."""
    hosts = list(hosts)
    live_hosts = list(live_hosts)
    if len(hosts) != OWNER_COUNT or len(live_hosts) != OWNER_COUNT:
        raise ValueError('the measured validator has exactly two owners')
    if len(set(hosts)) != OWNER_COUNT or len(set(live_hosts)) != OWNER_COUNT:
        raise ValueError('owner control and live addresses must be distinct')
    if type(read_cache_mib) is not int or not 0 <= read_cache_mib <= 1024:
        raise ValueError('the read cache is 0 to 1024 MiB')
    if type(port) is not int or not 1024 <= port <= 65000:
        raise ValueError('invalid owner control port')
    for path, name in ((schema_dir, 'schema'), (build_dir, 'build'),
                       (output_dir, 'output'), (db_root, 'db root'),
                       (guest_root, 'guest root')):
        if not Path(path).is_absolute():
            raise ValueError(f'the {name} path must be absolute')
    return [str(python), str(script),
            '--schema', str(schema_dir), '--build', str(build_dir),
            '--output', str(output_dir), '--db-root', str(db_root),
            '--guest-root', str(guest_root),
            '--hosts', ','.join(hosts), '--live-hosts', ','.join(live_hosts),
            '--owners', str(OWNER_COUNT), '--port', str(port),
            '--transport', 'tcp', '--live-transport', 'rdma',
            '--durability-tier', 'native', '--owner-wal', 'harness',
            '--coordinator-cache-mib', str(read_cache_mib),
            '--shard-cache-mib', '0']


def node_env(phase, root, *, distributed_config=None, schema_dir=None):
    """The environment of the measured validator for one phase."""
    if phase not in PHASES:
        raise ValueError('unknown phase')
    root = Path(root)
    env = {'RUST_LOG': 'warn', 'RUST_BACKTRACE': '1'}
    if phase == 'P1':
        env['SUI_SHARDED_WAL_ROOT'] = str(root / 'genesis')
        if schema_dir is not None:
            env['SUI_SHARDED_WAL_SCHEMA_OUTPUT'] = str(schema_dir)
    else:
        if distributed_config is None:
            raise ValueError('a distributed phase needs its store config')
        env['SUI_SHARDED_WAL_CONFIG'] = str(distributed_config)
        value = VALUE_CACHE_ENV[phase]
        if value is not None:
            env['TH_VALUE_CACHE_SIZE'] = value
    return env


def stress_argv(stress, genesis_blob, keystore, gas_owner, qps, stats_path,
                seconds=WINDOW_SECONDS):
    """The exact `stress` command of one level."""
    if type(qps) is not int or qps <= 0:
        raise ValueError('the offered rate must be a positive integer')
    if type(seconds) is not int or seconds <= 0:
        raise ValueError('the level window must be a positive integer')
    return [str(stress), '--num-client-threads', '12',
            '--num-server-threads', '8',
            '--genesis-blob-path', str(genesis_blob),
            '--keystore-path', str(keystore),
            '--primary-gas-owner-id', str(gas_owner),
            '--fullnode-rpc-addresses', f'http://127.0.0.1:{FULLNODE_PORTS["json_rpc"]}',
            '--use-fullnode-for-execution=true',
            '--benchmark-stats-path', str(stats_path),
            'bench', '--target-qps', str(qps),
            '--in-flight-ratio', str(IN_FLIGHT_RATIO),
            '--shared-counter', str(SHARED_PERCENT),
            '--transfer-object', str(SHARED_PERCENT),
            '--run-duration', f'{seconds}s']


# ---- pure: cost and gate -------------------------------------------------
def cost(window_hours, hosts=len(HOSTS)):
    """The reviewed ceiling of one whole-hour window."""
    if type(window_hours) is not int or not 1 <= window_hours <= MAX_WINDOW_HOURS:
        raise ValueError(f'the window is 1 to {MAX_WINDOW_HOURS} whole hours')
    cents = gcp_budget.fleet_ceiling_cents(window_hours, hosts)
    return dict(window_hours=window_hours, hosts=hosts,
                host_hours=hosts * window_hours, ceiling_cents=cents,
                ceiling_usd=cents / 100)


def campaign_gate(*, spent_usd, cap_usd, stop_usd, ceiling_cents):
    """The five-owner predicate: spent plus the window ceiling against the lower limit."""
    for name, value in (('spent', spent_usd), ('cap', cap_usd), ('stop', stop_usd)):
        if type(value) not in (int, float) or value < 0:
            raise ValueError(f'the {name} value must be nonnegative USD')
    if type(ceiling_cents) is not int or ceiling_cents < 0:
        raise ValueError('the ceiling must be nonnegative cents')
    spent = int(round(float(spent_usd) * 100))
    cap = int(round(float(cap_usd) * 100))
    stop = int(round(float(stop_usd) * 100))
    limit = min(cap, stop)
    total = spent + ceiling_cents
    admitted = total <= limit
    return dict(admitted=admitted, spent_cents=spent, spent_usd=spent / 100,
                ceiling_cents=ceiling_cents, ceiling_usd=ceiling_cents / 100,
                total_cents=total, total_usd=total / 100,
                cap_usd=cap / 100, stop_usd=stop / 100,
                limit_cents=limit, limit_usd=limit / 100,
                headroom_cents=max(0, limit - total),
                headroom_usd=max(0, limit - total) / 100,
                deficit_cents=max(0, total - limit),
                deficit_usd=max(0, total - limit) / 100,
                required_limit_usd=total / 100,
                refusal=(None if admitted else
                         f'campaign cap: ${spent / 100:.2f} spent + '
                         f'${ceiling_cents / 100:.2f} for one window exceeds the '
                         f'${limit / 100:.2f} limit; raise the cap and the stop to '
                         f'${total / 100:.2f} to admit it'))


def gate_from_inputs(*, window_hours, spent_usd=None, stop_usd=WATCH_STOP_USD,
                     budget=None):
    """Read the budget, apply the gate, and name the largest window that fits."""
    budget = gcp_budget.load() if budget is None else budget
    campaign = budget.get('campaign')
    if not isinstance(campaign, dict):
        raise ValueError('the budget carries no campaign block')
    file_spent = campaign.get('spent_usd')
    cap = campaign.get('cap_usd')
    spent = file_spent if spent_usd is None else spent_usd
    window = cost(window_hours)
    gate = campaign_gate(spent_usd=spent, cap_usd=cap, stop_usd=stop_usd,
                         ceiling_cents=window['ceiling_cents'])
    alternative = None
    for hours in range(min(LAUNCHER_HOURS, MAX_WINDOW_HOURS), 0, -1):
        candidate = cost(hours)
        if gate['spent_cents'] + candidate['ceiling_cents'] <= gate['limit_cents']:
            alternative = dict(window_hours=hours,
                               ceiling_usd=candidate['ceiling_usd'],
                               total_usd=(gate['spent_cents'] + candidate['ceiling_cents']) / 100,
                               headroom_usd=(gate['limit_cents'] - gate['spent_cents']
                                             - candidate['ceiling_cents']) / 100,
                               source='largest launcher-hour window that admits today')
            break
    decision = five_owner_gate(ceiling_cents=window['ceiling_cents'], budget=budget,
                               stop_usd=stop_usd, spent_usd=spent_usd)
    if decision is None:
        gate['source'] = 'local mirror of manual_campaign.admit_campaign_cap'
    else:
        gate['source'] = 'manual_campaign.admit_campaign_cap'
        gate['admitted'] = decision['admitted']
        gate['refusal'] = decision['refusal']
    return dict(gate=gate, window=window,
                budget=dict(file_spent_usd=file_spent, spent_usd=spent,
                            spent_source=('budget.json' if spent_usd is None
                                          else 'operator override'),
                            cap_usd=cap, stop_usd=stop_usd),
                alternative=alternative)


def five_owner_gate(*, ceiling_cents, budget, stop_usd, spent_usd=None, module=None):
    """Delegate to `manual_campaign.admit_campaign_cap` when it is present.

    That function (`land/five-owner-matrix`, `dd26b8fd`) is the reviewed gate:
    it reads `budget.json` `campaign.spent_usd` and the watch stop. It is not
    in this base, so the local predicate mirrors it and this returns None. When
    the branch lands, the same call becomes the only decision.
    """
    if module is None:
        try:
            import manual_campaign as module
        except Exception:
            return None
    admit = getattr(module, 'admit_campaign_cap', None)
    if admit is None:
        return None
    value = json.loads(json.dumps(budget))
    if spent_usd is not None:
        value['campaign']['spent_usd'] = spent_usd
    try:
        admit(ceiling_cents, value=value, watch_stop_usd=stop_usd)
    except ValueError as exc:
        return dict(admitted=False, refusal=str(exc))
    return dict(admitted=True, refusal=None)


# ---- pure: build capability ---------------------------------------------
REQUIRED_BINARIES = ('sui', 'stress', 'sui-node-native', 'sui-node-remote',
                     'storage-node')


def _sha256(path):
    return hashlib.sha256(Path(path).read_bytes()).hexdigest()


def build_status(build, *, verify_files=False):
    """Whether one frozen build can run the live distributed phases.

    The Sui source decides this, not the harness: `crates/typed-store/src/lib.rs`
    rejects `runs_consensus` under `sharded-wal`, and `crates/sui-node/src/lib.rs`
    calls that gate at startup. `build.py` records the source-bound answer as
    `consensus` in `build-manifest.json`. A bundle with `consensus: false` can
    never start P2 or P3, so it is refused before any cloud call.
    """
    build = Path(build)
    manifest_path = build / 'build-manifest.json'
    row = dict(build=str(build), consensus=None, reason=None, binaries=[],
               missing=[], launchable=False, refusal=None)
    if not build.is_dir():
        row['refusal'] = f'{build}: the build bundle does not exist'
        return row
    if not manifest_path.is_file():
        row['refusal'] = f'{manifest_path}: the build bundle has no manifest'
        return row
    manifest = json.loads(manifest_path.read_text())
    binaries = manifest.get('binaries')
    if not isinstance(binaries, dict):
        row['refusal'] = f'{manifest_path}: the manifest carries no binary hashes'
        return row
    row['consensus'] = manifest.get('consensus') is True
    row['reason'] = manifest.get('consensus_reason')
    row['binaries'] = sorted(binaries)
    row['missing'] = sorted(set(REQUIRED_BINARIES) - set(binaries))
    if verify_files:
        for name in REQUIRED_BINARIES:
            if name not in binaries:
                continue
            path = build / 'binaries' / name
            if not path.is_file():
                row['refusal'] = f'{path}: missing'
                return row
            if _sha256(path) != binaries[name]:
                row['refusal'] = f'{path}: digest differs from the manifest'
                return row
    if not row['consensus']:
        row['refusal'] = ('the frozen Sui build rejects a live consensus node: '
                          + (row['reason'] or
                             'the manifest records no consensus capability'))
    elif row['missing']:
        row['refusal'] = 'the build lacks ' + ', '.join(row['missing'])
    row['launchable'] = row['refusal'] is None
    return row


def admit_validator_build(build, *, verify_files=False):
    row = build_status(build, verify_files=verify_files)
    if not row['launchable']:
        raise ValueError('refusing before any cloud call: ' + row['refusal'])
    return row


def _require_build(args):
    try:
        return admit_validator_build(args.build, verify_files=True)
    except ValueError as exc:
        raise SystemExit(str(exc))


# ---- CLI and dry run -----------------------------------------------------
def dry_run(args):
    """Print the plan, the window and both gates. No cloud import, no cloud call."""
    budget = gcp_budget.load(args.budget) if args.budget else None
    plan = phase_plan(levels=args.levels)
    minutes = plan_minutes(plan)
    setup = 35
    close = 15
    result = gate_from_inputs(window_hours=args.window_hours,
                              spent_usd=args.spent_usd, stop_usd=args.stop_usd,
                              budget=budget)
    build = build_status(args.build)
    window = result['window']
    rate = window['ceiling_cents'] / 100 / (window['hosts'] * window['window_hours'])
    estimated = round((minutes + setup + close) * window['hosts'] * rate / 60, 2)
    refusals = [text for text in (build['refusal'], result['gate']['refusal']) if text]
    out = dict(
        action='dry-run', campaign=args.campaign, fleet=dict(hosts=list(HOSTS),
                                                             names=dict(zip(HOSTS, ('measured validator', 'owner 1', 'owner 2', 'reference committee, fullnode, load')))),
        committee=COMMITTEE, phases=plan, planned_minutes=minutes,
        setup_minutes=setup, close_minutes=close,
        total_minutes=minutes + setup + close,
        estimated_spend_usd=estimated,
        window=window, budget=result['budget'], gate=result['gate'],
        alternative=result['alternative'], build=build, refusals=refusals,
    )
    print(json.dumps(out, indent=2, sort_keys=True))
    return 0 if not refusals else 1


def _run(argv, *, timeout=None):
    completed = subprocess.run(argv, timeout=timeout)
    if completed.returncode != 0:
        raise SystemExit(f'command failed ({completed.returncode}): ' + ' '.join(argv))


def _compute(argv):
    _run([sys.executable, str(GCP / 'gcp_manual_compute.py'), *argv])


def fleet_deadline(window_hours, now=None):
    """A deadline whose rounded-up window is exactly `window_hours`."""
    if type(window_hours) is not int or not 1 <= window_hours <= MAX_WINDOW_HOURS:
        raise ValueError(f'the window is 1 to {MAX_WINDOW_HOURS} whole hours')
    start = now or dt.datetime.now(dt.timezone.utc)
    value = start + dt.timedelta(hours=window_hours) - dt.timedelta(seconds=120)
    return value.replace(microsecond=0).isoformat().replace('+00:00', 'Z')


def create(args):
    """Refuse an incapable build, then apply the budget gate, then create."""
    _require_build(args)
    result = gate_from_inputs(window_hours=args.window_hours,
                              spent_usd=args.spent_usd, stop_usd=args.stop_usd,
                              budget=gcp_budget.load(args.budget) if args.budget else None)
    if not result['gate']['admitted']:
        print(json.dumps(result['gate'], indent=2, sort_keys=True))
        raise SystemExit(result['gate']['refusal'])
    argv = ['create', '--config', str(args.config), '--state', str(args.state),
            '--campaign', args.campaign, '--hosts', str(len(HOSTS)),
            '--role', 'validator', '--stage', 'validator',
            '--deadline', args.deadline or fleet_deadline(args.window_hours),
            '--source-sha256', args.source_sha256,
            '--package', str(args.package), '--spec', str(args.spec),
            '--revision', args.revision,
            '--guest-root', str(args.root)]
    _compute(argv)
    print(json.dumps(result['gate'], indent=2, sort_keys=True))
    return 0


def ready(args):
    _compute(['ready', '--config', str(args.config), '--state', str(args.state),
              '--worker-seconds', str(args.worker_seconds)])
    return 0


def delete(args):
    _compute(['delete', '--config', str(args.config), '--state', str(args.state)])
    return 0


# ---- driver --------------------------------------------------------------
def default_root(campaign):
    """The absolute run root that is identical on every guest."""
    import gcp_manual_compute
    import gcp_runtime
    return Path(gcp_runtime.run_data_root(gcp_manual_compute.fleet_run_id(campaign))) / 'validator'


def _root(args):
    return Path(args.root)


def _fleet(state):
    fleet = state.get('fleet') or [record['fleet'] for record in state.get('instances', [])
                                   if record.get('fleet')]
    if len(fleet) != len(HOSTS):
        raise ValueError('fleet state does not name four hosts')
    return fleet


def _remote(args, bucket=None):
    import gcp_api
    import mailbox_exec
    state = json.loads(Path(args.state).read_text())
    config = gcp_api.campaign_client(
        json.loads(Path(args.config).read_text()))
    return (mailbox_exec.MailboxExec.from_state(args.state, config, bucket=bucket,
                                                timeout_seconds=args.command_seconds),
            state, _fleet(state))


def _by_ip(fleet, address):
    for host in fleet:
        if address in (host.get('internal_ip'), host.get('rdma_ip')):
            return host['name']
    raise ValueError(f'{address}: not a fleet address')


def _host_record(fleet, name):
    for host in fleet:
        if host['name'] == name:
            return host
    raise ValueError(f'{name}: not a fleet host')


def _exec(remote, host, script, *, stdin=None, timeout=None):
    import host_exec
    code, out, err = remote.shell(host, script, stdin=stdin, check=False)
    if code != 0:
        raise host_exec.HostCommandError(
            f'{host}: command failed ({code}): {err.decode(errors="replace")[-2000:]}')
    return out


def _start(remote, host, *, name, cwd, argv, env, log_dir):
    """Start one process in its own session and record its exact PID.

    `setsid` may fork, so `$!` is not the process PID. The command writes `$$`
    from inside the new session and then executes, as `manual_sui.py:869`
    does. The PID file therefore names the process group to stop.
    """
    pidfile = Path(log_dir) / (name + '.pid')
    log = Path(log_dir) / (name + '.log')
    envs = ' '.join(f'{key}={shlex.quote(str(value))}'
                    for key, value in sorted(env.items()))
    program = shlex.join(str(item) for item in argv)
    if envs:
        program = 'env ' + envs + ' ' + program
    inner = f'echo $$ > {shlex.quote(str(pidfile))}; exec {program}'
    script = (f'mkdir -p {shlex.quote(str(log_dir))} && '
              f'cd {shlex.quote(str(cwd))} && '
              f'setsid sh -c {shlex.quote(inner)} </dev/null '
              f'>>{shlex.quote(str(log))} 2>&1 & '
              f'i=0; while [ ! -s {shlex.quote(str(pidfile))} ] && [ "$i" -lt 300 ]; '
              f'do i=$((i+1)); sleep 0.1; done; '
              f'[ -s {shlex.quote(str(pidfile))} ]')
    _exec(remote, host, script)


def _stop(remote, host, *, log_dir, names, grace=30):
    """Stop named process groups, marker-free, with a bounded escalation."""
    for name in names:
        pidfile = shlex.quote(str(Path(log_dir) / (name + '.pid')))
        script = f'''
p={pidfile}
if [ -f "$p" ]; then
  read -r pid <"$p"
  if [ -n "$pid" ] && [ -d "/proc/$pid" ]; then
    kill -TERM -"$pid" 2>/dev/null || kill -TERM "$pid" 2>/dev/null || true
    i=0
    while [ -d "/proc/$pid" ] && [ "$i" -lt {grace} ]; do i=$((i+1)); sleep 1; done
    if [ -d "/proc/$pid" ]; then kill -KILL -"$pid" 2>/dev/null || kill -KILL "$pid" 2>/dev/null || true; fi
  fi
  rm -f "$p"
fi'''
        _exec(remote, host, script)


def _genesis(remote, root, ips):
    _exec(remote, MEASURED, 'mkdir -p ' + shlex.quote(str(root / 'genesis')))
    argv = genesis_argv(root / 'bin' / 'sui', root / 'genesis', ips)
    _exec(remote, MEASURED, shlex.join(argv) +
          f' >>{shlex.quote(str(root / "logs" / "genesis.log"))} 2>&1')


def _pull_genesis(remote, root, local_dir):
    local_dir.mkdir(parents=True, exist_ok=True)
    for path in genesis_files(root / 'genesis'):
        data = remote.read_bytes(MEASURED, path)
        target = local_dir / path.name
        target.write_bytes(data)
    return local_dir


def _patch_and_ship(remote, fleet, local_dir, root):
    for row in config_patches(local_dir):
        text = row['path'].read_text()
        row['path'].write_text(patch_node_config(
            text, json_rpc=row['json_rpc'], metrics=row['metrics'],
            admin_port=row['admin_port'], p2p_listen=row['p2p_listen']))
    for host in fleet:
        name = host['name']
        _exec(remote, name, 'mkdir -p ' + shlex.quote(str(root / 'genesis')))
        remote.stage_tree(name, local_dir, root / 'genesis')


def _pull_schema(remote, root, local_dir):
    listing = _exec(remote, MEASURED,
                    f'find {shlex.quote(str(root / "schema"))} -type f -print').decode()
    paths = [Path(line) for line in listing.splitlines() if line.strip()]
    if not paths:
        raise ValueError('the native phase exported no schema')
    for path in paths:
        relative = path.relative_to(root / 'schema')
        target = local_dir / relative
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_bytes(remote.read_bytes(MEASURED, path))
    return local_dir, len(paths)


def _distributed(args, remote, fleet, root, phase, schema_dir):
    host_ips = {name: _host_record(fleet, name)['internal_ip'] for name in OWNERS}
    live_ips = {name: _host_record(fleet, name)['rdma_ip'] for name in OWNERS}
    output = Path(args.work) / args.run_id / phase
    argv = prepare_argv(sys.executable, CHECKPOINT / 'prepare_external.py',
                        schema_dir=schema_dir, build_dir=Path(args.build),
                        output_dir=output, db_root=root / 'genesis',
                        guest_root=root / 'owners',
                        hosts=[host_ips[name] for name in OWNERS],
                        live_hosts=[live_ips[name] for name in OWNERS],
                        read_cache_mib=READ_CACHE_MIB[phase])
    _run(argv)
    manifest = json.loads((output / 'external-manifest.json').read_text())
    if (manifest.get('owners') != OWNER_COUNT
            or manifest.get('durability_tier') != 'native'
            or manifest.get('transport') != {'kind': 'tcp'}
            or manifest.get('live_transport') != 'rdma'
            or manifest.get('shard_cache_bytes') != 0):
        raise ValueError('the external manifest differs from the phase plan')
    config_name = f'distributed-{phase.lower()}-{READ_CACHE_MIB[phase]}mib.json'
    _exec(remote, MEASURED, f'mkdir -p {shlex.quote(str(root / "distributed"))}')
    remote.send_file(MEASURED, root / 'distributed' / config_name, output / 'config.json')
    for record in manifest['hosts']:
        name = _by_ip(fleet, record['host'])
        _exec(remote, name, f'mkdir -p {shlex.quote(str(root / "owners"))}')
        remote.send_file(name, root / 'owners' / 'stage.tar.gz', Path(record['archive']))
        _exec(remote, name, f'tar -xzf {shlex.quote(str(root / "owners" / "stage.tar.gz"))} '
                            f'-C {shlex.quote(str(root / "owners"))} && '
                            f'rm -f {shlex.quote(str(root / "owners" / "stage.tar.gz"))}')
        for index, command in enumerate(record['commands']):
            log = f'owner-{record["partition"]}-{index}'
            _start(remote, name, name=log, cwd=root / 'owners',
                   argv=command, env={}, log_dir=root / 'logs')
        ready_files = ' '.join(shlex.quote(str(item)) for item in record['ready_files'])
        _exec(remote, name, f'''
i=0
while [ "$i" -lt 180 ]; do
  ok=1
  for f in {ready_files}; do [ -f "$f" ] || ok=0; done
  [ "$ok" -eq 1 ] && exit 0
  i=$((i+1)); sleep 1
done
exit 1''')
    return root / 'distributed' / config_name, manifest


def _start_nodes(remote, fleet, root, phase, distributed_config=None,
                 schema_dir=None):
    measured_env = node_env(phase, root, distributed_config=distributed_config,
                            schema_dir=schema_dir)
    _start(remote, MEASURED, name=f'{phase}-measured', cwd=root,
           argv=[root / 'bin' / PHASE_BINARY[phase], '--config-path',
                 validator_config(root / 'genesis', MEASURED_INDEX)],
           env=measured_env, log_dir=root / 'logs')
    env = {'RUST_LOG': 'warn', 'RUST_BACKTRACE': '1'}
    for index in REFERENCE_INDEXES:
        _start(remote, LOAD, name=f'{phase}-v{index}', cwd=root,
               argv=[root / 'bin' / 'sui-node-native', '--config-path',
                     validator_config(root / 'genesis', index)],
               env=env, log_dir=root / 'logs')
    _start(remote, LOAD, name='fullnode', cwd=root,
           argv=[root / 'bin' / 'sui-node-native', '--config-path',
                 root / 'genesis' / 'fullnode.yaml'],
           env=env, log_dir=root / 'logs')


PHASE_BINARY = {'P1': 'sui-node-native', 'P2': 'sui-node-remote', 'P3': 'sui-node-remote'}


def _alive(remote, host, log_dir, name):
    pidfile = shlex.quote(str(Path(log_dir) / (name + '.pid')))
    code, out, _ = remote.shell(host, f'''
p={pidfile}
[ -f "$p" ] || exit 1
read -r pid <"$p"
[ -n "$pid" ] && [ -d "/proc/$pid" ]''', check=False)
    return code == 0


def _wait_sync(remote, root):
    script = f'''
i=0
while [ "$i" -lt {SYNC_SECONDS // 5} ]; do
  n=$(/usr/bin/python3 - <<'PY'
import json, urllib.request
try:
    body = json.dumps({{"jsonrpc": "2.0", "id": 1,
        "method": "sui_getLatestCheckpointSequenceNumber", "params": []}}).encode()
    req = urllib.request.Request("http://127.0.0.1:{FULLNODE_PORTS["json_rpc"]}", data=body,
                                 headers={{"content-type": "application/json"}})
    print(json.load(urllib.request.urlopen(req, timeout=5))["result"])
except Exception:
    print("")
PY
)
  [ -n "$n" ] && [ "$n" -gt 0 ] && exit 0
  i=$((i+1)); sleep 5
done
exit 1'''
    _exec(remote, LOAD, script)


def _sampler(remote, root, host, phase, stop_path, attempt):
    script = f'''
out={shlex.quote(str(root / "load" / f"samples-{phase}-{host}.csv"))}
stop={shlex.quote(str(stop_path))}
end=$(( $(date +%s) + {SYNC_SECONDS + 2 * WINDOW_SECONDS + WARMUP_SECONDS + 240} ))
printf 'epoch_ms,cpu_user,cpu_system,cpu_idle,mem_total_kb,mem_available_kb,disk_read_sectors,disk_write_sectors\\n' >"$out"
while [ ! -e "$stop" ] && [ "$(date +%s)" -lt "$end" ]; do
  read -r _ u n s i w irq sirq st _ < /proc/stat
  mem=$(awk '/^MemTotal:/{{t=$2}} /^MemAvailable:/{{a=$2}} END{{print t" "a}}' /proc/meminfo)
  disk=$(awk '$3 !~ /^(loop|ram)/{{r+=$6; w+=$10}} END{{print r+0" "w+0}}' /proc/diskstats)
  printf '%s,%s,%s,%s,%s,%s,%s,%s\\n' "$(date +%s%3N)" "$u" "$s" "$i" "${{mem% *}}" "${{mem#* }}" "${{disk% *}}" "${{disk#* }}" >>"$out"
  sleep {SAMPLER_SECONDS}
done'''
    return remote.submit(host, script,
                         operation_id=f'sample-{phase}-{host}-a{attempt}',
                         timeout_seconds=SYNC_SECONDS + 2 * WINDOW_SECONDS + WARMUP_SECONDS + 600)


def _gas_owner(remote, root):
    text = _exec(remote, LOAD,
                 shlex.join([str(root / 'bin' / 'sui'), 'keytool',
                             '--keystore-path', str(root / 'genesis' / 'benchmark.keystore'),
                             'list', '--json']))
    payload = json.loads(text)
    keys = payload.get('keys') if isinstance(payload, dict) else payload
    if not keys or not isinstance(keys[0], dict) or 'sui_address' not in keys[0]:
        raise ValueError('benchmark.keystore carries no address')
    return keys[0]['sui_address']


def _artifacts(directory):
    """The evidence set: summaries, scrapes, samples, logs, the store config.

    Owner archives, TLS material and the pulled genesis tree stay local: they
    are inputs, not results, and the two archives are about 30 MB each.
    """
    import campaign_upload
    directory = Path(directory)
    paths = [directory / name for name in
             ('summary.json', 'levels.json', 'close-out.json',
              'config.json', 'external-manifest.json')]
    for sub in ('evidence', 'raw'):
        root = directory / sub
        if root.is_dir():
            paths.extend(sorted(path for path in root.rglob('*') if path.is_file()))
    return [campaign_upload.artifact(path, str(path.relative_to(directory)))
            for path in paths if path.is_file()]


def _stop_all(remote, fleet, root):
    for host in fleet:
        name = host['name']
        _stop(remote, name, log_dir=root / 'logs', names=[
            'stress', 'sampler', 'fullnode',
            *(f'{phase}-v{index}' for phase in PHASES for index in REFERENCE_INDEXES),
            *(f'{phase}-measured' for phase in PHASES),
            *(f'owner-{partition}-{index}' for partition in range(OWNER_COUNT)
              for index in range(8)),
        ])
    for host in OWNERS:
        import owner_lifecycle
        owner_lifecycle.cleanup_host(remote, host)


def _reset(remote, fleet, root, *, keep_schema):
    _stop_all(remote, fleet, root)
    for host in fleet:
        name = host['name']
        script = (f'rm -rf {shlex.quote(str(root / "genesis" / "authorities_db"))} '
                  f'{shlex.quote(str(root / "genesis" / "consensus_db"))} '
                  f'{shlex.quote(str(root / "genesis" / "full_node_db"))} '
                  f'{shlex.quote(str(root / "logs"))} '
                  f'{shlex.quote(str(root / "load"))} '
                  + ('' if keep_schema else f'{shlex.quote(str(root / "schema"))} ')
                  + f'&& mkdir -p {shlex.quote(str(root / "logs"))} '
                    f'{shlex.quote(str(root / "load"))}')
        if name in OWNERS:
            script += f' && rm -rf {shlex.quote(str(root / "owners"))}'
        _exec(remote, name, script)


def _install(remote, fleet, root, build):
    binaries = Path(build) / 'binaries'
    if not binaries.is_dir():
        raise ValueError(f'{binaries}: not a build directory')
    for host in fleet:
        name = host['name']
        _exec(remote, name, f'mkdir -p {shlex.quote(str(root / "bin"))} '
                            f'{shlex.quote(str(root / "logs"))} '
                            f'{shlex.quote(str(root / "load"))}')
        remote.stage_tree(name, binaries, root / 'bin')


def _scrape_level(remote, root, phase, level, when):
    port = validator_ports(MEASURED_INDEX)['metrics']
    target = root / 'logs' / f'metrics-{phase}-{level}-{when}.prom'
    _exec(remote, MEASURED,
          f'curl -sS --max-time 30 http://127.0.0.1:{port}/metrics > '
          f'{shlex.quote(str(target))}')
    return target


def _stress_level(remote, root, phase, level, qps, gas_owner, seconds, attempt):
    stats = root / 'load' / f'benchmark-stats-{phase}-{level}.json'
    log = root / 'load' / f'stress-{phase}-{level}.log'
    argv = stress_argv(root / 'bin' / 'stress', root / 'genesis' / 'genesis.blob',
                       root / 'genesis' / 'benchmark.keystore', gas_owner, qps, stats,
                       seconds=seconds)
    script = (f'cd {shlex.quote(str(root))} && '
              f'{shlex.join(str(item) for item in argv)} '
              f'>>{shlex.quote(str(log))} 2>&1')
    code, _out, err = remote.run_once(
        LOAD, script, operation_id=f'stress-{phase}-{level}-{seconds}-a{attempt}',
        timeout_seconds=seconds + 180)
    if code != 0:
        import host_exec
        raise host_exec.HostCommandError(
            f'{LOAD}: stress {phase}/{level} failed ({code}): '
            f'{err.decode(errors="replace")[-2000:]}')
    return stats


def _stop_owners(remote, fleet, root, manifest):
    """Close each owner with its marker first, then record the cleanup."""
    import owner_lifecycle
    records = []
    for record in manifest['hosts']:
        name = _by_ip(fleet, record['host'])
        stops = []
        for index, stop_file in enumerate(record['stop_files']):
            pidfile = root / 'logs' / f'owner-{record["partition"]}-{index}.pid'
            if not remote.exists(name, pidfile):
                stops.append(dict(host=name, partition=record['partition'],
                                  process=index, pid=None, forced=True,
                                  still_alive=False, error='pid file missing'))
                continue
            pid = int(_exec(remote, name,
                            f'cat {shlex.quote(str(pidfile))}').decode().strip())
            stops.append(owner_lifecycle.stop_owner(
                remote, host=name, pid=pid, process_group=pid,
                stop_path=stop_file, partition=record['partition'], grace=90)
                | dict(process=index))
        records.append(dict(host=name, partition=record['partition'],
                            processes=len(record['commands']), stops=stops,
                            cleanup=owner_lifecycle.cleanup_host(remote, name)))
    return records


def _tail_logs(remote, fleet, root, phase, local_dir):
    """Collect one size-bounded log archive per host."""
    local_dir.mkdir(parents=True, exist_ok=True)
    for host in fleet:
        name = host['name']
        archive = root / 'logs' / f'logs-{name}.tar.gz'
        _exec(remote, name, f'cd {shlex.quote(str(root / "logs"))} && '
                            f'for f in *.log; do [ -f "$f" ] || continue; '
                            f'tail -c 4000000 "$f" > "$f.tail"; done && '
                            f'tar -czf {shlex.quote(str(archive))} *.tail 2>/dev/null; '
                            f'rm -f *.tail')
        if remote.exists(name, archive):
            (local_dir / f'logs-{name}.tar.gz').write_bytes(remote.read_bytes(name, archive))
    return local_dir


def _checkpoint_gauge(text):
    import analyze
    values = analyze.parse_metrics(text)
    hits = [value for metric, value in values.items()
            if metric.split('{', 1)[0] == 'last_executed_checkpoint']
    return sum(hits) if hits else None


def _counters(before, after):
    """Decoded counters of one level, with any decoder failure recorded."""
    import analyze
    values_before = analyze.parse_metrics(before)
    values_after = analyze.parse_metrics(after)
    row = {}
    for name, function in (('live', analyze.live_nvmeof_stats),
                           ('coordinator', analyze.coordinator_stats),
                           ('adapter', analyze.adapter_stats)):
        try:
            row[name] = function(values_before)
        except Exception as exc:
            row[name] = dict(available=False, reason=str(exc))
    try:
        row['live_delta'] = analyze.live_nvmeof_deltas(values_before, values_after)
    except Exception as exc:
        row['live_delta'] = dict(available=False, reason=str(exc))
    return row


def _phase_summary(args, phase, plan, levels, probes, verdict, owner_records,
                   extras):
    return dict(schema=1, campaign=args.campaign, run_id=args.run_id, phase=phase,
                label=PHASE_LABEL[phase], distributed=phase != 'P1',
                plan=plan, levels=levels, ramp=probes, verdict=verdict,
                owners=owner_records, **extras)


def run_phase(args, remote, fleet, root, phase, levels):
    """Run one phase end to end and return its summary and local directory."""
    local = Path(args.work) / args.run_id
    phase_dir = local / phase
    phase_dir.mkdir(parents=True, exist_ok=True)
    for name in ('evidence', 'raw'):
        (phase_dir / name).mkdir(exist_ok=True)
    plan = next(row for row in phase_plan(levels=levels) if row['id'] == phase)
    _reset(remote, fleet, root, keep_schema=phase != 'P1')
    host_ips = {host['name']: host['internal_ip'] for host in fleet}
    _genesis(remote, root, genesis_ips(host_ips))
    local_genesis = _pull_genesis(remote, root, local / 'genesis')
    _patch_and_ship(remote, fleet, local_genesis, root)
    genesis_identity = dict(
        blob_sha256=_sha256(local_genesis / 'genesis.blob'),
        config_sha256={row['path'].name: _sha256(row['path'])
                       for row in config_patches(local_genesis)})
    manifest = None
    distributed = None
    schema_local = local / 'schema'
    exported = None
    if phase != 'P1':
        if not schema_local.is_dir():
            schema_local, exported = _pull_schema(remote, root, schema_local)
        distributed, manifest = _distributed(args, remote, fleet, root, phase, schema_local)
    _start_nodes(remote, fleet, root, phase, distributed_config=distributed,
                 schema_dir=(root / 'schema') if phase == 'P1' else None)
    _wait_sync(remote, root)
    gas_owner = _gas_owner(remote, root)
    probes = []
    if phase == 'P1' and levels is None:
        for rate in RAMP_RATES:
            stats = _stress_level(remote, root, phase, f'ramp{rate}', rate,
                                  gas_owner, RAMP_SECONDS, args.attempt)
            probes.append(level_summary(json.loads(remote.read_bytes(LOAD, stats)), rate))
        levels = ramp_levels(probes)
    l1, l2 = levels
    stop_path = root / 'load' / f'stop-{phase}'
    samplers = {host['name']: _sampler(remote, root, host['name'], phase, stop_path,
                                       args.attempt)
                for host in fleet}
    _stress_level(remote, root, phase, 'warmup', l1, gas_owner, WARMUP_SECONDS,
                  args.attempt)
    rows = []
    for level, rate in (('l1', l1), ('l2', l2)):
        before_path = _scrape_level(remote, root, phase, level, 'before')
        stats = _stress_level(remote, root, phase, level, rate, gas_owner,
                              WINDOW_SECONDS, args.attempt)
        after_path = _scrape_level(remote, root, phase, level, 'after')
        before = remote.read_bytes(MEASURED, before_path).decode(errors='replace')
        after = remote.read_bytes(MEASURED, after_path).decode(errors='replace')
        (phase_dir / 'evidence' / f'metrics-{level}-before.prom').write_text(before)
        (phase_dir / 'evidence' / f'metrics-{level}-after.prom').write_text(after)
        summary = level_summary(json.loads(remote.read_bytes(LOAD, stats)), rate)
        checkpoints = (_checkpoint_gauge(before), _checkpoint_gauge(after))
        summary['checkpoints'] = dict(before=checkpoints[0], after=checkpoints[1],
                                      advanced=(None not in checkpoints
                                                and checkpoints[1] > checkpoints[0]))
        summary['counters'] = _counters(before, after)
        rows.append(summary)
    _exec(remote, LOAD, f'touch {shlex.quote(str(stop_path))}')
    for name, reference in samplers.items():
        remote.wait(reference)
        archive = root / 'load' / f'samples-{phase}-{name}.csv'
        if remote.exists(name, archive):
            (phase_dir / 'raw' / f'samples-{name}.csv').write_bytes(
                remote.read_bytes(name, archive))
    alive = {name: _alive(remote, name, root / 'logs', f'{phase}-measured'
                          if name == MEASURED else 'fullnode')
             for name in (MEASURED, LOAD)}
    if phase == 'P1':
        schema_local, exported = _pull_schema(remote, root, schema_local)
    _stop(remote, MEASURED, log_dir=root / 'logs', names=[f'{phase}-measured'])
    _stop(remote, LOAD, log_dir=root / 'logs',
          names=[f'{phase}-v{index}' for index in REFERENCE_INDEXES] + ['fullnode'])
    owners = _stop_owners(remote, fleet, root, manifest) if manifest else []
    _tail_logs(remote, fleet, root, phase, phase_dir / 'raw')
    if remote.exists(MEASURED, root / 'genesis' / 'benchmark.keystore'):
        (phase_dir / 'evidence' / 'benchmark.keystore').write_bytes(
            remote.read_bytes(MEASURED, root / 'genesis' / 'benchmark.keystore'))
    clean_owners = all(record['cleanup']['complete']
                       and all(not stop['forced'] and not stop['still_alive']
                               for stop in record['stops'])
                       for record in owners)
    verdict = dict(passed=all(row['passed'] for row in rows) and
                   all(row['checkpoints']['advanced'] for row in rows) and
                   all(alive.values()) and clean_owners,
                   levels=[row['passed'] for row in rows],
                   checkpoints=[row['checkpoints']['advanced'] for row in rows],
                   processes=alive,
                   owner_cleanup=[record['cleanup']['complete'] for record in owners])
    summary = _phase_summary(args, phase, plan, rows, probes, verdict, owners,
                             dict(window_seconds=WINDOW_SECONDS,
                                  warmup_seconds=WARMUP_SECONDS,
                                  read_cache_mib=READ_CACHE_MIB[phase],
                                  value_cache_env=VALUE_CACHE_ENV[phase],
                                  gas_owner=gas_owner,
                                  genesis=genesis_identity,
                                  distributed_config=(str(distributed)
                                                      if distributed else None),
                                  exported_namespaces=exported))
    (phase_dir / 'levels.json').write_text(json.dumps(rows, indent=2, sort_keys=True) + '\n')
    (phase_dir / 'summary.json').write_text(json.dumps(summary, indent=2, sort_keys=True) + '\n')
    return summary, phase_dir, levels


def upload_phase(args, phase_dir, phase, *, status='passed', error=None):
    """Upload one phase's artifacts with the verified attempt-scoped writer."""
    import campaign_upload
    store, _bucket, prefix = campaign_upload.open_store(args.bucket_prefix)
    rows = _artifacts(phase_dir)
    receipt = dict(stage=phase, cell='validator-bench', attempt=args.attempt,
                   status=status, error=error, objects=[])
    if rows:
        receipt['objects'] = campaign_upload.Evidence(store, prefix).upload(
            rows, stage=phase, cell_id='validator-bench', attempt=args.attempt)
    (phase_dir / 'upload.json').write_text(json.dumps(receipt, indent=2, sort_keys=True) + '\n')
    return receipt


def close_out(args, remote, fleet, root):
    """Stop every owned process, delete the fleet and return the delete receipt."""
    _stop_all(remote, fleet, root)
    result = subprocess.run(
        [sys.executable, str(GCP / 'gcp_manual_compute.py'), 'delete',
         '--config', str(args.config), '--state', str(args.state)],
        capture_output=True, text=True)
    receipt = dict(exit_code=result.returncode,
                   stdout=result.stdout[-20000:], stderr=result.stderr[-4000:])
    (Path(args.work) / args.run_id / 'close-out.json').write_text(
        json.dumps(receipt, indent=2, sort_keys=True) + '\n')
    if result.returncode != 0:
        raise SystemExit('fleet delete failed: ' + receipt['stderr'])
    return receipt


def run(args):
    """Install the bundle, run the three phases, upload and close out."""
    _require_build(args)
    remote, state, fleet = _remote(args)
    args.run_id = state['run_id']
    root = _root(args)
    _install(remote, fleet, root, args.build)
    levels = _levels(args.levels) if args.levels else None
    failure = None
    try:
        for phase in PHASES:
            try:
                summary, directory, levels = run_phase(args, remote, fleet, root,
                                                       phase, levels)
            except BaseException as exc:
                failure = exc
                directory = Path(args.work) / args.run_id / phase
                directory.mkdir(parents=True, exist_ok=True)
                (directory / 'summary.json').write_text(json.dumps(
                    dict(schema=1, run_id=args.run_id, phase=phase, status='failed',
                         error=str(exc)), indent=2, sort_keys=True) + '\n')
                upload_phase(args, directory, phase, status='failed', error=str(exc))
                raise
            print(json.dumps(summary, sort_keys=True))
            upload_phase(args, directory, phase)
            if not summary['verdict']['passed']:
                failure = RuntimeError(f'{phase}: phase verdict failed')
                break
    finally:
        if args.keep_fleet:
            print(json.dumps(dict(run_id=args.run_id, fleet_kept=True,
                                  state=str(args.state)), sort_keys=True))
        else:
            close_out(args, remote, fleet, root)
    if failure is not None:
        raise SystemExit(str(failure))
    return 0


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('action', nargs='?',
                        choices=('dry-run', 'create', 'ready', 'run', 'delete', 'close'))
    parser.add_argument('--dry-run', action='store_true')
    parser.add_argument('--config', type=Path, default=GCP / 'config.json')
    parser.add_argument('--state', type=Path,
                        default=Path('checkpoint-work/validator-bench/fleet-state.json'))
    parser.add_argument('--budget', type=Path)
    parser.add_argument('--campaign', default='campaign-hybrid-sui-2026-11-25')
    parser.add_argument('--build', type=Path,
                        default=Path('checkpoint-work/cluster-campaign-2026-11-25/build-guest27'))
    parser.add_argument('--package', type=Path)
    parser.add_argument('--spec', type=Path)
    parser.add_argument('--revision')
    parser.add_argument('--source-sha256')
    parser.add_argument('--root', type=Path,
                        help='absolute run root, identical on every guest; '
                             'defaults to the campaign data root under the run id')
    parser.add_argument('--work', type=Path, default=Path('checkpoint-work/validator-bench'))
    parser.add_argument('--bucket-prefix',
                        default='gs://mysten-research-bench-artifacts/campaign-hybrid-sui-2026-11-25')
    parser.add_argument('--spent-usd', type=float)
    parser.add_argument('--stop-usd', type=float, default=WATCH_STOP_USD)
    parser.add_argument('--window-hours', type=int, default=DEFAULT_WINDOW_HOURS)
    parser.add_argument('--levels')
    parser.add_argument('--deadline')
    parser.add_argument('--attempt', type=int, default=1)
    parser.add_argument('--command-seconds', type=int, default=1800)
    parser.add_argument('--worker-seconds', type=int, default=900)
    parser.add_argument('--keep-fleet', action='store_true')
    args = parser.parse_args(argv)
    if args.window_hours < 1 or args.window_hours > MAX_WINDOW_HOURS:
        parser.error(f'--window-hours must be 1..{MAX_WINDOW_HOURS}')
    if args.attempt < 1:
        parser.error('--attempt must be positive')
    if args.dry_run or args.action in (None, 'dry-run'):
        return dry_run(args)
    if args.action in ('create', 'run'):
        for name in ('package', 'spec', 'revision', 'source_sha256'):
            if getattr(args, name) in (None, ''):
                parser.error(f'{args.action} needs --{name.replace("_", "-")}')
    if args.root is None:
        args.root = default_root(args.campaign)
    if args.action == 'create':
        return create(args)
    if args.action == 'ready':
        return ready(args)
    if args.action == 'delete':
        return delete(args)
    if args.action == 'run':
        return run(args)
    if args.action == 'close':
        remote, state, fleet = _remote(args)
        return close_out(args, remote, fleet, _root(args)) and 0
    parser.error('unknown action')


if __name__ == '__main__':
    raise SystemExit(main())

