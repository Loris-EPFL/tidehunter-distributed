#!/usr/bin/env python3
"""Pure planning half of the local Sui TPS harness.

Nothing here starts a process, opens a socket or writes a file: it turns the
four-validator committee, the two storage placements and the load phases into
plain dictionaries that `run.py` executes and the tests pin.

Two placements run the same source tree and the same `sui-node` binary:

* `native`  -- no ``SUI_SHARDED_WAL_*`` environment; every Tidehunter database
  is the local engine.
* `mixed`   -- only ``store/perpetual`` and ``checkpoints`` from each
  validator's ``live`` directory are listed in ``SUI_SHARDED_WAL_CONFIG`` as
  remote; the per-epoch store, the consensus store and the fullnode stay
  native on the same machine.
"""
from __future__ import annotations

import json
import re

COMMITTEE = 4
MIN_COMMITTEE = 1
# The validator port block and the fixed fullnode ports are laid out for four
# validators; a smaller committee (the one-validator local variant) uses a
# prefix of the same block.
MAX_COMMITTEE = 4
OWNER_OCTET_STRIDE = 4
MODES = ('native', 'mixed')
LABEL = 'LOCAL'

# Namespaces are paths relative to the validator's `live` directory: the node
# is given SUI_SHARDED_WAL_ROOT=<db-path>/live, so the two unbounded stores are
# `store/perpetual` and `checkpoints` and nothing else is remote.
REMOTE_NAMESPACES = ('store/perpetual', 'checkpoints')
# Stores that must stay native and colocated with the coordinator. Kept as a
# plan constant so a report can state the placement that was measured.
NATIVE_STORES = ('store/epoch_* (AuthorityEpochTables)', 'consensus_db',
                 'epochs (committee)', 'indexes (jsonrpc)', 'rpc store')

EPOCH_MS_DEFAULT = 3_600_000
# The paper holds a sustained rate and then a second, higher one: 6,000 TPS
# followed by 8,500 TPS (ratio 1.4167). The local profile is that ratio at
# 120 TPS, so the cloud profile is the same function at base 6,000.
PAPER_TARGETS = (6000, 8500)
PHASE_RATIO = PAPER_TARGETS[1] / PAPER_TARGETS[0]
LOCAL_BASE = 120
CLIENT_PROCESSES = 1


def paper_targets(base=LOCAL_BASE):
    """The two-phase paper shape at `base`: (base, base * 8500 / 6000)."""
    if type(base) is not int or base <= 0:
        raise ValueError('the target base must be a positive integer TPS')
    second = int(round(base * PHASE_RATIO))
    if second <= base:
        raise ValueError('the second phase must exceed the first')
    return (base, second)


DEFAULT_TARGETS = paper_targets()
DEFAULT_PHASE_SECONDS = 1800
DEFAULT_WARMUP_SECONDS = 60
DEFAULT_SYNC_SECONDS = 180
# One owner process per remote namespace per validator: 8 owners for the four
# validators. Each owner already runs exactly one database, and one owner keeps
# the local arm's durability at RF1, the same as the native arm. Two owners
# would also mean replication, which the native arm does not have.
DEFAULT_OWNERS = 1
IN_FLIGHT_RATIO = 4
WORKERS = 8
CLIENT_THREADS = 8
SERVER_THREADS = 8
TRANSFER_ACCOUNTS = 5
# Sui's production fragment size. The engine refuses a remote fragment >= 1 GiB
# ("leased live extents must be smaller than 1 GiB"), so remote stores use the
# largest 4 KiB-aligned value below it; native stores keep the 1 GiB default.
PRODUCTION_FRAGMENT_BYTES = 1 << 30
REMOTE_FRAGMENT_BYTES = PRODUCTION_FRAGMENT_BYTES - 4096
OWNER_WAL_FILE_BYTES = REMOTE_FRAGMENT_BYTES
DURABLE_CUT_LAG_MS = 1000
SHARED_PERCENT = 50
TRANSFER_PERCENT = 100
STRESS_METRICS_PORT = 29750
CONTROL_PORT_BASE = 24100
CONTROL_PORT_STRIDE = 16
FULLNODE_RPC_PORT = 29600

# `sui genesis` took free ports from the workstation at genesis time; these
# replacements are the ones the plan pins and `patch_node_config` writes.
VALIDATOR_PORT_BLOCK = dict(metrics=29310, admin=29410, json_rpc=29510)
FULLNODE_PORTS = dict(metrics=29300, admin=29400, json_rpc=FULLNODE_RPC_PORT,
                      p2p_listen=29700)

MIXES = {
    # name -> (shared counter weight, transfer object weight)
    'transfer': (0, TRANSFER_PERCENT),
    'shared-counter': (SHARED_PERCENT, SHARED_PERCENT),
}


def owner_address(validator, slot):
    """One loopback alias per (validator, owner slot).

    Distinct addresses let eight owner processes of four validators reuse the
    engine's fixed live-target port windows without a shared port.
    """
    if type(validator) is not int or not 0 <= validator < MAX_COMMITTEE:
        raise ValueError('validator index outside the committee')
    if type(slot) is not int or slot < 0:
        raise ValueError('owner slot must be nonnegative')
    octet = 110 + OWNER_OCTET_STRIDE * validator + slot
    if not 1 <= octet <= 254:
        raise ValueError('owner loopback alias outside 127.0.0.0/8')
    return f'127.0.0.{octet}'


def validator_ports(index):
    if type(index) is not int or not 0 <= index < MAX_COMMITTEE:
        raise ValueError('validator index outside the committee')
    return dict(metrics=VALIDATOR_PORT_BLOCK['metrics'] + index,
                admin=VALIDATOR_PORT_BLOCK['admin'] + index,
                json_rpc=VALIDATOR_PORT_BLOCK['json_rpc'] + index)


def control_port(validator, namespace_index, partition, owners=DEFAULT_OWNERS):
    """The control port `deployment.prepare` assigns to one owner process."""
    if namespace_index not in range(len(REMOTE_NAMESPACES)):
        raise ValueError('unknown remote namespace index')
    if type(partition) is not int or not 0 <= partition < owners:
        raise ValueError('partition outside the owner set')
    base = CONTROL_PORT_BASE + CONTROL_PORT_STRIDE * validator
    port = base + namespace_index * owners + partition
    if not 1024 <= port <= 65535:
        raise ValueError('control port outside the TCP range')
    return port


def genesis_argv(sui, workdir, *, committee=COMMITTEE, epoch_ms=EPOCH_MS_DEFAULT):
    if type(committee) is not int or not MIN_COMMITTEE <= committee <= MAX_COMMITTEE:
        raise ValueError(f'the committee must be {MIN_COMMITTEE}..{MAX_COMMITTEE}')
    if type(epoch_ms) is not int or epoch_ms <= 0:
        raise ValueError('epoch duration must be a positive millisecond count')
    return [str(sui), 'genesis', '--force', '--committee-size', str(committee),
            '--working-dir', str(workdir), '--epoch-duration-ms', str(epoch_ms)]


def genesis_files(directory, committee=COMMITTEE):
    return dict(network=f'{directory}/network.yaml',
                blob=f'{directory}/genesis.blob',
                keystore=f'{directory}/sui.keystore',
                client=f'{directory}/client.yaml',
                validators=[f'{directory}/validator-config-{index}.yaml'
                            for index in range(committee)],
                fullnode=f'{directory}/fullnode.yaml')


# ---- node config patching ------------------------------------------------
def _top_level(text, key, value):
    pattern = re.compile(r'^' + re.escape(key) + r':[ \t]*[^\n]*$', re.MULTILINE)
    if len(pattern.findall(text)) != 1:
        raise ValueError(f'config needs exactly one top-level {key!r}')
    return pattern.sub(lambda _match: f'{key}: {value}', text)


def _nested(text, section, key, value):
    lines = text.splitlines(keepends=True)
    start = next((number for number, line in enumerate(lines)
                  if line.rstrip('\n').rstrip() == f'{section}:'), None)
    if start is None:
        raise ValueError(f'config has no {section!r} section')
    pattern = re.compile(r'^([ \t]+)' + re.escape(key) + r':[ \t]*[^\n]*$')
    for number in range(start + 1, len(lines)):
        line = lines[number].rstrip('\n')
        if line and not line.startswith((' ', '\t')):
            break
        match = pattern.match(line)
        if match:
            original = lines[number]
            ending = '\n' if original.endswith('\n') else ''
            lines[number] = f'{match.group(1)}{key}: {value}{ending}'
            return ''.join(lines)
    raise ValueError(f'{section!r} has no {key!r}')


def patch_node_config(text, *, db_path=None, json_rpc=None, metrics=None,
                      admin_port=None, p2p_listen=None, consensus_db_path=None,
                      genesis_path=None):
    """Replace only the fields the local committee must pin.

    Everything else - keys, genesis, network address, consensus parameters -
    stays exactly as `sui genesis` wrote it.
    """
    if not isinstance(text, str) or not text.strip():
        raise ValueError('a node config is required')
    for name, value in (('db_path', db_path), ('json_rpc', json_rpc),
                        ('metrics', metrics), ('admin_port', admin_port),
                        ('p2p_listen', p2p_listen),
                        ('consensus_db_path', consensus_db_path),
                        ('genesis_path', genesis_path)):
        if value is not None and (not isinstance(value, str) or not value):
            raise ValueError(f'{name} must be a nonempty string when set')
    result = text
    if db_path is not None:
        result = _top_level(result, 'db-path', db_path)
    if json_rpc is not None:
        result = _top_level(result, 'json-rpc-address', json_rpc)
    if metrics is not None:
        result = _top_level(result, 'metrics-address', metrics)
    if admin_port is not None:
        result = _top_level(result, 'admin-interface-port', admin_port)
    if p2p_listen is not None:
        result = _nested(result, 'p2p-config', 'listen-address', p2p_listen)
    if consensus_db_path is not None:
        result = _nested(result, 'consensus-config', 'db-path', consensus_db_path)
    if genesis_path is not None and re.search(
            r'^[ \t]+genesis-file-location:', result, re.MULTILINE):
        # A validator config names the file; a fullnode config embeds the
        # genesis objects inline and needs no rewrite.
        result = _nested(result, 'genesis', 'genesis-file-location', genesis_path)
    return result


def config_patches(data_dir, committee=COMMITTEE):
    """The deterministic patch of every node config, keyed by genesis file."""
    rows = []
    for index in range(committee):
        ports = validator_ports(index)
        rows.append(dict(kind='validator', index=index,
                         path=f'{data_dir}/genesis/validator-config-{index}.yaml',
                         db_path=f'{data_dir}/validator-{index}',
                         consensus_db_path=f'{data_dir}/consensus-{index}',
                         json_rpc=f'127.0.0.1:{ports["json_rpc"]}',
                         metrics=f'127.0.0.1:{ports["metrics"]}',
                         admin_port=str(ports['admin']),
                         p2p_listen=None,
                         genesis_path=f'{data_dir}/genesis/genesis.blob'))
    rows.append(dict(kind='fullnode', index=0,
                     path=f'{data_dir}/genesis/fullnode.yaml',
                     db_path=f'{data_dir}/fullnode',
                     consensus_db_path=None,
                     json_rpc=f'127.0.0.1:{FULLNODE_PORTS["json_rpc"]}',
                     metrics=f'127.0.0.1:{FULLNODE_PORTS["metrics"]}',
                     admin_port=str(FULLNODE_PORTS['admin']),
                     p2p_listen=f'127.0.0.1:{FULLNODE_PORTS["p2p_listen"]}',
                     genesis_path=f'{data_dir}/genesis/genesis.blob'))
    return rows


# ---- load phases ---------------------------------------------------------
def phase_plan(mode, targets=DEFAULT_TARGETS, seconds=DEFAULT_PHASE_SECONDS,
               mix='transfer'):
    if mode not in MODES:
        raise ValueError(f'unknown mode {mode!r}')
    if mix not in MIXES:
        raise ValueError(f'unknown mix {mix!r}')
    targets = tuple(targets)
    if not targets or any(type(value) is not int or value <= 0 for value in targets):
        raise ValueError('every phase target must be a positive integer TPS')
    if len(set(targets)) != len(targets):
        raise ValueError('phase targets must be distinct')
    if type(seconds) is not int or seconds <= 0:
        raise ValueError('phase duration must be positive seconds')
    shared, transfer = MIXES[mix]
    phases = []
    for number, target in enumerate(targets):
        phases.append(dict(
            id=f'p{number + 1}', index=number, target_qps=target,
            seconds=seconds, duration=f'{seconds}s',
            shared_counter=shared, transfer_object=transfer,
            label=f'{target} TPS x {seconds}s {mix}'))
    return dict(mode=mode, mix=mix, seconds=seconds,
                phase_count=len(phases), total_seconds=len(phases) * seconds,
                phases=phases)


def stress_argv(stress, genesis_blob, keystore, gas_owner, fullnode_rpc, phase,
                *, in_flight_ratio=IN_FLIGHT_RATIO, workers=WORKERS,
                client_threads=CLIENT_THREADS, server_threads=SERVER_THREADS,
                transfer_accounts=TRANSFER_ACCOUNTS, stats_path=None,
                use_fullnode=False, metrics_port=STRESS_METRICS_PORT):
    target = phase.get('target_qps')
    if type(target) is not int or target <= 0:
        raise ValueError('phase carries no positive target_qps')
    if type(in_flight_ratio) is not int or in_flight_ratio <= 0:
        raise ValueError('in-flight ratio must be a positive integer')
    argv = [str(stress), '--num-client-threads', str(client_threads),
            '--num-server-threads', str(server_threads),
            '--num-transfer-accounts', str(transfer_accounts),
            '--client-metric-host', '127.0.0.1',
            '--client-metric-port', str(metrics_port),
            '--genesis-blob-path', str(genesis_blob),
            '--keystore-path', str(keystore),
            '--primary-gas-owner-id', str(gas_owner),
            '--fullnode-rpc-addresses', str(fullnode_rpc),
            '--use-fullnode-for-execution',
            'true' if use_fullnode else 'false']
    if stats_path is not None:
        argv += ['--benchmark-stats-path', str(stats_path)]
    argv += ['bench', '--target-qps', str(target),
             '--num-workers', str(workers),
             '--in-flight-ratio', str(in_flight_ratio),
             '--shared-counter', str(phase.get('shared_counter', 0)),
             '--transfer-object', str(phase.get('transfer_object', 0)),
             '--run-duration', str(phase['duration'])]
    return argv


# ---- placement -----------------------------------------------------------
def distributed_config(mode, live_dir):
    """The `SUI_SHARDED_WAL_CONFIG` document of one validator.

    Both modes hand the sharded-wal binary a document, because that build
    refuses to open any store without one. `native` lists no database, so every
    namespace resolves to the local engine; `mixed` lists exactly the two
    unbounded stores. The runner replaces the `databases` entries of a mixed
    document with the prepared owner endpoints.
    """
    if mode not in MODES:
        raise ValueError(f'unknown mode {mode!r}')
    databases = {} if mode == 'native' else list(REMOTE_NAMESPACES)
    return dict(root=str(live_dir), databases=databases)


def validator_env(mode, config_path, schema_output=None, sync_writes=False):
    """The exact environment of one validator process.

    The same binary runs both placements; only the JSON behind
    `SUI_SHARDED_WAL_CONFIG` differs. `TH_SYNC_WRITES` is stated explicitly in
    both modes so the native durable tier matches the owner tier.
    """
    if mode not in MODES:
        raise ValueError(f'unknown mode {mode!r}')
    if config_path is None:
        raise ValueError('every validator needs its distributed config path')
    env = {'RUST_LOG': 'warn', 'RUST_BACKTRACE': '1',
           'TH_SYNC_WRITES': 'true' if sync_writes else 'false',
           'RUST_MIN_STACK': str(8 * 1024 * 1024),
           'SUI_SHARDED_WAL_CONFIG': str(config_path)}
    if schema_output is not None:
        env['SUI_SHARDED_WAL_SCHEMA_OUTPUT'] = str(schema_output)
    return env


def remote_namespaces(mode):
    if mode == 'native':
        return []
    return list(REMOTE_NAMESPACES)


def owner_slots(mode, validator):
    """The owner storage hosts of one validator.

    One slot per validator, one owner process per remote namespace: the
    existing `sui-checkpoint` provisioning path gives every owner process one
    database (`max_databases=1`), so the slot/address is the unit a cluster run
    would place on one machine. The local run uses one owner per database to
    keep RF1 parity with the native arm and the workstation footprint small.
    """
    if mode not in MODES:
        raise ValueError(f'unknown mode {mode!r}')
    if mode == 'native':
        return []
    slots = []
    for slot in range(DEFAULT_OWNERS):
        address = owner_address(validator, slot)
        rows = []
        for number, namespace in enumerate(REMOTE_NAMESPACES):
            rows.append(dict(namespace=namespace, partition=slot,
                             control=f'{address}:{control_port(validator, number, slot)}',
                             live_address=address))
        slots.append(dict(slot=slot, address=address, owner_processes=rows))
    return slots


def owner_process_count(mode, committee=COMMITTEE):
    return 0 if mode == 'native' else (committee * DEFAULT_OWNERS
                                       * len(REMOTE_NAMESPACES))


def build_plan(mode, *, workdir, bin_dir, sui_node, sui, stress,
               committee=COMMITTEE, storage_node=None, targets=DEFAULT_TARGETS,
               seconds=DEFAULT_PHASE_SECONDS, mix='transfer',
               epoch_ms=EPOCH_MS_DEFAULT, gas_owner=None, use_fullnode=False,
               in_flight_ratio=IN_FLIGHT_RATIO, workers=WORKERS,
               client_threads=CLIENT_THREADS, server_threads=SERVER_THREADS,
               transfer_accounts=TRANSFER_ACCOUNTS,
               sync_writes=False, sui_commit=None, engine_snapshot=None,
               machine=None, target_base=None, genesis_from=None, label=LABEL,
               visibility='native', recovery='native'):
    """The whole run as one dictionary; `run.py --dry-run` prints it."""
    if mode not in MODES:
        raise ValueError(f'unknown mode {mode!r}')
    if visibility not in ('native', 'global_prefix'):
        raise ValueError(f'unknown visibility {visibility!r}')
    if recovery not in ('native', 'committed_witness'):
        raise ValueError(f'unknown recovery contract {recovery!r}')
    if mode == 'native' and (visibility != 'native' or recovery != 'native'):
        raise ValueError('the native mode has no remote database; a contract arm needs mode=mixed')
    if type(committee) is not int or not MIN_COMMITTEE <= committee <= MAX_COMMITTEE:
        raise ValueError(f'the committee must be {MIN_COMMITTEE}..{MAX_COMMITTEE}')
    workdir = str(workdir)
    data = f'{workdir}/data'
    genesis = f'{data}/genesis'
    phases = phase_plan(mode, targets, seconds, mix)
    files = genesis_files(genesis, committee)
    validators = []
    for index in range(committee):
        ports = validator_ports(index)
        live = f'{data}/validator-{index}/live'
        remote_config = f'{workdir}/deploy/validator-{index}/config.json'
        validators.append(dict(
            index=index,
            config=f'{genesis}/validator-config-{index}.yaml',
            db_path=f'{data}/validator-{index}',
            live=live,
            ports=ports,
            env=validator_env(mode, remote_config, sync_writes=sync_writes),
            remote_namespaces=remote_namespaces(mode),
            distributed_config=distributed_config(mode, live),
            remote_config=remote_config,
            deployment_dir=(f'{workdir}/deploy/validator-{index}'
                            if mode == 'mixed' else None),
            owners=owner_slots(mode, index)))
    fullnode_config = f'{workdir}/deploy/fullnode/config.json'
    fullnode = dict(
        config=files['fullnode'],
        db_path=f'{data}/fullnode',
        live=f'{data}/fullnode/live',
        ports=FULLNODE_PORTS,
        env=validator_env(mode, fullnode_config,
                          sync_writes=sync_writes),
        remote_config=fullnode_config,
        distributed_config=distributed_config('native', f'{data}/fullnode/live'),
        rpc=f'http://127.0.0.1:{FULLNODE_PORTS["json_rpc"]}',
        remote=dict(mode=mode, namespaces=[],
                    note='fullnode keeps every Tidehunter database native'))
    return dict(
        schema=1, label=label, mode=mode, committee=committee,
        workdir=workdir, data_dir=data,
        binaries=dict(sui_node=str(sui_node), sui=str(sui), stress=str(stress),
                      storage_node=(str(storage_node) if storage_node else None)),
        genesis=dict(argv=genesis_argv(sui, genesis, committee=committee,
                                       epoch_ms=epoch_ms),
                     epoch_ms=epoch_ms, dir=genesis,
                     source=(str(genesis_from) if genesis_from else None),
                     **files),
        # The native arm opens no remote database, so it has no coordinator
        # contract to report; only the mixed arm names one.
        contract=dict(visibility=visibility if mode != 'native' else None,
                      recovery=recovery if mode != 'native' else None,
                      visibility_default='native: a write is visible when its own batch '
                                         'is inserted; global_prefix is opt-in',
                      recovery_default='native: recovery replays every CRC-valid owner '
                                       'WAL frame; committed_witness is opt-in'),
        placement=dict(remote_namespaces=remote_namespaces(mode),
                       native_stores=list(NATIVE_STORES),
                       owners_per_validator=(0 if mode == 'native'
                                             else DEFAULT_OWNERS),
                       owner_processes=owner_process_count(mode, committee),
                       owner_tier=('synchronous' if sync_writes else 'native'),
                       sync_writes=sync_writes,
                       startup_order=('staggered: one mixed validator opens its remote '
                                      'stores before the next starts'
                                      if mode == 'mixed' else 'all validators together')),
        validators=validators, fullnode=fullnode,
        load=dict(phases=phases['phases'], mix=mix,
                  profile=dict(name='paper-6000-8500',
                               paper_targets=list(PAPER_TARGETS),
                               phase_ratio=round(PHASE_RATIO, 6),
                               scale_base=(target_base if target_base is not None
                                           else targets[0]),
                               targets=list(targets),
                               client_processes=CLIENT_PROCESSES,
                               target_qps_per_client=list(targets),
                               in_flight_ratio=in_flight_ratio,
                               workers=workers, client_threads=client_threads,
                               server_threads=server_threads,
                               transfer_accounts=transfer_accounts,
                               phase_seconds=seconds,
                               phase_count=phases['phase_count'],
                               duration_seconds=phases['total_seconds'],
                               mix_weights={row['id']:
                                            dict(shared_counter=row['shared_counter'],
                                                 transfer_object=row['transfer_object'])
                                            for row in phases['phases']}),
                  in_flight_ratio=in_flight_ratio,
                  workers=workers, client_threads=client_threads,
                  server_threads=server_threads,
                  transfer_accounts=transfer_accounts,
                  use_fullnode_for_execution=use_fullnode,
                  gas_owner=gas_owner,
                  stress_metrics=f'http://127.0.0.1:{STRESS_METRICS_PORT}/metrics'),
        provenance=dict(sui_commit=sui_commit, engine_snapshot=engine_snapshot,
                        machine=machine or {}, binaries={}),
        timing=dict(sync_seconds=DEFAULT_SYNC_SECONDS,
                    warmup_seconds=DEFAULT_WARMUP_SECONDS,
                    phase_seconds=seconds,
                    phases=phases['phase_count'],
                    total_seconds=phases['total_seconds']),
        expected=dict(settlement_metric='transaction_driver_settlement_finality_latency',
                      checkpoint_age_metric='last_executed_checkpoint_age_ms',
                      adapter_prefix='tidehunter_',
                      stress_latency_metric='latency_s',
                      stress_in_flight_metric='num_in_flight'),
    )


def plan_text(plan):
    """The human-readable dry run: one line per process and per phase."""
    committee = plan['committee']
    lines = [f'{plan["label"]} {plan["mode"]} plan, {committee} '
             f'validator{"s" if committee != 1 else ""}',
             f'  workdir        {plan["workdir"]}',
             f'  sui-node       {plan["binaries"]["sui_node"]}',
             f'  sui            {plan["binaries"]["sui"]}',
             f'  stress         {plan["binaries"]["stress"]}']
    if plan['binaries'].get('storage_node'):
        lines.append(f'  storage-node   {plan["binaries"]["storage_node"]}')
    if plan['genesis'].get('source'):
        lines.append(f'  genesis        reused from {plan["genesis"]["source"]}')
    else:
        lines.append(f'  genesis        {" ".join(plan["genesis"]["argv"])}')
    lines.append(f'  epoch          {plan["genesis"]["epoch_ms"]} ms')
    lines.append(f'  remote stores  {plan["placement"]["remote_namespaces"] or "none"}')
    lines.append(f'  native stores  {", ".join(plan["placement"]["native_stores"])}')
    slots = plan["placement"]["owners_per_validator"]
    lines.append(f'  owners         {plan["placement"]["owner_processes"]} processes '
                 f'({slots} slot{"s" if slots != 1 else ""} per validator, '
                 f'tier {plan["placement"]["owner_tier"]})')
    lines.append(f'  startup        {plan["placement"]["startup_order"]}')
    for validator in plan['validators']:
        env = ' '.join(f'{key}={value}' for key, value in sorted(validator['env'].items())
                       if key.startswith('SUI_'))
        env += f' databases={validator["distributed_config"]["databases"]}'
        lines.append(f'  validator {validator["index"]}: '
                     f'{validator["config"]} db={validator["db_path"]} '
                     f'metrics={validator["ports"]["metrics"]} {env}')
        for slot in validator['owners']:
            controls = ','.join(row['control'] for row in slot['owner_processes'])
            lines.append(f'    owner slot {slot["slot"]} {slot["address"]} -> {controls}')
    lines.append(f'  fullnode       {plan["fullnode"]["config"]} '
                 f'rpc={plan["fullnode"]["rpc"]} db={plan["fullnode"]["db_path"]} '
                 f'config={plan["fullnode"]["remote_config"]} databases={{}}')
    for phase in plan['load']['phases']:
        lines.append(f'  phase {phase["id"]}: target={phase["target_qps"]} TPS '
                     f'duration={phase["duration"]} '
                     f'shared={phase["shared_counter"]} transfer={phase["transfer_object"]}')
    profile = plan['load']['profile']
    lines.append(f'  load profile   {profile["name"]} paper={profile["paper_targets"]} '
                 f'ratio={profile["phase_ratio"]} targets={profile["targets"]} '
                 f'clients={profile["client_processes"]} '
                 f'per-client={profile["target_qps_per_client"]}')
    lines.append(f'  client params  in_flight_ratio={profile["in_flight_ratio"]} '
                 f'workers={profile["workers"]} '
                 f'client_threads={profile["client_threads"]} '
                 f'server_threads={profile["server_threads"]} '
                 f'transfer_accounts={profile["transfer_accounts"]}')
    provenance = plan.get('provenance') or {}
    if provenance.get('sui_commit') or provenance.get('engine_snapshot'):
        lines.append(f'  provenance     sui={provenance.get("sui_commit")} '
                     f'engine={provenance.get("engine_snapshot")}')
    lines.append(f'  timing         sync={plan["timing"]["sync_seconds"]}s '
                 f'warmup={plan["timing"]["warmup_seconds"]}s '
                 f'phases={plan["timing"]["phases"]}x{plan["timing"]["phase_seconds"]}s '
                 f'total={plan["timing"]["total_seconds"]}s')
    return '\n'.join(lines) + '\n'


def plan_json(plan):
    return json.dumps(plan, indent=2, sort_keys=True) + '\n'


def validate(plan):
    """Fail closed on a plan a local committee cannot execute."""
    committee = plan['committee']
    if type(committee) is not int or not MIN_COMMITTEE <= committee <= MAX_COMMITTEE:
        raise ValueError('committee size outside the local range')
    if len(plan['validators']) != committee:
        raise ValueError('validator count differs from the committee size')
    ports = [row['ports']['metrics'] for row in plan['validators']] + [plan['fullnode']['ports']['metrics']]
    if len(ports) != len(set(ports)):
        raise ValueError('metrics ports collide')
    ports = [row['ports']['json_rpc'] for row in plan['validators']]
    ports.append(plan['fullnode']['ports']['json_rpc'])
    if len(ports) != len(set(ports)):
        raise ValueError('json-rpc ports collide')
    fullnode = plan['fullnode']
    if fullnode['distributed_config']['databases'] != {}:
        raise ValueError('the fullnode must keep every store native')
    if fullnode['distributed_config']['root'] != fullnode['live']:
        raise ValueError('the fullnode config root must be its live directory')
    if plan['mode'] == 'mixed':
        namespaces = {tuple(row['distributed_config']['databases'])
                      for row in plan['validators']}
        if namespaces != {tuple(REMOTE_NAMESPACES)}:
            raise ValueError('every mixed validator must name the same two namespaces')
        if any(row['distributed_config']['root'] != row['live']
               for row in plan['validators']):
            raise ValueError('the distributed config root must be the live directory')
        controls = [row['control'] for validator in plan['validators']
                    for slot in validator['owners'] for row in slot['owner_processes']]
        if len(controls) != len(set(controls)):
            raise ValueError('owner control endpoints collide')
        if len(controls) != owner_process_count('mixed', committee):
            raise ValueError('owner process count differs from the plan')
        addresses = {slot['address'] for validator in plan['validators']
                     for slot in validator['owners']}
        if len(addresses) != committee * DEFAULT_OWNERS:
            raise ValueError('owner slots must have distinct addresses')
    total = 0
    for phase in plan['load']['phases']:
        total += phase['seconds']
    if total != plan['timing']['total_seconds']:
        raise ValueError('phase durations do not sum to the plan total')
    return plan
