#!/usr/bin/env python3
"""Build and render the LOCAL Sui TPS result document.

`build_results` takes the per-phase dictionaries the runner produced and
writes one JSON document plus one Markdown report. Every latency number is
given twice: interpolated percentiles and the raw bucket intervals they came
from, because a bucket boundary is the real resolution of the scrape.
"""
from __future__ import annotations

import json
import math
import re

import metrics


def _mb(value):
    return None if value is None else value / (1024 * 1024)


def _ms(value):
    return None if value is None else value * 1000.0


def _round(value, digits=3):
    return None if value is None else round(value, digits)


def _pct(percentiles, *keys):
    for key in keys:
        if key in percentiles:
            return float(percentiles[key])
    return None


def _sum_histograms(parts):
    return metrics.merge_deltas(parts)


def summarise_phase(phase):
    """Aggregate the per-validator node metrics and resources of one phase."""
    nodes = phase.get('nodes') or {}
    settlement = _sum_histograms([row.get('settlement_delta') for row in nodes.values()])
    settlement_report = metrics.latency_report(settlement)
    submitted = sum((row.get('settlement_submitted_per_second') or 0.0)
                    for row in nodes.values())
    checkpoint_ages = [row.get('last_executed_checkpoint_age_ms', {}).get('percentiles', {})
                       for row in nodes.values()]
    age_p50 = [value for value in (_pct(row, '500', '50') for row in checkpoint_ages)
               if value is not None]
    age_p99 = [value for value in (_pct(row, '990', '99') for row in checkpoint_ages)
               if value is not None]
    checkpoints = [row.get('last_executed_checkpoint') for row in nodes.values()
                   if row.get('last_executed_checkpoint') is not None]
    resources = phase.get('resources') or {}
    processes = resources.get('processes') or {}
    node_processes = [row for key, row in processes.items()
                      if row.get('role') is not None
                      and str(row.get('role')).startswith('validator')]
    host_rows = list((resources.get('hosts') or {}).values())
    disk_write = sum(row.get('device_write_bytes') or 0 for row in host_rows)
    disk_read = sum(row.get('device_read_bytes') or 0 for row in host_rows)
    window = resources.get('window_seconds') or phase.get('seconds') or 1
    return dict(
        settlement=settlement_report,
        settlement_submitted_per_second=submitted,
        checkpoint_age_p50_ms=max(age_p50) if age_p50 else None,
        checkpoint_age_p99_ms=max(age_p99) if age_p99 else None,
        last_executed_checkpoint=max(checkpoints) if checkpoints else None,
        node_cpu_cores=sum(row.get('cpu_core_fraction') or 0.0
                           for row in node_processes),
        node_rss_bytes=max((row.get('rss_bytes') or 0 for row in node_processes),
                           default=None),
        disk_write_bytes_per_second=disk_write / window,
        disk_read_bytes_per_second=disk_read / window,
        owner_cpu_cores=sum(row.get('cpu_core_fraction') or 0.0
                            for row in processes.values()
                            if str(row.get('role')).startswith('owner')),
        client_cpu_cores=sum(row.get('cpu_core_fraction') or 0.0
                             for row in processes.values()
                             if str(row.get('role')).startswith('stress')),
        owner_write_bytes_per_second=sum(row.get('write_bytes') or 0
                                         for row in processes.values()
                                         if str(row.get('role')).startswith('owner')) / window,
        owner_read_bytes_per_second=sum(row.get('read_bytes') or 0
                                        for row in processes.values()
                                        if str(row.get('role')).startswith('owner')) / window,
        host_swap_in=sum(row.get('swap_in') or 0 for row in host_rows),
        host_swap_out=sum(row.get('swap_out') or 0 for row in host_rows))


def build_results(*, plan, run_id, created_unix_ns, binary_sha256,
                  genesis_sha256, phases, artifacts, notes=None):
    """One result document from the runner's per-phase records."""
    if plan.get('mode') not in ('native', 'mixed'):
        raise ValueError('the plan carries no supported mode')
    rows = []
    for phase in phases:
        summary = summarise_phase(phase)
        client = phase.get('client') or {}
        profile = plan['load'].get('profile') or {}
        clients = profile.get('client_processes') or 1
        rows.append(dict(
            id=phase['id'], target_qps=phase['target_qps'],
            target_qps_per_client=phase['target_qps'] / clients,
            client_processes=clients,
            mix=phase.get('mix'),
            mix_weights=(profile.get('mix_weights') or {}).get(phase['id']),
            seconds=phase['seconds'],
            client=client, summary=summary,
            validators=phase.get('nodes') or {},
            resources=phase.get('resources') or {},
            host=phase.get('host') or {},
            stress_report=phase.get('stress_report'),
            stress_stats=phase.get('stress_stats'),
            starts_unix_ns=phase.get('starts_unix_ns'),
            ends_unix_ns=phase.get('ends_unix_ns')))
    document = dict(
        schema=1, label=plan.get('label', 'LOCAL'), mode=plan['mode'],
        committee=plan.get('committee'),
        run_id=run_id, created_unix_ns=created_unix_ns,
        binary=dict(path=plan['binaries']['sui_node'], sha256=binary_sha256),
        genesis=dict(path=plan['genesis']['blob'], sha256=genesis_sha256,
                     epoch_ms=plan['genesis']['epoch_ms'],
                     source=plan['genesis'].get('source')),
        placement=plan['placement'], contract=plan.get('contract'),
        timing=plan['timing'],
        load=dict(mix=plan['load']['mix'],
                  profile=plan['load'].get('profile') or {},
                  in_flight_ratio=plan['load']['in_flight_ratio'],
                  workers=plan['load'].get('workers'),
                  client_threads=plan['load'].get('client_threads'),
                  server_threads=plan['load'].get('server_threads'),
                  transfer_accounts=plan['load'].get('transfer_accounts'),
                  use_fullnode_for_execution=plan['load']['use_fullnode_for_execution']),
        provenance=plan.get('provenance') or {},
        phases=rows, artifacts=artifacts,
        notes=list(notes or []) + [
            f'{plan.get("label", "LOCAL")}: one workstation, loopback only; the paper '
            'shape (6,000 then 8,500 TPS on 150 machines) is scaled down and is not '
            'comparable as an absolute number.',
            'Latency percentiles interpolate inside a Prometheus bucket; the '
            'raw intervals are reported next to every percentile.',
            'Rates and mean in-flight are paired per phase and per client window.',
            'Per-device bytes come from /sys/block/*/stat deltas and include '
            'every process on the machine, not only the measured fleet.',
        ])
    if rows and all(not (row['summary']['settlement'].get('count') or 0)
                    for row in rows):
        document['notes'].append(
            'Settlement finality was not observed: LocalValidatorAggregatorProxy '
            'submits through authority clients and does not drive the validator '
            'transaction driver. Rerun with --use-fullnode to populate '
            'transaction_driver_settlement_finality_latency.')
    return document


def _fmt(value, digits=1, suffix=''):
    if value is None:
        return 'n/a'
    if isinstance(value, float):
        if math.isinf(value):
            return 'inf'
        return f'{value:.{digits}f}{suffix}'
    return f'{value}{suffix}'


def _latency_cell(part):
    if not part or part.get('p50') is None:
        return 'n/a'
    lower = '*' if part.get('open_ended') else ''
    return (f'{_fmt(_ms(part["p50"]), 1)} / {_fmt(_ms(part["p99"]), 1)} ms'
            + (' (p99 lower bound)' if lower else ''))


def headline_table(results):
    lines = ['| phase | target TPS | achieved TPS | fraction | err % | mean in-flight '
             '| latency p50/p99 | settlement p50/p99 | cp age p50 | disk w/r MB/s '
             '| node CPU | client CPU | host gate |',
             '|---|---|---|---|---|---|---|---|---|---|---|---|---|']
    for phase in results['phases']:
        client = phase['client']
        part = phase['summary']
        host = phase.get('host') or {}
        tps = client.get('tps')
        lines.append(
            '| {id} | {target} | {tps} | {fraction} | {err} | {inflight} | {lat} '
            '| {settle} | {age} | {w}/{r} | {cpu} | {client_cpu} | {gate} |'.format(
                id=phase['id'], target=phase['target_qps'],
                tps=_fmt(tps, 1),
                fraction=_fmt(client.get('tps_fraction'), 3),
                err=_fmt((client.get('error_rate') or 0) * 100, 2),
                inflight=_fmt(client.get('mean_in_flight'), 1),
                lat=_latency_cell(client.get('latency')),
                settle=_latency_cell(part['settlement']),
                age=_fmt(part.get('checkpoint_age_p50_ms'), 0, ' ms'),
                w=_fmt(_mb(part.get('disk_write_bytes_per_second')), 1),
                r=_fmt(_mb(part.get('disk_read_bytes_per_second')), 1),
                cpu=_fmt(part.get('node_cpu_cores'), 2),
                client_cpu=_fmt(part.get('client_cpu_cores'), 2),
                gate=('ok' if host.get('valid') else 'INVALID')))
    return '\n'.join(lines)


GROUPS = (('validators', ('validator-',)), ('fullnode', ('fullnode',)),
          ('owners', ('owner-',)), ('client', ('stress', 'warmup')))


def _group(role):
    for name, prefixes in GROUPS:
        if str(role).startswith(prefixes):
            return name
    return None


def host_tables(results):
    """Host saturation per phase, and per-role memory, with the gate verdict."""
    lines = ['| phase | gate | CPU all threads % | busiest core % | load1 mean/max '
             '| MemAvail min GiB | swap in pages/s | swap out pages/s '
             '| swap-out intervals % | PSI cpu some | PSI mem some | PSI io some |',
             '|---|---|---|---|---|---|---|---|---|---|---|---|']
    notes = []
    for phase in results['phases']:
        host = phase.get('host') or {}
        psi = host.get('psi') or {}
        mem = (host.get('mem_available_bytes') or {})
        load = (host.get('load1') or {})
        per_core = host.get('cpu_per_core') or {}
        busiest = max(per_core.values()) * 100 if per_core else None
        lines.append(
            '| {id} | {gate} | {cpu} | {core} | {load_mean}/{load_max} '
            '| {mem} | {swap_in} | {swap} | {fraction} | {pc} | {pm} | {pi} |'.format(
                id=phase['id'],
                gate='ok' if host.get('valid') else '**INVALID**',
                cpu=_fmt((host.get('cpu_fraction') or 0) * 100, 1),
                core=_fmt(busiest, 1),
                load_mean=_fmt(load.get('mean'), 2),
                load_max=_fmt(load.get('max'), 2),
                mem=_fmt((mem.get('min') or 0) / 2**30, 2),
                swap_in=_fmt(host.get('swap_in_pages_per_second'), 1),
                swap=_fmt(host.get('swap_out_pages_per_second'), 1),
                fraction=_fmt((host.get('swap_out_sample_fraction') or 0) * 100, 0),
                pc=_fmt(((psi.get('cpu') or {}).get('some') or {}).get('mean'), 1),
                pm=_fmt(((psi.get('memory') or {}).get('some') or {}).get('mean'), 1),
                pi=_fmt(((psi.get('io') or {}).get('some') or {}).get('mean'), 1)))
        for reason in host.get('reasons') or []:
            notes.append(f'- {phase["id"]}: INVALID - {reason}')
        for warning in host.get('warnings') or []:
            notes.append(f'- {phase["id"]}: warning - {warning}')
        busy = [(device, stats) for device, stats in (host.get('block') or {}).items()
                if (stats.get('operations') or 0) > 0 or (stats.get('utilisation') or 0) > 0.001]
        for device, stats in sorted(
                busy, key=lambda item: item[1].get('utilisation') or 0,
                reverse=True)[:6]:
            notes.append(
                f'- {phase["id"]} disk `{device}`: util '
                f'{_fmt(stats.get("utilisation", 0) * 100, 1)} %, await '
                f'{_fmt(stats.get("await_ms"), 1)} ms, write '
                f'{_fmt(_mb(stats.get("write_bytes_per_second")), 1)} MiB/s, read '
                f'{_fmt(_mb(stats.get("read_bytes_per_second")), 1)} MiB/s')
        loop = host.get('loopback') or {}
        if loop:
            notes.append(f'- {phase["id"]} loopback: rx '
                         f'{_fmt(_mb(loop.get("rx_bytes_per_second")), 1)} MiB/s, tx '
                         f'{_fmt(_mb(loop.get("tx_bytes_per_second")), 1)} MiB/s')
    lines.append('')
    lines.append('| phase | group | processes | CPU cores | sum peak RSS MiB '
                 '| container memory max MiB |')
    lines.append('|---|---|---|---|---|---|')
    for phase in results['phases']:
        processes = (phase.get('resources') or {}).get('processes') or {}
        cgroups = (phase.get('host') or {}).get('cgroups') or {}
        totals = {}
        for row in processes.values():
            group = _group(row.get('role'))
            if group is None:
                continue
            entry = totals.setdefault(group, dict(count=0, cpu=0.0, rss=0,
                                                  cgroup=0))
            entry['count'] += 1
            entry['cpu'] += row.get('cpu_core_fraction') or 0.0
            entry['rss'] += row.get('rss_bytes') or 0
        for role, memory in cgroups.items():
            group = _group(role)
            if group is None:
                continue
            entry = totals.setdefault(group, dict(count=0, cpu=0.0, rss=0,
                                                  cgroup=0))
            entry['cgroup'] = max(entry['cgroup'],
                                  memory.get('memory_current_max') or 0)
        for group, entry in sorted(totals.items()):
            lines.append('| {phase} | {group} | {count} | {cpu} | {rss} | {cgroup} |'
                         .format(phase=phase['id'], group=group,
                                 count=entry['count'],
                                 cpu=_fmt(entry['cpu'], 2),
                                 rss=_fmt(entry['rss'] / 2**20, 0),
                                 cgroup=(_fmt(entry['cgroup'] / 2**20, 0)
                                         if entry['cgroup'] else 'n/a')))
    return '\n'.join(lines), notes


def interval_table(results):
    lines = []
    for phase in results['phases']:
        lines.append(f'\n### {phase["id"]}: client latency intervals '
                     f'({phase["target_qps"]} TPS target, {phase["seconds"]} s)\n')
        lines.append('| bucket [lo, hi) ms | responses | fraction |')
        lines.append('|---|---|---|')
        client = phase['client'].get('latency') or {}
        for row in client.get('intervals') or []:
            hi = 'inf' if row['hi'] is None else f'{row["hi"] * 1000:.1f}'
            lo = f'{row["lo"] * 1000:.1f}'
            if not row['count']:
                continue
            lines.append(f'| [{lo}, {hi}) | {row["count"]:.0f} | '
                         f'{_fmt(row["fraction"], 4)} |')
        settlement = phase['summary']['settlement']
        if settlement.get('intervals'):
            lines.append('')
            lines.append(f'{phase["id"]}: settlement finality intervals '
                         f'(summed over validators)')
            lines.append('')
            lines.append('| bucket [lo, hi) s | transactions | fraction |')
            lines.append('|---|---|---|')
            for row in settlement['intervals']:
                if not row['count']:
                    continue
                hi = 'inf' if row['hi'] is None else f'{row["hi"]:.3f}'
                lines.append(f'| [{row["lo"]:.3f}, {hi}) | {row["count"]:.0f} | '
                             f'{_fmt(row["fraction"], 4)} |')
    return '\n'.join(lines)


def validator_table(results):
    lines = ['| phase | validator | settlement p50/p99 | cp age p50 | last cp '
             '| shard reads/s | owner WAL read MB/s |',
             '|---|---|---|---|---|---|---|']
    for phase in results['phases']:
        for index, node in sorted((phase.get('validators') or {}).items(),
                                  key=lambda item: str(item[0])):
            settlement = node.get('settlement') or {}
            age = ((node.get('last_executed_checkpoint_age_ms') or {})
                   .get('percentiles') or {})
            rates = node.get('adapter_rates') or {}
            lines.append(
                f'| {phase["id"]} | {index} | {_latency_cell(settlement)} | '
                f'{_fmt(_pct(age, "500", "50"), 0, " ms")} | '
                f'{node.get("last_executed_checkpoint")} | '
                f'{_fmt(rates.get("completed_reads_per_second"), 1)} | '
                f'{_fmt(_mb(rates.get("shard_wal_read_bytes_per_second")), 2)} |')
    return '\n'.join(lines)


def engine_table(results):
    """Per-store byte and op counters from the node's own db-labelled metrics."""
    lines = ['| phase | node | store (db) | read MB/s | syscall read MB/s '
             '| WAL written MB/s | ops/s |',
             '|---|---|---|---|---|---|---|']
    for phase in results['phases']:
        window = phase.get('measured_window_seconds') or phase.get('seconds') or 1
        for index, node in sorted((phase.get('validators') or {}).items(),
                                  key=lambda item: str(item[0])):
            engine = node.get('engine') or {}
            for database, stats in sorted(engine.items()):
                if not any(stats.get(name) for name in
                           ('read_bytes', 'read_bytes_syscall', 'wal_written_bytes', 'ops')):
                    continue
                lines.append(
                    '| {phase} | {node} | {db} | {r} | {rs} | {w} | {o} |'.format(
                        phase=phase['id'],
                        node=('fullnode' if index == 'fullnode' else f'validator-{index}'),
                        db=database,
                        r=_fmt(_mb((stats.get('read_bytes') or 0) / window), 2),
                        rs=_fmt(_mb((stats.get('read_bytes_syscall') or 0) / window), 2),
                        w=_fmt(_mb((stats.get('wal_written_bytes') or 0) / window), 2),
                        o=_fmt((stats.get('ops') or 0) / window, 0)))
    return '\n'.join(lines)


STORE_STATS = ('read_calls', 'read_keys', 'scan_records',
               'published_batches', 'write_commit_calls', 'write_append_requests')


def store_table(results):
    """Per-store TideHunter counters of every node role, validator and fullnode.

    The build exports per-database counters (`tidehunter_adapter{namespace,stat}`)
    but no per-database byte counter; bytes are only available per owner process
    (`wchar`/`rchar`), reported in the next table. Counters are phase deltas per
    second, so a zero row means the store was idle in that phase.
    """
    lines = ['| phase | node | store | read calls/s | read keys/s '
             '| published batches/s | write commits/s | write appends/s |',
             '|---|---|---|---|---|---|---|---|']
    for phase in results['phases']:
        window = phase.get('measured_window_seconds') or phase.get('seconds') or 1
        for index, node in sorted((phase.get('validators') or {}).items(),
                                  key=lambda item: str(item[0])):
            adapter = node.get('adapter') or {}
            for store, stats in sorted(adapter.items()):
                rows = [stats.get(name, {}).get('delta', 0.0) / window
                        for name in STORE_STATS]
                if not any(rows):
                    continue
                lines.append(
                    '| {phase} | {node} | {store} | {reads} | {keys} '
                    '| {batches} | {commits} | {appends} |'.format(
                        phase=phase['id'],
                        node=('fullnode' if index == 'fullnode' else f'validator-{index}'),
                        store=store,
                        reads=_fmt(rows[0], 1), keys=_fmt(rows[1], 1),
                        batches=_fmt(rows[3], 1), commits=_fmt(rows[4], 1),
                        appends=_fmt(rows[5], 1)))
    return '\n'.join(lines)


OWNER_ROLE = re.compile(r'^owner-(\d+)-ns(\d+)-p(\d+)$')


def owner_store_table(results):
    """Owner-side bytes per remote store: the only per-store byte counter here."""
    lines = ['| phase | validator | store | owner rchar MB/s | owner wchar MB/s '
             '| owner CPU cores |',
             '|---|---|---|---|---|---|']
    namespaces = None
    for phase in results['phases']:
        namespaces = (results.get('placement') or {}).get('remote_namespaces') or []
        processes = (phase.get('resources') or {}).get('processes') or {}
        window = ((phase.get('resources') or {}).get('window_seconds')
                  or phase.get('seconds') or 1)
        totals = {}
        for row in processes.values():
            match = OWNER_ROLE.match(str(row.get('role')))
            if not match:
                continue
            validator, namespace = int(match.group(1)), int(match.group(2))
            key = (validator, namespace)
            entry = totals.setdefault(key, dict(rchar=0, wchar=0, cpu=0.0))
            entry['rchar'] += row.get('rchar') or 0
            entry['wchar'] += row.get('wchar') or 0
            entry['cpu'] += row.get('cpu_core_fraction') or 0.0
        for (validator, namespace), entry in sorted(totals.items()):
            name = (namespaces[namespace] if namespace < len(namespaces)
                    else f'ns{namespace}')
            lines.append('| {phase} | validator-{v} | {store} | {r} | {w} | {cpu} |'
                         .format(phase=phase['id'], v=validator, store=name,
                                 r=_fmt(_mb(entry['rchar'] / window), 2),
                                 w=_fmt(_mb(entry['wchar'] / window), 2),
                                 cpu=_fmt(entry['cpu'], 2)))
    return '\n'.join(lines)


def process_table(results):
    """Every measured process, validators and owners alike."""
    lines = ['| phase | process | CPU cores | RSS MiB | device read MiB/s '
             '| device write MiB/s | issued read MiB/s | issued write MiB/s |',
             '|---|---|---|---|---|---|---|---|']
    for phase in results['phases']:
        resources = phase.get('resources') or {}
        window = resources.get('window_seconds') or phase.get('seconds') or 1
        for key, row in sorted((resources.get('processes') or {}).items()):
            lines.append(
                f'| {phase["id"]} | {row.get("role")} | '
                f'{_fmt(row.get("cpu_core_fraction"), 2)} | '
                f'{_fmt(_mb(row.get("rss_bytes")), 1)} | '
                f'{_fmt(_mb((row.get("read_bytes") or 0) / window), 1)} | '
                f'{_fmt(_mb((row.get("write_bytes") or 0) / window), 1)} | '
                f'{_fmt(_mb((row.get("rchar") or 0) / window), 1)} | '
                f'{_fmt(_mb((row.get("wchar") or 0) / window), 1)} |')
    return '\n'.join(lines)


def _value(value, suffix=''):
    return 'not recorded' if value in (None, '', {}) else f'{value}{suffix}'


def provenance_lines(results):
    """Every chosen load parameter and source revision, in one place."""
    load = results['load']
    profile = load.get('profile') or {}
    provenance = results.get('provenance') or {}
    machine = provenance.get('machine') or {}
    targets = profile.get('targets') or [row['target_qps']
                                         for row in results['phases']]
    lines = [
        f'- profile: {_value(profile.get("name"))}; paper phases '
        f'{_value(profile.get("paper_targets"))} TPS, ratio '
        f'{_value(profile.get("phase_ratio"))}; this run at base '
        f'{_value(profile.get("scale_base"))} -> {targets} TPS, '
        f'{_value(profile.get("phase_count"))} phase(s) x '
        f'{_value(profile.get("phase_seconds"))} s '
        f'({_value(profile.get("duration_seconds"))} s total)',
        f'- client processes: {_value(profile.get("client_processes"))}; '
        f'target per client: {_value(profile.get("target_qps_per_client"))} TPS; '
        f'in-flight ratio: {_value(load.get("in_flight_ratio"))}; '
        f'workers: {_value(load.get("workers"))}; '
        f'client threads: {_value(load.get("client_threads"))}; '
        f'server threads: {_value(load.get("server_threads"))}; '
        f'transfer accounts: {_value(load.get("transfer_accounts"))}',
        '- mix weights: ' + '; '.join(
            f'{phase_id} shared={weights.get("shared_counter")} '
            f'transfer={weights.get("transfer_object")}'
            for phase_id, weights in (profile.get('mix_weights') or {}).items()),
        f'- execution proxy: '
        f'{"FullNodeProxy" if load.get("use_fullnode_for_execution") else "LocalValidatorAggregatorProxy"}',
        f'- Sui commit: {_value(provenance.get("sui_commit"))}',
        f'- engine snapshot: {_value(provenance.get("engine_snapshot"))}',
        '- binary versions: ' + ('; '.join(
            f'{name}={_value(row.get("version"))}'
            for name, row in (provenance.get('binaries') or {}).items())
            or 'not recorded'),
        f'- machine: {_value(machine.get("hostname"))}, '
        f'kernel {_value(machine.get("kernel"))}, '
        f'{_value(machine.get("cpu_model"))}, '
        f'{_value(machine.get("cores"))} cores, '
        f'{_value((machine.get("memory_bytes") or 0) // (1024 ** 3))} GiB',
        f'- disks: ' + (', '.join(f'{row["name"]} ({row["model"]})'
                                  for row in machine.get('disks') or [])
                        or 'not recorded'),
        f'- load average at start: '
        f'{_value(None if machine.get("load_average") is None else tuple(round(value, 2) for value in machine["load_average"]))}',
    ]
    return lines


def render_markdown(results):
    host_text, host_notes = host_tables(results)
    lines = [
        f'# {results["label"]} Sui TPS run - {results["mode"]} - {results["run_id"]}',
        '',
        f'- mode: **{results["mode"]}** ({results["label"]}: one workstation, loopback)',
        f'- binary: `{results["binary"]["path"]}`',
        f'- binary sha256: `{results["binary"]["sha256"]}`',
        f'- genesis sha256: `{results["genesis"]["sha256"]}`'
        + (f' (reused from `{results["genesis"].get("source")}`)'
           if results["genesis"].get("source") else ''),
        f'- epoch duration: {results["genesis"]["epoch_ms"]} ms',
        f'- remote namespaces: {results["placement"].get("remote_namespaces") or "none"}',
        f'- owners per validator: {results["placement"].get("owners_per_validator")} '
        f'({results["placement"].get("owner_processes")} processes)',
        f'- validator startup: {results["placement"].get("startup_order")}',
        f'- in-flight ratio: {results["load"]["in_flight_ratio"]}; '
        f'mix: {results["load"]["mix"]}; '
        f'fullnode execution: {results["load"]["use_fullnode_for_execution"]}',
        '',
        '## Load profile and provenance',
        '',
        *provenance_lines(results),
        '',
        '## Headline',
        '',
        headline_table(results),
        '',
        '## Host saturation',
        '',
        'The gate fails a phase when the workstation, not the placement, is the '
        'limit: sustained swap-out, memory PSI some avg10 > 5 %, cpu PSI some '
        'avg10 > 20 %, MemAvailable < 2 GiB, or CPU > 85 % of all threads. '
        'Numbers are reported whether or not the gate fails.',
        '',
        *host_text.splitlines(),
        '',
        *(host_notes or ['- no gate failures']),
        '',
        '## Per-validator node metrics',
        '',
        validator_table(results),
        '',
        '## Per-store TideHunter counters',
        '',
        'Engine bytes below are the node\'s own per-database counters '
        '(`read_bytes{db,type}`, `wal_written_bytes_type{db,type}`, '
        '`db_op_count{db,op}`): `syscall` reads are storage reads, the rest are '
        'cache hits, and WAL bytes count payload written into a preallocated '
        'WAL. The Tidehunter adapter family exports ops and timings, not bytes; '
        'owner-process `wchar` (next table) is the owner-side issued bytes.',
        '',
        engine_table(results),
        '',
        store_table(results),
        '',
        owner_store_table(results),
        '',
        '## Per-process resources',
        '',
        process_table(results),
        '',
        '## Latency intervals',
        interval_table(results),
        '',
        '## Notes',
        '',
    ]
    lines += [f'- {note}' for note in results['notes']]
    return '\n'.join(lines) + '\n'


def write(results, directory):
    from pathlib import Path
    directory = Path(directory)
    directory.mkdir(parents=True, exist_ok=True)
    (directory / 'results.json').write_text(
        json.dumps(results, indent=2, sort_keys=True) + '\n')
    (directory / 'report.md').write_text(render_markdown(results))
    return dict(results=str(directory / 'results.json'),
                report=str(directory / 'report.md'))
