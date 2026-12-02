#!/usr/bin/env python3
"""Compare two measured arms (native vs mixed) from their `results.json`.

One run document answers "what did this placement do". This module answers the
experiment's question: with the same binary, genesis and load profile, what
changed when the two unbounded stores moved to remote owners? It refuses to
compare runs that did not share a binary, genesis or load profile, and it
carries each phase's host gate verdict forward: a rate measured on a saturated
workstation is printed as evidence, never as a result.
"""
from __future__ import annotations

import argparse
import json
from pathlib import Path

LABEL = 'LOCAL'


def _fmt(value, digits=1, suffix=''):
    if value is None:
        return 'n/a'
    if isinstance(value, float):
        return f'{value:.{digits}f}{suffix}'
    return f'{value}{suffix}'


def _ms(seconds):
    return None if seconds is None else seconds * 1000.0


def _mb(value):
    return None if value is None else value / 1e6


def _latency(part):
    if not part or part.get('p50') is None:
        return 'n/a'
    text = f'{_fmt(_ms(part["p50"]))} / {_fmt(_ms(part["p99"]))} ms'
    return text + (' (p99 lower bound)' if part.get('open_ended') else '')


def load_results(directory):
    path = Path(directory) / 'results.json'
    with path.open() as stream:
        return json.load(stream)


def check_comparable(native, mixed):
    """Fail closed when the two documents are not one experiment."""
    problems = []
    if native.get('mode') != 'native' or mixed.get('mode') != 'mixed':
        problems.append('modes are not native and mixed')
    if native['binary']['sha256'] != mixed['binary']['sha256']:
        problems.append('the two arms used different sui-node binaries')
    if native['genesis']['sha256'] != mixed['genesis']['sha256']:
        problems.append('the two arms used different genesis blobs')
    left = native['load']['profile']
    right = mixed['load']['profile']
    for key in ('targets', 'phase_seconds', 'in_flight_ratio', 'workers',
                'client_threads', 'server_threads', 'transfer_accounts',
                'client_processes'):
        if left.get(key) != right.get(key):
            problems.append(f'load profile differs on {key}: '
                            f'{left.get(key)!r} vs {right.get(key)!r}')
    if problems:
        raise ValueError('; '.join(problems))
    return True


def _phases(document):
    return {phase['id']: phase for phase in document['phases']}


def phase_table(native, mixed):
    lines = [
        '| phase | arm | target TPS | achieved TPS | fraction | err % '
        '| mean in-flight | latency p50/p99 | cp age p50/p99 | disk w/r MB/s '
        '| node CPU | gate |',
        '|---|---|---|---|---|---|---|---|---|---|---|---|',
    ]
    for arm, document in (('native', native), ('mixed', mixed)):
        for phase in document['phases']:
            summary = phase['summary']
            client = phase['client']
            host = phase.get('host') or {}
            lines.append(
                '| {id} | {arm} | {target} | {tps} | {fraction} | {err} | {flight} '
                '| {lat} | {age} | {w}/{r} | {cpu} | {gate} |'.format(
                    id=phase['id'], arm=arm, target=phase['target_qps'],
                    tps=_fmt(client.get('tps')),
                    fraction=_fmt(client.get('tps_fraction'), 3),
                    err=_fmt((client.get('error_rate') or 0) * 100, 2),
                    flight=_fmt(client.get('mean_in_flight')),
                    lat=_latency(client.get('latency')),
                    age=_fmt(summary.get('checkpoint_age_p50_ms'), 0, ' ms'),
                    w=_fmt(_mb(summary.get('disk_write_bytes_per_second'))),
                    r=_fmt(_mb(summary.get('disk_read_bytes_per_second'))),
                    cpu=_fmt(summary.get('node_cpu_cores'), 2),
                    gate=('ok' if host.get('valid') else 'INVALID')))
    return '\n'.join(lines)


def delta_table(native, mixed):
    left, right = _phases(native), _phases(mixed)
    lines = [
        '| phase | achieved native -> mixed | delta | mean in-flight '
        '| latency p50 native -> mixed | p99 native -> mixed | cp age p50 |',
        '|---|---|---|---|---|---|---|',
    ]
    for key in left:
        if key not in right:
            continue
        a, b = left[key], right[key]
        a_tps = a['client'].get('tps')
        b_tps = b['client'].get('tps')
        delta = (None if a_tps in (None, 0) or b_tps is None
                 else (b_tps - a_tps) / a_tps * 100.0)
        a_lat = a['client'].get('latency') or {}
        b_lat = b['client'].get('latency') or {}
        lines.append(
            '| {id} | {a} -> {b} | {delta} % | {af} -> {bf} '
            '| {ap50} -> {bp50} ms | {ap99} -> {bp99} ms | {aage} -> {bage} ms |'
            .format(id=key, a=_fmt(a_tps), b=_fmt(b_tps), delta=_fmt(delta, 1),
                    af=_fmt(a['client'].get('mean_in_flight')),
                    bf=_fmt(b['client'].get('mean_in_flight')),
                    ap50=_fmt(_ms(a_lat.get('p50'))),
                    bp50=_fmt(_ms(b_lat.get('p50'))),
                    ap99=_fmt(_ms(a_lat.get('p99'))),
                    bp99=_fmt(_ms(b_lat.get('p99'))),
                    aage=_fmt(a['summary'].get('checkpoint_age_p50_ms'), 0),
                    bage=_fmt(b['summary'].get('checkpoint_age_p50_ms'), 0)))
    return '\n'.join(lines)


OWNER_ROLE = None


def _store_totals(document):
    """Adapter counter rates per store, summed over the validators of one arm."""
    totals = {}
    for phase in document['phases']:
        window = phase.get('measured_window_seconds') or phase.get('seconds') or 1
        for index, node in (phase.get('validators') or {}).items():
            if index == 'fullnode':
                continue
            for store, stats in (node.get('adapter') or {}).items():
                entry = totals.setdefault((phase['id'], store),
                                          dict(reads=0.0, keys=0.0, batches=0.0,
                                               window=window))
                entry['reads'] += stats.get('read_calls', {}).get('delta', 0.0) / window
                entry['keys'] += stats.get('read_keys', {}).get('delta', 0.0) / window
                entry['batches'] += stats.get('published_batches', {}).get('delta', 0.0) / window
    return totals


def _owner_bytes(document):
    """Issued bytes per remote store from the owner processes of one arm."""
    import re
    pattern = re.compile(r'^owner-(\d+)-ns(\d+)-p(\d+)$')
    namespace_names = (document['placement'].get('remote_namespaces') or [])
    totals = {}
    for phase in document['phases']:
        window = ((phase.get('resources') or {}).get('window_seconds')
                  or phase.get('seconds') or 1)
        for row in ((phase.get('resources') or {}).get('processes') or {}).values():
            match = pattern.match(str(row.get('role')))
            if not match:
                continue
            namespace = int(match.group(2))
            name = (namespace_names[namespace]
                    if namespace < len(namespace_names) else f'ns{namespace}')
            entry = totals.setdefault((phase['id'], name), dict(wchar=0.0, window=window))
            entry['wchar'] += (row.get('wchar') or 0) / window
    return totals


def store_table(native, mixed):
    left, right = _store_totals(native), _store_totals(mixed)
    bytes_right = _owner_bytes(mixed)
    lines = [
        '| phase | store | native read calls/s | mixed read calls/s '
        '| native published batches/s | mixed published batches/s '
        '| mixed owner write MiB/s |',
        '|---|---|---|---|---|---|---|',
    ]
    for key in sorted(set(left) | set(right)):
        a = left.get(key) or {}
        b = right.get(key) or {}
        owner = bytes_right.get(key) or {}
        lines.append('| {phase} | {store} | {ar} | {br} | {ab} | {bb} | {ow} |'.format(
            phase=key[0], store=key[1],
            ar=_fmt(a.get('reads')), br=_fmt(b.get('reads')),
            ab=_fmt(a.get('batches')), bb=_fmt(b.get('batches')),
            ow=f'{owner.get("wchar", 0.0) / 1e6:.2f}' if owner else 'n/a'))
    return '\n'.join(lines)


def _engine_totals(document):
    totals = {}
    for phase in document['phases']:
        window = phase.get('measured_window_seconds') or phase.get('seconds') or 1
        for index, node in (phase.get('validators') or {}).items():
            if index == 'fullnode':
                continue
            for database, stats in (node.get('engine') or {}).items():
                entry = totals.setdefault((phase['id'], database),
                                          dict(read=0.0, syscall=0.0, wal=0.0,
                                               ops=0.0, window=window))
                entry['read'] += (stats.get('read_bytes') or 0) / window
                entry['syscall'] += (stats.get('read_bytes_syscall') or 0) / window
                entry['wal'] += (stats.get('wal_written_bytes') or 0) / window
                entry['ops'] += (stats.get('ops') or 0) / window
    return totals


def engine_table(native, mixed):
    left, right = _engine_totals(native), _engine_totals(mixed)
    lines = [
        '| phase | store (db) | native read MB/s | mixed read MB/s '
        '| native syscall read MB/s | mixed syscall read MB/s '
        '| native WAL written MB/s | mixed WAL written MB/s '
        '| native ops/s | mixed ops/s |',
        '|---|---|---|---|---|---|---|---|---|---|',
    ]
    for key in sorted(set(left) | set(right)):
        a = left.get(key) or {}
        b = right.get(key) or {}
        lines.append('| {phase} | {db} | {ar} | {br} | {asys} | {bsys} '
                     '| {aw} | {bw} | {ao} | {bo} |'.format(
                         phase=key[0], db=key[1],
                         ar=_fmt(_mb(a.get('read')), 2), br=_fmt(_mb(b.get('read')), 2),
                         asys=_fmt(_mb(a.get('syscall')), 2),
                         bsys=_fmt(_mb(b.get('syscall')), 2),
                         aw=_fmt(_mb(a.get('wal')), 2), bw=_fmt(_mb(b.get('wal')), 2),
                         ao=_fmt(a.get('ops'), 0), bo=_fmt(b.get('ops'), 0)))
    return '\n'.join(lines)


def settlement_table(native, mixed):
    lines = [
        '| arm | phase | settlement count | settlement p50/p99 '
        '| checkpoint exec TPS | executed checkpoint |',
        '|---|---|---|---|---|---|',
    ]
    for arm, document in (('native', native), ('mixed', mixed)):
        for phase in document['phases']:
            settlement = phase['summary'].get('settlement') or {}
            checkpoints = (phase.get('summary') or {}).get('last_executed_checkpoint')
            tps = []
            for validator in (phase.get('validators') or {}).values():
                value = (validator.get('checkpoint_exec_sync_tps') or {})
                if isinstance(value, dict):
                    value = value.get('last') or value.get('value')
                if isinstance(value, (int, float)):
                    tps.append(value)
            lines.append('| {arm} | {id} | {count} | {lat} | {tps} | {cp} |'.format(
                arm=arm, id=phase['id'],
                count=_fmt(settlement.get('count'), 0),
                lat=_latency(settlement),
                tps=_fmt(sum(tps) if tps else None),
                cp=_fmt(checkpoints, 0)))
    return '\n'.join(lines)


def host_table(*documents):
    lines = [
        '| arm | phase | gate | CPU all threads % | MemAvail min GiB '
        '| swap in/out pages/s | PSI cpu/mem/io some avg10 | reasons |',
        '|---|---|---|---|---|---|---|---|',
    ]
    for document in documents:
        for phase in document['phases']:
            host = phase.get('host') or {}
            psi = host.get('psi') or {}

            def some(name):
                return _fmt(((psi.get(name) or {}).get('some') or {}).get('mean'))

            mem = (host.get('mem_available_bytes') or {}).get('min')
            lines.append('| {arm} | {id} | {gate} | {cpu} | {mem} | {si}/{so} '
                         '| {pc}/{pm}/{pi} | {reasons} |'.format(
                             arm=document['mode'], id=phase['id'],
                             gate='ok' if host.get('valid') else '**INVALID**',
                             cpu=_fmt((host.get('cpu_fraction') or 0) * 100),
                             mem=_fmt(None if mem is None else mem / 2**30, 2),
                             si=_fmt(host.get('swap_in_pages_per_second')),
                             so=_fmt(host.get('swap_out_pages_per_second')),
                             pc=some('cpu'), pm=some('memory'), pi=some('io'),
                             reasons='; '.join(host.get('reasons') or []) or '-'))
    return '\n'.join(lines)


def render(native, mixed, *, note=None):
    check_comparable(native, mixed)
    native_valid = all((phase.get('host') or {}).get('valid')
                       for phase in native['phases'])
    mixed_valid = all((phase.get('host') or {}).get('valid')
                      for phase in mixed['phases'])
    lines = [
        f'# {LABEL} Sui TPS - native vs mixed placement',
        '',
        f'- binary: `{native["binary"]["path"]}` sha256 '
        f'`{native["binary"]["sha256"]}` (same in both arms)',
        f'- genesis: `{native["genesis"]["sha256"]}` (same in both arms)',
        f'- committee: {native.get("committee", "n/a")} validators; '
        f'owners per mixed validator: {mixed["placement"].get("owners_per_validator")} '
        f'({mixed["placement"].get("owner_processes")} processes, '
        f'{mixed["placement"].get("owner_tier")} tier)',
        f'- remote namespaces: {mixed["placement"].get("remote_namespaces")}',
        f'- engine snapshot: `{native["provenance"].get("engine_snapshot")}`',
        f'- load: {native["load"]["profile"].get("targets")} TPS, '
        f'{native["load"]["profile"].get("phase_seconds")} s per phase, '
        f'mix {native["load"]["mix"]}, in-flight ratio '
        f'{native["load"]["in_flight_ratio"]}, '
        f'fullnode execution {native["load"]["use_fullnode_for_execution"]}',
        f'- gate: native {"PASS" if native_valid else "FAIL"}; '
        f'mixed {"PASS" if mixed_valid else "FAIL"}',
        '',
        '## Phases',
        '',
        phase_table(native, mixed),
        '',
        '## Native to mixed deltas',
        '',
        delta_table(native, mixed),
        '',
        '## Per-store engine bytes and ops',
        '',
        engine_table(native, mixed),
        '',
        '## Per-store counters',
        '',
        'The build has no per-database byte counter; mixed owner bytes come from '
        'each owner process `wchar`, which counts writes inside a preallocated '
        'WAL. Native coordinator bytes are not attributable to one store.',
        '',
        store_table(native, mixed),
        '',
        '## Settlement and checkpoints',
        '',
        settlement_table(native, mixed),
        '',
        '## Host saturation',
        '',
        host_table(native, mixed),
        '',
        '## Reading',
        '',
        '- A phase marked INVALID exceeded a host limit (swap-out, memory or cpu '
        'PSI, MemAvailable, CPU); its rate is evidence about the workstation, not '
        'about the placement.',
        '- Rates are LOCAL: one workstation, loopback NVMe-oF, no cluster '
        'placement. The paper holds 6,000 then 8,500 TPS on 150 machines; the '
        'local base is a scaled stand-in, not a reproduction.',
        '- `[INFERENCE]` marks a statement that is not a direct measurement.',
    ]
    if note:
        lines += ['', note]
    return '\n'.join(lines) + '\n'


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--native', required=True)
    parser.add_argument('--mixed', required=True)
    parser.add_argument('--out', required=True)
    args = parser.parse_args(argv)
    text = render(load_results(args.native), load_results(args.mixed))
    Path(args.out).write_text(text)
    print(f'wrote {args.out}')
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
