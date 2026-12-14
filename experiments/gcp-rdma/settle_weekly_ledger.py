#!/usr/bin/env python3
"""Settle past weekly-ledger runs from verified teardown evidence.

The weekly ledger counts a run's conservative reservation until a spend receipt
replaces it. The fair runner now records spend at verified teardown, but past
runs were closed before that code existed. This one-off command rebuilds their
spend from evidence that survives the fleet: a lifecycle state whose fleet
child is verified deleted, plus the control-log entries that created and
deleted each instance. It writes an immutable spend receipt only when both
ends of every instance lifetime are proven; every other run keeps its
reservation. It never deletes or rewrites the ledger.

Dry run by default. `--write` needs the campaign bucket and paid credentials.
"""
import argparse
import datetime as dt
import json
import os
from pathlib import Path
import sys

import gcp_api
import gcp_budget

SKIP_DIRS = {'.git', '.venv', 'node_modules', 'target', 'site-packages'}
MAX_FILES = 200000
MAX_BYTES = 4 * 1024 * 1024


def _time(value):
    if not isinstance(value, str):
        return None
    try:
        return dt.datetime.fromisoformat(value.replace('Z', '+00:00'))
    except ValueError:
        return None


def normalize_ledger(document):
    """Accept the stored ledger or the exported W50 rows."""
    if not isinstance(document, dict):
        raise ValueError('ledger document must be an object')
    runs = document.get('runs')
    if isinstance(runs, dict):
        normalized = {}
        for run_id, row in runs.items():
            if not isinstance(run_id, str) or not run_id or not isinstance(row, dict):
                raise ValueError('invalid ledger row')
            date = row.get('date')
            cents = row.get('estimated_cents')
            if not isinstance(date, str) or type(cents) is not int or cents <= 0:
                raise ValueError('invalid ledger row: ' + run_id)
            day = dt.date.fromisoformat(date)
            week = row.get('week') or f'{day.isocalendar().year}-W{day.isocalendar().week:02d}'
            normalized[run_id] = {'date': date, 'week': week,
                                  'month': row.get('month') or date[:7],
                                  'estimated_cents': cents}
        return {'version': 1, 'runs': normalized}
    entries = document.get('entries')
    if isinstance(entries, list):
        normalized = {}
        for row in entries:
            if not isinstance(row, dict):
                raise ValueError('invalid exported ledger row')
            run_id, date = row.get('run_id'), row.get('date')
            cents = row.get('ceiling_cents', row.get('estimated_cents'))
            if not isinstance(run_id, str) or not run_id or not isinstance(date, str):
                raise ValueError('invalid exported ledger row')
            if type(cents) is not int or cents <= 0:
                raise ValueError('invalid exported ledger row: ' + run_id)
            day = dt.date.fromisoformat(date)
            week = document.get('week') or f'{day.isocalendar().year}-W{day.isocalendar().week:02d}'
            if run_id in normalized:
                raise ValueError('duplicate ledger run: ' + run_id)
            normalized[run_id] = {'date': date, 'week': week,
                                  'month': date[:7], 'estimated_cents': cents}
        return {'version': 1, 'runs': normalized}
    raise ValueError('ledger carries neither runs nor entries')


def _fleet_rank(entry):
    instances = entry.get('instances')
    count = entry.get('host_count')
    if not isinstance(instances, list) or not instances:
        return (-1, 0)
    deleted = all(isinstance(record, dict) and record.get('deleted') is True
                  for record in instances)
    complete = type(count) is int and count == len(instances)
    return (1 if complete and deleted else 0,
            1 if entry.get('cleanup_verified') is True else 0,
            len(instances))


def _parent_rank(entry):
    fleet = entry['children'].get('fleet')
    return _fleet_rank(fleet) if isinstance(fleet, dict) else (-1, 0)


def _remember(index, key, entry, rank):
    if key not in index or rank(entry) > rank(index[key]):
        index[key] = entry


def select_runs(ledger, week=None, runs=()):
    """Narrow the ledger to one ISO week and/or named runs."""
    selected = ledger['runs']
    if week is not None:
        selected = {run_id: row for run_id, row in selected.items()
                    if row['week'] == week}
    if runs:
        missing = set(runs) - set(selected)
        if missing:
            raise ValueError('selected runs are not in the ledger or week: '
                             + ', '.join(sorted(missing)))
        selected = {run_id: selected[run_id] for run_id in runs}
    return {'version': 1, 'runs': selected}


def index_evidence(paths, *, max_files=MAX_FILES, max_bytes=MAX_BYTES):
    """Index parent states, fleet states and instance control entries."""
    parents, fleets, control = {}, {}, {}
    seen = 0
    for raw in paths:
        root = Path(raw)
        if not root.exists():
            raise ValueError('evidence path does not exist: ' + str(root))
        walker = ([(str(root.parent), [], [root.name])] if root.is_file()
                  else os.walk(root, followlinks=False))
        for directory, dirnames, filenames in walker:
            dirnames[:] = sorted(name for name in dirnames if name not in SKIP_DIRS)
            for name in sorted(filenames):
                if not name.endswith('.json'):
                    continue
                path = Path(directory) / name
                seen += 1
                if seen > max_files:
                    raise ValueError('evidence file limit exceeded')
                try:
                    if path.stat().st_size > max_bytes:
                        continue
                    document = json.loads(path.read_text())
                except (OSError, ValueError):
                    continue
                if not isinstance(document, dict):
                    continue
                argv = document.get('argv')
                if (isinstance(argv, list) and len(argv) >= 5
                        and argv[:3] == ['gcloud', 'compute', 'instances']
                        and argv[3] in ('create', 'delete')
                        and isinstance(argv[4], str)):
                    entry = {'file': str(path), 'finished_at': document.get('finished_at'),
                             'exit_code': document.get('exit_code')}
                    control.setdefault(argv[4], {}).setdefault(argv[3], []).append(entry)
                    continue
                run_id = document.get('run_id')
                if not isinstance(run_id, str) or not run_id:
                    continue
                children = document.get('children')
                if isinstance(children, dict):
                    _remember(parents, run_id,
                              {'file': str(path), 'children': children,
                               'cleanup_verified': document.get('cleanup_verified')},
                              _parent_rank)
                    for child in children.values():
                        if (isinstance(child, dict) and isinstance(child.get('run_id'), str)
                                and isinstance(child.get('instances'), list)):
                            _remember(fleets, child['run_id'],
                                      {'file': str(path), 'instances': child['instances'],
                                       'host_count': child.get('host_count'),
                                       'cleanup_errors': child.get('cleanup_errors'),
                                       'cleanup_verified': document.get('cleanup_verified')},
                                      _fleet_rank)
                if isinstance(document.get('instances'), list):
                    _remember(fleets, run_id,
                              {'file': str(path), 'instances': document['instances'],
                               'host_count': document.get('host_count'),
                               'cleanup_errors': document.get('cleanup_errors'),
                               'cleanup_verified': document.get('cleanup_verified')},
                              _fleet_rank)
    return parents, fleets, control


def _control_lifetime(instances, control):
    """(hosts, host_seconds, evidence files) from successful create/delete entries."""
    if not instances:
        return None
    total = 0.0
    evidence = []
    for record in instances:
        name = record.get('name') if isinstance(record, dict) else None
        if not isinstance(name, str) or name not in control:
            return None
        entries = control[name]
        creates = [(entry, _time(entry.get('finished_at')))
                   for entry in entries.get('create', [])
                   if entry.get('exit_code') == 0 and _time(entry.get('finished_at'))]
        if not creates:
            return None
        start_entry, start = min(creates, key=lambda item: item[1])
        deletes = [(entry, _time(entry.get('finished_at')))
                   for entry in entries.get('delete', [])
                   if entry.get('exit_code') == 0 and _time(entry.get('finished_at'))]
        deletes = [(entry, moment) for entry, moment in deletes if moment >= start]
        if not deletes:
            return None
        end_entry, end = max(deletes, key=lambda item: item[1])
        total += (end - start).total_seconds()
        evidence.extend([start_entry['file'], end_entry['file']])
    return len(instances), int(round(total)), evidence


def settle(ledger, parents, fleets, control, *, store=None, write=False):
    """Evaluate and optionally write one receipt per verified ledger run."""
    rows = []
    for run_id, row in ledger['runs'].items():
        ceiling = row['estimated_cents']
        if store is not None and gcp_budget.recorded_spend_cents(store, run_id) is not None:
            rows.append({'run_id': run_id, 'status': 'skipped',
                         'reason': 'already has recorded spend'})
            continue
        parent = parents.get(run_id)
        evidence = []
        instances = None
        if parent is not None:
            fleet = parent['children'].get('fleet')
            if not isinstance(fleet, dict):
                rows.append({'run_id': run_id, 'status': 'skipped',
                             'reason': 'no fleet child in the lifecycle state'})
                continue
            if parent.get('cleanup_verified') is not True:
                rows.append({'run_id': run_id, 'status': 'skipped',
                             'reason': 'parent cleanup is not verified'})
                continue
            if fleet.get('cleanup_errors') != []:
                rows.append({'run_id': run_id, 'status': 'skipped',
                             'reason': 'fleet cleanup errors are not empty'})
                continue
            instances = fleet.get('instances')
            if not isinstance(instances, list) or not instances:
                rows.append({'run_id': run_id, 'status': 'skipped',
                             'reason': 'fleet state has no instance list'})
                continue
            host_count = fleet.get('host_count')
            if type(host_count) is not int or host_count != len(instances):
                rows.append({'run_id': run_id, 'status': 'skipped',
                             'reason': 'fleet host count does not match the instances'})
                continue
            evidence.append(parent['file'])
        else:
            fleet = fleets.get(run_id)
            if fleet is None:
                rows.append({'run_id': run_id, 'status': 'skipped',
                             'reason': 'no lifecycle or fleet state'})
                continue
            if fleet.get('cleanup_verified') is not True:
                rows.append({'run_id': run_id, 'status': 'skipped',
                             'reason': 'fleet cleanup is not verified'})
                continue
            if fleet.get('cleanup_errors') != []:
                rows.append({'run_id': run_id, 'status': 'skipped',
                             'reason': 'fleet cleanup errors are not empty'})
                continue
            instances = fleet['instances']
            if not isinstance(instances, list) or not instances:
                rows.append({'run_id': run_id, 'status': 'skipped',
                             'reason': 'fleet state has no instance list'})
                continue
            host_count = fleet.get('host_count')
            if type(host_count) is not int or host_count != len(instances):
                rows.append({'run_id': run_id, 'status': 'skipped',
                             'reason': 'fleet host count does not match the instances'})
                continue
            evidence.append(fleet['file'])
        if any(not isinstance(record, dict) or record.get('deleted') is not True
               for record in instances):
            rows.append({'run_id': run_id, 'status': 'skipped',
                         'reason': 'fleet teardown is not verified deleted'})
            continue
        machine = gcp_budget.lifetime_machine(instances)
        lifetimes = gcp_budget.verified_lifetimes(instances)
        if lifetimes is None:
            lifetimes = _control_lifetime(instances, control)
            if lifetimes is None:
                rows.append({'run_id': run_id, 'status': 'skipped',
                             'reason': 'instance create/delete times are incomplete'})
                continue
            hosts, host_seconds, files = lifetimes
            evidence.extend(files)
        else:
            hosts, host_seconds = lifetimes
        cents = gcp_budget.lifetime_cents(host_seconds, machine)
        outcome = {'run_id': run_id, 'status': 'settled',
                   'evidence': sorted(set(evidence)),
                   'hosts': hosts, 'host_seconds': host_seconds,
                   'estimated_cents': cents, 'ceiling_cents': ceiling,
                   'counted_cents': min(cents, ceiling)}
        if write:
            if store is None:
                outcome.update(status='error', reason='--write needs a campaign store')
            else:
                try:
                    outcome['receipt'] = gcp_budget.record_lifetime_spend(
                        store, run_id, 'fleet', host_seconds, hosts, ceiling,
                        machine=machine)
                except (ValueError, gcp_api.ApiError) as exc:
                    outcome.update(status='error',
                                   reason=type(exc).__name__ + ': ' + str(exc))
        rows.append(outcome)
    return rows


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--ledger', type=Path,
                        help='stored budget/ledger.json or the exported W50 rows')
    parser.add_argument('--from-store', action='store_true',
                        help='read budget/ledger.json from the campaign bucket')
    parser.add_argument('--config', type=Path,
                        default=Path(__file__).with_name('config.json'))
    parser.add_argument('--evidence', type=Path, action='append', required=True,
                        help='lifecycle state or control-log file/directory; repeatable')
    parser.add_argument('--write', action='store_true',
                        help='write immutable spend receipts for verified runs')
    parser.add_argument('--json', action='store_true', help='one JSON row per line')
    parser.add_argument('--report', type=Path, help='write all rows as one JSON array')
    parser.add_argument('--week', help='settle rows of this ISO week only')
    parser.add_argument('--run', action='append', default=[],
                        help='settle this run id only; repeatable')
    args = parser.parse_args(argv)

    store = None
    if args.from_store or args.write:
        config = json.loads(args.config.read_text())
        store = gcp_api.campaign_client(config).objects(config['bucket'])
    if args.from_store:
        if args.ledger is not None:
            parser.error('choose one of --ledger and --from-store')
        try:
            ledger = normalize_ledger(json.loads(store.get(gcp_budget.KEY)))
        except gcp_api.ApiError as exc:
            raise SystemExit('cannot read ' + gcp_budget.KEY + ': ' + str(exc))
    elif args.ledger is not None:
        ledger = normalize_ledger(json.loads(args.ledger.read_text()))
    else:
        parser.error('one of --ledger and --from-store is required')

    try:
        ledger = select_runs(ledger, args.week, args.run)
    except ValueError as exc:
        parser.error(str(exc))
    parents, fleets, control = index_evidence(args.evidence)
    rows = settle(ledger, parents, fleets, control, store=store, write=args.write)
    for row in rows:
        if args.json:
            print(json.dumps(row, sort_keys=True))
        else:
            evidence = ','.join(row.get('evidence', [])) or '-'
            print(row['run_id'], row['status'],
                  row.get('counted_cents', '-'), row.get('estimated_cents', '-'),
                  row.get('ceiling_cents', '-'), row.get('host_seconds', '-'),
                  evidence, row.get('reason', ''), sep='\t')
    if args.report is not None:
        args.report.write_text(json.dumps(rows, indent=2, sort_keys=True) + '\n')
    settled = [row for row in rows if row['status'] == 'settled']
    errors = [row for row in rows if row['status'] == 'error']
    freed = sum(row['ceiling_cents'] - row['counted_cents'] for row in settled)
    print(f'settled {len(settled)} skipped {len(rows) - len(settled) - len(errors)} '
          f'errors {len(errors)} freed_cents {freed}', file=sys.stderr)
    return 1 if errors else 0


if __name__ == '__main__':
    raise SystemExit(main())
