#!/usr/bin/env python3
"""Store commit and read latencies from the full metric scrapes of a run.

`analyze.py replay RUN` prints one block per replay of a `chain.py` run.
`analyze.py phase RUN...` prints the validator phase of each `run.py` run.
"""
from __future__ import annotations

import json
from pathlib import Path
import sys

sys.dont_write_bytecode = True

import metrics                         # noqa: E402

COMMIT = 'rocksdb_write_batch_commit_latency_seconds'
READS = ('rocksdb_get_latency_seconds', 'rocksdb_multiget_latency_seconds')


def label_values(samples, family, label):
    return sorted({dict(row.labels)[label]
                   for row in metrics.matching(samples, f'{family}_count')})


def delta(end, start, family, **labels):
    if start is None:
        start = []
    try:
        return metrics.histogram_delta(end, start, family, **labels)
    except ValueError:
        return None


def stores(end, start, checkpoints):
    """Per store commits, per table reads, and storage seconds per checkpoint."""
    commits, reads = {}, {}
    commit_seconds = read_seconds = 0.0
    for db in label_values(end, COMMIT, 'db_name'):
        row = delta(end, start, COMMIT, db_name=db)
        if not row or not row['delta_count']:
            continue
        commit_seconds += row['delta_sum']
        commits[db] = dict(
            count=int(row['delta_count']),
            mean_ms=round(1e3 * row['delta_mean'], 3),
            p50_ms=round(1e3 * metrics.quantile(row['delta_buckets'], 0.5), 3),
            p99_ms=round(1e3 * metrics.quantile(row['delta_buckets'], 0.99), 3))
    for family in READS:
        kind = 'multiget' if 'multiget' in family else 'get'
        for table in label_values(end, family, 'cf_name'):
            row = delta(end, start, family, cf_name=table)
            if not row or not row['delta_count']:
                continue
            read_seconds += row['delta_sum']
            reads.setdefault(table, {})[kind] = dict(
                calls=int(row['delta_count']),
                mean_us=round(1e6 * row['delta_mean'], 1))
    return dict(commits=commits, reads=reads,
                commit_ms_per_checkpoint=round(1e3 * commit_seconds / checkpoints, 3),
                read_ms_per_checkpoint=round(1e3 * read_seconds / checkpoints, 3))


def load(path):
    return metrics.parse_text(Path(path).read_text())


def executed(samples):
    return metrics.scalar(samples, 'last_executed_checkpoint')


def replay(run):
    run = Path(run)
    for record in sorted(run.glob('replay-*.json')):
        row = json.loads(record.read_text())
        end = load(run / 'logs' / f'{record.stem}.prom')
        out = {key: row[key] for key in (
            'name', 'target', 'seconds', 'end_to_end_per_second',
            'running_per_second', 'steady_per_second', 'cpu_seconds',
            'steady_cpu_seconds_per_checkpoint', 'owner_cpu_seconds')}
        out.update(stores(end, None, executed(end)))
        print(json.dumps(out))


def phase(runs):
    for run in map(Path, runs):
        results = json.loads((run / 'results.json').read_text())
        for row in results['phases']:
            start = load(run / 'logs' / f'{row["id"]}-start-validator-0.prom')
            end = load(run / 'logs' / f'{row["id"]}-end-validator-0.prom')
            checkpoints = executed(end) - executed(start)
            client = row['client']
            out = dict(run=run.name, phase=row['id'], checkpoints=checkpoints,
                       seconds=row['measured_window_seconds'], client=client,
                       errors=results.get('errors'),
                       resources=row['resources'])
            out.update(stores(end, start, checkpoints))
            print(json.dumps(out))


if __name__ == '__main__':
    {'replay': lambda: replay(sys.argv[2]),
     'phase': lambda: phase(sys.argv[2:])}[sys.argv[1]]()
