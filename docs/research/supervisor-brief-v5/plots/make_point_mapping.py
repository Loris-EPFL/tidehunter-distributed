"""Build data/point-mapping.csv from the regenerated figure evidence.

One row per plotted TideHunter value: figure, series, size, metric. A row with an
empty new_value is an old point that stayed (drawn hollow). Ratios are computed
from the unrounded values and flagged outside 0.5-2.0.
"""
from pathlib import Path
import csv
import json

HERE = Path(__file__).resolve().parent
BRIEF = HERE.parent
DATA = BRIEF / 'data'
CROSS_OLD = json.loads((DATA / 'cross-figure-manifest-v3.json').read_text())
CROSS_NEW = json.loads((DATA / 'merged-cross-figure-manifest.json').read_text())
HIST_OLD = json.loads((DATA / 'historical-all-stores-evidence-v3.json').read_text())
HIST_NEW = json.loads((DATA / 'historical-all-stores-evidence.json').read_text())
PAIR = json.loads((DATA / 'pair-evidence.json').read_text())

FIELDS = ['figure', 'series', 'size_bytes', 'metric', 'old_value', 'new_value',
          'ratio_new_over_old', 'flagged', 'new_runs', 'mean_inflight', 'tier_old', 'tier_new',
          'old_source', 'old_cell_ids', 'new_source', 'new_cell_ids',
          'normalisation_divisor', 'note']
rows = []


def add(**kw):
    row = {field: '' for field in FIELDS}
    row.update(kw)
    ratio = row['ratio_new_over_old']
    row['flagged'] = 'yes' if ratio != '' and not 0.5 <= float(ratio) <= 2.0 else 'no'
    rows.append(row)


def old_cross(figure, operation, tier, size):
    hits = [p for p in CROSS_OLD['figures'][figure]
            if p['backend'] == 'tidehunter_nvme_rdma' and p['operation'] == operation
            and p['tier'] == tier and p['size'] == size]
    assert len(hits) == 1, (figure, operation, tier, size)
    return hits[0]


def new_cross(figure, size, tier):
    allowed = {'native': {'page cache', 'native'},
               'synchronous': {'synced/FUA', 'synchronous'}}[tier]
    hits = [p for p in CROSS_NEW['points'][figure]
            if p['backend'] == 'tidehunter_nvme_rdma' and p['size'] == size
            and p['tier'] in allowed]
    assert len(hits) == 1, (figure, size, tier)
    return hits[0]


for figure, operation, old_tier, new_tier, metrics in [
    ('cross-writes', 'put', 'page cache', 'native', [('rate_dev', 'rate_per_device', 'rate_dev'),
                                                      ('p99_ms', 'p99', 'p99')]),
    ('cross-writes', 'put', 'synced/FUA', 'synchronous', [('rate_dev', 'rate_per_device', 'rate_dev'),
                                                          ('p99_ms', 'p99', 'p99')]),
    ('cross-reads', 'read', 'synced/FUA', 'native', [('rate_dev', 'rate_per_device', 'rate_dev'),
                                                      ('p50_us', 'p50', 'p50')]),
    ('cross-reads', 'read', 'synced/FUA', 'synchronous', [('rate_dev', 'rate_per_device', 'rate_dev'),
                                                          ('p50_us', 'p50', 'p50')]),
]:
    for size in (1024, 65536):
        old = old_cross(figure, operation, old_tier, size)
        new = new_cross(figure, size, new_tier)
        for metric, old_key, new_key in metrics:
            scale = {'rate_dev': 1.0, 'p99_ms': 1000.0, 'p50_us': 1.0}[metric]
            old_value = old[old_key] / scale
            assert new['new'], (figure, size)
            new_value = new[new_key] / scale
            ratio = new_value / old_value
            add(figure=figure, series='TideHunter', size_bytes=size, metric=metric,
                old_value=f'{old_value:.6f}', new_value=f'{new_value:.6f}',
                ratio_new_over_old=f'{ratio:.4f}', new_runs=new['runs'],
                tier_old=old['tier'], tier_new=new_tier,
                old_source='data/cross-figure-manifest-v3.json',
                old_cell_ids=';'.join(old['case_ids']),
                new_source='data/new-campaign-cells.json',
                new_cell_ids=';'.join(new['case_ids']),
                normalisation_divisor=5 if metric == 'rate_dev' else 1,
                note=('per storage machine; new campaign total divided by five owners'
                      if metric == 'rate_dev' else 'latency; not divided'))

for series, new_backend, old_backend, old_tier, new_tier, tier_note in [
    ('Local TideHunter, page cache (RAM ack)', 'local_page_cache', 'native',
     'value_wal_barrier', 'page_cache',
     'old native cells used value_wal_barrier; new series is page_cache (RAM ack)'),
    ('Local TideHunter, group barrier (disk ack)', 'local_group_barrier', 'native',
     'value_wal_barrier', 'group_barrier',
     'old native cells used value_wal_barrier; new series is value_wal_group_barrier (disk ack)'),
    ('Distributed TideHunter, Native (RAM ack)', 'distributed_native', 'tidehunter_nvme_rdma',
     'synchronous', 'native',
     'old matrix cells used synchronous; new series is five-owner Native (RAM ack)'),
    ('Distributed TideHunter, Synchronous (disk ack)', 'distributed_synchronous',
     'tidehunter_nvme_rdma', 'synchronous', 'synchronous',
     'old matrix cells used synchronous; new series is five-owner Synchronous (disk ack)'),
]:
    for operation in ('put', 'read'):
        for size in (64, 256, 1024, 8192, 65536):
            old = [p for p in HIST_OLD['points']
                   if p['job']['backend'] == old_backend and p['operation'] == operation
                   and p['size'] == size]
            assert len(old) == 1, (old_backend, operation, size)
            old = old[0]
            new = [p for p in HIST_NEW['points']
                   if p['backend'] == new_backend and p['operation'] == operation
                   and p['size'] == size]
            assert len(new) == 1, (new_backend, operation, size)
            new = new[0]
            for metric, old_key, new_key in [('rate_total', 'rate', 'rate'),
                                             ('p50_us', 'p50', 'p50')]:
                ratio = new[new_key] / old[old_key]
                add(figure='historical-all-stores', series=series, size_bytes=size,
                    metric=metric, old_value=f"{old[old_key]:.6f}",
                    new_value=f"{new[new_key]:.6f}", ratio_new_over_old=f'{ratio:.4f}',
                    new_runs=new['runs'], tier_old=old_tier, tier_new=new_tier,
                    old_source='data/historical-all-stores-evidence-v3.json',
                    old_cell_ids=old['case_id'],
                    new_source='data/new-campaign-cells.json',
                    new_cell_ids=';'.join(new['case_ids']),
                    normalisation_divisor=1,
                    note=tier_note + ('; new campaign total rate, not divided'
                                      if metric == 'rate_total'
                                      else '; new campaign latency, not divided') + (
                        '; 8 KiB value is the mean of three runs'
                        if size == 8192 else '; one run'))

for p in PAIR['pairs']:
    for side, side_label in [('single', 'Single'), ('distributed', 'Distributed')]:
        series = f"{side_label}, {p['tier']} ({'RAM ack' if p['tier'] == 'Native' else 'disk ack'})"
        for metric, key, units in [('rate_total', 'rate', 'total calls/s; not divided'),
                                   ('p50_us', 'p50', 'latency; not divided'),
                                   ('p99_us', 'p99', 'latency; not divided')]:
            add(figure='pair', series=series, size_bytes=p['size'], metric=metric,
                old_value='', new_value=f"{p[side][key]:.6f}", ratio_new_over_old='',
                flagged='no', new_runs=p['runs'],
                mean_inflight=f"{p[side]['mean_inflight']:.6f}",
                tier_old='', tier_new=p['tier'], old_source='', old_cell_ids='',
                new_source='data/pair-evidence.json',
                new_cell_ids=';'.join(p[side]['case_ids']), normalisation_divisor=1,
                note=f'new section 12 matched pair; no v3 counterpart; {units}')

out = DATA / 'point-mapping.csv'
with out.open('w', newline='') as handle:
    writer = csv.DictWriter(handle, fieldnames=FIELDS)
    writer.writeheader()
    writer.writerows(rows)
flagged = [r for r in rows if r['flagged'] == 'yes']
print(f"Wrote {out.name}: {len(rows)} rows, {len(flagged)} flagged outside 0.5-2.0")
for r in flagged:
    print(r['figure'], r['series'], r['size_bytes'], r['metric'],
          r['old_value'], '->', r['new_value'], r['ratio_new_over_old'])
