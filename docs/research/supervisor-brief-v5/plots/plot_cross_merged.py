"""Cross-store curves for brief v4.

TideHunter is plotted only where the 2026-11-30 five-owner campaign measured it
(1 KiB and 64 KiB). The old F2b 512 B / 4 KiB TideHunter points are not plotted and
never reconstructed. Other stores keep their v3 points at every value size.
"""
from pathlib import Path
from statistics import fmean
import hashlib
import json
import math

import matplotlib
matplotlib.use('Agg')
import matplotlib.pyplot as plt

HERE = Path(__file__).resolve().parent
BRIEF = HERE.parent
DATA = BRIEF / 'data'
FIG = BRIEF / 'figures'
OLD = json.loads((DATA / 'cross-figure-manifest-v3.json').read_text())
NEW = json.loads((DATA / 'new-campaign-cells.json').read_text())
TICKS = [512, 1024, 2048, 4096, 8192, 16384, 32768, 65536]
SIZES = [512, 1024, 4096, 65536]
TIDE_SIZES = [1024, 65536]
STORES = [
    ('tidehunter_nvme_rdma', 'TideHunter', '#237b9f', 'o'),
    ('kvrocks', 'Kvrocks', '#df8b32', 's'),
    ('valkey_rdma', 'Valkey RDMA', '#508d55', '^'),
    ('valkey_tcp', 'Valkey TCP', '#9467bd', 'v'),
]
NEW_CAMPAIGN = 'five-owner'
NEW_OWNERS = 5
TIER_FROM_OLD = {'page cache': 'native', 'synced/FUA': 'synchronous'}
METRICS = {'rate_dev': 1000.0, 'p99': 1000.0, 'p50': 1.0}
manifest = {
    'aggregation': 'Networked curves: arithmetic mean of available runs, separately for each metric; min-max whiskers for two runs. Run percentiles are averaged, never pooled.',
    'new_cell_rule': 'Exact match on backend, profile, value size, 16 callers, cohort primary_rf1, coordinator cache 0 and durability tier (page cache -> native; synced/FUA -> synchronous); new rates are divided by the five owners.',
    'plot_rule': 'TideHunter is plotted only at 1 KiB and 64 KiB, where the 2026-11-30 five-owner campaign measured it. The old F2b 512 B and 4 KiB TideHunter points are removed, not interpolated and not drawn.',
    'new_campaign': {k: v for k, v in NEW['campaigns'][0].items()},
    'inputs': {}, 'figures': {}, 'points': {}, 'removed_old_points': [], 'removed_incomplete_series': []}
manifest['removed_incomplete_series'] = list(OLD['removed_incomplete_series'])
for path in [DATA / 'cross-figure-manifest-v3.json', DATA / 'new-campaign-cells.json']:
    manifest['inputs'][path.name] = hashlib.sha256(path.read_bytes()).hexdigest()
plt.rcParams.update({'font.size': 9, 'axes.titlesize': 10, 'axes.labelsize': 9,
                     'legend.fontsize': 8, 'pdf.fonttype': 42,
                     'axes.spines.top': False, 'axes.spines.right': False})


def old_points(figure):
    by_key = {}
    for p in OLD['figures'][figure]:
        key = (p['backend'], p['operation'], p['tier'], p['size'])
        assert key not in by_key, key
        by_key[key] = p
    return by_key


def new_cells(profile, tier, size):
    cells = [c for c in NEW['cells'] if c['campaign'] == NEW_CAMPAIGN
             and c['profile'] == profile and c['tier'] == tier and c['size'] == size
             and c['concurrency'] == 16 and c['coordinator_cache_bytes'] == 0]
    assert cells, (profile, tier, size)
    cells.sort(key=lambda c: c['repeat'])
    assert [c['repeat'] for c in cells] == list(range(len(cells))), (profile, tier, size)
    assert len({c['operation'] for c in cells}) == 1
    return cells


def point_old(backend, operation, tier, size):
    old = old_points(CURRENT_FIGURE)[(backend, operation, tier, size)]
    return {'backend': backend, 'operation': operation, 'tier': tier, 'size': size,
            'rate_dev': old['rate_per_device'], 'rate_dev_raw': old['rate_per_device_raw'],
            'p50': old['p50'], 'p50_raw': old['p50_raw'],
            'p99': old['p99'], 'p99_raw': old['p99_raw'],
            'new': False, 'runs': old['repetition_count'], 'case_ids': old['case_ids']}


def point_new(operation, size, tier):
    profile = 'write-concurrent' if operation == 'put' else 'read-concurrent'
    cells = new_cells(profile, tier, size)
    divisor = NEW_OWNERS
    return {'backend': 'tidehunter_nvme_rdma', 'operation': operation, 'tier': tier,
            'size': size,
            'rate_dev': fmean(c['rate'] for c in cells) / divisor,
            'rate_dev_raw': [c['rate'] / divisor for c in cells],
            'p50': fmean(c['p50_us'] for c in cells),
            'p50_raw': [c['p50_us'] for c in cells],
            'p99': fmean(c['p99_us'] for c in cells),
            'p99_raw': [c['p99_us'] for c in cells],
            'new': True, 'runs': len(cells), 'case_ids': [c['case_id'] for c in cells]}


def curve(ax, points, metric, label, color, marker, linestyle='-', open_marker=False):
    divisor = METRICS[metric]
    values = [p[metric] / divisor for p in points]
    for p, value in zip(points, values):
        runs = [v / divisor for v in p[metric + '_raw']]
        assert len(runs) == p['runs'] and all(math.isfinite(v) and v > 0 for v in runs)
        if len(runs) >= 2:
            ax.errorbar(p['size'], value, yerr=[[value - min(runs)], [max(runs) - value]],
                        fmt='none', color=color, elinewidth=.8, capsize=2, zorder=4)
    ax.plot([p['size'] for p in points], values, label=label, color=color,
            linestyle=linestyle, linewidth=1.2, zorder=3)
    ax.plot([p['size'] for p in points], values, linestyle='none', marker=marker,
            color=color, markersize=4,
            markerfacecolor='white' if open_marker else color,
            markeredgecolor=color, zorder=5)


def style(ax, title, ylabel, better):
    ax.set_title(f'{title}\n({better})')
    ax.set_xscale('log', base=2)
    ax.set_xticks(TICKS, [f'{v} B' if v < 1024 else f'{v // 1024} KiB' for v in TICKS],
                  fontsize=6.6, rotation=45, ha='right')
    ax.set_yscale('log')
    ax.set_ylabel(ylabel)
    ax.grid(alpha=.2)
    ax.set_axisbelow(True)


def save(fig, name, used):
    handles, labels = [], []
    for ax in fig.axes:
        hs, ls = ax.get_legend_handles_labels()
        for h, l in zip(hs, ls):
            if l not in labels:
                handles.append(h); labels.append(l)
    fig.legend(handles, labels, loc='outside lower center', ncol=2)
    fig.savefig(FIG / (name + '.pdf'), bbox_inches='tight')
    fig.savefig(FIG / (name + '.png'), dpi=170, bbox_inches='tight')
    plt.close(fig)
    manifest['figures'][name] = [p['case_ids'] for p in used]
    manifest['points'][name] = [{k: p[k] for k in
                                ('backend', 'operation', 'tier', 'size', 'rate_dev', 'p50',
                                 'p99', 'new', 'runs', 'case_ids')} for p in used]


def removed_old(operation, tier, sizes):
    for size in sizes:
        p = point_old('tidehunter_nvme_rdma', operation, tier, size)
        manifest['removed_old_points'].append(
            {k: p[k] for k in ('backend', 'operation', 'tier', 'size', 'rate_dev', 'p50',
                               'p99', 'case_ids')})


CURRENT_FIGURE = 'cross-writes'
fig, axes = plt.subplots(2, 2, figsize=(7.2, 4.5), layout='constrained')
used = []
for row, contract in enumerate(['Native (RAM ack)', 'Synchronous (disk ack)']):
    for backend, label, color, marker in STORES:
        if backend == 'valkey_tcp':
            continue
        old_tier = (('OS-buffered' if backend.startswith('valkey_') else 'page cache')
                    if row == 0 else 'synced/FUA')
        new_tier = TIER_FROM_OLD.get(old_tier, 'native')
        if backend == 'tidehunter_nvme_rdma':
            points = [point_new('put', size, new_tier) for size in TIDE_SIZES]
            removed_old('put', old_tier, [s for s in SIZES if s not in TIDE_SIZES])
        else:
            points = [point_old(backend, 'put', old_tier, size) for size in SIZES]
        curve(axes[row, 0], points, 'rate_dev', label, color, marker)
        curve(axes[row, 1], points, 'p99', label, color, marker)
        used.extend(points)
    style(axes[row, 0], contract, 'k writes/s per machine, log', 'higher is better')
    style(axes[row, 1], contract, '99th percentile (ms), log', 'lower is better')
save(fig, 'cross-writes', used)

CURRENT_FIGURE = 'cross-reads'
fig, axes = plt.subplots(1, 2, figsize=(7.2, 3.1), layout='constrained')
used = []
for backend, label, color, marker in STORES:
    if backend not in ('kvrocks', 'valkey_rdma'):
        continue
    points = [point_old(backend, 'read', 'synced/FUA', size) for size in SIZES]
    curve(axes[0], points, 'rate_dev', label, color, marker)
    curve(axes[1], points, 'p50', label, color, marker)
    used.extend(points)
for tier, label, linestyle, open_marker in [
        ('native', 'TideHunter Native (RAM ack)', '-', False),
        ('synchronous', 'TideHunter Synchronous (disk ack)', '--', True)]:
    points = [point_new('read', size, tier) for size in TIDE_SIZES]
    curve(axes[0], points, 'rate_dev', label, '#237b9f', 'o', linestyle, open_marker)
    curve(axes[1], points, 'p50', label, '#237b9f', 'o', linestyle, open_marker)
    used.extend(points)
removed_old('read', 'synced/FUA', [s for s in SIZES if s not in TIDE_SIZES])
style(axes[0], 'Reads across stores', 'k reads/s per machine, log', 'higher is better')
style(axes[1], 'Reads across stores', 'Median read time (µs), log', 'lower is better')
save(fig, 'cross-reads', used)
(DATA / 'merged-cross-figure-manifest.json').write_text(json.dumps(manifest, indent=2) + '\n')
print('Wrote cross-store curves;', len(manifest['removed_old_points']),
      'old TideHunter points removed from the plots.')
