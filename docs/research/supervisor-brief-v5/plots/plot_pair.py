"""Single-host native versus five-owner distributed TideHunter, 2026-11-30 pair.

A pair is emitted only when both campaigns have the same profile, value size,
16 callers, cohort primary_rf1 and repeat set. The reviewed durability map is
distributed Native <-> native page_cache and distributed Synchronous <->
native value_wal_group_barrier. No point is inferred or interpolated.
"""
from pathlib import Path
from statistics import fmean
import hashlib
import json

import matplotlib
matplotlib.use('Agg')
import matplotlib.pyplot as plt

HERE = Path(__file__).resolve().parent
BRIEF = HERE.parent
DATA = BRIEF / 'data'
FIG = BRIEF / 'figures'
CELLS = json.loads((DATA / 'new-campaign-cells.json').read_text())
TICKS = [64, 128, 256, 512, 1024, 2048, 4096, 8192, 16384, 32768, 65536]
SIZES = [64, 256, 1024, 8192, 65536]
PAIRS = [
    ('Native', 'five-owner', 'native', 'native-twin', 'page_cache'),
    ('Synchronous', 'five-owner', 'synchronous', 'native-twin', 'group_barrier'),
]
SERIES = [
    ('single', 'Native', 'Single host, page cache', '#1f77b4', 'o', '-'),
    ('single', 'Synchronous', 'Single host, group barrier', '#17becf', 's', '--'),
    ('distributed', 'Native', 'Distributed, Native (page-cache ack)', '#ff7f0e', '^', '-'),
    ('distributed', 'Synchronous', 'Distributed, Synchronous (disk ack)', '#000000', 'D', '--'),
]
evidence = {
    'pairing_rule': ('Exact pair on profile, value size, 16 callers, cohort primary_rf1, '
                     'coordinator cache 0 and repeat set. Durability map: distributed Native '
                     '<-> native page_cache; distributed Synchronous <-> native '
                     'value_wal_group_barrier.'),
    'metric_definitions': {
        'rate': 'metrics.success_calls_per_second, total over all callers',
        'p50': 'success population api_ns.p50 / 1000',
        'p99': 'success population api_ns.p99 / 1000',
        'mean_inflight': 'measurement_timeline.api_time_sum_ns / 1e9 / elapsed_seconds',
    },
    'contract': {'client_shards': 1, 'callers': 16, 'coordinator_cache_bytes': 0,
                 'cohort': 'primary_rf1', 'distributed_owners': 5, 'single_owners': 1,
                 'source': 'exported job.client_shards = 1; ANALYSIS-2026-11-30.md line 380'},
    'client_loop_ceiling': {
        'calls_per_second': [220000, 230000],
        'source': 'checkpoint-work/cluster-campaign-2026-11-25/results/ANALYSIS-2026-11-30.md',
        'line': 134,
        'statement': ('single client shard; about 4.4 us of client-side work per call; '
                      'native rows at or above ~200k calls/s are lower bounds'),
        'inference': True},
    'campaigns': CELLS['campaigns'],
    'inputs': {p: hashlib.sha256((DATA / p).read_bytes()).hexdigest()
               for p in ['new-campaign-cells.json']},
    'pairs': [],
}
plt.rcParams.update({'font.size': 8, 'axes.titlesize': 9, 'legend.fontsize': 7.5,
                     'pdf.fonttype': 42, 'axes.spines.top': False,
                     'axes.spines.right': False})


def cells(campaign, tier, profile, size):
    hits = [c for c in CELLS['cells'] if c['campaign'] == campaign and c['tier'] == tier
            and c['profile'] == profile and c['size'] == size and c['concurrency'] == 16
            and c['cohort'] == 'primary_rf1' and c['coordinator_cache_bytes'] == 0]
    hits.sort(key=lambda c: c['repeat'])
    assert hits, (campaign, tier, profile, size)
    assert [c['repeat'] for c in hits] == list(range(len(hits))), (campaign, tier, profile, size)
    return hits


def side(hits):
    return {'rate': fmean(c['rate'] for c in hits),
            'rate_runs': [c['rate'] for c in hits],
            'p50': fmean(c['p50_us'] for c in hits),
            'p50_runs': [c['p50_us'] for c in hits],
            'p99': fmean(c['p99_us'] for c in hits),
            'p99_runs': [c['p99_us'] for c in hits],
            'mean_inflight': fmean(c['mean_inflight'] for c in hits),
            'case_ids': [c['case_id'] for c in hits]}


for profile, operation in [('read-concurrent', 'read'), ('write-concurrent', 'write')]:
    for size in SIZES:
        for tier_label, dcampaign, dtier, ncampaign, ntier in PAIRS:
            distributed = cells(dcampaign, dtier, profile, size)
            single = cells(ncampaign, ntier, profile, size)
            assert [c['repeat'] for c in distributed] == [c['repeat'] for c in single], (
                profile, size, tier_label)
            evidence['pairs'].append({
                'profile': operation, 'size': size, 'tier': tier_label,
                'repeats': [c['repeat'] for c in distributed],
                'runs': len(distributed),
                'single': side(single),
                'distributed': side(distributed),
            })

fig, axes = plt.subplots(2, 3, figsize=(7.2, 4.6), layout='constrained')
for row, operation in enumerate(['read', 'write']):
    for col, (metric, scale, title, better) in enumerate([
            ('rate', 1000, 'Total calls/s', 'higher is better'),
            ('p50', 1, 'Median (µs)', 'lower is better'),
            ('p99', 1, 'p99 (µs)', 'lower is better')]):
        ax = axes[row, col]
        for side_name, tier_label, label, color, marker, linestyle in SERIES:
            pts = sorted([p for p in evidence['pairs']
                          if p['profile'] == operation and p['tier'] == tier_label],
                         key=lambda p: p['size'])
            values = [p[side_name][metric] / scale for p in pts]
            for p, value in zip(pts, values):
                runs = [v / scale for v in p[side_name][metric + '_runs']]
                if len(runs) >= 2:
                    ax.errorbar(p['size'], value,
                                yerr=[[value - min(runs)], [max(runs) - value]],
                                fmt='none', color=color, elinewidth=.7, capsize=2, zorder=3)
            ax.plot([p['size'] for p in pts], values, label=label, color=color,
                    linestyle=linestyle, linewidth=1.1, zorder=2)
            ax.plot([p['size'] for p in pts], values, linestyle='none', marker=marker,
                    color=color, markersize=3.8,
                    markerfacecolor=color, markeredgecolor=color,
                    markeredgewidth=.9, zorder=4)
        ax.set_xscale('log', base=2)
        ax.set_xticks(TICKS, [f'{v} B' if v < 1024 else f'{v // 1024} KiB' for v in TICKS],
                      fontsize=6.3, rotation=90, ha='center')
        ax.set_yscale('log')
        ax.grid(alpha=.2)
        ax.set_axisbelow(True)
        ax.set_title(('Reads' if operation == 'read' else 'Writes') + ': ' + title
                     + f'\n({better})')
        ax.set_ylabel('k calls/s total, log' if col == 0 else 'Time (µs), log')
handles, labels = [], []
for ax in axes.flat:
    hs, ls = ax.get_legend_handles_labels()
    for h, l in zip(hs, ls):
        if l not in labels:
            handles.append(h); labels.append(l)
fig.legend(handles, labels, loc='outside upper center', ncol=2)
fig.savefig(FIG / 'pair.pdf', bbox_inches='tight')
fig.savefig(FIG / 'pair.png', dpi=170, bbox_inches='tight')
plt.close(fig)
(DATA / 'pair-evidence.json').write_text(json.dumps(evidence, indent=2) + '\n')
print(f"Wrote {len(evidence['pairs'])} matched pairs and the pair chart.")
for p in evidence['pairs']:
    print(p['profile'], p['size'], p['tier'], 'runs', p['runs'],
          'single', round(p['single']['rate']), 'dist', round(p['distributed']['rate']),
          'ratio', round(p['distributed']['rate'] / p['single']['rate'], 3))
