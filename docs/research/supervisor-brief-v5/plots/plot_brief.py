"""Rebuild figures from retained measurements; never alter source measurements."""
from pathlib import Path
import csv
import hashlib
import json
import numpy as np
import matplotlib
matplotlib.use('Agg')
import matplotlib.pyplot as plt

HERE = Path(__file__).resolve().parent
BRIEF = HERE.parent
WORK = HERE.parents[4]
V2 = HERE.parents[1] / 'supervisor-brief-v2'
DATA = V2 / 'data'
OUT_DATA = BRIEF / 'data'
FIG = BRIEF / 'figures'
plt.rcParams.update({'font.size': 10, 'axes.titlesize': 11, 'axes.labelsize': 10,
                     'legend.fontsize': 9, 'pdf.fonttype': 42,
                     'axes.spines.top': False, 'axes.spines.right': False})
COLORS = ['#237b9f', '#df8b32', '#508d55', '#777777']
old = json.loads((DATA / 'evidence.json').read_text())
f1 = json.loads((DATA / 'f1-evidence.json').read_text())
manifest = {'figures': {}, 'inputs': {}, 'removed_incomplete_series': []}
for p in DATA.iterdir():
    if p.is_file() and p.name not in {'figure-manifest.json', 'native-reference-populations.json', 'equal-load-evidence.json', 'merged-cross-figure-manifest.json'}:
        manifest['inputs'][p.name] = hashlib.sha256(p.read_bytes()).hexdigest()

def save(fig, name, sources):
    fig.savefig(FIG / f'{name}.pdf', bbox_inches='tight')
    fig.savefig(FIG / f'{name}.png', dpi=170, bbox_inches='tight')
    plt.close(fig)
    manifest['figures'][name] = sources

def tidy(ax, ylabel):
    ax.set_ylabel(ylabel)
    ax.set_ylim(bottom=0)
    ax.grid(axis='y', alpha=.2)
    ax.set_axisbelow(True)

def one(rows, **kw):
    found = [r for r in rows if all(str(r.get(k)) == str(v) for k, v in kw.items())]
    assert len(found) == 1, (kw, len(found))
    return found[0]

def maybe_one(rows, **kw):
    found = [r for r in rows if all(str(r.get(k)) == str(v) for k, v in kw.items())]
    assert len(found) <= 1, (kw, len(found))
    return found[0] if found else None

# Earlier native reference populations: retain every selected run, not a pooled quantile.
reference_paths = {
    'read': WORK / 'checkpoint-work/focused-launch-20261107-r9/analysis/report-root/comparison.csv',
    'put': WORK / 'checkpoint-work/focused-launch-20261110-rwcompact2/export/comparison.csv',
}
refs = {}
for op, path in reference_paths.items():
    rows = list(csv.DictReader(path.open()))
    refs[op] = [r for r in rows if r['backend'] == 'native' and r['operation'] == op
                and r['outcome'] == 'success' and r['concurrency'] == ('4' if op == 'read' else '5')
                and (('first_touch' in r['profile']) if op == 'read' else
                     r['native_durability'] in ['page_cache', 'value_wal_barrier'])]
    manifest['inputs'][str(path.relative_to(WORK))] = hashlib.sha256(path.read_bytes()).hexdigest()
(OUT_DATA / 'native-reference-populations.json').write_text(json.dumps(refs, indent=2) + '\n')

fig, axes = plt.subplots(2, 2, figsize=(7.2, 4.4), layout='constrained')
engine_sources = []
for row, tier in enumerate(['native', 'synchronous']):
    for j, (cohort, label) in enumerate([('Baseline', 'Earlier serial engine'),
                                        ('D file', 'Parallel, ordinary files'),
                                        ('D prewritten', 'Parallel, pre-written'),
                                        ('F1', 'Write-engine fleet')]):
        pts = [maybe_one(f1['points'] if cohort == 'F1' else old['points'],
                         cohort=cohort, operation='put', tier=tier, c=c) for c in [16, 64, 256]]
        if any(p is None for p in pts):
            manifest['removed_incomplete_series'].append(
                {'figure': 'write-engine', 'panel': tier, 'series': label, 'cohort': cohort,
                 'observed_callers': [c for c, p in zip([16, 64, 256], pts) if p is not None]})
            continue
        x = np.arange(3) + (j-1.5)*.19
        axes[row, 0].bar(x, [p['rate']/1000 for p in pts], .18, label=label, color=COLORS[j])
        axes[row, 1].bar(x, [p['p999']/1000 for p in pts], .18, color=COLORS[j])
        engine_sources.extend({'cohort': cohort, 'case': p['case_id'], 'metric': ['rate', 'p999']} for p in pts)
    for col in range(2):
        axes[row, col].set_xticks(range(3), ['16 callers\n8 per machine', '64 callers\n32 per machine', '256 callers\n128 per machine'], fontsize=8)
        contract = 'Native (RAM ack)' if row == 0 else 'Synchronous (disk ack)'
        axes[row, col].set_title(contract + ('\nhigher is better' if col == 0
                                              else '\nlower is better'))
    tidy(axes[row, 0], 'Total writes/s (thousands)')
    tidy(axes[row, 1], 'p99.9 (ms)')
fig.legend(*axes[0, 0].get_legend_handles_labels(), loc='outside lower center', ncol=2)
save(fig, 'write-engine', engine_sources)

traffic = [one(old['points'], cohort=c, operation='put', tier=t, c=16) for c, t in
           [('Baseline', 'synchronous'), ('D file', 'synchronous'),
            ('D prewritten', 'synchronous'), ('D prewritten', 'native')]]
fig, ax = plt.subplots(figsize=(7.0, 2.25), layout='constrained')
vals = [p['metrics']['device_write_payload_ratio'] for p in traffic]
ax.bar(range(4), vals, color=[COLORS[0], COLORS[1], COLORS[2], '#999999'], width=.62)
for i, v in enumerate(vals):
    ax.text(i, v+.6, f'{v:.1f}', ha='center', fontweight='bold')
ax.set_xticks(range(4), ['Serial\nSynchronous (disk ack)', 'Parallel\nSynchronous (disk ack)', 'Parallel + pre-written\nSynchronous (disk ack)', 'Parallel + pre-written\nNative (RAM ack)'], fontsize=8)
tidy(ax, 'Device bytes / value byte')
ax.set_title('Device bytes per value byte (lower is better)')
ax.set_ylim(0, 33)
save(fig, 'small-values', [{'case': p['case_id'], 'cohort': p['cohort'], 'metric': 'device_write_payload_ratio'} for p in traffic])

fig, axes = plt.subplots(1, 3, figsize=(7.2, 2.35), layout='constrained')
for j, tier in enumerate(['native', 'synchronous']):
    case = next(c for c in f1['cases'] if c['replay'] and c['job']['durability_tier'] == tier)
    commit = one(f1['points'], operation='commit', tier=tier)
    get = one(f1['points'], operation='get', tier=tier)
    for ax, v in zip(axes, [case['profile']['checkpoints_per_second'], commit['p50'], get['p50']]):
        ax.bar(j, v, color=COLORS[j], width=.6)
        ax.text(j, v*1.025, f'{v:.1f}', ha='center', fontsize=9)
for ax, title, unit, better in zip(
        axes, ['Sui trace rate', 'Write batch median', 'Read median'],
        ['Trace repetitions/s', 'Time (µs)', 'Time (µs)'],
        ['higher is better', 'lower is better', 'lower is better']):
    ax.set_xticks([0, 1], ['Native\n(RAM ack)', 'Synchronous\n(disk ack)'], rotation=15)
    ax.set_title(f'{title}\n({better})')
    tidy(ax, unit)
    ax.set_ylim(top=ax.get_ylim()[1]*1.1)
save(fig, 'replay', ['f1-evidence.json: cases.profile.checkpoints_per_second; commit/get points, tiers separate'])


(OUT_DATA / 'figure-manifest.json').write_text(json.dumps(manifest, indent=2) + '\n')
print('Wrote three write-engine figures, the native-reference selections and source manifest.')
