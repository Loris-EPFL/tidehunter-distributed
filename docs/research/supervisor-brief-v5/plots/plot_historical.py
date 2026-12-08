"""Historical all-store curves for brief v4, round 4.

Four TideHunter series, each one campaign and one durability tier:
  local page_cache, local value_wal_group_barrier,
  distributed Native (page-cache ack), distributed Synchronous (disk ack).
All are 2026-11-30 cells; 8 KiB is the mean of three runs, other sizes one run.
Competing stores are the unchanged 2026-11-07 survey points.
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
OLD = json.loads((DATA / 'historical-all-stores-evidence-v3.json').read_text())
NEW = json.loads((DATA / 'new-campaign-cells.json').read_text())
TICKS = [64, 128, 256, 512, 1024, 2048, 4096, 8192, 16384, 32768, 65536]
SIZES = [64, 256, 1024, 8192, 65536]
COMPETITORS = [
    ('kvrocks', 'Kvrocks', '#508d55'),
    ('valkey_rdma', 'Valkey RDMA', '#c44e52'),
    ('valkey_tcp', 'Valkey TCP', '#8172b2'),
    ('garnet', 'Garnet', '#8c564b'),
    ('cassandra', 'Cassandra', '#e377c2'),
    ('tikv', 'TiKV', '#7f7f7f'),
    ('foundationdb', 'FoundationDB', '#bcbd22'),
]
TIDE_SERIES = [
    ('local_page_cache', 'Single host, page cache',
     'native-twin', 'page_cache', '#1f77b4', '-', 'o'),
    ('local_group_barrier', 'Single host, group barrier',
     'native-twin', 'group_barrier', '#17becf', '--', 's'),
    ('distributed_native', 'Distributed, Native (page-cache ack)',
     'five-owner', 'native', '#ff7f0e', '-', '^'),
    ('distributed_synchronous', 'Distributed, Synchronous (disk ack)',
     'five-owner', 'synchronous', '#000000', '--', 'D'),
]
COMPETITOR_CONTRACTS = {
    'kvrocks': 'RocksDB WAL, write_options.sync=yes',
    'valkey_rdma': 'appendfsync=always',
    'valkey_tcp': 'appendfsync=always',
    'garnet': 'AOF commit-wait',
    'cassandra': 'Quorum, durable_writes=true; commitlog fsync not recorded',
    'tikv': 'server-defined acknowledgement; device fsync not recorded',
    'foundationdb': 'transaction commit; device fsync not recorded',
}
evidence = {
    'new_campaigns': NEW['campaigns'],
    'old_source': 'data/historical-all-stores-evidence-v3.json',
    'old_source_sha256': hashlib.sha256(
        (DATA / 'historical-all-stores-evidence-v3.json').read_bytes()).hexdigest(),
    'new_source_sha256': hashlib.sha256(
        (DATA / 'new-campaign-cells.json').read_bytes()).hexdigest(),
    'aggregation': 'Mean of per-run rates and per-run p50 values; no pooled quantiles.',
    'tidehunter_series': [{k: s for k, s in zip(
        ('key', 'label', 'campaign', 'tier', 'color', 'linestyle', 'marker'), row)}
        for row in TIDE_SERIES],
    'competitor_contracts': COMPETITOR_CONTRACTS,
    'points': [], 'missing_new_cells': [], 'removed_incomplete_series': [],
}
plt.rcParams.update({'font.size': 8, 'pdf.fonttype': 42,
                     'axes.spines.top': False, 'axes.spines.right': False})


def cells(campaign, tier, profile, size):
    hits = [c for c in NEW['cells'] if c['campaign'] == campaign and c['tier'] == tier
            and c['profile'] == profile and c['size'] == size and c['concurrency'] == 16
            and c['cohort'] == 'primary_rf1' and c['coordinator_cache_bytes'] == 0]
    assert hits, (campaign, tier, profile, size)
    hits.sort(key=lambda c: c['repeat'])
    assert [c['repeat'] for c in hits] == list(range(len(hits))), (campaign, tier, profile, size)
    return hits


for p in OLD['points']:
    if p['job']['backend'] in ('native', 'tidehunter_nvme_rdma'):
        continue
    evidence['points'].append({'backend': p['job']['backend'], 'operation': p['operation'],
                               'size': p['size'], 'rate': p['rate'], 'p50': p['p50'],
                               'new': False, 'runs': 1, 'tier': None,
                               'case_ids': [p['case_id']]})
for key, label, campaign, tier, color, linestyle, marker in TIDE_SERIES:
    for operation, profile in [('put', 'write-concurrent'), ('read', 'read-concurrent')]:
        for size in SIZES:
            cc = cells(campaign, tier, profile, size)
            evidence['points'].append({
                'backend': key, 'operation': operation, 'size': size,
                'rate': fmean(c['rate'] for c in cc),
                'p50': fmean(c['p50_us'] for c in cc),
                'new': True, 'runs': len(cc), 'tier': tier,
                'case_ids': [c['case_id'] for c in cc]})

fig, axs = plt.subplots(2, 2, figsize=(7.2, 5.0), layout='constrained')
for row, op in enumerate(['put', 'read']):
    for backend, label, color in COMPETITORS:
        ps = sorted([p for p in evidence['points']
                     if p['backend'] == backend and p['operation'] == op],
                    key=lambda p: p['size'])
        assert [p['size'] for p in ps] == SIZES
        for col, (metric, scale) in enumerate([('rate', 1000), ('p50', 1)]):
            axs[row, col].plot([p['size'] for p in ps], [p[metric] / scale for p in ps],
                               marker='o', markersize=2.2, linewidth=.85,
                               color=color, label=label)
    for key, label, campaign, tier, color, linestyle, marker in TIDE_SERIES:
        ps = sorted([p for p in evidence['points']
                     if p['backend'] == key and p['operation'] == op],
                    key=lambda p: p['size'])
        assert [p['size'] for p in ps] == SIZES
        for col, (metric, scale) in enumerate([('rate', 1000), ('p50', 1)]):
            axs[row, col].plot([p['size'] for p in ps], [p[metric] / scale for p in ps],
                               marker=marker, markersize=3.2, linewidth=1.6,
                               linestyle=linestyle, color=color, label=label)
    for col in range(2):
        axs[row, col].set_yscale('log'); axs[row, col].grid(alpha=.2)
        axs[row, col].set_ylabel('k calls/s total, log' if col == 0
                                 else 'Median time (µs), log')
        better = 'higher is better' if col == 0 else 'lower is better'
        axs[row, col].set_title(
            ('One value per write' if op == 'put' else 'One value per read')
            + f'\n({better})')
        axs[row, col].set_xscale('log', base=2)
        axs[row, col].set_xticks(
            TICKS, [f'{v} B' if v < 1024 else f'{v // 1024} KiB' for v in TICKS],
            fontsize=6.3, rotation=90, ha='center')
handles, labels = [], []
for ax in axs.flat:
    hs, ls = ax.get_legend_handles_labels()
    for h, l in zip(hs, ls):
        if l not in labels:
            handles.append(h); labels.append(l)
by_label = dict(zip(labels, handles))
order = [row[1] for row in TIDE_SERIES] + [row[1] for row in COMPETITORS]
fig.legend([by_label[l] for l in order], order, loc='outside lower center',
           ncol=4, fontsize=6.2)
fig.savefig(FIG / 'historical-all-stores.pdf', bbox_inches='tight')
fig.savefig(FIG / 'historical-all-stores.png', bbox_inches='tight', dpi=150)
(DATA / 'historical-all-stores-evidence.json').write_text(json.dumps(evidence, indent=2) + '\n')
print(f"Historical curves: {sum(p['new'] for p in evidence['points'])} TideHunter points "
      f"in four series, {sum(not p['new'] for p in evidence['points'])} competing points.")
