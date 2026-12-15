#!/usr/bin/env python3
"""Redrawn 10 November cross-store figures with current page-cache cells.

The external-store series are carried from the 10 November full-matrix campaign.
The Tidehunter and native series are current-campaign page-cache cells where a
matched measurement exists; unmatched panels say so in the LaTeX caption.
"""
import csv
import hashlib
import json
from pathlib import Path

import matplotlib
matplotlib.use('Agg')
import matplotlib.pyplot as plt
import numpy as np
from matplotlib.colors import LinearSegmentedColormap, LogNorm
from matplotlib.lines import Line2D
from matplotlib.text import Text
from matplotlib.ticker import FixedLocator, FuncFormatter, NullLocator, ScalarFormatter

HERE = Path(__file__).resolve().parent
DATA = HERE / 'data'
FIGURES = HERE / 'figures'
FIGURES.mkdir(exist_ok=True)
MANIFEST = json.loads((HERE / 'evidence.json').read_text())
SIZES = [64, 256, 1024, 8192, 65536]
TICKS = ['64', '256', '1K', '8K', '64K']

plt.rcParams.update({
    'font.size': 8.5, 'axes.titlesize': 9.2, 'axes.labelsize': 8.4,
    'legend.fontsize': 7.4, 'xtick.labelsize': 7.5, 'ytick.labelsize': 7.5,
    'pdf.fonttype': 42, 'axes.grid': True, 'grid.alpha': .2,
    'axes.axisbelow': True, 'axes.spines.top': False, 'axes.spines.right': False,
    'savefig.pad_inches': 0.02,
})

EXT = {
    'valkey_rdma': ('Valkey RDMA (AOF always)', '#1b7837', 'o', '-'),
    'valkey_tcp': ('Valkey TCP (AOF always)', '#66bd63', 's', '--'),
    'garnet': ('Garnet (AOF commit wait)', '#d95f02', 'P', '-.'),
    'kvrocks': ('Kvrocks (RocksDB WAL sync)', '#7570b3', 'X', ':'),
    'cassandra': ('Cassandra (quorum; fsync unverified)', '#e7298a', 'h', '-'),
    'tikv': ('TiKV (commit; fsync unverified)', '#a6761d', 'v', '--'),
    'foundationdb': ('FoundationDB (commit; fsync unverified)', '#555555', '*', '-.'),
}
CUR_COLORS = {
    'dist_int': '#1f5fa9', 'dist_poll': '#4d94d1', 'native': '#111111',
    'dist1': '#1f5fa9', 'dist5': '#7b1fa2',
}
CUR_MARKERS = {'dist_int': 'D', 'dist_poll': 'd', 'native': 'o', 'dist1': 'D', 'dist5': 's'}
CUR_LABELS = {
    'dist_int': 'Dist. Tidehunter int. (page-cache, RF1)',
    'dist_poll': 'Dist. Tidehunter polled (page-cache, RF1)',
    'native': 'Native Tidehunter (page-cache, RF1)',
    'dist1': 'Dist. Tidehunter 1 owner (page-cache, RF1)',
    'dist5': 'Dist. Tidehunter 5 owners (page-cache, RF1)',
}


def rows(name):
    with (DATA / name).open(newline='') as handle:
        return list(csv.DictReader(handle))


def f(r, k):
    return float(r[k])


def sha(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()


def save(fig, name, plotted):
    path = FIGURES / name
    fig.savefig(path, bbox_inches='tight')
    visible = [t for t in fig.findobj(Text) if t.get_visible() and t.get_text().strip()]
    min_pt = min(t.get_fontsize() for t in visible)
    width_in = fig.get_tightbbox(fig.canvas.get_renderer()).width
    assert min_pt >= 7.0, (name, min_pt)
    assert width_in <= 7.3, (name, width_in)
    MANIFEST['figures'][name] = {
        'min_font_pt': round(min_pt, 2), 'width_in': round(width_in, 3),
        'plotted': plotted, 'sha256': sha(path)}
    plt.close(fig)


def yfmt(value, _pos=None):
    if value >= 1e6:
        return '%.3gM' % (value / 1e6)
    if value >= 1e3:
        return '%.3gk' % (value / 1e3)
    return '%.3g' % value


EXT_ROWS = rows('cross_ext.csv')
CUR_ROWS = rows('cross_current.csv')
SCORE = rows('cross_score.csv')
X1 = rows('cross-1kib.csv')
DIAG = {(r['cell'], r['mode']): r for r in rows('cross-diag1.csv')}
NAT = {r['cell']: r for r in rows('cross-native.csv')}

# ------------------------------------------------------------ cross-store curves
CURVE_SPECS = [
    ('read-c16', 'Concurrent single-value reads, C16', 'inflight'),
    ('write-c16', 'Concurrent writes, C16', 'rate'),
    ('read32-c16', 'Concurrent 32-key reads, C16', 'inflight'),
    ('point-read-c1', 'Point reads, C1 (mixed stream)', 'rate'),
    ('point-put-c1', 'Point puts, C1 (mixed stream)', 'rate'),
]


def curve_figure(figure, heading, fourth):
    fig, axes = plt.subplots(2, 2, figsize=(6.95, 6.05), layout='constrained')
    axs = list(axes.flat)
    panels = [
        ('p50_us', '(a) API p50', 'Latency ($\\mu$s, log)'),
        ('p99_us', '(b) API p99', 'Latency ($\\mu$s, log)'),
        ('response_p99_us', '(c) Response p99', 'Latency ($\\mu$s, log)'),
    ]
    if fourth == 'inflight':
        panels.append(('mean_inflight_calls', '(d) Mean in-flight API calls', 'Calls'))
    else:
        panels.append(('calls_per_second', '(d) Successful calls/s (finite case)', 'Calls/s'))
    handles, labels = {}, {}
    for ext in EXT_ROWS:
        if ext['figure'] != figure:
            continue
        store = ext['store']
        label, color, marker, ls = EXT[store]
        rows_ = sorted([r for r in EXT_ROWS if r['figure'] == figure and r['store'] == store],
                       key=lambda r: int(r['value_bytes']))
        xs = [int(r['value_bytes']) for r in rows_]
        for ax, (metric, title, ylabel) in zip(axs, panels):
            ys = [f(r, metric) for r in rows_]
            line, = ax.plot(xs, ys, color=color, marker=marker, markersize=3.2,
                            linewidth=1.0, linestyle=ls, label=label,
                            markeredgewidth=.5)
            handles.setdefault(store, line)
            labels.setdefault(store, label)
    for arm in sorted({r['arm'] for r in CUR_ROWS if r['figure'] == figure}):
        rows_ = sorted([r for r in CUR_ROWS if r['figure'] == figure and r['arm'] == arm],
                       key=lambda r: int(r['value_bytes']))
        xs = [int(r['value_bytes']) for r in rows_]
        color = CUR_COLORS[arm]
        marker = CUR_MARKERS[arm]
        label = CUR_LABELS[arm]
        for ax, (metric, title, ylabel) in zip(axs, panels):
            ys = [f(r, metric) for r in rows_ if r.get(metric, '') != '']
            xsel = [x for r, x in zip(rows_, xs) if r.get(metric, '') != '']
            if not ys:
                continue
            style = '-' if len(xsel) > 1 else ''
            line, = ax.plot(xsel, ys, color=color, marker=marker, markersize=5.0,
                            linewidth=1.5 if len(xsel) > 1 else 0, linestyle=style,
                            label=label, markeredgewidth=.7,
                            markeredgecolor='white' if arm in ('dist_int', 'dist_poll') else color)
            handles.setdefault(arm, line)
            labels.setdefault(arm, label)
    for ax, (metric, title, ylabel) in zip(axs, panels):
        ax.set_title(title, loc='left', fontsize=9.0)
        ax.set_yscale('log')
        if metric == 'mean_inflight_calls':
            ax.set_ylim(.2, 20)
            ax.axhline(16, color='#999999', linewidth=.6)
            ax.yaxis.set_major_locator(FixedLocator([.5, 1, 2, 5, 10, 16]))
            ax.yaxis.set_minor_locator(NullLocator())
        else:
            lower, upper = ax.get_ylim()
            ax.yaxis.set_major_locator(FixedLocator(
                [t for t in _logticks(lower, upper)]))
            ax.yaxis.set_minor_locator(NullLocator())
        ax.yaxis.set_major_formatter(FuncFormatter(yfmt))
        ax.set_xscale('log', base=2)
        ax.set_xticks(SIZES)
        ax.set_xticklabels(TICKS)
        ax.xaxis.set_minor_locator(NullLocator())
        ax.set_xlabel('Value size (bytes)')
        ax.set_ylabel(ylabel)
    present = list(handles)
    order = list(EXT) + [k for k in ('dist_int', 'dist_poll', 'dist1', 'dist5', 'native') if k in handles]
    present = [k for k in order if k in handles]
    assert sum(1 for k in EXT if k in handles) == 7, (figure, sorted(handles))
    for ax in axs:
        assert len(ax.lines) >= 7, (figure, len(ax.lines))
    fig.legend([handles[k] for k in present], [labels[k] for k in present],
               loc='outside lower center', ncol=2, frameon=False,
               fontsize=7.3, columnspacing=1.0, handlelength=2.2)
    fig.suptitle(heading, fontsize=10.5)
    save(fig, 'curves-%s.pdf' % figure, {
        'data/cross_ext.csv': sha(DATA / 'cross_ext.csv'),
        'data/cross_current.csv': sha(DATA / 'cross_current.csv')})


def _logticks(lo, hi):
    vals = []
    for power in range(-2, 10):
        for mult in (1, 2, 5):
            v = mult * (10.0 ** power)
            if lo <= v <= hi and (not vals or v / vals[-1] > 1.01):
                vals.append(v)
    if len(vals) < 3:
        import numpy as np
        vals = list(np.geomspace(lo, hi, 4))
    return vals


for spec in CURVE_SPECS:
    curve_figure(*spec)

# ----------------------------------------------------------------- scoreboard
WORKLOADS = ['read c1', 'put c1', 'read c16', 'put c16', 'get_many32 c16']
WL_LABELS = ['read c1 (5o)', 'put c1 (5o)', 'read c16 (1o)', 'put c16 (1o)',
             'get_many32 c16 (1o)']
STORES = ['valkey_rdma', 'valkey_tcp']
STORE_LABELS = {'valkey_rdma': 'Valkey RDMA (AOF always)',
                'valkey_tcp': 'Valkey TCP (AOF always)'}
score_map = {(r['workload'], r['store']): r for r in SCORE}
fig, axes = plt.subplots(2, 2, figsize=(6.95, 4.15), layout='constrained')
norm = LogNorm(vmin=0.25, vmax=4)
cmap = LinearSegmentedColormap.from_list('bw', ['#1f5fa9', '#f7f7f7', '#c0392b'])
for r_i, (metric, mtitle) in enumerate((('ratio_p50', 'p50'), ('ratio_p99', 'p99'))):
    for c_i, store in enumerate(STORES):
        ax = axes[r_i, c_i]
        grid = np.array([[float(score_map[(wl, store)][metric]) for wl in WORKLOADS]])
        im = ax.imshow(grid, cmap=cmap, norm=norm, aspect='auto')
        for j, wl in enumerate(WORKLOADS):
            v = grid[0, j]
            ax.text(j, 0, ('%.2f' % v if v < 9.995 else '%.0f' % v),
                    ha='center', va='center', fontsize=7.4,
                    color='white' if (v > 2.8 or v < .36) else 'black')
        ax.set_xticks(range(len(WORKLOADS)))
        ax.set_xticklabels(WL_LABELS, rotation=35, ha='right', fontsize=7.2)
        ax.set_yticks([0])
        ax.set_yticklabels([mtitle], fontsize=8.0)
        ax.set_title('%s: Dist. Tidehunter / %s' % (mtitle, STORE_LABELS[store]),
                     fontsize=8.2, loc='left')
        ax.grid(False)
cbar = fig.colorbar(im, ax=axes, ticks=[.25, .5, 1, 2, 4], fraction=.03, pad=.02)
cbar.ax.set_yticklabels(['0.25', '0.5', '1', '2', '4'])
cbar.ax.minorticks_off()
cbar.set_label('ratio (below 1: Tidehunter faster)', fontsize=7.5)
fig.suptitle('Page-cache cells vs historical Valkey AOF-always medians, 1 KiB',
             fontsize=9.5)
save(fig, 'scoreboard.pdf', {
    'data/cross_score.csv': sha(DATA / 'cross_score.csv')})

# -------------------------------------------------------------------- others
PANELS = [('read c16', 'read-concurrent', 'read'),
          ('put c16', 'write-concurrent', 'put'),
          ('get_many32 c16', 'read-many32', 'get_many')]
fig, axes = plt.subplots(1, 3, figsize=(6.95, 4.05), layout='constrained')
for ax, (title, profile, op) in zip(axes, PANELS):
    entries = []
    for store in EXT:
        r = next(x for x in X1 if x['store'] == store and x['profile'] == op)
        label, color, marker, ls = EXT[store]
        short = (label.split(' (')[0] + '\n(' + label.split(' (')[1]).replace('RocksDB ', '').replace('; fsync unverified', '*').replace('unverified', '*')
        entries.append((short, float(r['p50_us']), float(r['p99_us']), color, False))
    cell = {'read': 'read_c16', 'put': 'put_c16', 'get_many': 'get_many_c16'}[op]
    for mode, arm, lab in (('interrupt', 'dist_int', 'Dist. TH int.\n(page-cache)'),
                           ('polled', 'dist_poll', 'Dist. TH polled\n(page-cache)')):
        r = DIAG[(cell, mode)]
        entries.append((lab, float(r['p50_us']), float(r['p99_us']),
                        CUR_COLORS[arm], False))
    r = NAT[cell]
    entries.append(('Native TH\n(page-cache)', float(r['native_p50']),
                    float(r['native_p99']), CUR_COLORS['native'], False))
    assert len(entries) == 10, (title, len(entries))
    entries.sort(key=lambda e: e[1])
    for y, (lab, p50, p99, color, hollow) in enumerate(entries):
        ax.plot([p50, p99], [y, y], color=color, lw=.8, alpha=.55)
        ax.plot(p50, y, 'o', color=color, mfc='white' if hollow else color, ms=4.0)
        ax.plot(p99, y, 'x', color=color, ms=4.2)
    ax.set_yticks(range(len(entries)))
    ax.set_yticklabels([e[0] for e in entries], fontsize=7.4)
    ax.invert_yaxis()
    ax.set_xscale('log')
    ax.xaxis.set_major_locator(FixedLocator([2, 10, 100, 1000, 10000, 100000]))
    ax.xaxis.set_major_formatter(FuncFormatter(
        lambda v, _: ('%g' % v if v < 1000 else '%gk' % (v / 1000))))
    ax.xaxis.set_minor_locator(NullLocator())
    ax.set_title('1 KiB ' + title, loc='left', fontsize=9.0)
    ax.set_xlabel('API $\\mu$s: $\\bullet$ p50, $\\times$ p99')
    ax.grid(axis='x', alpha=.2)
save(fig, 'others.pdf', {
    'data/cross-1kib.csv': sha(DATA / 'cross-1kib.csv'),
    'data/cross-diag1.csv': sha(DATA / 'cross-diag1.csv'),
    'data/cross-native.csv': sha(DATA / 'cross-native.csv')})


# ---------------------------------------------------------------- coherence
COH = rows('cross_coherence.csv')
FAMILIES = ['read c16', 'put c16', 'get_many32 c16', 'c1 mixed read', 'c1 mixed put']
fig, ax = plt.subplots(figsize=(6.9, 3.25), layout='constrained')
rng = __import__('random').Random(7)
for i, fam in enumerate(FAMILIES):
    for r in [x for x in COH if x['family'] == fam]:
        x = i + rng.uniform(-.16, .16)
        ratio = float(r['ratio_p50'])
        ax.plot(x, ratio, marker='s', ms=4.0, color='#1b7837', ls='')
ax.axhline(1, color='black', lw=.7)
ax.set_yscale('log')
ax.set_xticks(range(len(FAMILIES)))
ax.set_xticklabels(['read c16', 'put c16', 'get_many32 c16', 'c1 mixed\nread',
                    'c1 mixed\nput'], fontsize=7.5)
ax.set_ylim(.25, 3.0)
ax.set_yticks([.3, .5, .7, 1, 1.5, 2])
ax.set_yticklabels(['0.3', '0.5', '0.7', '1', '1.5', '2'])
ax.set_ylabel('Valkey RDMA / TCP API p50 (below 1: RDMA faster)')
ax.set_title('External RDMA/TCP coherence; current Tidehunter has no matched TCP arm',
             fontsize=9.0, loc='left')
ax.grid(axis='y', alpha=.2)
save(fig, 'coherence.pdf', {'data/cross_coherence.csv': sha(DATA / 'cross_coherence.csv')})

(HERE / 'evidence.json').write_text(json.dumps(MANIFEST, indent=2) + '\n')
print('\n'.join('%s: min font %.1f pt, width %.2f in' %
                (k, v['min_font_pt'], v['width_in'])
                for k, v in MANIFEST['figures'].items() if k in {
                    'curves-read-c16.pdf', 'curves-write-c16.pdf',
                    'curves-read32-c16.pdf', 'curves-point-read-c1.pdf',
                    'curves-point-put-c1.pdf', 'scoreboard.pdf', 'others.pdf', 'coherence.pdf'}))
