#!/usr/bin/env python3
"""Generate the vector figures and their evidence manifest."""
import csv
import hashlib
import json
from pathlib import Path

import matplotlib
matplotlib.use('Agg')
import matplotlib.pyplot as plt
from matplotlib.text import Text
from matplotlib.ticker import FixedLocator, FuncFormatter, LogLocator, NullLocator, ScalarFormatter

HERE = Path(__file__).resolve().parent
DATA = HERE / 'data'
EVIDENCE = HERE / 'evidence'
FIGURES = HERE / 'figures'
FIGURES.mkdir(exist_ok=True)

FONT_PT = 8.5
plt.rcParams.update({
    'font.size': FONT_PT, 'axes.titlesize': 9.5, 'axes.labelsize': FONT_PT,
    'legend.fontsize': 7.5, 'xtick.labelsize': 7.5, 'ytick.labelsize': 7.5,
    'pdf.fonttype': 42, 'axes.grid': True, 'grid.alpha': .2,
    'axes.axisbelow': True, 'axes.spines.top': False, 'axes.spines.right': False,
    'savefig.pad_inches': 0.02,
})
NATIVE = '#2b2b2b'
DIST = {1: '#1f5fa9', 2: '#4d94d1', 5: '#9cc7e8'}
D48 = '#7b1fa2'
MANIFEST = {'figures': {}}


def rows(name):
    with (DATA / name).open(newline='') as handle:
        return list(csv.DictReader(handle))


def hash_file(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()


def save(fig, name, plotted):
    path = FIGURES / name
    fig.savefig(path, bbox_inches='tight')
    visible = [t for t in fig.findobj(Text) if t.get_visible() and t.get_text().strip()]
    min_pt = min(t.get_fontsize() for t in visible)
    width_in = fig.get_tightbbox(fig.canvas.get_renderer()).width
    assert min_pt >= 7, (name, min_pt)
    assert width_in <= 7.6, (name, width_in)
    MANIFEST['figures'][name] = {'min_font_pt': round(min_pt, 2),
                                 'width_in': round(width_in, 3),
                                 'plotted': plotted,
                                 'sha256': hash_file(path)}
    plt.close(fig)


def f(row, key):
    return float(row[key])


def find1(table, **where):
    got = [r for r in table if all(str(r[k]) == str(v) for k, v in where.items())]
    assert len(got) == 1, (where, len(got))
    return got[0]


def yfmt(value, _pos=None):
    if value >= 1e6:
        return '%gM' % (value / 1e6)
    if value >= 1e3:
        return '%gk' % (value / 1e3)
    return '%g' % value


# ===================================================================== service
lat = rows('q1-latency.csv')
gap = rows('gap-decomposition.csv')
floors = rows('gcp-floors.csv')
trace = rows('gcp-trace.csv')
fig, axes = plt.subplots(2, 2, figsize=(7.15, 5.8), layout='constrained')
ax = axes[0, 0]
sizes = [64, 512, 1024, 8192]
labels = ['64 B', '512 B', '1 KiB', '8 KiB']
for owners, col_p50, col_p99, color, label in (
        (0, 'nat_o1_p50', 'nat_o1_p99', NATIVE, 'native'),
        (1, 'dist_o1_p50', 'dist_o1_p99', DIST[1], 'dist. 1 owner'),
        (5, 'dist_o5_p50', 'dist_o5_p99', DIST[5], 'dist. 5 owners')):
    p50 = [f(find1(lat, b=b, workload='read-uniform'), col_p50) for b in sizes]
    p99 = [f(find1(lat, b=b, workload='read-uniform'), col_p99) for b in sizes]
    ax.plot(range(len(sizes)), p50, marker='o', ms=3.4, lw=1.2, color=color, label=label)
    ax.plot(range(len(sizes)), p99, marker='o', ms=2.8, lw=.9, color=color,
            ls='--', mfc='white')
ax.set_yscale('log')
ax.set_xticks(range(len(sizes)))
ax.set_xticklabels(labels)
ax.set_ylim(1.2, 420)
ax.set_ylabel('API latency ($\\mu$s), log')
ax.set_title('(a) Uniform-read service time', fontsize=9)
ax.legend(frameon=False, loc='upper left', fontsize=7.2)

# (b) stacked bar: 64 B read at five owners
ax = axes[0, 1]
row = find1(gap, op='read-uniform', value_b=64, owners=5)
api, cq, engine = f(row, 'api_mean'), f(row, 'cq_us'), f(row, 'engine_us')
ti = [r for r in trace if r['mode'] == 'interrupt'][1:]
host = sum(f(r, 'host_mean') for r in ti) / len(ti)
target = sum(f(r, 'target_mean') for r in ti) / len(ti)
resid = cq - host - target
parts = [('target', target, '#16a085'),
         ('initiator', host, '#4d94d1'),
         ('unattributed', resid, '#9cc7e8'),
         ('engine', engine, '#e08a1e')]
left = 0.0
for label, val, color in parts:
    ax.barh([0], [val], left=left, height=.50, color=color, edgecolor='white', linewidth=.5)
    left += val
ax.axvline(api, color='#333333', lw=1.0, ls='-')
ax.axvline(21.12, color=DIST[1], lw=.9, ls='--')
ax.axvline(1.73, color=NATIVE, lw=.9, ls=':')
ax.text(host / 2, 0, 'initiator %.1f' % host, color='white', ha='center', va='center', fontsize=7.0)
ax.text(target + host + resid / 2, 0, '%.1f' % resid, color='#1a1a1a', ha='center', va='center', fontsize=7.0)
ax.text(api - engine / 2, 0, 'engine %.1f' % engine, color='white', ha='center', va='center', fontsize=7.0)
ax.annotate('target %.1f' % target, xy=(target / 2, .25), xytext=(3.2, .48), fontsize=7.0,
            ha='left', arrowprops=dict(arrowstyle='-', lw=.6, color='#555555'))
ax.text(api + 0.6, 0.43, 'API %.1f $\\mu$s' % api, fontsize=7.2, ha='right', va='center')
ax.text(21.12, -0.36, 'QD1 floor 21.1', fontsize=7.0, ha='right', va='top')
ax.text(1.73, -0.36, 'native 1.73', fontsize=7.0, ha='left', va='top')
ax.set_xlim(0, 37)
ax.set_ylim(-0.65, 0.62)
ax.set_yticks([])
ax.set_xlabel('Time ($\\mu$s)')
ax.set_title('(b) 64 B read decomposition, 5 owners', fontsize=9)

# (c) multi-op decomposition
ax = axes[1, 0]
picks = [('read 64 B, 5o', 'read-uniform', 64, 5),
         ('read 8 KiB, 5o', 'read-uniform', 8192, 5),
         ('put 64 B, 5o', 'put-new', 64, 5),
         ('get_many, 5o', 'get_many-32', 64, 5),
         ('Q6 get, 1o', 'q6-get', 1024, 1)]
ys = list(range(len(picks)))[::-1]
cq, eng, totals = [], [], []
for _, op, val, own in picks:
    r = find1(gap, op=op, value_b=val, owners=own)
    cq.append(f(r, 'cq_us'))
    eng.append(f(r, 'engine_us') if r['engine_us'] else 0.0)
    totals.append(f(r, 'api_mean'))
ax.barh(ys, cq, 0.55, color=DIST[1], label='NVMe-oF completion')
ax.barh(ys, eng, 0.55, left=cq, color='#e08a1e', label='engine residual')
for y, total in zip(ys, totals):
    ax.text(total * 1.10, y, '%.1f' % total, va='center', fontsize=7.0)
ax.set_xscale('log')
ax.set_xlim(12, 1200)
ax.xaxis.set_major_locator(FixedLocator([10, 100, 1000]))
ax.xaxis.set_major_formatter(ScalarFormatter())
ax.xaxis.set_minor_locator(NullLocator())
ax.set_yticks(ys)
ax.set_yticklabels([p[0] for p in picks], fontsize=7.2)
ax.set_xlabel('Mean API time ($\\mu$s), log')
ax.set_title('(c) API time decomposition', fontsize=9)
ax.legend(frameon=False, loc='lower right', fontsize=7.0)

# (d) kernel floors
ax = axes[1, 1]
fr = find1(floors, pattern='read', mode='interrupt', qd=1)
fp = find1(floors, pattern='read', mode='polled', qd=1)
tp = [r for r in trace if r['mode'] == 'polled'][1:]
levels = [
    ('native read', 1.73, NATIVE),
    ('verbs read', 7.27, '#8e44ad'),
    ('target stage', target, '#16a085'),
    ('polled QD1', (f(fp, 'p50_r1') + f(fp, 'p50_r2')) / 2, DIST[5]),
    ('initiator int.', host, '#4d94d1'),
    ('interrupt QD1', f(fr, 'p50_r1'), DIST[1]),
    ('dist. read API', api, '#7b1fa2'),
]
ys = list(range(len(levels)))[::-1]
ax.barh(ys, [v for _, v, _ in levels], color=[c for _, _, c in levels], height=.55)
for y, (label, value, _) in zip(ys, levels):
    ax.text(value * 1.09, y, '%.2f' % value, va='center', fontsize=7.0)
ax.set_xscale('log')
ax.set_xlim(1, 70)
ax.set_yticks(ys)
ax.set_yticklabels([l for l, _, _ in levels], fontsize=7.2)
ax.set_xlabel('Time per read ($\\mu$s), log')
ax.set_title('(d) 64 B read against kernel floors', fontsize=9)
save(fig, 'service.pdf', {
    'data/q1-latency.csv': hash_file(DATA / 'q1-latency.csv'),
    'data/gap-decomposition.csv': hash_file(DATA / 'gap-decomposition.csv'),
    'data/gcp-floors.csv': hash_file(DATA / 'gcp-floors.csv'),
    'data/gcp-trace.csv': hash_file(DATA / 'gcp-trace.csv')})

# ================================================================ concurrency
q2r = rows('gcp-q2-3r.csv')
q2f = rows('q2-read.csv')
q5 = rows('q5.csv')
own = rows('owner-q1.csv')
fig, axes = plt.subplots(2, 2, figsize=(7.15, 5.4), layout='constrained')
ax = axes[0, 0]
bars = [
    ('read 1o', find1(q2r, cell='read 1 KiB, 1 owner', offered=800000)),
    ('read 5o', find1(q2r, cell='read 1 KiB, 5 owners', offered=800000)),
    ('read nat.', find1(q2r, cell='read 1 KiB, native', offered=800000)),
    ('put 5o', find1(q2r, cell='put-new 64 B, 5 owners', offered=800000)),
    ('put nat.', find1(q2r, cell='put-new 64 B, native', offered=800000)),
]
xs = list(range(len(bars)))
vals, err_lo, err_hi = [], [], []
for _, r in bars:
    m, lo, hi = f(r, 'realized_mean'), f(r, 'realized_min'), f(r, 'realized_max')
    vals.append(m); err_lo.append(m - lo); err_hi.append(hi - m)
colors = [DIST[1], DIST[5], NATIVE, DIST[5], NATIVE]
ax.bar(xs, vals, color=colors, width=.62, yerr=[err_lo, err_hi], capsize=2,
       ecolor='#555555', error_kw={'lw': .8})
ax.set_yscale('log')
ax.set_ylim(7e4, 2.2e6)
ax.set_xticks(xs)
ax.set_xticklabels([b[0] for b in bars], fontsize=7.4)
ax.set_ylabel('Calls/s, log')
ax.set_title('(a) 16 in flight, 800k offered/s', fontsize=9)
for x, v in zip(xs, vals):
    ax.text(x, v * 1.18, yfmt(v), ha='center', fontsize=7.0)

ax = axes[0, 1]
for label, key, val, col, color, marker in (
        ('native', 'native_arm', 'o1', 'native_ok', NATIVE, 'o'),
        ('dist. 1 owner', 'dist_window', 'W1', 'dist_ok', DIST[1], 's'),
        ('dist. 5 owners', 'dist_window', 'W3', 'dist_ok', DIST[5], '^')):
    chosen = sorted([r for r in q2f if r[key] == val], key=lambda r: int(r['offered']))
    ax.plot([int(r['offered']) for r in chosen], [f(r, col) for r in chosen],
            marker=marker, ms=3.4, lw=1.2, color=color, label=label)
ax.plot([9e3, 1.1e5], [9e3, 1.1e5], color='#999999', lw=.7, ls=':')
ax.set_xscale('log'); ax.set_yscale('log')
ax.set_ylim(5e3, 2.5e5)
ax.set_xlabel('Offered reads/s')
ax.set_ylabel('Completed reads/s, log')
ax.set_title('(b) One-shard open loop', fontsize=9)
ax.legend(frameon=False, loc='upper left', fontsize=7.2)

ax = axes[1, 0]
for batch, label, ls in ((32, '32', '-'), (256, '256', '--')):
    sel = [r for r in q5 if r['batch'] == str(batch)]
    xs = [int(r['c']) for r in sel]
    ax.plot(xs, [f(r, 'native_batches_s') for r in sel], marker='o', ms=3.2, lw=1.2,
            color=NATIVE, ls=ls, label='native ' + label)
    ax.plot(xs, [f(r, 'w1_batches_s') for r in sel], marker='s', ms=3.2, lw=1.2,
            color=DIST[1], ls=ls, label='dist. ' + label)
ax.set_xscale('log', base=2); ax.set_yscale('log')
ax.set_xticks([1, 4, 8, 16]); ax.set_xticklabels(['1', '4', '8', '16'])
ax.set_ylim(1.1e3, 8e4)
ax.set_xlabel('Callers')
ax.set_ylabel('Batches/s, log')
ax.set_title('(c) Batch throughput, 1 owner', fontsize=9)
ax.legend(frameon=False, ncol=2, fontsize=7.0, loc='upper left')

ax = axes[1, 1]
for work, label, color, marker in (
        ('read-uniform', 'read 1 KiB', DIST[1], 'o'),
        ('get_many-32', 'get_many-32', DIST[5], 's'),
        ('put-new', 'put 1 KiB', NATIVE, '^')):
    r = find1(own, b=1024, workload=work)
    ax.plot([1, 2, 5], [1.0, f(r, 'w2_w1'), f(r, 'w3_w1')],
            marker=marker, ms=3.4, lw=1.2, color=color, label=label)
ax.axhline(1.0, color='#999999', lw=.8, ls=':')
ax.set_xscale('log')
ax.set_xticks([1, 2, 5]); ax.set_xticklabels(['1', '2', '5'])
ax.xaxis.set_major_locator(FixedLocator([1, 2, 5]))
ax.xaxis.set_major_formatter(ScalarFormatter())
ax.xaxis.set_minor_locator(NullLocator())
ax.set_ylim(0.78, 2.35)
ax.set_xlabel('Owners')
ax.set_ylabel('Rate relative to 1 owner')
ax.set_title('(d) Owner scaling, 1 KiB c1', fontsize=9)
ax.legend(frameon=False, loc='upper left', fontsize=7.2)
save(fig, 'concurrency.pdf', {
    'data/gcp-q2-3r.csv': hash_file(DATA / 'gcp-q2-3r.csv'),
    'data/q2-read.csv': hash_file(DATA / 'q2-read.csv'),
    'data/q5.csv': hash_file(DATA / 'q5.csv'),
    'data/owner-q1.csv': hash_file(DATA / 'owner-q1.csv')})

# =================================================================== parallel
l1 = rows('par-load-1k.csv')
l64 = rows('par-load-64k.csv')
foot = rows('par-footprint.csv')[0]
fig = plt.figure(figsize=(7.15, 6.2), layout='constrained')
gs = fig.add_gridspec(3, 2, height_ratios=[1, 1, .70])


def curve(table, names):
    out = []
    for name in names:
        r = find1(table, workload=name)
        out.append((int(r['c']), f(r, 'dist'), f(r, 'nat16'), f(r, 'nat48')))
    return out


panels = [
    (fig.add_subplot(gs[0, 0]), l1, ['read-c1', 'read-c4', 'read-c16', 'read-c64', 'read-c256'],
     '(a) 1 KiB read'),
    (fig.add_subplot(gs[0, 1]), l1, ['write-c1', 'write-c16', 'write-c64'],
     '(b) 1 KiB overwrite'),
    (fig.add_subplot(gs[1, 0]), l64, ['read-c1', 'read-c16', 'read-c64', 'read-c256'],
     '(c) 64 KiB read'),
    (fig.add_subplot(gs[1, 1]), l64, ['write-c1', 'write-c64'],
     '(d) 64 KiB overwrite'),
]
for ax, table, names, title in panels:
    points = curve(table, names)
    ax.plot([p[0] for p in points], [p[1] for p in points], marker='s', ms=3.2,
            lw=1.2, color=DIST[1], label='distributed, 1+5')
    ax.plot([p[0] for p in points], [p[2] for p in points], marker='o', ms=3.2,
            lw=1.2, color=NATIVE, label='native, one -16')
    ax.plot([p[0] for p in points], [p[3] for p in points], marker='^', ms=3.2,
            lw=1.2, color=D48, label='native, one -48')
    ax.set_xscale('log', base=2); ax.set_yscale('log')
    ax.xaxis.set_major_locator(FixedLocator([1, 4, 16, 64, 256]))
    ax.xaxis.set_minor_locator(NullLocator())
    ax.xaxis.set_major_formatter(ScalarFormatter())
    ax.set_xticks([1, 4, 16, 64, 256])
    ax.set_xticklabels(['1', '4', '16', '64', '256'])
    ax.yaxis.set_major_locator(LogLocator(base=10, subs=(1.0,), numticks=10))
    ax.yaxis.set_minor_locator(NullLocator())
    ax.yaxis.set_major_formatter(FuncFormatter(yfmt))
    ax.set_ylabel('ops/s')
    ax.set_xlabel('Callers', labelpad=1)
    ax.set_title(title, fontsize=9)
ax0 = panels[0][0]
handles, legend_labels = ax0.get_legend_handles_labels()
fig.legend(handles, legend_labels, loc='outside upper center', ncol=3,
           frameon=False, fontsize=7.2)

ax = fig.add_subplot(gs[2, :])
vals = [f(foot, 'values_gb'), f(foot, 'owner_total_gb'), f(foot, 'owner_cap_gb')]
names = ['value payload', '4 KiB-padded footprint', 'owner cache cap']
colors = [DIST[1], '#c0392b', '#7f8c8d']
ys = [2, 1, 0]
ax.barh(ys, vals, color=colors, height=.52)
for y, v in zip(ys, vals):
    ax.text(v + 2.5, y, '%.1f GB' % v, va='center', fontsize=7.0)
ax.set_yticks(ys); ax.set_yticklabels(names, fontsize=7.2)
ax.set_xlim(0, 305)
ax.set_xlabel('GiB per owner (1 KiB parallel regime, c64)')
ax.set_title('(e) 1 KiB owner footprint: %.0f%% fits, miss %.2f (device %.2f)' %
             (f(foot, 'fits_pct'), f(foot, 'cap_miss'), f(foot, 'device_miss')), fontsize=8.7)
save(fig, 'parallel.pdf', {
    'data/par-load-1k.csv': hash_file(DATA / 'par-load-1k.csv'),
    'data/par-load-64k.csv': hash_file(DATA / 'par-load-64k.csv'),
    'data/par-footprint.csv': hash_file(DATA / 'par-footprint.csv')})

# =============================================================== cross-store
hist_path = EVIDENCE / 'survey-2026-11-07-historical.json'
hist = json.loads(hist_path.read_text())
xd = {(r['cell'], r['mode']): r for r in rows('cross-diag1.csv')}
xn = {r['cell']: r for r in rows('cross-native.csv')}
comp = ['kvrocks', 'valkey_rdma', 'valkey_tcp', 'garnet', 'cassandra', 'tikv', 'foundationdb']
names = {'kvrocks': 'Kvrocks', 'valkey_rdma': 'Valkey RDMA', 'valkey_tcp': 'Valkey TCP',
         'garnet': 'Garnet', 'cassandra': 'Cassandra', 'tikv': 'TiKV',
         'foundationdb': 'FoundationDB'}
colors = {'kvrocks': '#508d55', 'valkey_rdma': '#c44e52', 'valkey_tcp': '#8172b2',
          'garnet': '#8c564b', 'cassandra': '#e377c2', 'tikv': '#7f7f7f',
          'foundationdb': '#bcbd22'}
ticks = [64, 128, 256, 512, 1024, 2048, 4096, 8192, 16384, 32768, 65536]
fig, axs = plt.subplots(2, 2, figsize=(7.15, 4.9), layout='constrained')
for row_idx, op in enumerate(['put', 'read']):
    for store in comp:
        pts = sorted([p for p in hist['points']
                      if p['job']['backend'] == store and p['operation'] == op],
                     key=lambda p: p['size'])
        if not pts:
            continue
        sizes_ = [p['size'] for p in pts]
        rate = [p['rate'] / 1000 for p in pts]
        t = [p['p50'] for p in pts]
        axs[row_idx, 0].plot(sizes_, rate, marker='o', ms=2.4, lw=.9,
                             color=colors[store], label=names[store])
        axs[row_idx, 1].plot(sizes_, t, marker='o', ms=2.4, lw=.9,
                             color=colors[store])
dread = xd[('read_c16', 'interrupt')]
dput = xd[('put_c16', 'interrupt')]
nread = xn['read_c16']
nput = xn['put_c16']
tide_pts = {
    'put': [(1024, float(dput['calls_per_second']) / 1000, float(dput['p50_us'])),
            (1024, float(nput['native_calls_s']) / 1000, float(nput['native_p50']))],
    'read': [(1024, float(dread['calls_per_second']) / 1000, float(dread['p50_us'])),
             (1024, float(nread['native_calls_s']) / 1000, float(nread['native_p50']))],
}
for row_idx, op in enumerate(['put', 'read']):
    for i, label, color, marker in (
            (0, 'Distributed Tidehunter (1 owner)', '#1f5fa9', 's'),
            (1, 'Native Tidehunter', '#2b2b2b', '^')):
        x, rate, p50 = tide_pts[op][i]
        axs[row_idx, 0].plot([x], [rate], marker=marker, ms=5.0, color=color,
                             label=label, linestyle='none')
        axs[row_idx, 1].plot([x], [p50], marker=marker, ms=5.0, color=color,
                             linestyle='none')
    for col, (metric, ylabel, better) in enumerate([
            ('rate', 'k calls/s per machine, log', 'higher is better'),
            ('p50', 'Median time ($\\mu$s), log', 'lower is better')]):
        ax = axs[row_idx, col]
        ax.set_xscale('log', base=2); ax.set_yscale('log')
        ax.set_xticks(ticks, [f'{v} B' if v < 1024 else f'{v // 1024} KiB' for v in ticks],
                      fontsize=7.0, rotation=90)
        ax.set_ylabel(ylabel)
        ax.set_title(('One value per write' if op == 'put' else 'One value per read') +
                     f' ({better})', fontsize=9)
handles, labels = [], []
for ax in axs.flat:
    hs, ls = ax.get_legend_handles_labels()
    for h, l in zip(hs, ls):
        if l not in labels:
            handles.append(h); labels.append(l)
fig.legend(handles, labels, loc='outside lower center', ncol=3, fontsize=7.0,
           frameon=False)
save(fig, 'cross-store.pdf', {
    'evidence/survey-2026-11-07-historical.json': hash_file(hist_path),
    'data/cross-diag1.csv': hash_file(DATA / 'cross-diag1.csv'),
    'data/cross-native.csv': hash_file(DATA / 'cross-native.csv')})

(HERE / 'evidence.json').write_text(json.dumps(MANIFEST, indent=2) + '\n')
print('\n'.join('%s: min font %.1f pt, width %.2f in' %
                (k, v['min_font_pt'], v['width_in'])
                for k, v in MANIFEST['figures'].items()))
