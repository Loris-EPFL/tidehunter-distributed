#!/usr/bin/env python3
"""Generate the vector figures and their evidence manifest."""
import csv
import hashlib
import json
from pathlib import Path

import matplotlib
matplotlib.use('Agg')
import matplotlib.pyplot as plt
from matplotlib.lines import Line2D
from matplotlib.patches import Patch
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
        return '%.3gM' % (value / 1e6)
    if value >= 1e3:
        return '%.3gk' % (value / 1e3)
    return '%.3g' % value


# ===================================================================== service
lat = rows('q1-latency.csv')
gap = rows('gap-decomposition.csv')
floors = rows('gcp-floors.csv')
trace = rows('gcp-trace.csv')
fig, axes = plt.subplots(2, 2, figsize=(7.15, 5.2), layout='constrained')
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
ax.legend(frameon=False, loc='upper right', fontsize=7.2)

# (b) stacked bar: 1 KiB c1 read p50, interrupt vs polled
ax = axes[0, 1]
pd = rows('gcp-poll-diag1.csv')
poll = find1(pd, cell='read 1 KiB c1')
int_p50, poll_p50 = f(poll, 'int_p50'), f(poll, 'poll_p50')
fr = find1(floors, pattern='read', mode='interrupt', qd=1)
fp = find1(floors, pattern='read', mode='polled', qd=1)
floor_int = f(fr, 'p50_r1')
floor_poll = (f(fp, 'p50_r1') + f(fp, 'p50_r2')) / 2
ti = [r for r in trace if r['mode'] == 'interrupt'][1:]
tp = [r for r in trace if r['mode'] == 'polled'][1:]
target_int = sum(f(r, 'target_mean') for r in ti) / len(ti)
target_poll = sum(f(r, 'target_mean') for r in tp) / len(tp)
for y, label, total, floor, target in (
        (0, 'interrupt', int_p50, floor_int, target_int),
        (1, 'polled', poll_p50, floor_poll, target_poll)):
    initiator = floor - target
    engine = total - floor
    parts = [('target stage', target, '#16a085'),
             ('initiator + fabric', initiator, '#4d94d1'),
             ('engine above floor', engine, '#e08a1e')]
    left = 0.0
    for name, val, color in parts:
        ax.barh([y], [val], left=left, height=.36, color=color,
                edgecolor='white', linewidth=.5)
        left += val
    ax.text(target + initiator / 2, y, 'initiator %.1f' % initiator,
            color='white', ha='center', va='center', fontsize=7.0)
    ax.text(floor + engine / 2, y, 'engine %.1f' % engine,
            color='white', ha='center', va='center', fontsize=7.0)
    ax.text(total + 0.5, y, '%.1f $\\mu$s' % total, va='center', fontsize=7.2)
    ax.plot([0, 0, floor], [y + .30, y + .34, y + .34], color='#555555', lw=.7)
    ax.text(floor / 2, y + .44, 'kernel floor %.1f' % floor,
            ha='center', va='bottom', fontsize=7.0)
for y, target in ((0, target_int), (1, target_poll)):
    ax.annotate('target %.1f' % target, xy=(target / 2, y),
                xytext=(4.4, y + .34), color='#16a085', fontsize=7.0,
                arrowprops=dict(arrowstyle='-', lw=.6, color='#16a085'))
ax.set_xlim(0, 35)
ax.set_ylim(-0.42, 1.62)
ax.set_yticks([0, 1])
ax.set_yticklabels(['interrupt', 'polled'], fontsize=7.4)
ax.set_xlabel('Time ($\\mu$s)')
ax.set_title('(b) 1 KiB c1 read p50 decomposition', fontsize=9)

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
row = find1(gap, op='read-uniform', value_b=64, owners=5)
api = f(row, 'api_mean')
host = sum(f(r, 'host_mean') for r in ti) / len(ti)
target = target_int
levels = [
    ('native read', f(row, 'native_api'), NATIVE),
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
ax.set_title('(d) Kernel floors and the distributed API', fontsize=9)
save(fig, 'service.pdf', {
    'data/q1-latency.csv': hash_file(DATA / 'q1-latency.csv'),
    'data/gap-decomposition.csv': hash_file(DATA / 'gap-decomposition.csv'),
    'data/gcp-floors.csv': hash_file(DATA / 'gcp-floors.csv'),
    'data/gcp-trace.csv': hash_file(DATA / 'gcp-trace.csv'),
    'data/gcp-poll-diag1.csv': hash_file(DATA / 'gcp-poll-diag1.csv')})

# ================================================================ concurrency
pw = rows('packed-wide-pairs.csv')
q2r = rows('gcp-q2-3r.csv')
q2f = rows('q2-read.csv')
SIZE_COLORS = {1024: '#1f5fa9', 4096: '#2a9d8f', 16384: '#c44e7a'}
SIZE_LABELS = {1024: '1 KiB', 4096: '4 KiB', 16384: '16 KiB'}
fig, axes = plt.subplots(2, 2, figsize=(7.15, 4.7), layout='constrained')

ax = axes[0, 0]
for size in (1024, 4096, 16384):
    sel = sorted([r for r in pw if int(r['value_size']) == size and r['workload'].startswith('read-')],
                 key=lambda r: int(r['callers']))
    xs = [int(r['callers']) for r in sel]
    color = SIZE_COLORS[size]
    ax.plot(xs, [f(r, 'dist_ops_per_second') for r in sel], marker='o', ms=3.2,
            lw=1.2, color=color, label=SIZE_LABELS[size])
    ax.plot(xs, [f(r, 'nat_ops_per_second') for r in sel], marker='o', ms=2.9,
            lw=1.0, ls='--', color=color, mfc='white')
ax.set_xscale('log', base=2); ax.set_yscale('log')
ax.set_xticks([1, 4, 8, 16]); ax.set_xticklabels(['1', '4', '8', '16'])
ax.xaxis.set_minor_locator(NullLocator()); ax.xaxis.set_major_formatter(ScalarFormatter())
ax.set_ylim(1.1e4, 5e5)
ax.set_yticks([2e4, 5e4, 1e5, 2e5, 5e5])
ax.yaxis.set_major_locator(FixedLocator([2e4, 5e4, 1e5, 2e5, 5e5]))
ax.yaxis.set_minor_locator(NullLocator())
ax.yaxis.set_major_formatter(FuncFormatter(yfmt))
ax.set_xlabel('Callers'); ax.set_ylabel('ops/s, log')
ax.set_title('(a) Packed round reads', fontsize=9)
ax.legend(frameon=False, loc='upper left', ncol=1, fontsize=7.0)
ax.text(0.98, 0.05, 'solid: fleet, dashed: native', transform=ax.transAxes,
        ha='right', fontsize=7.0, color='#555555')

ax = axes[0, 1]
for arm, col, color, label in (('dist_ops_per_second', 'dist_p50_us', DIST[1], 'fleet p50'),
                               ('dist_ops_per_second', 'dist_p99_us', '#c44e7a', 'fleet p99'),
                               ('nat_ops_per_second', 'nat_p50_us', NATIVE, 'native p50'),
                               ('nat_ops_per_second', 'nat_p99_us', '#888888', 'native p99')):
    sel = sorted([r for r in pw if int(r['value_size']) == 1024 and r['workload'].startswith('read-')],
                 key=lambda r: int(r['callers']))
    xs = [int(r['callers']) for r in sel]
    ls = '-' if 'p50' in label else '--'
    ax.plot(xs, [f(r, col) for r in sel], marker='o', ms=3.0, lw=1.1,
            ls=ls, color=color, label=label)
ax.set_xscale('log', base=2); ax.set_yscale('log')
ax.set_xticks([1, 4, 8, 16]); ax.set_xticklabels(['1', '4', '8', '16'])
ax.xaxis.set_minor_locator(NullLocator()); ax.xaxis.set_major_formatter(ScalarFormatter())
ax.set_ylim(25, 320)
ax.set_yticks([30, 50, 100, 200, 300])
ax.yaxis.set_major_locator(FixedLocator([30, 50, 100, 200, 300]))
ax.yaxis.set_minor_locator(NullLocator())
ax.yaxis.set_major_formatter(FuncFormatter(yfmt))
ax.set_xlabel('Callers'); ax.set_ylabel('API latency ($\\mu$s), log')
ax.set_title('(b) 1 KiB read latency', fontsize=9)
ax.legend(frameon=False, loc='upper left', ncol=2, fontsize=7.0)

ax = axes[1, 0]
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
ax.set_title('(c) Fair: 16 in flight, 800k offered/s', fontsize=9)
for x, v in zip(xs, vals):
    ax.text(x, v * 1.18, yfmt(v), ha='center', fontsize=7.0)

ax = axes[1, 1]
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
ax.set_title('(d) Fair: one-shard open loop', fontsize=9)
ax.legend(frameon=False, loc='upper left', fontsize=7.2)
save(fig, 'concurrency.pdf', {
    'data/packed-wide-pairs.csv': hash_file(DATA / 'packed-wide-pairs.csv'),
    'data/gcp-q2-3r.csv': hash_file(DATA / 'gcp-q2-3r.csv'),
    'data/q2-read.csv': hash_file(DATA / 'q2-read.csv')})

# =================================================================== parallel
l1 = rows('par-load-1k.csv')
fig, axes = plt.subplots(2, 2, figsize=(7.15, 4.7), layout='constrained')

ax = axes[0, 0]
sel = sorted([r for r in pw if int(r['value_size']) == 1024 and r['workload'].startswith('read-')],
             key=lambda r: int(r['callers']))
xs = [int(r['callers']) for r in sel]
ax.plot(xs, [f(r, 'dist_ops_per_second') for r in sel], marker='s', ms=3.4, lw=1.2,
        color=DIST[1], label='packed fleet (1+5)')
ax.plot(xs, [f(r, 'nat_ops_per_second') for r in sel], marker='o', ms=3.4, lw=1.2,
        color=NATIVE, label='native -16')
ax.plot([1, 4, 16], [f(find1(l1, workload='read-c1'), 'nat48'),
                     f(find1(l1, workload='read-c4'), 'nat48'),
                     f(find1(l1, workload='read-c16'), 'nat48')],
        marker='^', ms=4.2, lw=1.0, ls='-', color=D48,
        label='native -48 (350 GiB cache)')
ax.set_xscale('log', base=2); ax.set_yscale('log')
ax.set_xlim(0.8, 20); ax.set_ylim(1.2e4, 1.8e6)
ax.set_xticks([1, 4, 16]); ax.set_xticklabels(['1', '4', '16'])
ax.xaxis.set_minor_locator(NullLocator()); ax.xaxis.set_major_formatter(ScalarFormatter())
ax.set_yticks([2e4, 5e4, 1e5, 2e5, 5e5, 1e6])
ax.yaxis.set_major_locator(FixedLocator([2e4, 5e4, 1e5, 2e5, 5e5, 1e6]))
ax.yaxis.set_minor_locator(NullLocator())
ax.yaxis.set_major_formatter(FuncFormatter(yfmt))
ax.set_xlabel('Callers'); ax.set_ylabel('Reads/s, log')
ax.set_title('(a) 1 KiB reads across hosts', fontsize=9)
ax.legend(frameon=False, loc='upper left', fontsize=7.0)

ax = axes[0, 1]
for size in (1024, 4096, 16384):
    sel = sorted([r for r in pw if int(r['value_size']) == size and r['workload'].startswith('read-')],
                 key=lambda r: int(r['callers']))
    ax.plot([int(r['callers']) for r in sel], [f(r, 'ratio') for r in sel],
            marker='o', ms=3.2, lw=1.2, color=SIZE_COLORS[size],
            label=SIZE_LABELS[size])
ax.axhline(1.0, color='#777777', lw=.8, ls=':')
ax.set_xscale('log', base=2)
ax.set_xticks([1, 4, 8, 16]); ax.set_xticklabels(['1', '4', '8', '16'])
ax.xaxis.set_minor_locator(NullLocator()); ax.xaxis.set_major_formatter(ScalarFormatter())
ax.set_ylim(0.9, 2.0)
ax.set_xlabel('Callers'); ax.set_ylabel('Fleet / native -16')
ax.set_title('(b) Read speedup over equal host', fontsize=9)
ax.legend(frameon=False, loc='upper left', fontsize=7.0)

ax = axes[1, 0]
width = 0.34
for j, (size, label) in enumerate(((1024, '1 KiB'), (4096, '4 KiB'), (16384, '16 KiB'))):
    d = find1(pw, value_size=size, workload='write-c16')
    xs = [j * 2 - width / 2, j * 2 + width / 2]
    ax.bar(xs, [f(d, 'dist_ops_per_second'), f(d, 'nat_ops_per_second')],
           width=width, color=[DIST[1], NATIVE])
ax.set_yscale('log')
ax.set_ylim(4e4, 1.1e6)
ax.set_xticks([0, 2, 4])
ax.set_xticklabels(['1 KiB', '4 KiB', '16 KiB'])
ax.set_ylabel('Overwrites/s, log')
ax.set_title('(c) c16 overwrites', fontsize=9)
ax.yaxis.set_major_locator(FixedLocator([5e4, 1e5, 2e5, 5e5, 1e6]))
ax.yaxis.set_minor_locator(NullLocator())
ax.yaxis.set_major_formatter(FuncFormatter(yfmt))
ax.text(0.02, 0.96, 'blue: fleet, dark: native -16', transform=ax.transAxes,
        ha='left', va='top', fontsize=7.0, color='#555555')

ax = axes[1, 1]
for j, (size, label) in enumerate(((1024, '1 KiB'), (4096, '4 KiB'), (16384, '16 KiB'))):
    d = find1(pw, value_size=size, workload='mix50-c16')
    xs = [j * 2 - width / 2, j * 2 + width / 2]
    ax.bar(xs, [f(d, 'dist_ops_per_second'), f(d, 'nat_ops_per_second')],
           width=width, color=[DIST[1], NATIVE])
ax.set_yscale('log')
ax.set_ylim(4e4, 1.1e6)
ax.set_xticks([0, 2, 4])
ax.set_xticklabels(['1 KiB', '4 KiB', '16 KiB'])
ax.set_ylabel('Mixed ops/s, log')
ax.set_title('(d) c16 mix50', fontsize=9)
ax.yaxis.set_major_locator(FixedLocator([5e4, 1e5, 2e5, 5e5, 1e6]))
ax.yaxis.set_minor_locator(NullLocator())
ax.yaxis.set_major_formatter(FuncFormatter(yfmt))
save(fig, 'parallel.pdf', {
    'data/packed-wide-pairs.csv': hash_file(DATA / 'packed-wide-pairs.csv'),
    'data/par-load-1k.csv': hash_file(DATA / 'par-load-1k.csv')})

# =================================================================== packing
q1p = {'64 B off': 64.0, '64 B pack': 3.75, '1 KiB off': 4.0, '1 KiB pack': 1.17}
for row in rows('pack.csv'):
    if row['cell'] == 'Q1 put 64 B':
        q1p['64 B ' + ('off' if row['arm'] == 'off' else 'pack')] = f(row, 'lease_amp')
    if row['cell'] == 'Q1 put 1 KiB':
        q1p['1 KiB ' + ('off' if row['arm'] == 'off' else 'pack')] = f(row, 'lease_amp')
fig, axes = plt.subplots(2, 2, figsize=(7.15, 4.6), layout='constrained')

ax = axes[0, 0]
names = ['64 B off', '64 B pack', '1 KiB off', '1 KiB pack']
vals = [q1p[n] for n in names]
colors = ['#c0392b', DIST[1], '#c0392b', DIST[1]]
ax.bar(range(4), vals, color=colors, width=.62)
for x, v in enumerate(vals):
    ax.text(x, v * 1.15, '%.2f' % v, ha='center', fontsize=7.0)
ax.set_yscale('log')
ax.set_ylim(1, 110)
ax.set_xticks(range(4)); ax.set_xticklabels(['64 B\noff', '64 B\npack', '1 KiB\noff', '1 KiB\npack'])
ax.set_ylabel('Leased bytes per value byte, log')
ax.set_title('(a) Small-value lease amplification', fontsize=9)

ax = axes[0, 1]
foot = rows('par-footprint.csv')[0]
p1k = find1(pw, value_size=1024, workload='read-c16')
vals = [f(foot, 'owner_total_gb'), f(p1k, 'dist_residency_gb'), f(foot, 'owner_cap_gb')]
ax.bar(range(3), vals, color=['#c0392b', DIST[1], '#7f8c8d'], width=.6)
for x, v in enumerate(vals):
    ax.text(x, v + 4, '%.1f GB' % v, ha='center', fontsize=7.0)
ax.set_xticks(range(3)); ax.set_xticklabels(['unpacked\nfootprint', 'packed\nresidency', 'owner\ncap'])
ax.set_ylabel('GB per owner (1 KiB)')
ax.set_ylim(0, 285)
ax.set_title('(b) Owner footprint and residency', fontsize=9)
ax.text(0.5, 0.93, 'unpacked fits %.0f%%; packed hit %.3f' %
        (f(foot, 'fits_pct'), f(p1k, 'dist_hit')),
        transform=ax.transAxes, ha='center', fontsize=7.0)

ax = axes[1, 0]
u = next(r for r in rows('packed-wide-pairs.csv') if False) if False else None
unp = 59582.3
# recompute unpacked mean from data, never hard-code
l1 = rows('par-load-1k.csv')
unp = sum(f(r, 'dist') for r in l1 if r['workload'] in ('read-c16', 'read-c16-r2', 'read-c16-r3')) / 3.0
vals = [unp, f(p1k, 'dist_ops_per_second'), f(p1k, 'nat_ops_per_second')]
ax.bar(range(3), vals, color=['#c0392b', DIST[1], NATIVE], width=.6)
for x, v in enumerate(vals):
    ax.text(x, v * 1.15, yfmt(v), ha='center', fontsize=7.0)
ax.set_yscale('log')
ax.set_ylim(4e4, 6e5)
ax.set_xticks(range(3)); ax.set_xticklabels(['unpacked\nfleet', 'packed\nfleet', 'native\n-16'])
ax.set_ylabel('1 KiB reads/s (c16), log')
ax.set_title('(c) Small-value read throughput', fontsize=9)
ax.yaxis.set_major_locator(FixedLocator([5e4, 1e5, 2e5, 3e5, 5e5]))
ax.yaxis.set_minor_locator(NullLocator())
ax.yaxis.set_major_formatter(FuncFormatter(yfmt))
ax.annotate('%.1fx' % (vals[1] / vals[0]), xy=(1, vals[1]), xytext=(0.55, 4.4e5),
            fontsize=7.2, arrowprops=dict(arrowstyle='-', lw=.5, color='#555555'))

ax = axes[1, 1]
poff = next(r for r in rows('pack.csv') if r['cell'] == 'Q1 put 1 KiB' and r['arm'] == 'off')
pon = next(r for r in rows('pack.csv') if r['cell'] == 'Q1 put 1 KiB' and r['arm'] == 'pack')
coff = next(r for r in rows('pack.csv') if r['cell'] == 'Q1 put 64 B' and r['arm'] == 'off')
con = next(r for r in rows('pack.csv') if r['cell'] == 'Q1 put 64 B' and r['arm'] == 'pack')
# ops/s is not in pack.csv; use pack-pairs via CSVs? pack.csv has no ops; use q1-rate? Use pack-pairs by window/cell/arm?
# pack.csv lacks rate; use lease values for Q1 rate from par? Keep 64 B and 1 KiB from numbers via pack-pairs? Simpler: plot lease/peak? Use pack.csv rows api_p99 for rewrite cost.
vals = [f(coff, 'api_p99'), f(con, 'api_p99'), f(poff, 'api_p99'), f(pon, 'api_p99')]
ax.bar(range(4), vals, color=['#c0392b', DIST[1], '#c0392b', DIST[1]], width=.62)
for x, v in enumerate(vals):
    ax.text(x, v + 1.5, '%.1f' % v, ha='center', fontsize=7.0)
ax.set_ylim(0, 78)
ax.set_xticks(range(4)); ax.set_xticklabels(['64 B\noff', '64 B\npack', '1 KiB\noff', '1 KiB\npack'])
ax.set_ylabel('Put API p99 ($\\mu$s)')
ax.set_title('(d) One-caller put tail', fontsize=9)
save(fig, 'packing.pdf', {
    'data/pack.csv': hash_file(DATA / 'pack.csv'),
    'data/par-footprint.csv': hash_file(DATA / 'par-footprint.csv'),
    'data/par-load-1k.csv': hash_file(DATA / 'par-load-1k.csv'),
    'data/packed-wide-pairs.csv': hash_file(DATA / 'packed-wide-pairs.csv')})

# ===================================================================== writes
fig, axes = plt.subplots(2, 2, figsize=(7.15, 4.6), layout='constrained')

ax = axes[0, 0]
width = 0.34
for j, (size, label) in enumerate(((1024, '1 KiB'), (4096, '4 KiB'), (16384, '16 KiB'))):
    d = find1(pw, value_size=size, workload='write-c16')
    ax.bar([j * 2 - width / 2, j * 2 + width / 2],
           [f(d, 'dist_mean_us'), f(d, 'nat_mean_us')],
           width=width, color=[DIST[1], NATIVE])
ax.set_yscale('log'); ax.set_ylim(12, 330)
ax.set_xticks([0, 2, 4]); ax.set_xticklabels(['1 KiB', '4 KiB', '16 KiB'])
ax.set_ylabel('Mean latency per call ($\\mu$s), log')
ax.set_title('(a) c16 overwrite latency', fontsize=9)
ax.yaxis.set_major_locator(FixedLocator([20, 30, 50, 100, 200, 300]))
ax.yaxis.set_minor_locator(NullLocator())
ax.yaxis.set_major_formatter(FuncFormatter(yfmt))
ax.legend(handles=[Patch(color=DIST[1], label='fleet'), Patch(color=NATIVE, label='native -16')],
          frameon=False, loc='upper left', fontsize=7.0)

ax = axes[0, 1]
width = 0.20
series = (('write-c8', 'c8 overwrite', '#9cc7e8'),
          ('write-c16', 'c16 overwrite', DIST[1]),
          ('mix50-c8', 'c8 mix50', '#f0c49b'),
          ('mix50-c16', 'c16 mix50', '#e08a1e'))
for j, (size, label) in enumerate(((1024, '1 KiB'), (4096, '4 KiB'), (16384, '16 KiB'))):
    for k, (wl, name, color) in enumerate(series):
        d = find1(pw, value_size=size, workload=wl)
        ax.bar([j * 2 + (k - 1.5) * width], [f(d, 'ratio')],
               width=width, color=color)
ax.axhline(1.0, color='#555555', lw=0.8, ls=':')
ax.set_xticks([0, 2, 4]); ax.set_xticklabels(['1 KiB', '4 KiB', '16 KiB'])
ax.set_ylim(0, 1.30)
ax.set_ylabel('Fleet / native -16')
ax.set_title('(b) Throughput ratio', fontsize=9)
ax.legend(handles=[Patch(color=c, label=n) for _, n, c in series],
          frameon=False, loc='upper left', ncol=2, fontsize=7.0)

ax = axes[1, 0]
for size in (1024, 4096, 16384):
    color = SIZE_COLORS[size]
    for arm, mcol, marker, mfc in (('dist', 'dist_mean_us', 'o', color),
                                   ('nat', 'nat_mean_us', 's', 'white')):
        sel = [r for r in pw if int(r['value_size']) == size and
               (r['workload'].startswith('write-') or r['workload'].startswith('mix50-'))]
        ax.plot([f(r, mcol) for r in sel],
                [f(r, arm + '_ops_per_second') for r in sel],
                marker=marker, ms=3.2, ls='', mfc=mfc, mec=color,
                mew=0.8, color=color, label=SIZE_LABELS[size] if arm == 'dist' else None)
for L, ls in ((8, ':'), (16, '--')):
    w = [7, 320]
    ax.plot(w, [L * 1e6 / x for x in w], color='#777777', lw=.8, ls=ls)
    ax.text(300, L * 1e6 / 300 * 1.05, 'L=%d' % L, ha='right', va='bottom', fontsize=7.0)
ax.set_xscale('log'); ax.set_yscale('log')
ax.set_xlim(7, 320); ax.set_ylim(2e4, 1.4e6)
ax.set_yticks([2e4, 5e4, 1e5, 2e5, 5e5, 1e6])
ax.yaxis.set_major_locator(FixedLocator([2e4, 5e4, 1e5, 2e5, 5e5, 1e6]))
ax.yaxis.set_minor_locator(NullLocator())
ax.yaxis.set_major_formatter(FuncFormatter(yfmt))
ax.set_xticks([10, 30, 100, 300]); ax.set_xticklabels(['10', '30', '100', '300'])
ax.xaxis.set_minor_locator(NullLocator()); ax.xaxis.set_major_formatter(ScalarFormatter())
ax.set_xlabel('Mean latency per call ($\\mu$s), log')
ax.set_ylabel('ops/s, log')
ax.set_title('(c) Little\'s law: $\\lambda = L / W$', fontsize=9)
ax.legend(frameon=False, loc='upper right', fontsize=7.0)

ax = axes[1, 1]
lw = {r['metric']: (float(r['value']), r) for r in rows('lease-window.csv')}
q5r = {r['cell']: r for r in rows('gcp-q5-3r.csv')}
calls_occ = f(q5r['distributed c16'], 'inflight') / 16.0 * 100.0
frame_occ = lw['measured_frame_occupancy'][0] / lw['max_inflight_requests'][0] * 100.0
ax.bar([0, 1], [calls_occ, frame_occ], color=[DIST[1], '#e08a1e'], width=.55)
ax.text(0, calls_occ + 2.5, '%.1f / 16' % f(q5r['distributed c16'], 'inflight'),
        ha='center', fontsize=7.2)
ax.text(1, frame_occ + 2.5, '%.1f / %d' % (lw['measured_frame_occupancy'][0],
        int(lw['max_inflight_requests'][0])), ha='center', fontsize=7.2)
ax.set_xticks([0, 1])
ax.set_xticklabels(['calls in flight\n(c16 closed loop)', 'frames in flight\n(leased window)'])
ax.set_ylim(0, 112)
ax.set_ylabel('Occupancy (%)')
ax.set_title('(d) Blocking callers leave the window idle', fontsize=9)
save(fig, 'writes.pdf', {
    'data/packed-wide-pairs.csv': hash_file(DATA / 'packed-wide-pairs.csv'),
    'data/lease-window.csv': hash_file(DATA / 'lease-window.csv'),
    'data/gcp-q5-3r.csv': hash_file(DATA / 'gcp-q5-3r.csv')})

# ===================================================================== replay
q6 = rows('q6.csv')
q6r = rows('gcp-q6-3r.csv')
rp = rows('par-replay.csv')
fig, axes = plt.subplots(1, 2, figsize=(7.15, 2.95), layout='constrained')

ax = axes[0]
# depth-4 replay: R1b c1/c8, parallel c8/c64, native c8/c16/c32/c64
by = {}
for r in rp:
    if int(r['depth']) == 4:
        by.setdefault(r['backend'], []).append((int(r['callers']), f(r, 'calls_s')))
for r in q6r:
    if 'c1' in r['cell']:
        c = 1
        key = 'dist' if 'distributed' in r['cell'] else 'native'
        by.setdefault(key, []).append((c, f(r, 'calls_mean')))
# map backend labels
dist_pts = sorted((c, v) for c, v in by.get('dist 1+5', []) + by.get('dist', []))
nat_pts = sorted((c, v) for c, v in by.get('native -16', []) + by.get('native', []))
for pts, color, marker, label in ((dist_pts, DIST[1], 's', 'fleet'),
                                  (nat_pts, NATIVE, 'o', 'native -16')):
    xs = [c for c, _ in pts]; ys = [v for _, v in pts]
    ax.plot(xs, ys, marker=marker, ms=3.4, lw=1.2, color=color, label=label)
ax.set_xscale('log', base=2); ax.set_yscale('log')
ax.set_xticks([1, 8, 64]); ax.set_xticklabels(['1', '8', '64'])
ax.xaxis.set_minor_locator(NullLocator()); ax.xaxis.set_major_formatter(ScalarFormatter())
ax.set_ylim(2e4, 4e5)
ax.set_yticks([3e4, 1e5, 3e5])
ax.yaxis.set_major_locator(FixedLocator([3e4, 1e5, 3e5]))
ax.yaxis.set_minor_locator(NullLocator())
ax.yaxis.set_major_formatter(FuncFormatter(yfmt))
ax.set_xlabel('Callers'); ax.set_ylabel('Replay calls/s, log')
ax.set_title('(a) Depth-4 replay throughput', fontsize=9)
ax.legend(frameon=False, loc='upper left', fontsize=7.0)
ax.text(0.98, 0.04, 'fleet at 1, 8, 64; native at 1, 8, 16, 32, 64',
        transform=ax.transAxes, ha='right', fontsize=7.0, color='#555555')

ax = axes[1]
cells = ['c1 distributed', 'c1 native', 'c8 distributed', 'c8 native']
q6rmap = {r['cell']: r for r in q6r}
xs = [0, 1, 2, 3]
p50 = [f(q6rmap[c], 'get_p50') for c in cells]
p99 = [f(q6rmap[c], 'get_p99') for c in cells]
ax.bar([x - 0.18 for x in xs], p50, width=.34, color='#4d94d1', label='get p50')
ax.bar([x + 0.18 for x in xs], p99, width=.34, color='#c44e7a', label='get p99')
for x, v in zip([x + 0.18 for x in xs], p99):
    ax.text(x, v * 1.18, '%.0f' % v, ha='center', fontsize=7.0)
ax.set_yscale('log'); ax.set_ylim(1.5, 1800)
ax.set_xticks(xs)
ax.set_xticklabels(['c1\nfleet', 'c1\nnative', 'c8\nfleet', 'c8\nnative'])
ax.set_ylabel('Get latency ($\\mu$s), log')
ax.set_title('(b) Get latency, serial and concurrent', fontsize=9)
ax.legend(frameon=False, loc='upper left', fontsize=7.0)
save(fig, 'replay.pdf', {
    'data/q6.csv': hash_file(DATA / 'q6.csv'),
    'data/gcp-q6-3r.csv': hash_file(DATA / 'gcp-q6-3r.csv'),
    'data/par-replay.csv': hash_file(DATA / 'par-replay.csv')})

# =============================================================== cross-store
x1 = rows('cross-1kib.csv')
x1map = {(r['store'], r['profile']): r for r in x1}
xd = {(r['cell'], r['mode']): r for r in rows('cross-diag1.csv')}
xn = {r['cell']: r for r in rows('cross-native.csv')}


def pair(row):
    return (float(row['p50_us']), float(row['p99_us']))


def npair(row):
    return (float(row['native_p50']), float(row['native_p99']))


entries = [
    ('Dist. Tidehunter (int.)', 'page-cache ack, RF1', DIST[1],
     pair(xd[('read_c16', 'interrupt')]), pair(xd[('put_c16', 'interrupt')])),
    ('Dist. Tidehunter (polled)', 'page-cache ack, RF1', '#4d94d1',
     pair(xd[('read_c16', 'polled')]), pair(xd[('put_c16', 'polled')])),
    ('Native Tidehunter', 'page-cache ack, RF1', NATIVE,
     npair(xn['read_c16']), npair(xn['put_c16'])),
]
for st, nm, color in (
        ('valkey_rdma', 'Valkey RDMA', '#c44e52'),
        ('valkey_tcp', 'Valkey TCP', '#8172b2'),
        ('garnet', 'Garnet', '#8c564b'),
        ('kvrocks', 'Kvrocks', '#508d55'),
        ('cassandra', 'Cassandra', '#e377c2'),
        ('tikv', 'TiKV', '#7f7f7f'),
        ('foundationdb', 'FoundationDB', '#bcbd22')):
    entries.append((nm, x1map[(st, 'read')]['contract'], color,
                    pair(x1map[(st, 'read')]), pair(x1map[(st, 'put')])))

fig, axs = plt.subplots(1, 2, figsize=(7.15, 5.4), sharey=True,
                        layout='constrained')
n = len(entries)
for ax, title, idx in ((axs[0], '(a) Reads, 1 KiB c16', 3),
                       (axs[1], '(b) Writes (puts), 1 KiB c16', 4)):
    for i, ent in enumerate(entries):
        y = n - 1 - i
        p50, p99 = ent[idx]
        col = ent[2]
        ax.plot([p50, p99], [y, y], color='#888888', lw=1.0, zorder=1)
        ax.plot([p50], [y], marker='o', ms=4.2, color=col, zorder=2)
        ax.plot([p99], [y], marker='^', ms=4.6, mfc='white', mec=col,
                mew=1.0, zorder=3)
        if i < 3:
            ax.text(max(p50, p99) * 1.42, y, '%.1f / %.1f' % (p50, p99),
                    va='center', fontsize=7.0)
        if p99 > 10000:
            ax.annotate('%.1f ms' % (p99 / 1000), xy=(p99, y),
                        xytext=(p99 * 1.7, y), va='center', fontsize=7.0,
                        arrowprops=dict(arrowstyle='-', lw=.6, color='#555555'))
    ax.set_xscale('log')
    ax.set_xlim(2, 2.5e5)
    ax.set_xticks([2, 10, 100, 1000, 10000, 100000])
    ax.set_xticklabels(['2', '10', '100', '1k', '10k', '100k'])
    ax.xaxis.set_minor_locator(NullLocator())
    ax.set_xlabel('API latency ($\\mu$s, log)')
    ax.set_title(title, fontsize=9)
    ax.grid(axis='x', alpha=.2)
axs[0].set_yticks(range(n))
axs[0].set_yticklabels(['%s\n%s' % (e[0], e[1]) for e in entries[::-1]],
                       fontsize=7.0)
axs[1].tick_params(axis='y', labelleft=False)
handles = [Line2D([], [], marker='o', ls='', color='#333333', ms=4.2, label='p50'),
           Line2D([], [], marker='^', ls='', mfc='white', mec='#333333', ms=4.8,
                  label='p99')]
fig.legend(handles=handles, loc='outside lower center', ncol=2,
           frameon=False, fontsize=7.2)
save(fig, 'cross-store.pdf', {
    'data/cross-1kib.csv': hash_file(DATA / 'cross-1kib.csv'),
    'data/cross-diag1.csv': hash_file(DATA / 'cross-diag1.csv'),
    'data/cross-native.csv': hash_file(DATA / 'cross-native.csv')})

(HERE / 'evidence.json').write_text(json.dumps(MANIFEST, indent=2) + '\n')
print('\n'.join('%s: min font %.1f pt, width %.2f in' %
                (k, v['min_font_pt'], v['width_in'])
                for k, v in MANIFEST['figures'].items()))
