#!/usr/bin/env python3
"""Make the vector figures from data/*.csv and record every plotted value.

Outputs: figures/*.pdf and evidence.json (source hashes, plotted rows/values).
"""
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
FIGURES = HERE / 'figures'
FIGURES.mkdir(exist_ok=True)

FONT_PT = 9.0
plt.rcParams.update({
    'font.size': FONT_PT, 'axes.titlesize': 10, 'axes.labelsize': FONT_PT,
    'legend.fontsize': 8, 'xtick.labelsize': 8.5, 'ytick.labelsize': 8.5,
    'pdf.fonttype': 42, 'axes.grid': True, 'grid.alpha': .25,
    'axes.axisbelow': True, 'axes.spines.top': False, 'axes.spines.right': False,
    'savefig.pad_inches': 0.02,
})
NATIVE = '#2b2b2b'
DIST = {1: '#1f5fa9', 2: '#4d94d1', 5: '#9cc7e8'}
OFF = '#c0392b'
ON = '#1e8449'
MANIFEST = {'figures': {}}


def rows(name):
    with (DATA / name).open(newline='') as handle:
        return list(csv.DictReader(handle))


def hash_csv(name):
    return hashlib.sha256((DATA / name).read_bytes()).hexdigest()


def save(fig, name, plotted):
    FIGURES.mkdir(exist_ok=True)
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
                                 'sha256': hashlib.sha256(path.read_bytes()).hexdigest()}
    plt.close(fig)


def f(row, key):
    return float(row[key])


def owner_axis(ax):
    ax.set_xscale('log')
    ax.xaxis.set_major_locator(FixedLocator([1, 2, 5]))
    ax.xaxis.set_minor_locator(NullLocator())
    ax.xaxis.set_major_formatter(ScalarFormatter())
    ax.set_xticks([1, 2, 5])
    ax.set_xticklabels(['1', '2', '5'])


# ------------------------------------------------------------ Q1 rate ratio
rate = rows('q1-rate.csv')
fig, axes = plt.subplots(1, 2, figsize=(7.1, 2.75))
ax = axes[0]
sizes = [64, 512, 1024, 8192]
for owners, col in ((1, 'ratio_o1'), (2, 'ratio_o2'), (5, 'ratio_o5')):
    ys = [f([r for r in rate if int(r['b']) == b and r['workload'] == 'read-uniform'][0], col)
          for b in sizes]
    ax.plot(range(len(sizes)), ys, marker='o', ms=3.5, lw=1.4, color=DIST[owners],
            label='%d owner%s' % (owners, '' if owners == 1 else 's'))
ax.set_xticks(range(len(sizes)))
ax.set_xticklabels(['64 B', '512 B', '1 KiB', '8 KiB'])
ax.set_ylabel('Native / distributed rate')
ax.set_title('(a) Uniform reads')
ax.set_ylim(2.8, 6.2)
ax.legend(frameon=False, loc='upper right')

ax = axes[1]
works = [('read-uniform', 'read'), ('put-new', 'put'), ('get_many-32', 'get_many')]
for work, label in works:
    ys = []
    for num in (1, 2, 5):
        col = {1: 'ratio_o1', 2: 'ratio_o2', 5: 'ratio_o5'}[num]
        ys.append(f([r for r in rate if int(r['b']) == 1024 and r['workload'] == work][0], col))
    ax.plot([1, 2, 5], ys, marker='s', ms=3.5, lw=1.4, label=label)
owner_axis(ax)
ax.set_xlabel('Owners (1 KiB values)')
ax.set_ylabel('Native / distributed rate')
ax.set_title('(b) Ratio against owners')
ax.set_ylim(1.2, 5.4)
ax.legend(frameon=False, loc='upper right')
save(fig, 'q1-ratio.pdf', {'data/q1-rate.csv': hash_csv('q1-rate.csv')})

# --------------------------------------------------------- Q1 latency
lat = rows('q1-latency.csv')
fig, axes = plt.subplots(1, 2, figsize=(7.1, 2.8), sharex=True)
for ax, field, title in ((axes[0], 'p50', '(a) p50'), (axes[1], 'p99', '(b) p99')):
    for work, label, color, ls in (('read-uniform', 'read', NATIVE, '-'),
                                   ('put-new', 'put', NATIVE, '--')):
        nat = [f([r for r in lat if int(r['b']) == b and r['workload'] == work][0],
                  'nat_o1_' + field) for b in sizes]
        dst = [f([r for r in lat if int(r['b']) == b and r['workload'] == work][0],
                  'dist_o1_' + field) for b in sizes]
        ax.plot(range(len(sizes)), nat, marker='o', ms=3, lw=1.3, color=color, ls=ls,
                label='native ' + label)
        ax.plot(range(len(sizes)), dst, marker='s', ms=3, lw=1.3, color=DIST[1], ls=ls,
                label='distributed ' + label)
    ax.set_yscale('log')
    ax.set_xticks(range(len(sizes)))
    ax.set_xticklabels(['64 B', '512 B', '1 KiB', '8 KiB'])
    ax.set_ylabel('API %s (µs)' % field)
    ax.set_title(title)
axes[0].legend(frameon=False, ncol=2, loc='upper left')
save(fig, 'q1-latency.pdf', {'data/q1-latency.csv': hash_csv('q1-latency.csv')})

# ------------------------------------------------------------- Q2 ladder
q2 = rows('q2-read.csv')
fig, axes = plt.subplots(1, 2, figsize=(7.1, 2.8))
ax = axes[0]
series = [('native', 'native_arm', 'o1', 'native_ok', NATIVE, 'o'),
          ('distributed, 1 owner', 'dist_window', 'W1', 'dist_ok', DIST[1], 's'),
          ('distributed, 5 owners', 'dist_window', 'W3', 'dist_ok', DIST[5], '^')]
for label, key, val, col, color, marker in series:
    chosen = sorted([r for r in q2 if r[key] == val], key=lambda r: int(r['offered']))
    ax.plot([int(r['offered']) for r in chosen], [f(r, col) for r in chosen],
            marker=marker, ms=3.5, lw=1.3, color=color, label=label)
ax.plot([1e4, 1.1e5], [1e4, 1.1e5], color='#999999', lw=.8, ls=':')
ax.set_xscale('log')
ax.set_xlabel('Offered reads/s')
ax.set_ylabel('Completed reads/s')
ax.set_title('(a) Realized rate')
ax.legend(frameon=False, loc='upper left')

ax = axes[1]
for label, key, val, col, color, marker in series:
    chosen = sorted([r for r in q2 if r[key] == val], key=lambda r: int(r['offered']))
    ax.plot([int(r['offered']) for r in chosen], [f(r, 'dist_api_p99' if 'dist' in col else 'native_api_p99')
            for r in chosen], marker=marker, ms=3.5, lw=1.3, color=color)
ax.set_xscale('log')
ax.set_yscale('log')
ax.set_xlabel('Offered reads/s')
ax.set_ylabel('API p99 (µs)')
ax.set_title('(b) Service tail')
for offered in (10000, 100000):
    ax.axvline(offered, color='#cccccc', lw=.7, zorder=0)
save(fig, 'q2-ladder.pdf', {'data/q2-read.csv': hash_csv('q2-read.csv')})

# ------------------------------------------------------------- Q6 replay
q6 = rows('q6.csv')
fig, axes = plt.subplots(1, 2, figsize=(7.1, 2.8))
ax = axes[0]
for label, key, val, color, marker in (
        ('native', 'native_arm', 'o1', NATIVE, 'o'),
        ('distributed 1', 'dist_window', 'W1', DIST[1], 's'),
        ('distributed 2', 'dist_window', 'W2', DIST[2], 'D'),
        ('distributed 5', 'dist_window', 'W3', DIST[5], '^')):
    chosen = [r for r in q6 if r[key] == val]
    chosen = sorted(chosen, key=lambda r: int(r['depth']))
    ycol = 'nat_ops' if key == 'native_arm' else 'dist_ops'
    ax.plot([int(r['depth']) for r in chosen], [f(r, ycol) for r in chosen],
            marker=marker, ms=3.5, lw=1.3, color=color, label=label)
ax.set_xscale('log', base=2)
ax.set_xticks([1, 2, 4, 8])
ax.set_xticklabels(['1', '2', '4', '8'])
ax.set_xlabel('Replay pipeline depth')
ax.set_ylabel('Sui replay ops/s')
ax.set_title('(a) Throughput')
ax.legend(frameon=False, loc='center right')

ax = axes[1]
for label, key, val, color, marker in (
        ('native', 'native_arm', 'o1', NATIVE, 'o'),
        ('distributed 1', 'dist_window', 'W1', DIST[1], 's'),
        ('distributed 5', 'dist_window', 'W3', DIST[5], '^')):
    chosen = [r for r in q6 if r[key] == val]
    chosen = sorted(chosen, key=lambda r: int(r['depth']))
    ycol = 'nat_commit_p50' if key == 'native_arm' else 'dist_commit_p50'
    ax.plot([int(r['depth']) for r in chosen], [f(r, ycol) for r in chosen],
            marker=marker, ms=3.5, lw=1.3, color=color, label=label)
ax.set_xscale('log', base=2)
ax.set_xticks([1, 2, 4, 8])
ax.set_xticklabels(['1', '2', '4', '8'])
ax.set_xlabel('Replay pipeline depth')
ax.set_ylabel('Commit API p50 (µs)')
ax.set_title('(b) Commit cost')
save(fig, 'q6-replay.pdf', {'data/q6.csv': hash_csv('q6.csv')})

# ------------------------------------------------------------------- pack
pairs = rows('pack-pairs.csv')


def pair(cell, arm, window='W1'):
    return [r for r in pairs if r['window'] == window and r['cell'] == cell and r['arm'] == arm][0]


fig, axes = plt.subplots(1, 2, figsize=(7.1, 2.9))
ax = axes[0]
groups = [('64 B, off', 'Q1 64 B', 'off'), ('64 B, pack', 'Q1 64 B', 'pack'),
          ('1 KiB, off', 'Q1 1 KiB', 'off'), ('1 KiB, pack', 'Q1 1 KiB', 'pack')]
series = [('lease (file)', 'lease_amp', '#7f8c8d'),
          ('namespace writes', 'page_bytes_per_payload', '#8e44ad'),
          ('SSD writes', 'device_per_payload', '#1f5fa9')]
width = 0.26
for index, (label, col, color) in enumerate(series):
    ys = [f(pair(cell, arm), col) for _, cell, arm in groups]
    ax.bar([i + (index - 1) * width for i in range(len(groups))], ys, width,
           color=color, label=label)
ax.set_yscale('log')
ax.set_xticks(range(len(groups)))
ax.set_xticklabels([g[0] for g in groups], fontsize=7.5)
ax.set_ylabel('Bytes / payload byte')
ax.set_title('(a) Layout and writes, one caller')
ax.legend(frameon=False, fontsize=7.5, loc='upper right')

ax = axes[1]
offers = ['Q2 10k', 'Q2 50k', 'Q2 100k']
labels = ['10k/s', '50k/s', '100k/s']
for offset, arm, color, label in ((-0.18, 'off', OFF, 'off'), (0.18, 'pack', ON, 'pack')):
    ys = [f(pair(c, arm), 'ops_per_s') for c in offers]
    ax.bar([i + offset for i in range(3)], ys, 0.36, color=color, label=label)
    for i, c in enumerate(offers):
        rej = int(f(pair(c, arm), 'rejected'))
        ha = 'center'
        if c == 'Q2 100k':
            ha = 'right' if arm == 'off' else 'left'
        ax.text(i + offset, f(pair(c, arm), 'ops_per_s') + 2500, f'{rej:,}',
                ha=ha, va='bottom', fontsize=7, color=color)
ax.set_xticks(range(3))
ax.set_xticklabels(labels)
ax.set_ylim(0, 122000)
ax.set_xlabel('Offered puts/s (64 B, open loop)')
ax.set_ylabel('Completed puts/s')
ax.set_title('(b) Open loop; labels are rejections')
ax.legend(frameon=False, loc='upper left', fontsize=7.5)
save(fig, 'pack.pdf', {'data/pack-pairs.csv': hash_csv('pack-pairs.csv')})

# ------------------------------------------------------------------- gap
gap = rows('gap-decomposition.csv')
floors = rows('floors.csv')


def grow(op, value, owners):
    return [r for r in gap if r['op'] == op and r['value_b'] == str(value) and r['owners'] == str(owners)][0]


fig, axes = plt.subplots(1, 2, figsize=(7.1, 3.0), gridspec_kw={'wspace': 0.55})
ax = axes[0]
picks = [('read 64 B', 'read-uniform', 64, 5), ('read 8 KiB', 'read-uniform', 8192, 5),
         ('put 64 B', 'put-new', 64, 1), ('get_many', 'get_many-32', 64, 5),
         ('Q6 get', 'q6-get', 1024, 1)]
ys = list(range(len(picks)))[::-1]
cq = [f(grow(op, v, o), 'cq_us') for _, op, v, o in picks]
engine = [f(grow(op, v, o), 'engine_us') for _, op, v, o in picks]
client = [f(grow(op, v, o), 'client_us') for _, op, v, o in picks]
ax.barh(ys, cq, 0.55, color=DIST[1], label='NVMe-oF completion')
ax.barh(ys, engine, 0.55, left=cq, color='#e08a1e', label='engine residual')
ax.barh(ys, client, 0.55, left=[a + b for a, b in zip(cq, engine)],
        color='#9aa0a6', label='client')
for y, (_, op, v, o) in zip(ys, picks):
    native = f(grow(op, v, o), 'native_api')
    total = cq[ys.index(y)] + engine[ys.index(y)] + client[ys.index(y)]
    ax.plot([native], [y], marker='|', ms=12, mew=2.0, color=NATIVE)
    ax.text(total * 1.08, y, '%.1f' % total, va='center', fontsize=7.5)
ax.set_xscale('log')
ax.set_xlim(1, 1400)
ax.set_yticks(ys)
ax.set_yticklabels([p[0] for p in picks], fontsize=8)
ax.set_xlabel('API mean (µs), log scale')
ax.set_title('(a) Cost of one distributed operation')

ax = axes[1]
ladder = [('native read', f(grow('read-uniform', 64, 5), 'native_api'), NATIVE),
          ('verbs send/ack', f([r for r in floors if r['metric'] == 'rdma_send'][0], 'typical_us'), DIST[5]),
          ('verbs read RTT', f([r for r in floors if r['metric'] == 'rdma_read'][0], 'typical_us'), DIST[2]),
          ('kernel NVMe-oF 4K', f(grow('read-uniform', 64, 5), 'cq_us'), DIST[1]),
          ('distributed API', f(grow('read-uniform', 64, 5), 'api_mean'), '#7b1fa2')]
ys = range(len(ladder))
ax.barh(list(ys), [v for _, v, _ in ladder], color=[c for _, _, c in ladder], height=.55)
for i, (label, value, _) in enumerate(ladder):
    ax.text(value * 1.06, i, '%.2f' % value, va='center', fontsize=7.5)
ax.set_yticks(list(ys))
ax.set_yticklabels([label for label, _, _ in ladder], fontsize=7.5)
ax.set_xscale('log')
ax.set_xlim(1, 60)
ax.set_xlabel('Microseconds per read (log scale)')
ax.set_title('(b) Read cost against its floors')
save(fig, 'gap.pdf', {'data/gap-decomposition.csv': hash_csv('gap-decomposition.csv'),
                      'data/floors.csv': hash_csv('floors.csv')})

# ---------------------------------------------------------------- owners
own = rows('owner-q1.csv')
mem = rows('owner-memory.csv')
fig, axes = plt.subplots(1, 2, figsize=(7.1, 2.8))
ax = axes[0]
for work, label, color, marker in (('read-uniform', 'read 1 KiB', DIST[1], 'o'),
                                   ('get_many-32', 'get_many 1 KiB', DIST[5], 's'),
                                   ('put-new', 'put 1 KiB', NATIVE, '^')):
    r = [x for x in own if int(x['b']) == 1024 and x['workload'] == work][0]
    base = f(r, 'w1')
    ax.plot([1, 2, 5], [1.0, f(r, 'w2') / base, f(r, 'w3') / base],
            marker=marker, ms=3.5, lw=1.3, color=color, label=label)
ax.axhline(1.0, color='#999999', lw=.8, ls=':')
owner_axis(ax)
ax.set_xlabel('Owners')
ax.set_ylabel('Rate relative to 1 owner')
ax.set_title('(a) Distributed rate')
ax.legend(frameon=False, loc='upper left')

ax = axes[1]
owners = [1, 2, 5]
low = [f([m for m in mem if int(m['owners']) == o][0], 'peak_low_gib') for o in owners]
high = [f([m for m in mem if int(m['owners']) == o][0], 'peak_high_gib') for o in owners]
ax.errorbar(owners, [(a + b) / 2 for a, b in zip(low, high)],
            yerr=[[abs(a - (a + b) / 2) for a, b in zip(low, high)],
                  [abs(b - (a + b) / 2) for a, b in zip(low, high)]],
            marker='o', ms=4, lw=1.3, capsize=3, color=DIST[1], label='64 B-1 KiB')
low8 = [f([m for m in mem if int(m['owners']) == o][0], 'peak8_low_gib') for o in owners]
high8 = [f([m for m in mem if int(m['owners']) == o][0], 'peak8_high_gib') for o in owners]
ax.errorbar(owners, [(a + b) / 2 for a, b in zip(low8, high8)],
            yerr=[[abs(a - (a + b) / 2) for a, b in zip(low8, high8)],
                  [abs(b - (a + b) / 2) for a, b in zip(low8, high8)]],
            marker='s', ms=3.5, lw=1.3, capsize=3, color=DIST[5], label='8 KiB')
ax.axhline(16.0, color=OFF, lw=1.0, ls='--')
ax.text(1.02, 16.6, '16 GiB cgroup cap', color=OFF, fontsize=8)
owner_axis(ax)
ax.set_ylim(0, 18.5)
ax.set_xlabel('Owners')
ax.set_ylabel('Peak owner memory (GiB)')
ax.set_title('(b) Owner memory')
ax.legend(frameon=False, loc='center right')
save(fig, 'owners.pdf', {'data/owner-q1.csv': hash_csv('owner-q1.csv'),
                         'data/owner-memory.csv': hash_csv('owner-memory.csv')})

# ------------------------------------------------------- parallel regime
load1 = rows('par-load-1k.csv')
load64 = rows('par-load-64k.csv')


def curve(table, names):
    out = []
    for name in names:
        row = [r for r in table if r['workload'] == name][0]
        out.append((int(row['c']), f(row, 'dist'), f(row, 'nat16'), f(row, 'nat48')))
    return out


def ylabel(value, _pos=None):
    if value >= 1e6:
        return '%gM' % (value / 1e6)
    if value >= 1e3:
        return '%gk' % (value / 1e3)
    return '%g' % value


fig, axes = plt.subplots(2, 2, figsize=(7.1, 4.35),
                         gridspec_kw={'wspace': 0.24, 'hspace': 0.46})
panels = [
    (axes[0][0], load1, ['read-c1', 'read-c4', 'read-c16', 'read-c64', 'read-c256'],
     '(a) 1 KiB read', True, False),
    (axes[0][1], load1, ['write-c1', 'write-c16', 'write-c64'], '(b) 1 KiB overwrite',
     False, False),
    (axes[1][0], load64, ['read-c1', 'read-c16', 'read-c64', 'read-c256'],
     '(c) 64 KiB read', True, True),
    (axes[1][1], load64, ['write-c1', 'write-c64'], '(d) 64 KiB overwrite',
     False, True),
]
for ax, table, names, title, left, bottom in panels:
    points = curve(table, names)
    ax.plot([p[0] for p in points], [p[1] for p in points], marker='s', ms=3.5,
            lw=1.4, color=DIST[1], label='distributed, 1+5')
    ax.plot([p[0] for p in points], [p[2] for p in points], marker='o', ms=3.5,
            lw=1.4, color=NATIVE, label='native, one -16')
    ax.plot([p[0] for p in points], [p[3] for p in points], marker='^', ms=3.5,
            lw=1.4, color='#7b1fa2', label='native, one -48')
    ax.set_xscale('log', base=2)
    ax.set_yscale('log')
    ax.xaxis.set_major_locator(FixedLocator([1, 4, 16, 64, 256]))
    ax.xaxis.set_minor_locator(NullLocator())
    ax.xaxis.set_major_formatter(ScalarFormatter())
    ax.set_xticks([1, 4, 16, 64, 256])
    ax.set_xticklabels(['1', '4', '16', '64', '256'])
    ax.yaxis.set_major_locator(LogLocator(base=10, subs=(1.0,), numticks=12))
    ax.yaxis.set_minor_locator(NullLocator())
    ax.yaxis.set_major_formatter(FuncFormatter(ylabel))
    if left:
        ax.set_ylabel('ops/s')
    if bottom:
        ax.set_xlabel('Callers')
    ax.set_title(title)
handles = axes[0][0].get_lines()
fig.legend(handles, [h.get_label() for h in handles], loc='lower center', ncol=3,
           frameon=False, bbox_to_anchor=(0.5, -0.01))
fig.subplots_adjust(bottom=0.14)
save(fig, 'parallel.pdf', {'data/par-load-1k.csv': hash_csv('par-load-1k.csv'),
                           'data/par-load-64k.csv': hash_csv('par-load-64k.csv')})

(HERE / 'evidence.json').write_text(json.dumps(MANIFEST, indent=2) + '\n')
print('\n'.join('%s: min font %.1f pt, width %.2f in' %
                (k, v['min_font_pt'], v['width_in']) for k, v in MANIFEST['figures'].items()))
