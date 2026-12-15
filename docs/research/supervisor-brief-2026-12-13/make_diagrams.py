#!/usr/bin/env python3
"""Generate the design diagrams that contain no numeric labels."""
import matplotlib
matplotlib.use('Agg')
import matplotlib.pyplot as plt
from matplotlib.patches import FancyBboxPatch, FancyArrowPatch
from pathlib import Path

HERE = Path(__file__).resolve().parent
FIG = HERE / 'figures'
FIG.mkdir(exist_ok=True)
plt.rcParams.update({'font.size': 8.2, 'pdf.fonttype': 42})

BLUE = '#dbe8f5'
GREEN = '#dcefe4'
PURPLE = '#efe2f5'
GREY = '#eeeeee'
EDGE = '#444444'


def box(ax, x, y, w, h, text, fc=GREY, fs=8.0, bold=False, ha='center'):
    b = FancyBboxPatch((x - w / 2, y - h / 2), w, h,
                       boxstyle='round,pad=0.008,rounding_size=0.015',
                       linewidth=0.8, edgecolor=EDGE, facecolor=fc, zorder=1)
    ax.add_patch(b)
    ax.text(x, y, text, ha=ha, va='center', fontsize=fs,
            fontweight='bold' if bold else 'normal', zorder=2, linespacing=1.25)


def arrow(ax, x1, y1, x2, y2, style='-|>', ls='-', lw=0.9, color=EDGE):
    a = FancyArrowPatch((x1, y1), (x2, y2), arrowstyle=style,
                        mutation_scale=8, linewidth=lw, linestyle=ls,
                        color=color, zorder=0,
                        shrinkA=0, shrinkB=0)
    ax.add_patch(a)


def canvas(w, h):
    fig, ax = plt.subplots(figsize=(w, h))
    ax.set_xlim(0, 1); ax.set_ylim(0, 1); ax.axis('off')
    return fig, ax


def save(fig, name):
    path = FIG / name
    fig.savefig(path, bbox_inches='tight', pad_inches=0.02)
    plt.close(fig)


# ---------------------------------------------------------------- evolution
fig, ax = canvas(7.1, 2.85)
steps = [
    ('Single host',
     'Index and Value WAL share\none page-cache cap;\ncapacity and write\nbandwidth bound one machine.',
     GREY),
    ('Remote value storage',
     'Values move to owner hosts;\nthe coordinator keeps\nthe index; capacity\nscales with owners.',
     BLUE),
    ('Coordinator orders\nand indexes',
     'One sequencer assigns\nversions; reads resolve\nkeys at the coordinator\nand values at owners.',
     BLUE),
    ('Leased extents over\nkernel NVMe-oF',
     'Lease grants and fencing\ngenerations authorize\nowner WAL appends;\nframes cross the kernel block path.',
     GREEN),
    ('Frame packing',
     'Exact-length frames inside\nnamespace pages remove\nblock padding and shrink\nthe owner cache footprint.',
     GREEN),
    ('Pipelined frames and\nparallel publication',
     'Per-owner queues coalesce\nready writes into one\ntransfer; completed\nbatches publish concurrently.',
     PURPLE),
]
pos = [(0.16, 0.75), (0.50, 0.75), (0.84, 0.75),
       (0.16, 0.23), (0.50, 0.23), (0.84, 0.23)]
for (title, body, color), (x, y) in zip(steps, pos):
    box(ax, x, y, 0.285, 0.42, '', fc=color)
    ax.text(x, y + 0.155, title, ha='center', va='center', fontsize=8.2,
            fontweight='bold', linespacing=1.15)
    ax.text(x, y - 0.035, body, ha='center', va='center', fontsize=7.3,
            linespacing=1.22)
for x in (0.33, 0.67):
    arrow(ax, x - 0.022, 0.75, x + 0.022, 0.75, lw=1.0)
    arrow(ax, x - 0.022, 0.23, x + 0.022, 0.23, lw=1.0)
# connect the two rows cleanly through the middle gap
ax.plot([0.84, 0.84, 0.16], [0.54, 0.48, 0.48], color=EDGE, lw=0.9, zorder=0)
arrow(ax, 0.16, 0.48, 0.16, 0.445, lw=1.0)
save(fig, 'evolution.pdf')

# -------------------------------------------------------------- architecture
fig, ax = canvas(7.1, 3.3)
box(ax, 0.08, 0.50, 0.13, 0.15, 'Application', fc=GREY)
box(ax, 0.36, 0.50, 0.33, 0.62,
    'Coordinator\n\nCallers order and encode batches\nPer-owner queues\nIndex and publication',
    fc=BLUE)
arrow(ax, 0.145, 0.56, 0.195, 0.56)
ax.text(0.17, 0.60, 'batch', ha='center', fontsize=7.0)
arrow(ax, 0.195, 0.44, 0.145, 0.44)
ax.text(0.17, 0.40, 'reply', ha='center', fontsize=7.0)
owners = [('Owner A', 0.82, 0.80), ('Owner B', 0.82, 0.50), ('Owner C', 0.82, 0.20)]
for name, x, y in owners:
    box(ax, x, y, 0.25, 0.20,
        name + '\nKernel NVMe-oF target\nValue WAL and SSD', fc=GREEN, fs=7.8)
    # data write and acknowledgement
    arrow(ax, 0.525, y + 0.055, 0.695, y + 0.055, color='#1f5fa9')
    arrow(ax, 0.695, y - 0.055, 0.525, y - 0.055, color='#1f5fa9')
    # control lease/fence
    arrow(ax, 0.525, y - 0.01, 0.695, y - 0.01, ls=':', lw=0.8, color='#555555')
ax.text(0.61, 0.945, 'leased frame write over NVMe-oF/RDMA',
        ha='center', fontsize=7.1, color='#1f5fa9')
ax.text(0.61, 0.055, 'page-cache acknowledgement (solid), lease grant and fence control (dotted)',
        ha='center', fontsize=7.0, color='#555555')
save(fig, 'architecture.pdf')

# ------------------------------------------------------------------ read path
fig, ax = canvas(7.1, 1.95)
box(ax, 0.075, 0.68, 0.12, 0.30, 'Caller\nGet key', fc=GREY)
box(ax, 0.235, 0.68, 0.14, 0.30, 'Coordinator\nValue cache', fc=BLUE)
box(ax, 0.435, 0.68, 0.18, 0.44,
    'Large-table index\nand read lane\nresolve position,\ncoalesce, pin', fc=BLUE)
box(ax, 0.655, 0.68, 0.18, 0.44,
    'Owner kernel\nNVMe-oF target\none block read:\npage cache or SSD', fc=GREEN)
box(ax, 0.865, 0.68, 0.18, 0.32, 'Verify checksum\ndecode and return', fc=PURPLE, fs=7.5)
arrow(ax, 0.135, 0.68, 0.165, 0.68)
arrow(ax, 0.305, 0.68, 0.345, 0.68)
arrow(ax, 0.525, 0.68, 0.565, 0.68)
arrow(ax, 0.745, 0.68, 0.78, 0.68)
box(ax, 0.22, 0.18, 0.24, 0.17, 'Hit: return cached value', fc=GREEN, fs=7.3)
arrow(ax, 0.235, 0.53, 0.235, 0.27, ls='--')
box(ax, 0.53, 0.18, 0.34, 0.17, 'File retired: re-resolve once\nor return eviction', fc=GREY, fs=7.2)
arrow(ax, 0.45, 0.46, 0.52, 0.27, ls=':')
save(fig, 'read-path.pdf')

# ---------------------------------------------------------------- motivation
fig, ax = canvas(7.1, 2.4)
box(ax, 0.20, 0.56, 0.30, 0.72, '', fc=GREY)
ax.text(0.20, 0.82, 'Single host', ha='center', fontsize=8.6, fontweight='bold')
ax.text(0.20, 0.69, 'Index and Value WAL', ha='center', fontsize=8.0)
ax.text(0.20, 0.58, 'one page-cache cap', ha='center', fontsize=8.0)
ax.text(0.20, 0.47, 'one NVMe device', ha='center', fontsize=8.0)
ax.text(0.20, 0.31, 'capacity, cache and write\nbandwidth end at one host',
        ha='center', va='center', fontsize=7.4, color='#555555')
arrow(ax, 0.36, 0.56, 0.43, 0.56, lw=1.0)
ax.text(0.395, 0.62, 'split', ha='center', fontsize=7.2)
box(ax, 0.60, 0.56, 0.28, 0.44,
    'Coordinator\nindex, ordering\nread lanes and publication', fc=BLUE, fs=8.0)
ax.plot([0.74, 0.76, 0.76], [0.56, 0.56, 0.83], color=EDGE, lw=0.8, zorder=0)
ax.plot([0.76, 0.76], [0.56, 0.29], color=EDGE, lw=0.8, zorder=0)
for name, y in (('Owner A', 0.83), ('Owner B', 0.56), ('Owner C', 0.29)):
    box(ax, 0.875, y, 0.20, 0.17,
        name + '\nValue WAL\nowner page cache', fc=GREEN, fs=7.4)
    arrow(ax, 0.76, y, 0.775, y, lw=0.8)
ax.text(0.875, 0.97, 'values at owners', ha='center', fontsize=7.4, color='#555555')
ax.text(0.60, 0.14, 'read miss: one remote block\nwrite: acknowledged at owner page cache',
        ha='center', fontsize=7.4, color='#555555')
save(fig, 'motivation.pdf')
print('wrote evolution.pdf, architecture.pdf, read-path.pdf, motivation.pdf')

# -------------------------------------------------------------- write path
fig, ax = canvas(7.1, 2.25)
box(ax, 0.14, 0.74, 0.22, 0.28, 'Caller\nput or atomic batch', fc=GREY, fs=8.0)
box(ax, 0.45, 0.74, 0.34, 0.34,
    'Coordinator: order and lease\nassign version, lease extent,\nencode frame and checksum', fc=BLUE, fs=7.9)
box(ax, 0.80, 0.74, 0.28, 0.34,
    'Owner kernel target\nappend frame to Value WAL', fc=GREEN, fs=8.0)
box(ax, 0.80, 0.26, 0.28, 0.30,
    'Owner page cache\nacknowledge at\nappended frontier', fc=GREEN, fs=7.9)
box(ax, 0.45, 0.26, 0.34, 0.34,
    'Coordinator publish\ninstall in index concurrently\nreturn your writes', fc=BLUE, fs=7.9)
box(ax, 0.13, 0.26, 0.24, 0.34,
    'Background work\nflush and seal WAL,\nsnapshots, durable cut,\nrecovery', fc=GREY, fs=7.6)
arrow(ax, 0.25, 0.74, 0.28, 0.74, lw=1.0)
arrow(ax, 0.62, 0.74, 0.66, 0.74, lw=1.0)
arrow(ax, 0.80, 0.57, 0.80, 0.41, lw=1.0)
arrow(ax, 0.66, 0.26, 0.62, 0.26, lw=1.0)
arrow(ax, 0.28, 0.26, 0.25, 0.26, lw=1.0)
ax.text(0.50, 0.96, 'leased frame write over NVMe-oF/RDMA',
        ha='center', fontsize=7.2, color='#1f5fa9')
save(fig, 'write-path.pdf')

# --------------------------------------------------------------- recovery
fig, ax = canvas(7.1, 1.75)
boxes = [
    (0.11, 'Owner root\nrecord and sealed\nfrontier', GREY),
    (0.33, 'Validate WAL\nframes, discard\ntorn tail', GREY),
    (0.55, 'Coordinator\ncontrol region,\nsnapshot and cut', BLUE),
    (0.76, 'Merge owner\nWAL streams in\nversion order', BLUE),
]
for x, text, color in boxes:
    box(ax, x, 0.60, 0.18, 0.46, text, fc=color, fs=7.8)
box(ax, 0.94, 0.60, 0.12, 0.34, 'Apply\nand serve', fc=GREEN, fs=7.5)
for x1, x2 in ((0.20, 0.24), (0.42, 0.46), (0.64, 0.67), (0.85, 0.88)):
    arrow(ax, x1, 0.60, x2, 0.60, lw=0.9)
ax.text(0.50, 0.20, 'Seal clean files after data and directory metadata are synced; keep a contiguous acknowledged prefix.',
        ha='center', fontsize=7.2, color='#555555')
save(fig, 'recovery.pdf')

# -------------------------------------------------------------- relocation
fig, ax = canvas(7.1, 1.75)
stages = [
    (0.13, 'Scan index\ncopy live values\ninto current generation', GREY),
    (0.38, 'Wait for owner\ndurability at\npass cut', BLUE),
    (0.63, 'Compare-and-set\nre-point index,\npersist cut', BLUE),
    (0.87, 'Retire sealed\nfiles below the\nsafe watermark', GREEN),
]
for x, text, color in stages:
    box(ax, x, 0.60, 0.22, 0.46, text, fc=color, fs=7.8)
for x1, x2 in ((0.24, 0.27), (0.49, 0.52), (0.74, 0.76)):
    arrow(ax, x1, 0.60, x2, 0.60, lw=0.9)
ax.text(0.50, 0.18, 'Safe watermark = min(garbage-collection watermark, read-view witness); a failed pass retires nothing.',
        ha='center', fontsize=7.2, color='#555555')
ax.text(0.50, 0.92, 'Background relocation', ha='center', fontsize=8.0, fontweight='bold')
save(fig, 'relocation.pdf')
print('wrote readable write-path, recovery and relocation diagrams')
