#!/usr/bin/env python3
"""Generate every evaluation figure from data/.

Run from the paper directory, after plots/extract_campaign.py:

    python3 plots/make_figures.py

It writes line charts as vector PDFs into figures/ and then runs
plots/make_numbers.py, which writes the numbers of the text into data/. Every
panel says its better direction above its top-left corner.

The store comparison at 4 KiB is drawn from data/comparison-4k-rows.json
(written by plots/extract_store4k.py): reads and overwrites over the callers,
random against grouped batches, and single-node against distributed TideHunter.
A store without a row is a gap, never zero.
"""

from __future__ import annotations

import json
from pathlib import Path

import matplotlib
import numpy as np

matplotlib.use("Agg")
import matplotlib.pyplot as plt
from matplotlib.lines import Line2D
from matplotlib.ticker import (FuncFormatter, LogLocator, MaxNLocator, NullFormatter,
                               NullLocator)

import make_numbers

ROOT = Path(__file__).resolve().parents[1]
DATA = ROOT / "data"
FIGURES = ROOT / "figures"

# One style for every figure: a system keeps its colour and marker everywhere.
# Blue filled circles against orange open squares stay apart in greyscale and
# for colour-blind readers (Okabe-Ito colours).
COLORS = {"distributed": "#0072B2", "single-node": "#E69F00"}
MARKERS = {"distributed": "o", "single-node": "s"}
FACES = {"distributed": "#0072B2", "single-node": "white"}
LABELS = {"distributed": "Distributed", "single-node": "Single-node"}
ARMS = ("distributed", "single-node")
SIZES = (1024, 4096, 16384)
# Figure widths in inches: the text width and one column of the USENIX format.
FULL, COLUMN = 7.0, 3.3

READ_NAMES = [
    "read-c1", "read-c4", "read-c8", "read-c16", "sweep-read-c64", "sweep-read-c256",
]
WRITE_NAMES = ["write-c1", "write-c8", "write-c16", "sweep-write-c64"]
MIX_NAMES = ["mix50-c8", "mix50-c16"]
OPERATIONS = [("Reads", READ_NAMES), ("Writes", WRITE_NAMES), ("50/50 mix", MIX_NAMES)]

HIGHER, LOWER = "↑ higher is better", "↓ lower is better"
SOONER = "← sooner is better"

# The captions are set in 9 pt; the figures are included at their own size.
plt.rcParams.update({
    # The diagrams are set in Arial (Liberation Sans): the plots use it too.
    "font.family": "sans-serif",
    "font.sans-serif": ["Liberation Sans", "Arial", "DejaVu Sans"],
    "font.size": 8.0,
    "axes.labelsize": 8.0,
    "axes.titlesize": 8.5,
    "legend.fontsize": 8.0,
    "xtick.labelsize": 7.5,
    "ytick.labelsize": 7.5,
    "pdf.fonttype": 42,
    "ps.fonttype": 42,
    "axes.spines.top": False,
    "axes.spines.right": False,
    "axes.grid": True,
    "grid.alpha": 0.25,
    "grid.linewidth": 0.5,
    "lines.linewidth": 1.2,
    "lines.markersize": 4.0,
    "figure.constrained_layout.use": True,
})


def load(name: str):
    return json.loads((DATA / name).read_text())


def index(rows: list, value_size: int) -> dict:
    return {r["workload"]: r for r in rows if r["value_size"] == value_size}


def size_label(value_size: int) -> str:
    return f"{value_size // 1024} KiB"


def arm_style(arm: str, linestyle: str = "-") -> dict:
    return {"color": COLORS[arm], "marker": MARKERS[arm], "markerfacecolor": FACES[arm],
            "linestyle": linestyle}


def plain_log(axis):
    """Plain-number labels on a log axis; more ticks when the range is narrow."""
    low, high = axis.get_view_interval()
    if high / low > 200:
        subs = (1,)
    elif high / low > 5:
        subs = (1, 2, 5)
    else:
        subs = (1, 1.5, 2, 3, 5, 7)
    axis.set_major_locator(LogLocator(base=10, subs=subs))
    axis.set_major_formatter(FuncFormatter(lambda v, _: f"{v:g}"))
    axis.set_minor_formatter(NullFormatter())


def category_axis(ax, ticks: list, label: str | None):
    ax.set_xscale("log", base=2)
    ax.set_xticks(ticks)
    ax.set_xticklabels([str(t) for t in ticks])
    ax.xaxis.set_minor_locator(NullLocator())
    if label:
        ax.set_xlabel(label)


def better(ax, note: str):
    """The panel's better direction: above its top-left corner, clear of the data."""
    ax.annotate(note, xy=(0, 1), xycoords="axes fraction", xytext=(0, 1.5),
                textcoords="offset points", ha="left", va="bottom", fontsize=7,
                color="0.2", annotation_clip=False)


def save(fig, name: str):
    fig.savefig(FIGURES / name, pad_inches=0.02)
    plt.close(fig)
    print(f"wrote {FIGURES / name}")


def figure_legend(fig, handles: list, ncol: int):
    fig.legend(handles=handles, loc="outside upper center", ncol=ncol, frameon=False)


def arm_handles(linestyle: str = "-") -> list:
    return [Line2D([0], [0], label=LABELS[a], **arm_style(a, linestyle)) for a in ARMS]


def scaling_grid(rows_of: dict, series: list, scale: float, ylabel: str, name: str,
                 extra: list, note: str):
    """Value sizes in rows, operations in columns; callers on a shared x axis."""
    fig, axes = plt.subplots(3, 3, figsize=(FULL, 4.3), sharex="col", sharey="row")
    for i, size in enumerate(SIZES):
        for j, (title, names) in enumerate(OPERATIONS):
            ax = axes[i, j]
            # Every value size of a column shares one x axis and so one tick set.
            ticks = sorted({r["callers"] for arm in ARMS for r in rows_of[arm]
                            if r["workload"] in names})
            for arm in ARMS:
                rows = index(rows_of[arm], size)
                points = [rows[n] for n in names if n in rows]
                x = [p["callers"] for p in points]
                for metric, linestyle in series:
                    ax.plot(x, [p[metric] / scale for p in points],
                            **arm_style(arm, linestyle))
            category_axis(ax, ticks, "Callers" if i == 2 else None)
            ax.set_yscale("log")
            better(ax, note)
            if i == 0:
                # Above the direction note.
                ax.set_title(title, pad=13)
            if j == 0:
                ax.set_ylabel(f"{size_label(size)}\n{ylabel}")
        plain_log(axes[i, 0].yaxis)
    figure_legend(fig, arm_handles() + extra, 2 + len(extra))
    save(fig, name)


def plot_scaling(rows_of: dict):
    scaling_grid(rows_of, [("calls_per_second", "-")], 1000,
                 "kops/s (log)", "eval-throughput.pdf", [], HIGHER)
    scaling_grid(rows_of, [("p50_micros", "-"), ("p99_micros", "--"), ("p999_micros", ":")],
                 1, "latency, µs (log)", "eval-latency.pdf",
                 [Line2D([0], [0], color="0.3", label="p50"),
                  Line2D([0], [0], color="0.3", linestyle="--", label="p99"),
                  Line2D([0], [0], color="0.3", linestyle=":", label="p99.9")], LOWER)


def size_lines(ax, rows: list, workload: str, metric: str, scale: float, **style):
    ax.plot([s // 1024 for s in SIZES],
            [index(rows, s)[workload][metric] / scale for s in SIZES], **style)


def plot_batches(rows_of: dict, single_batch_reads: list):
    fig = plt.figure(figsize=(FULL, 3.5))
    # One subfigure per operation, so its name is a row title, not part of a label.
    parts = fig.subfigures(2, 1)
    columns = [("keys_per_second", "kkeys/s (log)", 1000, HIGHER),
               ("p50_micros", "p50 per call, µs (log)", 1, LOWER),
               ("p99_micros", "p99 per call, µs (log)", 1, LOWER),
               ("p999_micros", "p99.9 per call, µs (log)", 1, LOWER)]
    for i, (kind, one, many) in enumerate([
        ("Writes", "write-c16", "write-batch-k16-c16"),
        ("Reads", "read-c16", "read-batch-k16-c16"),
    ]):
        parts[i].suptitle(kind, fontsize=8.5)
        for ax, (metric, ylabel, scale, note) in zip(parts[i].subplots(1, len(columns)),
                                                     columns):
            for arm in ARMS:
                batched = rows_of[arm]
                if arm == "single-node" and many == "read-batch-k16-c16":
                    batched = single_batch_reads
                size_lines(ax, batched, many, metric, scale, **arm_style(arm))
                size_lines(ax, rows_of[arm], one, metric, scale, **arm_style(arm, "--"))
            category_axis(ax, [s // 1024 for s in SIZES],
                          "Value size (KiB)" if i == 1 else None)
            ax.set_yscale("log")
            plain_log(ax.yaxis)
            better(ax, note)
            ax.set_ylabel(ylabel)
    figure_legend(fig, arm_handles() + [
        Line2D([0], [0], color="0.3", label="16 keys per call"),
        Line2D([0], [0], color="0.3", linestyle="--", label="1 key per call"),
    ], 4)
    save(fig, "eval-batches.pdf")


def plot_owner_scaling(data: dict):
    """Keys per second over the number of owners, one row per value size; bars
    are the repeats, the line their median, the dotted line linear growth from
    one owner."""
    sizes = sorted({f["value_size"] for f in data["fleets"]})
    fig, grid = plt.subplots(len(sizes), 2, figsize=(COLUMN, 0.55 + 1.25 * len(sizes)),
                             sharex=True, squeeze=False)
    owners = [1, 3, 5]
    blue = COLORS["distributed"]
    series = [("batches, 16 callers", "batch-k16-c16", "-", blue),
              ("single keys, 64 callers", "c64", "--", "white")]
    ringed = False
    for row, (axes, size) in enumerate(zip(grid, sizes)):
        fleets = sorted((f for f in data["fleets"] if f["value_size"] == size),
                        key=lambda f: f["owners"])
        for ax, (title, kind) in zip(axes, (("Reads", "read"), ("Writes", "write"))):
            for _, suffix, linestyle, face in series:
                name = f"{kind}-{suffix}"
                x = [f["owners"] for f in fleets]
                runs = [[r["keys_per_second"] / 1000 for r in f["workloads"][name]["runs"]]
                        for f in fleets]
                medians = [float(np.median(r)) for r in runs]
                ax.plot(x, medians, color=blue, marker="o", markerfacecolor=face,
                        linestyle=linestyle)
                for at, values in zip(x, runs):
                    ax.plot([at] * len(values), values, linestyle="none", marker="_",
                            markersize=8, color="0.15", zorder=3)
                # Ringed where the callers were often outside calls: the owners
                # alone may not set the rate there.
                for at, median, f in zip(x, medians, fleets):
                    if np.median([r["in_call"] for r in f["workloads"][name]["runs"]]) < 0.85:
                        ax.plot([at], [median], **CLIENT_LIMITED)
                        ringed = True
                ax.plot(owners, [medians[0] * n for n in owners], color="0.55",
                        linestyle=":", linewidth=1.0)
            if row == 0:
                ax.set_title(title, pad=11)
            if row == len(sizes) - 1:
                ax.set_xlabel("Owners")
            ax.set_xticks(owners)
            ax.set_xlim(0.6, 5.4)
            ax.set_ylim(bottom=0)
            ax.yaxis.set_major_locator(MaxNLocator(5))
            better(ax, HIGHER)
        axes[0].set_ylabel(f"{size_label(size)}\nkkeys/s")
    handles = [Line2D([0], [0], color=blue, marker="o", markerfacecolor=face,
                      linestyle=linestyle, label=label)
               for label, _, linestyle, face in series]
    handles.append(Line2D([0], [0], color="0.55", linestyle=":", label="linear from one owner"))
    if ringed:
        handles.append(Line2D([0], [0], label="callers in calls below 85%", **CLIENT_LIMITED))
    figure_legend(fig, handles, 2)
    save(fig, "eval-scaling.pdf")


def plot_queues(data: dict):
    """One owner's read rate over its I/O queues; crosses mark single runs."""
    fig, ax = plt.subplots(figsize=(COLUMN, 1.8))
    blue = COLORS["distributed"]
    queues = sorted({r["io_queues"] for r in data["rows"]})
    single = False
    for label, workload, linestyle, face in (
            ("batches, 16 callers", "read-batch-k16-c16", "-", blue),
            ("single keys, 64 callers", "read-c64", "--", "white")):
        runs = [[r["keys_per_second"] / 1000 for r in data["rows"]
                 if r["workload"] == workload and r["io_queues"] == q] for q in queues]
        ax.plot(queues, [float(np.median(v)) for v in runs], color=blue, marker="o",
                markerfacecolor=face, linestyle=linestyle, label=label)
        for at, values in zip(queues, runs):
            if len(values) == 1:
                ax.plot([at], values, linestyle="none", marker="x", color="0.15", zorder=3)
                single = True
            else:
                ax.plot([at] * len(values), values, linestyle="none", marker="_",
                        markersize=8, color="0.15", zorder=3)
    ax.set_xticks(queues)
    ax.set_xlim(2, 18)
    ax.set_ylim(0, 1.12 * max(r["keys_per_second"] for r in data["rows"]) / 1000)
    ax.set_xlabel("I/O queues per owner")
    ax.set_ylabel("kkeys/s")
    better(ax, HIGHER)
    handles, _ = ax.get_legend_handles_labels()
    if single:
        handles.append(Line2D([0], [0], linestyle="none", marker="x", color="0.15",
                              label="one run"))
    figure_legend(fig, handles, 2)
    save(fig, "eval-queues.pdf")


def plot_after_write(rows_of: dict):
    fig, axes = plt.subplots(1, 3, figsize=(FULL, 2.0))
    columns = [("calls_per_second", "kops/s", 1000, HIGHER),
               ("p50_micros", "p50 latency, µs", 1, LOWER),
               ("p99_micros", "p99 latency, µs", 1, LOWER)]
    for ax, (metric, ylabel, scale, note) in zip(axes, columns):
        for arm in ARMS:
            size_lines(ax, rows_of[arm], "read-c16", metric, scale, **arm_style(arm))
            size_lines(ax, rows_of[arm], "read-c16-post", metric, scale,
                       **arm_style(arm, ":"))
        category_axis(ax, [s // 1024 for s in SIZES], "Value size (KiB)")
        # From zero, so a change of a few percent does not look large.
        ax.set_ylim(bottom=0)
        better(ax, note)
        ax.set_ylabel(ylabel)
    figure_legend(fig, arm_handles() + [
        Line2D([0], [0], color="0.3", label="before writes"),
        Line2D([0], [0], color="0.3", linestyle=":", label="after writes"),
    ], 4)
    save(fig, "eval-after-write.pdf")


def plot_write_setting(before_rows: list, after_rows: list):
    """Distributed overwrites over the callers with in-capsule sizes of 4 and 16 KiB."""
    fig = plt.figure(figsize=(FULL, 3.1))
    parts = fig.subfigures(2, 1)
    columns = [("calls_per_second", "kops/s", 1000, HIGHER),
               ("p50_micros", "p50 latency, µs", 1, LOWER),
               ("p99_micros", "p99 latency, µs", 1, LOWER)]
    series = [("In-capsule 16 KiB", after_rows, arm_style("distributed")),
              ("In-capsule 4 KiB (kernel default)", before_rows,
               {"color": "#56B4E9", "marker": "^", "markerfacecolor": "white",
                "linestyle": "--"})]
    for i, size in enumerate((4096, 16384)):
        after = index(after_rows, size)
        names = [n for n in WRITE_NAMES if n in after]
        callers = [after[n]["callers"] for n in names]
        parts[i].suptitle(f"{size_label(size)} values", fontsize=8.5)
        axes = parts[i].subplots(1, 3)
        for ax, (metric, ylabel, scale, note) in zip(axes, columns):
            for label, rows, style in series:
                picked = index(rows, size)
                ax.plot(callers, [picked[n][metric] / scale for n in names],
                        label=label, **style)
            category_axis(ax, callers, "Callers" if i == 1 else None)
            ax.set_ylim(bottom=0)
            better(ax, note)
            ax.set_ylabel(ylabel)
    handles, _ = axes[0].get_legend_handles_labels()
    figure_legend(fig, handles, 2)
    save(fig, "eval-write-setting.pdf")


def plot_fabric(rows: list):
    """Bytes sent over the network per value byte written, distributed."""
    fig, ax = plt.subplots(figsize=(COLUMN, 2.1))
    better(ax, LOWER)
    blue = COLORS["distributed"]
    series = [("1 caller", "write-c1", "-", "o", blue),
              ("16 callers", "write-c16", "--", "o", "white"),
              ("16 callers, batches of 16", "write-batch-k16-c16", ":", "D", blue)]
    for label, workload, linestyle, marker, face in series:
        values = []
        for size in SIZES:
            row = index(rows, size)[workload]
            values.append(row["fabric_write_bytes"] / row["value_bytes_written"])
        ax.plot([s // 1024 for s in SIZES], values, label=label, color=blue,
                linestyle=linestyle, marker=marker, markerfacecolor=face)
    ax.axhline(1, color="0.5", linewidth=0.8)
    category_axis(ax, [s // 1024 for s in SIZES], "Value size (KiB)")
    ax.set_ylim(bottom=0)
    ax.set_ylabel("bytes sent per value byte")
    ax.legend(frameon=False)
    save(fig, "eval-fabric.pdf")


def restore_minutes(run: dict, elapsed_s: float) -> float:
    """Minutes since the restore started; samples count from before the input copy."""
    return (elapsed_s - run["input_copy_s"]) / 60


def inserted_points(run: dict) -> list:
    """(minutes, million objects written) up to the end of insertion."""
    end = run["milestones_s"]["PHASE_READER:object_ingest_done"]
    points = [(0.0, 0.0)]
    for sample in run["samples"]:
        minutes = restore_minutes(run, sample["elapsed_s"])
        if 0 < sample["objects_inserted"] < run["objects"] and minutes < end / 60:
            points.append((minutes, sample["objects_inserted"] / 1e6))
    points.append((end / 60, run["objects"] / 1e6))
    return points


def verified_points(run: dict) -> list:
    """(minutes, million objects verified) over strict verification."""
    milestones = run["milestones_s"]
    start, end = milestones["PHASE_VERIFY:start"] / 60, milestones["PHASE_VERIFY:done"] / 60
    points = [(start, 0.0)]
    for sample in run["samples"]:
        minutes = restore_minutes(run, sample["elapsed_s"])
        if sample["verify_objects"] and start < minutes < end:
            points.append((minutes, sample["verify_objects"] / 1e6))
    points.append((end, run["objects"] / 1e6))
    return points


def insertion_rate_points(run: dict) -> list:
    """(minutes, million objects/s) between consecutive progress samples."""
    copy_s = run["input_copy_s"]
    end_s = copy_s + run["milestones_s"]["PHASE_READER:object_ingest_done"]
    points = []
    for prev, cur in zip(run["samples"], run["samples"][1:]):
        inserted = cur["objects_inserted"] - prev["objects_inserted"]
        start = max(prev["elapsed_s"], copy_s)
        stop = min(cur["elapsed_s"], end_s)
        if inserted > 0 and stop > start:
            points.append((restore_minutes(run, (start + stop) / 2),
                           inserted / (stop - start) / 1e6))
    # The first and last intervals are partial and would show a false dip.
    return points[1:-1]


def verification_rate_points(run: dict) -> list:
    return [(restore_minutes(run, s["elapsed_s"]), s["verify_rate_objects_s"] / 1e6)
            for s in run["samples"]
            if s["verify_objects"] and s["verify_rate_objects_s"] is not None]


def plot_sui_restore(runs: list):
    fig, axes = plt.subplots(2, 2, figsize=(FULL, 2.9), sharex=True)
    panels = [
        (axes[0, 0], inserted_points, "written (M)", SOONER),
        (axes[0, 1], insertion_rate_points, "write rate (M/s)", HIGHER),
        (axes[1, 0], verified_points, "verified (M)", SOONER),
        (axes[1, 1], verification_rate_points, "verify rate (M/s)", HIGHER),
    ]
    for ax, series, ylabel, note in panels:
        for run in runs:
            points = series(run)
            ax.plot([p[0] for p in points], [p[1] for p in points],
                    markersize=3.0, **arm_style(run["arm"]))
        ax.set_xlim(0, 42)
        # Room above the highest point, so its marker is not cut.
        ax.set_ylim(0, 1.12 * max(p[1] for run in runs for p in series(run)))
        ax.set_ylabel(ylabel)
        if note:
            better(ax, note)
    for ax in axes[1]:
        ax.set_xlabel("Restore time (min)")
    figure_legend(fig, arm_handles(), 2)
    save(fig, "eval-sui-restore.pdf")


CLIENT_LIMITED = {"linestyle": "none", "marker": "o", "markersize": 10.0,
                  "markerfacecolor": "none", "markeredgecolor": "0.15",
                  "markeredgewidth": 0.8, "zorder": 4,
                  "clip_on": False}


# Store comparison at 4 KiB: series -> label, colour, marker, face, line. A store
# keeps its colour (Okabe-Ito); its variants differ by fill and line.
BLUE, ORANGE = COLORS["distributed"], COLORS["single-node"]
STORES_4K = {
    "th-rdma": ("Distributed TideHunter (RDMA)", BLUE, "o", BLUE, "-"),
    "th-rdma-reloc": ("Distributed TideHunter (RDMA)", BLUE, "o", BLUE, "-"),
    "th-tcp": ("Distributed TideHunter (TCP)", BLUE, "s", "white", "--"),
    "th-tcp-fq": ("Distributed TideHunter (TCP, fair queuing)", BLUE, "d", "white", ":"),
    "th-single": ("Single-node TideHunter (reference)", ORANGE, "s", "white", "-"),
    "th-pagecache": ("TideHunter from page cache, 205 GiB per server", BLUE, "h",
                     "white", "-"),
    "valkey": ("Valkey (RDMA)", "#009E73", "^", "#009E73", "-"),
    "kvrocks": ("Kvrocks", "#CC79A7", "D", "#CC79A7", "-"),
    "kvrocks-blob": ("Kvrocks, value files", "#CC79A7", "D", "white", "--"),
    "tikv": ("TiKV", "#000000", "X", "#000000", "-"),
    "aerospike": ("Aerospike", "#56B4E9", "P", "#56B4E9", "-"),
    "garnet": ("Garnet", "#D55E00", "v", "#D55E00", "-"),
}
ALL_4K = ("th-rdma", "th-tcp", "th-tcp-fq", "th-single", "valkey", "kvrocks",
          "kvrocks-blob", "tikv", "aerospike", "garnet")
CALLERS_4K, BATCHES_4K = (1, 16, 32, 64), (4, 16, 32, 64)
WRITE_GUARANTEES = (
    ("page cache", ("th-rdma", "th-tcp", "th-tcp-fq", "th-single", "kvrocks",
                    "kvrocks-blob")),
    ("process memory", ("aerospike", "garnet")),
    ("synced each second", ("valkey",)),
    ("synced log", ("tikv",)),
)
STARS = {"linestyle": "none", "marker": "*", "markersize": 8.0, "color": ORANGE}
# Rounds further apart than this share of their median are drawn as a bar.
SPREAD = 0.05


def label_4k(store: make_numbers.Store4k, series: str) -> str:
    label = STORES_4K[series][0]
    if series == "th-tcp" and store.provisional(series):
        label += ", provisional"
    if series.startswith("th-rdma") and store.mixed_engines(series):
        label += ", two runs"
    return label


def ring(ax, x: float, y: float, row: dict):
    if row["client_share"] < 0.95:
        ax.plot([x], [y], **{**CLIENT_LIMITED, "markersize": 8.0})


def line_4k(ax, x: list, rows: list, metric: str, scale: float, series: str, **over):
    """One series over categories; a missing row leaves a gap."""
    _, color, marker, face, style = STORES_4K[series]
    y = [r[metric] * scale if r else np.nan for r in rows]
    if all(np.isnan(y)):
        return
    ax.plot(x, y, color=color, marker=marker, markerfacecolor=face,
            linestyle=over.get("linestyle", style))
    for at, value, row in zip(x, y, rows):
        if not row:
            continue
        low, high = (row["calls_per_s_min"] * row["batch"], row["calls_per_s_max"] * row["batch"]
                     ) if metric == "values_per_s" else (row[f"{metric}_min"], row[f"{metric}_max"])
        if high - low > SPREAD * row[metric]:
            ax.errorbar([at], [value], yerr=[[value - low * scale], [high * scale - value]],
                        fmt="none", ecolor=color, elinewidth=0.9, capsize=2.0)
        ring(ax, at, value, row)


def panel_4k(ax, ticks: tuple, xlabel: str | None, note: str, title: str | None = None):
    category_axis(ax, list(ticks), xlabel)
    ax.set_xlim(ticks[0] / 1.4, ticks[-1] * 1.4)
    if title:
        ax.set_title(title, pad=11)
    better(ax, note)


def log_axis(ax):
    ax.set_yscale("log")
    plain_log(ax.yaxis)


def legend_4k(fig, store: make_numbers.Store4k, series: tuple, extra: tuple = (), ncol: int = 3):
    handles = []
    for s in series:
        _, color, marker, face, style = STORES_4K[s]
        present = any(r["series"] == s for r in store.rows)
        handles.append(Line2D([0], [0], color=color, marker=marker, markerfacecolor=face,
                              linestyle=style,
                              label=label_4k(store, s) + ("" if present else ": not yet")))
    handles.append(Line2D([0], [0], label="client below 95% inside calls",
                          **{**CLIENT_LIMITED, "markersize": 8.0}))
    figure_legend(fig, handles + list(extra), ncol)


def plot_4k_reads(store: make_numbers.Store4k):
    fig, axes = plt.subplots(1, 3, figsize=(FULL, 3.0))
    for ax, (metric, scale, title, note) in zip(axes, (
            ("calls_per_s", 1e-3, "thousand reads per second", HIGHER),
            ("p50_us", 1, "median latency (µs)", LOWER),
            ("p99_us", 1, "99th percentile (µs)", LOWER))):
        for s in ALL_4K:
            rows = [store.get(s, f"read-c{c}", "callers") for c in CALLERS_4K]
            line_4k(ax, list(CALLERS_4K), rows, metric, scale, s)
        panel_4k(ax, CALLERS_4K, "callers", note, title)
        if metric == "calls_per_s":
            ax.set_ylim(bottom=0)
        else:
            log_axis(ax)
    legend_4k(fig, store, ALL_4K)
    save(fig, "eval-4k-reads.pdf")


def plot_4k_writes(store: make_numbers.Store4k):
    metrics = (("calls_per_s", 1e-3, "thousand writes per second", HIGHER),
               ("p50_us", 1, "median (µs)", LOWER),
               ("p99_us", 1, "99th percentile (µs)", LOWER),
               ("p999_us", 1, "99.9th percentile (µs)", LOWER))
    fig, axes = plt.subplots(len(metrics), len(WRITE_GUARANTEES), figsize=(FULL, 7.6),
                             sharey="row", gridspec_kw={"width_ratios": [1.3, 1, 1, 1]})
    for j, (guarantee, series) in enumerate(WRITE_GUARANTEES):
        for i, (metric, scale, ylabel, note) in enumerate(metrics):
            ax = axes[i][j]
            for s in series:
                rows = [store.get(s, f"write-c{c}", "callers") for c in CALLERS_4K]
                line_4k(ax, list(CALLERS_4K), rows, metric, scale, s)
            panel_4k(ax, CALLERS_4K, "callers" if i == len(metrics) - 1 else None, note,
                     guarantee if i == 0 else None)
            if j == 0:
                ax.set_ylabel(ylabel)
            if i:
                log_axis(ax)
            if not ax.lines:
                ax.text(0.5, 0.5, "not yet", transform=ax.transAxes, ha="center", color="0.45")
    axes[0][0].set_ylim(bottom=0)
    legend_4k(fig, store, tuple(s for _, group in WRITE_GUARANTEES for s in group))
    save(fig, "eval-4k-writes.pdf")


def plot_4k_batches(store: make_numbers.Store4k):
    grouped_run = store.grouped_tidehunter()
    series = (grouped_run, "th-tcp", "kvrocks", "kvrocks-blob", "aerospike", "garnet",
              "valkey", "tikv")
    fig, axes = plt.subplots(2, 4, figsize=(FULL, 4.2), sharey=True)
    for ax, s in zip(axes.flat, series):
        for grouped, style in (("b", "-"), ("g", "--")):
            rows = [store.get(s, f"read-c16-{grouped}{n}", "grouped") for n in BATCHES_4K]
            line_4k(ax, list(BATCHES_4K), rows, "values_per_s", 1e-3, s, linestyle=style)
            if s == "th-tcp":
                fq = [store.get("th-tcp-fq", f"read-c16-{grouped}{n}", "grouped")
                      for n in BATCHES_4K]
                line_4k(ax, list(BATCHES_4K), fq, "values_per_s", 1e-3, "th-tcp-fq")
        title = STORES_4K[s][0].replace("Distributed ", "")
        if s.startswith("th-rdma"):
            for grouped, style in (("b", "-"), ("g", "--")):
                cached = [store.get("th-pagecache", f"read-c16-{grouped}{n}", "grouped")
                          for n in BATCHES_4K]
                line_4k(ax, list(BATCHES_4K), cached, "values_per_s", 1e-3, "th-pagecache",
                        linestyle=style)
            if store.provisional(s):
                title = "TideHunter (RDMA), provisional"
        panel_4k(ax, BATCHES_4K, "values per call", HIGHER, title)
        if not ax.lines:
            ax.text(0.5, 0.5, "not yet", transform=ax.transAxes, ha="center", color="0.45")
    axes[0][0].set_ylim(bottom=0)
    for ax in axes[:, 0]:
        ax.set_ylabel("thousand values per second")
    cached = any(r["series"] == "th-pagecache" for r in store.rows)
    figure_legend(fig, [Line2D([0], [0], color="0.3", label="random keys"),
                        Line2D([0], [0], color="0.3", linestyle="--",
                               label="keys written together"),
                        Line2D([0], [0], label="client below 95% inside calls",
                               **{**CLIENT_LIMITED, "markersize": 8.0}),
                        Line2D([0], [0], linestyle="none", marker="o", color=BLUE,
                               label="TideHunter mostly from SSD, 120 GiB in total"),
                        Line2D([0], [0], linestyle="none", marker="h", color=BLUE,
                               markerfacecolor="white",
                               label=STORES_4K["th-pagecache"][0]
                               + ("" if cached else ": not yet"))], 2)
    save(fig, "eval-4k-batches.pdf")


def plot_4k_single(store: make_numbers.Store4k):
    series = ("th-rdma", "th-tcp", "th-tcp-fq", "th-single")
    fig, axes = plt.subplots(2, 3, figsize=(FULL, 4.4))
    for row_axes, op in zip(axes, ("read", "write")):
        for ax, metric, scale, title, note in (
                (row_axes[0], "calls_per_s", 1e-3, f"thousand {op}s per second", HIGHER),
                (row_axes[1], "p50_us", 1, f"median {op} latency (µs)", LOWER)):
            for s in series:
                rows = [store.get(s, f"{op}-c{c}", "callers") for c in CALLERS_4K]
                line_4k(ax, list(CALLERS_4K), rows, metric, scale, s)
            panel_4k(ax, CALLERS_4K, "callers", note, title)
    for ax, kind, title in ((axes[0][2], "b", "random batches (thousand values/s)"),
                            (axes[1][2], "g", "grouped batches (thousand values/s)")):
        for s in series:
            # Random and grouped batches come from the same run, so they compare.
            own = store.grouped_tidehunter() if s == "th-rdma" else s
            rows = [store.get(own, f"read-c16-{kind}{n}", "grouped") for n in BATCHES_4K]
            line_4k(ax, list(BATCHES_4K), rows, "values_per_s", 1e-3, own)
        # 16 reader threads ran for 16 and 64 values only: points, no line.
        for n in BATCHES_4K:
            row = store.get("th-single", f"read-c16-{kind}{n}-w16", "grouped")
            if row:
                ax.plot([n], [row["values_per_s"] / 1e3], **STARS)
                ring(ax, n, row["values_per_s"] / 1e3, row)
        panel_4k(ax, BATCHES_4K, "values per call", HIGHER, title)
    for ax in axes.flat:
        ax.set_ylim(bottom=0)
    legend_4k(fig, store, series,
              (Line2D([0], [0], label="single node, 16 reader threads", **STARS),), ncol=2)
    save(fig, "eval-4k-single.pdf")


def main() -> int:
    FIGURES.mkdir(exist_ok=True)
    dist, single, setting = load("w1-rows.json"), load("w3-rows.json"), load("wc-rows.json")
    rows_of = {"distributed": dist, "single-node": single}
    # A single-node series that reads the keys of a batch in parallel replaces the
    # sequential one in the batched-read panels when its rows are present.
    parallel = DATA / "batch-parallel-rows.json"
    single_batch_reads = load(parallel.name) if parallel.exists() else single
    plot_scaling(rows_of)
    plot_batches(rows_of, single_batch_reads)
    plot_after_write(rows_of)
    plot_write_setting(dist, setting)
    plot_fabric(dist)
    plot_sui_restore(load("restores.json"))
    plot_owner_scaling(load("scaling-rows.json"))
    plot_queues(load("queue-rows.json"))
    store = make_numbers.Store4k(load("comparison-4k-rows.json"))
    plot_4k_reads(store)
    plot_4k_writes(store)
    plot_4k_batches(store)
    plot_4k_single(store)
    return make_numbers.main()


if __name__ == "__main__":
    raise SystemExit(main())
