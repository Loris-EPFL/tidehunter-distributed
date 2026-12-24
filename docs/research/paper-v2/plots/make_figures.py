#!/usr/bin/env python3
"""Generate every evaluation figure from data/.

Run from the paper directory, after plots/extract_campaign.py:

    python3 plots/make_figures.py

It writes line charts as vector PDFs into figures/ and then runs
plots/make_numbers.py, which writes the numbers of the text into data/. Every
panel says its better direction above its top-left corner.

The comparison with other stores is drawn when data/comparison-rows.json exists
(written by plots/extract_comparison.py): reads, overwrites by acknowledgement
and batched reads with 16 callers over the value size, one line per store.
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

# Comparison with other stores: a colour and a marker of its own for each, so the
# lines stay apart without colour. The two TideHunter systems keep the paper's
# colours and are drawn thicker; no other store uses a blue, orange or yellow.
TIDEHUNTER = ("distributed", "single-node")
STORES = {
    "distributed": ("Distributed TideHunter", COLORS["distributed"], "o", COLORS["distributed"]),
    "single-node": ("Single-node TideHunter (reference)", COLORS["single-node"], "s",
                    "white"),
    "valkey_rdma": ("Valkey (RDMA)", "#009E73", "^", "#009E73"),
    "valkey_tcp": ("Valkey (TCP)", "#009E73", "<", "white"),
    "garnet": ("Garnet", "#8B0000", "v", "white"),
    "kvrocks": ("Kvrocks", "#CC79A7", "D", "#CC79A7"),
    "cassandra": ("Cassandra", "#7B3294", "P", "white"),
    "tikv": ("TiKV", "#000000", "X", "#000000"),
    "foundationdb": ("FoundationDB", "#777777", "*", "white"),
}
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
    scaling_grid(rows_of, [("p50_micros", "-"), ("p99_micros", "--")], 1,
                 "latency, µs (log)", "eval-latency.pdf",
                 [Line2D([0], [0], color="0.3", label="p50"),
                  Line2D([0], [0], color="0.3", linestyle="--", label="p99")], LOWER)


def size_lines(ax, rows: list, workload: str, metric: str, scale: float, **style):
    ax.plot([s // 1024 for s in SIZES],
            [index(rows, s)[workload][metric] / scale for s in SIZES], **style)


def plot_batches(rows_of: dict, single_batch_reads: list):
    fig = plt.figure(figsize=(FULL, 3.5))
    # One subfigure per operation, so its name is a row title, not part of a label.
    parts = fig.subfigures(2, 1)
    columns = [("keys_per_second", "kkeys/s (log)", 1000, HIGHER),
               ("p50_micros", "p50 per call, µs (log)", 1, LOWER),
               ("p99_micros", "p99 per call, µs (log)", 1, LOWER)]
    for i, (kind, one, many) in enumerate([
        ("Writes", "write-c16", "write-batch-k16-c16"),
        ("Reads", "read-c16", "read-batch-k16-c16"),
    ]):
        parts[i].suptitle(kind, fontsize=8.5)
        for ax, (metric, ylabel, scale, note) in zip(parts[i].subplots(1, 3), columns):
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


def size_tick(value_size: int) -> str:
    return f"{value_size // 1024}Ki" if value_size >= 1024 else str(value_size)


CLIENT_LIMITED = {"linestyle": "none", "marker": "o", "markersize": 10.0,
                  "markerfacecolor": "none", "markeredgecolor": "0.15",
                  "markeredgewidth": 0.8, "zorder": 4,
                  "clip_on": False}


def store_width(store: str) -> dict:
    if store == "single-node":
        # A reference, not a ranked store: an in-process call with no network hop.
        return {"linewidth": 2.2, "markersize": 6.0, "zorder": 3, "linestyle": "--"}
    if store in TIDEHUNTER:
        return {"linewidth": 2.6, "markersize": 6.0, "zorder": 3}
    return {"linewidth": 1.0, "markersize": 4.0, "zorder": 2}


# Runs of a point that differ by more than this are drawn as a range.
WIDE_RANGE = 2.0
# A distributed point measured with other engine settings than the line's: not
# joined to it.
OTHER_SETTINGS = {"linestyle": "none", "marker": "o", "markersize": 6.0,
                  "markerfacecolor": "white", "markeredgecolor": COLORS["distributed"],
                  "markeredgewidth": 1.4, "zorder": 3}


def other_settings(rows: dict) -> set:
    """Keys of the distributed rows whose engine settings differ from most."""
    settings = {k: (r["io_queues"], r["queue_depth"], r["fragment_bytes"])
                for k, r in rows.items() if k[0] == "distributed" and "io_queues" in r}
    if not settings:
        return set()
    values = list(settings.values())
    usual = max(set(values), key=values.count)
    return {k for k, v in settings.items() if v != usual}


def compare_row(fig, axes, rows: dict, operation: str, ack: str | None, keys_per_call: int):
    """p50 and p99 latency, then throughput, of one operation over the value size.
    A ring marks a throughput point where the client, not the store, set the rate.
    A thin vertical line shows the range of runs that differ by more than 2x."""
    apart = other_settings(rows)
    columns = [("p50_micros", "p50, µs (log)", 1, LOWER),
               ("p99_micros", "p99, µs (log)", 1, LOWER),
               ("calls_per_second", "kkeys/s (log)" if keys_per_call > 1 else "kops/s (log)",
                keys_per_call / 1000, HIGHER)]
    ticks = [64, 256, 1024, 4096, 16384, 65536]
    for ax, (metric, ylabel, scale, note) in zip(axes, columns):
        for store, (_, color, marker, face) in STORES.items():
            mine = {k: row for k, row in rows.items()
                    if k[0] == store and k[1] == operation and (ack is None or k[2] == ack)}
            points = sorted((k[3], row[metric] * scale) for k, row in mine.items() if k not in apart)
            if points:
                ax.plot(*zip(*points), color=color, marker=marker, markerfacecolor=face,
                        **store_width(store))
            alone = [(k[3], row[metric] * scale) for k, row in mine.items() if k in apart]
            if alone:
                ax.plot(*zip(*alone), **OTHER_SETTINGS)
            for k, row in mine.items():
                low, high = row[f"{metric}_min"], row[f"{metric}_max"]
                if high > WIDE_RANGE * low:
                    ax.plot([k[3], k[3]], [low * scale, high * scale], color=color,
                            linewidth=0.8, marker="_", markersize=5.0, zorder=2)
            limited = [(size, row[metric] * scale) for (s, o, a, size), row in rows.items()
                       if metric == "calls_per_second" and s == store and o == operation
                       and (ack is None or a == ack) and row.get("client_limited")]
            if limited:
                ax.plot(*zip(*limited), **CLIENT_LIMITED)
        ax.set_xscale("log", base=2)
        ax.set_xticks(ticks)
        ax.set_xticklabels([size_tick(t) for t in ticks])
        ax.xaxis.set_minor_locator(NullLocator())
        ax.set_yscale("log")
        plain_log(ax.yaxis)
        better(ax, note)
        ax.set_ylabel(ylabel)
        ax.set_xlabel("Value size (bytes)")


def plot_comparison(data: dict):
    """Reads, overwrites by acknowledgement and batched reads of every store."""
    rows: dict = {}
    for row in data["rows"]:
        key = (row["store"], row["operation"], row["ack"], row["value_size"])
        if row["store"] not in STORES or row["operation"] not in ("read", "write", "read-batch"):
            raise ValueError(f"unknown store or operation in comparison rows: {key}")
        if key in rows:
            raise ValueError(f"duplicate comparison row: {key}")
        rows[key] = row
    handles = [Line2D([0], [0], color=color, marker=marker, markerfacecolor=face, label=label,
                      **store_width(store))
               for store, (label, color, marker, face) in STORES.items()
               if any(k[0] == store for k in rows)]
    if any(row.get("client_limited") for row in rows.values()):
        handles.append(Line2D([0], [0], label="client-limited rate", **CLIENT_LIMITED))
    for operation, name, keys in (("read", "read", 1), ("read-batch", "batch", 32)):
        fig, axes = plt.subplots(1, 3, figsize=(FULL, 2.4))
        compare_row(fig, axes, rows, operation, None, keys)
        figure_legend(fig, handles, 4)
        save(fig, f"eval-compare-{name}.pdf")
    # Only the write lines carry points measured with other engine settings.
    if any(k[1] == "write" for k in other_settings(rows)):
        handles.append(Line2D([0], [0], label="other engine settings", **OTHER_SETTINGS))
    fig = plt.figure(figsize=(FULL, 4.3))
    parts = fig.subfigures(2, 1)
    for part, ack, title in zip(parts, ("memory", "synced"),
                                ("Confirmed from memory", "Confirmed after a log sync or commit")):
        axes = part.subplots(1, 3)
        part.suptitle(title, fontsize=8.5)
        # TideHunter writes are confirmed from memory: never in the synced row.
        if ack == "synced" and any(k[0] in TIDEHUNTER and k[1:3] == ("write", ack) for k in rows):
            raise ValueError("TideHunter rows among the synced writes")
        compare_row(part, axes, rows, "write", ack, 1)
    figure_legend(fig, handles, 4)
    save(fig, "eval-compare-write.pdf")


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
    comparison = DATA / "comparison-rows.json"
    if comparison.exists():
        plot_comparison(load(comparison.name))
    return make_numbers.main()


if __name__ == "__main__":
    raise SystemExit(main())
