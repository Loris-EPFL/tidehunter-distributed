#!/usr/bin/env python3
"""Generate every evaluation figure from data/.

Run from the paper directory, after plots/extract_campaign.py:

    python3 plots/make_figures.py

It writes vector PDFs into figures/ and then runs plots/make_numbers.py, which
writes the numbers and tables of the text into tables/.
"""

from __future__ import annotations

import json
from pathlib import Path

import matplotlib
import numpy as np

matplotlib.use("Agg")
import matplotlib.pyplot as plt
from matplotlib.lines import Line2D
from matplotlib.patches import Patch
from matplotlib.ticker import FuncFormatter, LogLocator, NullFormatter, NullLocator

import make_numbers

ROOT = Path(__file__).resolve().parents[1]
DATA = ROOT / "data"
FIGURES = ROOT / "figures"

COLORS = {"distributed": "#1f77b4", "single-node": "#d95f02"}
MARKERS = {"distributed": "o", "single-node": "s"}
LABELS = {"distributed": "Distributed", "single-node": "Single-node"}
SIZES = (1024, 4096, 16384)

READ_NAMES = [
    "read-c1", "read-c4", "read-c8", "read-c16", "sweep-read-c64", "sweep-read-c256",
]
WRITE_NAMES = ["write-c1", "write-c8", "write-c16", "sweep-write-c64"]
MIX_NAMES = ["mix50-c8", "mix50-c16"]

plt.rcParams.update({
    "font.family": "DejaVu Sans",
    "font.size": 8.5,
    "axes.labelsize": 8.5,
    "axes.titlesize": 9.0,
    "legend.fontsize": 7.5,
    "xtick.labelsize": 7.5,
    "ytick.labelsize": 7.5,
    "pdf.fonttype": 42,
    "ps.fonttype": 42,
    "axes.spines.top": False,
    "axes.spines.right": False,
    "axes.grid": True,
    "grid.alpha": 0.25,
    "grid.linewidth": 0.5,
    "lines.linewidth": 1.35,
    "lines.markersize": 4.0,
    "figure.constrained_layout.use": True,
})


def load(name: str):
    return json.loads((DATA / name).read_text())


def index(rows: list, value_size: int) -> dict:
    return {r["workload"]: r for r in rows if r["value_size"] == value_size}


def size_label(value_size: int) -> str:
    return f"{value_size // 1024} KiB"


def better(ax, direction: str, x: float = 0.02, ha: str = "left"):
    """Direction-of-goodness note inside the panel."""
    arrow = "↑" if direction == "higher" else "↓"
    ax.text(x, 0.98, f"{arrow} {direction} is better", transform=ax.transAxes,
            ha=ha, va="top", fontsize=6.2, color="#222222", zorder=10,
            bbox={"facecolor": "white", "edgecolor": "none", "alpha": 0.8, "pad": 1.0})


def headroom(ax, factor: float):
    """Leave room above the data for the direction note and the value labels."""
    low, high = ax.get_ylim()
    if ax.get_yscale() == "log":
        ax.set_ylim(low, high * (high / low) ** (factor - 1.0))
    else:
        ax.set_ylim(low, high * factor)


def plain_log(axis):
    """Plain-number labels on a log axis; more ticks when the range is narrow."""
    low, high = axis.get_view_interval()
    subs = (1, 2, 5) if high / low > 5 else (1, 1.2, 1.5, 2, 3, 5, 7)
    axis.set_major_locator(LogLocator(base=10, subs=subs))
    axis.set_major_formatter(FuncFormatter(lambda v, _: f"{v:g}"))
    axis.set_minor_formatter(NullFormatter())


def save(fig, name: str):
    fig.savefig(FIGURES / name, bbox_inches="tight", pad_inches=0.03)
    plt.close(fig)
    print(f"wrote {FIGURES / name}")


def arm_legend(fig, extra=()):
    handles = [
        Line2D([0], [0], color=COLORS[a], marker=MARKERS[a], label=LABELS[a])
        for a in ("distributed", "single-node")
    ]
    fig.legend(handles=handles + list(extra), loc="outside lower center",
               ncol=2 + len(extra), frameon=False)


def plot_scaling(value_size: int, dist: dict, single: dict):
    columns = [("Reads", READ_NAMES), ("Writes (overwrites)", WRITE_NAMES),
               ("50/50 mix", MIX_NAMES)]
    fig, axes = plt.subplots(2, 3, figsize=(7.0, 4.4))
    for j, (title, names) in enumerate(columns):
        top, bottom = axes[0, j], axes[1, j]
        ticks = []
        for arm, rows in (("distributed", dist), ("single-node", single)):
            points = [rows[n] for n in names if n in rows]
            x = [p["callers"] for p in points]
            ticks = sorted(set(ticks) | set(x))
            style = {"color": COLORS[arm], "marker": MARKERS[arm], "markersize": 3.6}
            top.plot(x, [p["calls_per_second"] / 1000 for p in points], **style)
            bottom.plot(x, [p["p50_micros"] for p in points], **style)
            bottom.plot(x, [p["p99_micros"] for p in points], linestyle="--",
                        markerfacecolor="none", **style)
        top.set_title(f"{size_label(value_size)} {title}", pad=4)
        for ax in (top, bottom):
            ax.set_xscale("log")
            ax.set_xticks(ticks)
            ax.set_xticklabels([str(t) for t in ticks])
            ax.xaxis.set_minor_locator(NullLocator())
            ax.set_yscale("log")
        headroom(top, 1.22)
        headroom(bottom, 1.18)
        plain_log(top.yaxis)
        plain_log(bottom.yaxis)
        better(top, "higher")
        better(bottom, "lower")
        bottom.set_xlabel("Callers")
        top.tick_params(labelbottom=False)
    axes[0, 0].set_ylabel("Throughput (thousand ops/s)")
    axes[1, 0].set_ylabel("Latency (µs)")
    arm_legend(fig, [
        Line2D([0], [0], color="0.3", label="p50"),
        Line2D([0], [0], color="0.3", linestyle="--", label="p99"),
    ])
    save(fig, f"eval-scaling-{value_size // 1024}k.pdf")


def bar_group(ax, series: list, groups: list, width: float = 0.2):
    """series: (label, color, hatch, values); one bar per series in each group."""
    x = np.arange(len(groups))
    for i, (label, color, hatch, values) in enumerate(series):
        offset = (i - (len(series) - 1) / 2) * width
        ax.bar(x + offset, values, width, color=color, hatch=hatch, label=label,
               edgecolor="black", linewidth=0.4)
    ax.set_xticks(x)
    ax.set_xticklabels(groups)
    ax.grid(axis="x", visible=False)


def p99_marks(ax, series_p99: list, width: float = 0.2):
    n = len(series_p99)
    for i, values in enumerate(series_p99):
        offset = (i - (n - 1) / 2) * width
        ax.plot(np.arange(len(values)) + offset, values, linestyle="none",
                marker="_", markersize=9, markeredgewidth=1.6, color="black")


BATCH_SERIES = [
    ("Distributed, 1 key", "distributed", None, ""),
    ("Distributed, 16 keys", "distributed", "batch", "////"),
    ("Single-node, 1 key", "single-node", None, ""),
    ("Single-node, 16 keys", "single-node", "batch", "////"),
]


def plot_batches(dist_rows: list, single_rows: list):
    fig, axes = plt.subplots(2, 2, figsize=(7.0, 4.6))
    rows_of = {"distributed": dist_rows, "single-node": single_rows}
    groups = [size_label(s) for s in SIZES]
    for i, (kind, one, many) in enumerate([
        ("Writes", "write-c16", "write-batch-k16-c16"),
        ("Reads", "read-c16", "read-batch-k16-c16"),
    ]):
        rate, p50, p99 = [], [], []
        for label, arm, batch, hatch in BATCH_SERIES:
            picked = [index(rows_of[arm], s)[many if batch else one] for s in SIZES]
            color = COLORS[arm] if batch else matplotlib.colors.to_rgba(COLORS[arm], 0.4)
            rate.append((label, color, hatch, [p["keys_per_second"] / 1000 for p in picked]))
            p50.append((label, color, hatch, [p["p50_micros"] for p in picked]))
            p99.append([p["p99_micros"] for p in picked])
        bar_group(axes[i, 0], rate, groups)
        bar_group(axes[i, 1], p50, groups)
        p99_marks(axes[i, 1], p99)
        axes[i, 0].set_title(f"{kind}: keys per second", pad=4)
        axes[i, 1].set_title(f"{kind}: latency per call", pad=4)
        axes[i, 0].set_ylabel("Thousand keys/s")
        axes[i, 1].set_ylabel("Latency (µs, log)")
        axes[i, 1].set_yscale("log")
        headroom(axes[i, 0], 1.18)
        headroom(axes[i, 1], 1.2)
        better(axes[i, 0], "higher")
        better(axes[i, 1], "lower")
    handles, labels = axes[0, 0].get_legend_handles_labels()
    handles.append(Line2D([], [], color="black", marker="_", linestyle="none",
                          markersize=9, markeredgewidth=1.6))
    fig.legend(handles, labels + ["p99 (bar: p50)"], loc="outside lower center",
               ncol=3, frameon=False)
    save(fig, "eval-batches.pdf")


def plot_after_write(dist_rows: list, single_rows: list):
    fig, axes = plt.subplots(1, 3, figsize=(7.0, 2.6))
    rows_of = {"distributed": dist_rows, "single-node": single_rows}
    groups = [size_label(s) for s in SIZES]
    metrics = [
        ("calls_per_second", "Thousand ops/s", "Throughput", 1000, "higher"),
        ("p50_micros", "Latency (µs)", "p50 latency", 1, "lower"),
        ("p99_micros", "Latency (µs)", "p99 latency", 1, "lower"),
    ]
    for ax, (metric, ylabel, title, scale, direction) in zip(axes, metrics):
        series = []
        for arm in ("distributed", "single-node"):
            for name, when, hatch in (("read-c16", "before", ""),
                                      ("read-c16-post", "after", "////")):
                color = COLORS[arm] if hatch else matplotlib.colors.to_rgba(COLORS[arm], 0.45)
                values = [index(rows_of[arm], s)[name][metric] / scale for s in SIZES]
                series.append((f"{LABELS[arm]}, {when} writes", color, hatch, values))
        bar_group(ax, series, groups)
        ax.set_title(title, pad=4)
        ax.set_ylabel(ylabel)
        headroom(ax, 1.25)
        better(ax, direction)
    handles, labels = axes[0].get_legend_handles_labels()
    fig.legend(handles, labels, loc="outside lower center", ncol=2, frameon=False)
    save(fig, "eval-after-write.pdf")


SETTING_TESTS = [
    ("read-c1", "Read, 1 caller (control)"),
    ("write-c1", "Write, 1 caller"),
    ("write-c16", "Write, 16 callers"),
    ("mix50-c16", "50/50 mix, 16 callers"),
    ("sweep-write-c64", "Write, 64 callers"),
    ("write-batch-k16-c16", "Write batches of 16"),
]


def plot_write_setting(before_rows: list, after_rows: list):
    fig, axes = plt.subplots(2, 2, figsize=(7.0, 4.2), sharey="row")
    for i, size in enumerate((4096, 16384)):
        before, after = index(before_rows, size), index(after_rows, size)
        tests = [(n, label) for n, label in SETTING_TESTS if n in after]
        y = np.arange(len(tests))
        change = [100 * (after[n]["calls_per_second"] / before[n]["calls_per_second"] - 1)
                  for n, _ in tests]
        left, right = axes[i]
        left.barh(y, change, 0.6, color=COLORS["distributed"], edgecolor="black",
                  linewidth=0.4)
        left.axvline(0, color="black", linewidth=0.7)
        for yi, value in zip(y, change):
            left.text(value + (0.6 if value >= 0 else -0.6), yi, f"{value:+.0f}%",
                      va="center", ha="left" if value >= 0 else "right", fontsize=6.8)
        left.set_xlim(-16, 26)
        for offset, rows, alpha, label in (
                (-0.19, before, 0.4, "before"), (0.19, after, 1.0, "new setting")):
            color = matplotlib.colors.to_rgba(COLORS["distributed"], alpha)
            right.barh(y + offset, [rows[n]["p50_micros"] for n, _ in tests], 0.36,
                       color=color, edgecolor="black", linewidth=0.4, label=label)
            right.plot([rows[n]["p99_micros"] for n, _ in tests], y + offset,
                       linestyle="none", marker="|", markersize=7,
                       markeredgewidth=1.5, color="black")
        right.set_xscale("log")
        plain_log(right.xaxis)
        left.set_yticks(y)
        left.set_yticklabels([label for _, label in tests])
        left.invert_yaxis()
        left.set_title(f"{size_label(size)}: throughput change", pad=4)
        right.set_title(f"{size_label(size)}: latency", pad=4)
        for ax in (left, right):
            ax.grid(axis="y", visible=False)
    axes[1, 0].set_xlabel("Change in ops/s (%), higher is better")
    axes[1, 1].set_xlabel("Latency (µs, log), lower is better")
    fig.legend(handles=[
        Patch(facecolor=matplotlib.colors.to_rgba(COLORS["distributed"], 0.4),
              edgecolor="black", label="p50, before"),
        Patch(facecolor=COLORS["distributed"], edgecolor="black", label="p50, new setting"),
        Line2D([], [], color="black", marker="|", linestyle="none", markersize=8,
               markeredgewidth=1.5, label="p99"),
    ], loc="outside lower center", ncol=3, frameon=False)
    save(fig, "eval-write-setting.pdf")


def insertion_points(run: dict) -> list:
    """(restore minutes, million objects/s) between consecutive progress samples."""
    copy_s = run["input_copy_s"]
    end_s = copy_s + run["milestones_s"]["PHASE_READER:object_ingest_done"]
    points = []
    for prev, cur in zip(run["samples"], run["samples"][1:]):
        inserted = cur["objects_inserted"] - prev["objects_inserted"]
        start = max(prev["elapsed_s"], copy_s)
        stop = min(cur["elapsed_s"], end_s)
        if inserted > 0 and stop > start:
            points.append((((start + stop) / 2 - copy_s) / 60,
                           inserted / (stop - start) / 1e6))
    # The first and last intervals are partial and would show a false dip.
    return points[1:-1]


def verification_points(run: dict) -> list:
    return [((s["elapsed_s"] - run["input_copy_s"]) / 60, s["verify_rate_objects_s"] / 1e6)
            for s in run["samples"]
            if s["verify_objects"] and s["verify_rate_objects_s"] is not None]


def phase_minutes(run: dict) -> dict:
    m = run["milestones_s"]
    return {
        "Input copy": run["input_copy_s"] / 60,
        "Accumulation": m["PHASE_READER:accumulation_done"] / 60,
        "Object insertion": m["PHASE_READER:object_ingest_done"] / 60,
        "Backfill": (m["PHASE_BACKFILL:done"] - m["PHASE_BACKFILL:start"]) / 60,
        "Strict verification": run["verify_s"] / 60,
        "Restore, start to end": run["restore_s"] / 60,
    }


def plot_sui_restore(runs: dict):
    pair = [runs["w2-final"], runs["w2n-je"]]
    fig, (ax_phase, ax_ins, ax_ver) = plt.subplots(
        1, 3, figsize=(7.0, 2.8), gridspec_kw={"width_ratios": [1.35, 1.0, 1.0]})
    names = list(phase_minutes(pair[0]))
    y = np.arange(len(names))
    for offset, run in zip((-0.18, 0.18), pair):
        minutes = phase_minutes(run)
        ax_phase.barh(y + offset, [minutes[n] for n in names], 0.34,
                      color=COLORS[run["arm"]], edgecolor="black", linewidth=0.4)
        for yi, name in zip(y + offset, names):
            ax_phase.text(minutes[name] + 0.5, yi, f"{minutes[name]:.1f}",
                          va="center", fontsize=6.0)
    ax_phase.set_yticks(y)
    ax_phase.set_yticklabels(names)
    ax_phase.invert_yaxis()
    ax_phase.set_xlabel("Minutes, lower is better")
    ax_phase.set_xlim(0, ax_phase.get_xlim()[1] * 1.12)
    ax_phase.grid(axis="y", visible=False)
    for ax, series, ylabel in (
            (ax_ins, insertion_points, "Objects inserted\n(million/s)"),
            (ax_ver, verification_points, "Objects verified\n(million/s)")):
        for run in pair:
            points = series(run)
            ax.plot([p[0] for p in points], [p[1] for p in points],
                    color=COLORS[run["arm"]], marker=MARKERS[run["arm"]], markersize=3.0)
        ax.set_xlim(0, 40)
        ax.set_ylim(bottom=0)
        headroom(ax, 1.2)
        ax.set_xlabel("Restore time (min)")
        ax.set_ylabel(ylabel)
        better(ax, "higher")
    arm_legend(fig)
    save(fig, "eval-sui-restore.pdf")


MEMORY_STYLE = {
    "w2-glibc": ("Distributed, glibc, 8 MiB batches (failed)", "distributed", ":"),
    "w2-diag": ("Distributed, jemalloc, 8 MiB batches", "distributed", "--"),
    "w2-final": ("Distributed, jemalloc, original batches", "distributed", "-"),
    "w2n-glibc": ("Single-node, glibc", "single-node", ":"),
    "w2n-je": ("Single-node, jemalloc", "single-node", "-"),
}


def plot_sui_memory(runs: dict):
    fig, ax = plt.subplots(figsize=(7.0, 3.3))
    for run_id, (label, arm, style) in MEMORY_STYLE.items():
        run = runs[run_id]
        points = []
        for sample in run["samples"]:
            if sample["objects_inserted"] == 0 or sample["anon_bytes"] == 0:
                continue
            points.append((sample["objects_inserted"] / 1e6, sample["anon_bytes"] / 1e9))
            # Stop at the first sample after the last object was inserted.
            if sample["objects_inserted"] >= run["objects"] and not run["failure"]:
                break
        ax.plot([p[0] for p in points], [p[1] for p in points], linestyle=style,
                color=COLORS[arm], label=label)
        if run["failure"]:
            x, y = points[-1]
            ax.plot([x], [y], marker="X", markersize=8, color="#b2182b", linestyle="none")
            ax.annotate(f"out of memory: {y:.1f} GB at {x:.0f} M objects", (x, y),
                        xytext=(520, 130), textcoords="data", ha="center",
                        va="center", fontsize=7,
                        arrowprops={"arrowstyle": "->", "linewidth": 0.7})
    dumps = [h for h in runs["w2-diag"]["heap_statistics"] if h["objects"]]
    ax.plot([h["objects"] / 1e6 for h in dumps], [h["allocated_bytes"] / 1e9 for h in dumps],
            linestyle="none", marker="D", markersize=4, color="black",
            label="jemalloc live heap (distributed, heap dumps)")
    ax.set_xlabel("Objects inserted (million)")
    ax.set_ylabel("Coordinator anonymous memory (GB)")
    ax.set_xlim(0, 800)
    ax.set_ylim(0, 140)
    better(ax, "lower")
    fig.legend(loc="outside lower center", ncol=2, frameon=False)
    save(fig, "eval-sui-memory.pdf")


def main() -> int:
    FIGURES.mkdir(exist_ok=True)
    dist, single, setting = load("w1-rows.json"), load("w3-rows.json"), load("wc-rows.json")
    runs = {r["id"]: r for r in load("restores.json")}
    for size in SIZES:
        plot_scaling(size, index(dist, size), index(single, size))
    plot_batches(dist, single)
    plot_after_write(dist, single)
    plot_write_setting(dist, setting)
    plot_sui_restore(runs)
    plot_sui_memory(runs)
    return make_numbers.main()


if __name__ == "__main__":
    raise SystemExit(main())
