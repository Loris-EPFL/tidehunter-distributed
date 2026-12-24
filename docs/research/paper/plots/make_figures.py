#!/usr/bin/env python3
"""Generate every evaluation figure from data/.

Run from the paper directory, after plots/extract_campaign.py:

    python3 plots/make_figures.py

It writes line charts as vector PDFs into figures/ and then runs
plots/make_numbers.py, which writes the numbers of the text into data/.
"""

from __future__ import annotations

import json
from pathlib import Path

import matplotlib
import numpy as np

matplotlib.use("Agg")
import matplotlib.pyplot as plt
from matplotlib.lines import Line2D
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
    if high / low > 200:
        subs = (1,)
    elif high / low > 5:
        subs = (1, 2, 5)
    else:
        subs = (1, 1.2, 1.5, 2, 3, 5, 7)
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
    fig, axes = plt.subplots(2, 3, figsize=(7.0, 3.8))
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


def size_axis(ax):
    ax.set_xscale("log", base=2)
    ax.set_xticks([s // 1024 for s in SIZES])
    ax.set_xticklabels([str(s // 1024) for s in SIZES])
    ax.xaxis.set_minor_locator(NullLocator())
    ax.set_xlabel("Value size (KiB)")


def size_lines(ax, rows: list, workload: str, metric: str, scale: float, **style):
    ax.plot([s // 1024 for s in SIZES],
            [index(rows, s)[workload][metric] / scale for s in SIZES], **style)


def variant(arm: str, main_line: bool) -> dict:
    """Solid filled markers for the main series of an arm, dashed open for the other."""
    return {"color": COLORS[arm], "marker": MARKERS[arm], "markersize": 4.2,
            "linestyle": "-" if main_line else "--",
            "markerfacecolor": COLORS[arm] if main_line else "none"}


def variant_legend(fig, main_label: str, other_label: str):
    handles = [
        Line2D([0], [0], label=f"{LABELS[arm]}, {label}", **variant(arm, main_line))
        for arm in ("distributed", "single-node")
        for label, main_line in ((main_label, True), (other_label, False))
    ]
    fig.legend(handles=handles, loc="outside lower center", ncol=2, frameon=False)


def plot_batches(dist_rows: list, single_rows: list):
    fig, axes = plt.subplots(2, 3, figsize=(7.0, 3.9))
    rows_of = {"distributed": dist_rows, "single-node": single_rows}
    columns = [("keys_per_second", "Thousand keys/s", 1000, "higher"),
               ("p50_micros", "p50 per call (µs)", 1, "lower"),
               ("p99_micros", "p99 per call (µs)", 1, "lower")]
    for i, (kind, one, many) in enumerate([
        ("Writes", "write-c16", "write-batch-k16-c16"),
        ("Reads", "read-c16", "read-batch-k16-c16"),
    ]):
        for ax, (metric, ylabel, scale, direction) in zip(axes[i], columns):
            for arm, rows in rows_of.items():
                size_lines(ax, rows, many, metric, scale, **variant(arm, True))
                size_lines(ax, rows, one, metric, scale, **variant(arm, False))
            size_axis(ax)
            ax.set_yscale("log")
            headroom(ax, 1.22)
            plain_log(ax.yaxis)
            better(ax, direction)
            ax.set_ylabel(ylabel)
        axes[i, 1].set_title(f"{kind}, 16 callers", pad=6)
    variant_legend(fig, "16 keys per call", "1 key per call")
    save(fig, "eval-batches.pdf")


def plot_after_write(dist_rows: list, single_rows: list):
    fig, axes = plt.subplots(1, 3, figsize=(7.0, 2.5))
    rows_of = {"distributed": dist_rows, "single-node": single_rows}
    columns = [("calls_per_second", "Thousand ops/s", 1000, "higher"),
               ("p50_micros", "p50 latency (µs)", 1, "lower"),
               ("p99_micros", "p99 latency (µs)", 1, "lower")]
    for ax, (metric, ylabel, scale, direction) in zip(axes, columns):
        for arm, rows in rows_of.items():
            size_lines(ax, rows, "read-c16", metric, scale, **variant(arm, True))
            size_lines(ax, rows, "read-c16-post", metric, scale, **variant(arm, False))
        size_axis(ax)
        # From zero, so a change of a few percent does not look large.
        ax.set_ylim(bottom=0)
        headroom(ax, 1.22)
        better(ax, direction)
        ax.set_ylabel(ylabel)
    variant_legend(fig, "before writes", "after writes")
    save(fig, "eval-after-write.pdf")


def plot_write_setting(before_rows: list, after_rows: list):
    """Distributed overwrites over the callers, without and with the new setting."""
    fig, axes = plt.subplots(2, 3, figsize=(7.0, 3.7))
    columns = [("calls_per_second", "Thousand ops/s", 1000, "higher"),
               ("p50_micros", "p50 latency (µs)", 1, "lower"),
               ("p99_micros", "p99 latency (µs)", 1, "lower")]
    series = [("Without (before)", before_rows, "--", "none"),
              ("With the new setting", after_rows, "-", COLORS["distributed"])]
    for i, size in enumerate((4096, 16384)):
        after = index(after_rows, size)
        names = [n for n in WRITE_NAMES if n in after]
        callers = [after[n]["callers"] for n in names]
        for ax, (metric, ylabel, scale, direction) in zip(axes[i], columns):
            for label, rows, style, face in series:
                picked = index(rows, size)
                ax.plot(callers, [picked[n][metric] / scale for n in names], label=label,
                        color=COLORS["distributed"], marker="o", markersize=4.2,
                        linestyle=style, markerfacecolor=face)
            ax.set_xscale("log")
            ax.set_xticks(callers)
            ax.set_xticklabels([str(c) for c in callers])
            ax.xaxis.set_minor_locator(NullLocator())
            ax.set_xlabel("Callers")
            ax.set_ylim(bottom=0)
            headroom(ax, 1.22)
            better(ax, direction)
            ax.set_ylabel(ylabel)
        axes[i, 1].set_title(f"{size_label(size)} overwrites, distributed", pad=6)
    handles, labels = axes[0, 0].get_legend_handles_labels()
    fig.legend(handles, labels, loc="outside lower center", ncol=2, frameon=False)
    save(fig, "eval-write-setting.pdf")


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
    fig, axes = plt.subplots(2, 2, figsize=(7.0, 3.7))
    panels = [
        (axes[0, 0], inserted_points, "Written (million objects)", None),
        (axes[0, 1], insertion_rate_points, "Write rate (M/s)", "higher"),
        (axes[1, 0], verified_points, "Verified (million objects)", None),
        (axes[1, 1], verification_rate_points, "Verify rate (M/s)", "higher"),
    ]
    for ax, series, ylabel, direction in panels:
        for run in runs:
            points = series(run)
            ax.plot([p[0] for p in points], [p[1] for p in points],
                    color=COLORS[run["arm"]], marker=MARKERS[run["arm"]], markersize=3.2)
        ax.set_xlim(0, 42)
        ax.set_ylim(bottom=0)
        ax.set_ylabel(ylabel)
        ax.set_xlabel("Restore time (min)")
        if direction:
            headroom(ax, 1.22)
            better(ax, direction)
    arm_legend(fig)
    save(fig, "eval-sui-restore.pdf")


def main() -> int:
    FIGURES.mkdir(exist_ok=True)
    dist, single, setting = load("w1-rows.json"), load("w3-rows.json"), load("wc-rows.json")
    restores = load("restores.json")
    for size in SIZES:
        plot_scaling(size, index(dist, size), index(single, size))
    plot_batches(dist, single)
    plot_after_write(dist, single)
    plot_write_setting(dist, setting)
    plot_sui_restore(restores)
    return make_numbers.main()


if __name__ == "__main__":
    raise SystemExit(main())
