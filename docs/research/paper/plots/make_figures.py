#!/usr/bin/env python3
"""Generate every evaluation and teaser figure from data/manifest.json.

The script reads only the source files listed for each figure in the manifest.
Run from the paper directory:

    /home/hybr1d/Desktop/PDM/TideHunter/.venv/bin/python plots/make_figures.py

or pass another manifest path as the first argument. Outputs are written as
vector PDFs into the manifest's output_dir (figures/).
"""

from __future__ import annotations

import csv
import json
import sys
from pathlib import Path
from statistics import fmean

import numpy as np
import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt
from matplotlib.lines import Line2D
from matplotlib.patches import Patch
from matplotlib.ticker import NullLocator

ROOT = Path(__file__).resolve().parents[1]
DEFAULT_MANIFEST = ROOT / "data" / "manifest.json"

COLORS = {
    "dist": "#1f77b4",
    "native": "#d95f02",
    "floor_ssd": "#4d4d4d",
    "floor_nvme": "#7f7f7f",
    "ingest": "#1f77b4",
    "verify": "#d95f02",
}

plt.rcParams.update(
    {
        "font.family": "DejaVu Sans",
        "font.size": 8.5,
        "axes.labelsize": 8.5,
        "axes.titlesize": 9.0,
        "legend.fontsize": 7.2,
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
    }
)


# ---------------------------------------------------------------------------
# Loading
# ---------------------------------------------------------------------------


def load_sources(cfg: dict, base: Path) -> dict:
    loaded = {}
    for name, rel in cfg["sources"].items():
        path = base / rel
        if path.suffix == ".csv":
            with path.open(newline="") as f:
                loaded[name] = list(csv.DictReader(f))
        else:
            with path.open() as f:
                loaded[name] = json.load(f)
    return loaded


def workload_index(rows, value_size=4096):
    out = {}
    for r in rows:
        if value_size is not None and r.get("value_size") != value_size:
            continue
        calls = r.get("calls_per_second") or r.get("ops_per_second") or 0
        if calls <= 0:
            continue
        out[r["workload"]] = r
    return out


def thin_patch(n):
    return max(1, int(round(1.0 / max(n, 1))))


# ---------------------------------------------------------------------------
# Shared data selectors
# ---------------------------------------------------------------------------

READ_NAMES = [
    "read-c1",
    "read-c4",
    "read-c8",
    "read-c16",
    "sweep-read-c32",
    "sweep-read-c64",
    "sweep-read-c128",
    "sweep-read-c256",
]
WRITE_NAMES_DIST = ["write-c8", "write-c16", "sweep-write-c64", "sweep-write-c128"]
WRITE_NAMES_NAT = ["write-c8", "write-c16"]
MIX_NAMES_DIST = ["mix50-c8", "mix50-c16", "sweep-mix50-c64"]


def series_points(idx, names):
    rows = [idx[n] for n in names if n in idx]
    if not rows:
        return None
    rows.sort(key=lambda r: float(r["callers"]))
    x = np.array([float(r["callers"]) for r in rows])
    thr = np.array([float(r["calls_per_second"]) for r in rows])
    p50 = np.array([float(r["p50_micros"]) for r in rows])
    p99 = np.array([float(r["p99_micros"]) for r in rows])
    return x, thr, p50, p99


def set_log_callers(ax, ticks):
    ax.set_xscale("log")
    ax.set_xticks(ticks)
    ax.set_xticklabels([str(t) for t in ticks])
    ax.xaxis.set_minor_locator(NullLocator())
    ax.tick_params(axis="x", which="minor", bottom=False)


def mark_better(ax, better: str, axis: str = "y", side: str = "left"):
    """Place a direction-of-goodness label inside the panel near the metric axis."""
    symbol = "↑" if better == "higher" else "↓"
    label = f"{symbol} {better} is better"
    if axis == "y":
        if side == "right":
            x, y, ha, va = 0.98, 0.98, "right", "top"
        else:
            x, y, ha, va = 0.02, 0.98, "left", "top"
    else:
        x, y, ha, va = 0.98, 0.98, "right", "top"
    ax.text(
        x,
        y,
        label,
        transform=ax.transAxes,
        ha=ha,
        va=va,
        fontsize=6.2,
        color="#222222",
        zorder=10,
        bbox={"facecolor": "white", "edgecolor": "none", "alpha": 0.78, "pad": 1.2},
    )


# ---------------------------------------------------------------------------
# Figures
# ---------------------------------------------------------------------------


def plot_read_cost(src, out: Path, cfg=None):
    value_size = int((cfg or {}).get("value_size", 4096))
    w1 = workload_index(src["w1_rows"], value_size)
    w3 = workload_index(src["w3_rows"], value_size)
    r_d = w1["read-c1"]
    r_n = w3["read-c1"]

    # Local SSD fio QD1 direct 4 KiB read: fresh 64 MiB footprint, three repeats.
    ssd_rows = [
        r
        for r in src["ssd_floor"]
        if int(float(r["block_bytes"])) == 4096
        and r["state"] == "fresh"
        and int(float(r["region_bytes"])) == 67108864
        and r["verdict"] == "qualified"
    ]
    ssd_p50 = [float(r["p50_us"]) for r in ssd_rows]
    ssd_p99 = [float(r["p99_us"]) for r in ssd_rows]

    def nvme_floor(doc):
        pt = next(
            p
            for p in doc["points"]
            if int(p["queue_depth"]) == 1 and p.get("pattern") == "read"
        )
        return float(pt["p50_ns"]) / 1000.0, float(pt["p99_ns"]) / 1000.0

    nv_i_p50, nv_i_p99 = nvme_floor(src["nvmeof_interrupt"])
    nv_p_p50, nv_p_p99 = nvme_floor(src["nvmeof_polled"])

    categories = [
        {
            "label": "Local SSD QD1 (fio)",
            "p50": fmean(ssd_p50),
            "p99": fmean(ssd_p99),
            "p50_min": min(ssd_p50),
            "p50_max": max(ssd_p50),
            "p99_min": min(ssd_p99),
            "p99_max": max(ssd_p99),
            "color": COLORS["floor_ssd"],
        },
        {
            "label": "NVMe-oF QD1, interrupt (fio)",
            "p50": nv_i_p50,
            "p99": nv_i_p99,
            "p50_min": nv_i_p50,
            "p50_max": nv_i_p50,
            "p99_min": nv_i_p99,
            "p99_max": nv_i_p99,
            "color": COLORS["floor_nvme"],
        },
        {
            "label": "NVMe-oF QD1, polled (fio)",
            "p50": nv_p_p50,
            "p99": nv_p_p99,
            "p50_min": nv_p_p50,
            "p50_max": nv_p_p50,
            "p99_min": nv_p_p99,
            "p99_max": nv_p_p99,
            "color": "#a5a5a5",
        },
        {
            "label": "Native TideHunter, c1",
            "p50": float(r_n["p50_micros"]),
            "p99": float(r_n["p99_micros"]),
            "p50_min": float(r_n["p50_micros"]),
            "p50_max": float(r_n["p50_micros"]),
            "p99_min": float(r_n["p99_micros"]),
            "p99_max": float(r_n["p99_micros"]),
            "color": COLORS["native"],
        },
        {
            "label": "Distributed TideHunter, c1",
            "p50": float(r_d["p50_micros"]),
            "p99": float(r_d["p99_micros"]),
            "p50_min": float(r_d["p50_micros"]),
            "p50_max": float(r_d["p50_micros"]),
            "p99_min": float(r_d["p99_micros"]),
            "p99_max": float(r_d["p99_micros"]),
            "color": COLORS["dist"],
        },
    ]
    labels = [c["label"] for c in categories]
    y = np.arange(len(categories))

    fig, axes = plt.subplots(1, 2, figsize=(7.0, 2.5), sharey=True, constrained_layout=True)
    for ax, key, title in [
        (axes[0], "p50", "Median (p50)"),
        (axes[1], "p99", "Tail (p99)"),
    ]:
        vals = np.array([c[key] for c in categories])
        lo = np.array([c[key + "_min"] for c in categories])
        hi = np.array([c[key + "_max"] for c in categories])
        ax.barh(
            y,
            vals,
            xerr=[np.maximum(vals - lo, 0), np.maximum(hi - vals, 0)],
            color=[c["color"] for c in categories],
            height=0.62,
            capsize=2,
            error_kw={"elinewidth": 0.7, "capthick": 0.7},
        )
        for i, v in enumerate(vals):
            ax.text(v + max(vals) * 0.02, i, f"{v:.1f}", va="center", fontsize=6.8)
        ax.set_xlim(0, max(vals) * 1.28)
        ax.set_title(title, pad=4)
        ax.set_xlabel("Latency (µs)")
        ax.grid(axis="y", visible=False)
        mark_better(ax, "lower", "x")
    axes[0].set_yticks(y)
    axes[0].set_yticklabels(labels)
    axes[0].invert_yaxis()
    fig.savefig(out, bbox_inches="tight", pad_inches=0.03)
    plt.close(fig)


def plot_scaling(src, out: Path, cfg=None):
    value_size = int((cfg or {}).get("value_size", 4096))
    w1 = workload_index(src["w1_rows"], value_size)
    w3 = workload_index(src["w3_rows"], value_size)
    if not w1 and not w3:
        return False
    size_label = (
        f"{value_size // 1024} KiB"
        if value_size % 1024 == 0
        else f"{value_size} B"
    )

    columns = [
        (
            "Reads",
            [("Distributed", w1, READ_NAMES), ("Native", w3, READ_NAMES)],
            [1, 4, 16, 64, 256],
        ),
        (
            "Writes",
            [
                ("Distributed", w1, WRITE_NAMES_DIST),
                ("Native", w3, WRITE_NAMES_NAT),
            ],
            [8, 16, 64, 128],
        ),
        (
            "50/50 mix",
            [("Distributed", w1, MIX_NAMES_DIST)],
            [8, 16, 64],
        ),
    ]
    style = {
        "Distributed": (COLORS["dist"], "o"),
        "Native": (COLORS["native"], "s"),
    }
    fig, axes = plt.subplots(2, 3, figsize=(7.0, 4.5), constrained_layout=True)

    for j, (title, entries, ticks) in enumerate(columns):
        ax_t = axes[0, j]
        ax_l = axes[1, j]
        for arm, idx, names in entries:
            points = series_points(idx, names)
            if points is None:
                continue
            x, thr, p50, p99 = points
            color, marker = style[arm]
            ax_t.plot(x, thr, color=color, marker=marker, label=arm, markersize=3.8)
            ax_l.plot(
                x,
                p50,
                color=color,
                marker=marker,
                linestyle="-",
                markersize=3.6,
            )
            ax_l.plot(
                x,
                p99,
                color=color,
                marker=marker,
                linestyle="--",
                markerfacecolor="none",
                markersize=3.6,
            )
        ax_t.set_title(f"{size_label} {title}", pad=4)
        ax_t.set_yscale("log")
        ax_l.set_yscale("log")
        for ax in (ax_t, ax_l):
            set_log_callers(ax, ticks)
            ax.grid(axis="x", alpha=0.15)
        ax_t.set_ylabel("Throughput (calls/s, log)" if j == 0 else "")
        ax_l.set_ylabel("Latency (µs, log)" if j == 0 else "")
        ax_l.set_xlabel("Callers")
        ax_t.tick_params(labelbottom=False)
        top_side = "right" if title == "Writes" else "left"
        mark_better(ax_t, "higher", "y", side=top_side)
        mark_better(ax_l, "lower", "y")
    handles = [
        Line2D([0], [0], color=COLORS["dist"], marker="o", label="Distributed"),
        Line2D([0], [0], color=COLORS["native"], marker="s", label="Native"),
    ]
    fig.legend(
        handles=handles,
        loc="outside lower center",
        ncol=2,
        frameon=False,
        handlelength=1.6,
    )
    fig.savefig(out, bbox_inches="tight", pad_inches=0.03)
    plt.close(fig)


def plot_batched_reads(src, out: Path, cfg=None):
    value_size = int((cfg or {}).get("value_size", 4096))
    w1 = workload_index(src["w1_rows"], value_size)
    w3 = workload_index(src["w3_rows"], value_size)
    names = [
        (1, "read-c16"),
        (4, "read-batch-k4-c16"),
        (16, "read-batch-k16-c16"),
        (64, "read-batch-k64-c16"),
    ]
    fig, axes = plt.subplots(1, 2, figsize=(7.0, 2.7), constrained_layout=True)
    for arm, idx, color, marker in [
        ("Distributed", w1, COLORS["dist"], "o"),
        ("Native", w3, COLORS["native"], "s"),
    ]:
        ks, keys_ps, p50s, p99s = [], [], [], []
        for k, name in names:
            r = idx.get(name)
            if r is None:
                continue
            keys_ps.append(
                float(r.get("keys_per_second") or float(r["calls_per_second"]) * k)
            )
            p50s.append(float(r["p50_micros"]))
            p99s.append(float(r["p99_micros"]))
            ks.append(k)
        if not ks:
            continue
        ks = np.array(ks, dtype=float)
        axes[0].plot(
            ks,
            keys_ps,
            color=color,
            marker=marker,
            label=arm,
            markersize=4.0,
        )
        axes[1].plot(
            ks, p50s, color=color, marker=marker, linestyle="-", markersize=3.8
        )
        axes[1].plot(
            ks,
            p99s,
            color=color,
            marker=marker,
            linestyle="--",
            markerfacecolor="none",
            markersize=3.8,
        )
    for ax in axes:
        ax.set_xscale("log", base=2)
        ax.set_xticks([1, 4, 16, 64])
        ax.set_xticklabels(["1", "4", "16", "64"])
        ax.xaxis.set_minor_locator(NullLocator())
        ax.set_xlabel("Keys per call")
        ax.grid(axis="x", alpha=0.15)
    axes[0].set_ylabel("Aggregate keys/s")
    axes[0].set_ylim(bottom=0)
    axes[1].set_yscale("log")
    axes[1].set_ylabel("Per-call latency (µs, log)")
    mark_better(axes[0], "higher", "y")
    mark_better(axes[1], "lower", "y")
    handles = [
        Line2D([0], [0], color=COLORS["dist"], marker="o", label="Distributed"),
        Line2D([0], [0], color=COLORS["native"], marker="s", label="Native"),
    ]
    fig.legend(
        handles=handles,
        loc="outside lower center",
        ncol=2,
        frameon=False,
        handlelength=1.6,
    )
    fig.savefig(out, bbox_inches="tight", pad_inches=0.03)
    plt.close(fig)


def plot_after_write(src, out: Path, cfg=None):
    value_size = int((cfg or {}).get("value_size", 4096))
    w1 = workload_index(src["w1_rows"], value_size)
    w3 = workload_index(src["w3_rows"], value_size)
    arms = [
        ("Distributed", w1, COLORS["dist"]),
        ("Native", w3, COLORS["native"]),
    ]
    metrics = [
        ("calls_per_second", "Throughput (calls/s)"),
        ("p50_micros", "Median latency (µs)"),
        ("p99_micros", "p99 latency (µs)"),
    ]
    fig, axes = plt.subplots(1, 3, figsize=(7.0, 2.45), constrained_layout=True)
    xpos = np.arange(len(arms))
    width = 0.34
    for ax, (metric, ylabel) in zip(axes, metrics):
        for i, (arm, idx, color) in enumerate(arms):
            before = float(idx["read-c16"][metric])
            after = float(idx["read-c16-post"][metric])
            ax.bar(
                i - width / 2,
                before,
                width,
                color=color,
                alpha=0.92,
                edgecolor="black",
                linewidth=0.4,
            )
            ax.bar(
                i + width / 2,
                after,
                width,
                color=color,
                alpha=0.55,
                hatch="///",
                edgecolor="black",
                linewidth=0.4,
            )
        ax.set_xticks(xpos)
        ax.set_xticklabels([a[0] for a in arms])
        ax.set_ylabel(ylabel)
        ax.set_ylim(bottom=0)
        ax.grid(axis="x", visible=False)
        mark_better(
            ax, "higher" if metric == "calls_per_second" else "lower", "y"
        )
    handles = [
        Patch(facecolor="0.75", edgecolor="black", label="Before write phase"),
        Patch(facecolor="0.75", edgecolor="black", hatch="///", label="After write phase"),
    ]
    fig.legend(
        handles=handles,
        loc="outside lower center",
        ncol=2,
        frameon=False,
        handlelength=1.4,
    )
    fig.savefig(out, bbox_inches="tight", pad_inches=0.03)
    plt.close(fig)


def event_elapsed(events_summary, *names):
    for event in events_summary.get("non_repetitive_events") or []:
        if event.get("name") in names:
            return float(event["elapsed_s"])
    return None


def restore_arm_metrics(time_series, run_summary, phase_events):
    state = run_summary.get("phase_state") or {}
    copy_s = float(state.get("input_copy_seconds") or 0.0)
    accumulation_s = event_elapsed(phase_events, "PHASE_READER:accumulation_done")
    insertion_s = event_elapsed(
        phase_events, "PHASE_READER:object_ingest_done", "PHASE_READER:objects_inserted"
    )
    bf_start = event_elapsed(phase_events, "PHASE_BACKFILL:start") or 0.0
    bf_done = event_elapsed(phase_events, "PHASE_BACKFILL:done")
    verify_start = event_elapsed(
        phase_events, "PHASE_VERIFY:start", "PHASE_MAIN:strict_verify_start"
    )
    verify_done = event_elapsed(
        phase_events, "PHASE_VERIFY:done", "PHASE_MAIN:strict_verify_done"
    )

    if insertion_s is None:
        max_objects = max(float(r.get("objects_inserted") or 0) for r in time_series)
        insertion_s = next(
            float(r["elapsed_s"]) - copy_s
            for r in time_series
            if float(r.get("objects_inserted") or 0) >= max_objects
        )
    if bf_done is None:
        max_fetches = max(
            float(r.get("checkpoint_fetches") or 0) for r in time_series
        )
        bf_done = (
            next(
                float(r["elapsed_s"])
                for r in time_series
                if float(r.get("checkpoint_fetches") or 0) >= max_fetches
            )
            - copy_s
        )
    if accumulation_s is None:
        accumulation_s = 0.0
    backfill_s = max(bf_done - bf_start, 0.0)
    if verify_start is None or verify_done is None:
        verify_s = float(state.get("verify_elapsed_s") or 0.0)
    else:
        verify_s = max(verify_done - verify_start, 0.0)

    phases = {
        "Input copy": copy_s / 60.0,
        "Accumulation": accumulation_s / 60.0,
        "Insertion": insertion_s / 60.0,
        "Backfill": backfill_s / 60.0,
        "Strict verify": verify_s / 60.0,
    }

    insert_pts = []
    insertion_end_abs = copy_s + insertion_s
    for prev, cur in zip(time_series, time_series[1:]):
        t0 = float(prev.get("elapsed_s") or 0)
        t1 = float(cur.get("elapsed_s") or 0)
        dt = t1 - t0
        if dt <= 0:
            continue
        dobj = float(cur.get("objects_inserted") or 0) - float(
            prev.get("objects_inserted") or 0
        )
        if dobj <= 0:
            continue
        a = max(t0, copy_s)
        b = min(t1, insertion_end_abs)
        if b <= a:
            continue
        insert_pts.append((((a + b) / 2.0 - copy_s) / 60.0, dobj / (b - a) / 1e6))
    if len(insert_pts) > 2:
        insert_pts = insert_pts[1:-1]

    verify_pts = []
    for row in time_series:
        if float(row.get("verify_objects") or 0) <= 0:
            continue
        rate = row.get("verify_rate_objects_s")
        if rate is None:
            continue
        x = (float(row["elapsed_s"]) - copy_s) / 60.0
        verify_pts.append((x, float(rate) / 1e6))
    return phases, insert_pts, verify_pts


def plot_sui_restore(src, out: Path, cfg=None):
    arms = [
        ("Distributed", "w2", COLORS["dist"], "o"),
        ("Native", "w2n", COLORS["native"], "s"),
    ]
    arm_data = {}
    for label, prefix, color, marker in arms:
        time_series = src[f"{prefix}_time_series"]
        run_summary = src[f"{prefix}_run_summary"]
        phase_events = src[f"{prefix}_phase_events"]
        arm_data[label] = restore_arm_metrics(time_series, run_summary, phase_events)

    phases_order = ["Input copy", "Accumulation", "Insertion", "Backfill", "Strict verify"]
    fig, (ax_phase, ax_ins, ax_ver) = plt.subplots(
        1,
        3,
        figsize=(7.0, 2.9),
        gridspec_kw={"width_ratios": [1.45, 1.0, 1.0]},
        constrained_layout=True,
    )

    y = np.arange(len(phases_order))
    height = 0.34
    for offset, label, color in [
        (-height / 2, "Distributed", COLORS["dist"]),
        (height / 2, "Native", COLORS["native"]),
    ]:
        phases = arm_data[label][0]
        vals = [phases[name] for name in phases_order]
        ax_phase.barh(y + offset, vals, height, color=color, label=label, alpha=0.92)
    ax_phase.set_yticks(y)
    ax_phase.set_yticklabels(phases_order, fontsize=7.4)
    ax_phase.invert_yaxis()
    ax_phase.set_xlabel("Phase duration (min)")
    ax_phase.tick_params(labelsize=7.2)
    ax_phase.set_xlim(0, ax_phase.get_xlim()[1] * 1.18)
    mark_better(ax_phase, "lower", "x")

    all_x = []
    for label, prefix, color, marker in arms:
        _, insert_pts, verify_pts = arm_data[label]
        if insert_pts:
            ax_ins.plot(
                [p[0] for p in insert_pts],
                [p[1] for p in insert_pts],
                color=color,
                marker=marker,
                markersize=3.4,
                label=label,
            )
            all_x.extend(p[0] for p in insert_pts)
        if verify_pts:
            ax_ver.plot(
                [p[0] for p in verify_pts],
                [p[1] for p in verify_pts],
                color=color,
                marker=marker,
                markersize=3.4,
                label=label,
            )
            all_x.extend(p[0] for p in verify_pts)

    xmax = max(all_x + [1.0]) * 1.04
    ax_ins.set_xlim(0, xmax)
    ax_ver.set_xlim(0, xmax)
    ax_ins.set_ylim(bottom=0)
    ax_ver.set_ylim(bottom=0)
    ax_ins.set_xlabel("Restore elapsed (min)")
    ax_ver.set_xlabel("Restore elapsed (min)")
    ax_ins.set_ylabel("Insertion rate\n(million objects/s)")
    ax_ver.set_ylabel("Verification rate\n(million objects/s)")
    for ax in (ax_ins, ax_ver):
        ax.tick_params(labelsize=7.2)
        ax.grid(axis="y", alpha=0.15)
        mark_better(ax, "higher", "y")

    handles = [
        Line2D([0], [0], color=COLORS["dist"], marker="o", label="Distributed"),
        Line2D([0], [0], color=COLORS["native"], marker="s", label="Native"),
    ]
    fig.legend(
        handles=handles,
        loc="outside lower center",
        ncol=2,
        frameon=False,
        handlelength=1.6,
    )
    fig.savefig(out, bbox_inches="tight", pad_inches=0.03)
    plt.close(fig)
    return True


def find_memory_gauge(rows, word: str):
    paths = {}
    for idx, row in enumerate(rows):
        leaves = {}

        def walk(obj, prefix=""):
            if isinstance(obj, dict):
                for key, value in obj.items():
                    path = f"{prefix}.{key}" if prefix else key
                    if isinstance(value, (int, float)) and not isinstance(value, bool):
                        low = key.lower()
                        if (
                            word in low
                            and any(tag in low for tag in ("byte", "mem", "resident"))
                            and not low.endswith("_ns")
                        ):
                            leaves[path] = float(value)
                    elif isinstance(value, (dict, list)):
                        walk(value, path)
            elif isinstance(obj, list):
                for item_idx, value in enumerate(obj[:2]):
                    walk(value, f"{prefix}[{item_idx}]")

        walk(row)
        for path, value in leaves.items():
            paths.setdefault(path, {})[idx] = value
    if not paths:
        return None
    path, series = max(
        paths.items(),
        key=lambda item: (
            len(item[1]),
            max(item[1].values()) if item[1] else 0.0,
        ),
    )
    if len(series) < 2:
        return None
    xs = []
    ys = []
    for idx, value in sorted(series.items()):
        elapsed = rows[idx].get("elapsed_s")
        if elapsed is None:
            continue
        xs.append(float(elapsed) / 60.0)
        ys.append(float(value) / 1e9)
    if len(xs) < 2:
        return None
    return xs, ys, path


def plot_memory(src, out: Path, cfg=None):
    arms = [
        ("Distributed", src["w2_time_series"], COLORS["dist"]),
        ("Native", src["w2n_time_series"], COLORS["native"]),
    ]
    gauges = [
        ("Index", "index"),
        ("Overlay", "overlay"),
        ("Allocator", "allocator"),
    ]
    found = {}
    for label, rows, color in arms:
        for title, word in gauges:
            series = find_memory_gauge(rows, word)
            if series is not None:
                found[(label, title)] = (series[0], series[1], color, series[2])
    if not any(key[1] == title for key in found for title in ("Index", "Overlay", "Allocator")):
        print("skipped memory: no index/overlay/allocator gauges in restore time series")
        return False

    fig, axes = plt.subplots(1, 3, figsize=(7.0, 2.5), constrained_layout=True)
    for ax, (title, _) in zip(axes, gauges):
        for label, _, color in arms:
            item = found.get((label, title))
            if item is None:
                continue
            x, y, _, path = item
            ax.plot(
                x,
                y,
                color=color,
                marker="o" if label == "Distributed" else "s",
                markersize=3.2,
                label=f"{label} ({path})",
            )
        ax.set_title(title, pad=4)
        ax.set_xlabel("Elapsed time (min)")
        ax.set_ylabel("Memory (GiB)")
        ax.tick_params(labelsize=7.2)
        mark_better(ax, "lower", "y")
    fig.savefig(out, bbox_inches="tight", pad_inches=0.03)
    plt.close(fig)
    return True


PLOT_FUNCS = {
    "read_cost": plot_read_cost,
    "scaling": plot_scaling,
    "batched_reads": plot_batched_reads,
    "after_write": plot_after_write,
    "sui_restore": plot_sui_restore,
    "memory": plot_memory,
}


def main(argv=None):
    argv = list(sys.argv[1:] if argv is None else argv)
    manifest_path = Path(argv[0]) if argv else DEFAULT_MANIFEST
    manifest = json.loads(manifest_path.read_text())
    base = manifest_path.parent
    out_dir = (base / manifest.get("output_dir", "../figures")).resolve()
    out_dir.mkdir(parents=True, exist_ok=True)
    generated = []
    for name, cfg in manifest["figures"].items():
        plot_name = cfg["plot"]
        if plot_name not in PLOT_FUNCS:
            raise KeyError(f"unknown plot function: {plot_name}")
        missing = [
            rel for rel in cfg.get("sources", {}).values() if not (base / rel).exists()
        ]
        if missing:
            if cfg.get("optional"):
                print(f"skipped {name}: missing optional sources {', '.join(missing)}")
                continue
            raise FileNotFoundError(
                f"{name}: missing sources {', '.join(missing)}"
            )
        src = load_sources(cfg, base)
        out_path = out_dir / cfg["output"]
        ok = PLOT_FUNCS[plot_name](src, out_path, cfg)
        if ok is False:
            print(f"skipped {name}: prerequisites absent")
            continue
        generated.append((name, out_path))
        print(f"wrote {name}: {out_path}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
