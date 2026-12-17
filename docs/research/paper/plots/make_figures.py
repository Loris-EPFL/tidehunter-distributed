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
from matplotlib.ticker import NullFormatter, NullLocator, ScalarFormatter

ROOT = Path(__file__).resolve().parents[1]
DEFAULT_MANIFEST = ROOT / "data" / "manifest.json"

COLORS = {
    "dist": "#1f77b4",
    "native": "#d95f02",
    "kvrocks": "#2ca02c",
    "valkey": "#9467bd",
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
    rows = [idx[n] for n in names]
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


# ---------------------------------------------------------------------------
# Sui restore helpers
# ---------------------------------------------------------------------------


def sui_phase_spans(ts, run_summary, phase_timing, phase_events):
    state = run_summary["phase_state"]
    total_s = phase_timing["spans"][0]["monotonic_end_ns"] / 1e9
    restore_start = float(state["input_copy_seconds"])
    ev = {
        e["name"]: float(e["elapsed_s"])
        for e in phase_events.get("non_repetitive_events", [])
    }
    accumulation_end = restore_start + ev["PHASE_READER:accumulation_done"]
    backfill_start = restore_start + ev.get("PHASE_BACKFILL:start", 0.0)
    max_objects = max(float(r.get("objects_inserted") or 0) for r in ts)
    insertion_end = next(
        float(r["elapsed_s"])
        for r in ts
        if float(r.get("objects_inserted") or 0) >= max_objects
    )
    max_fetches = max(float(r.get("checkpoint_fetches") or 0) for r in ts)
    backfill_end = next(
        float(r["elapsed_s"])
        for r in ts
        if float(r.get("checkpoint_fetches") or 0) >= max_fetches
    )
    verify_start = total_s - float(state["verify_elapsed_s"])
    spans = [
        ("Input copy", 0.0, restore_start),
        ("Accumulation", restore_start, accumulation_end),
        ("Object insertion", restore_start, insertion_end),
        ("Backfill", backfill_start, backfill_end),
        ("Strict verification", verify_start, total_s),
    ]
    return spans, total_s


def sui_rates(ts):
    ingest = []
    prev = None
    for r in ts:
        if prev is not None:
            dt = float(r["elapsed_s"]) - float(prev["elapsed_s"])
            dobj = float(r.get("objects_inserted") or 0) - float(
                prev.get("objects_inserted") or 0
            )
            if dt > 0 and dobj > 0:
                mid = (float(prev["elapsed_s"]) + float(r["elapsed_s"])) / 2.0 / 60.0
                ingest.append((mid, dobj / dt / 1e6))
        prev = r
    verify = []
    for r in ts:
        v = float(r.get("verify_objects") or 0)
        rate = r.get("verify_rate_objects_s")
        if v > 0 and rate is not None:
            verify.append((float(r["elapsed_s"]) / 60.0, float(rate) / 1e6))
    return ingest, verify


def draw_phase_timeline(ax, spans, total_s, compact=False):
    colors = ["#bdbdbd", "#9ecae1", "#6baed6", "#fdae6b", "#e6550d"]
    for i, (name, start_s, end_s) in enumerate(spans):
        ax.barh(
            i,
            (end_s - start_s) / 60.0,
            left=start_s / 60.0,
            height=0.58,
            color=colors[i % len(colors)],
            edgecolor="none",
        )
    ax.set_yticks(range(len(spans)))
    ax.set_yticklabels([s[0] for s in spans], fontsize=7.0 if compact else 7.8)
    ax.invert_yaxis()
    ax.set_xlim(0, total_s / 60.0 * 1.02)
    ax.grid(axis="y", visible=False)
    ax.set_xlabel("Elapsed time (min)", fontsize=7.5 if compact else 8.5)


# ---------------------------------------------------------------------------
# Figures
# ---------------------------------------------------------------------------


def plot_teaser(src, out: Path):
    w1 = workload_index(src["w1_rows"])
    w3 = workload_index(src["w3_rows"])
    ts = src["w2n_time_series"]
    spans, total_s = sui_phase_spans(
        ts,
        src["w2n_run_summary"],
        src["w2n_phase_timing"],
        src["w2n_phase_events"],
    )

    fig, axes = plt.subplots(
        1,
        3,
        figsize=(7.0, 2.35),
        gridspec_kw={"width_ratios": [1.0, 1.0, 1.15]},
        constrained_layout=True,
    )

    for ax, title, names_d, names_n, ticks in [
        (axes[0], "4 KiB reads", READ_NAMES, READ_NAMES, [1, 16, 256]),
        (axes[1], "4 KiB writes", WRITE_NAMES_DIST, WRITE_NAMES_NAT, [8, 16, 128]),
    ]:
        for idx, names, color, marker, arm in [
            (w1, names_d, COLORS["dist"], "o", "Distributed"),
            (w3, names_n, COLORS["native"], "s", "Native"),
        ]:
            x, thr, _, _ = series_points(idx, names)
            ax.plot(
                x,
                thr,
                color=color,
                marker=marker,
                label=arm,
                linewidth=1.25,
                markersize=3.2,
            )
        set_log_callers(ax, ticks)
        ax.set_yscale("log")
        ax.set_title(title, pad=3)
        ax.set_xlabel("Callers", fontsize=7.5)
        ax.set_ylabel("Calls/s", fontsize=7.5)
        ax.tick_params(labelsize=6.8)

    h, l = axes[0].get_legend_handles_labels()
    fig.legend(
        h,
        l,
        loc="outside lower center",
        ncol=2,
        frameon=False,
        fontsize=7.0,
        handlelength=1.6,
        columnspacing=1.2,
    )

    draw_phase_timeline(axes[2], spans, total_s, compact=True)
    axes[2].set_title("Sui mainnet restore phases", pad=3)
    axes[2].tick_params(labelsize=6.8)
    axes[2].set_xlabel("Elapsed time (min)", fontsize=7.5)
    fig.savefig(out, bbox_inches="tight", pad_inches=0.03)
    plt.close(fig)


def plot_read_cost(src, out: Path):
    w1 = workload_index(src["w1_rows"])
    w3 = workload_index(src["w3_rows"])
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
    axes[0].set_yticks(y)
    axes[0].set_yticklabels(labels)
    axes[0].invert_yaxis()
    fig.savefig(out, bbox_inches="tight", pad_inches=0.03)
    plt.close(fig)


def plot_scaling(src, out: Path):
    w1 = workload_index(src["w1_rows"])
    w3 = workload_index(src["w3_rows"])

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
            x, thr, p50, p99 = series_points(idx, names)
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
        ax_t.set_title(title if j < 2 else "50/50 mix (distributed)", pad=4)
        ax_t.set_yscale("log")
        ax_l.set_yscale("log")
        for ax in (ax_t, ax_l):
            set_log_callers(ax, ticks)
            ax.grid(axis="x", alpha=0.15)
        ax_t.set_ylabel("Throughput (calls/s, log)" if j == 0 else "")
        ax_l.set_ylabel("Latency (µs, log)" if j == 0 else "")
        ax_l.set_xlabel("Callers")
        ax_t.tick_params(labelbottom=False)
    axes[1, 0].text(
        0.04,
        0.94,
        "solid = p50\ndashed = p99",
        transform=axes[1, 0].transAxes,
        va="top",
        ha="left",
        fontsize=6.6,
        bbox={"facecolor": "white", "edgecolor": "none", "alpha": 0.75, "pad": 1.5},
    )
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


def agg_cross_entry(entry):
    runs = entry.get("runs") or []
    vals = runs if runs else [entry]
    out = {}
    for key in ("rate_per_device", "p50", "p99"):
        xs = [float(v[key]) for v in vals if v.get(key) is not None]
        out[key] = (fmean(xs), min(xs), max(xs))
    return out


def tier_kind(tier):
    return "native" if tier in ("page cache", "OS-buffered") else "sync"


def plot_value_size(src, out: Path):
    cross = src["cross"]
    stores = [
        ("tidehunter_nvme_rdma", "TideHunter", COLORS["dist"], "o"),
        ("kvrocks", "Kvrocks", COLORS["kvrocks"], "s"),
        ("valkey_rdma", "Valkey RDMA", COLORS["valkey"], "^"),
    ]
    fig, axes = plt.subplots(2, 2, figsize=(7.0, 4.5), constrained_layout=True)
    panel_specs = [
        (axes[0, 0], "writes", "rate_per_device", "Throughput per machine\n(calls/s)", "Writes"),
        (axes[0, 1], "reads", "rate_per_device", "Throughput per machine\n(calls/s)", "Reads"),
        (axes[1, 0], "writes", "p50", "Median latency (µs)", "Writes"),
        (axes[1, 1], "reads", "p50", "Median latency (µs)", "Reads"),
    ]

    for ax, op, metric, ylabel, title in panel_specs:
        entries = cross.get(op, [])
        for backend, label, color, marker in stores:
            for kind, linestyle, face in [
                ("native", "-", color),
                ("sync", "--", "none"),
            ]:
                if op == "reads" and kind == "native":
                    continue
                pts = []
                for size in (512, 4096):
                    match = next(
                        (
                            e
                            for e in entries
                            if e["backend"] == backend
                            and int(e["size"]) == size
                            and tier_kind(e["tier"]) == kind
                        ),
                        None,
                    )
                    if match is None:
                        break
                    stats = agg_cross_entry(match)[metric]
                    pts.append((size, *stats))
                if len(pts) != 2:
                    continue
                xs = [p[0] for p in pts]
                means = [p[1] for p in pts]
                los = [p[2] for p in pts]
                his = [p[3] for p in pts]
                yerr = [
                    [max(m - lo, 0) for m, lo in zip(means, los)],
                    [max(hi - m, 0) for m, hi in zip(means, his)],
                ]
                ax.errorbar(
                    xs,
                    means,
                    yerr=yerr,
                    color=color,
                    linestyle=linestyle,
                    marker=marker,
                    markerfacecolor=face,
                    markeredgecolor=color,
                    capsize=2,
                    elinewidth=0.7,
                    linewidth=1.25,
                    markersize=4.0,
                )
        ax.set_xscale("log", base=2)
        ax.set_xticks([512, 4096])
        ax.set_xticklabels(["512", "4096"])
        ax.xaxis.set_minor_locator(NullLocator())
        ax.set_xlim(350, 6000)
        ax.set_xlabel("Value size (B)")
        ax.set_ylabel(ylabel)
        ax.set_ylim(bottom=0)
        if title:
            ax.set_title(title, pad=4)

    handles = [
        Line2D([0], [0], color=color, marker=marker, label=label)
        for _, label, color, marker in stores
    ] + [
        Line2D([0], [0], color="0.3", linestyle="-", label="page-cache / OS-buffered ack"),
        Line2D(
            [0],
            [0],
            color="0.3",
            linestyle="--",
            marker="o",
            markerfacecolor="none",
            label="synchronous / synced ack",
        ),
    ]
    fig.legend(
        handles=handles,
        loc="outside lower center",
        ncol=3,
        frameon=False,
        handlelength=1.6,
        columnspacing=1.1,
    )
    fig.savefig(out, bbox_inches="tight", pad_inches=0.03)
    plt.close(fig)


def plot_batched_reads(src, out: Path):
    w1 = workload_index(src["w1_rows"])
    w3 = workload_index(src["w3_rows"])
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
            r = idx[name]
            keys_ps.append(
                float(r.get("keys_per_second") or float(r["calls_per_second"]) * k)
            )
            p50s.append(float(r["p50_micros"]))
            p99s.append(float(r["p99_micros"]))
            ks.append(k)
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
    axes[1].text(
        0.04,
        0.94,
        "solid = p50\ndashed = p99",
        transform=axes[1].transAxes,
        va="top",
        ha="left",
        fontsize=6.8,
        bbox={"facecolor": "white", "edgecolor": "none", "alpha": 0.75, "pad": 1.5},
    )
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


def plot_after_write(src, out: Path):
    w1 = workload_index(src["w1_rows"])
    w3 = workload_index(src["w3_rows"])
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


def plot_sui_restore(src, out: Path):
    ts = src["time_series"]
    spans, total_s = sui_phase_spans(
        ts, src["run_summary"], src["phase_timing"], src["phase_events"]
    )
    ingest, verify = sui_rates(ts)

    fig, (ax1, ax2) = plt.subplots(
        2,
        1,
        figsize=(7.0, 4.4),
        gridspec_kw={"height_ratios": [1.0, 1.15]},
        sharex=True,
        constrained_layout=True,
    )
    draw_phase_timeline(ax1, spans, total_s, compact=False)
    ax1.set_title("Phase timeline", pad=4)
    ax1.tick_params(labelbottom=False)
    ax1.set_xlabel("")

    ax2.plot(
        [p[0] for p in ingest],
        [p[1] for p in ingest],
        color=COLORS["ingest"],
        marker="o",
        markersize=3.5,
        label="Object ingestion",
    )
    ax2.plot(
        [p[0] for p in verify],
        [p[1] for p in verify],
        color=COLORS["verify"],
        marker="s",
        markersize=3.5,
        label="Strict verification",
    )
    ax2.set_ylabel("Rate (million objects/s)")
    ax2.set_xlabel("Elapsed time (min)")
    ax2.set_ylim(bottom=0)
    ax2.set_xlim(0, total_s / 60.0 * 1.02)
    ax2.legend(loc="upper left", frameon=False)
    fig.savefig(out, bbox_inches="tight", pad_inches=0.03)
    plt.close(fig)


def plot_cross_store(src, out: Path):
    cross = src["cross"]
    stores = [
        ("tidehunter_nvme_rdma", "TideHunter", COLORS["dist"]),
        ("kvrocks", "Kvrocks", COLORS["kvrocks"]),
        ("valkey_rdma", "Valkey RDMA", COLORS["valkey"]),
    ]
    writes = cross["writes"]
    reads = cross["reads"]

    def get_entry(entries, backend, tier=None):
        found = [
            e
            for e in entries
            if e["backend"] == backend
            and int(e["size"]) == 4096
            and (tier is None or tier_kind(e["tier"]) == tier)
        ]
        return found[0] if found else None

    fig, axes = plt.subplots(2, 2, figsize=(7.0, 4.3), constrained_layout=True)
    x = np.arange(len(stores))
    width = 0.34

    def draw_grouped(ax, entries, metric, tier_mode):
        for i, (backend, _, color) in enumerate(stores):
            if tier_mode == "both":
                tiers = [("native", -width / 2, 0.92, None), ("sync", width / 2, 0.62, "///")]
            else:
                tiers = [("sync", 0.0, 0.62, "///")]
            for kind, offset, alpha, hatch in tiers:
                e = get_entry(entries, backend, kind)
                if e is None:
                    continue
                mean, lo, hi = agg_cross_entry(e)[metric]
                ax.bar(
                    i + offset,
                    mean,
                    width if tier_mode == "both" else width * 1.35,
                    color=color,
                    alpha=alpha,
                    hatch=hatch,
                    edgecolor="black",
                    linewidth=0.4,
                    yerr=[[max(mean - lo, 0)], [max(hi - mean, 0)]],
                    error_kw={"elinewidth": 0.7, "capthick": 0.7, "capsize": 2},
                )
        ax.set_xticks(x)
        ax.set_xticklabels([s[1] for s in stores])
        ax.set_ylim(bottom=0)
        ax.grid(axis="x", visible=False)

    draw_grouped(axes[0, 0], writes, "rate_per_device", "both")
    axes[0, 0].set_title("Writes", pad=4)
    axes[0, 0].set_ylabel("Throughput per machine\n(calls/s)")

    draw_grouped(axes[1, 0], writes, "p99", "both")
    axes[1, 0].set_ylabel("p99 latency (µs)")

    draw_grouped(axes[0, 1], reads, "rate_per_device", "sync")
    axes[0, 1].set_title("Reads", pad=4)
    axes[0, 1].set_ylabel("Throughput per machine\n(calls/s)")

    draw_grouped(axes[1, 1], reads, "p50", "sync")
    axes[1, 1].set_ylabel("Median latency (µs)")

    handles = [
        Patch(facecolor="0.75", edgecolor="black", label="page-cache / OS-buffered ack"),
        Patch(
            facecolor="0.75",
            edgecolor="black",
            hatch="///",
            label="synchronous / synced / FUA ack",
        ),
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


PLOT_FUNCS = {
    "teaser": plot_teaser,
    "read_cost": plot_read_cost,
    "scaling": plot_scaling,
    "value_size": plot_value_size,
    "batched_reads": plot_batched_reads,
    "after_write": plot_after_write,
    "sui_restore": plot_sui_restore,
    "cross_store": plot_cross_store,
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
        src = load_sources(cfg, base)
        out_path = out_dir / cfg["output"]
        PLOT_FUNCS[plot_name](src, out_path)
        generated.append((name, out_path))
        print(f"wrote {name}: {out_path}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
