#!/usr/bin/env python3
"""Draft figures, tables, captions and the list of gaps from result_table.py's CSV.

    python3 result_figures.py --csv results.csv --out draft/

Writes fig-*.pdf, tables.tex, draft.tex (figures with captions, then tables)
and gaps.md. A value that was not measured is a gap in a line or "--" in a
table, never zero. A ring marks a point whose client share is below 95 %.
"""

from __future__ import annotations

import argparse
import csv
import json
import math
from pathlib import Path

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt
from matplotlib.lines import Line2D
from matplotlib.ticker import FuncFormatter, LogLocator, NullFormatter, NullLocator

# series: (label, colour, marker, face, line). One colour per store everywhere
# (Okabe-Ito, colour-blind safe); variants differ by face and line.
BLUE, ORANGE, GREEN, PINK, SKY, RED, BLACK = (
    "#0072B2", "#E69F00", "#009E73", "#CC79A7", "#56B4E9", "#D55E00", "#000000")
SERIES = {
    # Until one full run of the current engine replaces both (Main, 26 Dec).
    "th-rdma": ("TideHunter (RDMA; two runs, two engine versions)", BLUE, "o", BLUE, "-"),
    "th-rdma-reloc": ("TideHunter (RDMA, relocation on; two runs, two engine versions)",
                      BLUE, "o", "white", "-"),
    "th-tcp": ("TideHunter (TCP, provisional)", BLUE, "s", "white", "--"),
    "th-single": ("TideHunter single node (reference)", ORANGE, "s", "white", "-"),
    "valkey": ("Valkey (RDMA)", GREEN, "^", GREEN, "-"),
    "kvrocks": ("Kvrocks (blob files off)", PINK, "D", PINK, "-"),
    "kvrocks-blob": ("Kvrocks (blob files on)", PINK, "D", "white", "--"),
    "tikv": ("TiKV", BLACK, "X", BLACK, "-"),
    "aerospike": ("Aerospike", SKY, "P", SKY, "-"),
    "garnet": ("Garnet", RED, "v", RED, "-"),
}
TABLE_ONLY = {
    "th-rdma-nofree": "TideHunter (RDMA, relocation freed nothing)",
    "th-memory": "TideHunter (RDMA, memory only, 15M keys)",
}
CLASSES = (
    ("page cache", ("th-rdma", "th-tcp", "th-single", "kvrocks", "kvrocks-blob")),
    ("process memory", ("aerospike", "garnet")),
    ("synced every second", ("valkey",)),
    ("synced log", ("tikv",)),
)
SIZES = (256, 1024, 4096, 16384, 65536)
CALLERS = (1, 16, 32, 64)
BATCHES = (4, 16, 32, 64)
HIGHER, LOWER = "(↑ better)", "(↓ better)"

plt.rcParams.update({
    "font.family": "sans-serif",
    "font.sans-serif": ["Liberation Sans", "Arial", "DejaVu Sans"],
    "font.size": 8.0, "axes.titlesize": 8.5, "axes.labelsize": 8.0,
    "legend.fontsize": 8.0, "xtick.labelsize": 7.5, "ytick.labelsize": 7.5,
    "pdf.fonttype": 42, "axes.spines.top": False, "axes.spines.right": False,
    "axes.grid": True, "grid.alpha": 0.25, "grid.linewidth": 0.5,
    "lines.linewidth": 1.2, "lines.markersize": 4.0,
    "figure.constrained_layout.use": True,
})


class Data:
    def __init__(self, path: Path):
        with path.open() as f:
            self.rows = list(csv.DictReader(f))

    def get(self, series: str, cell: str, size: int, use: str | None = None) -> dict | None:
        found = [r for r in self.rows if r["series"] == series and r["cell"] == cell
                 and int(r["value_bytes"]) == size
                 and (use is None or use in r["use"].split())]
        if len(found) > 1:
            raise ValueError(f"{series} {cell} {size} {use}: rows from "
                             f"{[r['fleet'] for r in found]}; narrow 'use' in result_fleets.json")
        return found[0] if found else None


def cell_name(op: str, callers: int, batch: int = 1, grouped: bool = False) -> str:
    part = f"-{'g' if grouped else 'b'}{batch}" if batch > 1 or grouped else ""
    return f"{op}-c{callers}{part}"


def size_label(size: int) -> str:
    return f"{size} B" if size < 1024 else f"{size // 1024} KiB"


def spread(row: dict, column: str) -> tuple | None:
    """(min, max) of the rounds in the column's unit, or None when they differ
    by at most 5 % of the median or there is one round."""
    if column == "values_per_s":
        low, high = (float(row[f"calls_per_s_{end}"]) * int(row["batch"])
                     for end in ("min", "max"))
    else:
        low, high = (float(row[f"{column}_{end}"]) for end in ("min", "max"))
    return (low, high) if high - low > 0.05 * float(row[column]) else None


def line(ax, x: list, rows: list, column: str, scale: float, series: str, **over):
    """One series over categories x; a missing row leaves a gap; rings mark rows
    whose client share is below 95 %; bars show min and max where rounds differ
    by more than 5 %."""
    label, colour, marker, face, style = SERIES[series]
    y = [float(r[column]) / scale if r and r[column] else math.nan for r in rows]
    if all(math.isnan(v) for v in y):
        return
    ax.plot(x, y, color=colour, marker=marker, markerfacecolor=face,
            linestyle=over.get("linestyle", style))
    for at, value, row in zip(x, y, rows):
        if row and not math.isnan(value) and (bounds := spread(row, column)):
            low, high = (b / scale for b in bounds)
            ax.errorbar([at], [value], yerr=[[value - low], [high - value]], fmt="none",
                        ecolor=colour, elinewidth=0.9, capsize=2.0)
    ringed = [(a, b) for a, b, r in zip(x, y, rows)
              if r and float(r["client_share"]) < 0.95 and not math.isnan(b)]
    if ringed:
        ax.plot(*zip(*ringed), linestyle="none", marker="o", markersize=8,
                markerfacecolor="none", markeredgecolor="0.35", markeredgewidth=0.8)


def categories(ax, ticks, labels, xlabel):
    ax.set_xscale("log", base=2)
    ax.set_xticks(ticks)
    ax.set_xticklabels(labels)
    ax.xaxis.set_minor_locator(NullLocator())
    ax.set_xlim(ticks[0] / 1.4, ticks[-1] * 1.4)
    ax.set_xlabel(xlabel)


def log_y(ax):
    ax.set_yscale("log")
    ax.yaxis.set_major_locator(LogLocator(base=10, subs=(1, 2, 5)))
    ax.yaxis.set_major_formatter(FuncFormatter(lambda v, _: f"{v:g}"))
    ax.yaxis.set_minor_formatter(NullFormatter())


def empty_note(ax):
    if not ax.lines:
        ax.text(0.5, 0.5, "no data yet", transform=ax.transAxes, ha="center",
                va="center", color="0.45")


def legend(fig, data: Data, series: list, size: int, use: str, ncol: int = 4):
    handles = []
    for s in series:
        label, colour, marker, face, style = SERIES[s]
        present = any(r["series"] == s and int(r["value_bytes"]) == size
                      and use in r["use"].split() for r in data.rows)
        handles.append(Line2D([0], [0], color=colour, marker=marker, markerfacecolor=face,
                              linestyle=style,
                              label=label if present else f"{label}: no data yet"))
    handles.append(Line2D([0], [0], linestyle="none", marker="o", markersize=8,
                          markerfacecolor="none", markeredgecolor="0.35",
                          label="client share below 95 %"))
    fig.legend(handles=handles, loc="outside upper center", ncol=ncol, frameon=False)


def save(fig, path: Path):
    fig.savefig(path, pad_inches=0.02)
    plt.close(fig)


def fig_reads(data: Data, out: Path):
    series = ["th-rdma", "th-tcp", "th-single", "valkey", "kvrocks", "kvrocks-blob",
              "tikv", "aerospike", "garnet"]
    fig, axes = plt.subplots(1, 3, figsize=(10, 3.2))
    for ax, (column, scale, title) in zip(axes, (
            ("calls_per_s", 1e3, f"thousand reads per second {HIGHER}"),
            ("p50_us", 1, f"median latency, µs {LOWER}"),
            ("p99_us", 1, f"99th percentile, µs {LOWER}"))):
        for s in series:
            rows = [data.get(s, cell_name("read", c), 4096, "callers") for c in CALLERS]
            line(ax, list(CALLERS), rows, column, scale, s)
        categories(ax, list(CALLERS), [str(c) for c in CALLERS], "callers")
        ax.set_title(title)
        if column != "calls_per_s":
            log_y(ax)
        else:
            ax.set_ylim(bottom=0)
    legend(fig, data, series, 4096, "callers")
    save(fig, out / "fig-reads-callers.pdf")


def fig_writes(data: Data, out: Path):
    fig, axes = plt.subplots(3, len(CLASSES), figsize=(10, 6.6), sharey="row",
                             gridspec_kw={"width_ratios": [1.3, 1, 1, 1]})
    for column_index, (durability, series) in enumerate(CLASSES):
        for row_index, (column, scale, ylabel) in enumerate((
                ("calls_per_s", 1e3, f"thousand writes/s {HIGHER}"),
                ("p50_us", 1, f"median, µs {LOWER}"),
                ("p99_us", 1, f"99th percentile, µs {LOWER}"))):
            ax = axes[row_index][column_index]
            for s in series:
                rows = [data.get(s, cell_name("write", c), 4096, "callers") for c in CALLERS]
                line(ax, list(CALLERS), rows, column, scale, s)
            categories(ax, list(CALLERS), [str(c) for c in CALLERS],
                       "callers" if row_index == 2 else "")
            if row_index == 0:
                ax.set_title(f"acknowledged: {durability}")
            if column_index == 0:
                ax.set_ylabel(ylabel)
            if row_index:
                log_y(ax)
            empty_note(ax)
    axes[0][0].set_ylim(bottom=0)
    legend(fig, data, [s for _, group in CLASSES for s in group], 4096, "callers")
    save(fig, out / "fig-writes-callers.pdf")


def fig_batches(data: Data, out: Path):
    series = ["th-rdma-reloc", "th-tcp", "kvrocks", "kvrocks-blob",
              "aerospike", "garnet", "valkey", "tikv"]
    fig, axes = plt.subplots(2, 4, figsize=(10, 4.6), sharey=True)
    for ax, s in zip(axes.flat, series):
        for grouped, style in ((False, "-"), (True, "--")):
            rows = [data.get(s, cell_name("read", 16, b, grouped), 4096, "grouped")
                    for b in BATCHES]
            line(ax, list(BATCHES), rows, "values_per_s", 1e3, s, linestyle=style)
        categories(ax, list(BATCHES), [str(b) for b in BATCHES], "values per call")
        ax.set_title(SERIES[s][0].replace("; ", ";\n"))
        empty_note(ax)
        if ax.lines and all(r is None for r in rows):
            ax.text(0.5, 0.9, "grouped: no data yet", transform=ax.transAxes,
                    ha="center", color="0.45", fontsize=7)
    axes[0][0].set_ylim(bottom=0)
    for ax in axes[:, 0]:
        ax.set_ylabel(f"thousand values/s {HIGHER}")
    fig.legend(handles=[Line2D([0], [0], color="0.3", label="random keys"),
                        Line2D([0], [0], color="0.3", linestyle="--",
                               label="keys written together (grouped)"),
                        Line2D([0], [0], linestyle="none", marker="o", markersize=8,
                               markerfacecolor="none", markeredgecolor="0.35",
                               label="client share below 95 %")],
               loc="outside upper center", ncol=3, frameon=False)
    save(fig, out / "fig-batches-grouped.pdf")


def size_panel(data: Data, ax, series: list, cell: str, column: str):
    for s in series:
        rows = [data.get(s, cell, size, "sizes") for size in SIZES]
        line(ax, list(SIZES), rows, column, 1e3, s)
    categories(ax, list(SIZES), [size_label(s) for s in SIZES], "value size")
    ax.tick_params(axis="x", labelsize=6.5)


def fig_sizes(data: Data, out: Path):
    series = ["th-rdma", "th-tcp", "th-single", "valkey", "kvrocks", "kvrocks-blob",
              "tikv", "aerospike", "garnet"]
    fig, axes = plt.subplots(1, 2, figsize=(10, 3.2))
    for ax, (cell, column, title) in zip(axes, (
            (cell_name("read", 16), "calls_per_s",
             f"single reads, 16 callers, thousand/s {HIGHER}"),
            (cell_name("read", 16, 16), "values_per_s",
             f"batches of 16, 16 callers, thousand values/s {HIGHER}"))):
        size_panel(data, ax, series, cell, column)
        ax.set_title(title)
        ax.set_ylim(bottom=0)
    legend(fig, data, series, 4096, "sizes")
    save(fig, out / "fig-sizes-reads.pdf")

    fig, axes = plt.subplots(2, len(CLASSES), figsize=(10, 4.8), sharey="row")
    for column_index, (durability, group) in enumerate(CLASSES):
        for row_index, (cell, column, ylabel) in enumerate((
                (cell_name("write", 16), "calls_per_s", f"thousand writes/s {HIGHER}"),
                (cell_name("write", 16, 16), "values_per_s",
                 f"batch 16: thousand values/s {HIGHER}"))):
            ax = axes[row_index][column_index]
            size_panel(data, ax, group, cell, column)
            if row_index == 0:
                ax.set_title(f"acknowledged: {durability}")
            if column_index == 0:
                ax.set_ylabel(ylabel)
            empty_note(ax)
    for ax in axes[:, 0]:
        ax.set_ylim(bottom=0)
    legend(fig, data, [s for _, group in CLASSES for s in group], 4096, "sizes")
    save(fig, out / "fig-sizes-writes.pdf")


def fig_single(data: Data, out: Path):
    series = ["th-rdma", "th-tcp", "th-single"]
    fig, axes = plt.subplots(2, 3, figsize=(10, 5))
    for ax, (op, title) in zip(axes[0][:2], (("read", f"reads by callers, 4 KiB {HIGHER}"),
                                             ("write", f"writes by callers, 4 KiB {HIGHER}"))):
        for s in series:
            rows = [data.get(s, cell_name(op, c), 4096, "callers") for c in CALLERS]
            line(ax, list(CALLERS), rows, "calls_per_s", 1e3, s)
        categories(ax, list(CALLERS), [str(c) for c in CALLERS], "callers")
        ax.set_title(title)
    ax = axes[0][2]
    for s in series:
        rows = [data.get(s, cell_name("read", 16, b), 4096, "batches") for b in BATCHES]
        line(ax, list(BATCHES), rows, "values_per_s", 1e3, s)
    categories(ax, list(BATCHES), [str(b) for b in BATCHES], "values per call")
    ax.set_title(f"random batches, 16 callers, 4 KiB {HIGHER}")
    for ax, (cell, column, title) in zip(axes[1], (
            (cell_name("read", 16), "calls_per_s", f"reads, 16 callers {HIGHER}"),
            (cell_name("read", 16, 16), "values_per_s", f"batches of 16 {HIGHER}"),
            (cell_name("write", 16), "calls_per_s", f"writes, 16 callers {HIGHER}"))):
        size_panel(data, ax, series, cell, column)
        ax.set_title(title)
    for ax in axes.flat:
        ax.set_ylim(bottom=0)
    for ax in axes[:, 0]:
        ax.set_ylabel("thousand per second")
    legend(fig, data, series, 4096, "callers", ncol=4)
    save(fig, out / "fig-single-distributed.pdf")


# --- tables ---

def tex(text: str) -> str:
    return text.replace("%", r"\%").replace("_", r"\_").replace("#", r"\#")


def value(row: dict | None, column: str) -> str:
    if row is None or not row[column]:
        return "--"
    mark = r"$^{\ast}$" if float(row["client_share"]) < 0.95 else ""
    mark += r"$^{1}$" if row["rounds"] == "1" else ""
    return f"{float(row[column]):,.0f}".replace(",", r"\,") + mark


def table(caption: str, head: list, body: list) -> str:
    cols = "l" + "r" * (len(head) - 1)
    lines = [r"\begin{table}[H]\centering\footnotesize",
             rf"\caption{{{caption}}}",
             rf"\begin{{tabular}}{{{cols}}}\toprule",
             " & ".join(head) + r"\\\midrule"]
    lines += [" & ".join(row) + r"\\" for row in body]
    lines += [r"\bottomrule\end{tabular}\end{table}", ""]
    return "\n".join(lines)


def tables(data: Data) -> str:
    names = {s: v[0] for s, v in SERIES.items()} | TABLE_ONLY
    # The common data set only; TideHunter's memory-only run has its own table.
    order = ["th-rdma", "th-rdma-reloc", "th-rdma-nofree", "th-tcp", "th-single",
             "valkey", "kvrocks", "kvrocks-blob", "tikv", "aerospike", "garnet"]

    def rows_for(size: int, cells: list) -> list:
        """(series, [row per cell]) for every series with any of these cells."""
        found = []
        for s in order:
            rows = []
            for cell, use in cells:
                # One row per series, cell and size; prefer the fleet the
                # figures use, else the only fleet.
                pick = data.get(s, cell, size, use) if use else None
                if pick is None:
                    same = [r for r in data.rows if r["series"] == s and r["cell"] == cell
                            and int(r["value_bytes"]) == size]
                    pick = same[0] if len(same) == 1 else None
                rows.append(pick)
            if any(rows):
                found.append((s, rows))
        return found

    parts = []
    cells = [(cell_name("read", c), "callers") for c in CALLERS]
    head = ["store"] + [f"c{c}" for c in CALLERS] + ["p50 c64", "p99 c64"]
    body = [[tex(names[s])] + [value(r, "calls_per_s") for r in rows]
            + [value(rows[-1], "p50_us"), value(rows[-1], "p99_us")]
            for s, rows in rows_for(4096, cells)]
    parts.append(table("Reads per second, 4 KiB, by callers; latency in $\\mu$s at 64 callers.",
                       head, body))
    cells = [(cell_name("write", c), "callers") for c in CALLERS]
    body = [[tex(names[s]), DURABILITY_OF.get(s, "page cache")]
            + [value(r, "calls_per_s") for r in rows]
            + [value(rows[-1], "p50_us"), value(rows[-1], "p99_us")]
            for s, rows in rows_for(4096, cells)]
    parts.append(table("Writes per second, 4 KiB, by callers, with the durability class of an "
                       "acknowledged write; latency in $\\mu$s at 64 callers.",
                       ["store", "durability"] + [f"c{c}" for c in CALLERS]
                       + ["p50 c64", "p99 c64"], body))
    for grouped, title in ((False, "random keys"), (True, "keys written together")):
        use = "grouped" if grouped else "batches"
        cells = [(cell_name("read", 16, b, grouped), use) for b in BATCHES]
        body = [[tex(names[s])] + [value(r, "values_per_s") for r in rows]
                for s, rows in rows_for(4096, cells)]
        kind = "g" if grouped else "b"
        parts.append(table(f"Values per second in batched reads, {title}, 4 KiB, 16 callers.",
                           ["store"] + [f"{kind}{b}" for b in BATCHES], body))
    cells = [(cell_name("write", 16, b), "batches") for b in BATCHES]
    body = [[tex(names[s])] + [value(r, "values_per_s") for r in rows]
            for s, rows in rows_for(4096, cells)]
    parts.append(table("Values per second in batched writes, 4 KiB, 16 callers.",
                       ["store"] + [f"b{b}" for b in BATCHES], body))
    cells = [(cell_name("mixed", c), "callers") for c in CALLERS]
    body = [[tex(names[s])] + [value(r, "calls_per_s") for r in rows]
            + [value(rows[-1], "p50_us"), value(rows[-1], "write_p50_us")]
            for s, rows in rows_for(4096, cells)]
    parts.append(table("Operations per second, 50/50 mix, 4 KiB; median read and write "
                       "latency in $\\mu$s at 64 callers.",
                       ["store"] + [f"c{c}" for c in CALLERS] + ["read p50", "write p50"], body))
    cells = [("read-c64-recent", None), ("write-c64-1800s", None)]
    body = [[tex(names[s])] + [value(r, "values_per_s") for r in rows]
            for s, rows in rows_for(4096, cells)]
    parts.append(table("Other cells, 4 KiB, 64 callers: reads of recently written keys and "
                       "30 min of overwrites.", ["store", "recent", "30 min"], body))
    memory = [r for r in data.rows if r["series"] == "th-memory"]
    parts.append(table("TideHunter over RDMA with all data in memory (15M keys, not the common "
                       "data set; not comparable with the rows above).",
                       ["cell", "calls/s", "values/s", "p50", "p99"],
                       [[tex(r["cell"]), value(r, "calls_per_s"), value(r, "values_per_s"),
                         value(r, "p50_us"), value(r, "p99_us")] for r in memory]))
    for cell, column, title in (
            (cell_name("read", 16), "calls_per_s", "Reads per second, 16 callers"),
            (cell_name("read", 16, 16), "values_per_s", "Batches of 16, values per second"),
            (cell_name("write", 16), "calls_per_s", "Writes per second, 16 callers"),
            (cell_name("write", 16, 16), "values_per_s",
             "Write batches of 16, values per second")):
        body = []
        for s in order:
            rows = [data.get(s, cell, size, "sizes") for size in SIZES]
            if any(rows):
                body.append([tex(names[s])] + [value(r, column) for r in rows])
            if cell == cell_name("read", 16, 16):
                helpers = [data.get(s, cell + "-w16", size, "sizes") for size in SIZES]
                if any(helpers):
                    body.append([tex(names[s] + ", 16 reader threads")]
                                + [value(r, column) for r in helpers])
        parts.append(table(f"{title}, by value size.",
                           ["store"] + [size_label(s) for s in SIZES], body))
    return "\n".join(parts)


DURABILITY_OF = {"valkey": "synced 1 s", "tikv": "synced log",
                 "aerospike": "process memory", "garnet": "process memory"}


def setup_tables(resources: list, planned: list) -> str:
    """Memory per server and in total; disk use and bytes written."""
    names = {s: v[0] for s, v in SERIES.items()} | TABLE_ONLY
    memory = {}
    for r in resources:
        key = (names[r["series"]], r["servers"], r["server_memory_gib"],
               r["coordinator_memory_gib"], r["memory_total_gib"])
        memory.setdefault(key, None)
    body = [[tex(store), servers, f"{float(server):.0f}",
             f"{float(coordinator):.0f}" if float(coordinator) else "--",
             f"{float(total):.0f}"]
            for store, servers, server, coordinator, total in memory]
    body += [[tex(f"{p['store']} (planned: {p['note']})"), str(p["servers"]),
              str(p["server_memory_gib"]), "--",
              str(p["servers"] * p["server_memory_gib"])] for p in planned]
    out = table("Memory limit of each store, page cache included (GiB).",
                ["store", "servers", "per server", "on the client", "total"], body)

    def amount(value: str) -> str:
        return f"{float(value):,.0f}".replace(",", r"\,") if value else "--"

    # One row per case that wrote; the disk is sampled for the server stores only.
    body = [[tex(names[r["series"]]),
             tex(f"{r['fleet']}, {size_label(int(r['value_bytes']))}"),
             amount(r["disk_start_gb"]),
             amount(r["written_gb"]), amount(r["written_30min_gb"]),
             amount(r["disk_end_gb"]), tex(r["freed"] or "not measured")]
            for r in resources if float(r["written_gb"])]
    out += table("Disk space over all servers (GB): in use at the first and the last disk "
                 "sample of the measured cells, logical bytes written by the write cells (all, "
                 "and the 30 min overwrite), and space freed. TideHunter's disk use is not "
                 "sampled.",
                 ["store", "run", "first sample", "written", "30 min", "last sample",
                  "freed"], body)
    return out


# --- captions and gaps ---

SETUP = (
    "Comparison runs of 25 and 26 December 2026: three storage machines and one application "
    "machine (z4m-highmem-16), one zone, one copy of each value, 87.9M random 32-byte keys "
    "with 4~KiB values (360~GB). Each disk store had 120~GiB of server memory over the fleet, "
    "page cache included, so part of the reads come from memory; the share was not measured "
    "per cell. Each cell is the median of three rounds of 60~s unless marked; bars show "
    "minimum and maximum where the rounds differ by more than 5~\\%. A ring (or "
    "$^{\\ast}$) marks a client share below 95~\\%: the client, not only the store, may set "
    "that value. TideHunter over RDMA comes from two runs with two engine versions.")
TRANSPORT = (
    "Transport: TideHunter and Valkey over RDMA (TideHunter also over TCP, a provisional "
    "run of a fleet that failed), Kvrocks, TiKV, Aerospike and Garnet over TCP; single-node "
    "TideHunter is one machine without a network, a reference.")
DURABILITY_TEXT = (
    "Acknowledged write: TiKV after a synced Raft log; Valkey in the page cache, its file "
    "synced every second; TideHunter and Kvrocks in the page cache; Aerospike and Garnet in "
    "process memory, so a process crash can lose it.")
STORE_NOTES = (
    "Aerospike reads and writes its files through the page cache (direct-files false). Garnet "
    "did not clean its disk (compaction none, because of garnet issue 2510): 222~GB per server "
    "after the fill, 4{,}349~GB at the end. TideHunter's write cells ran without relocation, "
    "so they pay no cleaning. TiKV ran from one client machine that was near its CPU limit. "
    "Valkey has no numbers yet.")
# Every figure carries the same labels: transport, durability, memory, client limit, and
# each store's deviations.
LABELS_TEXT = " ".join((TRANSPORT, DURABILITY_TEXT, SETUP, STORE_NOTES))
FIGURES = tuple((name, what + " " + LABELS_TEXT) for name, what in (
    ("fig-reads-callers", "Point reads over callers, 4~KiB."),
    ("fig-writes-callers", "Overwrites over callers, 4~KiB, one column per durability class; "
     "do not compare across columns as if they promised the same."),
    ("fig-batches-grouped", "Batched reads with 16 callers, 4~KiB: random keys against keys "
     "that were written together: TideHunter writes them in one frame on one owner; the "
     "hash-placed stores split them over their servers."),
    ("fig-sizes-reads", "Reads by value size. Only single-node TideHunter has other sizes "
     "than 4~KiB so far (16 and 64~KiB; batches as sequential gets); its runs use 16 or "
     "64~KiB values, not the 4~KiB setup below."),
    ("fig-sizes-writes", "Writes by value size, one column per durability class."),
    ("fig-single-distributed", "Distributed TideHunter against single-node TideHunter. The "
     "single-node 4~KiB runs are not finished, and the distributed store has no 16 or "
     "64~KiB runs, so no point compares the two yet."),
))


def draft_tex() -> str:
    lines = [r"\documentclass{article}",
             r"\usepackage[landscape,margin=1.5cm]{geometry}",
             r"\usepackage{graphicx,booktabs,float}",
             r"\title{Store comparison: draft figures and tables (not for the paper)}",
             r"\date{}", r"\begin{document}\maketitle",
             r"Missing values are gaps in the lines and ``--'' in the tables. "
             r"Rows are not final until each store's row in the fairness audit is complete.", ""]
    for name, caption in FIGURES:
        lines += [r"\begin{figure}[H]\centering",
                  rf"\includegraphics[width=\linewidth,height=0.72\textheight,keepaspectratio]{{{name}.pdf}}",
                  rf"\caption{{{caption}}}", r"\end{figure}", r"\clearpage", ""]
    lines += [r"\section*{Tables}",
              r"$^{\ast}$ client share below 95~\%; $^{1}$ one round only. " + SETUP,
              r"\input{tables.tex}", r"\end{document}", ""]
    return "\n".join(lines)


def expected(size: int) -> list:
    """The cells the plan runs at one value size."""
    if size >= 16384:
        return ([cell_name("read", 16), cell_name("read", 16, 16),
                 cell_name("write", 16), cell_name("write", 16, 16)])
    cells = [cell_name(op, c) for op in ("read", "write", "mixed") for c in CALLERS]
    cells += [cell_name(op, 16, b) for op in ("read", "write") for b in BATCHES]
    cells.append("read-c64-recent")
    if size == 4096:
        cells += [cell_name("read", 16, b, True) for b in BATCHES] + ["write-c64-1800s"]
    return cells


PLANNED = {
    # store: (series that count, value sizes the plan runs)
    "TideHunter (RDMA)": (("th-rdma", "th-rdma-reloc", "th-rdma-nofree"), SIZES),
    "TideHunter (TCP)": (("th-tcp",), (4096,)),
    "TideHunter single node": (("th-single",), SIZES),
    "Valkey": (("valkey",), SIZES),
    "Kvrocks (blob off)": (("kvrocks",), SIZES),
    "Kvrocks (blob on)": (("kvrocks-blob",), (4096, 16384, 65536)),
    "TiKV": (("tikv",), SIZES),
    "Aerospike": (("aerospike",), SIZES),
    "Garnet": (("garnet",), SIZES),
    "3FS (reference, not ranked)": (("3fs",), (4096, 16384, 65536)),
}


def gaps(data: Data) -> str:
    lines = ["# Gaps of the store comparison (from results.csv)", "",
             "Planned cells with no valid row. Cells: op-callers[-b|g batch].", ""]
    for store, (series, sizes) in PLANNED.items():
        have = {(int(r["value_bytes"]), r["cell"]) for r in data.rows if r["series"] in series}
        missing = []
        for size in sizes:
            wanted = expected(size)
            lost = [c for c in wanted if (size, c) not in have]
            if len(lost) == len(wanted):
                missing.append(f"{size_label(size)}: all")
            elif lost:
                missing.append(f"{size_label(size)}: {', '.join(lost)}")
        lines.append(f"- {store}: {'; '.join(missing) if missing else 'none'}")
    return "\n".join(lines) + "\n"


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--csv", type=Path, required=True)
    parser.add_argument("--out", type=Path, required=True)
    parser.add_argument("--list", type=Path,
                        default=Path(__file__).with_name("result_fleets.json"))
    args = parser.parse_args()
    args.out.mkdir(parents=True, exist_ok=True)
    data = Data(args.csv)
    for draw in (fig_reads, fig_writes, fig_batches, fig_sizes, fig_single):
        draw(data, args.out)
    with (args.csv.with_name("resources.csv")).open() as f:
        resources = list(csv.DictReader(f))
    listed = json.loads(args.list.read_text())
    (args.out / "tables.tex").write_text(
        setup_tables(resources, listed["planned_memory"]) + tables(data))
    (args.out / "draft.tex").write_text(draft_tex())
    (args.out / "gaps.md").write_text(gaps(data))
    print(f"wrote figures, tables.tex, draft.tex and gaps.md to {args.out}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
