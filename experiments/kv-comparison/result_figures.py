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
    "th-rdma": ("TideHunter (RDMA)", BLUE, "o", BLUE, "-"),
    "th-rdma-reloc": ("TideHunter (RDMA, relocation on)", BLUE, "o", "white", "-"),
    # Both TCP rows ran with the initiator's work queue unbound.
    "th-tcp": ("TideHunter (TCP, image qdisc)", BLUE, "s", "white", "--"),
    "th-tcp-fq": ("TideHunter (TCP, fq on the owners)", BLUE, "d", "white", ":"),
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
    ("page cache", ("th-rdma", "th-tcp", "th-tcp-fq", "th-single", "kvrocks", "kvrocks-blob")),
    ("process memory", ("aerospike", "garnet")),
    ("synced every second", ("valkey",)),
    ("synced log", ("tikv",)),
)
SIZES = (256, 1024, 4096, 16384, 65536)
CALLERS = (1, 16, 32, 64)
BATCHES = (4, 16, 32, 64)
HIGHER, LOWER = "↑ higher is better", "↓ lower is better"
# Text width of the paper's two-column format, in inches.
FULL = 7.0
# Panel titles where the series label is too long.
SHORT = {"th-rdma": "TideHunter, RDMA", "th-rdma-reloc": "TideHunter, RDMA",
         "th-tcp": "TideHunter, TCP", "th-tcp-fq": "TideHunter, TCP, fq", "kvrocks": "Kvrocks", "kvrocks-blob": "Kvrocks, blob files",
         "aerospike": "Aerospike", "garnet": "Garnet", "valkey": "Valkey", "tikv": "TiKV"}
TWO_RUNS = "two runs, two engine versions"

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
            self.rows = [r for r in csv.DictReader(f) if "not published" not in r["marks"]]

    def get(self, series: str, cell: str, size: int, use: str | None = None) -> dict | None:
        found = [r for r in self.rows if r["series"] == series and r["cell"] == cell
                 and int(r["value_bytes"]) == size
                 and (use is None or use in r["use"].split())]
        if len(found) > 1:
            raise ValueError(f"{series} {cell} {size} {use}: rows from "
                             f"{[r['fleet'] for r in found]}; narrow 'use' in result_fleets.json")
        return found[0] if found else None

    def mixed_engines(self, series: str) -> bool:
        """TideHunter's line still joins two runs of two engine versions."""
        return series.startswith("th-rdma") and any(
            r["series"] == series and TWO_RUNS in r["marks"] for r in self.rows)

    def label(self, series: str) -> str:
        label = SERIES[series][0] if series in SERIES else TABLE_ONLY[series]
        if series == "th-tcp" and any(r["series"] == series and "provisional" in r["marks"]
                                      for r in self.rows):
            label = "TideHunter (TCP, provisional)"
        return f"{label}; {TWO_RUNS}" if self.mixed_engines(series) else label

    def grouped_tidehunter(self) -> str:
        """The TideHunter RDMA series that holds grouped reads."""
        if self.get("th-rdma", cell_name("read", 16, 16, True), 4096, "grouped"):
            return "th-rdma"
        return "th-rdma-reloc"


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


def better(ax, note: str):
    """The panel's better direction: above its top-left corner, as in the paper."""
    ax.annotate(note, xy=(0, 1), xycoords="axes fraction", xytext=(0, 1.5),
                textcoords="offset points", ha="left", va="bottom", fontsize=7,
                color="0.2", annotation_clip=False)


def title(ax, text: str):
    """A panel title above the better-direction mark."""
    ax.set_title(text, pad=11)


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
        label = data.label(s)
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
    series = ["th-rdma", "th-tcp", "th-tcp-fq", "th-single", "valkey", "kvrocks",
              "kvrocks-blob", "tikv", "aerospike", "garnet"]
    fig, axes = plt.subplots(1, 3, figsize=(FULL, 3.0))
    for ax, (column, scale, text, note) in zip(axes, (
            ("calls_per_s", 1e3, "thousand reads per second", HIGHER),
            ("p50_us", 1, "median latency (µs)", LOWER),
            ("p99_us", 1, "99th percentile (µs)", LOWER))):
        for s in series:
            rows = [data.get(s, cell_name("read", c), 4096, "callers") for c in CALLERS]
            line(ax, list(CALLERS), rows, column, scale, s)
        categories(ax, list(CALLERS), [str(c) for c in CALLERS], "callers")
        title(ax, text)
        better(ax, note)
        if column != "calls_per_s":
            log_y(ax)
        else:
            ax.set_ylim(bottom=0)
    legend(fig, data, series, 4096, "callers", ncol=2)
    save(fig, out / "fig-reads-callers.pdf")


def fig_writes(data: Data, out: Path):
    fig, axes = plt.subplots(3, len(CLASSES), figsize=(FULL, 6.2), sharey="row",
                             gridspec_kw={"width_ratios": [1.3, 1, 1, 1]})
    for column_index, (durability, series) in enumerate(CLASSES):
        for row_index, (column, scale, ylabel, note) in enumerate((
                ("calls_per_s", 1e3, "thousand writes per second", HIGHER),
                ("p50_us", 1, "median (µs)", LOWER),
                ("p99_us", 1, "99th percentile (µs)", LOWER))):
            ax = axes[row_index][column_index]
            for s in series:
                rows = [data.get(s, cell_name("write", c), 4096, "callers") for c in CALLERS]
                line(ax, list(CALLERS), rows, column, scale, s)
            categories(ax, list(CALLERS), [str(c) for c in CALLERS],
                       "callers" if row_index == 2 else "")
            if row_index == 0:
                title(ax, durability)
            better(ax, note)
            if column_index == 0:
                ax.set_ylabel(ylabel)
            if row_index:
                log_y(ax)
            empty_note(ax)
    axes[0][0].set_ylim(bottom=0)
    legend(fig, data, [s for _, group in CLASSES for s in group], 4096, "callers", ncol=2)
    save(fig, out / "fig-writes-callers.pdf")


def fig_batches(data: Data, out: Path):
    series = [data.grouped_tidehunter(), "th-tcp", "kvrocks", "kvrocks-blob",
              "aerospike", "garnet", "valkey", "tikv"]
    fig, axes = plt.subplots(2, 4, figsize=(FULL, 4.4), sharey=True)
    for ax, s in zip(axes.flat, series):
        for grouped, style in ((False, "-"), (True, "--")):
            rows = [data.get(s, cell_name("read", 16, b, grouped), 4096, "grouped")
                    for b in BATCHES]
            line(ax, list(BATCHES), rows, "values_per_s", 1e3, s, linestyle=style)
        if s == "th-tcp":
            # The fq row has its reads only; its points stand beside the image row.
            for grouped in (False, True):
                line(ax, list(BATCHES),
                     [data.get("th-tcp-fq", cell_name("read", 16, b, grouped), 4096,
                               "grouped") for b in BATCHES],
                     "values_per_s", 1e3, "th-tcp-fq")
        categories(ax, list(BATCHES), [str(b) for b in BATCHES], "values per call")
        # The grouped reads come from the run with relocation on, which failed later.
        title(ax, SHORT[s] + ("\n(relocation on, failed run)" if s == "th-rdma-reloc" else ""))
        better(ax, HIGHER)
        empty_note(ax)
        if ax.lines and all(r is None for r in rows):
            ax.text(0.5, 0.9, "grouped: no data yet", transform=ax.transAxes,
                    ha="center", color="0.45", fontsize=7)
    axes[0][0].set_ylim(bottom=0)
    for ax in axes[:, 0]:
        ax.set_ylabel("thousand values per second")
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
    series = ["th-rdma", "th-tcp", "th-tcp-fq", "th-single", "valkey", "kvrocks",
              "kvrocks-blob", "tikv", "aerospike", "garnet"]
    fig, axes = plt.subplots(1, 2, figsize=(FULL, 3.0))
    for ax, (cell, column, text) in zip(axes, (
            (cell_name("read", 16), "calls_per_s", "reads, thousand per second"),
            (cell_name("read", 16, 16), "values_per_s",
             "batches of 16, thousand values/s"))):
        size_panel(data, ax, series, cell, column)
        title(ax, text)
        better(ax, HIGHER)
        ax.set_ylim(bottom=0)
    legend(fig, data, series, 4096, "sizes", ncol=2)
    save(fig, out / "fig-sizes-reads.pdf")

    fig, axes = plt.subplots(2, len(CLASSES), figsize=(FULL, 4.6), sharey="row")
    for column_index, (durability, group) in enumerate(CLASSES):
        for row_index, (cell, column, ylabel) in enumerate((
                (cell_name("write", 16), "calls_per_s", "thousand writes per second"),
                (cell_name("write", 16, 16), "values_per_s",
                 "batch 16: thousand values/s"))):
            ax = axes[row_index][column_index]
            size_panel(data, ax, group, cell, column)
            if row_index == 0:
                title(ax, durability)
            better(ax, HIGHER)
            if column_index == 0:
                ax.set_ylabel(ylabel)
            empty_note(ax)
    for ax in axes[:, 0]:
        ax.set_ylim(bottom=0)
    legend(fig, data, [s for _, group in CLASSES for s in group], 4096, "sizes", ncol=2)
    save(fig, out / "fig-sizes-writes.pdf")


def fig_single(data: Data, out: Path):
    """Single-node against distributed TideHunter at 4 KiB."""
    series = ["th-rdma", "th-tcp", "th-tcp-fq", "th-single"]
    fig, axes = plt.subplots(2, 3, figsize=(FULL, 4.4))
    for row_axes, op, noun in ((axes[0], "read", "reads"), (axes[1], "write", "writes")):
        for ax, column, scale, text, note in (
                (row_axes[0], "calls_per_s", 1e3, f"thousand {noun} per second", HIGHER),
                (row_axes[1], "p50_us", 1, f"median {op} latency (µs)", LOWER)):
            for s in series:
                rows = [data.get(s, cell_name(op, c), 4096, "callers") for c in CALLERS]
                line(ax, list(CALLERS), rows, column, scale, s)
            categories(ax, list(CALLERS), [str(c) for c in CALLERS], "callers")
            title(ax, text)
            better(ax, note)
    for ax, grouped, text in ((axes[0][2], False, "random batches, values"),
                              (axes[1][2], True, "grouped batches, values")):
        for s in series:
            # Distributed TideHunter's grouped reads are in its grouped run.
            own = data.grouped_tidehunter() if grouped and s == "th-rdma" else s
            use = "grouped" if grouped else "batches"
            rows = [data.get(own, cell_name("read", 16, b, grouped), 4096, use)
                    for b in BATCHES]
            line(ax, list(BATCHES), rows, "values_per_s", 1e3, own)
        # 16 reader threads ran for 16 and 64 values only: points, no line.
        helpers = [(b, data.get("th-single", cell_name("read", 16, b, grouped) + "-w16",
                                4096, use)) for b in BATCHES]
        for b, r in helpers:
            if not r:
                continue
            y = float(r["values_per_s"]) / 1e3
            ax.plot([b], [y], linestyle="none", marker="*", markersize=8, color=ORANGE)
            if float(r["client_share"]) < 0.95:
                ax.plot([b], [y], linestyle="none", marker="o", markersize=10,
                        markerfacecolor="none", markeredgecolor="0.35", markeredgewidth=0.8)
        categories(ax, list(BATCHES), [str(b) for b in BATCHES], "values per call")
        title(ax, text + " (thousand/s)")
        better(ax, HIGHER)
    for ax in axes.flat:
        ax.set_ylim(bottom=0)
    legend(fig, data, series, 4096, "callers", ncol=2)
    fig.legend(handles=[Line2D([0], [0], color=ORANGE, linestyle="none", marker="*",
                               markersize=8,
                               label="single node, 16 reader threads (16 and 64 values)")],
               loc="outside lower center", frameon=False)
    save(fig, out / "fig-single-4k.pdf")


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
    names = {s: data.label(s) for s in [*SERIES, *TABLE_ONLY]}
    # The common data set only; TideHunter's memory-only run has its own table.
    order = ["th-rdma", "th-rdma-reloc", "th-rdma-nofree", "th-tcp", "th-tcp-fq", "th-single",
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


def setup_tables(data: Data, resources: list, planned: list) -> str:
    """Memory per server and in total; disk use and bytes written."""
    names = {s: data.label(s) for s in [*SERIES, *TABLE_ONLY]}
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
             amount(r["written_gb"]), amount(r["written_30min_gb"]),
             amount(r["disk_end_gb"]), tex(r["freed"] or "not measured")]
            for r in resources if float(r["written_gb"])]
    out += table("Disk space over all servers (GB): logical bytes written by the write cells "
                 "(all, and the 30 min overwrite), in use at the last disk sample, taken during "
                 "the last write cells, and space freed. TideHunter's disk use is not sampled.",
                 ["store", "run", "written", "30 min", "in use after", "freed"], body)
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
    "after the fill, 4{,}349~GB at the end. Distributed TideHunter over RDMA wrote its single "
    "values without relocation, so these writes pay no cleaning; its batched and grouped reads "
    "come from a second run with relocation on, which failed later in its 30~min overwrite; single-node TideHunter relocated at 5~\\%, "
    "which did not keep up. TiKV ran from one client machine that was near its CPU limit. "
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
    ("fig-single-4k", "Single-node against distributed TideHunter, 4~KiB. Single-node batches "
     "are sequential gets; the stars spread them over 16 reader threads. Single-node "
     "writes ran with relocation at 5~\\%, distributed RDMA writes without relocation."),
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
                  rf"\includegraphics[width=\linewidth,height=0.68\textheight,keepaspectratio]{{{name}.pdf}}",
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
        setup_tables(data, resources, listed["planned_memory"]) + tables(data))
    (args.out / "draft.tex").write_text(draft_tex())
    (args.out / "gaps.md").write_text(gaps(data))
    print(f"wrote figures, tables.tex, draft.tex and gaps.md to {args.out}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
