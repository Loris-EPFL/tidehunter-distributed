#!/usr/bin/env python3
"""Write the numbers and tables of the text from data/ into tables/.

The text never types a measured number: it uses \\val{key}, defined in
tables/numbers.tex, and \\input of the generated tables. An unknown key stops
the build. Run by plots/make_figures.py.
"""

from __future__ import annotations

import json
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
DATA = ROOT / "data"
TABLES = ROOT / "tables"

SIZES = {1024: "1k", 4096: "4k", 16384: "16k"}
SIZE_TEXT = {"1k": "1 KiB", "4k": "4 KiB", "16k": "16 KiB"}
# Key prefix -> rows file: distributed, single-node, distributed with the new
# write setting (window C).
ARMS = {"d": "w1-rows.json", "s": "w3-rows.json", "c": "wc-rows.json"}
WRITE_NAMES = ["write-c1", "write-c8", "write-c16", "sweep-write-c64"]


def load(name: str):
    return json.loads((DATA / name).read_text())


def thousands(value: float) -> str:
    return f"{value:,.0f}".replace(",", "{,}")


def rows_by_key() -> dict:
    return {
        (arm, SIZES[r["value_size"]], r["workload"]): r
        for arm, name in ARMS.items()
        for r in load(name)
    }


def row_values(rows: dict) -> dict:
    values = {}
    for (arm, size, name), r in rows.items():
        key = f"{arm}.{size}.{name}"
        values[f"{key}.ops"] = thousands(r["calls_per_second"])
        values[f"{key}.p50"] = thousands(r["p50_micros"])
        values[f"{key}.p99"] = thousands(r["p99_micros"])
        if r["value_bytes_written"] and "fabric_write_bytes" in r:
            written = r["value_bytes_written"]
            values[f"fabric.{key}"] = f"{r['fabric_write_bytes'] / written:.2f}"
            values[f"reads.{key}"] = f"{r['owner_rdma_reads'] / (written / r['value_size']):.2f}"
    for (arm, size, name), r in rows.items():
        if arm != "s" and ("s", size, name) in rows:
            ratio = r["calls_per_second"] / rows["s", size, name]["calls_per_second"]
            if arm == "d":
                values[f"ratio.{size}.{name}"] = f"{ratio:.2f}"
                values[f"pct.{size}.{name}"] = f"{100 * ratio:.0f}"
                values[f"times.{size}.{name}"] = f"{ratio:.1f}"
        if arm == "c":
            change = 100 * (r["calls_per_second"] / rows["d", size, name]["calls_per_second"] - 1)
            values[f"chg.{size}.{name}"] = f"{change:+.0f}"
    for size in SIZES.values():
        extra = rows["d", size, "read-c1"]["p50_micros"] - rows["s", size, "read-c1"]["p50_micros"]
        values[f"netcost.{size}"] = f"{extra:.0f}"
    return values


def spread_values(rows: dict) -> dict:
    """Largest difference between the two runs of one read within one cell."""
    spread = 0.0
    for arm in ("d", "s"):
        for size in SIZES.values():
            for name in ("read-c1", "read-c16"):
                first = rows[arm, size, name]["calls_per_second"]
                again = rows[arm, size, f"{name}-again"]["calls_per_second"]
                spread = max(spread, abs(again / first - 1))
    return {"spread.reads": f"{100 * spread:.0f}"}


def summary_values(rows: dict) -> dict:
    """Ranges over all workloads of one kind."""
    reads = [r["calls_per_second"] / rows["s", size, name]["calls_per_second"]
             for (arm, size, name), r in rows.items()
             if arm == "d" and ("s", size, name) in rows
             and name.startswith(("read-c", "sweep-read-c"))
             and not name.endswith(("again", "post", "polled"))]
    drop = max(1 - rows[arm, size, "read-c16-post"]["calls_per_second"]
               / rows[arm, size, "read-c16"]["calls_per_second"]
               for arm in ("d", "s") for size in SIZES.values())
    values = {
        "read.pct.min": f"{100 * min(reads):.0f}",
        "read.pct.max": f"{100 * max(reads):.0f}",
        "after.maxdrop": f"{100 * drop:.0f}",
    }
    for arm in ("d", "s"):
        peak = max(r["peak_anon_kib"] for (a, _, _), r in rows.items() if a == arm)
        values[f"mem.{arm}.max"] = f"{peak / 2**20:.0f}"
    return values


def write_plateau(rows: dict) -> dict:
    """Value bytes per second of single-node writes with 8 or more callers."""
    rates = [
        rows["s", size, name]["keys_per_second"] * value_size / 1e9
        for value_size, size in SIZES.items() if value_size >= 4096
        for name in WRITE_NAMES[1:] + ["write-batch-k16-c16"]
        if ("s", size, name) in rows
    ]
    return {"plateau.min": f"{min(rates):.1f}", "plateau.max": f"{max(rates):.1f}"}


def case_values(cases: list) -> dict:
    values = {}
    for c in cases:
        if c["rows_file"] == "wc-rows.json":
            continue
        size = SIZES[c["value_size"]]
        arm = "d" if c["arm"] == "distributed" else "s"
        values[f"reopen.{arm}.{size}.fill"] = f"{c['reopen_after_fill_s']:.1f}"
        values[f"reopen.{arm}.{size}.longest"] = f"{c['reopen_longest_s']:.1f}"
        logical = c["writes_per_thread"] * c["write_threads"] * c["value_size"]
        values[f"data.{size}.gb"] = f"{logical / 1e9:.0f}"
        values[f"data.{size}.keys"] = f"{c['writes_per_thread'] * c['write_threads'] / 1e6:.0f}"
    return values


def revisions(cases: list, runs: dict) -> dict:
    by_file = {c["rows_file"]: c["engine_commit"][:8] for c in cases}
    return {
        "rev.pair": by_file["w1-rows.json"],
        "rev.setting": by_file["wc-rows.json"],
        "rev.final": runs["w2-final"]["engine_commit"][:8],
    }


def steady_rate(run: dict) -> float:
    """Objects per second between the first and last sample during insertion."""
    mid = [s for s in run["samples"] if 0 < s["objects_inserted"] < run["objects"]]
    return ((mid[-1]["objects_inserted"] - mid[0]["objects_inserted"])
            / (mid[-1]["elapsed_s"] - mid[0]["elapsed_s"]))


def restore_summary(run: dict) -> dict:
    samples = run["samples"]
    summary = {
        "anon": max(s["anon_bytes"] for s in samples) / 1e9,
        "rss": max(s["rss_bytes"] for s in samples) / 1e9,
        "minfree": min(s["mem_available_bytes"] for s in samples if s["mem_available_bytes"]) / 1e9,
        "objects": run["objects"],
        "queued": run["queued_write_bytes_peak"] / 1e6,
    }
    if not run["failure"]:
        milestones = run["milestones_s"]
        summary.update({
            "rate": steady_rate(run),
            "restore": run["restore_s"],
            "copy": run["input_copy_s"],
            "ingest": milestones["PHASE_READER:object_ingest_done"],
            "backfill": milestones["PHASE_BACKFILL:done"],
            "verify": run["verify_s"],
            "vrate": run["objects"] / run["verify_s"],
        })
    return summary


def restore_values(runs: dict) -> dict:
    values = {}
    summaries = {i: restore_summary(r) for i, r in runs.items()}
    for run_id, s in summaries.items():
        for field, v in s.items():
            if field in ("rate", "vrate"):
                values[f"restore.{run_id}.{field}"] = f"{v / 1000:.0f}{{,}}000"
            elif field == "objects":
                values[f"restore.{run_id}.{field}"] = f"{v / 1e6:.0f}"
            elif field in ("anon", "rss", "minfree"):
                values[f"restore.{run_id}.{field}"] = f"{v:.1f}"
            else:
                values[f"restore.{run_id}.{field}"] = thousands(v)
        if "restore" in s:
            values[f"restore.{run_id}.minutes"] = f"{s['restore'] / 60:.1f}"
            values[f"restore.{run_id}.copyminutes"] = f"{s['copy'] / 60:.0f}"
    final, native = summaries["w2-final"], summaries["w2n-je"]
    values["restore.pct"] = f"{100 * (1 - final['restore'] / native['restore']):.0f}"
    values["restore.objects.total"] = thousands(runs["w2-final"]["objects"])
    values["restore.jemalloc.native"] = f"{100 * (1 - native['restore'] / summaries['w2n-glibc']['restore']):.0f}"
    values["restore.pending"] = thousands(runs["w2-final"]["max_pending_bytes"] / 2**20)
    # jemalloc live bytes during insertion (dumps before ingest finished).
    live = [h["allocated_bytes"] / 1e9 for h in runs["w2-diag"]["heap_statistics"]
            if h["label"] not in ("after-ingest", "end")]
    values["heap.min"], values["heap.max"] = f"{min(live):.0f}", f"{max(live):.0f}"
    return values


def tabular(spec: str, header: list, body: list) -> str:
    lines = [f"\\begin{{tabular}}{{{spec}}}", "\\toprule"]
    lines += [" & ".join(row) + " \\\\" for row in header]
    lines.append("\\midrule")
    for row in body:
        lines.append("\\midrule" if row is None else " & ".join(row) + " \\\\")
    lines += ["\\bottomrule", "\\end{tabular}"]
    return "\n".join(lines) + "\n"


def ratio_table(v: dict) -> str:
    tests = [
        ("read-c1", "Read, 1 caller"), ("read-c16", "Read, 16 callers"),
        ("sweep-read-c256", "Read, 256 callers"), ("write-c1", "Write, 1 caller"),
        ("write-c16", "Write, 16 callers"), ("sweep-write-c64", "Write, 64 callers"),
        ("mix50-c16", "50/50 mix, 16 callers"),
        ("write-batch-k16-c16", "Write batch of 16, 16 callers"),
        ("read-batch-k16-c16", "Read batch of 16, 16 callers"),
    ]
    body = [[label] + [v.get(f"ratio.{s}.{n}", "--") for s in SIZES.values()]
            for n, label in tests]
    return tabular("lrrr", [["Distributed / single-node ops/s"] + list(SIZE_TEXT.values())], body)


def latency_table(v: dict) -> str:
    body = []
    for size, text in SIZE_TEXT.items():
        for name, label in (("read-c1", "read"), ("sweep-read-c1-polled", "read, polled queues"),
                            ("write-c1", "write")):
            if f"d.{size}.{name}.p50" not in v:
                continue
            body.append([text, label] + [v.get(f"{arm}.{size}.{name}.{q}", "--")
                                         for arm in ("s", "d") for q in ("p50", "p99")])
        body.append(None)
    body.pop()
    return tabular("llrrrr", [
        ["", "", "\\multicolumn{2}{c}{Single-node}", "\\multicolumn{2}{c}{Distributed}"],
        ["Value", "One caller", "p50 (\\us)", "p99 (\\us)", "p50 (\\us)", "p99 (\\us)"],
    ], body)


def fabric_table(v: dict) -> str:
    body = [[text] + [v[f"fabric.d.{size}.{n}"]
                      for n in ("write-c1", "write-c16", "write-batch-k16-c16")]
            for size, text in SIZE_TEXT.items()]
    return tabular("lrrr", [["Value size", "1 caller", "16 callers", "batches of 16, 16 callers"]], body)


def restore_table(runs: dict, v: dict) -> str:
    order = [
        ("w2-glibc", "Distributed", "glibc", "8 MiB"),
        ("w2n-glibc", "Single-node", "glibc", "original"),
        ("w2-diag", "Distributed", "jemalloc", "8 MiB"),
        ("w2-final", "Distributed", "jemalloc", "original"),
        ("w2n-je", "Single-node", "jemalloc", "original"),
    ]
    body = []
    for run_id, arm, allocator, batches in order:
        get = lambda f: v.get(f"restore.{run_id}.{f}", "--")
        result = f"failed at {get('objects')} M" if runs[run_id]["failure"] else "verified"
        body.append([arm, allocator, batches, runs[run_id]["engine_commit"][:8],
                     get("restore"), get("rate"), get("verify"), get("anon"),
                     get("minfree"), result])
    header = [
        ["", "", "", "", "Restore", "Insert rate", "Verify", "Peak anon.", "Min. free", ""],
        ["Arm", "Allocator", "Batches", "Engine", "(s)", "(objects/s)", "(s)", "(GB)", "(GB)", "Result"],
    ]
    return tabular("lllcrrrrrl", header, body)


def main() -> int:
    rows = rows_by_key()
    cases = load("cases.json")
    runs = {r["id"]: r for r in load("restores.json")}
    values = row_values(rows)
    for part in (spread_values(rows), summary_values(rows), write_plateau(rows),
                 case_values(cases),
                 revisions(cases, runs), restore_values(runs)):
        values.update(part)

    TABLES.mkdir(exist_ok=True)
    macros = [
        "% Generated by plots/make_numbers.py from data/. Do not edit.",
        "\\newcommand{\\val}[1]{\\ifcsname val@#1\\endcsname\\csname val@#1\\endcsname",
        "\\else\\errmessage{undefined value #1}\\fi}",
    ]
    macros += [f"\\expandafter\\def\\csname val@{k}\\endcsname{{{values[k]}}}" for k in sorted(values)]
    files = {
        "numbers.tex": "\n".join(macros) + "\n",
        "ratios.tex": ratio_table(values),
        "latency.tex": latency_table(values),
        "fabric-bytes.tex": fabric_table(values),
        "restore.tex": restore_table(runs, values),
    }
    for name, text in files.items():
        (TABLES / name).write_text(text)
        print(f"wrote {TABLES / name}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
