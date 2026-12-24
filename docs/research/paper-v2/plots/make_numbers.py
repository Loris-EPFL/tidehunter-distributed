#!/usr/bin/env python3
"""Write the numbers of the text from data/ into data/numbers.tex.

The text never types a measured number: it uses \\val{key}, defined in
data/numbers.tex. An unknown key stops the build. Run by plots/make_figures.py.
"""

from __future__ import annotations

import json
import math
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
DATA = ROOT / "data"
NUMBERS = DATA / "numbers.tex"

SIZES = {1024: "1k", 4096: "4k", 16384: "16k"}
# Key prefix -> rows file: distributed, single-node, distributed with the new
# write setting (window C).
ARMS = {"d": "w1-rows.json", "s": "w3-rows.json", "c": "wc-rows.json"}
# Single-node batched reads in parallel, when that series exists.
PARALLEL = "batch-parallel-rows.json"
ARM_KEYS = {"distributed": "d", "single-node": "s"}
OTHER_STORES = ("valkey_rdma", "valkey_tcp", "garnet", "kvrocks", "cassandra", "tikv",
                "foundationdb")
# The disk-based stores the comparison text sets apart from Valkey.
DISK_STORES = ("cassandra", "foundationdb", "kvrocks", "tikv", "garnet")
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
    } | ({
        ("p", SIZES[r["value_size"]], r["workload"]): r for r in load(PARALLEL)
    } if (DATA / PARALLEL).exists() else {})


def single_node(rows: dict, size: str, name: str) -> dict:
    """The single-node row a comparison is made against: its parallel batched
    read, once measured, replaces the sequential one."""
    if name.startswith("read-batch") and ("p", size, name) in rows:
        return rows["p", size, name]
    return rows["s", size, name]


def comparison_values(rows: list, text_rows: list) -> dict:
    """Numbers of the comparison text, once both TideHunter systems are in. The
    text's claims are checked here: a change in the data stops the build."""
    by_key = {(r["store"], r["operation"], r["ack"], r["value_size"]): r
              for r in rows + text_rows}
    new = [r for r in rows if r["store"] in ("distributed", "single-node")]
    if not any(r["store"] == "single-node" for r in new):
        return {}

    def get(store: str, operation: str, size: int) -> dict | None:
        # Reads do not depend on how writes are acknowledged.
        acks = (("memory",) if operation == "write" or store in ("distributed", "single-node")
                else ("synced",))
        return next((by_key[store, operation, a, size] for a in acks
                     if (store, operation, a, size) in by_key), None)

    def check(condition: bool, claim: str) -> None:
        if not condition:
            raise ValueError(f"the data no longer says that {claim}: rewrite Section Q7")

    # Distributed cases used the client scheduling of the rows they are set
    # against.
    for (store, operation, ack, size), row in by_key.items():
        if store != "distributed":
            continue
        for other in OTHER_STORES:
            partner = get(other, operation, size)
            if partner:
                check(partner["client_shards"] == row["client_shards"],
                      f"client scheduling matches {other} at {operation} {size}")

    values = {}
    for (store, operation, ack, size), row in by_key.items():
        if operation == "write" and ack != "memory":
            continue
        key = f"cmp.{operation}.{store}.{size}"
        values[f"{key}.p50"] = thousands(row["p50_micros"])
        values[f"{key}.p99"] = thousands(row["p99_micros"])
        values[f"{key}.kops"] = f"{row['calls_per_second'] / 1000:.0f}"

    for operation in ("read", "write", "read-batch"):
        for (store, o, ack, size) in [k for k in by_key if k[0] == "distributed" and k[1] == operation]:
            ours = by_key[store, o, ack, size]
            for other in DISK_STORES:
                partner = get(other, operation, size)
                if partner:
                    check(partner["p50_micros"] > ours["p50_micros"],
                          f"{other} has a higher median at {operation} {size}")
            valkey = get("valkey_rdma", operation, size)
            if operation == "read-batch":
                check(valkey["p50_micros"] < ours["p50_micros"],
                      f"Valkey over RDMA reads batches faster at {size}")
    for size in (512, 4096):
        ours = get("distributed", "read", size)
        for other in ("valkey_rdma", "kvrocks"):
            check(ours["p99_micros"] > get(other, "read", size)["p99_micros"],
                  f"our 99th percentile at {size} is above {other}")
    for size in (512, 4096):
        ours, valkey = get("distributed", "read", size), get("valkey_rdma", "read", size)
        check(valkey["calls_per_second"] > ours["calls_per_second"]
              and valkey["client_limited"],
              f"Valkey over RDMA reads more at {size}, client-limited")
    others = [get(s, "read", 65536) for s in OTHER_STORES]
    check(min(others, key=lambda r: r["p50_micros"]) is get("valkey_rdma", "read", 65536),
          "Valkey over RDMA is the next store at 64 KiB reads")
    disk3 = [get(s, "read", 1024)["p50_micros"] for s in ("garnet", "kvrocks", "cassandra")]
    values["cmp.read.disk3.min"], values["cmp.read.disk3.max"] = (
        f"{min(disk3):.0f}", f"{max(disk3):.0f}")
    for size in (64, 256, 1024, 8192, 65536):
        batch = [get(s, "read-batch", size)["p50_micros"] for s in DISK_STORES]
        values[f"cmp.batch.disk.{size}.min"] = thousands(min(batch))
        values[f"cmp.batch.disk.{size}.max"] = thousands(max(batch))

    ringed = [r["inflight"] for r in rows
              if r["client_limited"] and r["store"] != "single-node"
              and not r["store"].startswith("valkey")]
    valkey = [r["inflight"] for r in rows if r["store"].startswith("valkey") and r["client_limited"]]
    single = [r["inflight"] for r in rows if r["store"] == "single-node"]
    values["cmp.ring.min"] = f"{min(ringed):.0f}"
    values["cmp.ring.valkey.min"] = f"{min(valkey):.0f}"
    values["cmp.single.inflight.min"] = f"{min(single):.1f}"
    values["cmp.single.inflight.max"] = f"{max(single):.0f}"
    ours = {r["runs"] for r in new}
    check(len(ours) == 1, "both TideHunter systems ran each case equally often")
    values["cmp.runs.new"] = str(ours.pop())
    theirs = [r["runs"] for r in rows if r["store"] in OTHER_STORES]
    values["cmp.runs.others.min"] = str(min(theirs))
    values["cmp.runs.others.max"] = str(max(theirs))
    return values


def row_values(rows: dict) -> dict:
    values = {}
    for (arm, size, name), r in rows.items():
        key = f"{arm}.{size}.{name}"
        values[f"{key}.ops"] = thousands(r["calls_per_second"])
        values[f"{key}.p50"] = thousands(r["p50_micros"])
        values[f"{key}.p99"] = thousands(r["p99_micros"])
        values[f"{key}.keys"] = thousands(r["keys_per_second"])
        if r["value_bytes_written"] and "fabric_write_bytes" in r:
            written = r["value_bytes_written"]
            values[f"fabric.{key}"] = f"{r['fabric_write_bytes'] / written:.2f}"
            values[f"reads.{key}"] = f"{r['owner_rdma_reads'] / (written / r['value_size']):.2f}"
    for (arm, size, name), r in rows.items():
        if arm in ("d", "c") and ("s", size, name) in rows:
            ratio = r["calls_per_second"] / single_node(rows, size, name)["calls_per_second"]
            if arm == "d":
                values[f"ratio.{size}.{name}"] = f"{ratio:.2f}"
                values[f"pct.{size}.{name}"] = f"{100 * ratio:.0f}"
                values[f"times.{size}.{name}"] = f"{ratio:.1f}"
        if arm == "c":
            change = 100 * (r["calls_per_second"] / rows["d", size, name]["calls_per_second"] - 1)
            # "-0" would read as a loss.
            signed = f"{round(change):+d}" if round(change) else "0"
            values[f"chg.{size}.{name}"] = signed.replace("-", "\\ensuremath{-}")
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


def parallel_batch_values(rows: dict) -> dict:
    """The parallel single-node run: its controls against the first run, and the
    four-thread batches against the counted sixteen-thread ones."""
    if ("p", "1k", "read-batch-k16-c16") not in rows:
        return {}
    deviation, four = [], []
    for size in SIZES.values():
        for name, control in (("read-c1", "read-c1"),
                              ("read-batch-k16-c1", "read-batch-k16-c1-seq"),
                              ("read-batch-k16-c16", "read-batch-k16-c16-seq")):
            first = rows["s", size, name]["calls_per_second"]
            deviation.append(abs(rows["p", size, control]["calls_per_second"] / first - 1))
        counted = rows["p", size, "read-batch-k16-c16"]
        if counted["width"] != 16:
            raise ValueError(f"the counted parallel row at {size} has width {counted['width']}")
        four.append(rows["p", size, "read-batch-k16-c16-w4"]["calls_per_second"]
                    / counted["calls_per_second"])
    return {
        "batch.control.max": f"{math.ceil(100 * max(deviation))}",
        "batch.four.min": f"{100 * min(four):.0f}",
        "batch.four.max": f"{100 * max(four):.0f}",
    }


def factor_values(rows: dict) -> dict:
    """Batch gain of each system over its own single-key calls, and the lead of
    a single single-node writer."""
    values = {}
    for size in SIZES.values():
        for arm in ("d", "s"):
            for kind, one, many in (("write", "write-c16", "write-batch-k16-c16"),
                                    ("read", "read-c16", "read-batch-k16-c16")):
                batched = single_node(rows, size, many) if arm == "s" else rows[arm, size, many]
                gain = batched["keys_per_second"] / rows[arm, size, one]["keys_per_second"]
                values[f"gain.{arm}.{size}.{kind}"] = f"{gain:.1f}"
        # What the coordinator's link carried during distributed write batches.
        batch = rows["d", size, "write-batch-k16-c16"]
        sent = batch["keys_per_second"] * batch["value_size"] * batch["fabric_write_bytes"] / batch["value_bytes_written"]
        values[f"wire.d.{size}.write-batch"] = f"{sent * 8 / 1e9:.0f}"
        lead = rows["s", size, "write-c1"]["calls_per_second"] / rows["d", size, "write-c1"]["calls_per_second"]
        values[f"lead.{size}.write-c1"] = f"{lead:.1f}"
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
        if c["replayed_records_max"] is not None:
            values[f"reopen.{arm}.{size}.records"] = f"{c['replayed_records_max'] / 1e6:.0f}"
        logical = c["writes_per_thread"] * c["write_threads"] * c["value_size"]
        values[f"data.{size}.gb"] = f"{logical / 1e9:.0f}"
        values[f"data.{size}.keys"] = f"{c['writes_per_thread'] * c['write_threads'] / 1e6:.0f}"
    return values


def steady_rate(run: dict) -> float:
    """Objects per second between the first and last sample during insertion."""
    mid = [s for s in run["samples"] if 0 < s["objects_inserted"] < run["objects"]]
    return ((mid[-1]["objects_inserted"] - mid[0]["objects_inserted"])
            / (mid[-1]["elapsed_s"] - mid[0]["elapsed_s"]))


def restore_values(restores: list) -> dict:
    values = {}
    for run in restores:
        key = f"restore.{ARM_KEYS[run['arm']]}"
        milestones = run["milestones_s"]
        values.update({
            f"{key}.restore": thousands(run["restore_s"]),
            f"{key}.minutes": f"{run['restore_s'] / 60:.1f}",
            f"{key}.copyminutes": f"{run['input_copy_s'] / 60:.0f}",
            f"{key}.ingest": thousands(milestones["PHASE_READER:object_ingest_done"]),
            f"{key}.verify": thousands(run["verify_s"]),
            f"{key}.rate": f"{steady_rate(run) / 1000:.0f}{{,}}000",
            f"{key}.vrate": f"{run['objects'] / run['verify_s'] / 1000:.0f}{{,}}000",
            f"{key}.anon": f"{max(s['anon_bytes'] for s in run['samples']) / 1e9:.1f}",
            # The backfill runs beside ingestion and ends after it.
            f"{key}.backfill": f"{(milestones['PHASE_BACKFILL:done'] - milestones['PHASE_READER:object_ingest_done']) / 60:.0f}",
        })
    seconds = {run["arm"]: run["restore_s"] for run in restores}
    values["restore.pct"] = f"{100 * (1 - seconds['distributed'] / seconds['single-node']):.0f}"
    verify = {run["arm"]: run["verify_s"] for run in restores}
    values["restore.vpct"] = f"{100 * (verify['single-node'] / verify['distributed'] - 1):.0f}"
    values["restore.objects"] = thousands(restores[0]["objects"])
    return values


def main() -> int:
    rows = rows_by_key()
    cases = load("cases.json")
    restores = load("restores.json")
    values = row_values(rows)
    for part in (spread_values(rows), summary_values(rows), write_plateau(rows),
                 factor_values(rows), parallel_batch_values(rows), case_values(cases),
                 restore_values(restores)):
        values.update(part)

    comparison = DATA / "comparison-rows.json"
    single_batch = "none"
    if comparison.exists():
        data = load(comparison.name)
        single_batch = data["single_node_batch"]
        runs = sorted({r["runs"] for r in data["rows"]
                       if r["store"] in ("distributed", "single-node")})
        values.update(comparison_values(data["rows"], data["text_rows"]))
    macros = [
        "% Generated by plots/make_numbers.py from data/. Do not edit.",
        # main.tex stops the build if its text describes another way of reading.
        f"\\def\\cmpsinglebatch{{{single_batch}}}",
        "\\newcommand{\\val}[1]{\\ifcsname val@#1\\endcsname\\csname val@#1\\endcsname",
        "\\else\\errmessage{undefined value #1}\\fi}",
    ]
    macros += [f"\\expandafter\\def\\csname val@{k}\\endcsname{{{values[k]}}}" for k in sorted(values)]
    NUMBERS.write_text("\n".join(macros) + "\n")
    print(f"wrote {NUMBERS}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
