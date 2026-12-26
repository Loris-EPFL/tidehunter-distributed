#!/usr/bin/env python3
"""Write the numbers of the text from data/ into data/numbers.tex.

The text never types a measured number: it uses \\val{key}, defined in
data/numbers.tex. An unknown key stops the build. Run by plots/make_figures.py.
"""

from __future__ import annotations

import json
import math
import statistics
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
            raise ValueError(f"the data no longer says that {claim}: rewrite Section Q8")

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
    values.update(tail_values(get, check))
    return values


def tail_values(get, check) -> dict:
    """The write run length and the long tails the comparison text names."""
    values = {}
    writes = [get("distributed", "write", size) for size in (64, 256, 512, 1024, 4096, 8192, 65536)]
    values["cmp.write.run.ms.min"] = f"{1000 * min(r['run_seconds_min'] for r in writes):.0f}"
    values["cmp.write.run.ms.max"] = f"{1000 * max(r['run_seconds_max'] for r in writes):.0f}"
    calls = {r["calls_per_run"] for r in writes}
    check(len(calls) == 1, "every distributed write run made the same number of calls")
    calls = calls.pop()
    values["cmp.write.calls"] = thousands(calls)
    values["cmp.write.tail"] = str(math.ceil(calls / 100))

    # Linux TCP's minimum retransmission timeout. A loss that fast retransmit or
    # a tail-loss probe does not repair waits at least this long.
    rto_ms = 200
    values["tcp.rto.min.ms"] = str(rto_ms)

    def ms(row, field):
        return f"{row[field] / 1000:.0f}"

    for size in (8192, 65536):
        row = get("valkey_tcp", "read-batch", size)
        check(row["p99_micros_min"] > 0.95 * rto_ms * 1000,
              f"every Valkey TCP batched run at {size} had a 99th percentile near {rto_ms} ms")
        values[f"cmp.stall.valkey_tcp.{size}.min"] = ms(row, "p99_micros_min")
        values[f"cmp.stall.valkey_tcp.{size}.max"] = ms(row, "p99_micros_max")
        values[f"cmp.stall.valkey_tcp.{size}.runs"] = str(row["runs"])
    for store in ("kvrocks", "cassandra"):
        row = get(store, "read-batch", 65536)
        check(row["p99_micros_max"] > 0.95 * rto_ms * 1000 and row["p99_micros_min"] < 100_000,
              f"{store} had such a 99th percentile in one run at 64 KiB")
        values[f"cmp.stall.{store}.65536.max"] = ms(row, "p99_micros_max")
    rdma = get("valkey_rdma", "read-batch", 65536)
    check(rdma["p99_micros_min"] > 30_000 and rdma["p99_micros_max"] < 60_000,
          "Valkey over RDMA had tens of milliseconds in every batched run at 64 KiB")
    for field, name in (("p99_micros_min", "min"), ("p99_micros_max", "max")):
        values[f"cmp.stall.valkey_rdma.65536.{name}"] = ms(rdma, field)
    values["cmp.stall.valkey_rdma.65536.runs"] = str(rdma["runs"])
    point = get("valkey_rdma", "read", 65536)
    check(point["p99_micros_max"] < 1000, "Valkey over RDMA point reads had no stall at 64 KiB")
    values["cmp.read.valkey_rdma.65536.p50.min"] = f"{point['p50_micros_min']:.0f}"
    values["cmp.read.valkey_rdma.65536.p50.max"] = f"{point['p50_micros_max']:.0f}"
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


# The coordinator stores a snapshot after this much log (setting of every run).
SNAPSHOT_LOG_BYTES = 128 * 2**30
# Above this, a run wrote a part of its index that matters beside stray cells.
INDEX_WRITE_SEEN = 100e6


def index_values(rows: dict, scaling: dict) -> dict:
    """Index bytes written inside the write runs, and the single-node saves
    after them. The setup text names the runs that wrote index: check it."""
    def written(name: str) -> bool:
        return "write" in name or "mix" in name

    runs = [(arm, size, name, row) for (arm, size, name), row in rows.items()
            if arm in ("d", "s", "c") and written(name)]
    for fleet in scaling["fleets"]:
        size = SIZES[fleet["value_size"]]
        runs += [(f"owners{fleet['owners']}", size, name, run)
                 for name, workload in fleet["workloads"].items() if written(name)
                 for run in workload["runs"]]

    over, single, under = [], [], []
    for arm, size, name, row in runs:
        index = row["index_write_bytes"]
        if index > INDEX_WRITE_SEEN:
            over.append((arm, size, name, row))
        else:
            (single if arm == "s" else under).append(index)
        if (index > INDEX_WRITE_SEEN) != (row["log_write_bytes"] > SNAPSHOT_LOG_BYTES):
            raise ValueError("index writes no longer follow the 128 GiB snapshot: "
                             f"rewrite the setup caveat ({arm} {size} {name})")
    batch = "write-batch-k16-c16"
    named = {(arm, size, name) for arm in ("d", "c") for size, name in
             (("4k", batch), ("16k", batch), ("16k", "write-c16"))}
    named |= {(f"owners{n}", size, name) for n in (3, 5) for size, name in
              (("4k", batch), ("16k", batch), ("16k", "write-c64"))}
    seen = {(arm, size, name) for arm, size, name, _ in over}
    if seen != named:
        raise ValueError(f"other runs wrote index than the text names: {sorted(seen ^ named)}")

    saves = [row["index_save_ms"] / 1000 for arm, _, name, row in runs
             if arm == "s" and written(name)]
    sizes = [row["index_write_bytes"] for *_, row in over]
    share = max(row["index_write_bytes"] / row["log_write_bytes"] for *_, row in over)
    return {
        "flush.s.max": f"{max(single) / 1e6:.0f}",
        "flush.d.max": f"{max(under) / 1e6:.0f}",
        "flush.over.min": f"{min(sizes) / 1e9:.1f}",
        "flush.over.max": f"{max(sizes) / 1e9:.1f}",
        "flush.over.share": f"{share * 100:.0f}",
        "save.s.min": f"{min(saves):.0f}",
        "save.s.max": f"{max(saves):.0f}",
    }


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


def scaling_values(data: dict) -> dict:
    """Numbers of the scaling text, scale.* for 4 KiB values and scale16.* for
    16 KiB values. The text's claims are checked here: a change in the data stops
    the build."""
    values = {}
    by_size: dict = {}
    for fleet in data["fleets"]:
        by_size.setdefault(fleet["value_size"], {})[fleet["owners"]] = fleet

    def median_of(fleets: dict, owners: int, workload: str, field: str) -> float:
        return statistics.median(r[field] for r in fleets[owners]["workloads"][workload]["runs"])

    def check(condition: bool, claim: str) -> None:
        if not condition:
            raise ValueError(f"the data no longer says that {claim}: rewrite Section Q7")

    for size, prefix in ((4096, "scale"), (16384, "scale16")):
        fleets = by_size.get(size, {})
        check({1, 3} <= set(fleets), f"one and three owners were measured at {size} bytes")
        for owners, fleet in fleets.items():
            for workload in fleet["workloads"]:
                key = f"{prefix}.{workload}.{owners}"
                rate = median_of(fleets, owners, workload, "keys_per_second")
                values[f"{key}.kops"] = f"{rate / 1000:.0f}"
                values[f"{key}.us"] = f"{median_of(fleets, owners, workload, 'mean_micros'):.0f}"
                values[f"{key}.times"] = (
                    f"{rate / median_of(fleets, 1, workload, 'keys_per_second'):.1f}")
            reads = [r for w in ("read-c64", "read-batch-k16-c16")
                     for r in fleet["workloads"][w]["runs"]]
            values[f"{prefix}.devr.{owners}.min"] = f"{min(r['device_reads_per_value'] for r in reads):.2f}"
            values[f"{prefix}.devr.{owners}.max"] = f"{max(r['device_reads_per_value'] for r in reads):.2f}"
            values[f"{prefix}.cache.{owners}.gb"] = (
                f"{statistics.median(r['owner_cache_bytes'] for r in reads) / 1e9:.0f}")
            values[f"{prefix}.batch.perowner.{owners}"] = (
                f"{median_of(fleets, owners, 'read-batch-k16-c16', 'keys_per_second') / owners / 1000:.0f}")
            values[f"{prefix}.frame.{owners}"] = f"{median_of(fleets, owners, 'write-c64', 'keys_per_frame'):.0f}"
            for workload in ("write-c64", "write-batch-k16-c16"):
                values[f"{prefix}.{workload}.{owners}.gbit"] = (
                    f"{median_of(fleets, owners, workload, 'wire_bytes_per_second') * 8 / 1e9:.1f}")
        for kind, workloads in (("single", ("read-c64", "write-c64")),
                                ("readbatch", ("read-batch-k16-c16",)),
                                ("writebatch", ("write-batch-k16-c16",))):
            shares = [r["in_call"] for f in fleets.values() for w in workloads
                      for r in f["workloads"][w]["runs"]]
            values[f"{prefix}.incall.{kind}.min"] = f"{math.floor(100 * min(shares))}"
            values[f"{prefix}.incall.{kind}.max"] = f"{math.floor(100 * max(shares))}"

    # The 4 KiB text: callers inside calls almost all the time, except in batched
    # writes, whose share falls with more owners.
    small = by_size[4096]
    check({1, 3, 5} <= set(small), "one, three and five owners were measured at 4 KiB")
    check(float(values["scale.incall.single.min"]) > 95
          and float(values["scale.incall.readbatch.min"]) >= 89,
          "4 KiB single calls and read batches ran almost all the time")
    for owners in (1, 3, 5):
        values[f"scale.incall.writebatch.{owners}"] = (
            f"{100 * median_of(small, owners, 'write-batch-k16-c16', 'in_call'):.0f}")
    cpu = max(r["client_cpu"] for f in data["fleets"] for w in f["workloads"].values()
              for r in w["runs"])
    check(cpu < 0.5, "the coordinator was far from busy")
    values["scale.cpu.max"] = f"{math.ceil(100 * cpu)}"
    # The 16 KiB text: callers often outside calls in batched reads with three
    # and five owners, and writes at the coordinator's egress limit.
    big = by_size[16384]
    check({1, 3, 5} <= set(big), "one, three and five owners were measured at 16 KiB")
    for owners in (3, 5):
        for workload, name in (("read-batch-k16-c16", "readbatch"),
                               ("write-batch-k16-c16", "writebatch")):
            values[f"scale16.incall.{name}.{owners}"] = (
                f"{100 * median_of(big, owners, workload, 'in_call'):.0f}")
        check(median_of(big, owners, "read-batch-k16-c16", "in_call") < 0.85
              <= median_of(big, owners, "write-batch-k16-c16", "in_call"),
              f"only the 16 KiB batched reads ran often outside calls with {owners} owners")
    check(float(values["scale16.incall.single.min"]) > 90,
          "16 KiB single calls ran almost all the time")
    for workload in ("write-c64", "write-batch-k16-c16"):
        check(median_of(big, 5, workload, "wire_bytes_per_second") * 8 > 30e9,
              f"16 KiB {workload} traffic reaches the egress limit with five owners")
    for workload in ("read-c64", "read-batch-k16-c16", "write-c64", "write-batch-k16-c16"):
        gain = (median_of(big, 5, workload, "keys_per_second")
                / median_of(big, 3, workload, "keys_per_second") - 1)
        values[f"scale16.{workload}.gain35"] = f"{100 * gain:.0f}"
    # The claims below are about 4 KiB values.
    fleets = by_size[4096]

    def median(owners: int, workload: str, field: str) -> float:
        return median_of(fleets, owners, workload, field)

    values["scale.write.requests.times"] = (
        f"{median(3, 'write-c64', 'write_requests_per_second') / median(1, 'write-c64', 'write_requests_per_second'):.1f}")
    # 64 callers share the owners; the owner count is the only input.
    for owners in (1, 3, 5):
        values[f"scale.outstanding.{owners}"] = f"{64 / owners:.0f}"

    campaign = data["campaign"]
    # The text's three-to-five owner gains.
    for workload in ("read-c64", "read-batch-k16-c16", "write-c64", "write-batch-k16-c16"):
        gain = median(5, workload, "keys_per_second") / median(3, workload, "keys_per_second") - 1
        values[f"scale.{workload}.gain35"] = f"{100 * gain:.0f}"
    one = median(1, "read-c64", "keys_per_second")
    bound5 = 64 / (median(5, "read-c1", "mean_micros") * 1e-6)
    bound3 = 64 / (median(3, "read-c1", "mean_micros") * 1e-6)
    check(bound5 < 5 * one and median(5, "read-c64", "keys_per_second") > 0.8 * bound5,
          "five owners come close to what 64 callers can read")
    check(bound3 > 3 * one and median(3, "read-c64", "keys_per_second") < 3 * one,
          "the callers alone do not explain the gap at three owners")
    single = campaign["single_read_c64_calls_per_second"]
    check(one < 0.3 * single and campaign["single_read_c64_device_reads_per_value"] > 0.8,
          "one owner is far below one machine that reads from its SSD")
    check(all(float(values[f"scale.devr.{o}.min"]) > 0.8 for o in (1, 3))
          and 0.66 <= float(values["scale.devr.5.min"]) < 0.8,
          "owners read most values from their SSD, at least two thirds with five")
    values["scale.read.bound.3"] = f"{bound3 / 1000:.0f}"
    values["scale.read.bound.5"] = f"{bound5 / 1000:.0f}"
    values["scale.read-c1.5.us1"] = f"{median(5, 'read-c1', 'mean_micros'):.0f}"
    values["scale.single.ssd"] = f"{100 * campaign['single_read_c64_device_reads_per_value']:.0f}"
    return values


def queue_values(data: dict) -> dict:
    """One owner's read rate over its I/O queues, queues.*."""
    by_key: dict = {}
    for r in data["rows"]:
        by_key.setdefault((r["workload"], r["io_queues"]), []).append(r["keys_per_second"])
    values = {}
    for workload, name in (("read-c64", "c64"), ("read-batch-k16-c16", "batch")):
        four, sixteen = by_key[workload, 4], by_key[workload, 16]
        if not (len(four) == 2 and len(by_key[workload, 8]) == len(sixteen) == 1
                and max(four) < by_key[workload, 8][0] < sixteen[0]):
            raise ValueError("the queue text no longer matches: rewrite Section Q7")
        values[f"queues.{name}.4.first"] = f"{four[0] / 1000:.0f}"
        values[f"queues.{name}.4.second"] = f"{four[1] / 1000:.0f}"
        for queues in (8, 16):
            values[f"queues.{name}.{queues}"] = f"{by_key[workload, queues][0] / 1000:.0f}"
    values["queues.data.gb"] = f"{data['rows'][0]['data_bytes'] / 1e9:.0f}"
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

    values.update(scaling_values(load("scaling-rows.json")))
    values.update(index_values(rows, load("scaling-rows.json")))
    values.update(queue_values(load("queue-rows.json")))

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
