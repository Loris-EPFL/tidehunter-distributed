#!/usr/bin/env python3
"""Write the numbers of the text from data/ into data/numbers.tex.

The text never types a measured number: it uses \\val{key}, defined in
data/numbers.tex. An unknown key stops the build. Run by plots/make_figures.py.
"""

from __future__ import annotations

import json
import math
import re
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


def row_values(rows: dict) -> dict:
    values = {}
    for (arm, size, name), r in rows.items():
        key = f"{arm}.{size}.{name}"
        values[f"{key}.ops"] = thousands(r["calls_per_second"])
        values[f"{key}.p50"] = thousands(r["p50_micros"])
        values[f"{key}.p99"] = thousands(r["p99_micros"])
        if "p999_micros" in r:
            values[f"{key}.p999"] = thousands(r["p999_micros"])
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


# Store comparison at 4 KiB: keys c4.<store>.<cell>.<kops|mvps|gbit|p50|p99>.
STORES_4K = {"th": "th-rdma", "tcp": "th-tcp", "tcpfq": "th-tcp-fq", "single": "th-single",
             "cached": "th-pagecache", "kv": "kvrocks", "kvb": "kvrocks-blob",
             "tikv": "tikv", "aero": "aerospike", "garnet": "garnet", "valkey": "valkey"}
# Disk-based stores other than TideHunter; Valkey and single-node are references.
DISK_RIVALS = ("kv", "kvb", "tikv", "aero", "garnet")
# Settings the comparison text names. Data and memory: FAIRNESS-AUDIT section 1;
# cells: 87.9M keys over 131,072; snapshot and relocation: store_trial.py.
SETTINGS_4K = {
    "c4.keys": "87.9", "c4.gb": "360", "c4.mem.fleet": "120", "c4.mem.single": "114",
    "c4.cellkeys": "700", "c4.snapshot.gib": "8", "c4.limited.pct": "95",
    "c4.equal.pct": "10", "c4.reclaim.pct": "5", "c4.reclaim.long.pct": "100",
    # Valkey's memory limit per server, z4m-highmem-32 (store_trial.py). The
    # page-cache run of TideHunter gives each owner the same, page cache
    # included, by reserving the rest of the host as huge pages
    # (store_matrix.py PAGE_CACHE_OWNER_MIB, store_trial_host.py reserve).
    "c4.mem.valkey.server": "205",
}
# Measured outside the result rows: resident memory of Valkey's server processes
# on mvalkey-1449 (153.9 GB each, 461.7 GB over three servers, in GiB;
# NIGHT-LOG-2026-12-25.md), and the share of TideHunter's reads that hit the
# owners' page cache in mreloc-tcp-0537 (reported by Main, in no file).
MEASURED_4K = {
    "c4.mem.valkey.rss.server": "143", "c4.mem.valkey.rss.total": "430",
    "c4.cache.hit.pct": "28",
}
# A number without a row yet.
GAP = r"\textcolor{red}{[gap]}"


class Store4k:
    """The rows of data/comparison-4k-rows.json by series and cell."""

    def __init__(self, data: dict):
        self.rows = data["rows"]
        self.disk = data["disk_end_gb"]

    def get(self, series: str, cell: str, use: str | None = None) -> dict | None:
        found = [r for r in self.rows if r["series"] == series and r["cell"] == cell
                 and (use is None or use in r["use"])]
        if len(found) > 1:
            raise ValueError(f"{series} {cell}: rows from {[r['fleet'] for r in found]}")
        return found[0] if found else None

    def grouped_tidehunter(self) -> str:
        """The TideHunter RDMA series that holds the grouped reads."""
        if self.get("th-rdma", "read-c16-g16", "grouped"):
            return "th-rdma"
        return "th-rdma-reloc"

    def provisional(self, series: str) -> bool:
        return any("provisional" in r["marks"] for r in self.rows if r["series"] == series)

    def mixed_engines(self, series: str) -> bool:
        return any("two engine versions" in r["marks"]
                   for r in self.rows if r["series"] == series)

    def value(self, store: str, cell: str, metric: str) -> float | None:
        series = STORES_4K[store]
        use = None
        if "-b" in cell or "-g" in cell:
            # Random and grouped batches come from the same run, so they compare.
            if store == "th":
                series = self.grouped_tidehunter()
            if store != "single":
                use = "grouped"
        row = self.get(series, cell, use)
        if row is None:
            return None
        if metric == "kops":
            return row["calls_per_s"] / 1e3
        if metric == "mvps":
            return row["values_per_s"] / 1e6
        if metric == "gbit":
            # Value bytes into the application machine, without keys or framing.
            return row["values_per_s"] * 4096 * 8 / 1e9
        if metric in ("p50", "p99", "p999"):
            return row[f"{metric}_us"]
        if metric in ("p99ms", "p999ms", "maxms"):
            return row[f"{metric[:-2]}_us"] / 1e3
        raise ValueError(f"unknown metric {metric}")

    def valkey_percent(self, cell: str) -> float | None:
        """TideHunter's rate of a grouped cell as a share of Valkey's."""
        own, valkey = (self.value(s, cell, "mvps") for s in ("th", "valkey"))
        return None if own is None or valkey is None else 100 * own / valkey

    def ratio_g16(self) -> float | None:
        own = self.value("th", "read-c16-g16", "mvps")
        rivals = [v for s in DISK_RIVALS
                  if (v := self.value(s, "read-c16-g16", "mvps")) is not None]
        return None if own is None or not rivals else own / max(rivals)


def milliseconds(value: float) -> str:
    """About two significant digits, for latencies from tens of µs to seconds."""
    digits = 3 if value < 0.1 else 2 if value < 1 else 1 if value < 10 else 0
    return f"{value:,.{digits}f}".replace(",", "{,}")


def write_tails(rows: dict, data: dict, text: str) -> dict:
    """p99 and p99.9 in µs of every write cell a sentence can name, for the
    checker: campaign cells and the c4 cells main.tex gives a p99 of."""
    tails = {f"{arm}.{size}.{name}": [r["p99_micros"], r.get("p999_micros")]
             for (arm, size, name), r in rows.items() if name.startswith("write")}
    store = Store4k(data)
    for _, name, cell in set(re.findall(r"\\val\{(c4)\.(\w+)\.(write[\w-]*)\.p99(?:ms)?\}",
                                        text)):
        p99, p999 = (store.value(name, cell, m) for m in ("p99", "p999"))
        tails[f"c4.{name}.{cell}"] = None if p99 is None else [p99, p999]
    return tails


def store4k_values(data: dict, text: str) -> dict:
    """The c4.* numbers main.tex uses; a number without a row is a red gap. The
    comparisons the text states are checked against the rows."""
    store = Store4k(data)
    values = {}
    for key in sorted(set(re.findall(r"\\val\{(c4\.[^}]*)\}", text))):
        if key in SETTINGS_4K or key in MEASURED_4K:
            values[key] = SETTINGS_4K.get(key) or MEASURED_4K[key]
        elif key == "c4.ratio.g16":
            found = store.ratio_g16()
            values[key] = GAP if found is None else f"{found:.1f}"
        elif key.startswith("c4.pct.valkey.g"):
            found = store.valkey_percent(f"read-c16-{key.rsplit('.', 1)[1]}")
            values[key] = GAP if found is None else f"{found:.0f}"
        elif key == "c4.garnet.disk.tb":
            end = store.disk.get("garnet")
            values[key] = GAP if end is None else f"{end / 1000:.0f}"
        else:
            _, name, cell, metric = key.split(".")
            found = store.value(name, cell, metric)
            if found is None:
                values[key] = GAP
            elif metric.endswith("ms"):
                values[key] = milliseconds(found)
            else:
                values[key] = f"{found:.2f}" if metric == "mvps" else f"{found:.0f}"

    def check(a: str, b: str, cell: str, metric: str, test, claim: str) -> None:
        x, y = store.value(a, cell, metric), store.value(b, cell, metric)
        if x is not None and y is not None and not test(x, y):
            raise ValueError(f"the data no longer says that {claim}: rewrite Section Q8")

    equal = float(SETTINGS_4K["c4.equal.pct"]) / 100
    check("th", "aero", "read-c64", "kops", lambda x, y: abs(x - y) <= equal * max(x, y),
          "TideHunter and Aerospike read single values equally fast")
    for rival in DISK_RIVALS:
        check("th", rival, "read-c16-g16", "mvps", lambda x, y: x > y,
              f"TideHunter reads groups of 16 faster than {rival}")
        check("th", rival, "read-c64", "kops", lambda x, y: y <= x / (1 - equal),
              f"no disk store ({rival}) reads single values much faster")
    for rival in ("aero", "garnet"):
        check(rival, "th", "write-c64", "kops", lambda x, y: x > y,
              f"{rival} writes faster than TideHunter")
    check("single", "th", "read-c64", "kops", lambda x, y: x > y,
          "single-node TideHunter reads faster than the distributed store")
    for cell in ("read-c16-b16", "read-c16-g16", "read-c16-g64"):
        check("valkey", "th", cell, "mvps", lambda x, y: x > y,
              f"Valkey reads grouped batches faster than TideHunter ({cell})")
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
    text = (ROOT / "main.tex").read_text()
    comparison = load("comparison-4k-rows.json")
    values.update(store4k_values(comparison, text))
    (DATA / "write-tails.json").write_text(
        json.dumps(write_tails(rows, comparison, text), indent=1, sort_keys=True) + "\n")
    macros = [
        "% Generated by plots/make_numbers.py from data/. Do not edit.",
        "\\newcommand{\\val}[1]{\\ifcsname val@#1\\endcsname\\csname val@#1\\endcsname",
        "\\else\\errmessage{undefined value #1}\\fi}",
    ]
    macros += [f"\\expandafter\\def\\csname val@{k}\\endcsname{{{values[k]}}}" for k in sorted(values)]
    NUMBERS.write_text("\n".join(macros) + "\n")
    print(f"wrote {NUMBERS}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
