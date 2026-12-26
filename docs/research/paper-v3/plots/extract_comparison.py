#!/usr/bin/env python3
"""Write data/comparison-rows.json, the rows of the comparison with other stores.

Sources:
  --nov10   curve-runs.csv of the November matrix: the other stores with their
            logs synced (or a stronger acknowledgement), 3 to 7 November.
  --memory  cross-figure-manifest-v3.json: overwrites confirmed from memory by
            Kvrocks and Valkey, 17 November.
  --new     merged file of the new runs of both TideHunter systems; only its
            rows with set=new, a label in NEW_LABELS and a memory
            acknowledgement are taken: at least two runs per case for single-node
            TideHunter and for the distributed system. A distributed
            read at a size no November store ran is left out. Optional.

  --limits  client-limit.csv: the mean number of calls in flight of every case and
            whether the client, not the store, limited its rate. Every row taken
            above must be in it.
  --configs the controller.tar.gz of each new run. Its normalized-config.json
            names the I/O queues and log fragment size of every distributed
            case. Given with --new, once per run.

No row of an older TideHunter engine is taken. A case is the median over its
runs; every row keeps the smallest and largest run. The output names every
source with its SHA-256.

Run from the paper directory:

    python3 plots/extract_comparison.py --nov10 <curve-runs.csv> \\
        --memory <cross-figure-manifest-v3.json> --limits <client-limit.csv> \\
        [--new <merged.csv> --configs <r6/results/controller.tar.gz> \\
         --configs <r7/results/controller.tar.gz>]
"""

from __future__ import annotations

import argparse
import csv
import hashlib
import json
import statistics
import tarfile
from pathlib import Path

OUTPUT = Path(__file__).resolve().parents[1] / "data" / "comparison-rows.json"
OTHER_STORES = ("valkey_rdma", "valkey_tcp", "garnet", "kvrocks", "cassandra", "tikv",
                "foundationdb")
# Case profile -> operation; all three run 16 callers.
PROFILES = {"read-concurrent": "read", "write-concurrent": "write", "read-many32": "read-batch"}
CALLERS = 16
# Label in the merged file -> store name of the figures.
NEW_LABELS = {"th_distributed": "distributed", "th_single": "single-node",
              "native_parallel_get": "single-node"}
# A batched read of single-node TideHunter names how it reads the keys.
SINGLE_BATCH_LABELS = {"native_parallel_get": "parallel", "th_single": "sequential"}
MIN_NEW_RUNS = {"distributed": 2, "single-node": 2}
MEMORY_ARMS = {("kvrocks", "page_cache"), ("valkey_rdma", "os_buffered")}
METRICS = (("calls_per_second", "case_success_calls_per_second"),
           ("p50_micros", "api_p50_us"), ("p99_micros", "api_p99_us"))


def row(store: str, operation: str, ack: str, size: int, runs: list) -> dict:
    out = {"store": store, "operation": operation, "ack": ack, "value_size": size,
           "callers": CALLERS, "runs": len(runs)}
    for name, column in METRICS:
        values = [float(r[column]) for r in runs]
        out[name] = statistics.median(values)
        out[f"{name}_min"], out[f"{name}_max"] = min(values), max(values)
    return out


def grouped(records, key) -> dict:
    groups: dict = {}
    for record in records:
        groups.setdefault(key(record), []).append(record)
    return groups


def nov10_rows(path: Path) -> list:
    with path.open(newline="") as handle:
        records = [r for r in csv.DictReader(handle)
                   if r["cohort"] == "primary_rf1" and r["label"] in OTHER_STORES
                   and r["profile"] in PROFILES]
    groups = grouped(records, lambda r: (r["label"], PROFILES[r["profile"]], int(r["size"])))
    return [row(store, operation, "synced", size, runs)
            for (store, operation, size), runs in sorted(groups.items())]


def memory_rows(path: Path) -> list:
    rows = []
    for point in json.loads(path.read_text())["figures"]["cross-writes"]:
        if (point["backend"], point["arm"]) not in MEMORY_ARMS:
            continue
        if point["c"] != CALLERS or point["operation"] != "put":
            raise ValueError(f"unexpected memory row: {point['case_id']}")
        out = {"store": point["backend"], "operation": "write", "ack": "memory",
               "value_size": point["size"], "callers": CALLERS,
               "runs": point["repetition_count"]}
        for name, key in (("calls_per_second", "rate"), ("p50_micros", "p50"),
                          ("p99_micros", "p99")):
            out[name] = point[key]
            out[f"{name}_min"] = min(point[f"{key}_raw"])
            out[f"{name}_max"] = max(point[f"{key}_raw"])
        rows.append(out)
    return rows


def fleet_b_reads(path: Path) -> list:
    """Point reads of Valkey over RDMA and Kvrocks at 512 B and 4 KiB, 17
    November: the text quotes them beside the distributed reads at these sizes,
    which ran with the same later client scheduling and are not drawn."""
    rows = []
    for point in json.loads(path.read_text())["figures"]["cross-reads"]:
        if point["cohort"] != "F2b" or point["backend"] not in ("valkey_rdma", "kvrocks"):
            continue
        if point["size"] in (512, 4096):
            rows.append({"store": point["backend"], "operation": "read", "ack": "synced",
                         "value_size": point["size"], "callers": point["c"],
                         "runs": point["repetition_count"], "calls_per_second": point["rate"],
                         "p50_micros": point["p50"], "p99_micros": point["p99"],
                         "inflight": point["mean_inflight"], "client_shards": 16,
                         "client_limited": point["mean_inflight"] < 14})
    return rows


def new_rows(path: Path) -> tuple[list, str]:
    """The TideHunter rows and how single-node TideHunter read its batches."""
    with path.open(newline="") as handle:
        records = [r for r in csv.DictReader(handle)
                   if r["set"] == "new" and r["label"] in NEW_LABELS
                   and r["profile"] in PROFILES]
    for r in records:
        if r["label"] == "native_parallel_get" and PROFILES[r["profile"]] != "read-batch":
            raise ValueError(f"native_parallel_get outside batched reads: {r['profile']}")
        if r["acknowledgement"].split(":", 1)[0] not in ("memory", "synced"):
            raise ValueError(f"unknown acknowledgement: {r['acknowledgement']}")
    records = [r for r in records if r["acknowledgement"].startswith("memory:")]
    missing = sorted(set(NEW_LABELS.values()) - {NEW_LABELS[r["label"]] for r in records})
    if missing:
        raise ValueError(f"{path} has no memory-confirmed rows of {missing}")
    batch = {SINGLE_BATCH_LABELS[r["label"]] for r in records
             if NEW_LABELS[r["label"]] == "single-node" and PROFILES[r["profile"]] == "read-batch"}
    if len(batch) != 1:
        raise ValueError(f"single-node batched reads need one kind of read, found {sorted(batch)}")
    groups = grouped(records, lambda r: (NEW_LABELS[r["label"]], PROFILES[r["profile"]],
                                         int(r["size_bytes"])))
    short = sorted(key for key, runs in groups.items() if len(runs) < MIN_NEW_RUNS[key[0]])
    if short:
        raise ValueError(f"cases below {MIN_NEW_RUNS} runs: {short}")
    rows = []
    for (store, operation, size), runs in sorted(groups.items()):
        out = row(store, operation, "memory", size, runs)
        calls = {int(r["successful_calls"]) for r in runs}
        if len(calls) != 1:
            raise ValueError(f"runs of {store} {operation} {size} differ in calls: {calls}")
        out["calls_per_run"] = calls.pop()
        seconds = [int(r["successful_calls"]) / float(r["case_success_calls_per_second"])
                   for r in runs]
        out["run_seconds_min"], out["run_seconds_max"] = min(seconds), max(seconds)
        rows.append(out)
    return rows, batch.pop()


def engine_settings(paths: list) -> dict:
    """(operation, value size) -> (I/O queues, queue depth, fragment bytes) of
    the distributed cases; every run of a case must use the same settings."""
    found: dict = {}
    for path in paths:
        with tarfile.open(path, "r:gz") as tf:
            for name in tf.getnames():
                if not (name.endswith("/normalized-config.json")
                        and "tidehunter_nvme_rdma" in name):
                    continue
                config = json.load(tf.extractfile(name))
                remote = config["backend"]["options"]["external_remote_config"]
                queues = remote["live_nvme"]["queue_geometry"]
                size, profile = name.split("tidehunter_nvme_rdma-")[1].split("-", 1)
                profile = profile.rsplit("-r", 1)[0]
                if profile not in PROFILES:
                    continue
                settings = (queues["io_queues"], queues["queue_size"],
                            remote["storage"]["fragment_bytes"])
                key = (PROFILES[profile], int(size))
                if found.setdefault(key, settings) != settings:
                    raise ValueError(f"{key} ran with {found[key]} and {settings}")
    return found


def mark_client_limits(rows: list, path: Path) -> None:
    """Add to every row the calls the client kept in flight and its mark."""
    with path.open(newline="") as handle:
        marks = {(r["store"], r["operation"], r["ack"], int(r["value_size"])): r
                 for r in csv.DictReader(handle)}
    for row in rows:
        key = (row["store"], row["operation"], row["ack"], row["value_size"])
        mark = marks.get(key)
        if mark is None:
            raise ValueError(f"no client-limit mark for {key}")
        # The same runs give the same median: a different rate is a wrong join.
        if abs(float(mark["calls_per_second"]) / row["calls_per_second"] - 1) > 0.01:
            raise ValueError(f"client-limit mark of {key} is for another run set")
        if mark["client_limited"] not in ("yes", "no"):
            raise ValueError(f"unknown client-limit mark: {mark['client_limited']}")
        row["inflight"] = float(mark["mean_inflight"])
        row["client_limited"] = mark["client_limited"] == "yes"
        row["client_shards"] = int(mark["client_shards"])


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--nov10", type=Path, required=True)
    parser.add_argument("--memory", type=Path, required=True)
    parser.add_argument("--new", type=Path)
    parser.add_argument("--limits", type=Path, required=True)
    parser.add_argument("--configs", type=Path, action="append", default=[])
    args = parser.parse_args()
    if bool(args.new) != bool(args.configs):
        parser.error("--new and --configs go together")
    rows = nov10_rows(args.nov10) + memory_rows(args.memory)
    sources = [args.nov10, args.memory]
    single_batch = "none"
    left_out = []
    if args.new:
        new, single_batch = new_rows(args.new)
        # A distributed read is shown next to the stores only at their sizes.
        sizes = {(r["operation"], r["value_size"]) for r in rows}
        drawn = [r for r in new if r["store"] != "distributed" or r["operation"] == "write"
                 or (r["operation"], r["value_size"]) in sizes]
        rows += drawn
        left_out = [r for r in new if r not in drawn]
        sources.append(args.new)
        settings = engine_settings(args.configs)
        for r in new:
            if r["store"] == "distributed":
                key = (r["operation"], r["value_size"])
                r["io_queues"], r["queue_depth"], r["fragment_bytes"] = settings[key]
        sources.extend(args.configs)
    mark_client_limits(rows + left_out, args.limits)
    sources.append(args.limits)
    OUTPUT.write_text(json.dumps({
        "sources": [{"file": p.name, "path": str(p.resolve()),
                     "sha256": hashlib.sha256(p.read_bytes()).hexdigest()} for p in sources],
        "single_node_batch": single_batch,
        "rows": rows,
        # Quoted in the text, not drawn.
        "text_rows": left_out + fleet_b_reads(args.memory),
    }, indent=1) + "\n")
    print(f"wrote {len(rows)} rows to {OUTPUT}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
