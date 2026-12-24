#!/usr/bin/env python3
"""Write data/comparison-rows.json, the rows of the comparison with other stores.

Sources:
  --nov10   curve-runs.csv of the November matrix: the other stores with their
            logs synced (or a stronger acknowledgement), 3 to 7 November.
  --memory  cross-figure-manifest-v3.json: overwrites confirmed from memory by
            Kvrocks and Valkey, 17 November.
  --new     merged file of the new Distributed TideHunter runs; only its rows
            with set=new and label=th_distributed are taken. Optional.

No row of an older TideHunter engine is taken. A case is the median over its
runs. The output names every source with its SHA-256.

Run from the paper directory:

    python3 plots/extract_comparison.py --nov10 <curve-runs.csv> \\
        --memory <cross-figure-manifest-v3.json> [--new <merged.csv>]
"""

from __future__ import annotations

import argparse
import csv
import hashlib
import json
import statistics
from pathlib import Path

OUTPUT = Path(__file__).resolve().parents[1] / "data" / "comparison-rows.json"
OTHER_STORES = ("valkey_rdma", "valkey_tcp", "garnet", "kvrocks", "cassandra", "tikv",
                "foundationdb")
# Case profile -> operation; all three run 16 callers.
PROFILES = {"read-concurrent": "read", "write-concurrent": "write", "read-many32": "read-batch"}
CALLERS = 16
MEMORY_ARMS = {("kvrocks", "page_cache"), ("valkey_rdma", "os_buffered")}
METRICS = (("calls_per_second", "case_success_calls_per_second"),
           ("p50_micros", "api_p50_us"), ("p99_micros", "api_p99_us"))


def row(store: str, operation: str, ack: str, size: int, runs: list) -> dict:
    out = {"store": store, "operation": operation, "ack": ack, "value_size": size,
           "callers": CALLERS, "runs": len(runs)}
    for name, column in METRICS:
        out[name] = statistics.median(float(r[column]) for r in runs)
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
        rows.append({"store": point["backend"], "operation": "write", "ack": "memory",
                     "value_size": point["size"], "callers": CALLERS,
                     "runs": point["repetition_count"], "calls_per_second": point["rate"],
                     "p50_micros": point["p50"], "p99_micros": point["p99"]})
    return rows


def new_rows(path: Path) -> list:
    with path.open(newline="") as handle:
        records = [r for r in csv.DictReader(handle)
                   if r["set"] == "new" and r["label"] == "th_distributed"
                   and r["profile"] in PROFILES]
    if not records:
        raise ValueError(f"{path} has no new Distributed TideHunter rows")

    def key(r: dict) -> tuple:
        ack = r["acknowledgement"].split(":", 1)[0]
        if ack not in ("memory", "synced"):
            raise ValueError(f"unknown acknowledgement: {r['acknowledgement']}")
        operation = PROFILES[r["profile"]]
        # A read does not acknowledge a write: draw it once.
        return ("distributed", operation, ack if operation == "write" else "memory",
                int(r["size_bytes"]))

    return [row(store, operation, ack, size, runs)
            for (store, operation, ack, size), runs in sorted(grouped(records, key).items())]


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--nov10", type=Path, required=True)
    parser.add_argument("--memory", type=Path, required=True)
    parser.add_argument("--new", type=Path)
    args = parser.parse_args()
    rows = nov10_rows(args.nov10) + memory_rows(args.memory)
    sources = [args.nov10, args.memory]
    if args.new:
        rows += new_rows(args.new)
        sources.append(args.new)
    OUTPUT.write_text(json.dumps({
        "sources": [{"file": p.name, "path": str(p.resolve()),
                     "sha256": hashlib.sha256(p.read_bytes()).hexdigest()} for p in sources],
        "rows": rows,
    }, indent=1) + "\n")
    print(f"wrote {len(rows)} rows to {OUTPUT}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
