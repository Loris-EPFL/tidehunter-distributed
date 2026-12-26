#!/usr/bin/env python3
"""Write data/comparison-4k-rows.json: the store comparison at 4 KiB.

    python3 plots/extract_store4k.py --csv <results.csv> --resources <resources.csv>

The CSVs come from experiments/kv-comparison/result_table.py on branch
feat/result-tables, which reads the valid fleets of the comparison. The 4 KiB
rows of the common data set are kept (not TideHunter's memory-only run or the
run whose relocation freed nothing), with each store's disk use at the last
sample, and the SHA-256 of both files.
"""

from __future__ import annotations

import argparse
import csv
import hashlib
import json
from pathlib import Path

OUTPUT = Path(__file__).resolve().parents[1] / "data" / "comparison-4k-rows.json"
LEFT_OUT = {"th-memory", "th-rdma-nofree"}
NUMBERS = ("calls_per_s", "values_per_s", "calls_per_s_min", "calls_per_s_max", "p50_us",
           "p99_us", "p50_us_min", "p50_us_max", "p99_us_min", "p99_us_max", "client_share",
           "p999_us", "p999_us_min", "p999_us_max", "max_us")


def source(path: Path) -> dict:
    return {"file": path.name, "path": str(path.resolve()),
            "sha256": hashlib.sha256(path.read_bytes()).hexdigest()}


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--csv", type=Path, required=True)
    parser.add_argument("--resources", type=Path, required=True)
    args = parser.parse_args()
    with args.csv.open() as f:
        rows = [
            {"series": r["series"], "cell": r["cell"], "batch": int(r["batch"]),
             "use": r["use"].split(), "marks": r["marks"], "fleet": r["fleet"],
             **{name: float(r[name]) for name in NUMBERS}}
            for r in csv.DictReader(f)
            if r["value_bytes"] == "4096" and r["series"] not in LEFT_OUT
        ]
    with args.resources.open() as f:
        disk = {r["series"]: float(r["disk_end_gb"]) for r in csv.DictReader(f)
                if r["value_bytes"] == "4096" and r["disk_end_gb"]
                and r["series"] not in LEFT_OUT}
    OUTPUT.write_text(json.dumps(
        {"sources": [source(args.csv), source(args.resources)], "disk_end_gb": disk,
         "rows": rows}, indent=1) + "\n")
    print(f"wrote {len(rows)} rows to {OUTPUT}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
