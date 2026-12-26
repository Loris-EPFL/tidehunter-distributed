#!/usr/bin/env python3
"""Write data/batch-parallel-rows.json: the single-node batched reads with
reader threads, with the 99.9th percentile of each run.

    python3 plots/extract_batch_parallel.py --evidence-root <evidence-2026-12-24-batch>

The rows of the evidence folder are kept as they are; `p999_micros` is added from
the phase of the raw case archive that has the same callers, median, 99th
percentile and rate. The script stops unless exactly one phase matches.
"""

from __future__ import annotations

import argparse
import json
import tarfile
from pathlib import Path

OUTPUT = Path(__file__).resolve().parents[1] / "data" / "batch-parallel-rows.json"


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--evidence-root", type=Path, required=True)
    args = parser.parse_args()
    rows = json.loads((args.evidence_root / "batch-parallel-rows.json").read_text())
    phases: dict = {}
    for row in rows:
        case = row["source_case"]
        if case not in phases:
            with tarfile.open(args.evidence_root / "raw" / f"{case}.tar.gz") as tf:
                phases[case] = json.load(tf.extractfile("paper_result.json"))["phases"]
        matches = [
            p["latency_micros"]["p99.9"] for p in phases[case]
            if p["callers"] == row["callers"]
            and p["latency_micros"]["p50"] == row["p50_micros"]
            and p["latency_micros"]["p99"] == row["p99_micros"]
            and abs(p["calls_per_second"] - row["calls_per_second"]) < 1
        ]
        if len(matches) != 1:
            raise SystemExit(f"{case} {row['workload']}: {len(matches)} phases match")
        row["p999_micros"] = matches[0]
    OUTPUT.write_text(json.dumps(rows, indent=1) + "\n")
    print(f"wrote {len(rows)} rows to {OUTPUT}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
