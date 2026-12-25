#!/usr/bin/env python3
"""Write data/queue-rows.json: one owner's read rate over its I/O queues.

Sources:
  --run      folder of one queue experiment (one owner, several queue counts):
             checkpoints/*.tar.gz and placement.json. Only complete cases are
             read; attempts and cases that did not finish are left out, and so
             are the diagnostic rows. Give it once per experiment.
  --package  manifest.json of the package the runs ran. It must hold the same
             engine and benchmark sources as --like, the scaling package.
  --like     manifest.json of a package of the scaling fleets.

Every run is kept; the output names every source with its SHA-256.

Run from the paper directory:

    python3 plots/extract_queues.py --run <out-queues> --run <out-queues16b> \
        --package <manifest.json> --like <manifest.json>
"""

from __future__ import annotations

import argparse
import json
import re
import tarfile
from pathlib import Path

from extract_scaling import engine_sources, member, raw_line, sha256, workload_name

OUTPUT = Path(__file__).resolve().parents[1] / "data" / "queue-rows.json"
ROWS = {"read-c64": (64, 1), "read-batch-k16-c16": (16, 16)}


def complete_cases(folder: Path) -> list:
    archives = []
    for archive in sorted((folder / "checkpoints").glob("*.tar.gz")):
        if re.search(r"\.attempt\d+\.tar\.gz$", archive.name):
            continue
        with tarfile.open(archive, "r:gz") as tf:
            if "paper_result.json" in tf.getnames():
                archives.append(archive)
    return archives


def read_case(archive: Path, binary: str) -> list:
    with tarfile.open(archive, "r:gz") as tf:
        result = json.loads(member(tf, "paper_result.json"))
        if result["binary_sha256"] != binary:
            raise ValueError(f"{archive.name}: not the package's benchmark")
        config = json.loads(member(tf, "paper-config.json"))
        queues = config["external_remote_config"]["live_nvme"]["queue_geometry"]
        settings = json.loads(member(tf, "owner-settings.json"))
        if len(settings["param_inline_data_size"]) != 1:
            raise ValueError(f"{archive.name}: not one owner")
        fill = result["fill"]["argv"]

        def arg(flag: str) -> int:
            return int(fill[fill.index(flag) + 1])

        rows = []
        for phase in result["phases"]:
            name = workload_name(phase)
            if name not in ROWS:
                continue
            callers, batch = ROWS[name]
            if phase["callers"] != callers:
                raise ValueError(f"{archive.name}: {name} with {phase['callers']} callers")
            raw = raw_line(tf, name)
            rows.append({
                "workload": name,
                "callers": callers,
                "batch": batch,
                "io_queues": queues["io_queues"],
                "queue_size": queues["queue_size"],
                "value_size": arg("--write-size"),
                "data_bytes": arg("--write-threads") * arg("--writes") * arg("--write-size"),
                "keys_per_second": float(raw["keys_per_second"]),
                "device_reads_per_value": phase["device_read_ops"] / int(raw["keys"]),
                "case_id": result["case_id"],
            })
    return rows


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--run", type=Path, action="append", required=True)
    parser.add_argument("--package", type=Path, required=True)
    parser.add_argument("--like", type=Path, required=True)
    args = parser.parse_args()
    manifest = json.loads(args.package.read_text())
    if engine_sources(manifest) != engine_sources(json.loads(args.like.read_text())):
        raise ValueError("the queue package differs from the scaling package in its sources")
    binary = manifest["files"]["runtime/bin/paper-benchmark"]["sha256"]
    sources = [{"file": p.name, "sha256": sha256(p)} for p in (args.package, args.like)]
    rows = []
    for folder in args.run:
        placement = folder / "placement.json"
        sources.append({"file": f"{folder.name}/{placement.name}", "sha256": sha256(placement)})
        cases = complete_cases(folder)
        if not cases:
            raise FileNotFoundError(f"no complete case in {folder}")
        for archive in cases:
            rows += read_case(archive, binary)
            sources.append({"file": archive.name, "sha256": sha256(archive)})
    for field in ("value_size", "data_bytes", "queue_size"):
        if len({r[field] for r in rows}) != 1:
            raise ValueError(f"the queue runs differ in {field}")
    rows.sort(key=lambda r: (r["workload"], r["io_queues"]))
    OUTPUT.write_text(json.dumps({"sources": sources, "package_revision": manifest["revision"],
                                  "rows": rows}, indent=1) + "\n")
    print(f"wrote {OUTPUT}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
