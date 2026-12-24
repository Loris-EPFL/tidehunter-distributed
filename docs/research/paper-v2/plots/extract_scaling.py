#!/usr/bin/env python3
"""Write data/scaling-rows.json: throughput over the number of owners.

Sources:
  --fleet     folder of one scaling fleet (one owner count): checkpoints/*.tar.gz
              and placement.json. Give it once per owner count.
  --campaign  evidence folder of the 23/24 December 2026 campaign, for the single
              caller and the 64 callers of the five-owner run, and for the share
              of values the single machine read from its SSD with 64 callers.

Every run of a workload is kept; the figure and the text take the median and
show the runs. The output names every source with its SHA-256.

Run from the paper directory:

    python3 plots/extract_scaling.py --fleet <o1> --fleet <o3> [--fleet <o5>] \\
        --campaign <evidence-2026-12-24>
"""

from __future__ import annotations

import argparse
import hashlib
import json
import re
import tarfile
from pathlib import Path

OUTPUT = Path(__file__).resolve().parents[1] / "data" / "scaling-rows.json"
# Workload name without its repeat suffix -> (callers, keys per call).
WORKLOADS = {
    "read-c1": (1, 1),
    "read-c64": (64, 1),
    "read-batch-k16-c16": (16, 16),
    "write-c64": (64, 1),
    "write-batch-k16-c16": (16, 16),
}
# The five-owner campaign run of the point reads, and the single machine's.
CAMPAIGN_DIST = ("out-next-six-77806318/01-fair_nextfleet_w1a/results/case-checkpoints",
                 "NXW1-paper-next-w1-4096-r0-*.tar.gz")
CAMPAIGN_SINGLE = ("out-next-six-77806318/02-fair_nextfleet_w3a/results/case-checkpoints",
                   "NXW3-paper-next-w3-4096-r0-*.tar.gz")


def sha256(path: Path) -> str:
    return hashlib.sha256(path.read_bytes()).hexdigest()


def member(tf: tarfile.TarFile, name: str) -> str:
    return tf.extractfile(name).read().decode()


def raw_line(tf: tarfile.TarFile, workload: str) -> dict:
    """The benchmark's RAW result line of one workload."""
    log = member(tf, f"workloads/{workload}/client.log")
    (line,) = [l for l in log.splitlines() if "RAW phase=mixed" in l]
    return dict(x.split("=", 1) for x in line.split()[2:] if "=" in x)


def workload_name(phase: dict) -> str:
    workload = phase["workload"]
    return workload["name"] if isinstance(workload, dict) else workload


def run_row(tf: tarfile.TarFile, phase: dict) -> dict:
    name = workload_name(phase)
    raw = raw_line(tf, name)
    seconds = int(raw["elapsed_ns"]) / 1e9
    keys = int(raw["keys"])
    callers = phase["callers"]
    mean_us = float(raw["mean_latency_micros"])
    row = {
        "run": name,
        "calls_per_second": float(raw["calls_per_second"]),
        "keys_per_second": float(raw["keys_per_second"]),
        "mean_micros": mean_us,
        # Share of the measured time the callers spent inside calls.
        "in_call": float(raw["calls_per_second"]) * mean_us / 1e6 / callers,
    }
    if name.startswith("read"):
        row["device_reads_per_value"] = phase["device_read_ops"] / keys
        row["owner_cache_bytes"] = sum(phase["owner_cache_residency_bytes"].values()) \
            if isinstance(phase["owner_cache_residency_bytes"], dict) \
            else phase["owner_cache_residency_bytes"]
    else:
        engine = phase["engine_io"]
        row["wire_bytes_per_second"] = engine["fabric_write_bytes"] / seconds
        row["write_requests_per_second"] = engine["fabric_write_requests"] / seconds
        row["keys_per_frame"] = keys / phase["leased_write_samples"]
    return row


def read_fleet(folder: Path, sources: list) -> dict:
    (archive,) = sorted((folder / "checkpoints").glob("*.tar.gz"))
    placement = folder / "placement.json"
    hosts = [i["physical_host"] for i in json.loads(placement.read_text())["instances"].values()]
    if len(set(hosts)) != len(hosts):
        raise ValueError(f"{folder}: two instances on one physical server")
    with tarfile.open(archive, "r:gz") as tf:
        result = json.loads(member(tf, "paper_result.json"))
        settings = json.loads(member(tf, "owner-settings.json"))
        owners = len(settings["param_inline_data_size"])
        if owners + 1 != len(hosts):
            raise ValueError(f"{folder}: {len(hosts)} hosts for {owners} owners")
        fill = result["fill"]["argv"]
        workloads: dict = {}
        for phase in result["phases"]:
            name = re.sub(r"-r\d+$", "", workload_name(phase))
            callers, batch = WORKLOADS[name]
            if phase["callers"] != callers:
                raise ValueError(f"{archive}: {name} with {phase['callers']} callers")
            entry = workloads.setdefault(name, {"callers": callers, "batch": batch, "runs": []})
            entry["runs"].append(run_row(tf, phase))
    missing = sorted(set(WORKLOADS) - set(workloads))
    if missing:
        raise ValueError(f"{archive}: workloads missing {missing}")
    sources.extend({"file": p.name, "sha256": sha256(p)} for p in (archive, placement))
    return {
        "owners": owners,
        "case_id": result["case_id"],
        "binary_sha256": result["binary_sha256"],
        "inline_data_bytes": settings["param_inline_data_size"][0][0],
        "wal_prewrite": settings["wal_prewrite"][0],
        "data_bytes": int(fill[fill.index("--write-threads") + 1])
        * int(fill[fill.index("--writes") + 1]) * int(fill[fill.index("--write-size") + 1]),
        "workloads": workloads,
    }


def campaign_values(root: Path, sources: list) -> dict:
    out = {}
    for key, (folder, pattern) in (("distributed", CAMPAIGN_DIST), ("single", CAMPAIGN_SINGLE)):
        (archive,) = sorted((root / folder).glob(pattern))
        with tarfile.open(archive, "r:gz") as tf:
            result = json.loads(member(tf, "paper_result.json"))
            phases = {workload_name(p): p for p in result["phases"] if p.get("workload")}
            many = phases["sweep-read-c64"]
            if key == "distributed":
                out["read_c1_mean_micros"] = float(raw_line(tf, "read-c1")["mean_latency_micros"])
                out["read_c64_calls_per_second"] = many["calls_per_second"]
            else:
                out["single_read_c64_device_reads_per_value"] = (
                    many["device_read_ops"] / int(raw_line(tf, "sweep-read-c64")["keys"]))
                out["single_read_c64_calls_per_second"] = many["calls_per_second"]
        sources.append({"file": archive.name, "sha256": sha256(archive)})
    return out


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--fleet", type=Path, action="append", required=True)
    parser.add_argument("--campaign", type=Path, required=True)
    args = parser.parse_args()
    sources: list = []
    fleets = sorted((read_fleet(f, sources) for f in args.fleet), key=lambda f: f["owners"])
    for field in ("binary_sha256", "inline_data_bytes", "wal_prewrite", "data_bytes"):
        if len({json.dumps(f[field]) for f in fleets}) != 1:
            raise ValueError(f"fleets differ in {field}")
    if len({f["owners"] for f in fleets}) != len(fleets):
        raise ValueError("two fleets with the same number of owners")
    campaign = campaign_values(args.campaign, sources)
    OUTPUT.write_text(json.dumps(
        {"sources": sources, "fleets": fleets, "campaign": campaign}, indent=1) + "\n")
    print(f"wrote {OUTPUT}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
