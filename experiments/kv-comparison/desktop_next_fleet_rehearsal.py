#!/usr/bin/env python3
"""Desktop gate-4 rehearsal for the approved next fleet Part A/B rows.

Runs one Part A cluster case, a short Part B cluster subset (including lane and
polled workload-document overrides), and a short native subset through the
paper harness case path on the local one-owner TCP harness. Counts and row
shape only; no sysfs writes.
"""
import argparse
import copy
import json
import os
from pathlib import Path
import shutil
import sys
import time
import traceback

HERE = Path(__file__).resolve().parent
if str(HERE) not in sys.path:
    sys.path.insert(0, str(HERE))
import cloud_controller
import desktop_counter_ab as base
import next_fleet_campaign as campaign
import paper_campaign
import read_allowance


def _small_job(selection, value_size, names):
    source = next(job for job in campaign.fleet_cells(selection)
                  if job["value_size"] == value_size)
    job = copy.deepcopy(source)
    workloads = job["paper"]["workloads"]
    if names is None:
        if selection == campaign.W1A and value_size == 4096:
            workloads = workloads[:21]
        else:
            workloads = workloads[:4]
    else:
        wanted = set(names)
        workloads = [work for work in workloads if work["name"] in wanted]
        if len(workloads) != len(wanted):
            raise RuntimeError("rehearsal subset names missing")
    job["paper"]["workloads"] = workloads
    entries = 4096
    job["paper"]["entries"] = entries
    job["keys"] = entries
    job["paper"]["write_threads"] = 4
    job["paper"]["writes_per_thread"] = entries // 4
    job["paper"]["threads"] = 12
    job["paper"]["max_maps"] = 8
    job["paper"]["snapshot_written_bytes"] = 1 << 30
    job["paper"]["measurement_seconds"] = 2
    job["paper"]["gap_seconds"] = 0
    job["paper"]["cooldown_seconds"] = 0
    if job["backend"] != "native":
        job["owner_count"] = 1
        job["read_lanes"] = 8
        job["owner_wal_geometry"] = "research"
        job["owner_wal_file_bytes"] = 8 * 1024 * 1024
        job["coordinator_read_memory_allowance_bytes"] = max(
            read_allowance.coordinator_read_allowance_bytes(
                owners=1, read_lanes=16, coordinator_cpus=16, requests=32,
                poll_queues=0, cache_bytes=0),
            read_allowance.coordinator_read_allowance_bytes(
                owners=1, read_lanes=8, coordinator_cpus=16, requests=32,
                poll_queues=1, cache_bytes=0))
    job["case_id"] = "REH-" + job["case_id"]
    return job


def _run(controller, job, case_dir):
    os.environ["TH_LOCAL_UNREVIEWED_CELLS"] = "1"
    controller.root = case_dir.parent.parent
    controller.config = {
        "binary": str(base.OWNER_BINARY),
        "binary_blake2b512": base._sha256(base.OWNER_BINARY),
    }
    controller.data_path = controller.work_root
    before, _ = base._read_ahead_for(controller.data_path)
    paper_campaign.run_case(controller, job, base.Api())
    receipt = json.loads((case_dir / "receipt.json").read_text())
    if receipt.get("status") != "completed":
        raise RuntimeError(
            f"{job['case_id']}: paper case status {receipt.get('status')!r}: "
            + str(receipt.get("error")))
    result = json.loads((case_dir / "paper_result.json").read_text())
    rows = paper_campaign._paper_phase_rows(
        result, {"machine_type": "z4m-highmem-16", "owner_hosts": 0}, job)
    phases = [phase for phase in result["phases"]
              if (phase.get("workload") or {}).get("kind") != "reopen"]
    expected = [w["name"] for w in job["paper"]["workloads"]]
    observed = [row["workload"] for row in rows]
    if observed != expected:
        raise RuntimeError(f"{job['case_id']}: row order differs")
    for row, phase in zip(rows, phases):
        if job["backend"] != "native" and (
                row.get("grant_hits") is None or row.get("submit_samples") is None):
            raise RuntimeError(f"{job['case_id']}/{row['workload']}: no counter bracket")
        if job["backend"] != "native" and not isinstance(phase.get("read_counters"), dict):
            raise RuntimeError(f"{job['case_id']}/{row['workload']}: no read bracket")
    after, _ = base._read_ahead_for(controller.data_path)
    if after != before:
        raise RuntimeError("read_ahead_kb changed")
    base._dump(case_dir / "rows.json", {"rows": rows, "case_id": job["case_id"]})
    return {"case_id": job["case_id"], "workloads": expected,
            "rows": rows, "read_ahead_kb": before,
            "overrides": [w["name"] for w in job["paper"]["workloads"]
                          if any(k in w for k in ("read_lanes", "live_poll_queues",
                                                  "live_polled_writes"))]}


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--evidence", type=Path, required=True)
    parser.add_argument("--work", type=Path, required=True)
    parser.add_argument("--only", default=None)
    parser.add_argument("--rows", default=None)
    args = parser.parse_args()
    evidence = args.evidence.resolve()
    work = args.work.resolve()
    evidence.mkdir(parents=True, exist_ok=False)
    work.mkdir(parents=True, exist_ok=True)
    before_kernel, before_dmesg, before_journal = base.kernel_summary()
    (evidence / "dmesg-before.txt").write_text(before_dmesg)
    (evidence / "journal-before.txt").write_text(before_journal)
    result = {"schema_version": 1, "complete": False, "cases": [],
              "package": str(base.PACKAGE),
              "paper_binary_sha256": base._sha256(base.PAPER_BINARY),
              "owner_binary_sha256": base._sha256(base.OWNER_BINARY)}
    controller = base.LocalHarnessController(work, base.OWNER_BINARY)
    specs = [
        ("part_a_cluster", campaign.W1A, 4096, None),
        ("part_b_cluster_subset", campaign.W1A, 4096, [
            "sweep-read-c1", "sweep-read-c16", "sweep-write-c16",
            "sweep-write-batch-k16-c16", "sweep-read-batch-k16-c16",
            "sweep-read-c64-lanes16", "sweep-read-c1-polled",
            "sweep-write-c1-polled"]),
        ("part_b_native_subset", campaign.W3A, 4096, [
            "state-match-write-c16-k1-a", "read-c1"]),
    ]
    try:
        for name, selection, size, names in specs:
            if args.only and name != args.only:
                continue
            if args.rows:
                names = args.rows.split(",")
            job = _small_job(selection, size, names)
            case_dir = work / "cases" / job["case_id"]
            try:
                record = _run(controller, job, case_dir)
                destination = evidence / name
                if destination.exists():
                    shutil.rmtree(destination)
                shutil.copytree(case_dir, destination,
                                ignore=shutil.ignore_patterns(
                                    "database", "prepared", "coordinator"))
                result["cases"].append({"name": name, **record})
            except Exception as exc:
                result["cases"].append({"name": name, "error": repr(exc),
                                        "traceback": traceback.format_exc()})
            finally:
                controller.stop_tide()
                shutil.rmtree(case_dir, ignore_errors=True)
                shutil.rmtree(work / "dist-data", ignore_errors=True)
        result["complete"] = not any("error" in c for c in result["cases"])
    finally:
        try:
            controller.stop_tide()
        except Exception:
            pass
        after_kernel, after_dmesg, after_journal = base.kernel_summary()
        (evidence / "dmesg-after.txt").write_text(after_dmesg)
        (evidence / "journal-after.txt").write_text(after_journal)
        result["kernel_after"] = after_kernel
        result["kernel_no_new_bad"] = all(
            after_kernel[source][pattern] <= before_kernel[source][pattern]
            for source in ("dmesg_bad", "journal_bad")
            for pattern in base.FORBIDDEN)
        base._dump(evidence / "rehearsal.json", result)
        shutil.rmtree(work, ignore_errors=True)
    print(json.dumps({"complete": result["complete"],
                      "kernel_no_new_bad": result["kernel_no_new_bad"],
                      "cases": [{"name": c["name"], "rows": len(c.get("rows", [])),
                                 "overrides": c.get("overrides"),
                                 "error": c.get("error")}
                                for c in result["cases"]]}, sort_keys=True))
    return 0 if result["complete"] and result.get("kernel_no_new_bad") else 1


if __name__ == "__main__":
    sys.exit(main())
