#!/usr/bin/env python3
"""Run the native put cells of the local decomposition on this host.

The distributed cells run inside the rehearsal containers; this script runs the
matching single-process native cells (page-cache durability tier) directly, with
the same config builder the campaign uses. No container, root or RDMA.

Each cell: write ``config.json``, start ``kv-research`` with the measurement
gates, release the measurement when the client asks, collect ``result/``.
"""
import argparse
import json
import os
import signal
import subprocess
import sys
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
import cloud_campaign  # noqa: E402

GATE_SECONDS = 300


def gate(process, case, trigger, release, timeout, label):
    """Wait for one gate request, then release it; bounded and fail-closed."""
    deadline = time.monotonic() + timeout
    path = case / trigger
    while not path.is_file():
        if process.poll() is not None:
            raise RuntimeError(f"{label}: client exited before its gate")
        if time.monotonic() > deadline:
            raise RuntimeError(f"{label}: gate {trigger} never appeared")
        time.sleep(0.05)
    (case / release).touch(exist_ok=False)


def run_cell(binary, job, root, revision, cpus, deadline_seconds):
    case = root / job["case_id"]
    case.mkdir(parents=True, exist_ok=False)
    options = {"path": str(case / "database"),
               "key_count": max(1048576, job["keys"]),
               "durability": job["native_durability"]}
    config = cloud_campaign.make_run_config(job, case, options, revision,
                                            deadline_seconds=deadline_seconds)
    (case / "config.json").write_text(json.dumps(config, indent=2, sort_keys=True) + "\n")
    argv = [str(binary), "--config", str(case / "config.json"),
            "--output", str(case / "result")]
    if cpus:
        argv = ["taskset", "-c", cpus, *argv]
    started = time.monotonic()
    with (case / "client.log").open("wb") as log:
        process = subprocess.Popen(argv, stdout=log, stderr=subprocess.STDOUT,
                                   start_new_session=True)
        try:
            gate(process, case, "measurement.ready", "measurement.release",
                 GATE_SECONDS, "measurement")
            gate(process, case, "measurement.complete", "measurement.observed",
                 GATE_SECONDS, "completion")
            code = process.wait(deadline_seconds)
        except BaseException:
            # One failed cell must not strand the client or the run.
            try:
                os.killpg(process.pid, signal.SIGKILL)
            except ProcessLookupError:
                pass
            process.wait(30)
            raise
    summary_path = case / "result" / "summary.json"
    summary = json.loads(summary_path.read_text()) if summary_path.is_file() else {}
    if code != 0 or summary.get("status") != "completed":
        raise RuntimeError(job["case_id"] + " did not complete: " + json.dumps(
            {"exit": code, "status": summary.get("status")}))
    return {"case_id": job["case_id"], "status": "completed",
            "elapsed_seconds": round(time.monotonic() - started, 3)}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--binary", type=Path, required=True)
    parser.add_argument("--jobs", type=Path, required=True)
    parser.add_argument("--out", type=Path, required=True)
    parser.add_argument("--cpus", default="")
    parser.add_argument("--deadline-seconds", type=int, default=240)
    args = parser.parse_args()
    jobs = json.loads(args.jobs.read_text())
    jobs = jobs.get("jobs") if isinstance(jobs, dict) else jobs
    args.out.mkdir(parents=True, exist_ok=False)
    revision = "local-native-" + str(os.getpid())
    receipts, failures = [], []
    for job in jobs:
        try:
            receipts.append(run_cell(args.binary, job, args.out, revision,
                                     args.cpus, args.deadline_seconds))
            print("[PASS] " + job["case_id"], flush=True)
        except Exception as error:  # one cell fails, the rest still run
            failures.append({"case_id": job["case_id"], "error": str(error)})
            print("[FAIL] " + job["case_id"] + ": " + str(error), flush=True)
    (args.out / "native-receipts.json").write_text(json.dumps(
        {"cells": receipts, "failures": failures}, indent=2, sort_keys=True) + "\n")
    print(json.dumps({"cells": len(receipts), "failures": len(failures)}))
    return 0 if not failures else 1


if __name__ == "__main__":
    raise SystemExit(main())
