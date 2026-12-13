#!/usr/bin/env python3
"""Run one Q1 read and one put cell through the desktop live route and prove
that 4 KiB data I/O completes on a poll queue in task context.

The host side runs the maintained `rehearse_kv.py` fleet with a two-job list
(`live_poll_queues` 4, `live_polled_writes` true).  A privileged sidecar arms
the host tracefs `nvme`/`nvmet` events, waits for the fleet to finish, collects
the trace, and the host parses it with `nvmeof_path_probe.parse_trace`.

This is correctness evidence, not a measurement.  Run it only in a quiet
desktop window; it refuses to start when another rehearsal fleet is up.
Pass --source-revision and --source-sha256 from the binary package's
``source.json`` (``revision`` and ``tree_sha256``), not from the engine tree.
For a get_many lane proof pass ``--require-comm wal-live-read-``: scalar
inline reads cannot satisfy the gate.
"""

import argparse
from collections import Counter
import json
import os
import subprocess
import sys
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
GCP = ROOT / "experiments" / "gcp-rdma"
sys.path.insert(0, str(GCP))
sys.path.insert(0, str(ROOT / "experiments" / "kv-comparison"))
import nvmeof_path_probe as probe  # noqa: E402

IMAGE = "tidehunter-rehearsal:latest"
CPUSET = "0-4,6-12,16-20,22-28"
FREES = "5,13,14,15"
FILTERS = {
    "nvme/nvme_setup_cmd": 'disk != "nvme0n1"',
    "nvme/nvme_complete_rq": 'disk != "nvme0n1"',
}


def sidecar(args):
    """Arm, wait for the host's done file, collect, and exit."""
    directory = Path(args.trace_dir)
    ready = directory / "ready"
    done = directory / "done"
    trace = directory / "trace.txt"
    armed = subprocess.run(["sh", "-c", probe.trace_arm_shell(args.buffer_kb, FILTERS)],
                           capture_output=True, text=True, timeout=60)
    (directory / "arm.log").write_text(armed.stdout + armed.stderr)
    if armed.returncode != 0:
        print("trace arm failed: " + armed.stderr[-2048:], file=sys.stderr)
        return 2
    ready.write_text("ready\n")
    deadline = time.monotonic() + args.wait_seconds
    while not done.exists():
        if time.monotonic() >= deadline:
            print("host done file expired", file=sys.stderr)
            break
        time.sleep(0.5)
    collected = subprocess.run(["sh", "-c", probe.trace_collect_shell()],
                               capture_output=True, text=True, timeout=120)
    trace.write_text(collected.stdout)
    (directory / "collect.log").write_text(collected.stderr)
    return 0 if collected.returncode == 0 else 2


def wait_ready(path, timeout):
    deadline = time.monotonic() + timeout
    while not path.is_file():
        if time.monotonic() >= deadline:
            raise RuntimeError("trace sidecar did not arm")
        time.sleep(0.2)


def host(args):
    directory = Path(args.trace_dir).resolve()
    directory.mkdir(parents=True, exist_ok=True)
    directory.chmod(0o777)
    for name in ("ready", "done", "trace.txt"):
        (directory / name).unlink(missing_ok=True)
    sidecar_cmd = [
        "docker", "run", "--rm", "--privileged", "--network", "host",
        "--cpuset-cpus", FREES,
        "-v", "/sys:/sys:rw",
        "-v", f"{ROOT}:/work:ro",
        "-v", f"{directory}:{directory}",
        "-w", "/work/experiments/gcp-rdma",
        IMAGE, "python3", "-B", "/work/experiments/gcp-rdma/nvmeof_kv_poll_probe.py",
        "--sidecar", "--trace-dir", str(directory),
        "--buffer-kb", str(args.buffer_kb), "--wait-seconds", str(args.wait_seconds),
    ]
    sidecar = subprocess.Popen(sidecar_cmd)
    code = None
    try:
        wait_ready(directory / "ready", 60)
        env = dict(os.environ,
                   TH_LOCAL_UNREVIEWED_CELLS="1",
                   TH_REHEARSAL_CPUSET=CPUSET,
                   TH_REHEARSAL_WRITE_BPS="200mb")
        argv = [sys.executable, "-B", str(GCP / "rehearse_kv.py"),
                "--jobs", str(Path(args.jobs).resolve()),
                "--binary", str(Path(args.binary).resolve()),
                "--libs", str(Path(args.libs).resolve()),
                "--work", args.work, "--tag", args.tag,
                "--hours", "1", "--max-keys", "8192", "--root-setup-ok",
                "--source-revision", args.source_revision,
                "--source-sha256", args.source_sha256]
        completed = subprocess.run(argv, env=env, timeout=args.wait_seconds - 30)
        code = completed.returncode
        (directory / "rehearse.exit").write_text(str(completed.returncode) + "\n")
    finally:
        (directory / "done").touch()
        try:
            sidecar.wait(timeout=180)
        except subprocess.TimeoutExpired:
            sidecar.kill()
            sidecar.wait(timeout=30)
    trace = (directory / "trace.txt").read_text(errors="replace")
    parsed = probe.parse_trace(trace)
    poll_qids = set(range(2, 6))
    data = [row for row in parsed["host"]["intervals"]
            if row["qid"] in poll_qids and row["opcode"] in ("read", "write")
            and row["flags_complete"] == "....."
            and row["comm_complete"] not in ("<idle>",)
            and not row["comm_complete"].startswith("kworker")]
    by_qid = parsed["host"]["by_qid"]
    required = list(args.require_comm)
    required_rows = {
        prefix: sum(1 for row in data if row["comm_complete"].startswith(prefix))
        for prefix in required
    }
    result = {
        "trace_lines": len(trace.splitlines()),
        "host_intervals": parsed["host"]["count"],
        "target_intervals": parsed["target"]["count"],
        "host_by_qid": by_qid,
        "task_context": parsed["host"]["task_context"],
        "poll_qids": sorted(poll_qids),
        "polled_data_intervals": len(data),
        "required_comm": required_rows,
        "polled_by_comm": {
            f"{opcode} {comm}": count
            for (opcode, comm), count in sorted(
                Counter((row["opcode"], row["comm_complete"]) for row in data).items()
            )
        },
        "sample": data[0] if data else None,
        "rehearse_exit": (directory / "rehearse.exit").read_text().strip()
        if (directory / "rehearse.exit").is_file() else None,
    }
    (directory / "result.json").write_text(json.dumps(result, indent=2, sort_keys=True) + "\n")
    print(json.dumps(result, sort_keys=True))
    if code not in (None, 0):
        return code
    lane_ok = all(count > 0 for count in required_rows.values())
    return 0 if data and lane_ok else 1


def main(argv=None):
    parser = argparse.ArgumentParser()
    parser.add_argument("--sidecar", action="store_true")
    parser.add_argument("--jobs", type=Path)
    parser.add_argument("--binary", type=Path)
    parser.add_argument("--libs", type=Path)
    parser.add_argument("--work", default="/var/lib/th-reh/ext4")
    parser.add_argument("--tag", default="kp-poll")
    parser.add_argument("--trace-dir", required=True)
    parser.add_argument("--source-revision")
    parser.add_argument("--source-sha256")
    parser.add_argument("--buffer-kb", type=int, default=65536)
    parser.add_argument("--wait-seconds", type=int, default=900)
    parser.add_argument("--require-comm", action="append", default=[],
                        help="fail unless a polled data row has this comm prefix; repeatable")
    args = parser.parse_args(argv)
    if args.sidecar:
        return sidecar(args)
    for name in ("jobs", "binary", "libs", "source_revision", "source_sha256"):
        if getattr(args, name) is None:
            parser.error("--" + name.replace("_", "-") + " is required")
    return host(args)


if __name__ == "__main__":
    sys.exit(main())
