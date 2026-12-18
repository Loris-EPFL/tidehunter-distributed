#!/usr/bin/env python3
"""B-lite archive-controller kill test: disconnect one archive controller under load.

Runs inside the privileged host-root namespace on the desktop lab image. It
starts one owner, fills a small dataset, creates 20+ fencing generations so
the archive (or, on the base, the per-generation read controllers) exists,
then runs a read workload while it disconnects one archive controller through
sysfs (`delete_controller`). It checks that:

  * the client reconnects the archive controller (a controller with the same
    subsystem NQN reappears) and the read phase completes cleanly;
  * the client log and kernel log contain no typed budget error
    (`ControllerBudgetExhausted` / `budget exhausted`) and no `ENOMEM` /
    `Cannot allocate memory`;
  * reads return correct data (the paper client verifies every value; a
    wrong value fails the phase);
  * the kernel log has no new `Bad page|BUG:|Oops|general protection`.

On the base binary there are no `sub-arch-` controllers; the harness selects
an old-generation controller (any controller whose subsystem is not the
current generation) and records that the archive marker was absent.

Invocation (from the desktop, inside the single heavy-job slot):

  ~/th/run-slot.sh docker run --rm --privileged --network=host --pid=host \
    --cgroupns=host --cgroup-parent=th-lab.slice \
    --entrypoint nsenter tidehunter-rehearsal:latest \
    --target 1 --mount --root --wd -- \
    python3 -B .../experiments/kv-comparison/blite_controller_kill.py \
    --owner .../bin/kv-research --paper .../bin/paper-benchmark \
    --work /var/lib/th-reh/ext4/blite-kill \
    --output /home/hybr1d/th/work/blite-sweep
"""
import argparse
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
import threading
import time

HERE = Path(__file__).resolve().parent
REPO = HERE.parents[1]
for path in (HERE, REPO / "experiments/gcp-rdma", REPO / "experiments/nvmeof"):
    if str(path) not in sys.path:
        sys.path.insert(0, str(path))

import blite_sweep  # noqa: E402
import desktop_counter_ab as base  # noqa: E402
import paper_campaign  # noqa: E402

NQN_PREFIX = blite_sweep.NQN_PREFIX
ARCHIVE_MARKER = blite_sweep.ARCHIVE_MARKER
BUDGET_PATTERNS = ("ControllerBudgetExhausted", "budget exhausted",
                   "controller budget exhausted")
ENOMEM_PATTERNS = ("ENOMEM", "Cannot allocate memory", "Out of memory")


def _controller_rows():
    return blite_sweep._controller_rows(NQN_PREFIX)


def _select_archive_controller(rows):
    """Pick an archive controller, else an old-generation controller."""
    archive = [row for row in rows if row["archive"]]
    if archive:
        return archive[0], "archive"
    if len(rows) >= 2:
        # The base has one controller per generation; the newest subsystem is
        # the current generation. Pick the oldest controller (lowest name).
        return sorted(rows, key=lambda row: row["controller"])[0], "old-generation"
    return None, None


def required_checks(expect_archive):
    """Completion gates; the archive marker is required only on the head."""
    keys = ["controller_selected", "reconnected", "read_clean",
            "no_budget_error", "no_enomem"]
    if expect_archive:
        keys.append("archive_marker_present")
    return keys


def _disconnect(controller_name):
    path = Path("/sys/class/nvme") / controller_name / "delete_controller"
    path.write_text("1\n")
    return str(path)


def _wait_reconnect(subsysnqn, timeout=60):
    """Wait for a controller with the same subsystem NQN to reappear."""
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        for row in _controller_rows():
            if row["subsysnqn"] == subsysnqn:
                return row
        time.sleep(0.25)
    return None


def _scan_logs(paths, patterns):
    hits = []
    for path in paths:
        try:
            text = Path(path).read_text(errors="ignore")
        except OSError:
            continue
        for pattern in patterns:
            if pattern in text:
                hits.append({"path": str(path), "pattern": pattern})
    return hits


def _kernel_text():
    try:
        return subprocess.run(["dmesg", "--raw"], capture_output=True,
                              text=True, timeout=30).stdout
    except Exception:
        return ""


def run_kill(owner_binary, paper_binary, work_root, args):
    work = Path(work_root)
    if work.exists():
        shutil.rmtree(work)
    work.mkdir(parents=True)
    case_dir = work / "case"
    case_dir.mkdir()
    controller = base.LocalHarnessController(work, owner_binary)
    api = base.Api()
    result = {
        "owner_binary": str(owner_binary),
        "paper_binary": str(paper_binary),
        "owner_binary_sha256": base._sha256(owner_binary),
        "paper_binary_sha256": base._sha256(paper_binary),
        "entries": args.entries,
        "small_generations": args.small_generations,
        "callers": args.callers,
        "measurement_seconds": args.measurement_seconds,
        "disconnect": None,
        "reconnect": None,
        "checks": {},
    }
    try:
        job = base.make_job("after_writes", args.entries, 4096,
                            args.wal_file_bytes)
        job["paper"]["measurement_seconds"] = args.measurement_seconds
        job["read_lanes"] = args.read_lanes
        config_document, options = paper_campaign._prepared_document(
            controller, job, case_dir, api)
        coordinator = Path(options["path"])
        paper = job["paper"]
        paper_campaign.run_phase(
            controller, job, paper,
            paper_campaign._client_argv(
                paper_binary, paper, "fill", db_path=coordinator,
                config_document=config_document),
            case_dir / "fill" / "client.log", api,
            deadline=paper_campaign._phase_deadline(
                controller, paper_campaign._fill_estimate(paper)),
            db_label="tidehunter-distributed",
            owner_count=job.get("owner_count", 0))
        for index in range(args.small_generations):
            argv = blite_sweep._small_generation_argv(
                paper_binary, paper, config_document, coordinator,
                args.small_seconds, args.small_writes)
            paper_campaign.run_phase(
                controller, job, paper, argv,
                case_dir / f"small-{index:02d}" / "client.log", api,
                deadline=time.monotonic() + 300,
                db_label="tidehunter-distributed",
                owner_count=job.get("owner_count", 0))
        # Start the read workload in a background thread so the controller can
        # be disconnected while reads are in flight.
        workload = paper_campaign._parallel_workload("read", args.callers)
        workload["name"] = f"read-c{args.callers}"
        mixed = paper_campaign._mixed_arguments(paper, workload)
        argv = paper_campaign._client_argv(
            paper_binary, paper, workload, db_path=coordinator,
            config_document=config_document, mixed=mixed)
        read_log = case_dir / "read" / "client.log"
        read_result = {}

        def run_read():
            try:
                read_result["phase"] = paper_campaign.run_phase(
                    controller, job, paper, argv, read_log, api,
                    deadline=time.monotonic() + 300,
                    db_label="tidehunter-distributed",
                    owner_count=job.get("owner_count", 0),
                    read_fraction=1.0)
            except BaseException as exc:
                read_result["error"] = repr(exc)

        thread = threading.Thread(target=run_read, daemon=True)
        thread.start()
        # Wait for the read client to open, connect controllers and enter the
        # measured window before disconnecting one controller.
        deadline = time.monotonic() + 120
        rows = []
        while time.monotonic() < deadline:
            rows = _controller_rows()
            try:
                text = read_log.read_text(errors="ignore")
            except OSError:
                text = ""
            if len(rows) >= 2 and "Starting mixed read/write test" in text:
                break
            if not thread.is_alive():
                break
            time.sleep(0.25)
        selected, kind = _select_archive_controller(rows)
        result["controllers_before"] = rows
        result["selected_controller"] = selected
        result["selected_kind"] = kind
        if selected is not None:
            subsysnqn = selected["subsysnqn"]
            result["disconnect"] = {
                "controller": selected["controller"],
                "subsysnqn": subsysnqn,
                "path": _disconnect(selected["controller"]),
                "time": time.monotonic(),
            }
            reconnected = _wait_reconnect(subsysnqn, timeout=args.reconnect_timeout)
            result["reconnect"] = {
                "controller": reconnected,
                "reconnected": reconnected is not None,
            }
        thread.join(timeout=args.phase_timeout)
        if thread.is_alive():
            result["read_error"] = "read phase did not finish within timeout"
        elif "error" in read_result:
            result["read_error"] = read_result["error"]
        else:
            phase = read_result.get("phase", {})
            result["read_phase"] = {
                "ops_per_second": phase.get("ops_per_second"),
                "p50_micros": (phase.get("latency_micros") or {}).get("p50"),
                "p99_micros": (phase.get("latency_micros") or {}).get("p99"),
                "p999_micros": (phase.get("latency_micros") or {}).get("p99.9"),
                "clean_exit": phase.get("clean_exit"),
            }
        logs = list(case_dir.rglob("*.log"))
        result["budget_errors"] = _scan_logs(logs, BUDGET_PATTERNS)
        result["enomem_errors"] = _scan_logs(logs, ENOMEM_PATTERNS)
        kernel = _kernel_text()
        result["kernel_enomem"] = [line for line in kernel.splitlines()
                                   if any(p in line for p in ENOMEM_PATTERNS)]
        result["checks"] = {
            "controller_selected": selected is not None,
            "archive_marker_present": bool(selected and selected["archive"]),
            "reconnected": bool(result["reconnect"] and result["reconnect"]["reconnected"]),
            "read_clean": "read_error" not in result,
            "no_budget_error": not result["budget_errors"],
            "no_enomem": not result["enomem_errors"] and not result["kernel_enomem"],
        }
    except BaseException as exc:
        result["error"] = repr(exc)
        raise
    finally:
        try:
            controller.stop_tide()
        finally:
            if "error" not in result:
                shutil.rmtree(work, ignore_errors=True)
    return result


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--owner", type=Path, required=True)
    parser.add_argument("--paper", type=Path, required=True)
    parser.add_argument("--work", type=Path, default=Path("/var/lib/th-reh/ext4/blite-kill"))
    parser.add_argument("--output", type=Path, default=Path(blite_sweep.DEFAULT_OUTPUT))
    parser.add_argument("--entries", type=int, default=4096)
    parser.add_argument("--small-generations", type=int, default=20)
    parser.add_argument("--small-seconds", type=int, default=1)
    parser.add_argument("--small-writes", type=int, default=200)
    parser.add_argument("--measurement-seconds", type=int, default=5)
    parser.add_argument("--callers", type=int, default=16)
    parser.add_argument("--read-lanes", type=int, default=8)
    parser.add_argument("--wal-file-bytes", type=int, default=8 * 1024 * 1024)
    parser.add_argument("--reconnect-timeout", type=int, default=60)
    parser.add_argument("--phase-timeout", type=int, default=300)
    parser.add_argument("--expect-archive", action="store_true",
                        help="require an archive (sub-arch-) controller; use on the head binary")
    args = parser.parse_args()
    if os.geteuid() != 0:
        raise SystemExit("run through the privileged host-root nsenter wrapper")
    output = args.output.resolve()
    output.mkdir(parents=True, exist_ok=True)
    before_kernel, before_dmesg, before_journal = base.kernel_summary()
    (output / "kill-dmesg-before.txt").write_text(before_dmesg)
    (output / "kill-journal-before.txt").write_text(before_journal)
    result = {
        "schema_version": 1,
        "scope": "B-lite archive-controller kill under load",
        "host_setup": blite_sweep.host_setup(),
        "kernel_before": before_kernel,
        "complete": False,
    }
    try:
        result.update(run_kill(args.owner.resolve(), args.paper.resolve(),
                               args.work.resolve(), args))
        result["expect_archive"] = args.expect_archive
        # The archive marker is required only when --expect-archive is passed
        # (the head binary); the base binary has no archive controllers and
        # falls back to an old-generation controller.
        result["complete"] = all(result["checks"][key]
                                 for key in required_checks(args.expect_archive))
    finally:
        after_kernel, after_dmesg, after_journal = base.kernel_summary()
        (output / "kill-dmesg-after.txt").write_text(after_dmesg)
        (output / "kill-journal-after.txt").write_text(after_journal)
        result["kernel_after"] = after_kernel
        result["kernel_no_new_bad"] = all(
            after_kernel[source][pattern] <= before_kernel[source][pattern]
            for source in ("dmesg_bad", "journal_bad")
            for pattern in base.FORBIDDEN)
        blite_sweep.dump(output / "controller-kill.json", result)
    print(json.dumps({
        "complete": result["complete"],
        "kernel_no_new_bad": result["kernel_no_new_bad"],
        "checks": result.get("checks"),
        "selected_kind": result.get("selected_kind"),
        "reconnect": result.get("reconnect"),
        "read_error": result.get("read_error"),
    }, sort_keys=True))
    return 0 if result["complete"] and result.get("kernel_no_new_bad") else 1


if __name__ == "__main__":
    sys.exit(main())
