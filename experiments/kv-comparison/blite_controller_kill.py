#!/usr/bin/env python3
"""B-lite archive-controller kill test: disconnect one archive controller under load.

Runs inside the privileged host-root namespace on the desktop lab image. It
starts one owner, fills a small dataset, creates 20+ fencing generations so
the archive (or, on the base, the per-generation read controllers) exists,
then runs a read workload while it disconnects one archive controller through
sysfs (`delete_controller`). It checks that:

  * the selected controller disappears and a new controller with the same
    subsystem NQN and a different name/cntlid appears (udevadm monitor, bounded);
  * the read phase completes cleanly in `exists` mode, so a missing key fails
    the phase (not only a wrong value);
  * the client log and kernel log contain no typed budget error
    (`ControllerBudgetExhausted` / `budget exhausted`) and no new `ENOMEM` /
    `Cannot allocate memory` lines relative to the pre-run baseline;
  * the kernel log has no new `Bad page|BUG:|Oops|general protection`.

On the base binary there are no `sub-arch-` controllers; the harness selects
an old-generation controller (any controller whose subsystem is not the
current generation) and records that the archive marker was absent. Pass
`--expect-archive` on the head binary so a missing archive controller fails.

Invocation (from the desktop, inside the single heavy-job slot):

  ~/th/run-slot.sh docker run --rm --privileged --network=host --pid=host \
    --cgroupns=host --cgroup-parent=th-lab.slice \
    --entrypoint nsenter tidehunter-rehearsal:latest \
    --target 1 --mount --root --wd -- \
    python3 -B .../experiments/kv-comparison/blite_controller_kill.py \
    --owner .../bin/kv-research --paper .../bin/paper-benchmark \
    --expect-archive \
    --work /var/lib/th-reh/ext4/blite-kill \
    --output /home/hybr1d/th/work/blite-sweep
"""
import argparse
import json
import os
from pathlib import Path
import re
import select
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


def _controller_row(name):
    path = Path("/sys/class/nvme") / name
    try:
        subsys = (path / "subsysnqn").read_text().strip()
        transport = (path / "transport").read_text().strip()
        if transport == "pcie" or not subsys.startswith(NQN_PREFIX):
            return None
        return {
            "controller": name,
            "subsysnqn": subsys,
            "transport": transport,
            "cntlid": _read_int(path / "cntlid"),
            "queue_count": int((path / "queue_count").read_text().strip()),
            "sqsize": int((path / "sqsize").read_text().strip()),
            "archive": ARCHIVE_MARKER in subsys,
        }
    except (OSError, ValueError):
        return None


def _read_int(path):
    try:
        return int(Path(path).read_text().strip())
    except (OSError, ValueError):
        return None


def _controller_rows():
    return blite_sweep._controller_rows(NQN_PREFIX)


def _select_archive_controller(rows):
    """Pick an archive controller, else an old-generation controller."""
    archive = [row for row in rows if row["archive"]]
    if archive:
        return archive[0], "archive"
    if len(rows) >= 2:
        # The base has one controller per generation; the newest subsystem is
        # the current generation. Pick the oldest controller by numeric suffix.
        def numeric(row):
            match = re.search(r"(\d+)$", row["controller"])
            return int(match.group(1)) if match else 0
        return sorted(rows, key=numeric)[0], "old-generation"
    return None, None


def required_checks(expect_archive):
    """Completion gates; the archive marker is required only on the head."""
    keys = ["controller_selected", "disappeared", "reconnected",
            "read_clean", "no_budget_error", "no_enomem"]
    if expect_archive:
        keys.append("archive_marker_present")
    return keys


def effective_callers(callers, write_threads):
    """Keep exists-mode callers within the filled keyspace."""
    return min(callers, write_threads)


def controllers_ready(rows, expected_archive, *, expect_archive,
                      read_write=False):
    """True when the controllers needed for the load exist.

    With --expect-archive (head), wait for one controller per expected archive
    shard, plus the current controller for a read-write load. Without it
    (base), wait for at least two controllers for the old-generation fallback.
    """
    if not expect_archive:
        return len(rows) >= 2
    archive = sum(1 for row in rows if row["archive"])
    if archive < expected_archive:
        return False
    if read_write:
        return any(not row["archive"] for row in rows)
    return True


def _count_patterns(text, patterns):
    return {pattern: text.count(pattern) for pattern in patterns}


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


def _stop_paperclient_scopes():
    """Stop any paperclient scope owned by this harness process."""
    prefix = f"paperclient-{os.getpid()}-"
    try:
        result = subprocess.run(
            ["systemctl", "list-units", "--all", "--no-legend", "--plain",
             "paperclient-*"],
            capture_output=True, text=True, timeout=10)
    except Exception:
        return []
    stopped = []
    for line in result.stdout.splitlines():
        fields = line.split()
        if fields and fields[0].startswith(prefix):
            subprocess.run(["systemctl", "stop", fields[0]],
                           capture_output=True, text=True, timeout=10)
            stopped.append(fields[0])
    return stopped


def _disconnect_and_wait(selected, timeout):
    """Disconnect the selected controller and wait for its replacement.

    Starts `udevadm monitor` before writing `delete_controller`, waits for the
    selected controller's remove event, then for a controller with the same
    subsystem NQN to become readable (the kernel may reuse the name and
    cntlid). A fabrics controller's `subsysnqn` may not be readable at the
    `add` uevent, so pending controllers are re-read and the sysfs list is
    re-scanned until the deadline. Bounded by `timeout`; no fixed sleeps.
    """
    name = selected["controller"]
    subsys = selected["subsysnqn"]
    proc = subprocess.Popen(
        ["stdbuf", "-oL", "udevadm", "monitor", "--subsystem-match=nvme",
         "--kernel", "--property"],
        stdout=subprocess.PIPE, stderr=subprocess.DEVNULL, text=True)
    disappeared = False
    reconnected = None
    pending = set()
    try:
        # Wait for the monitor header so the remove event is not missed.
        header_deadline = time.monotonic() + 5
        while time.monotonic() < header_deadline:
            ready, _, _ = select.select(
                [proc.stdout], [], [],
                max(0.0, header_deadline - time.monotonic()))
            if not ready:
                break
            line = proc.stdout.readline()
            if not line:
                break
            if "monitor will print" in line:
                break
        path = Path("/sys/class/nvme") / name / "delete_controller"
        path.write_text("1\n")
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            if disappeared:
                for controller in list(pending):
                    row = _controller_row(controller)
                    if row is not None and row["subsysnqn"] == subsys:
                        reconnected = row
                        break
                if reconnected is None:
                    for row in _controller_rows():
                        if row["subsysnqn"] == subsys:
                            reconnected = row
                            break
                if reconnected is not None:
                    break
            remaining = max(0.0, deadline - time.monotonic())
            ready, _, _ = select.select([proc.stdout], [], [],
                                        min(remaining, 0.5))
            if not ready:
                continue
            line = proc.stdout.readline()
            if not line:
                break
            match = re.search(
                r"KERNEL\[[^\]]+\]\s+(remove|add|change)\s+(\S+)", line)
            if not match:
                continue
            action, devpath = match.group(1), match.group(2)
            controller = Path(devpath).name
            if action == "remove" and controller == name:
                disappeared = True
            elif action in ("add", "change") and disappeared:
                pending.add(controller)
    finally:
        proc.terminate()
        try:
            proc.wait(timeout=5)
        except subprocess.TimeoutExpired:
            proc.kill()
            proc.wait(timeout=5)
    return disappeared, reconnected, _controller_rows()


def run_kill(owner_binary, paper_binary, work_root, args, before_dmesg):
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
        "read_mode": "get+exists",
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
                args.small_seconds)
            paper_campaign.run_phase(
                controller, job, paper, argv,
                case_dir / f"small-{index:02d}" / "client.log", api,
                deadline=time.monotonic() + 300,
                db_label="tidehunter-distributed",
                owner_count=job.get("owner_count", 0))
        # Start the read workload in a background thread so the controller can
        # be disconnected while reads are in flight. The load uses `get` mode
        # so every hit value-checks the stored bytes; a second `exists` phase
        # after the kill detects missing keys (exists is an index lookup, so
        # it does not prove the archive bytes were read). Keep callers <=
        # write_threads so the exists asserted range stays in the filled
        # keyspace.
        callers = effective_callers(args.callers, paper["write_threads"])
        result["callers"] = callers
        workload = paper_campaign._parallel_workload("read", callers)
        workload["name"] = f"read-c{callers}"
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
                    deadline=time.monotonic() + max(30, args.phase_timeout - 30),
                    db_label="tidehunter-distributed",
                    owner_count=job.get("owner_count", 0),
                    read_fraction=1.0)
            except BaseException as exc:
                read_result["error"] = repr(exc)

        thread = threading.Thread(target=run_read, daemon=True)
        thread.start()
        # Wait for the read client to open, connect the controllers for the
        # expected archive shards and enter the measured window before
        # disconnecting one controller. The read-only open connects one
        # controller per archive shard; a read-write open also connects the
        # current-generation controller.
        expected_archive = blite_sweep._expected_archive_shards({
            "entries": args.entries, "value_size": paper["value_size"],
            "wal_file_bytes": args.wal_file_bytes})
        deadline = time.monotonic() + 120
        rows = []
        ready_timeout = False
        while time.monotonic() < deadline:
            rows = _controller_rows()
            try:
                text = read_log.read_text(errors="ignore")
            except OSError:
                text = ""
            if (controllers_ready(rows, expected_archive,
                                  expect_archive=args.expect_archive)
                    and "Starting mixed read/write test" in text):
                break
            if not thread.is_alive():
                break
            time.sleep(0.25)
        else:
            ready_timeout = True
        result["ready_timeout"] = ready_timeout
        selected, kind = _select_archive_controller(rows)
        result["controllers_before"] = rows
        result["selected_controller"] = selected
        result["selected_kind"] = kind
        disappeared = False
        reconnected = None
        if selected is not None:
            subsysnqn = selected["subsysnqn"]
            result["disconnect"] = {
                "controller": selected["controller"],
                "subsysnqn": subsysnqn,
                "time": time.monotonic(),
            }
            disappeared, reconnected, controllers_after = _disconnect_and_wait(
                selected, args.reconnect_timeout)
            result["controllers_after"] = controllers_after
            result["reconnect"] = {
                "disappeared": disappeared,
                "controller": reconnected,
                "reconnected": reconnected is not None,
            }
        thread.join(timeout=args.phase_timeout)
        if thread.is_alive():
            stopped = _stop_paperclient_scopes()
            thread.join(timeout=30)
            result["read_error"] = (
                "read phase did not finish within timeout; stopped scopes: "
                + ",".join(stopped))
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
                "owner_hit_ratio": phase.get("owner_hit_ratio"),
                "device_read_bytes": phase.get("device_read_bytes"),
            }
        # Post-kill exists phase: a missing key fails the phase.
        exists_workload = paper_campaign._parallel_workload("read", callers)
        exists_workload["name"] = f"exists-c{callers}"
        exists_workload["read_mode"] = "exists"
        exists_mixed = paper_campaign._mixed_arguments(paper, exists_workload)
        exists_argv = paper_campaign._client_argv(
            paper_binary, paper, exists_workload, db_path=coordinator,
            config_document=config_document, mixed=exists_mixed)
        try:
            exists_phase = paper_campaign.run_phase(
                controller, job, paper, exists_argv,
                case_dir / "exists" / "client.log", api,
                deadline=time.monotonic() + max(30, args.phase_timeout - 30),
                db_label="tidehunter-distributed",
                owner_count=job.get("owner_count", 0),
                read_fraction=1.0)
            result["exists_phase"] = {
                "ops_per_second": exists_phase.get("ops_per_second"),
                "clean_exit": exists_phase.get("clean_exit"),
            }
        except BaseException as exc:
            result["exists_error"] = repr(exc)
        logs = list(case_dir.rglob("*.log"))
        result["budget_errors"] = _scan_logs(logs, BUDGET_PATTERNS)
        result["enomem_errors"] = _scan_logs(logs, ENOMEM_PATTERNS)
        after_dmesg = _kernel_text()
        before_counts = _count_patterns(before_dmesg, ENOMEM_PATTERNS)
        after_counts = _count_patterns(after_dmesg, ENOMEM_PATTERNS)
        new_counts = {pattern: after_counts[pattern] - before_counts[pattern]
                      for pattern in ENOMEM_PATTERNS
                      if after_counts[pattern] > before_counts[pattern]}
        result["kernel_enomem_before"] = before_counts
        result["kernel_enomem_after"] = after_counts
        result["kernel_enomem_new"] = new_counts
        result["checks"] = {
            "controller_selected": selected is not None,
            "archive_marker_present": bool(selected and selected["archive"]),
            "disappeared": bool(disappeared),
            "reconnected": bool(reconnected is not None),
            "read_clean": ("read_error" not in result
                           and "exists_error" not in result),
            "no_budget_error": not result["budget_errors"],
            "no_enomem": not result["enomem_errors"] and not new_counts,
        }
    except BaseException as exc:
        result["error"] = repr(exc)
    finally:
        try:
            controller.stop_tide()
        finally:
            required = required_checks(args.expect_archive)
            failed = ("error" in result or "read_error" in result
                      or "exists_error" in result
                      or not all(result.get("checks", {}).get(key, False)
                                 for key in required))
            if not failed:
                shutil.rmtree(work, ignore_errors=True)
    return result


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--owner", type=Path, required=True)
    parser.add_argument("--paper", type=Path, required=True)
    parser.add_argument("--work", type=Path, default=Path("/var/lib/th-reh/ext4/blite-kill"))
    parser.add_argument("--output", type=Path, default=Path(blite_sweep.DEFAULT_OUTPUT))
    parser.add_argument("--entries", type=int, default=blite_sweep.DEFAULT_ENTRIES)
    parser.add_argument("--small-generations", type=int, default=20)
    parser.add_argument("--small-seconds", type=int, default=1)
    parser.add_argument("--measurement-seconds", type=int, default=5)
    parser.add_argument("--callers", type=int, default=4)
    parser.add_argument("--read-lanes", type=int, default=8)
    parser.add_argument("--wal-file-bytes", type=int, default=8 * 1024 * 1024)
    parser.add_argument("--reconnect-timeout", type=int, default=60)
    parser.add_argument("--phase-timeout", type=int, default=300)
    parser.add_argument("--expect-archive", action="store_true",
                        help="require an archive (sub-arch-) controller; use on the head binary")
    parser.add_argument("--host", choices=blite_sweep.HOSTS, default="desktop",
                        help="desktop requires the shared caps; gcp requires no limits")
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
        "host": args.host,
        "host_setup": blite_sweep.host_setup(),
        "kernel_before": before_kernel,
        "expect_archive": args.expect_archive,
        "complete": False,
    }
    try:
        blite_sweep.check_host_limits(result["host_setup"], args.host)
        result.update(run_kill(args.owner.resolve(), args.paper.resolve(),
                               args.work.resolve(), args, before_dmesg))
        if "error" in result:
            result["complete"] = False
        else:
            result["complete"] = all(result["checks"][key]
                                     for key in required_checks(args.expect_archive))
    except BaseException as exc:
        import traceback
        result["error"] = repr(exc)
        result["traceback"] = traceback.format_exc()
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
        "error": result.get("error"),
        "checks": result.get("checks"),
        "selected_kind": result.get("selected_kind"),
        "reconnect": result.get("reconnect"),
        "read_error": result.get("read_error"),
    }, sort_keys=True))
    return 0 if result["complete"] and result.get("kernel_no_new_bad") else 1


if __name__ == "__main__":
    sys.exit(main())
