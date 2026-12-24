#!/usr/bin/env python3
"""Guest-side transport decomposition for the performance campaign.

One subcommand per measurable floor, so the controller can record each result on
its own. A missing tool is a recorded `not_available` row, never a failure: the
campaign must not lose a cell because a diagnostic is absent. Every command
prints one JSON object on stdout and exits 0 after a recorded refusal.

Floors:
  probe          tool, kernel, nvmet and namespace inventory
  fabric-serve   start one perftest listener and detach it
  fabric-run     run the perftest client against a peer and parse the table
  fabric-stop    stop the listener and return its output
  fio            read-only direct fio against a namespace at two queue depths
  nvmet-start    start one bounded bpftrace nvmet service-time histogram
  nvmet-stop     stop it and return the histogram
"""
import argparse
import json
import os
import re
import shutil
import signal
import subprocess
import sys
import time
from pathlib import Path

MAX_OUTPUT = 131072
MAX_STATE_BYTES = 65536
PERFTEST_TOOLS = ("ib_read_lat", "ib_send_lat")


def _emit(value):
    sys.stdout.write(json.dumps(value, sort_keys=True) + "\n")
    return 0


def _tool(name):
    return shutil.which(name)


def _namespace_devices():
    """Every namespace with its controller transport; fabrics rows are the NVMe-oF ones."""
    rows = []
    for controller in sorted(Path("/sys/class/nvme").glob("nvme[0-9]*")):
        try:
            transport = (controller / "transport").read_text().strip() or "unknown"
        except OSError:
            transport = "unknown"
        for device in sorted(Path("/dev").glob(controller.name + "n[0-9]*")):
            if device.is_block_device() and re.fullmatch(r"nvme[0-9]+n[0-9]+", device.name):
                rows.append({"device": "/dev/" + device.name, "controller": controller.name,
                             "transport": transport})
    return rows


def _subsystems():
    root = Path("/sys/class/nvme-subsystem")
    if not root.is_dir():
        return []
    return sorted(item.name for item in root.iterdir() if item.name.startswith("nvme-subsys"))


def probe(_args):
    return _emit({
        "status": "completed",
        "tools": {name: _tool(name) for name in (*PERFTEST_TOOLS, "fio", "bpftrace", "nvme")},
        "kernel_release": os.uname().release,
        "nvmet_loaded": Path("/sys/module/nvmet").exists(),
        "kernel_btf_readable": os.access("/sys/kernel/btf/vmlinux", os.R_OK),
        "namespace_devices": _namespace_devices(),
        "subsystems": _subsystems(),
        "uids": {"uid": os.getuid(), "euid": os.geteuid()},
    })


def _state_root(args):
    root = Path(args.state_dir)
    root.mkdir(mode=0o700, parents=True, exist_ok=True)
    return root


def _serve_argv(args):
    return [args.tool, "-R", "-d", args.device, "-p", str(args.port),
            "-s", str(args.size), "-n", str(args.iterations)]


def fabric_serve(args):
    state = _state_root(args)
    binary = _tool(args.tool)
    if binary is None:
        return _emit({"status": "not_available", "reason": "perftest tool missing",
                      "tool": args.tool})
    out = (state / "server.out").open("wb")
    process = subprocess.Popen(_serve_argv(args), stdout=out, stderr=subprocess.STDOUT,
                               stdin=subprocess.DEVNULL, start_new_session=True)
    identity = None
    deadline = time.monotonic() + 10
    ready = False
    while time.monotonic() < deadline:
        if process.poll() is not None:
            break
        identity = _process_identity(process.pid)
        try:
            text = (state / "server.out").read_text(errors="replace")
        except OSError:
            text = ""
        if "Waiting for client" in text:
            ready = True
            break
        time.sleep(0.05)
    state_payload = {"pid": process.pid, "start": identity[1] if identity else None,
                     "argv": _serve_argv(args), "tool": args.tool, "port": args.port}
    (state / "server.json").write_text(json.dumps(state_payload, sort_keys=True))
    if process.poll() is not None:
        out.close()
        raw = ((state / "server.out").read_bytes() if (state / "server.out").is_file() else b"")
        return _emit({"status": "not_available", "reason": "listener exited at startup",
                      "tool": args.tool, "exit_status": process.returncode,
                      "output": raw[:4096].decode("utf-8", "replace")})
    if not ready:
        try:
            os.killpg(process.pid, signal.SIGKILL)
        except ProcessLookupError:
            pass
        return _emit({"status": "not_available", "reason": "listener readiness not observed",
                      "tool": args.tool, "pid": process.pid})
    if identity is None:
        try:
            os.killpg(process.pid, signal.SIGKILL)
        except ProcessLookupError:
            pass
        return _emit({"status": "not_available", "reason": "listener identity unreadable",
                      "tool": args.tool})
    return _emit({"status": "started", "tool": args.tool, "pid": process.pid,
                  "port": args.port, "device": args.device})


def _parse_perftest(text, size, iterations):
    """Read the generated latency table; mirrors floors.parse_perftest."""
    lines = text.splitlines()
    for index, line in enumerate(lines):
        if "#bytes" not in line or "#iterations" not in line:
            continue
        for row in lines[index + 1:]:
            fields = row.split()
            if len(fields) != 9:
                continue
            try:
                n, count = int(fields[0]), int(fields[1])
                values = [float(item) for item in fields[2:]]
            except ValueError:
                continue
            if n == size and count == iterations:
                low, high, median, average, stdev, p99, p999 = values
                return {"min": low, "max": high, "p50": median, "avg": average,
                        "stdev": stdev, "p99": p99, "p999": p999}
    raise ValueError("perftest table row missing")


def fabric_run(args):
    binary = _tool(args.tool)
    if binary is None:
        return _emit({"status": "not_available", "reason": "perftest tool missing",
                      "tool": args.tool})
    argv = _serve_argv(args) + [args.peer]
    try:
        process = subprocess.run(argv, capture_output=True, text=True,
                                 timeout=max(1, min(args.timeout, 120)))
    except (OSError, subprocess.SubprocessError) as failure:
        return _emit({"status": "failed", "tool": args.tool, "error": str(failure)[:2048],
                      "argv": argv})
    raw = (process.stdout or "") + (process.stderr or "")
    row = {"status": "completed" if process.returncode == 0 else "failed",
           "tool": args.tool, "argv": argv, "exit_status": process.returncode,
           "peer": args.peer, "size_bytes": args.size, "iterations": args.iterations,
           "latency_us": None, "raw_sha256": None, "raw_tail": raw[-4096:]}
    if process.returncode == 0:
        try:
            row["latency_us"] = _parse_perftest(raw, args.size, args.iterations)
        except ValueError as failure:
            row["status"] = "failed"
            row["error"] = str(failure)
    import hashlib
    row["raw_sha256"] = hashlib.sha256(raw.encode()).hexdigest()
    return _emit(row)


def fabric_stop(args):
    state = _state_root(args)
    path = state / "server.json"
    if not path.is_file():
        return _emit({"status": "not_available", "reason": "no listener state"})
    payload = json.loads(path.read_text()[:MAX_STATE_BYTES])
    pid = payload.get("pid")
    start = payload.get("start")
    if type(pid) is not int or pid <= 0 or type(start) is not int:
        return _emit({"status": "not_available", "reason": "unverified listener identity"})
    alive, confirmed = _signal_owned_group(pid, start)
    out_path = state / "server.out"
    raw = out_path.read_bytes()[:MAX_OUTPUT] if out_path.is_file() else b""
    if confirmed:
        path.unlink(missing_ok=True)
        out_path.unlink(missing_ok=True)
    return _emit({"status": "stopped" if confirmed else "failed",
                  "confirmed": confirmed, "alive": alive,
                  "output": raw.decode("utf-8", "replace")})


def _device_size(device):
    name = Path(device).name
    sectors = Path("/sys/block") / name / "size"
    if not sectors.is_file():
        raise ValueError("namespace size unavailable")
    return int(sectors.read_text().strip()) * 512


def fio(args):
    binary = _tool("fio")
    if binary is None:
        return _emit({"status": "not_available", "reason": "fio missing"})
    device = args.device
    if device is None:
        fabrics = [row["device"] for row in _namespace_devices()
                   if row["transport"] in ("rdma", "tcp", "fc")]
        if not fabrics:
            return _emit({"status": "not_available",
                          "reason": "no connected NVMe-oF namespace"})
        device = fabrics[0]
    if not Path(device).is_block_device():
        return _emit({"status": "not_available", "reason": "namespace is not a block device",
                      "device": device})
    try:
        size = _device_size(device)
    except (OSError, ValueError) as failure:
        return _emit({"status": "failed", "device": device, "error": str(failure)})
    rows = []
    for depth in (1, 16):
        argv = [binary, "--name=perf-diag", "--numjobs=1", "--output-format=json",
                "--readonly", "--direct=1", "--rw=randread", "--ioengine=io_uring",
                "--filename=" + device, "--bs=4096", "--iodepth=" + str(depth),
                "--time_based=1", "--runtime=" + str(args.seconds), "--size=" + str(size),
                "--thread=1"]
        try:
            process = subprocess.run(argv, capture_output=True, text=True,
                                     timeout=max(1, min(args.timeout, 120)))
        except (OSError, subprocess.SubprocessError) as failure:
            rows.append({"iodepth": depth, "status": "failed", "argv": argv,
                         "error": str(failure)[:2048]})
            continue
        row = {"iodepth": depth, "argv": argv, "exit_status": process.returncode,
               "status": "completed" if process.returncode == 0 else "failed",
               "device": device, "latency_us": None}
        if process.returncode == 0:
            try:
                document = json.loads(process.stdout)
                read = document["jobs"][0]["read"]
                latency = read.get("lat_ns") or read.get("clat_ns") or {}
                percentile = latency.get("percentile") or {}
                row["latency_us"] = {
                    "mean": latency.get("mean", 0) / 1000,
                    "p99": (percentile.get("99.000000") or 0) / 1000,
                    "p999": (percentile.get("99.900000") or 0) / 1000,
                    "iops": read.get("iops"),
                    "bytes": read.get("io_bytes"),
                }
            except (ValueError, KeyError, TypeError) as failure:
                row["status"] = "failed"
                row["error"] = str(failure)[:2048]
                row["raw_tail"] = (process.stdout or "")[-2048:]
        else:
            row["raw_tail"] = (process.stderr or "")[-2048:]
        rows.append(row)
    return _emit({"status": "completed", "device": device, "rows": rows})


def _process_identity(pid):
    """(state, start ticks) from /proc; `state` 'Z' means already dead."""
    try:
        fields = (Path("/proc") / str(pid) / "stat").read_text().split()
    except OSError:
        return None
    try:
        return fields[2], int(fields[21])
    except (IndexError, ValueError):
        return None


def _process_start(pid):
    ident = _process_identity(pid)
    return None if ident is None else ident[1]


def _owned_alive(pid, start):
    """True only while the recorded process identity is alive (not a zombie)."""
    ident = _process_identity(pid)
    return ident is not None and ident[1] == start and ident[0] != "Z"


def _signal_owned_group(pid, start):
    """Signal one process group only when the recorded identity still matches.

    Returns (alive, confirmed). A missing process, a zombie, or a reused PID is a
    confirmed exit of the process we started; never signal an unrelated group.
    """
    ident = _process_identity(pid)
    if ident is None or ident[1] != start or ident[0] == "Z":
        return False, True
    try:
        os.killpg(pid, signal.SIGTERM)
    except ProcessLookupError:
        return False, True
    deadline = time.monotonic() + 10
    while time.monotonic() < deadline:
        if not _owned_alive(pid, start):
            return False, True
        time.sleep(0.05)
    try:
        os.killpg(pid, signal.SIGKILL)
    except ProcessLookupError:
        return False, True
    deadline = time.monotonic() + 10
    while time.monotonic() < deadline:
        if not _owned_alive(pid, start):
            return False, True
        time.sleep(0.05)
    return True, False


NVME_TRACE_PROGRAM = (
    'kprobe:nvmet_file_execute_rw { @start[tid] = nsecs; } '
    'kretprobe:nvmet_file_execute_rw /@start[tid]/ '
    '{ @us = hist((nsecs - @start[tid]) / 1000); delete(@start[tid]); } '
    'interval:s:1 { print(@us); clear(@us); }'
)


def _trace_argv(binary, seconds):
    """The tracer command with an OS-enforced lifetime, not only a stop request."""
    bounded = [binary, "-e", NVME_TRACE_PROGRAM]
    timeout = _tool("timeout")
    if timeout is None:
        return bounded
    return [timeout, "--signal=KILL", str(seconds), *bounded]


def nvmet_start(args):
    state = _state_root(args)
    binary = _tool("bpftrace")
    if binary is None:
        return _emit({"status": "not_available", "reason": "bpftrace missing"})
    if not Path("/sys/module/nvmet").exists():
        return _emit({"status": "not_available", "reason": "nvmet module not loaded"})
    if not os.access("/sys/kernel/btf/vmlinux", os.R_OK):
        return _emit({"status": "not_available", "reason": "kernel BTF not readable"})
    if not 1 <= args.seconds <= 600:
        return _emit({"status": "failed", "reason": "trace lifetime out of bounds"})
    out = (state / "nvmet-trace.out").open("wb")
    argv = _trace_argv(binary, args.seconds)
    process = subprocess.Popen(argv, stdout=out, stderr=subprocess.STDOUT,
                               stdin=subprocess.DEVNULL, start_new_session=True)
    time.sleep(1)
    if process.poll() is not None:
        out.close()
        raw = (state / "nvmet-trace.out").read_bytes()[:4096].decode("utf-8", "replace")
        (state / "nvmet-trace.out").unlink(missing_ok=True)
        return _emit({"status": "not_available", "reason": "bpftrace exited at startup",
                      "output": raw})
    start = _process_start(process.pid)
    if start is None:
        try:
            os.killpg(process.pid, signal.SIGKILL)
        except ProcessLookupError:
            pass
        return _emit({"status": "not_available", "reason": "tracer identity unreadable"})
    (state / "trace.json").write_text(json.dumps(
        {"pid": process.pid, "start": start, "seconds": args.seconds, "argv": argv},
        sort_keys=True))
    return _emit({"status": "started", "pid": process.pid, "start": start,
                  "seconds": args.seconds, "bounded_by_timeout": _tool("timeout") is not None})


def nvmet_kill(args):
    """Signal the tracer recorded by this run, never an arbitrary pid."""
    state = _state_root(args)
    path = state / "trace.json"
    if not path.is_file():
        return _emit({"status": "not_available", "confirmed": True,
                      "reason": "no trace state"})
    try:
        payload = json.loads(path.read_text()[:MAX_STATE_BYTES])
    except (OSError, ValueError) as failure:
        return _emit({"status": "failed", "confirmed": False,
                      "reason": "unreadable trace state: " + type(failure).__name__})
    pid = payload.get("pid")
    start = payload.get("start")
    if type(pid) is not int or pid <= 0 or type(start) is not int:
        return _emit({"status": "not_available", "confirmed": True,
                      "reason": "unverified tracer identity"})
    alive, confirmed = _signal_owned_group(pid, start)
    if confirmed:
        path.unlink(missing_ok=True)
    return _emit({"status": "stopped" if confirmed else "failed",
                  "confirmed": confirmed, "alive": alive})


def nvmet_stop(args):
    state = _state_root(args)
    path = state / "trace.json"
    if not path.is_file():
        return _emit({"status": "not_available", "reason": "no trace state"})
    payload = json.loads(path.read_text()[:MAX_STATE_BYTES])
    pid = payload.get("pid")
    start = payload.get("start")
    if type(pid) is not int or pid <= 0 or type(start) is not int:
        return _emit({"status": "not_available", "reason": "unverified tracer identity"})
    alive, confirmed = _signal_owned_group(pid, start)
    out_path = state / "nvmet-trace.out"
    raw = out_path.read_bytes()[:MAX_OUTPUT] if out_path.is_file() else b""
    if confirmed:
        # An unconfirmed stop keeps the state so a retry can signal the same
        # identity; the OS lifetime still bounds a tracer that never answers.
        path.unlink(missing_ok=True)
        out_path.unlink(missing_ok=True)
    text = raw.decode("utf-8", "replace")
    return _emit({"status": "stopped" if confirmed else "failed",
                  "confirmed": confirmed, "alive": alive,
                  "histogram": text, "empty": text.strip() == ""})


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="command", required=True)
    commands.add_parser("probe")
    for name in ("fabric-serve", "fabric-run"):
        sub = commands.add_parser(name)
        sub.add_argument("--state-dir", required=True)
        sub.add_argument("--tool", choices=PERFTEST_TOOLS, required=True)
        sub.add_argument("--device", required=True)
        sub.add_argument("--port", type=int, required=True)
        sub.add_argument("--size", type=int, required=True)
        sub.add_argument("--iterations", type=int, required=True)
        sub.add_argument("--timeout", type=int, default=60)
        if name == "fabric-run":
            sub.add_argument("--peer", required=True)
    stop = commands.add_parser("fabric-stop")
    stop.add_argument("--state-dir", required=True)
    fio_parser = commands.add_parser("fio")
    fio_parser.add_argument("--device", default=None)
    fio_parser.add_argument("--seconds", type=int, default=2)
    fio_parser.add_argument("--timeout", type=int, default=60)
    for name in ("nvmet-start", "nvmet-stop"):
        sub = commands.add_parser(name)
        sub.add_argument("--state-dir", required=True)
        if name == "nvmet-start":
            sub.add_argument("--seconds", type=int, default=300)
    kill = commands.add_parser("nvmet-kill")
    kill.add_argument("--state-dir", required=True)
    args = parser.parse_args(argv)
    handler = {
        "probe": probe,
        "fabric-serve": fabric_serve,
        "fabric-run": fabric_run,
        "fabric-stop": fabric_stop,
        "fio": fio,
        "nvmet-start": nvmet_start,
        "nvmet-stop": nvmet_stop,
        "nvmet-kill": nvmet_kill,
    }[args.command]
    return handler(args)


if __name__ == "__main__":
    sys.exit(main())
