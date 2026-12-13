#!/usr/bin/env python3
"""NVMe-oF path floor and tracepoint probes for the W4 cloud window.

Two hosts, no engine on the data path:

* ``nvmeof_floor`` runs reviewed fio against one owner-connected namespace
  whose kernel target file is page-cache hot.  It sweeps QD, records the
  completion-latency distribution, and compares an interrupt queue with a
  polled queue (``--hipri=1`` plus ``nr_poll_queues``).
* ``nvmeof_stage_trace`` arms the host ``nvme`` and target ``nvmet``
  tracepoints for one bounded workload and parses per-host intervals.  Host and
  target clocks are never subtracted: each host reports its own span.

The module is pure Python and has no controller or guest dependency.  A caller
supplies one small execution context:

    ctx.run(role, argv, timeout) -> CompletedProcess-like (.returncode/.stdout)
    ctx.read_text(role, path) -> str
    ctx.workload(role, job) -> starts the bounded 4 KiB workload (fio or engine)

``run_floor_case`` and ``run_trace_case`` are the dispatch entry points.
"""

import json
import re
from decimal import Decimal, InvalidOperation

FLOOR_CASE_KIND = "nvmeof_floor"
TRACE_CASE_KIND = "nvmeof_stage_trace"
FLOOR_BLOCK_BYTES = 4096
FLOOR_QDS = (1, 4, 16)
POLL_QUEUES = (0, 1, 2, 4)
HOST_EVENTS = ("nvme_setup_cmd", "nvme_complete_rq")
TARGET_EVENTS = ("nvmet_req_init", "nvmet_req_complete")
TRACE_ROOTS = ("/sys/kernel/tracing", "/sys/kernel/debug/tracing")


def _uint(value, minimum=0, maximum=2**63 - 1):
    return type(value) is int and minimum <= value <= maximum


def validate_geometry(geometry):
    if not isinstance(geometry, dict) or set(geometry) != {"io_queues", "queue_size", "poll_queues"}:
        raise ValueError("queue_geometry requires io_queues, queue_size and poll_queues")
    io_queues = geometry["io_queues"]
    queue_size = geometry["queue_size"]
    poll_queues = geometry["poll_queues"]
    if not 1 <= io_queues <= 16:
        raise ValueError("io_queues must be 1..16")
    if not 16 <= queue_size <= 128:
        raise ValueError("queue_size must be 16..128")
    if poll_queues not in POLL_QUEUES:
        raise ValueError("poll_queues must be 0, 1, 2 or 4")
    return geometry


def validate_floor_job(job):
    """Admit one floor cell before any host is touched."""
    if not isinstance(job, dict) or job.get("case_kind") != FLOOR_CASE_KIND:
        raise ValueError("floor case_kind differs")
    for name in ("case_id", "backend"):
        if not isinstance(job.get(name), str) or not job[name]:
            raise ValueError("floor job requires " + name)
    if job.get("transport") not in ("rdma", "tcp"):
        raise ValueError("floor transport must be rdma or tcp")
    if not _uint(job.get("owner_index"), maximum=4):
        raise ValueError("owner_index must be 0..4")
    if job.get("io_mode") not in ("interrupt", "polled"):
        raise ValueError("io_mode must be interrupt or polled")
    geometry = validate_geometry(job.get("queue_geometry"))
    if (job["io_mode"] == "interrupt") != (geometry["poll_queues"] == 0):
        raise ValueError("interrupt mode needs poll_queues 0 and polled mode needs a poll queue")
    workload = job.get("workload")
    if not isinstance(workload, dict) or set(workload) != {
            "rw", "bs", "iodepth", "numjobs", "direct", "runtime_s", "ramp_s"}:
        raise ValueError("workload requires its exact fields")
    if workload["rw"] not in ("read", "write") or workload["bs"] != FLOOR_BLOCK_BYTES:
        raise ValueError("floor workload is 4 KiB read or write")
    if (not isinstance(workload["iodepth"], list) or not workload["iodepth"]
            or any(qd not in FLOOR_QDS for qd in workload["iodepth"])
            or len(set(workload["iodepth"])) != len(workload["iodepth"])):
        raise ValueError("iodepth must be a subset of 1, 4, 16")
    if (workload["numjobs"] != 1 or workload["direct"] is not True
            or not _uint(workload["runtime_s"], minimum=1, maximum=60)
            or not _uint(workload["ramp_s"], maximum=60)):
        raise ValueError("invalid floor workload dimensions")
    warm = job.get("warm")
    if not isinstance(warm, dict) or set(warm) != {"namespace_bytes"}:
        raise ValueError("warm requires namespace_bytes")
    if not _uint(warm["namespace_bytes"], minimum=FLOOR_BLOCK_BYTES):
        raise ValueError("namespace_bytes must be a positive integer block multiple")
    if not _uint(job.get("timeout_s"), minimum=60, maximum=600):
        raise ValueError("timeout_s must be 60..600")
    return job


def validate_trace_job(job):
    """Admit one tracepoint cell before any tracefs buffer is armed."""
    if not isinstance(job, dict) or job.get("case_kind") != TRACE_CASE_KIND:
        raise ValueError("trace case_kind differs")
    for name in ("case_id", "backend"):
        if not isinstance(job.get(name), str) or not job[name]:
            raise ValueError("trace job requires " + name)
    if job.get("transport") not in ("rdma", "tcp") or job.get("roles") != ["coordinator", "owner"]:
        raise ValueError("trace roles or transport differ")
    if not _uint(job.get("owner_index"), maximum=4):
        raise ValueError("owner_index must be 0..4")
    if job.get("io_mode") not in ("interrupt", "polled"):
        raise ValueError("io_mode must be interrupt or polled")
    geometry = validate_geometry(job.get("queue_geometry"))
    if (job["io_mode"] == "interrupt") != (geometry["poll_queues"] == 0):
        raise ValueError("interrupt mode needs poll_queues 0 and polled mode needs a poll queue")
    workload = job.get("workload")
    if not isinstance(workload, dict) or set(workload) != {
            "rw", "bs", "iodepth", "numjobs", "operations"}:
        raise ValueError("trace workload requires its exact fields")
    if (workload["rw"] not in ("read", "write") or workload["bs"] != FLOOR_BLOCK_BYTES
            or workload["iodepth"] not in FLOOR_QDS or workload["numjobs"] != 1
            or not _uint(workload["operations"], minimum=1, maximum=10**7)):
        raise ValueError("invalid trace workload dimensions")
    trace = job.get("trace")
    if (not isinstance(trace, dict) or set(trace) != {"buffer_kb", "clock", "window_s", "events"}
            or trace["clock"] != "mono"
            or not _uint(trace["buffer_kb"], minimum=256, maximum=262144)
            or not _uint(trace["window_s"], minimum=1, maximum=300)
            or not isinstance(trace["events"], list)
            or set(trace["events"]) != set(HOST_EVENTS) | set(TARGET_EVENTS)):
        raise ValueError("invalid trace dimensions")
    if not _uint(job.get("timeout_s"), minimum=60, maximum=900):
        raise ValueError("timeout_s must be 60..900")
    return job


def fio_argv(binary, target, workload, region_bytes, qd, hipri, runtime_s=None):
    """One reviewed 4 KiB fio point; no arbitrary fio options."""
    pattern = workload["rw"]
    if pattern not in ("read", "write") or target is None or not str(target).startswith("/dev/"):
        raise ValueError("fio point requires a namespace path and read or write")
    if qd not in FLOOR_QDS:
        raise ValueError("invalid fio queue depth")
    seconds = workload["runtime_s"] if runtime_s is None else runtime_s
    argv = [str(binary), f"--name=path-{pattern}", "--numjobs=1", "--output-format=json",
            "--direct=1", "--rw=rand" + pattern, "--ioengine=io_uring",
            "--filename=" + str(target), "--bs=" + str(FLOOR_BLOCK_BYTES),
            "--iodepth=" + str(qd), "--time_based=1", "--runtime=" + str(seconds),
            "--size=" + str(region_bytes), "--thread=1",
            "--percentile_list=50:90:99:99.9"]
    if hipri:
        argv.append("--hipri=1")
    if workload["ramp_s"]:
        argv.append("--ramp_time=" + str(workload["ramp_s"]))
    if pattern == "read":
        argv.append("--readonly")
    return argv


def _percentile(clat, name):
    # fio prints the option --percentile_list as the JSON member
    # "percentile" (singular) under clat_ns.
    values = clat.get("percentile")
    if not isinstance(values, dict):
        raise ValueError("fio output has no percentile list")
    value = values.get(name, values.get(name + "00000"))
    if value is None:
        for key, candidate in values.items():
            try:
                if Decimal(str(key)) == Decimal(name):
                    value = candidate
                    break
            except InvalidOperation:
                continue
    if type(value) not in (int, float):
        raise ValueError("fio percentile " + name + " is missing")
    return value


def parse_fio_point(raw, pattern, qd, seconds):
    """The latency distribution of one point, from fio's own JSON."""
    if pattern not in ("read", "write"):
        raise ValueError("invalid fio pattern")
    document = json.loads(raw)
    jobs = document.get("jobs")
    if not isinstance(jobs, list) or len(jobs) != 1:
        raise ValueError("fio output must carry one job")
    job = jobs[0]
    section = job.get(pattern)
    if not isinstance(section, dict):
        raise ValueError("fio output has no " + pattern + " section")
    clat = section.get("clat_ns")
    if not isinstance(clat, dict):
        raise ValueError("fio output has no completion latency")
    iops = section.get("iops")
    if type(iops) not in (int, float):
        raise ValueError("fio output has no IOPS")
    return {
        "queue_depth": qd,
        "pattern": pattern,
        "iops": round(float(iops), 3),
        "total_ios": int(section.get("total_ios", 0)),
        "mean_ns": round(float(clat.get("mean", 0)), 1),
        "p50_ns": round(float(_percentile(clat, "50")), 1),
        "p90_ns": round(float(_percentile(clat, "90")), 1),
        "p99_ns": round(float(_percentile(clat, "99")), 1),
        "p999_ns": round(float(_percentile(clat, "99.9")), 1),
        "min_ns": clat.get("min"),
        "max_ns": clat.get("max"),
        "runtime_s": seconds,
    }


def run_floor_case(job, ctx):
    """Dispatch entry: sweep QD on one connected namespace and return the rows."""
    validate_floor_job(job)
    workload = job["workload"]
    binary = ctx.fio_binary()
    target = ctx.namespace_path(job["owner_index"])
    points = []
    for qd in workload["iodepth"]:
        hipri = job["io_mode"] == "polled"
        argv = fio_argv(binary, target, workload, job["warm"]["namespace_bytes"], qd, hipri)
        remaining = job["timeout_s"] - 15
        if remaining < workload["runtime_s"] + workload["ramp_s"] + 2:
            raise ValueError("floor cell has no runtime left")
        completed = ctx.run("coordinator", argv, timeout=remaining)
        if completed.returncode != 0:
            raise RuntimeError(f"fio failed at QD {qd}: {completed.stderr[-2048:]!r}")
        points.append(parse_fio_point(completed.stdout, workload["rw"], qd,
                                      workload["runtime_s"]))
    return {
        "schema": 1,
        "case_id": job["case_id"],
        "kind": FLOOR_CASE_KIND,
        "owner_index": job["owner_index"],
        "io_mode": job["io_mode"],
        "queue_geometry": job["queue_geometry"],
        "workload": workload,
        "points": points,
        "target_page_cache": "buffered_file_page_cache",
    }


FILTER_ALLOWED = set("abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789_ .\"=!<>&|()-")


def _check_filter(expression):
    if not isinstance(expression, str) or not expression or len(expression) > 256:
        raise ValueError("trace filter must be a short string")
    if any(char not in FILTER_ALLOWED for char in expression):
        raise ValueError("trace filter has an unsafe character")
    return expression


def trace_arm_shell(buffer_kb, filters=None):
    """Shell snippet for the coordinator and owner guest; no quoting surprises.

    ``filters`` maps ``group/event`` to a kernel trace event filter, for example
    ``{"nvme/nvme_setup_cmd": 'ctrl_id == 1'}``.  A filter bounds the buffer to
    this cell's controller and keeps another host workload out of the trace.
    """
    filters = filters or {}
    known = {group + "/" + event for group, event in
             (("nvme", "nvme_setup_cmd"), ("nvme", "nvme_complete_rq"),
              ("nvmet", "nvmet_req_init"), ("nvmet", "nvmet_req_complete"))}
    writes = []
    for name, expression in filters.items():
        if name not in known:
            raise ValueError("unknown trace filter event")
        writes.append(f'[ -f "$root/events/{name}/enable" ] && echo \'{_check_filter(expression)}\' > "$root/events/{name}/filter"')
    set_filters = "\n    ".join(writes)
    prior = "/run/tidehunter-trace-prior"
    return f"""
mkdir -p /sys/kernel/tracing
if [ ! -d /sys/kernel/tracing/events ]; then
  mount -t tracefs tracefs /sys/kernel/tracing 2>/dev/null || true
fi
for root in {' '.join(TRACE_ROOTS)}; do
  if [ -d "$root/events" ]; then
    if [ ! -f "{prior}/root" ]; then
      mkdir -p "{prior}"
      echo "$root" > "{prior}/root"
      cat "$root/tracing_on" > "{prior}/tracing_on" 2>/dev/null || true
      cat "$root/trace_clock" > "{prior}/trace_clock" 2>/dev/null || true
      cat "$root/buffer_size_kb" > "{prior}/buffer_size_kb" 2>/dev/null || true
      for event in nvme/nvme_setup_cmd nvme/nvme_complete_rq \
                   nvmet/nvmet_req_init nvmet/nvmet_req_complete; do
        tag=$(printf %s "$event" | tr / _)
        cat "$root/events/$event/enable" > "{prior}/$tag.enable" 2>/dev/null || true
        cat "$root/events/$event/filter" > "{prior}/$tag.filter" 2>/dev/null || true
      done
    fi
    echo 0 > "$root/tracing_on"
    echo mono > "$root/trace_clock"
    echo {int(buffer_kb)} > "$root/buffer_size_kb"
    : > "$root/trace"
    if [ -d "$root/events/nvme" ]; then
      {set_filters or ":"}
    fi
    for event in nvme/nvme_setup_cmd nvme/nvme_complete_rq \
                 nvmet/nvmet_req_init nvmet/nvmet_req_complete; do
      if [ -f "$root/events/$event/enable" ]; then echo 1 > "$root/events/$event/enable"; fi
    done
    echo 1 > "$root/tracing_on"
    echo "$root"
    exit 0
  fi
done
echo "tracefs unavailable" >&2
exit 1
"""


def trace_collect_shell():
    prior = "/run/tidehunter-trace-prior"
    return f"""
for root in {' '.join(TRACE_ROOTS)}; do
  if [ -d "$root/events" ]; then
    echo 0 > "$root/tracing_on"
    cat "$root/trace"
    for event in nvme/nvme_setup_cmd nvme/nvme_complete_rq \
                 nvmet/nvmet_req_init nvmet/nvmet_req_complete; do
      if [ -f "$root/events/$event/enable" ]; then echo 0 > "$root/events/$event/enable"; fi
      if [ -f "$root/events/$event/filter" ]; then echo 0 > "$root/events/$event/filter"; fi
    done
    if [ -f "{prior}/root" ] && [ "$(cat "{prior}/root")" = "$root" ]; then
      for event in nvme/nvme_setup_cmd nvme/nvme_complete_rq \
                   nvmet/nvmet_req_init nvmet/nvmet_req_complete; do
        tag=$(printf %s "$event" | tr / _)
        if [ -f "{prior}/$tag.enable" ]; then cat "{prior}/$tag.enable" > "$root/events/$event/enable"; fi
        if [ -f "{prior}/$tag.filter" ]; then cat "{prior}/$tag.filter" > "$root/events/$event/filter"; fi
      done
      cat "{prior}/tracing_on" > "$root/tracing_on" 2>/dev/null || true
      cat "{prior}/trace_clock" > "$root/trace_clock" 2>/dev/null || true
      cat "{prior}/buffer_size_kb" > "$root/buffer_size_kb" 2>/dev/null || true
      rm -rf "{prior}"
    fi
    exit 0
  fi
done
echo "tracefs unavailable" >&2
exit 1
"""


TRACE_LINE = re.compile(
    r"^\s*(?P<comm>[^\s]+)-(?P<pid>\d+)\s+\[(?P<cpu>\d+)\]\s+(?P<flags>\S+)\s+"
    r"(?P<ts>\d+\.\d+):\s+(?P<event>[a-z0-9_]+):\s+(?P<body>.*)$")


def _ns(stamp):
    return int(Decimal(stamp) * Decimal(1_000_000_000))


def _field(body, name):
    match = re.search(r"\b" + name + r"=(\d+)", body)
    return int(match.group(1)) if match else None


def _opcode(body):
    match = re.search(r"cmd=\((?:nvme_cmd_)?([a-z_]+)", body)
    return match.group(1) if match else None


def parse_trace(text):
    """Per-host request intervals from one host's ``trace`` text.

    The parser never subtracts timestamps from another host.  Each interval
    carries both endpoints in its own host clock; a host/target pair is named
    ``pair_id`` only when the same queue and command id appear once on each
    side in the window, and still no cross-host duration is computed.
    """
    host = {}
    target = {}
    errors = []
    for line in text.splitlines():
        match = TRACE_LINE.match(line)
        if not match:
            continue
        event = match.group("event")
        if event not in HOST_EVENTS + TARGET_EVENTS:
            continue
        body = match.group("body")
        controller = re.match(r"\s*(nvme\d+|nvmet\d+):", body)
        row = {
            "comm": match.group("comm"),
            "pid": int(match.group("pid")),
            "cpu": int(match.group("cpu")),
            "flags": match.group("flags"),
            "ts_ns": _ns(match.group("ts")),
            "event": event,
            "qid": _field(body, "qid"),
            "cmdid": _field(body, "cmdid"),
            "nsid": _field(body, "nsid"),
            "opcode": _opcode(body),
            "controller": controller.group(1) if controller else None,
            "status": re.search(r"status=(\S+)", body).group(1)
            if re.search(r"status=(\S+)", body) else None,
        }
        if row["qid"] is None or row["cmdid"] is None:
            errors.append({"line": line[:256], "reason": "missing qid or cmdid"})
            continue
        if event in ("nvme_complete_rq", "nvmet_req_complete") and row["opcode"] is None:
            # Completion events do not print the opcode; the opening event does.
            row["opcode"] = None
        key = (row["qid"], row["cmdid"])
        if event in ("nvme_setup_cmd", "nvmet_req_init"):
            bucket = host if event == "nvme_setup_cmd" else target
            bucket.setdefault(key, []).append(row)
        else:
            bucket = host if event == "nvme_complete_rq" else target
            pending = bucket.get(key)
            if not pending:
                errors.append({"line": line[:256], "reason": "completion without a submit"})
                continue
            start = pending.pop(0)
            interval = {
                "qid": key[0],
                "cmdid": key[1],
                "nsid": start["nsid"],
                "opcode": start["opcode"],
                "controller": start["controller"],
                "comm_submit": start["comm"],
                "pid_submit": start["pid"],
                "cpu_submit": start["cpu"],
                "flags_submit": start["flags"],
                "comm_complete": row["comm"],
                "pid_complete": row["pid"],
                "cpu_complete": row["cpu"],
                "flags_complete": row["flags"],
                "start_ns": start["ts_ns"],
                "end_ns": row["ts_ns"],
                "service_ns": row["ts_ns"] - start["ts_ns"],
                "status": row["status"],
            }
            entry = host if event == "nvme_complete_rq" else target
            entry.setdefault("intervals", []).append(interval)
    host_intervals = host.get("intervals", [])
    target_intervals = target.get("intervals", [])

    def summary(intervals):
        by_qid = {}
        for row in intervals:
            by_qid[row["qid"]] = by_qid.get(row["qid"], 0) + 1
        return {
            "intervals": intervals,
            "count": len(intervals),
            "by_qid": dict(sorted(by_qid.items())),
            # Task context means the trace flags carry neither hardirq nor
            # softirq; a polled CQ can only complete in the task that polls.
            "task_context": sum(1 for row in intervals
                                if row["flags_complete"] == "....."),
        }

    return {
        "schema": 1,
        "clock": "mono",
        "clock_domain": "per host; no cross-host subtraction",
        "host": summary(host_intervals),
        "target": summary(target_intervals),
        "errors": errors[:256],
    }


def run_trace_case(job, ctx):
    """Dispatch entry: arm, run one bounded workload per role, collect, parse."""
    validate_trace_job(job)
    text_by_role = {}
    for role in ("coordinator", "owner"):
        filters = ctx.trace_filters(role) if hasattr(ctx, "trace_filters") else None
        completed = ctx.run(role, ["sh", "-c", trace_arm_shell(job["trace"]["buffer_kb"], filters)],
                            timeout=30)
        if completed.returncode != 0:
            raise RuntimeError(f"trace arm failed on {role}: {completed.stderr[-1024:]!r}")
    try:
        # The owner only serves the coordinator's workload; it runs no client.
        ctx.workload("coordinator", job)
    finally:
        for role in ("coordinator", "owner"):
            completed = ctx.run(role, ["sh", "-c", trace_collect_shell()],
                                timeout=60)
            text_by_role[role] = completed.stdout if completed.returncode == 0 else ""
    parsed = {role: parse_trace(text) for role, text in text_by_role.items()}
    return {
        "schema": 1,
        "case_id": job["case_id"],
        "kind": TRACE_CASE_KIND,
        "owner_index": job["owner_index"],
        "io_mode": job["io_mode"],
        "queue_geometry": job["queue_geometry"],
        "workload": job["workload"],
        "parsed": parsed,
        "raw": {role: text for role, text in text_by_role.items()},
    }
