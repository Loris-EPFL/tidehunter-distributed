#!/usr/bin/env python3
"""The next-fleet campaign report: collect, check, tables, plots, LaTeX.

    next_fleet_report.py --package-manifest package/manifest.json \\
        --round r1=OUT1 [--round r2=OUT2] [--round r3=OUT3] --out report/
    next_fleet_report.py --empty --out report/

The first round is one full set of the six windows. A row of it is "clear" when
the difference between the arms is larger than twice the run-to-run noise of its
cell type (`next_fleet_noise.json`), "close" when not, and "suspicious" when it
is implausible. The close or suspicious rows that carry a claim of the paper are
the repeat list, printed with its hours and cost; a later round holds exactly the
cells of that list, each with the listed or all of its workloads. A round's
directories hold the case evidence, either the controller's case directories or
its `case-checkpoints/*.tar.gz`. `--rehearsal` reads a desktop rehearsal instead
of a cloud campaign. `--empty` writes the report with every table in place and no
value.

The report refuses to write any number when a cell is missing or unexpected, a
workload is absent without a recorded skip, a binary is not the package's, or
the two arms of a pair did not run matched settings.
"""
from __future__ import annotations

import argparse
import json
import math
from pathlib import Path
import re
import statistics
import sys
import tarfile
import tempfile

HERE = Path(__file__).resolve().parent
for _extra in (HERE, HERE.parent / "gcp-rdma"):
    if str(_extra) not in sys.path:
        sys.path.append(str(_extra))

import fabric_counters
import matched_settings
import next_fleet_campaign as campaign

SKELETON = HERE / "next_fleet_report_template.md"
NOISE = HERE / "next_fleet_noise.json"
MAX_ROUNDS = 3
NOT_MEASURED = "not measured"
# (distributed selection, native selection, value size) of each comparison.
PAIRS = ((campaign.W1A, campaign.W3A, 4096), (campaign.W1A, campaign.W3A, 16384),
         (campaign.W1B, campaign.W3B, 1024), (campaign.W2, campaign.W2N, None))
NATIVE = (campaign.W3A, campaign.W3B, campaign.W2N)
RESTORE = (campaign.W2, campaign.W2N)
CELL_NAMES = {(campaign.W1A, 4096): "4 KiB", (campaign.W1A, 16384): "16 KiB",
              (campaign.W1B, 1024): "1 KiB", (campaign.W2, None): "restore"}

# key, table title, unit
PAPER_TABLES = (
    ("throughput", "Throughput", "operations/s"),
    ("p50", "Latency p50", "us"),
    ("p99", "Latency p99", "us"),
    ("p999", "Latency p99.9", "us"),
    ("cpu_total", "CPU per operation, coordinator and owners", "us"),
    ("cpu_coordinator", "CPU per operation, coordinator process", "us"),
    ("memory_client", "Coordinator (or single node) peak anonymous memory", "MiB"),
    ("memory_owner", "Owner process anonymous memory, largest owner", "MiB"),
    ("engine_bytes", "Engine storage bytes written per user byte", "ratio"),
    ("device_bytes", "Block device bytes written per user byte", "ratio"),
    ("fabric_write", "Payload bytes over the fabric written, from the engine, per operation", "B"),
    ("fabric_read", "Payload bytes over the fabric read, from the engine, per operation", "B"),
    ("fabric_requests", "Requests over the fabric per operation, from the engine", "requests"),
    ("netdev", "Cross-check: coordinator RDMA interface bytes per operation", "B"),
    ("irdma", "Cross-check: coordinator irdma operations per operation", "operations"),
    ("in_rdma_reads_per_write",
     "RDMA READs the owners sent the coordinator per written value (0: all in capsule)",
     "operations"),
)
RESTORE_TABLES = (
    ("restore_s", "Restore time", "s"),
    ("ingest_s", "Restore: object ingest", "s"),
    ("backfill_s", "Restore: backfill", "s"),
    ("verify_s", "Restore: strict verification", "s"),
    ("cpu_s", "Restore CPU time, restore tool and owners", "s"),
    ("tool_cpu_s", "Restore CPU time, restore tool", "s"),
    ("tool_rss", "Restore tool peak memory", "MiB"),
    ("owner_rss", "Owner process anonymous memory, largest owner", "MiB"),
    ("device_written", "Block device bytes written, all hosts, whole case", "GB"),
    ("netdev_gb", "Cross-check: coordinator RDMA interface bytes, restore", "GB"),
)
FIGURES = ("throughput", "p99", "cpu_total", "restore_s")
# The rows the paper claims something from, and the metrics each claim states:
# latency at one caller, throughput under concurrency, both medians and the tail
# of reads at sixteen callers.
_LATENCY = ("p50", "p99")
_RATE = ("throughput",)
CLAIMS = {
    "read-c1": _LATENCY, "write-c1": _LATENCY, "read-batch-k16-c1": _LATENCY,
    "read-c4": ("throughput", "p50"), "read-c8": ("throughput", "p50"),
    "read-c16": ("throughput", "p50", "p99"), "write-c8": _RATE, "write-c16": _RATE,
    "mix50-c8": _RATE, "mix50-c16": _RATE, "write-batch-k16-c16": _RATE,
    "read-batch-k16-c16": _RATE, "sweep-read-c64": _RATE, "sweep-read-c256": _RATE,
    "sweep-write-c64": _RATE, "restore": ("restore_s",),
}
NOISE_METRICS = ("throughput", "p50", "p99", "p999", "restore_s", "ingest_s", "verify_s")
# Minutes measured on 21 December, for the hours and cost of the repeat list.
HOSTS = {"distributed": 6, "single node": 1}
USD_PER_HOST_HOUR = 4.03
RESTORE_MINUTES = {"distributed": 91.5, "single node": 70.6}
WINDOW_MINUTES = {"distributed": 15.4, "single node": 8.0}
FILL_MINUTES = {"distributed": {1024: 50.1, 4096: 16.7, 16384: 6.2},
                "single node": {1024: 7.7, 4096: 5.5, 16384: 4.9}}
PHASE_MINUTES = {
    "distributed": {"read": 2.8, "write": 3.0, "mix50": 3.4, "write-batch": 4.3,
                    "read-batch": 2.9},
    "single node": {"read": 3.0, "write": 3.5, "mix50": 4.0, "write-batch": 4.5,
                    "read-batch": 4.5},
}


class ReportError(Exception):
    """The evidence cannot support the report."""


def _require(condition, message):
    if not condition:
        raise ReportError(message)


def _json(path):
    return json.loads(Path(path).read_text())


def definitions(rehearsal):
    """`{(selection, value_size): job}` of the cells one round must hold."""
    if rehearsal:
        import desktop_next_fleet_rehearsal as desktop
        jobs = desktop.rehearsal_jobs() + [
            {"selection": name, "value_size": None, "case_id": case_id}
            for name, case_id in desktop.RESTORE_CASE_IDS.items()]
    else:
        jobs = [job for selection in campaign.SELECTIONS
                for job in campaign.fleet_cells(selection) if not job.get("probe")]
    return {(job["selection"], None if job["selection"] in RESTORE
             else job["value_size"]): job for job in jobs}


def _case_directories(root, scratch):
    """Every case directory under `root`, checkpoint archives unpacked."""
    root = Path(root)
    _require(root.is_dir(), f"round directory {root} does not exist")
    for archive in sorted(root.rglob("case-checkpoints/*.tar.gz")):
        target = scratch / str(len(list(scratch.iterdir())))
        with tarfile.open(archive) as bundle:
            bundle.extractall(target, filter="data")
        yield target
    for receipt in sorted(root.rglob("receipt.json")):
        job = _json(receipt).get("job")
        if isinstance(job, dict) and "selection" in job:
            yield receipt.parent


def _with_archived_rows(wanted, job):
    """`wanted` with the polled read rows that an archived cell's own job states,
    at their place. NVMe-oF polling was removed, so no current cell has them.
    """
    rows = list(wanted["paper"]["workloads"])
    names = {row["name"] for row in rows}
    for index, row in enumerate(job["paper"]["workloads"]):
        if row.get("live_poll_queues") is not None and row["name"] not in names:
            rows.insert(index, row)
    return {**wanted, "paper": {**wanted["paper"], "workloads": rows}}


def load_round(directories, expected, scratch, plan=None):
    """The cases of one round, exactly the expected cells.

    A cell with archived polled rows adds them to its entry of `expected`.
    """
    cells = {}
    for root in directories:
        for directory in _case_directories(root, scratch):
            receipt = _json(directory / "receipt.json")
            job = receipt["job"]
            if job.get("probe"):
                continue
            selection = job["selection"]
            key = (selection, None if selection in RESTORE else job["value_size"])
            _require(key in expected, f"unexpected cell {key} in {directory}")
            _require(key not in cells, f"two copies of cell {key}: {directory}")
            _require(receipt.get("status") == "completed",
                     f"cell {key} did not complete: {receipt.get('error')}")
            case = {"dir": directory, "receipt": receipt, "job": job, "key": key}
            if selection not in RESTORE:
                case["result"] = _json(directory / "paper_result.json")
                expected[key] = _with_archived_rows(expected[key], job)
                _check_workloads(case, expected[key], plan and plan[key]["phases"])
            cells[key] = case
    return cells


def _check_workloads(case, job, planned):
    """The cell ran or recorded skipping all its workloads, or all planned ones."""
    wanted = [row["name"] for row in job["paper"]["workloads"]]
    ran = [phase["workload"]["name"] for phase in case["result"]["phases"]]
    skipped = [row["name"] for row in case["result"].get("skipped_workloads", ())]
    if planned and sorted(ran + skipped) == sorted(planned):
        return
    _require(sorted(ran + skipped) == sorted(wanted),
             f"cell {case['key']}: workloads differ; missing "
             f"{sorted(set(wanted) - set(ran) - set(skipped))}, unexpected "
             f"{sorted(set(ran + skipped) - set(wanted))}")


def check_binaries(rounds, manifest, tool_receipts):
    """Every case ran the package's binaries; returns the two commits."""
    files = manifest["files"]
    engine = manifest["sui_tool_engine"]["tools"]["sui-tool"]["embedded_commit"]
    admitted = {row["sha256"] for row in tool_receipts if row["engine_commit"] == engine}
    for name, cells in rounds.items():
        for key, case in cells.items():
            receipt = case["receipt"]
            label = f"round {name} cell {key}"
            if key[0] in RESTORE:
                tool = "sui-tool-native" if key[0] == campaign.W2N else "sui-tool"
                _require(receipt["binary_sha256"] == files["runtime/bin/kv-research"]["sha256"],
                         f"{label}: kv-research is not the package's")
                sha = receipt["sui_tool_sha256"]
                _require(sha == files["runtime/bin/" + tool]["sha256"] or sha in admitted,
                         f"{label}: {tool} is not the package's")
            else:
                # The desktop harness records the SHA-256 in this field.
                _require(receipt["binary_blake2b512"]
                         in (files["runtime/bin/kv-research"]["blake2b512"],
                             files["runtime/bin/kv-research"]["sha256"]),
                         f"{label}: kv-research is not the package's")
                _require(case["result"]["binary_sha256"]
                         == files["runtime/bin/paper-benchmark"]["sha256"],
                         f"{label}: paper-benchmark is not the package's")
    return {"package revision": manifest["revision"], "engine commit": engine}


def _phase_evidence(case):
    """Relative settings evidence paths of one case."""
    if case["key"][0] in RESTORE:
        return {path.relative_to(case["dir"]).as_posix()
                for path in case["dir"].glob("effective-settings/*.json")}
    return {path.relative_to(case["dir"]).as_posix()
            for path in case["dir"].rglob("effective-settings.json")}


def check_settings(rounds, rehearsal):
    """Every phase both arms ran used matched settings; returns the count."""
    compared = []
    for name, cells in rounds.items():
        for dist_selection, native_selection, size in PAIRS:
            dist = cells.get((dist_selection, size))
            native = cells.get((native_selection, size))
            if dist is None or native is None:
                continue
            if rehearsal:
                profile = "desktop_sui_rehearsal" if size is None else "desktop_rehearsal"
            else:
                profile = matched_settings.profile_for_window(dist_selection)
            if size is not None:
                try:
                    matched_settings.compare_arm_jobs(native["job"], dist["job"])
                except matched_settings.MatchedSettingsError as error:
                    raise ReportError(f"round {name} {CELL_NAMES[(dist_selection, size)]}: "
                                      f"{error}") from error
            both = sorted(_phase_evidence(dist) & _phase_evidence(native))
            _require(both, f"round {name}: no settings evidence for {dist_selection} {size}")
            for relative in both:
                try:
                    matched_settings.compare_phase_files(
                        native["dir"] / relative, dist["dir"] / relative, profile)
                except matched_settings.MatchedSettingsError as error:
                    raise ReportError(f"round {name} {CELL_NAMES[(dist_selection, size)]} "
                                      f"{relative}: {error}") from error
                compared.append((name, dist_selection, size, relative))
    return compared


def _owner_cpu_ns(before, after):
    """Summed owner CPU of one phase, or None unless every owner has both."""
    if not before or len(before) != len(after):
        return None
    total = 0
    for first, second in zip(before, after):
        a, b = first.get("cpu_usage_nsec"), second.get("cpu_usage_nsec")
        if a is None or b is None or b < a:
            return None
        total += b - a
    return total


def _coordinator_fabric(between):
    if not between:
        return {}
    totals, _ = fabric_counters.delta(between["before"].get("coordinator_fabric"),
                                      between["after"].get("coordinator_fabric"))
    return totals


def _ratio(numerator, denominator):
    if numerator is None or not denominator:
        return None
    return numerator / denominator


def _sum(values):
    return None if any(value is None for value in values) else sum(values)


def paper_values(case):
    """`{workload: {metric: value or None}}` of one paper cell."""
    native = case["key"][0] in NATIVE
    owners_rss = {}
    for path in case["dir"].rglob("owners-after.json"):
        rows = [row.get("rss_anon_bytes") for row in _json(path)["owners"]]
        owners_rss[path.parent.name] = [row for row in rows if row is not None]
    values = {}
    for phase in case["result"]["phases"]:
        name = phase["workload"]["name"]
        ops = phase["raw_phase"]["ops"]
        latency = phase.get("latency_micros") or {}
        io = phase.get("engine_io")
        between = phase.get("between_phase")
        written = phase.get("value_bytes_written")
        cpu = phase.get("cpu_seconds")
        row = {
            "throughput": phase.get("ops_per_second"),
            "p50": latency.get("p50"), "p99": latency.get("p99"), "p999": latency.get("p99.9"),
            "cpu_coordinator": _ratio(None if cpu is None else cpu * 1e6, ops),
            "memory_client": _ratio(phase.get("client_peak_rss_anon_kib"), 1024),
            "device_bytes": _ratio(phase.get("device_write_bytes"), written) if written else None,
        }
        owner_ns = 0 if native else (
            _owner_cpu_ns(between["before"]["owners"], between["after"]["owners"])
            if between else None)
        row["cpu_total"] = (None if owner_ns is None or cpu is None
                            else (cpu * 1e6 + owner_ns / 1e3) / ops)
        rss = owners_rss.get(name, []) + [
            sample["rss_anon_bytes"] for sample in phase.get("owner_anon_samples") or []
            if "rss_anon_bytes" in sample]
        row["memory_owner"] = None if native or not rss else max(rss) / 2**20
        io = io or {}
        if written:
            # The distributed adapter counts the logical record bytes under the
            # local WAL counter; only the fabric bytes are written.
            part = "local_wal_write_bytes" if native else "fabric_write_bytes"
            row["engine_bytes"] = _ratio(io.get(part), written)
        else:
            row["engine_bytes"] = None
        if native:
            row.update(fabric_write=0, fabric_read=0, fabric_requests=0)
        else:
            row["fabric_write"] = _ratio(io.get("fabric_write_bytes"), ops)
            row["fabric_read"] = _ratio(_sum([io.get("fabric_read_bytes"),
                                              io.get("fabric_recovery_read_bytes")]), ops)
            row["fabric_requests"] = _ratio(_sum([io.get(field) for field in (
                "fabric_write_requests", "fabric_read_requests", "fabric_control_requests",
                "fabric_lease_exchanges", "fabric_adoption_async_exchanges",
                "fabric_adoption_sync_exchanges")]), ops)
        wire = {} if native else _coordinator_fabric(between)
        row["netdev"] = 0 if native else _ratio(
            _sum([wire.get("tx_bytes"), wire.get("rx_bytes")]), ops)
        row["irdma"] = 0 if native else _ratio(
            _sum([wire.get(field) for field in fabric_counters.IRDMA if field.startswith("Out")]), ops)
        row["in_rdma_reads_per_write"] = (None if native or not written else _ratio(
            wire.get("InRdmaReads"), written / case["job"]["value_size"]))
        row["_netdev_check"] = (None if native or not written else
                                (wire.get("tx_bytes"), io.get("fabric_write_bytes")))
        row["_sampling"] = (between is not None, phase.get("engine_io") is not None)
        values[name] = row
    return values


def _first_event(events, name):
    return next((row["elapsed_s"] for row in events if row["name"] == name), None)


def _span(events, start, end):
    a, b = _first_event(events, start), _first_event(events, end)
    return None if a is None or b is None else b - a


def _device_written(directory):
    """Bytes the data devices of every host wrote between case start and end."""
    total = 0
    starts = sorted(directory.glob("case-host-*-start.json"))
    if not starts:
        return None
    for start in starts:
        end = start.with_name(start.name.replace("-start", "-end"))
        if not end.is_file():
            return None
        rows = []
        for path in (start, end):
            lines = _json(path).get("diskstats_data") or []
            if not lines:
                return None
            rows.append(sum(int(line.split()[9]) for line in lines))
        total += (rows[1] - rows[0]) * 512
    return total


def restore_values(case):
    """`{metric: value or None}` of one restore cell."""
    native = case["key"][0] == campaign.W2N
    receipt, directory = case["receipt"], case["dir"]
    events = _json(directory / "phase-events.json")
    samples = _json(directory / "time-series.json")
    between = receipt.get("between_phase")
    tool_cpu = None
    owner_ns = 0 if native else None
    if between:
        tool_cpu = (between["after"]["children_cpu_seconds"]
                    - between["before"]["children_cpu_seconds"])
        if not native:
            def rows(side):
                return [row for host in between[side]["owners"] for row in host.get("owners", [{}])]
            owner_ns = _owner_cpu_ns(rows("before"), rows("after"))
    tool_rss = [sample["sui_tool"]["hwm_bytes"] for sample in samples if sample.get("sui_tool")]
    owner_rss = [owner["process"]["anon_bytes"] for sample in samples
                 for host in (sample.get("owners") or {}).values()
                 for owner in host.get("owners", ()) if owner.get("process")]
    written = _device_written(directory)
    wire = _coordinator_fabric(between)
    netdev = _sum([wire.get("tx_bytes"), wire.get("rx_bytes")])
    return {
        "restore_s": receipt["restore"]["wall_seconds"],
        "ingest_s": _first_event(events, "PHASE_READER:object_ingest_done"),
        "backfill_s": _span(events, "PHASE_READER:object_ingest_done", "PHASE_BACKFILL:done"),
        "verify_s": _span(events, "PHASE_MAIN:strict_verify_start", "PHASE_MAIN:strict_verify_done"),
        "tool_cpu_s": tool_cpu,
        "cpu_s": None if tool_cpu is None or owner_ns is None else tool_cpu + owner_ns / 1e9,
        "tool_rss": max(tool_rss) / 2**20 if tool_rss else None,
        "owner_rss": None if native or not owner_rss else max(owner_rss) / 2**20,
        "device_written": None if written is None else written / 1e9,
        "netdev_gb": 0 if native else (None if netdev is None else netdev / 1e9),
    }


def collect(rounds, expected):
    """`table -> (cell, workload) -> arm -> [value per round]`, and the skips."""
    data = {key: {} for key, _, _ in PAPER_TABLES + RESTORE_TABLES}
    skipped, netdev_checks, sampling, ran = {}, [], {}, set()
    names = list(rounds)
    for dist_selection, native_selection, size in PAIRS:
        restore = size is None
        tables = RESTORE_TABLES if restore else PAPER_TABLES
        cell = CELL_NAMES[(dist_selection, size)]
        workloads = ["restore"] if restore else [
            row["name"] for row in expected[(dist_selection, size)]["paper"]["workloads"]]
        if not restore:
            native_names = [row["name"] for row in expected[(native_selection, size)]["paper"]["workloads"]]
            workloads += [name for name in native_names if name not in workloads]
        for arm, selection in (("distributed", dist_selection), ("single node", native_selection)):
            for index, name in enumerate(names):
                case = rounds[name].get((selection, size))
                if case is None:
                    continue
                if restore:
                    rows = {"restore": restore_values(case)}
                    reason = case["receipt"].get("node_reopen_skip_reason")
                    if reason:
                        skipped.setdefault((cell, "reopen"), {}).setdefault(arm, {})[name] = reason
                else:
                    rows = paper_values(case)
                    for row in case["result"].get("skipped_workloads", ()):
                        skipped.setdefault((cell, row["name"]), {}).setdefault(arm, {})[name] = row["reason"]
                    data.setdefault("reopen_s", {}).setdefault((cell, "after fill"), {}).setdefault(
                        arm, [None] * len(names))[index] = case["result"].get("reopen_seconds")
                    data["reopen_s"].setdefault((cell, "longest"), {}).setdefault(
                        arm, [None] * len(names))[index] = case["result"].get("reopen_seconds_max")
                for workload, metrics in rows.items():
                    ran.add((name, cell, workload, arm))
                    check = metrics.pop("_netdev_check", None)
                    if check is not None:
                        netdev_checks.append(check)
                    sampled = metrics.pop("_sampling", None)
                    if sampled is not None:
                        sampling[(name, cell, workload, arm)] = sampled
                    for metric, value in metrics.items():
                        data[metric].setdefault((cell, workload), {}).setdefault(
                            arm, [None] * len(names))[index] = value
        for metric, _, _ in tables:
            for workload in workloads:
                data[metric].setdefault((cell, workload), {})
    for (name, cell, workload, arm), sampled in sampling.items():
        other = sampling.get((name, cell, workload, "single node" if arm == "distributed"
                              else "distributed"))
        _require(other is None or other == sampled,
                 f"round {name} {cell} {workload}: the two arms did not take the same samples")
    # netdev counts RDMA only if it saw at least the engine's write payload.
    netdev_valid = bool(netdev_checks) and all(
        wire is not None and payload is not None and wire >= payload
        for wire, payload in netdev_checks)
    if not netdev_valid:
        for metric in ("netdev", "netdev_gb"):
            for row in data[metric].values():
                if "distributed" in row:
                    row["distributed"] = [None] * len(names)
    return data, skipped, netdev_valid, ran


def number(value):
    if value is None:
        return NOT_MEASURED
    if value == 0:
        return "0"
    if abs(value) >= 1000:
        return f"{value:,.0f}"
    return f"{value:.3g}"


def summary(values):
    """`(median, low, high)` of the measured rounds, or None."""
    measured = [value for value in values if value is not None]
    if not measured:
        return None
    return statistics.median(measured), min(measured), max(measured)


def claimed(metric, workload):
    """Whether the paper states this metric of the row."""
    return metric in CLAIMS.get(workload.removesuffix("-again"), ())


def queue_reductions(rounds, rehearsal):
    """`{cell: why}` of the cells whose distributed opens ran with fewer or
    shallower NVMe queues than configured, so the arms are not comparable.

    A campaign's distributed phases must say what they ran; only a rehearsal
    fixture predates the record.
    """
    found = {}
    for name, cells in rounds.items():
        for (selection, size), case in cells.items():
            if selection in NATIVE:
                continue
            if selection in RESTORE:
                phases = [("restore", case["receipt"])]
            else:
                result = case["result"]
                phases = [("fill", result.get("fill")), ("reopen", result.get("reopen"))]
                phases += [(p["workload"]["name"], p) for p in result["phases"]]
            cell = CELL_NAMES[(selection, size)]
            for phase, record in phases:
                if record is None:
                    continue
                geometry = record.get("queue_geometry")
                if geometry is None:
                    _require(rehearsal, f"round {name} {cell} {phase}: no record of "
                             "the NVMe queue geometry")
                elif geometry["reduced"]:
                    found.setdefault(cell, f"round {name} {phase}: "
                                     + geometry["reduced"][0]["line"])
    return found


def kind_of(workload):
    """The cell type a row's noise belongs to."""
    sweep = "sweep-" if workload.startswith("sweep-") else ""
    name = workload[len(sweep):]
    for kind in ("write-batch", "read-batch", "mix50", "read", "write"):
        if name.startswith(kind):
            return sweep + kind
    return "restore"


def noise_of(history, metric, workload):
    """The larger run-to-run noise of the two arms, as |ln(a/b)|, or None."""
    if metric not in NOISE_METRICS:
        return None
    kind = kind_of(workload)
    for candidate in (kind, kind.removeprefix("sweep-")):
        found = [history["noise"][key]["p80"]
                 for key in (f"dist|{candidate}|{metric}", f"single|{candidate}|{metric}")
                 if key in history["noise"]]
        if found:
            return max(found)
    return None


def _log_ratio(a, b):
    return math.log(a / b) if a and b and a > 0 and b > 0 else None


def _runs(values):
    return [value for value in values or [] if value is not None]


def _defect(data, cell, workload, size, batch):
    """What the engine counters or the cell's own repeat contradict, or None."""
    kind = kind_of(workload).removeprefix("sweep-")
    key = (cell, workload)
    if kind in ("read", "read-batch"):
        moved = _runs(data["fabric_read"].get(key, {}).get("distributed"))
        if moved and min(moved) < 0.9 * size * batch:
            return f"{number(min(moved))} B read over the fabric per operation, value {size} B"
    if kind in ("write", "write-batch"):
        for arm, values in data["engine_bytes"].get(key, {}).items():
            if _runs(values) and min(_runs(values)) < 1:
                return f"{arm} wrote less than the user bytes"
    return None


def judge(data, skipped, rounds, expected, history, rehearsal, reduced):
    """`{(metric, cell, workload): (status, text)}` of every compared row."""
    cells = {}
    for dist_selection, _, size in PAIRS:
        rows = expected[(dist_selection, size)].get("paper", {}).get("workloads", ())
        cells[CELL_NAMES[(dist_selection, size)]] = (
            size, {row["name"]: row.get("read_batch_size") or 1 for row in rows})
    verdicts, ratios, confirmed = {}, {}, set()
    for metric, table in data.items():
        for (cell, workload), arms in table.items():
            key = (metric, cell, workload)
            size, batches = cells[cell]
            skips = skipped.get((cell, workload), {})
            if not rounds:
                verdicts[key] = ("", "")
                continue
            if cell in reduced:
                verdicts[key] = ("none", "not comparable (NVMe queues reduced)")
                continue
            if skips:
                verdicts[key] = ("none", "not comparable (not run: "
                                 + " and ".join(sorted(skips)) + ")")
                continue
            a, b = _runs(arms.get("distributed")), _runs(arms.get("single node"))
            if not a or not b:
                verdicts[key] = ("none", "not measured")
                continue
            log = _log_ratio(statistics.median(a), statistics.median(b))
            if log is None:
                verdicts[key] = ("none", "distributed higher" if max(a) > max(b)
                                 else "distributed not higher")
                continue
            text = f"distributed/single = {math.exp(log):.3g}"
            if claimed(metric, workload):
                text += "; " + ", ".join(
                    f"{arm} [{number(min(values))} to {number(max(values))}]"
                    for arm, values in (("distributed", a), ("single node", b)))
            if metric == "p999":
                verdicts[key] = ("none", f"shown only: {text}")
                continue
            noise = noise_of(history, metric, workload)
            if noise is None:
                verdicts[key] = ("none", text + " (no noise history)")
                continue
            runs = min(len(a), len(b))
            repeated = runs > 1
            if repeated and all(math.log(max(v) / min(v)) <= noise for v in (a, b)):
                confirmed.add(key)
            if abs(log) <= 2 * noise:
                status, why = "close", f"within twice the noise of {math.expm1(noise):.0%}"
            elif repeated and min(a) <= max(b) and min(b) <= max(a):
                status, why = "close", "ranges overlap"
            else:
                status, why = "clear", f"{runs} run{'s' if repeated else ''}"
                ratios[key] = log
            verdicts[key] = (status, f"{status}: {text} ({why})")
            # Counters contradict the whole row, so every metric of it is marked.
            defect = _defect(data, cell, workload, size, batches.get(workload, 1))
            unexpected = []
            if claimed(metric, workload):
                again = f"{workload}-again" if not workload.endswith("-again") \
                    else workload.removesuffix("-again")
                for arm, values in (("distributed", a), ("single node", b)):
                    other = _runs(data[metric].get((cell, again), {}).get(arm))
                    if other and abs(_log_ratio(statistics.median(values),
                                                statistics.median(other)) or 0) > 2 * noise:
                        defect = defect or f"{arm} differs from {again} in the same cell"
            if defect:
                verdicts[key] = ("suspicious", f"suspicious: {text} ({defect})")
                continue
            if claimed(metric, workload):
                if not rehearsal:
                    for arm, short, values in (("distributed", "dist", a),
                                               ("single node", "single", b)):
                        old = history["history"].get(
                            f"{short}|{size or 'restore'}|{workload}|{metric}")
                        change = _log_ratio(statistics.median(values), old)
                        if change is not None and abs(change) > max(math.log(2), 3 * noise):
                            unexpected.append(f"{arm} is {math.exp(change):.3g} times the "
                                              "21 December value")
            if unexpected:
                if key in confirmed:
                    verdicts[key] = (status, f"{verdicts[key][1]}; repeated: {unexpected[0]}")
                else:
                    verdicts[key] = ("suspicious", f"suspicious: {text} ({unexpected[0]})")
    # A clear row that points the other way than the rest of its kind.
    for key, log in ratios.items():
        metric, cell, workload = key
        others = [other > 0 for (m, c, w), other in ratios.items()
                  if m == metric and kind_of(w) == kind_of(workload) and (c, w) != (cell, workload)]
        against = sum(side != (log > 0) for side in others)
        if (claimed(metric, workload) and verdicts[key][0] == "clear" and against >= 3
                and against >= 0.75 * len(others) and key not in confirmed):
            verdicts[key] = ("suspicious", f"suspicious: distributed/single = {math.exp(log):.3g} "
                             f"({against} of {len(others)} rows of its kind point the other way)")
    return verdicts


def repeat_plan(data, verdicts, expected):
    """`{(selection, value_size): {"phases": [...], "rows": [...]}}` to run again.

    A repeated row keeps every write before it in its cell, so both arms measure
    it from the same state as in the first round.
    """
    wanted = {}
    for (metric, cell, workload), (status, _) in verdicts.items():
        if not claimed(metric, workload) or status not in ("close", "suspicious"):
            continue
        arms = data[metric][(cell, workload)]
        if min(len(_runs(arms.get(arm))) for arm in HOSTS) > 1:
            continue
        wanted.setdefault(cell, set()).add(workload)
    plan = {}
    for dist_selection, native_selection, size in PAIRS:
        rows = wanted.get(CELL_NAMES[(dist_selection, size)])
        if not rows:
            continue
        for selection in (dist_selection, native_selection):
            if size is None:
                plan[(selection, size)] = {"phases": ["restore"], "rows": sorted(rows)}
                continue
            workloads = expected[(selection, size)]["paper"]["workloads"]
            last = max((i for i, row in enumerate(workloads) if row["name"] in rows), default=-1)
            phases = [row["name"] for i, row in enumerate(workloads)
                      if row["name"] in rows or (i < last and row["kind"] != "read")]
            plan[(selection, size)] = {"phases": phases, "rows": sorted(rows)}
    return plan


def repeat_cost(plan):
    """`[(pair, hours, usd)]` of the windows the plan needs, run as round 1 ran."""
    windows = {}
    for (selection, size), cell in plan.items():
        arm = "single node" if selection in NATIVE else "distributed"
        pair = next(p for p in PAIRS if selection in p[:2] and size == p[2])
        name = {campaign.W1A: "W1-a / W3-a", campaign.W1B: "W1-b / W3-b",
                campaign.W2: "W2 / W2N"}[pair[0]]
        minutes = windows.setdefault(name, {})
        if size is None:
            minutes[arm] = RESTORE_MINUTES[arm]
            continue
        spent = FILL_MINUTES[arm][size] + sum(
            PHASE_MINUTES[arm][kind_of(phase).removeprefix("sweep-")] for phase in cell["phases"])
        minutes[arm] = minutes.get(arm, WINDOW_MINUTES[arm]) + spent
    return [(name, max(minutes.values()) / 60,
             sum(HOSTS[arm] * value / 60 * USD_PER_HOST_HOUR for arm, value in minutes.items()))
            for name, minutes in windows.items()]


def repeat_text(plan):
    """The repeat list with its hours and cost."""
    if not plan:
        return "No row that carries a claim is close or suspicious: nothing to repeat."
    cells = [[CELL_NAMES[next((p[0], p[2]) for p in PAIRS if selection in p[:2] and size == p[2])],
              "single node" if selection in NATIVE else "distributed",
              ", ".join(cell["rows"]), ", ".join(cell["phases"])]
             for (selection, size), cell in plan.items()]
    windows = repeat_cost(plan)
    costs = [[name, f"{hours:.1f}", f"{usd:.0f}"] for name, hours, usd in windows]
    costs.append(["total", f"{sum(row[1] for row in windows):.1f}",
                  f"{sum(row[2] for row in windows):.0f}"])
    return (markdown_table(["value", "arm", "close or suspicious rows", "phases to run"], cells)
            + "\n\nWindows of one pair run at the same time. Estimates from the 21 December "
              "timings, not invoices.\n\n"
            + markdown_table(["window pair", "hours", "USD"], costs))


def rows_of(table, data, skipped, rounds, verdicts, ran):
    """Header and body rows of one table."""
    runs = rounds or [f"r{index + 1}" for index in range(MAX_ROUNDS)]
    header = ["value", "workload"]
    for arm in ("distributed", "single node"):
        header += [f"{arm} {name}" for name in runs] + [f"{arm} median [range]"]
    header.append("verdict")
    body = []
    for (cell, workload), arms in data.get(table, {}).items():
        row = [cell, workload]
        for arm in ("distributed", "single node"):
            values = arms.get(arm) if rounds else None
            skips = skipped.get((cell, workload), {}).get(arm, {})
            if values is None:
                values = [None] * len(runs)
            cells = []
            for index, (name, value) in enumerate(zip(runs, values)):
                if name in skips:
                    cells.append("skipped")
                elif not rounds:
                    cells.append("")
                elif index and value is None and table != "reopen_s" \
                        and (name, cell, workload, arm) not in ran:
                    cells.append("not repeated")
                else:
                    cells.append(number(value))
            found = summary(values)
            row += cells + ["" if not rounds else (
                NOT_MEASURED if found is None else
                f"{number(found[0])} [{number(found[1])} to {number(found[2])}]")]
        row.append(verdicts.get((table, cell, workload), ("", ""))[1])
        body.append(row)
    return header, body


def within_cell(data, rounds, history):
    """Round 1: how far a read differs from its repeat in the same cell, beside the
    noise of the past runs, as percentages."""
    body = []
    for metric in ("throughput", "p50", "p99"):
        for (cell, workload), arms in data.get(metric, {}).items():
            if not workload.endswith("-again"):
                continue
            first = data[metric].get((cell, workload.removesuffix("-again")), {})
            row = [cell, workload.removesuffix("-again"), metric]
            for arm, short in (("distributed", "dist"), ("single node", "single")):
                pair = [values[0] for values in (first.get(arm), arms.get(arm))
                        if rounds and values and values[0]]
                row.append(f"{abs(_log_ratio(*pair)):.0%}" if len(pair) == 2 else NOT_MEASURED)
                found = history["noise"].get(f"{short}|read|{metric}")
                row.append(f"{found['p80']:.0%}" + ("" if found["same_engine"] else
                                                    " (upper bound)") if found else "")
            body.append(row)
    return markdown_table(["value", "workload", "metric", "distributed, same cell",
                           "distributed, past runs", "single node, same cell",
                           "single node, past runs"], body)


def markdown_table(header, body):
    lines = ["| " + " | ".join(header) + " |", "|" + "---|" * len(header)]
    lines += ["| " + " | ".join(row) + " |" for row in body]
    return "\n".join(lines)


def latex_escape(text):
    return re.sub(r"([&%#_{}$])", r"\\\1", text).replace("[", "{[}").replace("]", "{]}")


def latex_table(title, unit, header, body):
    spec = "ll" + "r" * (len(header) - 3) + "l"
    lines = [r"% needs \usepackage{longtable}",
             r"\begin{longtable}{" + spec + "}",
             r"\caption{" + latex_escape(f"{title} ({unit})") + r"}\\", r"\hline",
             " & ".join(map(latex_escape, header)) + r" \\ \hline", r"\endhead"]
    lines += [" & ".join(map(latex_escape, row)) + r" \\" for row in body]
    lines += [r"\hline", r"\end{longtable}", ""]
    return "\n".join(lines)


def plot(path, title, unit, table):
    """Median bar with range whiskers per row, both arms side by side."""
    import matplotlib
    matplotlib.use("Agg")
    import matplotlib.pyplot as plot_library

    labels = [f"{cell} {workload}" for cell, workload in table]
    figure, axis = plot_library.subplots(figsize=(max(8, 0.22 * len(labels)), 5))
    for offset, arm, color in ((-0.2, "distributed", "#1f77b4"), (0.2, "single node", "#ff7f0e")):
        points = [(index, summary(arms.get(arm) or []))
                  for index, arms in enumerate(table.values())]
        points = [(index, found) for index, found in points if found is not None]
        axis.bar([index + offset for index, _ in points], [f[0] for _, f in points], 0.4,
                 yerr=[[f[0] - f[1] for _, f in points], [f[2] - f[0] for _, f in points]],
                 label=arm, color=color, capsize=2)
    heights = [found[0] for arms in table.values() for found in map(summary, arms.values())
               if found is not None and found[0] > 0]
    if heights and max(heights) > 100 * min(heights):
        axis.set_yscale("log")
    axis.set_title(f"{title} ({unit})")
    axis.set_xticks(range(len(labels)), labels, rotation=90, fontsize=6)
    axis.legend()
    figure.tight_layout()
    for suffix in (".png", ".pdf"):
        figure.savefig(path.with_suffix(suffix), dpi=150)
    plot_library.close(figure)


def write_report(out, skeleton, data, skipped, rounds, verdicts, ran, facts):
    out = Path(out)
    (out / "tables").mkdir(parents=True, exist_ok=True)
    (out / "figures").mkdir(exist_ok=True)
    tables = PAPER_TABLES + (("reopen_s", "Reopen time", "s"),) + RESTORE_TABLES
    filled = dict(facts)
    for key, title, unit in tables:
        header, body = rows_of(key, data, skipped, rounds, verdicts, ran)
        filled["table_" + key] = f"**{title} ({unit})**\n\n{markdown_table(header, body)}"
        (out / "tables" / f"{key}.tex").write_text(latex_table(title, unit, header, body))
    for key in FIGURES:
        title, unit = next((t, u) for k, t, u in tables if k == key)
        if rounds:
            plot(out / "figures" / key, title, unit, data[key])
        filled["figure_" + key] = (f"![{title}](figures/{key}.png)" if rounds
                                   else f"*Figure: {title} ({unit}), empty.*")
    skip_rows = [[cell, workload,
                  "; ".join(f"{n}: {r}" for n, r in arms.get("distributed", {}).items()) or "ran",
                  "; ".join(f"{n}: {r}" for n, r in arms.get("single node", {}).items()) or "ran"]
                 for (cell, workload), arms in skipped.items()]
    filled["table_skipped"] = markdown_table(
        ["value", "workload", "distributed", "single node"], skip_rows)
    text = Path(skeleton).read_text()
    missing = sorted(set(re.findall(r"\{\{(\w+)\}\}", text)) - set(filled))
    _require(not missing, f"the report template names unknown values: {missing}")
    (out / "report.md").write_text(re.sub(r"\{\{(\w+)\}\}", lambda m: filled[m[1]], text))
    (out / "values.json").write_text(json.dumps(
        {key: [{"value": cell, "workload": workload, **arms}
               for (cell, workload), arms in rows.items()] for key, rows in data.items()},
        indent=1) + "\n")


def build(rounds_spec, out, *, manifest=None, rehearsal=False, tool_receipts=(),
          accept_missing=(), skeleton=SKELETON):
    """Collect, check and write the report; returns the repeat plan."""
    expected = dict(definitions(rehearsal))
    history = _json(NOISE)
    _require(len(rounds_spec) <= MAX_ROUNDS, f"at most {MAX_ROUNDS} rounds")
    with tempfile.TemporaryDirectory() as temp:
        rounds, plan = {}, None
        for name, directories in rounds_spec.items():
            scratch = Path(temp) / name
            scratch.mkdir()
            if rounds and plan is None:
                first, first_skipped, _, _ = collect(rounds, expected)
                plan = repeat_plan(first, judge(first, first_skipped, list(rounds), expected,
                                                history, rehearsal,
                                                queue_reductions(rounds, rehearsal)),
                                   expected)
            wanted = expected if plan is None else {key: expected[key] for key in plan}
            rounds[name] = load_round(directories, wanted, scratch, plan)
            expected.update((key, wanted[key]) for key in rounds[name])
            absent = sorted(
                f"{selection}:{size}" for selection, size in set(wanted) - set(rounds[name])
                if f"{name}:{selection}:{size}" not in accept_missing)
            _require(not absent, f"round {name} lacks cells: {absent}")
        labels = ", ".join(rounds) or "none"
        if rehearsal and rounds:
            labels += " (desktop rehearsal: a correctness check, the numbers compare nothing)"
        facts = {"rounds": labels, "engine_commit": "",
                 "package_revision": "", "settings": "", "netdev": ""}
        if rounds:
            commits = check_binaries(rounds, manifest, tool_receipts)
            facts.update(engine_commit=commits["engine commit"],
                         package_revision=commits["package revision"])
            compared = check_settings(rounds, rehearsal)
            facts["settings"] = (f"{len(compared)} phase pairs compared over {len(rounds)} "
                                 "round(s); every one matched the reviewed profile")
        data, skipped, netdev_valid, ran = collect(rounds, expected)
        if rounds:
            facts["netdev"] = ("counts the RDMA payload (checked against the write phases)"
                               if netdev_valid else
                               "does not count the RDMA payload or was not sampled: "
                               + NOT_MEASURED)
        reduced = queue_reductions(rounds, rehearsal)
        if reduced:
            facts["settings"] += "; NOT COMPARABLE: " + "; ".join(
                f"{cell} ({why})" for cell, why in reduced.items())
        verdicts = judge(data, skipped, list(rounds), expected, history, rehearsal, reduced)
        remaining = repeat_plan(data, verdicts, expected) if rounds else {}
        facts["repeats"] = repeat_text(remaining) if rounds else "*Filled after round 1.*"
        facts["within_cell"] = within_cell(data, list(rounds), history)
        write_report(out, skeleton, data, skipped, list(rounds), verdicts, ran, facts)
    if rounds:
        (Path(out) / "repeat.json").write_text(json.dumps({"cells": [
            {"selection": selection, "value_size": size, "phases": cell["phases"]}
            for (selection, size), cell in remaining.items()]}, indent=1) + "\n")
    return remaining


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__,
                                     formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--round", action="append", default=[], metavar="NAME=DIR[,DIR]")
    parser.add_argument("--package-manifest", type=Path)
    parser.add_argument("--tool-receipt", action="append", default=[], type=Path,
                        help="build receipt of a Sui tool not in the package (rehearsal)")
    parser.add_argument("--accept-missing", action="append", default=[],
                        metavar="ROUND:SELECTION:SIZE",
                        help="a cell a round lacks; its comparisons claim nothing")
    parser.add_argument("--rehearsal", action="store_true")
    parser.add_argument("--empty", action="store_true")
    parser.add_argument("--template", type=Path, default=SKELETON)
    parser.add_argument("--out", type=Path, required=True)
    args = parser.parse_args(argv)
    if args.empty == bool(args.round):
        parser.error("give either --empty or at least one --round")
    if args.round and args.package_manifest is None:
        parser.error("--round needs --package-manifest")
    spec = {}
    for item in args.round:
        name, separator, directories = item.partition("=")
        if not separator or name in spec:
            parser.error(f"bad or repeated --round {item!r}")
        spec[name] = directories.split(",")
    try:
        plan = build(spec, args.out,
              manifest=_json(args.package_manifest) if args.round else None,
              rehearsal=args.rehearsal,
              tool_receipts=[_json(path) for path in args.tool_receipt],
              accept_missing=set(args.accept_missing), skeleton=args.template)
    except ReportError as error:
        print(f"REFUSED: {error}", file=sys.stderr)
        return 1
    print(f"wrote {args.out / 'report.md'}")
    if spec:
        print(f"\nRepeat list:\n{repeat_text(plan)}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
