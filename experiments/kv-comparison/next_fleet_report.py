#!/usr/bin/env python3
"""The next-fleet campaign report: collect, check, tables, plots, LaTeX.

    next_fleet_report.py --package-manifest package/manifest.json \\
        --round r1=OUT1 [--round r2=OUT2] [--round r3=OUT3] --out report/
    next_fleet_report.py --empty --out report/

A round is one full set of the six windows; its directories hold the case
evidence, either the controller's case directories or its
`case-checkpoints/*.tar.gz`. `--rehearsal` reads a desktop rehearsal instead of
a cloud campaign. `--empty` writes the report with every table in place and no
value.

The report refuses to write any number when a cell is missing or unexpected, a
workload is absent without a recorded skip, a binary is not the package's, or
the two arms of a pair did not run matched settings.
"""
from __future__ import annotations

import argparse
import json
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
                for job in campaign.fleet_cells(selection)]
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


def load_round(directories, expected, scratch):
    """The cases of one round, exactly the expected cells."""
    cells = {}
    for root in directories:
        for directory in _case_directories(root, scratch):
            receipt = _json(directory / "receipt.json")
            job = receipt["job"]
            selection = job["selection"]
            key = (selection, None if selection in RESTORE else job["value_size"])
            _require(key in expected, f"unexpected cell {key} in {directory}")
            _require(key not in cells, f"two copies of cell {key}: {directory}")
            _require(receipt.get("status") == "completed",
                     f"cell {key} did not complete: {receipt.get('error')}")
            case = {"dir": directory, "receipt": receipt, "job": job, "key": key}
            if selection not in RESTORE:
                case["result"] = _json(directory / "paper_result.json")
                _check_workloads(case, expected[key])
            cells[key] = case
    return cells


def _check_workloads(case, job):
    wanted = [row["name"] for row in job["paper"]["workloads"]]
    ran = [phase["workload"]["name"] for phase in case["result"]["phases"]]
    skipped = [row["name"] for row in case["result"].get("skipped_workloads", ())]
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
            parts = ["local_wal_write_bytes"] + ([] if native else ["fabric_write_bytes"])
            row["engine_bytes"] = _ratio(_sum([io.get(part) for part in parts]), written)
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
    skipped, netdev_checks, sampling = {}, [], {}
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
    return data, skipped, netdev_valid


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


def verdict(distributed, native, rounds, skipped_arms):
    """What the two arms' runs support."""
    if rounds == 0:
        return ""
    if skipped_arms:
        return "no comparison (not run: " + " and ".join(sorted(skipped_arms)) + ")"
    if any(not arm or all(v is None for v in arm) for arm in (distributed, native)):
        return "no claim (not measured)"
    if None in distributed or None in native:
        return "no claim (round missing)"
    if rounds < 2:
        return "no claim (1 run)"
    a, b = summary(distributed), summary(native)
    if a[1] <= b[2] and b[1] <= a[2]:
        return "no claim (ranges overlap)"
    if b[0] == 0:
        return "distributed higher" if a[0] > 0 else "distributed lower"
    return f"distributed/single = {a[0] / b[0]:.3g}"


def rows_of(table, data, skipped, rounds):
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
            cells = ["skipped" if name in skips else ("" if not rounds else number(value))
                     for name, value in zip(runs, values)]
            found = summary(values)
            row += cells + ["" if not rounds else (
                NOT_MEASURED if found is None else
                f"{number(found[0])} [{number(found[1])} to {number(found[2])}]")]
        row.append(verdict(arms.get("distributed"), arms.get("single node"), len(rounds),
                           set(skipped.get((cell, workload), {}))))
        body.append(row)
    return header, body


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


def write_report(out, skeleton, data, skipped, rounds, facts):
    out = Path(out)
    (out / "tables").mkdir(parents=True, exist_ok=True)
    (out / "figures").mkdir(exist_ok=True)
    tables = PAPER_TABLES + (("reopen_s", "Reopen time", "s"),) + RESTORE_TABLES
    filled = dict(facts)
    for key, title, unit in tables:
        header, body = rows_of(key, data, skipped, rounds)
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
    """Collect, check and write the report; an empty spec writes blank tables."""
    expected = definitions(rehearsal)
    _require(len(rounds_spec) <= MAX_ROUNDS, f"at most {MAX_ROUNDS} rounds")
    with tempfile.TemporaryDirectory() as temp:
        rounds = {}
        for name, directories in rounds_spec.items():
            scratch = Path(temp) / name
            scratch.mkdir()
            rounds[name] = load_round(directories, expected, scratch)
            absent = sorted(
                f"{selection}:{size}" for selection, size in set(expected) - set(rounds[name])
                if f"{name}:{selection}:{size}" not in accept_missing)
            _require(not absent, f"round {name} lacks cells: {absent}")
        facts = {"rounds": ", ".join(rounds) or "none", "engine_commit": "",
                 "package_revision": "", "settings": "", "netdev": ""}
        if rounds:
            commits = check_binaries(rounds, manifest, tool_receipts)
            facts.update(engine_commit=commits["engine commit"],
                         package_revision=commits["package revision"])
            compared = check_settings(rounds, rehearsal)
            facts["settings"] = (f"{len(compared)} phase pairs compared over {len(rounds)} "
                                 "round(s); every one matched the reviewed profile")
        data, skipped, netdev_valid = collect(rounds, expected)
        if rounds:
            facts["netdev"] = ("counts the RDMA payload (checked against the write phases)"
                               if netdev_valid else
                               "does not count the RDMA payload or was not sampled: "
                               + NOT_MEASURED)
        write_report(out, skeleton, data, skipped, list(rounds), facts)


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
        build(spec, args.out,
              manifest=_json(args.package_manifest) if args.round else None,
              rehearsal=args.rehearsal,
              tool_receipts=[_json(path) for path in args.tool_receipt],
              accept_missing=set(args.accept_missing), skeleton=args.template)
    except ReportError as error:
        print(f"REFUSED: {error}", file=sys.stderr)
        return 1
    print(f"wrote {args.out / 'report.md'}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
