#!/usr/bin/env python3
"""Decompose the local put cells: exact quantiles, timeline intervals, profile means.

Reads the rehearsal work directories (``--work``), extracts every per-case
checkpoint from the local object store, and writes ``analysis/cases.csv`` and
``analysis/decomposition.md`` under ``--out``.

Labels follow the kvstore-concurrency reporting rules:

* API quantiles are exact nearest rank over one (phase, operation, outcome)
  population from ``samples.csv`` (the engine's authoritative per-call rows);
* timeline stages are exact intervals between adjacent coordinator events of one
  retained call; the per-cell value is their mean over retained calls;
* profile stages are sampled means (engine sums and sample counts), nested in the
  caller's resolve wait and not additive with each other;
* window counters are boundary deltas from ``measurement-read-evidence.json``;
* the residual is ``api mean - admission - ack`` and must be nonnegative.
"""
import argparse
import csv
import io
import json
import math
import shlex
import statistics
import tarfile
from pathlib import Path

TIMELINE_CHAIN = (
    ("gate wait", (("caller_start", "gate_acquired"),)),
    ("validation+admission", (("gate_acquired", "admitted"),)),
    ("admit->worker", (("admitted", "worker_dequeued"),)),
    ("group build", (("worker_dequeued", "live_group_built"),
                     ("worker_dequeued", "prepared"))),
    ("encode copy+submit", (("live_group_built", "live_io_submitted"),
                            ("prepared", "append_enqueue_started"))),
    ("CQE wait", (("live_io_submitted", "live_io_completed"),
                  ("live_group_built", "live_io_completed"))),
    ("receipt", (("live_io_completed", "live_receipts_validated"),)),
    ("publication", (("live_receipts_validated", "durable_observed"),
                     ("live_io_completed", "published"))),
    ("reply+ack", (("durable_observed", "caller_finished"),
                   ("published", "caller_finished"),
                   ("caller_reply_queued", "caller_finished"))),
)
PROFILE_STAGES = (
    ("leased_put_admission", "admission"),
    ("leased_put_encode", "encode"),
    ("leased_put_submit", "submit"),
    ("leased_put_completion", "frame completion"),
    ("leased_put_ack", "ack wait"),
    ("leased_put_readable_own", "ack own batch"),
    ("leased_put_readable_prefix", "ack earlier prefix"),
)


def quantile(values, numerator, denominator):
    """Exact nearest rank inside one population; never interpolated."""
    if not values:
        return None
    ordered = sorted(values)
    rank = math.ceil(numerator * len(ordered) / denominator)
    return ordered[min(max(rank, 1), len(ordered)) - 1]


def distribution(values):
    if not values:
        return {}
    return {"count": len(values), "mean_ns": statistics.fmean(values),
            "p50_ns": quantile(values, 50, 100), "p90_ns": quantile(values, 90, 100),
            "p99_ns": quantile(values, 99, 100),
            "p999_ns": quantile(values, 999, 1000)}


def extract_cases(work, out):
    """Copy each case checkpoint tarball out of the work directory's store."""
    stores = list(Path(work).glob("store/*/index.json"))
    cases = []
    for index_path in stores:
        index = json.loads(index_path.read_text())
        objects = index_path.parent / "objects"
        for key, record in sorted(index.get("objects", {}).items()):
            if "/case-checkpoints/" not in key or not key.endswith(".tar.gz"):
                continue
            case = key.rsplit("/", 1)[-1].removesuffix(".tar.gz")
            target = out / case
            if not target.is_dir():
                target.mkdir(parents=True)
                with tarfile.open(objects / record["sha256"]) as archive:
                    archive.extractall(target, filter="data")
            cases.append(target)
    return cases


def read_config(case):
    path = case / "config.json"
    return json.loads(path.read_text()) if path.is_file() else {}


def read_samples(case):
    """Measurement put rows of one case, as (api, scheduling) nanoseconds."""
    path = case / "result" / "samples.csv"
    if not path.is_file():
        return []
    rows = []
    with path.open(newline="") as stream:
        for row in csv.DictReader(stream):
            if (row.get("phase") != "measurement" or row.get("operation") != "put"
                    or row.get("outcome") != "success"):
                continue
            try:
                rows.append((int(row["api_ns"]), int(row["scheduling_ns"]),
                             int(row["scheduled_ns"]), int(row["completed_ns"])))
            except (KeyError, TypeError, ValueError):
                continue
    return rows


def read_timeline(case):
    path = case / "result" / "write-timeline.json"
    if not path.is_file():
        return None
    return json.loads(path.read_text())


def read_profile(case):
    path = case / "result" / "write-diagnostics.json"
    if not path.is_file():
        return None
    return json.loads(path.read_text())


def read_window(case):
    path = case / "result" / "measurement-read-evidence.json"
    if not path.is_file():
        return None
    return json.loads(path.read_text())


def read_thread_cpu(case):
    path = case / "result" / "thread-cpu.json"
    if not path.is_file():
        return None
    return json.loads(path.read_text())


def timeline_intervals(evidence):
    """Mean of each adjacent-interval stage over the retained complete calls."""
    timeline = (evidence or {}).get("timeline") or {}
    records = [row for row in timeline.get("records", []) if row.get("completed")]
    sums = {}
    for record in records:
        stamps = {}
        for event in record.get("events", []):
            stamps.setdefault(event["stage"], event["elapsed_ns"])
        for label, pairs in TIMELINE_CHAIN:
            for first, second in pairs:
                if first in stamps and second in stamps and stamps[second] >= stamps[first]:
                    sums.setdefault(label, []).append(stamps[second] - stamps[first])
                    break
    return ({label: statistics.fmean(values) for label, values in sums.items()},
            len(records), timeline.get("limit"), timeline.get("dropped_calls"))


def profile_means(evidence):
    """Sampled means of the leased-put stages from the write profile."""
    profile = (evidence or {}).get("profile") or {}
    stages = profile.get("stages")
    if not isinstance(stages, dict):
        stages = (profile.get("coordinator_interval") or {}).get("stages") or {}
    live = stages.get("live_nvmeof") if isinstance(stages.get("live_nvmeof"), dict) else stages
    means = {}
    for key, label in PROFILE_STAGES:
        total = live.get(key + "_ns")
        count = live.get(key + "_samples")
        if isinstance(total, int) and isinstance(count, int) and count > 0:
            means[label] = (total / count, count)
    return means


def window_counters(evidence):
    live = ((evidence or {}).get("live_nvmeof") or {}).get("counters") or {}
    out = {}
    frames = live.get("leased_frames")
    batches = live.get("leased_frame_batches")
    if isinstance(frames, int) and isinstance(batches, int) and frames > 0:
        out["frames"] = frames
        out["batches_per_frame"] = batches / frames
    seal = live.get("leased_seal_members")
    seal_n = live.get("leased_seal_samples")
    if isinstance(seal, int) and isinstance(seal_n, int) and seal_n > 0:
        out["seal_members"] = seal / seal_n
    occupy = live.get("leased_slots_in_flight")
    occupy_n = live.get("leased_slots_in_flight_samples")
    if isinstance(occupy, int) and isinstance(occupy_n, int) and occupy_n > 0:
        out["frames_in_flight"] = occupy / occupy_n
    means = {}
    for key, label in PROFILE_STAGES:
        total = live.get(key + "_ns")
        count = live.get(key + "_samples")
        if isinstance(total, int) and isinstance(count, int) and count > 0:
            means[label] = (total / count, count)
    out["stages"] = means
    return out


def case_row(case):
    config = read_config(case)
    workload = config.get("workload") or {}
    execution = config.get("execution") or {}
    dataset = config.get("dataset") or {}
    samples = read_samples(case)
    api = [row[0] for row in samples]
    scheduling = [row[1] for row in samples]
    row = {"case": case.name,
           "value_size": dataset.get("value_size"),
           "callers": execution.get("concurrency"),
           "mode": execution.get("mode"),
           "durability_tier": (config.get("backend") or {}).get("options", {}).get(
               "durability_tier") if isinstance(config.get("backend"), dict) else None,
           "n": len(samples)}
    if samples:
        started = min(row[2] for row in samples)
        finished = max(row[3] for row in samples)
        elapsed = finished - started
        row.update({"elapsed_s": elapsed / 1e9,
                    "rate": len(samples) / (elapsed / 1e9) if elapsed > 0 else None,
                    "inflight_calls": sum(api) / elapsed if elapsed > 0 else None,
                    "api": distribution(api),
                    "scheduling": distribution(scheduling)})
    cpu = read_thread_cpu(case)
    if isinstance(cpu, dict):
        process = cpu.get("process") or {}
        ticks = process.get("cpu_ticks")
        frequency = cpu.get("clock_ticks_per_second")
        if isinstance(ticks, int) and isinstance(frequency, int) and frequency > 0 and row["n"]:
            row["cpu_us_per_call"] = ticks / frequency * 1e6 / row["n"]
            row["process_cpu_s"] = ticks / frequency
    timeline = read_timeline(case)
    if timeline is not None:
        intervals, retained, limit, dropped = timeline_intervals(timeline)
        row["timeline"] = {"intervals": intervals, "retained": retained,
                           "limit": limit, "dropped": dropped,
                           "status": timeline.get("status"),
                           "available": timeline.get("available")}
    profile = read_profile(case)
    if profile is not None:
        row["profile"] = profile_means(profile)
        row["profile_samples"] = (profile.get("selection") or {}).get("observed_samples")
    window = read_window(case)
    if window is not None:
        row["window"] = window_counters(window)
    return row


def micro(value):
    return "%.2f" % (value / 1000.0) if isinstance(value, (int, float)) else "not computed"


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--work", type=Path, action="append", default=[])
    parser.add_argument("--cases", type=Path, action="append", default=[],
                        help="a directory whose children are case directories")
    parser.add_argument("--out", type=Path, required=True)
    args = parser.parse_args()
    args.out.mkdir(parents=True, exist_ok=True)
    cases_dir = args.out / "cases"
    cases_dir.mkdir(exist_ok=True)
    if not args.work and not args.cases:
        parser.error("one of --work or --cases is required")
    cases = []
    for work in args.work:
        cases += extract_cases(work, cases_dir)
    cases = [path for path in cases if not path.name.endswith("-qualify")]
    for root in args.cases:
        cases += [path for path in sorted(Path(root).iterdir())
                  if path.is_dir() and (path / "result").is_dir()]
    cases = [path for path in cases if not path.name.endswith("-qualify")]
    rows = [case_row(case) for case in cases]
    rows.sort(key=lambda row: (row.get("value_size") or 0, row.get("callers") or 0,
                               row["case"]))
    (args.out / "analysis.json").write_text(json.dumps(rows, indent=1, sort_keys=True) + "\n")
    with (args.out / "cases.csv").open("w", newline="") as stream:
        writer = csv.writer(stream)
        writer.writerow(["case", "value_size", "callers", "n", "elapsed_s", "rate",
                         "inflight_calls", "api_mean_us", "api_p50_us", "api_p99_us",
                         "api_p999_us", "sched_p50_us", "cpu_us_per_call",
                         "frames", "batches_per_frame", "frames_in_flight",
                         "seal_members"])
        for row in rows:
            api = row.get("api") or {}
            scheduling = row.get("scheduling") or {}
            window = row.get("window") or {}
            writer.writerow([
                row["case"], row.get("value_size"), row.get("callers"), row.get("n"),
                ("%.3f" % row["elapsed_s"]) if row.get("elapsed_s") else "",
                ("%.0f" % row["rate"]) if row.get("rate") else "",
                ("%.2f" % row["inflight_calls"]) if row.get("inflight_calls") else "",
                micro(api.get("mean_ns")), micro(api.get("p50_ns")),
                micro(api.get("p99_ns")), micro(api.get("p999_ns")),
                micro(scheduling.get("p50_ns")),
                ("%.3f" % row["cpu_us_per_call"]) if row.get("cpu_us_per_call") else "",
                window.get("frames", ""), ("%.3f" % window["batches_per_frame"])
                if "batches_per_frame" in window else "",
                ("%.3f" % window["frames_in_flight"]) if "frames_in_flight" in window else "",
                ("%.3f" % window["seal_members"]) if "seal_members" in window else ""])
    lines = ["# Local put decomposition", ""]
    for row in rows:
        api = row.get("api") or {}
        lines += ["## " + row["case"], "",
                  "- value %s B, callers %s, successful measurement puts %s" % (
                      row.get("value_size"), row.get("callers"), row.get("n")),
                  "- API mean/p50/p99/p999: %s / %s / %s / %s us" % (
                      micro(api.get("mean_ns")), micro(api.get("p50_ns")),
                      micro(api.get("p99_ns")), micro(api.get("p999_ns")))]
        if row.get("rate"):
            lines.append("- rate %.0f calls/s, mean in-flight API calls %.2f" % (
                row["rate"], row["inflight_calls"]))
        if row.get("cpu_us_per_call"):
            lines.append("- coordinator process CPU %.3f us/put (measurement window)" % (
                row["cpu_us_per_call"]))
        window = row.get("window") or {}
        if window:
            lines.append("- window: %s frames, %.3f batches/frame, %.3f frames in flight, "
                         "%.2f seal members" % (
                             window.get("frames"), window.get("batches_per_frame", float("nan")),
                             window.get("frames_in_flight", float("nan")),
                             window.get("seal_members", float("nan"))))
        timeline = row.get("timeline") or {}
        if timeline.get("intervals"):
            lines += ["", "| exact timeline interval | mean us |", "|---|---|"]
            for label, value in timeline["intervals"].items():
                lines.append("| %s | %s |" % (label, micro(value)))
            lines.append("")
            lines.append("Retained calls %s of limit %s (dropped %s), status %s." % (
                timeline.get("retained"), timeline.get("limit"),
                timeline.get("dropped"), timeline.get("status")))
        profile = row.get("profile") or {}
        if profile:
            lines += ["", "| sampled profile stage | mean us | samples |", "|---|---|---|"]
            for label, (value, count) in profile.items():
                lines.append("| %s | %s | %s |" % (label, micro(value), count))
            lines.append("")
        lines.append("")
    (args.out / "decomposition.md").write_text("\n".join(lines) + "\n")
    print(json.dumps({"cases": len(rows), "out": str(args.out)}, sort_keys=True))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
