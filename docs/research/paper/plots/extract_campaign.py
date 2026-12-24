#!/usr/bin/env python3
"""Extract the paper's data files from the raw campaign evidence.

Input is the evidence folder of the 23/24 December 2026 campaign (case
archives, build manifests). Output is a few small JSON files under data/.
Every number in the paper's text, tables and figures comes from these files.

    python3 plots/extract_campaign.py --evidence-root <evidence-2026-12-24>

The engine revision of each run is read from the build manifest of its output
folder, not typed by hand. Allocator and restore batch size are properties of
the run that the archives do not record; they are declared in RESTORES below
with their source.
"""

from __future__ import annotations

import argparse
import json
import re
import tarfile
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
DEFAULT_DATA = ROOT / "data"

# Read/write cases. The probe cases are short in-memory checks, not paper cells.
PAIR = "out-next-six-77806318"
WINDOW_C = "out-c-dbeac153"
WORKLOAD_SETS = {
    # data file -> (arm, [case folders])
    "w1-rows.json": ("distributed", [
        f"{PAIR}/01-fair_nextfleet_w1a", f"{PAIR}/05-fair_nextfleet_w1b"]),
    "w3-rows.json": ("single-node", [
        f"{PAIR}/02-fair_nextfleet_w3a", f"{PAIR}/06-fair_nextfleet_w3b"]),
    "wc-rows.json": ("distributed", [f"{WINDOW_C}/01-fair_nextfleet_w1a"]),
}

# Sui restores, in the order they ran. Allocator and batch size: the Sui tool
# commits b9e341bb3e (jemalloc) and 253f725146 (8 MiB distributed batches; the
# single-node path has no byte bound), and Part 3 of the campaign tables.
RESTORES = [
    {"id": "w2-glibc", "arm": "distributed", "allocator": "glibc",
     "batches": "8 MiB", "dir": f"{PAIR}/03-fair_sui_restore"},
    {"id": "w2n-glibc", "arm": "single-node", "allocator": "glibc",
     "batches": "original", "dir": f"{PAIR}/04-fair_sui_restore_native"},
    {"id": "w2-diag", "arm": "distributed", "allocator": "jemalloc",
     "batches": "8 MiB", "dir": "out-diag-49f903b2/03-fair_sui_restore"},
    {"id": "w2-final", "arm": "distributed", "allocator": "jemalloc",
     "batches": "original", "dir": "out-b-abfdefb3/01-fair_sui_restore"},
    {"id": "w2n-je", "arm": "single-node", "allocator": "jemalloc",
     "batches": "original", "dir": "out-b-abfdefb3/02-fair_sui_restore_native"},
]


def engine_revision(evidence: Path, case_dir: str) -> dict:
    """Engine commit and package revision of a case folder's output root."""
    suffix = case_dir.split("/")[0].rsplit("-", 1)[1]
    manifest = json.loads((evidence / "manifests" / f"manifest-{suffix}.json").read_text())
    build = manifest["sui_tool_engine"]
    return {
        "engine_commit": build["embedded_commit"],
        "package_revision": build["package_revision"],
    }


def read_member(tf: tarfile.TarFile, name: str):
    return json.load(tf.extractfile(name))


def case_archives(evidence: Path, case_dir: str) -> list[Path]:
    archives = sorted((evidence / case_dir / "results" / "case-checkpoints").glob("*.tar.gz"))
    if not archives:
        raise FileNotFoundError(f"no case archives under {evidence / case_dir}")
    return archives


def fabric_counter_delta(phase: dict, counter: str) -> int:
    """Change of an RDMA counter over the measured phase, summed over owners."""
    totals = []
    for edge in ("before", "after"):
        owners = phase["between_phase"][edge].get("owners") or []
        totals.append(sum(o["fabric"]["devices"]["irdma0"][counter] for o in owners))
    return totals[1] - totals[0]


def workload_row(phase: dict, value_size: int, case_id: str) -> dict:
    workload = phase["workload"]
    name = workload["name"] if isinstance(workload, dict) else workload
    row = {
        "workload": name,
        "value_size": value_size,
        "callers": phase["callers"],
        "calls_per_second": phase["calls_per_second"],
        "keys_per_second": phase["keys_per_second"],
        "p50_micros": phase["latency_micros"]["p50"],
        "p99_micros": phase["latency_micros"]["p99"],
        "value_bytes_written": phase.get("value_bytes_written") or 0,
        # Coordinator (or single-node) benchmark process, anonymous memory.
        "peak_anon_kib": phase["client_peak_rss_anon_kib"],
        "source_case": case_id,
    }
    engine_io = phase.get("engine_io") or {}
    if "fabric_write_bytes" in engine_io:
        row["fabric_write_bytes"] = engine_io["fabric_write_bytes"]
        # RDMA READs the owners issued to fetch write payloads from the coordinator.
        row["owner_rdma_reads"] = fabric_counter_delta(phase, "OutRdmaReads")
    return row


def argv_value(argv: list, flag: str) -> int:
    return int(argv[argv.index(flag) + 1])


def extract_workloads(evidence: Path, arm: str, case_dirs: list[str]) -> tuple[list, list]:
    rows, cases = [], []
    for case_dir in case_dirs:
        for archive in case_archives(evidence, case_dir):
            if "-probe-" in archive.name:
                continue
            with tarfile.open(archive, "r:gz") as tf:
                result = read_member(tf, "paper_result.json")
            case_id = result["case_id"]
            fill = result["fill"]["argv"]
            value_size = argv_value(fill, "--write-size")
            phases = [p for p in result["phases"] if p.get("workload")]
            rows += [workload_row(p, value_size, case_id) for p in phases]
            cases.append({
                "arm": arm,
                "case_dir": case_dir,
                "case_id": case_id,
                "value_size": value_size,
                "key_len": argv_value(fill, "--key-len"),
                "write_threads": argv_value(fill, "--write-threads"),
                "writes_per_thread": argv_value(fill, "--writes"),
                "binary_sha256": result["binary_sha256"],
                "reopen_after_fill_s": result["reopen_seconds"],
                "reopen_longest_s": result["reopen_seconds_max"],
                **engine_revision(evidence, case_dir),
            })
    rows.sort(key=lambda r: (r["value_size"], r["workload"], r["callers"]))
    # The figures index rows by size and workload: a second row would be lost.
    keys = [(r["value_size"], r["workload"]) for r in rows]
    if len(set(keys)) != len(keys):
        raise ValueError(f"duplicate (value size, workload) rows in {case_dirs}")
    return rows, cases


def heap_statistics(case_dir: Path) -> list:
    """jemalloc totals of each heap dump of the diagnostic run."""
    pattern = re.compile(
        r"Allocated: (\d+), active: (\d+), metadata: (\d+).*?resident: (\d+), "
        r"mapped: \d+, retained: (\d+)")
    stats = []
    for path in sorted(case_dir.glob("results/heap/*/dump-*.stats")):
        match = pattern.search(path.read_text())
        label = path.stem.split("-", 2)[2]
        objects = re.fullmatch(r"objects(\d+)", label)
        stats.append({
            "label": label,
            "objects": int(objects.group(1)) if objects else None,
            "allocated_bytes": int(match.group(1)),
            "resident_bytes": int(match.group(4)),
            "retained_bytes": int(match.group(5)),
        })
    return stats


def extract_restore(evidence: Path, spec: dict) -> dict:
    case_dir = evidence / spec["dir"]
    (archive,) = case_archives(evidence, spec["dir"])
    with tarfile.open(archive, "r:gz") as tf:
        summary = read_member(tf, "run-summary.json")
        series = read_member(tf, "time-series.json")
        events = read_member(tf, "phase-events.json")
    if isinstance(events, dict):
        events = events["events"]
    # Repeated progress events are dropped; each remaining name occurs once.
    repeated = {"CHECKPOINT_FETCH", "PHASE_VERIFY:progress", "OBJECT_PARTITION_DONE"}
    milestones = {e["name"]: e["elapsed_s"] for e in events if e["name"] not in repeated}
    matrix = json.loads((case_dir / "results" / "matrix.json").read_text())["jobs"][0]
    state = summary["phase_state"]

    samples = []
    for row in series:
        tool = row.get("sui_tool") or {}
        samples.append({
            "elapsed_s": row["elapsed_s"],
            "phase": row.get("phase"),
            "objects_inserted": row.get("objects_inserted") or 0,
            "anon_bytes": tool.get("anon_bytes") or 0,
            "rss_bytes": tool.get("rss_bytes") or 0,
            "mem_available_bytes": (row.get("coordinator_meminfo") or {}).get("MemAvailable"),
            "verify_rate_objects_s": row.get("verify_rate_objects_s"),
            "verify_objects": row.get("verify_objects"),
        })

    return {
        "id": spec["id"],
        "arm": spec["arm"],
        "allocator": spec["allocator"],
        "batches": spec["batches"],
        "case_dir": spec["dir"],
        "case_id": matrix["case_id"],
        **engine_revision(evidence, spec["dir"]),
        "failure": summary.get("failure"),
        "objects_expected": matrix["expected_objects"],
        "objects": state.get("objects"),
        "input_copy_s": state.get("input_copy_seconds"),
        "restore_s": state.get("phase_seconds"),
        "verify_s": state.get("verify_elapsed_s"),
        "max_pending_bytes": matrix.get("max_pending_bytes"),
        "queued_write_bytes_peak": max(
            (row.get("adapter_metrics") or {}).get("write_concurrent_queue_bytes_peak", 0)
            for row in series),
        "milestones_s": milestones,
        "samples": samples,
        "heap_statistics": heap_statistics(case_dir),
    }


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--evidence-root", required=True, type=Path)
    parser.add_argument("--data-dir", type=Path, default=DEFAULT_DATA)
    args = parser.parse_args(argv)
    evidence = args.evidence_root
    args.data_dir.mkdir(parents=True, exist_ok=True)

    outputs, cases = {}, []
    for filename, (arm, case_dirs) in WORKLOAD_SETS.items():
        outputs[filename], file_cases = extract_workloads(evidence, arm, case_dirs)
        cases += [{"rows_file": filename, **c} for c in file_cases]
    outputs["cases.json"] = cases
    outputs["restores.json"] = [extract_restore(evidence, spec) for spec in RESTORES]

    for filename, payload in outputs.items():
        target = args.data_dir / filename
        target.write_text(json.dumps(payload, indent=1) + "\n")
        print(f"wrote {target}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
