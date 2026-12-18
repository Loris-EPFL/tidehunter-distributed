#!/usr/bin/env python3
"""Extract compact paper data from a next-six campaign output root.

Accepted layout (local or remote via ~/th/dssh):

    out-next-six-<H8>/0N-*/results/case-checkpoints/*.tar.gz

Roles are discovered from the 0N directory names: W1-a/W1-b, W3-a/W3-b,
W2 (distributed Sui restore), and W2N (native Sui restore). W1 rows combine
the 4+16 KiB and 1 KiB cases; W3 rows combine the same pairs. Restore roles
emit time-series, run-summary, phase-timing, summarized phase events, and a
small case summary. Only small normalized JSON files are written locally.

Examples:
    python3 plots/extract_campaign.py --out-root /local/out-next-six-abcd1234
    python3 plots/extract_campaign.py --remote-out-root ~/th/fc/out-next-six-abcd1234
    python3 plots/extract_campaign.py --emit-json --out-root /local/out --only w2,w2n
"""

from __future__ import annotations

import argparse
import base64
import json
import os
import re
import shlex
import subprocess
import sys
import tarfile
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
DEFAULT_DATA = ROOT / "data"
ROLE_ORDER = ["w1a", "w1b", "w3a", "w3b", "w2", "w2n"]
REPEATED_EVENT_NAMES = {"CHECKPOINT_FETCH", "PHASE_VERIFY:progress"}
ROW_SCALAR_FIELDS = (
    "client_cpu_utilisation",
    "device_read_ops_per_key",
    "device_read_bytes_per_key",
    "device_read_bytes_per_call",
    "device_write_ops_per_key",
    "device_write_bytes_per_key",
    "device_write_bytes_per_call",
    "device_read_bytes",
    "device_write_bytes",
    "device_read_ops",
    "device_write_ops",
    "device_process_read_bytes",
    "device_process_write_bytes",
    "value_bytes_written",
    "value_bytes_expected",
    "owner_footprint_bytes_per_value_byte",
    "owner_cache_residency_bytes",
    "owner_cache_served_bytes",
    "owner_hit_ratio",
    "fill_ops_per_second",
    "coordinator_cache_bytes",
    "elapsed_seconds",
    "clean_exit",
    "frame_packing",
    "copy_bytes_avoided",
    "engine_share",
)


def classify_role(name: str):
    low = name.lower()
    if any(tag in low for tag in ("control-log", "refused", "credentials-gate")):
        return None
    if "sui_restore_native" in low or re.search(r"(^|[^a-z0-9])w2n([^a-z0-9]|$)", low):
        return "w2n"
    if "sui_restore" in low or re.search(r"(^|[^a-z0-9])w2([^a-z0-9]|$)", low):
        return "w2"
    for role in ("w1a", "w1b", "w3a", "w3b"):
        stamp = role[0] + role[1] + "[-_]?" + role[2]
        if re.search(rf"(^|[^a-z0-9]){stamp}([^a-z0-9]|$)", low):
            return role
    return None


def parse_case_value_size(case_id: str, phases: list) -> int:
    for row in phases:
        argv = row.get("argv") or []
        for i, token in enumerate(argv):
            if token == "--write-size" and i + 1 < len(argv):
                try:
                    return int(argv[i + 1])
                except (TypeError, ValueError):
                    pass
    m = re.search(r"(?:^|[-_])(1024|4096|16384)(?:[-_]|$)", case_id or "")
    if m:
        return int(m.group(1))
    raise ValueError(f"cannot determine value size for case {case_id!r}")


def to_float(value):
    if value is None:
        return None
    try:
        return float(value)
    except (TypeError, ValueError):
        return None


def normalize_workload_row(row, value_size: int, case_id: str, role: str):
    if not isinstance(row, dict):
        return None
    workload_obj = row.get("workload")
    if isinstance(workload_obj, dict):
        workload_name = workload_obj.get("name")
    elif isinstance(workload_obj, str):
        workload_name = workload_obj
    else:
        workload_name = row.get("name")
    if not workload_name:
        return None
    calls = to_float(row.get("calls_per_second"))
    if calls is None:
        calls = to_float(row.get("ops_per_second"))
    if calls is None or calls <= 0:
        return None
    latency_obj = row.get("latency_micros")
    if not isinstance(latency_obj, dict):
        latency_obj = {}

    def pick(*values):
        for value in values:
            number = to_float(value)
            if number is not None:
                return number
        return None

    p50 = pick(row.get("p50_micros"), row.get("latency_p50_us"), latency_obj.get("p50"))
    p99 = pick(row.get("p99_micros"), row.get("latency_p99_us"), latency_obj.get("p99"))
    keys = pick(row.get("keys_per_second"))
    if keys is None:
        batch = None
        if isinstance(workload_obj, dict):
            batch = workload_obj.get("write_batch_size") or workload_obj.get(
                "read_batch_size"
            )
        batch = batch or row.get("write_batch_size") or row.get("read_batch_size") or 1
        keys = calls * to_float(batch)

    out = {
        "workload": workload_name,
        "value_size": value_size,
        "callers": row.get("callers")
        or (workload_obj.get("callers") if isinstance(workload_obj, dict) else None),
        "calls_per_second": calls,
        "keys_per_second": keys,
        "p50_micros": p50,
        "p99_micros": p99,
        "source_case": case_id,
        "source_fleet": role,
    }
    for field in ROW_SCALAR_FIELDS:
        if field in row:
            out[field] = row[field]
    return out


def summarize_phase_events(raw):
    events = raw.get("events") if isinstance(raw, dict) else raw
    if not isinstance(events, list):
        raise ValueError("phase-events.json does not contain an event list")
    non_repetitive = []
    partition_events = []
    for event in events:
        name = event.get("name")
        if name == "OBJECT_PARTITION_DONE":
            partition_events.append(event)
        elif name in REPEATED_EVENT_NAMES:
            continue
        else:
            non_repetitive.append(event)
    summary = {
        "non_repetitive_events": non_repetitive,
        "object_partition_done_count": len(partition_events),
    }
    if partition_events:
        summary["object_partition_done_first"] = partition_events[0]
        summary["object_partition_done_last"] = partition_events[-1]
    return summary


def extract_restore_bundle(role: str, out_dir: Path) -> dict:
    checkpoint_dir = out_dir / "results" / "case-checkpoints"
    candidates = sorted(checkpoint_dir.glob("*.tar.gz"))
    if not candidates:
        raise FileNotFoundError(f"no case checkpoints under {checkpoint_dir}")

    chosen = None
    chosen_summary = None
    for archive in candidates:
        try:
            with tarfile.open(archive, "r:gz") as tf:
                rs = json.load(tf.extractfile("run-summary.json"))
        except Exception:
            continue
        state = rs.get("phase_state") or {}
        done = (
            state.get("last_event") == "restore_complete"
            and rs.get("failure") is None
        )
        if chosen is None or done:
            chosen = archive
            chosen_summary = rs
            if done:
                break
    if chosen is None:
        chosen = candidates[-1]

    with tarfile.open(chosen, "r:gz") as tf:
        names = set(tf.getnames())
        required = {"time-series.json", "run-summary.json", "phase_timing.json"}
        missing = required - names
        if missing:
            raise KeyError(f"{chosen} missing {sorted(missing)}")
        time_series = json.load(tf.extractfile("time-series.json"))
        run_summary = chosen_summary or json.load(tf.extractfile("run-summary.json"))
        phase_timing = json.load(tf.extractfile("phase_timing.json"))
        phase_events = (
            json.load(tf.extractfile("phase-events.json"))
            if "phase-events.json" in names
            else []
        )
    phase_events_summary = summarize_phase_events(phase_events)
    state = run_summary.get("phase_state") or {}
    case_summary = {
        "case_id": run_summary.get("case_id") or phase_timing.get("case_id"),
        "archive": chosen.name,
        "input_copy_seconds": state.get("input_copy_seconds"),
        "phase_seconds": state.get("phase_seconds"),
        "verify_elapsed_s": state.get("verify_elapsed_s"),
        "objects": state.get("objects") or state.get("verify_objects"),
        "failure": run_summary.get("failure"),
    }
    prefix = "w2n" if role == "w2n" else "w2"
    return {
        f"{prefix}-time-series.json": time_series,
        f"{prefix}-run-summary.json": run_summary,
        f"{prefix}-phase-timing.json": phase_timing,
        f"{prefix}-phase-events-summary.json": phase_events_summary,
        f"{prefix}-case-summary.json": case_summary,
    }


def extract_workload_rows(roles, out_dirs: dict) -> list:
    rows = []
    for role in roles:
        for out_dir in out_dirs.get(role, []):
            checkpoint_dir = out_dir / "results" / "case-checkpoints"
            for archive in sorted(checkpoint_dir.glob("*.tar.gz")):
                with tarfile.open(archive, "r:gz") as tf:
                    names = set(tf.getnames())
                    if "paper_result.json" in names:
                        result_name = "paper_result.json"
                    elif "paper_result.partial.json" in names:
                        result_name = "paper_result.partial.json"
                    else:
                        continue
                    result = json.load(tf.extractfile(result_name))
                phases = result.get("phases") or []
                case_id = result.get("case_id") or archive.stem
                value_size = parse_case_value_size(case_id, phases)
                for phase in phases:
                    row = normalize_workload_row(phase, value_size, case_id, role)
                    if row is not None:
                        rows.append(row)
    rows.sort(key=lambda r: (r["value_size"], r["workload"], r.get("callers") or 0))
    return rows


def extract_output_root(out_root: Path, only: set | None = None) -> dict:
    out_root = Path(out_root)
    if not out_root.is_dir():
        raise FileNotFoundError(f"output root is not a directory: {out_root}")
    out_dirs: dict[str, list[Path]] = {role: [] for role in ROLE_ORDER}
    for child in sorted(out_root.iterdir()):
        if not child.is_dir():
            continue
        role = classify_role(child.name)
        if role and (only is None or role in only):
            out_dirs[role].append(child)

    emitted = {}
    missing = [role for role in ROLE_ORDER if (only is None or role in only) and not out_dirs[role]]
    if missing:
        print(
            "extract_campaign: roles not present under output root: "
            + ", ".join(missing),
            file=sys.stderr,
        )

    w1_roles = [r for r in ("w1a", "w1b") if out_dirs[r]]
    w3_roles = [r for r in ("w3a", "w3b") if out_dirs[r]]
    if w1_roles:
        emitted["w1-rows.json"] = extract_workload_rows(w1_roles, out_dirs)
    if w3_roles:
        emitted["w3-rows.json"] = extract_workload_rows(w3_roles, out_dirs)
    for role in ("w2", "w2n"):
        if out_dirs[role]:
            # Use the newest matching output directory if a retry produced two.
            emitted.update(extract_restore_bundle(role, out_dirs[role][-1]))
    return emitted


def emit_from_remote(remote_out_root: str, only: set | None) -> dict:
    script_b64 = base64.b64encode(Path(__file__).read_bytes()).decode("ascii")
    args = ["--emit-json", "--out-root", remote_out_root]
    if only:
        args += ["--only", ",".join(sorted(only))]
    shell = (
        f"echo {shlex.quote(script_b64)} | base64 -d | python3 - "
        + " ".join(shlex.quote(arg) for arg in args)
    )
    dssh = os.path.expanduser("~/th/dssh")
    proc = subprocess.run(
        [dssh, "bash -s"],
        input=shell,
        text=True,
        capture_output=True,
        check=False,
    )
    if proc.returncode != 0:
        raise RuntimeError(
            "remote extraction failed: " + (proc.stderr or proc.stdout).strip()
        )
    if proc.stderr:
        print(proc.stderr, file=sys.stderr, end="")
    return json.loads(proc.stdout)


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--out-root", help="local out-next-six-<H8> directory")
    parser.add_argument(
        "--remote-out-root", help="desktop out-next-six-<H8> path via ~/th/dssh"
    )
    parser.add_argument(
        "--data-dir",
        default=str(DEFAULT_DATA),
        help="local directory to write normalized JSON files (default: data/)",
    )
    parser.add_argument(
        "--only",
        help="comma list of roles (w1a,w1b,w3a,w3b,w2,w2n); default: all present",
    )
    parser.add_argument(
        "--emit-json",
        action="store_true",
        help="print extracted files as one JSON object instead of writing files",
    )
    args = parser.parse_args(argv)
    if not args.out_root and not args.remote_out_root:
        parser.error("one of --out-root or --remote-out-root is required")
    only = set(args.only.split(",")) if args.only else None

    if args.remote_out_root:
        emitted = emit_from_remote(args.remote_out_root, only)
    else:
        emitted = extract_output_root(Path(args.out_root), only)

    if args.emit_json:
        json.dump(emitted, sys.stdout)
        sys.stdout.write("\n")
        return 0

    data_dir = Path(args.data_dir)
    data_dir.mkdir(parents=True, exist_ok=True)
    for filename, payload in emitted.items():
        target = data_dir / filename
        target.write_text(json.dumps(payload, indent=1) + "\n")
        print(f"wrote {target}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
