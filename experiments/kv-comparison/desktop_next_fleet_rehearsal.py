#!/usr/bin/env python3
"""Desktop rehearsal of every next-fleet paper cell, both matched arms.

The run exercises the cloud case path (`paper_campaign.run_case`) on the
local one-owner TCP harness for the three value sizes (1 KiB, 4 KiB, 16 KiB)
and both arms (distributed and native) with a small dataset. Every case
starts its owners where applicable, fills, reopens, runs a plain read, a
mixed row, a batch write and a post-write read, saves the index at phase end,
stops, archives its evidence, exports its metrics, and is checked against the
same case admission functions and postcheck rules as the cloud run. After all
six cases the native and distributed phases are compared field by field with
the matched-settings profile. A failed postcheck, settings mismatch, kernel
defect, leak or cleanup failure makes the command return non-zero.

Counts, geometry and documents only: the run is not a timing comparison.
"""
from __future__ import annotations

import argparse
import copy
import json
import os
from pathlib import Path
import shutil
import sys
import time
import traceback

import yaml

HERE = Path(__file__).resolve().parent
if str(HERE) in sys.path:
    sys.path.remove(str(HERE))
sys.path.insert(0, str(HERE))
for extra in (HERE / "observability", HERE.parent / "gcp-rdma"):
    if str(extra) not in sys.path:
        sys.path.append(str(extra))

import cloud_campaign
import cloud_controller
import desktop_counter_ab as base
import matched_settings
import next_fleet_campaign as campaign
import paper_campaign
import read_allowance
from observability import campaign_exporter

REHEARSAL_PROFILE = "desktop_rehearsal"
REHEARSAL_ENTRIES = 1200
REHEARSAL_WRITE_THREADS = 4
REHEARSAL_WORKLOADS = (
    "read-c1", "mix50-c8", "write-batch-k4-c16", "read-c16-post",
)
REHEARSAL_MEMORY_MIB = 101 * 1024
PARAMETERS_NAME = "rehearsal-parameters.yaml"


def _small_job(selection, value_size):
    source = next(job for job in campaign.fleet_cells(selection)
                  if job["value_size"] == value_size)
    job = copy.deepcopy(source)
    workloads = {workload["name"]: workload
                 for workload in job["paper"]["workloads"]}
    missing = [name for name in REHEARSAL_WORKLOADS if name not in workloads]
    if missing:
        raise RuntimeError(f"{selection} {value_size} lacks rehearsal rows: {missing}")
    job["paper"]["workloads"] = [copy.deepcopy(workloads[name])
                                 for name in REHEARSAL_WORKLOADS]
    entries = REHEARSAL_ENTRIES
    if entries % REHEARSAL_WRITE_THREADS:
        raise RuntimeError("rehearsal entries must divide by write threads")
    job["paper"]["entries"] = entries
    job["keys"] = entries
    job["paper"]["write_threads"] = REHEARSAL_WRITE_THREADS
    job["paper"]["writes_per_thread"] = entries // REHEARSAL_WRITE_THREADS
    job["paper"]["threads"] = 12
    job["paper"]["max_maps"] = 8
    job["paper"]["snapshot_written_bytes"] = 1 << 30
    job["paper"]["measurement_seconds"] = 2
    job["paper"]["gap_seconds"] = 0
    job["paper"]["cooldown_seconds"] = 0
    job["paper"]["measure_open"] = True
    if job["backend"] != "native":
        job["owner_count"] = 1
        job["read_lanes"] = 8
        job["owner_wal_geometry"] = "research"
        job["owner_wal_file_bytes"] = 8 * 1024 * 1024
        job["coordinator_cache_bytes"] = 0
        job["coordinator_read_memory_allowance_bytes"] = max(
            read_allowance.coordinator_read_allowance_bytes(
                owners=1, read_lanes=16, coordinator_cpus=16, requests=32,
                poll_queues=0, cache_bytes=0),
            read_allowance.coordinator_read_allowance_bytes(
                owners=1, read_lanes=8, coordinator_cpus=16, requests=32,
                poll_queues=1, cache_bytes=0))
        job.pop("cpu_dma_latency", None)
    else:
        for key in ("owner_count", "read_lanes", "owner_wal_geometry",
                    "owner_wal_file_bytes", "coordinator_cache_bytes",
                    "coordinator_read_memory_allowance_bytes",
                    "cpu_dma_latency"):
            job.pop(key, None)
    job["case_id"] = "REH-" + job["case_id"]
    return job


def rehearsal_jobs():
    """The six next-fleet paper cells at rehearsal size, both arms."""
    jobs = []
    for selection in campaign.PAPER_SELECTIONS:
        for value_size, _ in campaign.FLEET_BY_SELECTION[selection]["fills"]:
            jobs.append(_small_job(selection, value_size))
    return jobs


def rehearsal_parameters():
    """The exact paper-benchmark parameters file for the rehearsal profile."""
    values = matched_settings.profile_values(REHEARSAL_PROFILE)
    return {
        "db_parameters": {
            "frag_size": values["frag_size"],
            "max_maps": values["max_maps"],
            "max_dirty_keys": values["max_dirty_keys"],
            "snapshot_written_bytes": values["snapshot_written_bytes"],
            "snapshot_unload_threshold": values["snapshot_unload_threshold"],
            "unload_jitter_pct": values["unload_jitter_pct"],
            "direct_io": values["direct_io"],
            "num_flusher_threads": values["num_flusher_threads"],
            "sync_flush": values["sync_flush"],
            "wal_file_size": values["wal_file_size"],
        },
        "stress_client_parameters": {},
    }


def write_parameters(path):
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(yaml.safe_dump(rehearsal_parameters(), sort_keys=True))
    return path


def _dump(path, value):
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(value, indent=2, sort_keys=True) + "\n")


def _row_context(job):
    return {"machine_type": "z4m-highmem-16",
            "owner_hosts": 1 if job.get("owner_count") else 0}


def _postcheck_result(job, receipt, result):
    """Postcheck the paper harness result before any archive or export."""
    if receipt.get("status") != "completed":
        raise RuntimeError(f"{job['case_id']}: receipt status {receipt.get('status')!r}")
    if receipt.get("error") is not None:
        raise RuntimeError(f"{job['case_id']}: receipt error {receipt['error']!r}")
    if not isinstance(result, dict) or result.get("case_id") != job["case_id"]:
        raise RuntimeError(f"{job['case_id']}: paper result case identity differs")
    expected = [workload["name"] for workload in job["paper"]["workloads"]]
    phases = list(result.get("phases", ()))
    observed = [(phase.get("workload") or {}).get("name") for phase in phases]
    if observed != expected:
        raise RuntimeError(
            f"{job['case_id']}: row order {observed!r} != {expected!r}")
    fill = result.get("fill")
    reopen = result.get("reopen")
    if not isinstance(fill, dict) or not isinstance(reopen, dict):
        raise RuntimeError(f"{job['case_id']}: fill or reopen phase missing")
    if (reopen.get("workload") or {}).get("kind") != "reopen":
        raise RuntimeError(f"{job['case_id']}: reopen probe has wrong workload")
    checked = [("fill", fill), ("reopen", reopen)]
    checked.extend((phase["workload"]["name"], phase) for phase in phases)
    for name, phase in checked:
        if not phase.get("phase_end_index_save"):
            raise RuntimeError(f"{job['case_id']}/{name}: index save missing")
        if phase.get("effective_settings_error"):
            raise RuntimeError(
                f"{job['case_id']}/{name}: settings evidence error "
                f"{phase['effective_settings_error']}")
        if phase.get("effective_settings") != "effective-settings.json":
            raise RuntimeError(f"{job['case_id']}/{name}: settings evidence missing")
        if job["backend"] != "native":
            if not isinstance(phase.get("read_counters"), dict):
                raise RuntimeError(f"{job['case_id']}/{name}: read bracket missing")
            for field in ("grant_hits", "submit_samples"):
                if phase.get(field) is None:
                    raise RuntimeError(f"{job['case_id']}/{name}: {field} missing")
    rows = paper_campaign._paper_phase_rows(result, _row_context(job), job)
    if [row["workload"] for row in rows] != expected:
        raise RuntimeError(f"{job['case_id']}: report rows differ from phases")
    return rows


def _phase_evidence_paths(job, case_dir, result):
    """The relative effective-settings paths of one case, in phase order."""
    paths = ["fill/effective-settings.json", "reopen/effective-settings.json"]
    names = [(phase.get("workload") or {}).get("name")
             for phase in result.get("phases", ())]
    if names != [workload["name"] for workload in job["paper"]["workloads"]]:
        raise RuntimeError(f"{job['case_id']}: phase names differ")
    paths.extend(f"workloads/{name}/effective-settings.json" for name in names)
    return paths


def _verify_phase_settings(job, case_dir, result, evidence_paths):
    """Load each phase's engine-written effective settings."""
    loaded = []
    for relative in evidence_paths:
        path = Path(case_dir) / relative
        if not path.is_file():
            raise RuntimeError(f"{job['case_id']}: missing {relative}")
        document = matched_settings.phase_evidence(path)
        expected_arm = "native" if job["backend"] == "native" else "distributed"
        if document.get("arm") != expected_arm:
            raise RuntimeError(
                f"{job['case_id']}: {relative} arm {document.get('arm')!r} != {expected_arm}")
        loaded.append({"path": relative, "arm": document["arm"]})
    return loaded


def _export_metrics(job, result, rows, path):
    """Write the offline Prometheus text export of one rehearsal case."""
    labels = {
        "case_id": job["case_id"],
        "selection": job["selection"],
        "backend": job["backend"],
        "value_size": str(job["value_size"]),
    }
    text = campaign_exporter.terminal_metrics(
        {"status": "completed"}, labels)
    phases = [("fill", result["fill"]), ("reopen", result["reopen"])]
    phases.extend(((phase.get("workload") or {}).get("name", "workload"), phase)
                  for phase in result.get("phases", ()))
    for name, phase in phases:
        phase_labels = labels | {"phase": name}
        for field, metric in (
                ("ops_per_second", "kv_rehearsal_phase_ops_per_second"),
                ("mean_latency_micros", "kv_rehearsal_phase_mean_latency_microseconds"),
                ("reopen_seconds", "kv_rehearsal_phase_reopen_seconds"),
                ("fill_ops_per_second", "kv_rehearsal_phase_fill_ops_per_second")):
            value = phase.get(field)
            if isinstance(value, (int, float)) and not isinstance(value, bool):
                text += campaign_exporter.sample(metric, value, phase_labels)
    for row in rows:
        row_labels = labels | {"workload": row["workload"]}
        value = row.get("calls_per_second")
        if isinstance(value, (int, float)) and not isinstance(value, bool):
            text += campaign_exporter.sample(
                "kv_rehearsal_row_calls_per_second", value, row_labels)
    Path(path).write_text(text)
    if not text.strip():
        raise RuntimeError(f"{job['case_id']}: empty metrics export")


def _archive_case(case_dir, destination):
    def ignore(directory, names):
        skipped = set()
        for name in names:
            if name in {"database", "prepared", "coordinator"} or name.endswith(".tar.gz"):
                skipped.add(name)
        return skipped
    if Path(destination).exists():
        raise RuntimeError(f"archive destination exists: {destination}")
    shutil.copytree(case_dir, destination, ignore=ignore)


def _run_case(controller, job, case_dir, parameters_path):
    os.environ["TH_LOCAL_UNREVIEWED_CELLS"] = "1"
    controller.root = Path(controller.work_root)
    controller.config = {
        "binary": str(base.OWNER_BINARY),
        "binary_blake2b512": base._sha256(base.OWNER_BINARY),
        "fleet": {
            "instance_type": "desktop-rehearsal",
            "client_memory_mib": REHEARSAL_MEMORY_MIB,
            "server_memory_mib": REHEARSAL_MEMORY_MIB,
        },
    }
    controller.data_path = controller.work_root
    job = copy.deepcopy(job)
    job["paper"]["parameters_path"] = str(parameters_path)
    # Same case admission entry points as the cloud controller calls.
    cloud_campaign.validate_case_job(job)
    cloud_controller.require_supported_nvme_route(job)
    cloud_campaign.admit_live_inflight([job])
    before, _ = base._read_ahead_for(controller.data_path)
    try:
        receipt = paper_campaign.run_case(controller, job, base.Api())
        receipt_path = case_dir / "receipt.json"
        if receipt_path.is_file():
            receipt = json.loads(receipt_path.read_text())
        result_path = case_dir / "paper_result.json"
        if not result_path.is_file():
            raise RuntimeError(f"{job['case_id']}: paper_result.json missing")
        result = json.loads(result_path.read_text())
        recorded = receipt.get("paper_result") or {}
        if (recorded.get("path") != result_path.name
                or recorded.get("sha256") != base._sha256(result_path)):
            raise RuntimeError(f"{job['case_id']}: paper result digest differs")
        rows = _postcheck_result(job, receipt, result)
        evidence_paths = _phase_evidence_paths(job, case_dir, result)
        loaded = _verify_phase_settings(job, case_dir, result, evidence_paths)
        after, _ = base._read_ahead_for(controller.data_path)
        if after != before:
            raise RuntimeError(f"{job['case_id']}: read_ahead_kb changed")
        _export_metrics(job, result, rows, case_dir / "metrics.prom")
        _dump(case_dir / "rows.json", {
            "case_id": job["case_id"], "selection": job["selection"],
            "backend": job["backend"], "value_size": job["value_size"],
            "workloads": [workload["name"] for workload in job["paper"]["workloads"]],
            "rows": rows, "read_ahead_kb": before,
        })
        return {
            "case_id": job["case_id"], "selection": job["selection"],
            "backend": job["backend"], "value_size": job["value_size"],
            "status": "completed",
            "workloads": [workload["name"] for workload in job["paper"]["workloads"]],
            "effective_settings": loaded,
            "read_ahead_kb": before,
            "metrics": "metrics.prom",
        }
    finally:
        try:
            controller.stop_tide()
        except BaseException:
            pass


def _ancestor_pids():
    ancestors = set()
    pid = os.getpid()
    while pid > 1:
        ancestors.add(pid)
        try:
            status = Path(f"/proc/{pid}/status").read_text()
        except OSError:
            break
        parent = next((int(line.split()[1]) for line in status.splitlines()
                       if line.startswith("PPid:")), 0)
        if parent <= 1 or parent == pid:
            break
        pid = parent
    return ancestors


def leak_check(work):
    """No process may reference the work root; no run state may remain."""
    work = Path(work)
    leaked = []
    ancestors = _ancestor_pids()
    needle = str(work).encode()
    for entry in Path("/proc").iterdir():
        if not entry.name.isdigit() or int(entry.name) in ancestors:
            continue
        try:
            cmdline = (entry / "cmdline").read_bytes()
        except OSError:
            continue
        if needle in cmdline:
            leaked.append(int(entry.name))
    if leaked:
        raise RuntimeError(f"processes still reference rehearsal work: {leaked}")
    for path in (work / "dist-data", work / "cases"):
        if path.exists():
            remaining = list(path.iterdir())
            if remaining:
                raise RuntimeError(
                    f"rehearsal work left {path}: {[item.name for item in remaining]}")
    return {"leaked_processes": [], "work_state": "clean"}


def _kernel_bad(summary):
    return (sum(summary["dmesg_bad"].values())
            + sum(summary["journal_bad"].values()))


def _compare_all_settings(evidence):
    native, distributed = {}, {}
    for record in evidence:
        if record["backend"] == "native":
            native[record["value_size"]] = record
        else:
            distributed[record["value_size"]] = record
    comparisons = []
    if set(native) != set(distributed):
        raise matched_settings.MatchedSettingsError(
            f"rehearsal arm coverage differs: native={sorted(native)} "
            f"distributed={sorted(distributed)}")
    for size in sorted(native):
        n_dir = Path(native[size]["archive"])
        d_dir = Path(distributed[size]["archive"])
        n_paths = [item["path"] for item in native[size]["effective_settings"]]
        d_paths = [item["path"] for item in distributed[size]["effective_settings"]]
        if n_paths != d_paths:
            raise matched_settings.MatchedSettingsError(
                f"rehearsal phase paths differ at {size} B: {n_paths} != {d_paths}")
        for relative in n_paths:
            result = matched_settings.compare_phase_files(
                n_dir / relative, d_dir / relative, REHEARSAL_PROFILE)
            comparisons.append({
                "value_size": size, "phase": relative,
                "matched": result["matched"],
                "profile": result["profile"],
            })
    return comparisons


def main(argv=None):
    parser = argparse.ArgumentParser()
    parser.add_argument("--evidence", type=Path, required=True)
    parser.add_argument("--work", type=Path, required=True)
    parser.add_argument("--only", default=None,
                        help="debug subset: case_id substring (settings check skipped)")
    args = parser.parse_args(argv)
    evidence = args.evidence.resolve()
    work = args.work.resolve()
    if evidence.exists():
        raise SystemExit(f"evidence directory exists: {evidence}")
    if work.exists():
        raise SystemExit(f"work directory exists: {work}")
    evidence.mkdir(parents=True)
    work.mkdir(parents=True)
    before_kernel, before_dmesg, before_journal = base.kernel_summary()
    (evidence / "dmesg-before.txt").write_text(before_dmesg)
    (evidence / "journal-before.txt").write_text(before_journal)
    parameters = write_parameters(work / PARAMETERS_NAME)
    jobs = rehearsal_jobs()
    if args.only is not None:
        jobs = [job for job in jobs if args.only in job["case_id"]]
        if not jobs:
            raise SystemExit("--only selected no rehearsal case")
    controller = base.LocalHarnessController(work, base.OWNER_BINARY)
    records, errors = [], []
    complete = False
    settings = None
    leak = None
    cleanup_error = None
    started = time.monotonic()
    try:
        for job in jobs:
            case_dir = work / "cases" / job["case_id"]
            archive = evidence / "cases" / job["case_id"]
            record = {
                "case_id": job["case_id"], "selection": job["selection"],
                "backend": job["backend"], "value_size": job["value_size"],
                "archive": str(archive),
            }
            try:
                result = _run_case(controller, job, case_dir, parameters)
                record.update(result)
                record["status"] = "completed"
            except BaseException as exc:
                record.update({
                    "status": "failed",
                    "error": f"{type(exc).__name__}: {exc}",
                    "traceback": traceback.format_exc()[-4096:],
                })
                errors.append({"case_id": job["case_id"],
                               "error": record["error"]})
                try:
                    controller.stop_tide()
                except BaseException:
                    pass
            if case_dir.exists() and not archive.exists():
                try:
                    _archive_case(case_dir, archive)
                    record["archive"] = str(archive)
                except BaseException as exc:
                    record["archive_error"] = f"{type(exc).__name__}: {exc}"
            if record["status"] == "completed":
                records.append(record)
            else:
                records.append(record)
            # Remove each finished case tree; evidence lives in the archive.
            try:
                if case_dir.exists():
                    shutil.rmtree(case_dir)
            except BaseException as exc:
                errors.append({"case_id": job["case_id"],
                               "error": f"cleanup: {type(exc).__name__}: {exc}"})
            if record["status"] != "completed":
                break
        if not errors:
            if args.only is not None:
                settings = {"skipped": "debug --only subset"}
            else:
                try:
                    settings = _compare_all_settings(records)
                    errors.extend(
                        {"case_id": "settings", "error": f"settings mismatch at {row}"}
                        for row in settings if not row["matched"])
                except BaseException as exc:
                    errors.append({"case_id": "settings",
                                   "error": f"{type(exc).__name__}: {exc}"})
        try:
            leak = leak_check(work)
        except BaseException as exc:
            errors.append({"case_id": "leak", "error": f"{type(exc).__name__}: {exc}"})
        after_kernel, after_dmesg, after_journal = base.kernel_summary()
        (evidence / "dmesg-after.txt").write_text(after_dmesg)
        (evidence / "journal-after.txt").write_text(after_journal)
        for name in ("dmesg_bad", "journal_bad"):
            for pattern, count in after_kernel[name].items():
                if count > before_kernel[name].get(pattern, 0):
                    errors.append({"case_id": "kernel",
                                   "error": f"new {name} {pattern}: "
                                            f"{before_kernel[name].get(pattern, 0)} -> {count}"})
        complete = not errors
    finally:
        try:
            controller.stop_tide()
        except BaseException as exc:
            cleanup_error = f"{type(exc).__name__}: {exc}"
        try:
            if work.exists():
                shutil.rmtree(work)
        except BaseException as exc:
            cleanup_error = (cleanup_error + "; " if cleanup_error else "") + (
                f"work removal: {type(exc).__name__}: {exc}")
        if cleanup_error:
            errors.append({"case_id": "cleanup", "error": cleanup_error})
            complete = False
        _dump(evidence / "rehearsal.json", {
            "schema_version": 1, "complete": complete,
            "case_count": len(records), "cases": records,
            "settings_check": settings, "errors": errors,
            "leak_check": leak, "cleanup_error": cleanup_error,
            "work_directory": str(work), "removed_work": not work.exists(),
            "duration_seconds": round(time.monotonic() - started, 3),
            "package": str(base.PACKAGE),
            "paper_binary_sha256": base._sha256(base.PAPER_BINARY),
            "owner_binary_sha256": base._sha256(base.OWNER_BINARY),
            "parameters": str(evidence / "rehearsal-parameters.yaml"),
        })
        try:
            shutil.copy2(parameters, evidence / "rehearsal-parameters.yaml")
        except OSError:
            pass
        print(json.dumps({"complete": complete, "cases": len(records),
                          "errors": errors}, sort_keys=True))
    return 0 if complete else 1


if __name__ == "__main__":
    sys.exit(main())
