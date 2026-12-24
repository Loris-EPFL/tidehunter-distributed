#!/usr/bin/env python3
"""Desktop rehearsal of all six next-fleet windows, both arms of every pair.

One command runs, at small size on the desktop, the paper cells of W1-a, W1-b,
W3-a and W3-b through the cloud case path (`paper_campaign.run_case`) and the
Sui restore of W2 and W2N through the cloud controller (`Controller.run_case`).
Every case passes the same admission functions and postcheck rules as the cloud
run, its evidence is archived and its work is removed. Each distributed case is
then compared field by field with its native twin with the matched-settings
profile. A failed postcheck, settings difference, archive or cleanup failure,
left-over process or new kernel defect makes the command return non-zero. A
`--only` subset is never a complete rehearsal and also returns non-zero.

Counts, geometry and documents only: the run is not a timing comparison.
"""
from __future__ import annotations

import argparse
import copy
import datetime as dt
import hashlib
import json
import os
from pathlib import Path
import resource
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
SUI_PROFILE = "desktop_sui_rehearsal"
RESTORE_CASE_IDS = {campaign.W2: "REH-SUIR-r0", campaign.W2N: "REH-SUIRN-r0"}
REHEARSAL_ENTRIES = 1200
REHEARSAL_SECONDS = 2
REHEARSAL_WRITE_THREADS = 4
REHEARSAL_MEMORY_MIB = 101 * 1024
# The cloud units' `LimitNOFILE`. A container's soft limit of 2048 runs out once
# the archive holds a few hundred sealed WAL files.
UNIT_NOFILE = 524288
PARAMETERS_NAME = "rehearsal-parameters.yaml"


def _small_job(selection, value_size, entries, measurement_seconds):
    source = next(job for job in campaign.fleet_cells(selection)
                  if job["value_size"] == value_size and not job.get("probe"))
    job = copy.deepcopy(source)
    if entries % REHEARSAL_WRITE_THREADS:
        raise RuntimeError("rehearsal entries must divide by write threads")
    job["paper"]["entries"] = entries
    job["keys"] = entries
    job["paper"]["write_threads"] = REHEARSAL_WRITE_THREADS
    job["paper"]["writes_per_thread"] = entries // REHEARSAL_WRITE_THREADS
    job["paper"]["threads"] = 12
    job["paper"]["max_maps"] = 8
    job["paper"]["snapshot_written_bytes"] = 1 << 30
    job["paper"]["measurement_seconds"] = measurement_seconds
    job["paper"]["gap_seconds"] = 0
    job["paper"]["cooldown_seconds"] = 0
    job["paper"]["measure_open"] = True
    if job["backend"] != "native":
        job["owner_count"] = 1
        job["owner_wal_geometry"] = "research"
        job["owner_wal_file_bytes"] = matched_settings.DESKTOP_REHEARSAL_VALUES[
            "owner_wal_file_bytes"]
        job["coordinator_cache_bytes"] = 0
        job["coordinator_read_memory_allowance_bytes"] = (
            read_allowance.coordinator_read_allowance_bytes(
                owners=1, cache_bytes=0, max_pending_reads=256,
                pending_read_bytes=64 * 1024**2))
        job.pop("cpu_dma_latency", None)
    else:
        for key in ("owner_count", "read_lanes", "owner_wal_geometry",
                    "owner_wal_file_bytes", "coordinator_cache_bytes",
                    "coordinator_read_memory_allowance_bytes",
                    "cpu_dma_latency"):
            job.pop(key, None)
    job["case_id"] = "REH-" + job["case_id"]
    return job


def rehearsal_jobs(entries=REHEARSAL_ENTRIES, measurement_seconds=REHEARSAL_SECONDS):
    """The six next-fleet paper cells at rehearsal size: every row, both arms."""
    jobs = []
    for selection in campaign.PAPER_SELECTIONS:
        for value_size, _ in campaign.FLEET_BY_SELECTION[selection]["fills"]:
            jobs.append(_small_job(selection, value_size, entries, measurement_seconds))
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


def restore_job(selection, inputs):
    """One Sui restore window on the desktop fixture, with the cloud job values."""
    native = selection == campaign.W2N
    job = copy.deepcopy(campaign.W2N_JOB if native else campaign.W2_JOB)
    job.update({
        "case_id": RESTORE_CASE_IDS[selection],
        "selection": selection,
        "epoch": inputs.epoch,
        "network": inputs.network,
        "chain_override": inputs.chain_override,
        "databases": ["live/store/perpetual", "live/checkpoints",
                      f"live/store/epoch_{inputs.epoch}",
                      f"live/store/epoch_{inputs.epoch + 1}"],
        "input_uri": str(inputs.fixture),
        "input_manifest_sha256": base._sha256(inputs.fixture / "SHA256SUMS"),
        "sui_tool_sha256": base._sha256(
            inputs.sui_tool_native if native else inputs.sui_tool),
        "metrics_port": 19187,
    })
    if not native:
        job.update({"schema_dir": str(inputs.schema), "transport": "tcp",
                    "live_transport": "tcp"})
    if inputs.sui_node is not None:
        epochs = json.loads((inputs.fixture / "checkpoints/epochs.json").read_text())
        last = epochs[inputs.epoch]
        highest = max(int(path.name.split(".")[0])
                      for path in (inputs.fixture / "checkpoints").glob("*.binpb.zst"))
        warmup = 30
        # Three equal parts that reach past the next epoch change.
        size = (highest - last - warmup) // 3
        end = last + warmup + 3 * size
        # A restarted node preallocates new owner WAL files; the paper tier
        # does not fit a desktop.
        if not native:
            job["owner_wal"] = "harness"
            # As large as the small fragment takes; the cloud job uses 768 MiB.
            job["max_batch_bytes"] = 150 * 1024 * 1024
        job.update({"sui_node_sha256": base._sha256(inputs.sui_node),
                    "catch_up": {
                        "warmup_checkpoints": warmup, "ranges": 3, "range_checkpoints": size,
                        # One checkpoint at a time, or the replay ends before it
                        # can be interrupted.
                        "sample_seconds": 0.05,
                        "env": {"SUI_CHECKPOINT_EXECUTION_MAX_CONCURRENCY": "1"},
                        "restarts": [["TERM", last + warmup + size], ["KILL", end - size]],
                        "audit": str(inputs.state_audit), "schema_dir": str(inputs.schema)}})
    return job


class _LocalRestoreMode:
    """Guest actions run in this process instead of on owner hosts."""

    def __init__(self, config, clients):
        self.config = config
        self.clients = clients

    def validate_config(self, config):
        return config

    def guard(self):
        return {"scope": "local Sui restore rehearsal"}

    def request(self, index, request, *, case, timeout, export):
        del case, timeout, export
        return cloud_controller.guest_operation(
            self.config, dict(request, index=index), self.clients)


def _restore_config(job, inputs, data_root):
    package_root = data_root / "package"
    (package_root / "source").mkdir(parents=True)
    (package_root / "runtime/bin").mkdir(parents=True)
    tools = [(inputs.sui_tool, "sui-tool"), (inputs.sui_tool_native, "sui-tool-native")]
    if inputs.sui_node is not None:
        tools.append((inputs.sui_node, "sui-node"))
    for tool, name in tools:
        shutil.copy2(tool, package_root / "runtime/bin" / name)
        (package_root / "runtime/bin" / name).chmod(0o755)
        # The settings check fails when a tool has no build receipt.
        receipt = tool.with_name(tool.name + ".build.json")
        if receipt.is_file():
            shutil.copy2(receipt, package_root / "runtime/bin" / (name + ".build.json"))
    owners = 0 if job["selection"] == campaign.W2N else job["owners_per_database"]
    nodes = [{"instance_id": f"local-{index}",
              "address": f"127.0.0.{11 + index}",
              "rdma_address": f"127.0.0.{11 + index}"} for index in range(owners)]
    owner_binary = Path(base.OWNER_BINARY)
    return {
        "fleet": {"data_root": str(data_root), "nodes": nodes,
                  "coordinator": {"instance_id": "local-client",
                                  "address": "127.0.0.10"},
                  "instance_type": "desktop-rehearsal",
                  "client_memory_mib": REHEARSAL_MEMORY_MIB,
                  "server_memory_mib": REHEARSAL_MEMORY_MIB},
        "prefix": job["case_id"],
        "binary": str(owner_binary),
        "binary_sha256": base._sha256(owner_binary),
        "binary_blake2b512": hashlib.blake2b(owner_binary.read_bytes()).hexdigest(),
        "source_revision": "0" * 40,
        "source_sha256": "0" * 64,
        "repository_root": str(package_root / "source"),
        "fdb_library_dir": str(package_root / "runtime/lib"),
        "deadline_utc": (dt.datetime.now(dt.timezone.utc)
                         + dt.timedelta(hours=2)).isoformat(),
        "spec": {"selection": job["selection"], "hard_deadline_seconds": 7200,
                 "export_reserve_seconds": 300},
    }


def _restore_case_dir(data_root, job):
    """Where the cloud controller writes the evidence of one restore case."""
    return data_root / "results" / "cases" / job["case_id"]


def _postcheck_restore(job, receipt):
    case = job["case_id"]
    if receipt.get("status") != "completed":
        raise RuntimeError(f"{case}: receipt status {receipt.get('status')!r}")
    if receipt.get("error") is not None:
        raise RuntimeError(f"{case}: receipt error {receipt['error']!r}")
    logs = receipt.get("kernel_logs") or {}
    if "new_bad" not in logs or any(logs["new_bad"].values()):
        raise RuntimeError(f"{case}: kernel log check {logs}")
    teardown = receipt.get("teardown")
    if job["selection"] != campaign.W2N and teardown is None:
        raise RuntimeError(f"{case}: owner teardown evidence missing")
    if teardown is not None and not teardown.get("complete"):
        raise RuntimeError(f"{case}: owner teardown failed {teardown}")
    settings = receipt.get("effective_settings") or {}
    opened = settings.get("opened") or ()
    if (receipt.get("effective_settings_error") or settings.get("errors")
            or settings.get("missing") or not opened
            or sorted(settings.get("databases", ()))
            != sorted(name.replace("/", "__") + ".json" for name in opened)):
        raise RuntimeError(
            f"{case}: settings evidence incomplete "
            f"{receipt.get('effective_settings_error') or settings}")
    return [f"effective-settings/{name}" for name in sorted(settings["databases"])]


NVMET_PORTS = Path("/sys/kernel/config/nvmet/ports")


def left_ports(before, owners, root=NVMET_PORTS):
    """Target ports a failed provisioning left behind: new since the case began,
    in this run's port range and without a subsystem. An owner that stops
    removes only the ports it has linked."""
    return [port for port in sorted(Path(root).glob("*"))
            if port.name not in before
            and 1000 <= int(port.name) < 1000 + 64 * owners
            and not any((port / "subsystems").iterdir())]


def _run_restore_case(job, inputs, data_root):
    """Run one restore through the cloud controller and apply its postchecks."""
    data_root.mkdir(parents=True)
    config = _restore_config(job, inputs, data_root)
    clients = {}
    controller = cloud_controller.Controller(
        config, clients, local_mode=_LocalRestoreMode(config, clients))
    controller.root.mkdir(parents=True, exist_ok=True)
    before = {port.name for port in NVMET_PORTS.glob("*")}
    try:
        receipt = controller.run_case(copy.deepcopy(job))
    finally:
        for port in left_ports(before, job.get("owner_count", 0)):
            port.rmdir()
    paths = _postcheck_restore(job, receipt)
    loaded = _verify_phase_settings(
        job, _restore_case_dir(data_root, job), paths)
    return {"effective_settings": loaded}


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
    # Only the measured rows bracket the live counters; fill and reopen do not.
    for name, phase in zip(expected, phases):
        if job["backend"] != "native":
            if not isinstance(phase.get("read_counters"), dict):
                raise RuntimeError(f"{job['case_id']}/{name}: read bracket missing")
            for field in ("grant_misses", "submit_samples"):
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


def _verify_phase_settings(job, case_dir, evidence_paths):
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


def _run_paper_case(controller, job, case_dir, parameters_path):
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
        loaded = _verify_phase_settings(job, case_dir, evidence_paths)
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
        return {"effective_settings": loaded, "read_ahead_kb": before,
                "metrics": "metrics.prom"}
    finally:
        controller.stop_tide()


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
    for path in (work / "dist-data", work / "cases", work / "restore"):
        if path.exists():
            remaining = list(path.iterdir())
            if remaining:
                raise RuntimeError(
                    f"rehearsal work left {path}: {[item.name for item in remaining]}")
    return {"leaked_processes": [], "work_state": "clean"}


def _kernel_bad(summary):
    return (sum(summary["dmesg_bad"].values())
            + sum(summary["journal_bad"].values()))


def _compare_all_settings(records):
    """Compare every native case with its distributed twin, file by file."""
    pairs = {}
    for record in records:
        key = (record["kind"], record.get("value_size") or 0)
        arm = "native" if record["backend"] == "native" else "distributed"
        pairs.setdefault(key, {})[arm] = record
    comparisons = []
    for (kind, size), pair in sorted(pairs.items()):
        if set(pair) != {"native", "distributed"}:
            raise matched_settings.MatchedSettingsError(
                f"rehearsal pair {kind} {size} has only {sorted(pair)}")
        native, distributed = pair["native"], pair["distributed"]
        n_paths = [item["path"] for item in native["effective_settings"]]
        # A row that tests a distributed transport option has no native twin.
        transport = {f"workloads/{name}/effective-settings.json"
                     for name in distributed.get("transport_rows", ())}
        d_paths = [item["path"] for item in distributed["effective_settings"]
                   if item["path"] not in transport]
        if n_paths != d_paths:
            raise matched_settings.MatchedSettingsError(
                f"rehearsal evidence paths differ for {kind} {size}: "
                f"{n_paths} != {d_paths}")
        profile = REHEARSAL_PROFILE if kind == "paper" else SUI_PROFILE
        for relative in n_paths:
            result = matched_settings.compare_phase_files(
                Path(native["archive"]) / relative,
                Path(distributed["archive"]) / relative, profile)
            comparisons.append({
                "kind": kind, "value_size": size, "evidence": relative,
                "matched": result["matched"], "profile": result["profile"],
            })
    return comparisons


def _error(errors, case_id, error):
    errors.append({"case_id": case_id, "error": f"{type(error).__name__}: {error}"})


def _rehearse(controller, job, inputs, work, evidence, parameters, errors):
    """Run, archive and remove one case; every failure is added to `errors`."""
    restore = job["selection"] in RESTORE_CASE_IDS
    scratch = work / ("restore" if restore else "cases") / job["case_id"]
    case_dir = _restore_case_dir(scratch, job) if restore else scratch
    archive = evidence / "cases" / job["case_id"]
    record = {
        "case_id": job["case_id"], "selection": job["selection"],
        "kind": "sui_restore" if restore else "paper",
        "backend": job["backend"], "value_size": job.get("value_size"),
        "archive": str(archive), "status": "failed",
    }
    if not restore:
        record["transport_rows"] = [row["name"] for row in job["paper"]["workloads"]
                                    if row.get("live_poll_queues") is not None]
    try:
        if restore:
            record.update(_run_restore_case(job, inputs, scratch))
        else:
            record.update(_run_paper_case(controller, job, case_dir, parameters))
        record["status"] = "completed"
    except BaseException as exc:
        _error(errors, job["case_id"], exc)
        record["error"] = errors[-1]["error"]
        record["traceback"] = traceback.format_exc()[-4096:]
        try:
            controller.stop_tide()
        except BaseException as stop:
            _error(errors, job["case_id"], stop)
    try:
        if case_dir.exists():
            _archive_case(case_dir, archive)
        else:
            raise RuntimeError("case left no evidence directory")
        for log in scratch.glob("sui-restore/*/deploy/**/owner.log"):
            logs = archive / "owner-logs"
            logs.mkdir(exist_ok=True)
            shutil.copy2(log, logs / ("-".join(log.parts[-3:-1]) + ".log"))
    except BaseException as exc:
        _error(errors, job["case_id"], exc)
    try:
        if scratch.exists():
            shutil.rmtree(scratch)
    except BaseException as exc:
        _error(errors, job["case_id"], exc)
    return record


def _parse_arguments(argv):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--evidence", type=Path, required=True)
    parser.add_argument("--work", type=Path, required=True)
    parser.add_argument("--only", default=None,
                        help="debug subset by case_id substring; never passes")
    parser.add_argument("--fixture", type=Path, help="Sui restore input with SHA256SUMS")
    parser.add_argument("--schema", type=Path, help="Sui adapter schema directory")
    parser.add_argument("--sui-tool", type=Path, help="sharded-wal sui-tool (W2)")
    parser.add_argument("--sui-tool-native", type=Path, help="native sui-tool (W2N)")
    parser.add_argument("--sui-node", type=Path,
                        help="sharded-wal sui-node; adds the catch-up phase to both restores")
    parser.add_argument("--state-audit", type=Path, help="state auditor for the catch-up phase")
    parser.add_argument("--epoch", type=int, help="epoch of the restore fixture")
    parser.add_argument("--network", default="testnet")
    parser.add_argument("--chain-override", default="testnet")
    parser.add_argument("--entries", type=int, default=REHEARSAL_ENTRIES,
                        help="keys per paper cell")
    parser.add_argument("--measurement-seconds", type=int, default=REHEARSAL_SECONDS,
                        help="length of each paper workload")
    return parser.parse_args(argv)


def main(argv=None):
    args = _parse_arguments(argv)
    evidence = args.evidence.resolve()
    work = args.work.resolve()
    if evidence.exists():
        raise SystemExit(f"evidence directory exists: {evidence}")
    if work.exists():
        raise SystemExit(f"work directory exists: {work}")
    _, hard = resource.getrlimit(resource.RLIMIT_NOFILE)
    resource.setrlimit(resource.RLIMIT_NOFILE, (
        UNIT_NOFILE if hard == resource.RLIM_INFINITY else min(UNIT_NOFILE, hard), hard))
    jobs = rehearsal_jobs(args.entries, args.measurement_seconds)
    restores = [selection for selection, case_id in RESTORE_CASE_IDS.items()
                if args.only is None or args.only in case_id]
    if args.only is not None:
        jobs = [job for job in jobs if args.only in job["case_id"]]
    if restores:
        missing = [name for name in ("fixture", "schema", "sui_tool", "sui_tool_native", "epoch")
                   if getattr(args, name) is None]
        if missing:
            raise SystemExit("the Sui restore cases need: "
                             + ", ".join("--" + name.replace("_", "-") for name in missing))
        for name in ("fixture", "schema", "sui_tool", "sui_tool_native"):
            setattr(args, name, getattr(args, name).resolve(strict=True))
        if (args.sui_node is None) != (args.state_audit is None):
            raise SystemExit("--sui-node and --state-audit go together")
        if args.sui_node is not None:
            args.sui_node = args.sui_node.resolve(strict=True)
            args.state_audit = args.state_audit.resolve(strict=True)
        jobs = jobs + [restore_job(selection, args) for selection in restores]
    if not jobs:
        raise SystemExit("--only selected no rehearsal case")
    evidence.mkdir(parents=True)
    work.mkdir(parents=True)
    before_kernel, before_dmesg, before_journal = base.kernel_summary()
    (evidence / "dmesg-before.txt").write_text(before_dmesg)
    (evidence / "journal-before.txt").write_text(before_journal)
    parameters = write_parameters(evidence / PARAMETERS_NAME)
    controller = base.LocalHarnessController(work, base.OWNER_BINARY)
    records, errors = [], []
    settings = None
    leak = None
    finished = False
    started = time.monotonic()
    try:
        for job in jobs:
            records.append(_rehearse(controller, job, args, work, evidence,
                                     parameters, errors))
            if errors:
                break
        if not errors and args.sui_node is not None and len(records) == 2:
            import sui_catchup
            compared = sui_catchup.compare_audits(
                *(evidence / "cases" / RESTORE_CASE_IDS[selection] / "catch-up"
                  for selection in (campaign.W2, campaign.W2N)))
            _dump(evidence / "audit-compare.json", compared)
            errors.extend({"case_id": "audit", "error": row} for row in compared["failures"])
        if not errors and args.only is None:
            try:
                settings = _compare_all_settings(records)
                errors.extend(
                    {"case_id": "settings", "error": f"settings mismatch at {row}"}
                    for row in settings if not row["matched"])
            except BaseException as exc:
                _error(errors, "settings", exc)
        try:
            leak = leak_check(work)
        except BaseException as exc:
            _error(errors, "leak", exc)
        after_kernel, after_dmesg, after_journal = base.kernel_summary()
        (evidence / "dmesg-after.txt").write_text(after_dmesg)
        (evidence / "journal-after.txt").write_text(after_journal)
        for name in ("dmesg_bad", "journal_bad"):
            for pattern, count in after_kernel[name].items():
                if count > before_kernel[name].get(pattern, 0):
                    errors.append({"case_id": "kernel",
                                   "error": f"new {name} {pattern}: "
                                            f"{before_kernel[name].get(pattern, 0)} -> {count}"})
        finished = True
    finally:
        try:
            controller.stop_tide()
        except BaseException as exc:
            _error(errors, "cleanup", exc)
        try:
            shutil.rmtree(work)
        except BaseException as exc:
            _error(errors, "cleanup", exc)
        complete = finished and not errors and args.only is None
        _dump(evidence / "rehearsal.json", {
            "schema_version": 1, "complete": complete, "only": args.only,
            "case_count": len(records), "cases": records,
            "settings_check": settings, "errors": errors,
            "leak_check": leak, "removed_work": not work.exists(),
            "duration_seconds": round(time.monotonic() - started, 3),
            "package": str(base.PACKAGE),
            "paper_binary_sha256": base._sha256(base.PAPER_BINARY),
            "owner_binary_sha256": base._sha256(base.OWNER_BINARY),
        })
    print(json.dumps({"complete": complete, "cases": len(records),
                      "errors": errors}, sort_keys=True))
    return 0 if complete else 1


if __name__ == "__main__":
    sys.exit(main())
