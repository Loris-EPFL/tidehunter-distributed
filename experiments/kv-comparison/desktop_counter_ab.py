#!/usr/bin/env python3
"""Desktop A/B driver for the per-phase read-counter evidence (counts only).

The driver runs the paper harness locally through `run_harness_case` on a
single-owner loop target, with a deliberately small owner WAL file so a fill
of a few hundred MiB leaves more than eight WAL files in the owner namespace
set.  It records the bracketed live counters, not timing comparisons:

  A  after_writes : fill -> base reads/mix/writes -> read-c16-post -> batched reads
  B  fresh_fill   : fill -> fresh-fill batched reads -> base -> writes -> post read

The driver checks that every phase carries the bracketed read counters and
that the default row order contains the post-write plain read and the fresh
fill batched-read arm.  It uses the existing local `paper_pack_rehearsal`
harness and must run on the desktop inside the lab slot as root.
"""
import argparse
import copy
import hashlib
import importlib.util
import json
import os
from pathlib import Path
import re
import shutil
import subprocess
import sys
import time

HERE = Path(__file__).resolve().parent
REPO = HERE.parents[1]
for path in (HERE, REPO / "experiments/gcp-rdma",
             REPO / "experiments/nvmeof"):
    if str(path) not in sys.path:
        sys.path.insert(0, str(path))

import cloud_campaign
import cloud_controller
import cold_device_trace
import fabric_counters
import device_ra_campaign
import paper_campaign

PACKAGE = Path(os.environ.get(
    "TH_REHEARSAL_PACKAGE",
    "/home/hybr1d/th/fc/package-device-ra/package/runtime"))
OWNER_BINARY = PACKAGE / "bin/kv-research"
PAPER_BINARY = PACKAGE / "bin/paper-benchmark"
LIBS = os.environ.get("TH_REHEARSAL_LIBS", "/home/hybr1d/th/rehearsal-libs")
PROOF_PATH = Path(os.environ.get(
    "TH_REHEARSAL_PROOF",
    "/home/hybr1d/th/packreplay/kernel_owner_adoption_crash_proof.py"))
PACKREPLAY = Path(os.environ.get(
    "TH_REHEARSAL_PACKREPLAY",
    "/home/hybr1d/th/packreplay/paper_pack_rehearsal.py"))
if os.path.isdir(LIBS):
    os.environ["LD_LIBRARY_PATH"] = (
        LIBS + ":/home/hybr1d/th/device-reh/lib:"
        + os.environ.get("LD_LIBRARY_PATH", ""))
if os.path.isdir("/home/hybr1d/th/device-reh/bin"):
    os.environ["PATH"] = (
        "/home/hybr1d/th/device-reh/bin:" + os.environ.get("PATH", ""))
RESEARCH_FRAGMENT_BYTES = 4 * 1024 * 1024
DEFAULT_WAL_FILE_BYTES = 8 * 1024 * 1024
DEFAULT_ENTRIES = 32768
FORBIDDEN = ("Bad page", "BUG:", "Oops", "general protection")


def counter_ab_workloads(arm):
    """The workload list of one A/B arm, in execution order."""
    if arm == "after_writes":
        return paper_campaign.parallel_device_workloads(
            post_write_read=True, fresh_batched_reads=False)
    if arm == "fresh_fill":
        return paper_campaign.parallel_device_workloads(
            post_write_read=True, fresh_batched_reads=True)
    raise ValueError("unknown A/B arm: " + str(arm))


def wal_plan(entries, value_size, wal_file_bytes):
    """Validate the supplied WAL geometry and return the planned file count."""
    if type(entries) is not int or entries <= 0:
        raise ValueError("entries must be a positive integer")
    if type(value_size) is not int or value_size <= 0:
        raise ValueError("value_size must be a positive integer")
    if (type(wal_file_bytes) is not int
            or wal_file_bytes < 2 * RESEARCH_FRAGMENT_BYTES
            or wal_file_bytes % RESEARCH_FRAGMENT_BYTES != 0):
        raise ValueError(
            "wal_file_bytes must be a multiple of 4 MiB and at least 8 MiB "
            "for the research owner geometry")
    payload = entries * (paper_campaign.PAPER_KEY_BYTES + value_size)
    expected_files = (payload + wal_file_bytes - 1) // wal_file_bytes
    if expected_files <= 8:
        raise ValueError(
            "the fill must create more than 8 WAL files per owner namespace "
            f"set (planned {expected_files} at {wal_file_bytes} bytes/file)")
    return {"entries": entries, "value_size": value_size,
            "fragment_bytes": RESEARCH_FRAGMENT_BYTES,
            "wal_file_bytes": wal_file_bytes,
            "payload_bytes": payload,
            "expected_wal_files": expected_files}


def make_job(arm, entries, value_size, wal_file_bytes):
    """Build a small single-owner paper job for one A/B arm."""
    plan = wal_plan(entries, value_size, wal_file_bytes)
    data_bytes = plan["payload_bytes"]
    workloads = counter_ab_workloads(arm)
    job = paper_campaign.parallel_job(
        device_ra_campaign.DIST, "dist",
        backend="tidehunter_nvme_rdma", value_size=value_size,
        client_backend="dist", group="DAB", label=f"desktop-counter-{arm}",
        workloads=workloads, frame_packing="pack", fill_rate=100_000,
        data_bytes=data_bytes, coordinator_cache_bytes=0,
        fair_question="device-ra", device_read_evidence=True,
        batch_limits={"max_operations": 256,
                      "max_encoded_bytes": 3 * 1024 ** 2})
    job["owner_count"] = 1
    job["owner_wal_geometry"] = "research"
    job["owner_wal_file_bytes"] = wal_file_bytes
    job["desktop_ab"] = {"arm": arm, **plan}
    paper = job["paper"]
    paper["entries"] = entries
    paper["write_threads"] = 4
    paper["writes_per_thread"] = entries // 4
    paper["threads"] = 12
    paper["max_maps"] = 8
    paper["snapshot_written_bytes"] = 1 << 30
    paper["measurement_seconds"] = 3
    paper["gap_seconds"] = 0
    paper["cooldown_seconds"] = 0
    return job


def _dump(path, value):
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(value, indent=2, sort_keys=True) + "\n")


def _sha256(path):
    digest = hashlib.sha256()
    with Path(path).open("rb") as stream:
        for block in iter(lambda: stream.read(1 << 20), b""):
            digest.update(block)
    return digest.hexdigest()


class Api:
    cloud_campaign = cloud_campaign
    SafetyError = cloud_controller.SafetyError
    InfrastructureError = cloud_controller.InfrastructureError
    DeadlineError = cloud_controller.DeadlineError
    guarded = staticmethod(cloud_controller.guarded)

    @staticmethod
    def digest(path):
        return _sha256(path)

    @staticmethod
    def dump(path, value):
        _dump(path, value)

    @staticmethod
    def environment(config):
        return dict(os.environ)


def _kernel_counts(text):
    return {pattern: len(re.findall(re.escape(pattern), text))
            for pattern in FORBIDDEN}


def kernel_summary():
    dmesg = subprocess.run(["dmesg", "--raw"], capture_output=True,
                           text=True, timeout=30).stdout
    journal = subprocess.run(["journalctl", "-k", "--no-pager"],
                             capture_output=True, text=True, timeout=30).stdout
    return ({
        "dmesg_lines": len(dmesg.splitlines()),
        "dmesg_bad": _kernel_counts(dmesg),
        "journal_lines": len(journal.splitlines()),
        "journal_bad": _kernel_counts(journal),
        "journal_selftest_general_protection": sum(
            1 for line in journal.splitlines()
            if "selftest" in line and "general protection" in line),
    }, dmesg, journal)


def _read_ahead_for(path):
    resolved = cold_device_trace.resolve_queue_device(str(path))
    return int(Path(resolved["queue_path"]).read_text().strip()), resolved


def _device_snapshot(path):
    resolved = cold_device_trace.resolve_device(str(path))
    major, minor = resolved["device"].split(":")
    stat_line = None
    for candidate in Path("/proc/diskstats").read_text().splitlines():
        fields = candidate.split()
        if len(fields) >= 10 and fields[0] == major and fields[1] == minor:
            stat_line = candidate
            break
    if stat_line is None:
        raise RuntimeError("backing device missing from /proc/diskstats: "
                           + resolved["device"])
    device_name = Path(resolved["sysfs_path"]).name
    if stat_line.split()[2] != device_name:
        raise RuntimeError(f"diskstats name {stat_line.split()[2]} != "
                           f"resolved device {device_name}")
    value, _queue = _read_ahead_for(path)
    cached = 0
    for info_line in Path("/proc/meminfo").read_text().splitlines():
        if info_line.startswith("Cached:"):
            cached = int(info_line.split()[1])
    return {"diskstats_nvme": [stat_line], "diskstats_data": [stat_line],
            "read_ahead_kb": value, "meminfo": {"Cached": cached}}


def _load_rehearsal_helpers():
    spec = importlib.util.spec_from_file_location("ppr", PACKREPLAY)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    proof = module.load_proof(PROOF_PATH)
    return module, proof


def local_prepare_input(job, *, guest_root, address, service):
    """The owner-preparation input document for one local rehearsal case."""
    prep = {
        "guest_root": str(guest_root),
        "addresses": [address],
        "transport": {"kind": "tcp"},
        "owner_wal_geometry": job.get("owner_wal_geometry", "research"),
        "max_batches_per_partition": 16384,
        "coordinator_cache_bytes": job.get("coordinator_cache_bytes", 0),
        "owner_wal_member_read": "async",
        "polling": "adaptive",
        "batch_limits": job.get(
            "batch_limits", {"max_operations": 256,
                             "max_encoded_bytes": 3 * 1024 ** 2}),
        "live_nvmeof": {
            "transport": "tcp",
            "addresses": ["127.0.0.1"],
            "service": service, "port_id": service,
            "max_databases": 1, "max_inflight_requests": 32,
            "queue_geometry": {"io_queues": 4, "queue_size": 128},
            "max_inflight_bytes": 16 * 1024 * 1024,
            "connect_timeout_ms": 30000, "io_timeout_ms": 30000,
        },
    }
    if job.get("owner_wal_file_bytes") is not None:
        prep["owner_wal_file_bytes"] = job["owner_wal_file_bytes"]
    if job.get("coordinator_read_memory_allowance_bytes") is not None:
        prep["coordinator_read_memory_allowance_bytes"] = (
            job["coordinator_read_memory_allowance_bytes"])
    return prep


def local_prepare_options(job, *, coordinator, remote, receipt_path):
    """The prepared-case options document the local paper client reads."""
    return {
        "transport": {"kind": "tcp"},
        "path": str(coordinator),
        "external_owner_durability_receipts": [str(receipt_path)],
        "owners": 1,
        "coordinator_read_cache_bytes": job.get("coordinator_cache_bytes", 0),
        "external_remote_config": remote,
    }


def _owner_process_sample(pid):
    """The fields of the guest's owner sample, read from the local owner process."""
    fields = Path(f"/proc/{pid}/stat").read_text().rsplit(") ", 1)[1].split()
    ticks = int(fields[11]) + int(fields[12])
    anon = next((int(line.split()[1]) * 1024 for line
                 in Path(f"/proc/{pid}/status").read_text().splitlines()
                 if line.startswith("RssAnon:")), None)
    return {"cpu_usage_nsec": ticks * 10**9 // os.sysconf("SC_CLK_TCK"),
            "rss_anon_bytes": anon, "fabric": fabric_counters.sample()}


class LocalHarnessController:
    """One-owner TCP local harness controller like the desktop rehearsal."""

    def __init__(self, work_root, owner_binary):
        self.work_root = Path(work_root)
        self.root = self.work_root
        self.owner_binary = Path(owner_binary)
        self.config = {}
        self.active_tide = None
        self.active_backend = None
        self.monitoring_attempted = False
        self.data_path = self.work_root
        self.owner = None
        self.service = None
        self.commission = None
        self.claim = None
        self.scope = None
        self.stop_file = None
        self.owner_log = None
        self.dist_root = None
        self.guest_root = None
        self.last_wal_files = None
        self.shared_tide = None
        self.ppr, self.proof = _load_rehearsal_helpers()

    def apply_case_read_ahead(self, job, directory):
        raise RuntimeError("the desktop counter A/B driver never writes sysfs")

    def guard(self):
        return {"scope": "desktop local harness"}

    def select_monitoring(self, job, directory):
        del job, directory

    def finish_monitoring(self, job, directory, receipt):
        del job, directory, receipt

    def remaining(self):
        return 10**9

    def prepare_tide(self, job, directory):
        directory = Path(directory)
        self.dist_root = self.work_root / "dist-data" / str(job["case_id"])
        run_root = self.dist_root
        run_root.mkdir(parents=True, exist_ok=True)
        guest_root = run_root / "guest"
        self.guest_root = guest_root
        prepared = run_root / "prepared"
        deadline = time.monotonic() + 1800
        log = directory / "owner.log"
        self.owner_log = log
        self.proof.preflight()
        self.service, self.commission, self.claim = self.proof.claim_services(deadline)
        control = f"127.0.0.1:{self.proof.free_control_port()}"
        prep = local_prepare_input(
            job, guest_root=guest_root, address=control, service=self.service)
        prep_path = run_root / "prepare.json"
        self.proof.dump(prep_path, prep)
        self.proof.run([self.owner_binary, "--prepare-external-case", prep_path,
                      "--output", prepared], timeout=180, log=log)
        remote = json.loads((prepared / "remote.json").read_text())
        remote_text = (prepared / "remote.yaml").read_text()
        launch_path = prepared / "node-0" / "launch.yaml"
        launch_text = launch_path.read_text()
        nonce = os.urandom(16).hex()
        if "launch_nonce: ''" not in launch_text:
            raise RuntimeError("launch.yaml has no empty launch_nonce")
        launch_text = launch_text.replace("launch_nonce: ''", f"launch_nonce: '{nonce}'")
        if "owner_wal_prewrite" in job:
            wanted = "true" if cloud_controller.case_owner_wal_prewrite(job) else "false"
            launch_text, found = re.subn(r"\bwal_prewrite: (true|false)\b",
                                         "wal_prewrite: " + wanted, launch_text)
            if found != 1:
                raise RuntimeError("launch.yaml has no single wal_prewrite")
            self.proof.dump(directory / "owner-settings.json",
                            {"wal_prewrite": [wanted == "true"]})
        launch_path.write_text(launch_text)
        partition = int(self.ppr.yaml_scalar(launch_path.read_text(), "partition"))
        ready_file = Path(self.ppr.yaml_scalar(launch_path.read_text(), "ready_file"))
        self.stop_file = Path(self.ppr.yaml_scalar(launch_path.read_text(), "stop_file"))
        self.ppr.copy_tls(prepared, guest_root,
                          ((guest_root, remote_text),
                           (guest_root / f"node-{partition}",
                            launch_path.read_text())))
        self.owner = self.ppr.text_owner(self.proof, self.owner_binary,
                                         launch_path, log, ready_file)
        self.owner.wait_ready()
        coordinator = run_root / "coordinator"
        coordinator.mkdir(mode=0o700, parents=True, exist_ok=True)
        receipt_path = guest_root / f"node-{partition}" / "ready.durability.json"
        receipt = json.loads(receipt_path.read_text())
        for endpoint in remote.get("endpoints", ()):
            if endpoint.get("partition") == receipt.get("partition"):
                endpoint["address"] = receipt["address"]
        return local_prepare_options(
            job, coordinator=coordinator, remote=remote,
            receipt_path=receipt_path)

    def stop_tide(self):
        if self.guest_root is not None and Path(self.guest_root).exists():
            self.last_wal_files = self.count_wal_files()
        if self.owner is not None:
            try:
                if self.stop_file is not None:
                    self.stop_file.write_text("stop\n")
                self.owner.wait_exit(self.proof.EXIT_SECONDS)
            except BaseException:
                try:
                    self.owner.kill()
                except BaseException:
                    pass
            self.owner = None
        if self.claim is not None:
            self.claim.unlink(missing_ok=True)
            self.claim = None
        if self.scope is None:
            try:
                leftovers = [path.name[len(self.proof.NQN_PREFIX):]
                             for path in (self.proof.NVMET / "subsystems").iterdir()
                             if path.name.startswith(self.proof.NQN_PREFIX)]
            except OSError:
                leftovers = []
            if leftovers:
                stem = leftovers[0]
                cut = stem.find("-sub-")
                self.scope = stem[:cut] if cut > 0 else stem
        if self.scope is not None:
            ports = ((self.service, self.commission)
                     if self.service is not None else (1000, 1016))
            self.proof.cleanup_scope(self.scope, ports=ports)
            self.scope = None
            self.service = None
            self.commission = None
        if self.dist_root is not None:
            shutil.rmtree(self.dist_root, ignore_errors=True)
            self.dist_root = None
            self.guest_root = None

    # Owners of a desktop run export over TCP: no in-capsule probe to check.
    probes_inline_writes = False

    def failure_owner_evidence(self, directory):
        return {"available": False, "reason": "desktop counter A/B driver"}

    def failure_coordinator_evidence(self, directory, case_id, started=None):
        return {"available": False, "reason": "desktop counter A/B driver"}

    def request(self, index, request, *, case="startup", timeout=180, export=False):
        action = request.get("action", "")
        if action == "case_telemetry":
            return _device_snapshot(self.data_path)
        if action == "owner_nvmet_ports":
            return {"nvmet_ports": cloud_controller.nvmet_rdma_ports()}
        if action == "owner_anon_sample":
            return _owner_process_sample(self.owner.pid)
        raise RuntimeError("unsupported local request: " + str(request))

    def count_wal_files(self):
        root = self.guest_root
        if root is None or not Path(root).exists():
            return None
        names = set()
        for path in Path(root).rglob("wal_*"):
            if path.is_file() and re.fullmatch(r"wal_[0-9a-f]{16}",
                                               path.name):
                names.add(str(path))
        return len(names)


def verify_rows(case, job, rows, phases):
    """Require per-phase counter fields and the expected row order."""
    expected_names = [w["name"] for w in job["paper"]["workloads"]]
    observed_names = [row["workload"] for row in rows]
    if observed_names != expected_names:
        raise RuntimeError(f"{case}: row order {observed_names} != {expected_names}")
    if "read-c16-post" not in expected_names:
        raise RuntimeError(f"{case}: post-write plain read missing")
    checks = {"row_order": True, "rows": []}
    for row, phase in zip(rows, phases):
        for name in ("grant_misses", "grant_evictions",
                     "submit_samples", "read_enters", "lane_cpu_share"):
            if name not in row:
                raise RuntimeError(f"{case}/{row['workload']}: missing {name}")
        if row.get("grant_misses") is None or row.get("submit_samples") is None:
            raise RuntimeError(f"{case}/{row['workload']}: counter bracket missing")
        snapshots = phase.get("read_counters")
        if not isinstance(snapshots, dict) or "before" not in snapshots \
                or "after" not in snapshots:
            raise RuntimeError(f"{case}/{row['workload']}: read counter snapshots missing")
        for name in paper_campaign.WRITE_STALL_RAW_KEYS:
            if name not in row:
                raise RuntimeError(f"{case}/{row['workload']}: missing {name}")
        checks["rows"].append({"workload": row["workload"],
                               "read_counter_bracket": True})
    return checks


def _partial_rows(result, job):
    return paper_campaign._paper_phase_rows(
        result, {"machine_type": "z4m-highmem-16", "owner_hosts": 0}, job)


def run_case(controller, job, case_dir, evidence_dir):
    case_dir.mkdir(parents=True, exist_ok=True)
    controller.data_path = controller.work_root
    controller.last_wal_files = None
    before_read_ahead, _ = _read_ahead_for(controller.data_path)
    result = None
    try:
        result = paper_campaign.run_harness_case(
            controller, job, job["paper"], PAPER_BINARY, case_dir, Api())
        rows = _partial_rows(result, job)
        phases = [phase for phase in result["phases"]
                  if (phase.get("workload") or {}).get("kind") != "reopen"]
        checks = verify_rows(job["case_id"], job, rows, phases)
        wal_files = controller.last_wal_files
        if wal_files is None or wal_files <= 8:
            raise RuntimeError(
                f"{job['case_id']}: only {wal_files} owner WAL files; need >8")
        after_read_ahead, _ = _read_ahead_for(controller.data_path)
        if after_read_ahead != before_read_ahead:
            raise RuntimeError("read_ahead_kb changed on the default arm")
        _dump(case_dir / "paper_result.json", result)
        _dump(case_dir / "rows.json", {
            "case_id": job["case_id"], "rows": rows,
            "checks": checks, "owner_wal_files": wal_files})
        return {"case_id": job["case_id"], "arm": job["desktop_ab"]["arm"],
                "wal_plan": job["desktop_ab"], "owner_wal_files": wal_files,
                "read_ahead_kb": before_read_ahead, "rows": rows,
                "checks": checks}
    except BaseException as exc:
        partial_result = getattr(exc, "paper_result", None)
        if partial_result is None:
            partial_result = result
        if partial_result is None:
            partial_path = case_dir / "paper_result.partial.json"
            if partial_path.is_file():
                try:
                    partial_result = json.loads(partial_path.read_text())
                except (OSError, ValueError):
                    partial_result = None
        rows = []
        if partial_result is not None:
            try:
                rows = _partial_rows(partial_result, job)
            except Exception:
                rows = []
            _dump(case_dir / "paper_result.partial.json", partial_result)
            _dump(case_dir / "rows.partial.json", {
                "case_id": job["case_id"],
                "rows": rows,
                "completed_workloads": [
                    row["workload"] for row in rows
                    if row.get("status") == "completed"],
            })
        record = {
            "case_id": job["case_id"],
            "arm": job["desktop_ab"]["arm"],
            "status": "failed",
            "failed": True,
            "error": str(exc),
            "wal_plan": job["desktop_ab"],
            "owner_wal_files": controller.last_wal_files,
            "read_ahead_kb": before_read_ahead,
            "rows": rows,
            "completed_workloads": [
                row["workload"] for row in rows
                if row.get("status") == "completed"],
        }
        try:
            exc.counter_ab_partial = record
        except Exception:
            pass
        raise


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--evidence", type=Path, required=True)
    parser.add_argument("--work", type=Path, required=True)
    parser.add_argument("--entries", type=int, default=DEFAULT_ENTRIES)
    parser.add_argument("--value-size", type=int, default=4096)
    parser.add_argument("--wal-file-bytes", type=int,
                        default=DEFAULT_WAL_FILE_BYTES)
    parser.add_argument("--limit", type=int, default=0)
    args = parser.parse_args()
    evidence = args.evidence.resolve()
    work = args.work.resolve()
    evidence.mkdir(parents=True, exist_ok=False)
    work.mkdir(parents=True, exist_ok=True)
    before_kernel, before_dmesg, before_journal = kernel_summary()
    (evidence / "dmesg-before.txt").write_text(before_dmesg)
    (evidence / "journal-before.txt").write_text(before_journal)
    result = {
        "schema_version": 1,
        "scope": "desktop counter A/B driver (counts, not timings)",
        "package": str(PACKAGE),
        "paper_binary_sha256": _sha256(PAPER_BINARY),
        "owner_binary_sha256": _sha256(OWNER_BINARY),
        "kernel_before": before_kernel,
        "complete": False,
        "cases": [],
    }
    controller = LocalHarnessController(work, OWNER_BINARY)
    try:
        arms = ["after_writes", "fresh_fill"]
        if args.limit:
            arms = arms[:args.limit]
        for arm in arms:
            job = make_job(arm, args.entries, args.value_size,
                           args.wal_file_bytes)
            case_dir = work / "evidence" / job["case_id"]
            try:
                record = run_case(controller, job, case_dir, evidence)
                destination = evidence / job["case_id"]
                if destination.exists():
                    shutil.rmtree(destination)
                shutil.copytree(case_dir, destination,
                                ignore=shutil.ignore_patterns(
                                    "database", "prepared", "coordinator"))
                result["cases"].append(record)
            except Exception as exc:
                failure = evidence / ("failure-" + job["case_id"])
                if failure.exists():
                    shutil.rmtree(failure)
                if case_dir.exists():
                    shutil.copytree(case_dir, failure,
                                    ignore=shutil.ignore_patterns(
                                        "database", "prepared", "coordinator"))
                logs = failure / "logs"
                logs.mkdir(parents=True, exist_ok=True)
                dist_data = work / "dist-data"
                if dist_data.is_dir():
                    for path in dist_data.rglob("*.log"):
                        if path.is_file() and path.stat().st_size <= 16 * 1024 ** 2:
                            target = logs / path.relative_to(dist_data)
                            target.parent.mkdir(parents=True, exist_ok=True)
                            shutil.copy2(path, target)
                record = getattr(exc, "counter_ab_partial", None)
                if record is None:
                    record = {
                        "case_id": job["case_id"],
                        "arm": arm,
                        "status": "failed",
                        "failed": True,
                        "error": str(exc),
                        "rows": [],
                        "completed_workloads": [],
                    }
                record["failure_dir"] = str(failure)
                result["cases"].append(record)
                break
            finally:
                controller.stop_tide()
                shutil.rmtree(case_dir, ignore_errors=True)
                shutil.rmtree(work / "dist-data", ignore_errors=True)
        result["complete"] = (
            len(result["cases"]) == len(arms)
            and not any(case.get("status") == "failed"
                        for case in result["cases"]))
    finally:
        try:
            controller.stop_tide()
        except Exception:
            pass
        after_kernel, after_dmesg, after_journal = kernel_summary()
        (evidence / "dmesg-after.txt").write_text(after_dmesg)
        (evidence / "journal-after.txt").write_text(after_journal)
        result["kernel_after"] = after_kernel
        result["kernel_no_new_bad"] = all(
            after_kernel[source][pattern] <= before_kernel[source][pattern]
            for source in ("dmesg_bad", "journal_bad")
            for pattern in FORBIDDEN)
        _dump(evidence / "counter-ab.json", result)
        shutil.rmtree(work, ignore_errors=True)
    print(json.dumps({
        "complete": result["complete"],
        "kernel_no_new_bad": result["kernel_no_new_bad"],
        "cases": [{"arm": case["arm"], "case_id": case["case_id"],
                   "owner_wal_files": case.get("owner_wal_files"),
                   "status": case.get("status", "completed"),
                   "rows": len(case.get("rows", []))}
                  for case in result["cases"]]}, sort_keys=True))
    return 0 if result["complete"] and result.get("kernel_no_new_bad") else 1


if __name__ == "__main__":
    sys.exit(main())
