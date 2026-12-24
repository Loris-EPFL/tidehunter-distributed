#!/usr/bin/env python3
"""Run the fair-benchmark desktop profile on one host.

The profile (`fair_campaign.matrix("desktop")`) has distributed cells and their
native twins. This driver runs the distributed cells through the real campaign
controller on the local live NVMe-oF route (`experiments/gcp-rdma/rehearse_kv.py`)
and the native twins in one process each, then validates every cell.

The local route caps a dataset at `rehearse_kv --max-keys`; the same cap is
applied to the native twin, so both backends see one dataset. Desktop numbers
are correctness evidence only.

Commands:
  prepare     --root DIR [--max-keys N]
  distributed --root DIR --binary B --libs L --tag T [--hours H]
  native      --root DIR --binary B [--revision R] [--cpus SET]
  validate    --root DIR
  clean       --tag T [--tag T ...]

`distributed`, `native` and `validate` need TH_LOCAL_UNREVIEWED_CELLS=1: these
cells are not reviewed fleet cases.
"""
import argparse
import copy
import hashlib
import csv
import json
import os
import re
import shutil
import subprocess
import sys
import tarfile
import threading
import time
from pathlib import Path

HERE = Path(__file__).resolve().parent
ENGINE = HERE.parents[1]
GCP_RDMA = ENGINE / "experiments" / "gcp-rdma"
sys.path.insert(0, str(HERE))
sys.path.insert(0, str(GCP_RDMA))
import analyze  # noqa: E402
import cloud_campaign  # noqa: E402
import fair_campaign  # noqa: E402

# The rehearsal route caps a cell's dataset; rehearse_kv refuses more.
MAX_KEYS_DEFAULT = 8192
# Desktop cells keep the profile's own config builder; this is the ceiling the
# local controller gives a case (spec case_deadline_seconds).
CASE_DEADLINE_SECONDS = 300
GATE_SECONDS = 300
# Config fields that name the backend or the case identity, not the workload.
# The key namespace is the run identity the controller gives each case
# (`apply_case_namespace`); the workload fields are the matched part.
PARITY_DROPPED = ("backend", "case_id", "namespace", "key_namespace_hex",
                  "measurement_gate", "measurement_completion_gate")
REQUIRED_RESULT = ("summary.json", "samples.csv", "manifest.json",
                   "thread-cpu.json", "measurement-read-evidence.json")
# The driver's work root inside the privileged container; `rehearse_kv` may
# move it (for example to the loop ext4). The host path is the same because the
# driver bind-mounts it at that absolute path. Override it when the rehearsal
# driver moves its root so the store reader looks in the same place.
DRIVER_WORK_DEFAULT = "/var/lib/th-reh/ext4"


def driver_work():
    """The driver's work root, as `rehearse_kv` resolves it.

    The rehearsal driver pins its inner work root (the loop ext4 under
    /var/lib/th-reh); the store reader must look in the same place. The
    environment wins, then the driver module's own constant, then the pinned
    default.
    """
    configured = os.environ.get("TH_REHEARSAL_DRIVER_WORK")
    if configured:
        return Path(configured)
    try:
        import rehearse_kv
    except ImportError:
        return Path(DRIVER_WORK_DEFAULT)
    # The rehearsal driver's in-container work root. A tree that pins it on the
    # loop ext4 names it OWNER_WORK; DRIVER_WORK is the mount above it and is
    # the pre-ext4 work root.
    for name in ("OWNER_WORK", "DRIVER_WORK"):
        value = getattr(rehearse_kv, name, None)
        if value:
            return Path(value)
    return Path(DRIVER_WORK_DEFAULT)


def store_root():
    return driver_work()


def fail(message):
    print("fair rehearsal: " + message, file=sys.stderr)
    raise SystemExit(2)


def require_local_guard():
    if os.environ.get("TH_LOCAL_UNREVIEWED_CELLS") != "1":
        fail("set TH_LOCAL_UNREVIEWED_CELLS=1: these cells are not reviewed fleet cases")


def load_json(path):
    return json.loads(Path(path).read_text())


def dump_json(path, value):
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(value, indent=2, sort_keys=True) + "\n")


def local_cells(max_keys, profile="desktop"):
    """The matrix of one profile with the local dataset cap on every cell."""
    jobs = fair_campaign.matrix(profile)
    fair_campaign.validate_matrix(profile, jobs)
    cells = []
    for job in jobs:
        job = copy.deepcopy(job)
        if job.get("case_kind") != "mainnet_replay" and job["keys"] > max_keys:
            job["rehearsal_dataset_keys_from"] = job["keys"]
            job["keys"] = max_keys
        cells.append(job)
    fair_campaign.validate_matrix(profile, cells)
    return cells


# ---------------------------------------------------------------------------
# prepare
# ---------------------------------------------------------------------------

def prepare(root, max_keys, profile="desktop"):
    root.mkdir(parents=True, exist_ok=False)
    cells = local_cells(max_keys, profile)
    # A failing family stops its chunk; run the cheap capacity and write-shape
    # cells first and the batch and get_many families last, so a failure blocks
    # fewer remaining cells.
    def priority(job):
        label = job["fair_label"]
        if job["fair_question"] == "q2":
            return 0
        if job["fair_question"] == "q5":
            return 2
        return 3 if "get-many" in label else 1
    distributed = sorted((job for job in cells if job["backend"] != "native"),
                         key=priority)
    native = [job for job in cells if job["backend"] == "native"]
    dump_json(root / "cells.json", {"profile": profile, "max_keys": max_keys,
                                    "cells": cells})
    dump_json(root / "distributed-jobs.json", {"jobs": distributed})
    dump_json(root / "native-jobs.json", {"jobs": native})
    (root / "chunks").mkdir()
    (root / "native").mkdir()
    print(json.dumps({"cells": len(cells), "distributed": len(distributed),
                      "native": len(native), "max_keys": max_keys}, sort_keys=True))


# ---------------------------------------------------------------------------
# distributed
# ---------------------------------------------------------------------------

class MemoryPoller:
    """Peak cgroup memory and OOM kills of the rehearsal fleet containers.

    The driver and the fleet run in containers this process did not start, so
    the poller reads their cgroups; it never signals them.
    """

    def __init__(self, tag, interval=0.5):
        self.tag = tag
        self.interval = interval
        self.stop = threading.Event()
        self.thread = None
        self.rows = {}
        self.cgroups = {}

    def _container_ids(self):
        import rehearse_kv
        names = [rehearse_kv.CONTAINER_PREFIX + self.tag + "-" + role
                 for role in (rehearse_kv.COORDINATOR,
                              *(f"o{index}" for index in range(rehearse_kv.OWNER_COUNT)))]
        found = {}
        for name in names:
            result = subprocess.run(["docker", "inspect", "-f", "{{.State.Pid}}", name],
                                    capture_output=True, text=True)
            if result.returncode:
                continue
            pid = result.stdout.strip()
            if not pid.isdigit() or int(pid) <= 0:
                continue
            try:
                path = Path(f"/proc/{pid}/cgroup").read_text()
            except OSError:
                continue
            for line in path.splitlines():
                if line.startswith("0::"):
                    found[name] = "/sys/fs/cgroup" + line[3:].strip()
        return found

    def _sample(self):
        if len(self.cgroups) < 1 + 5:
            # Owners start after the coordinator; keep looking for the rest.
            self.cgroups = {**self._container_ids(), **self.cgroups}
        for name, directory in self.cgroups.items():
            directory = Path(directory)
            try:
                current = int((directory / "memory.current").read_text())
                stat = (directory / "memory.stat").read_text()
                events = (directory / "memory.events").read_text()
            except OSError:
                continue
            counters = {}
            for line in events.splitlines():
                key, value = line.split()
                counters[key] = int(value)
            fields = {}
            for line in stat.splitlines():
                key, value = line.split()
                if key in ("anon", "file", "shmem", "kernel", "slab"):
                    fields[key] = int(value)
            row = self.rows.setdefault(name, {})
            row["peak_current_bytes"] = max(row.get("peak_current_bytes", 0), current)
            for key, value in fields.items():
                row["peak_" + key + "_bytes"] = max(row.get("peak_" + key + "_bytes", 0), value)
            row["events"] = counters
            # `memory.current` includes the page cache and can sit at the limit
            # while reclaim runs; `anon` and `oom_kill` are the bound evidence.
            row["peak_bytes"] = row["peak_anon_bytes"]
            row["oom_kill"] = counters.get("oom_kill", 0)
            maximum = (directory / "memory.max").read_text().strip()
            row["limit_bytes"] = None if maximum == "max" else int(maximum)

    def start(self):
        def body():
            while not self.stop.wait(self.interval):
                self._sample()
            self._sample()
        self.thread = threading.Thread(target=body, daemon=True)
        self.thread.start()

    def finish(self):
        self.stop.set()
        if self.thread is not None:
            self.thread.join(10)
        return self.rows


def store_completed(work):
    """Case ids whose checkpoint manifest records a completed case.

    A failed cell also leaves a checkpoint, with status "failed"; treating it
    as done would silently skip the next pending cell.
    """
    done = set()
    for index_path in Path(work).glob("store/*/index.json"):
        try:
            index = load_json(index_path)
        except (OSError, ValueError):
            continue
        objects = index.get("objects", {})
        for key, record in sorted(objects.items()):
            if ("/case-checkpoints/" not in key or not key.endswith(".json")
                    or key.endswith("-qualify.json")):
                continue
            try:
                manifest = json.loads(
                    (index_path.parent / "objects" / record["sha256"]).read_text())
            except (OSError, ValueError):
                continue
            if manifest.get("status") == "completed":
                done.add(key.rsplit("/", 1)[-1].removesuffix(".json"))
    return done


def prepare_distributed_cells(jobs, tag, max_keys):
    import rehearse_kv
    rows = []
    for job in jobs:
        cell = rehearse_kv.prepare_cell(job, tag, max_keys)
        expected = rehearse_kv.rehearsal_case_id(job, tag)
        if cell["case_id"] != expected:
            raise RuntimeError("prepared case identity differs from the expected one")
        rows.append({"fair_case_id": job["case_id"], "rehearsal_case_id": cell["case_id"]})
    return rows


def run_distributed(root, binary, libs, tag, hours, only=()):
    require_local_guard()
    max_keys = load_json(root / "cells.json")["max_keys"]
    jobs = load_json(root / "distributed-jobs.json")["jobs"]
    if only:
        jobs = [job for job in jobs
                if job["fair_question"] in only
                or any(name in job["fair_label"] for name in only)]
    pending = list(jobs)
    run = 0
    failures = []
    while pending:
        current_tag = tag if run == 0 else f"{tag}-{run}"
        if not re.fullmatch(r"[a-z0-9][a-z0-9-]{0,11}", current_tag):
            fail(f"tag {current_tag!r} exceeds the rehearsal tag bound")
        rows = prepare_distributed_cells(pending, current_tag, max_keys)
        jobs_file = root / "chunks" / f"{current_tag}-jobs.json"
        # The rehearsal prepares each job itself; writing a prepared cell would
        # apply the case-id and WAL bindings twice.
        dump_json(jobs_file, {"jobs": pending})
        work = store_root() / ("reh-" + current_tag)
        dump_json(root / "chunks" / f"{current_tag}.json",
                  {"tag": current_tag, "work": str(work),
                   "cells": [{"fair_case_id": row["fair_case_id"],
                              "rehearsal_case_id": row["rehearsal_case_id"]}
                             for row in rows]})
        log = (root / "chunks" / f"{current_tag}.log").open("w")
        argv = [sys.executable, str(GCP_RDMA / "rehearse_kv.py"),
                "--jobs", str(jobs_file), "--binary", str(binary),
                "--libs", str(libs), "--work", str(store_root()),
                "--tag", current_tag, "--hours", str(hours),
                "--max-keys", str(max_keys), "--root-setup-ok"]
        print("$ " + " ".join(argv), flush=True)
        poller = MemoryPoller(current_tag)
        poller.start()
        code = subprocess.call(argv, stdout=log, stderr=subprocess.STDOUT)
        log.close()
        peaks = poller.finish()
        dump_json(root / "chunks" / f"{current_tag}-memory.json",
                  {"tag": current_tag, "polite_scope": "polled, never signalled",
                   "containers": peaks})
        completed = store_completed(work)
        if not completed and not Path(work).is_dir():
            # The fleet ran through another store root; dropping cells one by
            # one would turn one path mistake into a whole family of failures.
            print("the rehearsal store is not under " + str(work)
                  + "; set TH_REHEARSAL_DRIVER_WORK to the driver's work root",
                  file=sys.stderr)
            return 1
        done = {row["rehearsal_case_id"] for row in rows} & completed
        print(f"[chunk {current_tag}] exit {code}, {len(done)} of {len(rows)} "
              f"cells checkpointed", flush=True)
        if len(done) == len(rows):
            pending = []
            break
        text = (root / "chunks" / f"{current_tag}.log").read_text(errors="replace")
        qualification_ok = "[PASS] five-owner live qualification" in text
        remaining = [job for job, row in zip(pending, rows)
                     if row["rehearsal_case_id"] not in done]
        if not qualification_ok and not done:
            print("the fleet never reached its live qualification; stopping",
                  file=sys.stderr)
            return 1
        first = remaining[0]
        cell_failed = bool(re.search(
            re.escape(first["case_id"]) + r"[A-Za-z0-9_-]* (failed:|did not complete)",
            text))
        failures.append({"tag": current_tag, "case_id": first["case_id"],
                         "cell_failure": cell_failed,
                         "log": str(root / "chunks" / f"{current_tag}.log")})
        if cell_failed:
            print("[FAIL] " + first["case_id"] + ": see the chunk log", flush=True)
            pending = remaining[1:]
        else:
            # A fleet deadline or an infrastructure stop is not a cell verdict:
            # retry the interrupted cell and everything after it.
            print("[STOP] " + first["case_id"] + ": retrying the remainder",
                  file=sys.stderr)
            pending = remaining
        run += 1
    dump_json(root / "distributed-failures.json", {"chunks": failures})
    return 0


# ---------------------------------------------------------------------------
# native
# ---------------------------------------------------------------------------

def gate(process, case, trigger, release, timeout, label, sample=None):
    """Wait for one gate request, sample the paused client, then release it.

    The controller samples the native logical WAL here, while the client is
    parked at the boundary; the local native runner must do the same or the
    cell has no WAL evidence. Bounded and fail-closed.
    """
    deadline = time.monotonic() + timeout
    path = case / trigger
    while not path.is_file():
        if process.poll() is not None:
            raise RuntimeError(f"{label}: client exited before its gate")
        if time.monotonic() > deadline:
            raise RuntimeError(f"{label}: gate {trigger} never appeared")
        time.sleep(0.05)
    if sample is not None:
        sample()
    (case / release).touch(exist_ok=False)


def high_water(pid):
    try:
        for line in Path(f"/proc/{pid}/status").read_text().splitlines():
            if line.startswith("VmHWM:"):
                return int(line.split()[1]) * 1024
    except OSError:
        pass
    return 0


def native_wal_sampler(job, case):
    """Boundary sampler for the native logical WAL, as the controller does."""
    if not job.get("native_wal_sampling"):
        return (None, None)
    import cloud_controller

    def sample(label):
        return cloud_controller.native_wal_snapshot(case, label)

    return sample, cloud_controller


def wait_native(process, case, deadline, replay, sampler=None):
    peak = {"peak_bytes": 0, "wal_start": None, "wal_end": None}
    if replay:
        while process.poll() is None:
            peak["peak_bytes"] = max(peak["peak_bytes"], high_water(process.pid))
            if time.monotonic() > deadline:
                raise RuntimeError("native replay exceeded its deadline")
            time.sleep(0.1)
        return process.returncode, peak

    def watch():
        while process.poll() is None:
            peak["peak_bytes"] = max(peak["peak_bytes"], high_water(process.pid))
            time.sleep(0.1)
    thread = threading.Thread(target=watch, daemon=True)
    thread.start()
    start_sample, _ = sampler or (None, None)
    try:
        gate(process, case, "measurement.ready", "measurement.release",
             GATE_SECONDS, "measurement",
             sample=(lambda: peak.__setitem__("wal_start", start_sample("start")))
             if start_sample else None)
        gate(process, case, "measurement.complete", "measurement.observed",
             GATE_SECONDS, "completion",
             sample=(lambda: peak.__setitem__("wal_end", start_sample("end")))
             if start_sample else None)
        return process.wait(max(1, deadline - time.monotonic())), peak
    finally:
        if process.poll() is None:
            try:
                os.killpg(process.pid, 9)
            except ProcessLookupError:
                pass
            process.wait(30)


def run_native_cell(binary, job, root, revision, cpus, environment):
    case = root / job["case_id"]
    case.mkdir(parents=True, exist_ok=False)
    replay = job.get("case_kind") == "mainnet_replay"
    if replay:
        config = fair_campaign.replay_run_config(job, case, revision)
    else:
        # The campaign's own builder, so a twin config differs from its
        # distributed source only in the documented backend fields.
        options = {"path": str(case / "database"),
                   "key_count": max(1048576, job["keys"]),
                   "durability": "page_cache"}
        config = cloud_campaign.make_run_config(job, case, options, revision,
                                                deadline_seconds=CASE_DEADLINE_SECONDS)
    dump_json(case / "config.json", config)
    argv = [str(binary), "--config", str(case / "config.json"),
            "--output", str(case / "result")]
    if cpus:
        argv = ["taskset", "-c", cpus, *argv]
    started = time.monotonic()
    with (case / "client.log").open("wb") as log:
        process = subprocess.Popen(argv, stdout=log, stderr=subprocess.STDOUT,
                                   start_new_session=True, env=environment)
        deadline = time.monotonic() + CASE_DEADLINE_SECONDS + 60
        sampler = native_wal_sampler(job, case)
        try:
            code, peak = wait_native(process, case, deadline, replay, sampler)
        except BaseException:
            try:
                os.killpg(process.pid, 9)
            except ProcessLookupError:
                pass
            process.wait(30)
            raise
    summary_path = case / "result" / "summary.json"
    summary = load_json(summary_path) if summary_path.is_file() else {}
    if code != 0 or summary.get("status") != "completed":
        raise RuntimeError(job["case_id"] + " did not complete: " + json.dumps(
            {"exit": code, "status": summary.get("status")}))
    if job.get("native_wal_sampling"):
        import cloud_controller
        evidence = cloud_controller.native_wal_interval(peak["wal_start"], peak["wal_end"])
        dump_json(case / "native-wal-evidence.json", evidence)
    # The dataset is the fixture; keep only the evidence.
    shutil.rmtree(case / "database", ignore_errors=True)
    return {"case_id": job["case_id"],
            "elapsed_seconds": round(time.monotonic() - started, 3),
            "peak_bytes": peak["peak_bytes"],
            "limit_bytes": config["limits"]["max_bytes"]}


def run_native(root, binary, revision, cpus, libs=None, only=()):
    require_local_guard()
    jobs = load_json(root / "native-jobs.json")["jobs"]
    all_jobs = list(jobs)
    if only:
        jobs = [job for job in jobs
                if job["fair_question"] in only
                or any(name in job["fair_label"] for name in only)]
    receipts_path = root / "native-receipts.json"
    previous = load_json(receipts_path) if receipts_path.is_file() else {}
    environment = dict(os.environ)
    if libs:
        environment["LD_LIBRARY_PATH"] = str(libs) + ":" + environment.get(
            "LD_LIBRARY_PATH", "")
    receipts = {row["case_id"]: row for row in previous.get("cells", [])}
    failures = [row for row in previous.get("failures", [])
                if row["case_id"] in {job["case_id"] for job in all_jobs}
                and row["case_id"] not in {job["case_id"] for job in jobs}]
    for job in jobs:
        case_dir = root / "native" / job["case_id"]
        summary_path = case_dir / "result/summary.json"
        if summary_path.is_file():
            summary = load_json(summary_path)
            if summary.get("status") == "completed":
                # A filtered rerun must not fail on a cell it already has.
                receipts[job["case_id"]] = {
                    "case_id": job["case_id"], "reused": True,
                    "summary_sha256": hashlib.sha256(summary_path.read_bytes()).hexdigest()}
                failures = [row for row in failures if row["case_id"] != job["case_id"]]
                print("[SKIP] " + job["case_id"] + ": completed evidence reused",
                      flush=True)
                continue
        try:
            receipt = run_native_cell(binary, job, root / "native", revision, cpus,
                                      environment)
            receipts[receipt["case_id"]] = receipt
            print("[PASS] " + job["case_id"], flush=True)
        except Exception as error:
            failures = [row for row in failures if row["case_id"] != job["case_id"]]
            failures.append({"case_id": job["case_id"], "error": str(error)})
            receipts.pop(job["case_id"], None)
            print("[FAIL] " + job["case_id"] + ": " + error.__class__.__name__
                  + ": " + str(error)[:300], flush=True)
    dump_json(root / "native-receipts.json",
              {"cells": [receipts[key] for key in sorted(receipts)],
               "failures": failures})
    print(json.dumps({"cells": len(receipts), "failures": len(failures)}))
    return 0 if not failures else 1


# ---------------------------------------------------------------------------
# validate
# ---------------------------------------------------------------------------

def extract_cases(work, out, expected=()):
    """Resolve each case's evidence: already-extracted dirs, else store tarballs.

    A rehearsal store may be cleaned after its evidence is extracted; the
    extracted dirs then remain the only copy and are reused.
    """
    cases = {}
    for case in expected:
        target = out / case
        if target.is_dir():
            cases[case] = target
    for index_path in Path(work).glob("store/*/index.json"):
        index = load_json(index_path)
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
            cases[case] = target
    return cases


def config_parity(distributed, native):
    """Fields that differ between a twin config and its distributed source."""
    source = {key: value for key, value in distributed.items()
              if key not in PARITY_DROPPED}
    twin = {key: value for key, value in native.items() if key not in PARITY_DROPPED}
    differences = {}
    for key in sorted(set(source) | set(twin)):
        if source.get(key) != twin.get(key):
            differences[key] = {"distributed": source.get(key), "native": twin.get(key)}
    return differences


def artifact_verdict(case, replay):
    result = case / "result"
    required = (("summary.json", "samples.csv", "manifest.json") if replay
                else REQUIRED_RESULT)
    missing = [name for name in required if not (result / name).is_file()]
    summary = load_json(result / "summary.json") if (result / "summary.json").is_file() else {}
    verdict = {"completed": summary.get("status") == "completed",
               "missing": missing}
    if replay:
        verdict["steady_state"] = "absent: replay window"
    elif "measurement_seconds" in (load_json(case / "config.json").get("phases") or {}):
        if not (result / "rate-trace.csv").is_file():
            verdict["missing"].append("rate-trace.csv")
        verdict["steady_state"] = summary.get("steady_state")
        if not isinstance(summary.get("steady_state"), dict):
            verdict["missing"].append("steady_state")
    else:
        verdict["steady_state"] = "absent: count-bound window"
    verdict["phase_counts"] = summary.get("phase_counts")
    return verdict


def series_groups(cells):
    """Closed-loop series: one workload family per question, backend and owners.

    A native twin carries no owner count of its own; its source cell names the
    topology, so the twin joins its source's series.
    """
    by_id = {job["case_id"]: job for job in cells}
    groups = {}
    for job in cells:
        if job.get("case_kind") == "mainnet_replay":
            continue
        if job.get("measurement_seconds") or job.get("offered_ops_per_second") is not None:
            continue
        owners = job.get("owner_count")
        if job.get("fair_role") == "native_twin":
            owners = by_id[job["fair_twin_source"]].get("owner_count")
        label = job["fair_label"].rsplit("-c", 1)[0]
        key = (job["fair_question"], job["backend"], owners,
               job.get("fair_role"), label)
        groups.setdefault(key, []).append(job)
    return {key: sorted(jobs, key=lambda job: job["concurrency"])
            for key, jobs in groups.items() if len(jobs) > 1}


def memory_violations(memory):
    """Containers whose anonymous memory or OOM counter breaks the bound.

    `memory.current` includes the page cache and can sit at the limit while
    reclaim runs, so only `anon` and `oom_kill` are bound evidence. A chunk
    sampled before the anon fields existed is reported as no violation.
    """
    violations = {}
    for name, block in memory.items():
        bad = [container for container, row in block["containers"].items()
               if row.get("oom_kill", 0) > 0
               or (row.get("limit_bytes") is not None
                   and row.get("peak_anon_bytes", 0) > row["limit_bytes"] * 1.05)]
        if bad:
            violations[name] = bad
    return violations


WRITE_COUNTERS = ("leased_frame_encoded_bytes", "leased_payload_bytes",
                  "leased_packed_overlapped_writes", "write_eio_retries",
                  "write_eio_exhausted")
WRITE_HISTOGRAMS = ("leased_frame_member_buckets", "leased_frame_batch_buckets",
                    "leased_frame_last_block_buckets")


def write_evidence(job, case_dir):
    """The space/frame counters a write cell must carry in its window evidence.

    Distributed cells read the end-gate `measurement-read-evidence.json`
    counters and histograms; native cells read the sampled logical WAL and the
    Value-WAL file bytes. A read-only cell has no write evidence.
    """
    mix = job.get("mix") or {}
    if not ((mix.get("put") or 0) + (mix.get("put_batch") or 0)):
        return None
    case_dir = Path(case_dir)
    evidence_path = case_dir / "result/measurement-read-evidence.json"
    evidence = load_json(evidence_path) if evidence_path.is_file() else {}
    space = cloud_campaign.write_space_evidence(job, evidence, case_dir)
    missing = []
    if job["backend"] == "native":
        # The native client reports its end-gate Value-WAL file bytes in the
        # read evidence. The controller writes the sampled logical WAL file
        # (`native-wal-evidence.json`); a native cell run by the rehearsal's
        # own runner has no controller, so that file is optional there.
        if type(space.get("value_wal_file_bytes")) is not int:
            missing.append("value_wal_file_bytes")
        return {"space": space, "missing": missing,
                "native_wal_evidence": (case_dir / "native-wal-evidence.json").is_file()}
    counters = (evidence.get("live_nvmeof") or {}).get("counters") or {}
    for name in WRITE_COUNTERS:
        if type(counters.get(name)) is not int:
            missing.append(name)
    buckets = ((evidence.get("live_nvmeof_histograms") or {}).get("buckets") or {})
    for name in WRITE_HISTOGRAMS:
        values = buckets.get(name)
        # A bucket array is evidence when it is present and well formed. The
        # last-block buckets are legitimately all zero in a cell whose frames
        # never cross a fragment end, so only the member buckets must be
        # populated by a write cell.
        if (not isinstance(values, list) or not values
                or not all(type(value) is int and value >= 0 for value in values)):
            missing.append(name)
        elif name == "leased_frame_member_buckets" and sum(values) <= 0:
            missing.append(name)
    result = {"space": space, "missing": missing,
              "eio_retries": counters.get("write_eio_retries"),
              "eio_exhausted": counters.get("write_eio_exhausted"),
              "overlapped": counters.get("leased_packed_overlapped_writes")}
    return result


def merge_rows(previous, rows, all_cells, selected):
    """Rows of a previous report plus the re-validated cells.

    A row whose case is no longer in the matrix (an earlier revision of the
    cell list) is dropped; a selected cell takes its new row.
    """
    known = {job["case_id"] for job in all_cells}
    merged = {row["case_id"]: row for row in previous.get("cells", [])
              if row["case_id"] in known and row["case_id"] not in selected}
    merged.update({row["case_id"]: row for row in rows})
    order = {job["case_id"]: index for index, job in enumerate(all_cells)}
    return [merged[key] for key in sorted(merged, key=lambda key: order.get(key, 0))]


def validate(root, only=(), replace=False):
    all_cells = load_json(root / "cells.json")["cells"]
    if not only and not replace and (root / "validation.json").is_file():
        raise ValueError("validation.json exists; pass --replace to overwrite it")
    if only:
        # Incremental validation: a store that was already cleaned can no
        # longer substantiate the cells it held, so re-validate only the
        # selected cells and merge their rows into the previous report.
        cells = [job for job in all_cells
                 if job["fair_question"] in only
                 or any(name in job["fair_label"] for name in only)]
    else:
        cells = all_cells
    selected = {job["case_id"] for job in cells}
    by_id = {job["case_id"]: job for job in all_cells}
    distributed_dirs = {}
    # A fair case may appear in several chunk attempts; the newest attempt owns
    # the evidence.
    chunks = sorted((path for path in (root / "chunks").glob("*.json")
                     if not path.name.endswith(("-jobs.json", "-memory.json"))),
                    key=lambda path: path.stat().st_mtime)
    for chunk in chunks:
        metadata = load_json(chunk)
        expected = {row["rehearsal_case_id"] for row in metadata.get("cells", [])}
        extracted = extract_cases(metadata["work"], root / "distributed", expected)
        for row in metadata.get("cells", []):
            # A resumed chunk lists cells it never reached; an absent case must
            # not overwrite the path an earlier chunk extracted.
            directory = extracted.get(row["rehearsal_case_id"])
            if directory is not None:
                distributed_dirs[row["fair_case_id"]] = directory
    rows = []
    for job in cells:
        case = job["case_id"]
        replay = job.get("case_kind") == "mainnet_replay"
        if job["backend"] == "native":
            case_dir = root / "native" / case
        else:
            case_dir = distributed_dirs.get(case)
        row = {"case_id": case, "question": job["fair_question"],
               "label": job["fair_label"], "backend": job["backend"],
               "owner_count": job.get("owner_count"),
               "keys": job["keys"], "value_size": job["value_size"],
               "role": job["fair_role"]}
        if case_dir is None or not Path(case_dir).is_dir():
            row["status"] = "missing evidence"
            rows.append(row)
            continue
        case_dir = Path(case_dir)
        verdict = artifact_verdict(case_dir, replay)
        row.update(verdict)
        evidence = write_evidence(job, case_dir)
        if evidence is not None:
            row["write_evidence"] = evidence
            verdict["missing"] = verdict["missing"] + evidence["missing"]
        row["status"] = "pass" if verdict["completed"] and not verdict["missing"] else "fail"
        if job.get("fair_role") == "native_twin":
            source = job["fair_twin_source"]
            source_dir = distributed_dirs.get(source)
            if source_dir is not None:
                differences = config_parity(load_json(Path(source_dir) / "config.json"),
                                            load_json(case_dir / "config.json"))
                row["parity_differences"] = differences
                if differences:
                    row["status"] = "fail"
        rows.append(row)

    profile_name = (load_json(root / "cells.json").get("profile") or "desktop")
    pack_problems = {}
    if any(job.get("fair_role") == "pack_arm" for job in all_cells):
        pack_problems = fair_campaign.pack_parity(profile_name)
        for row in rows:
            if row["case_id"] in pack_problems:
                row["status"] = "fail"
                row["pack_problem"] = pack_problems[row["case_id"]]

    series = {}
    for key, jobs in series_groups(cells).items():
        directories = []
        for job in jobs:
            directory = (root / "native" / job["case_id"]
                         if job["backend"] == "native"
                         else distributed_dirs.get(job["case_id"]))
            if directory is None or not Path(directory).is_dir():
                directories = []
                break
            directories.append(Path(directory))
        name = "-".join(str(part) for part in key).replace(" ", "_")
        if len(directories) != len(jobs) or len(directories) < 2:
            series[name] = {"status": "incomplete", "points": len(jobs)}
            continue
        try:
            verdict = analyze.series_from_runs(directories)
        except (ValueError, KeyError, OSError) as error:
            series[name] = {"status": "rejected", "error": str(error)}
            continue
        series[name] = {"status": "qualified", "verdict": verdict}
        dump_json(root / "series" / (name + ".json"), verdict)
        if any(not item.get("qualified") for item in verdict["points"]):
            series[name]["status"] = "has saturated points"

    memory = {}
    for path in sorted((root / "chunks").glob("*-memory.json")):
        memory[path.stem] = load_json(path)
    native_memory = {receipt["case_id"]: receipt
                     for receipt in load_json(root / "native-receipts.json")["cells"]}
    over = memory_violations(memory)
    previous = (load_json(root / "validation.json")
                if (root / "validation.json").is_file() else None)
    if only:
        previous = previous or {"cells": [], "series": {}}
        rows = merge_rows(previous, rows, all_cells, selected)
        series = {**previous.get("series", {}), **series}
        memory = {**previous.get("memory", {}), **memory}
        native_memory = {**previous.get("native_memory", {}), **native_memory}
        over = memory_violations(memory)
    order = {job["case_id"] for job in all_cells}
    if {row["case_id"] for row in rows} != order:
        raise ValueError("validated rows do not match the cell list")
    report = {"cells": rows, "series": series, "memory": memory,
              "pack_parity": pack_problems,
              "memory_over_limit": {name: items for name, items in over.items() if items},
              "native_memory": native_memory}
    dump_json(root / "validation.json", report)

    with (root / "cells.csv").open("w", newline="") as stream:
        fields = ("case_id", "question", "label", "backend", "owner_count", "keys",
                  "value_size", "role", "status", "completed", "steady_state")
        writer = csv.DictWriter(stream, fieldnames=fields, extrasaction="ignore")
        writer.writeheader()
        for row in rows:
            if not isinstance(row.get("steady_state"), str):
                row["steady_state"] = json.dumps(row.get("steady_state"), sort_keys=True)
        writer.writerows(rows)
    failed = [row["case_id"] for row in rows if row["status"] != "pass"]
    print(json.dumps({"cells": len(rows), "failed": len(failed),
                      "series": len(series),
                      "memory_over_limit": sorted(name for name, items in over.items()
                                                  if items)}, sort_keys=True))
    for name in failed:
        print("[FAIL] " + name)
    return 0 if not failed else 1


# ---------------------------------------------------------------------------
# clean
# ---------------------------------------------------------------------------

def clean(tags):
    """Remove this driver's rehearsal work directories (root-owned stores)."""
    pattern = " ".join(f"/w/reh-{tag}" for tag in tags)
    subprocess.run(["docker", "run", "--rm", "--entrypoint", "/bin/sh",
                    "-v", str(store_root()) + ":/w", "tidehunter-rehearsal:latest",
                    "-c", f"rm -rf {pattern}"], check=True)
    print("removed " + pattern)
    return 0


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("command", choices=("prepare", "distributed", "native",
                                            "validate", "clean"))
    parser.add_argument("--root", type=Path)
    parser.add_argument("--binary", type=Path)
    parser.add_argument("--libs", type=Path)
    parser.add_argument("--tag", action="append", default=[])
    parser.add_argument("--hours", type=float, default=4)
    parser.add_argument("--max-keys", type=int, default=MAX_KEYS_DEFAULT)
    parser.add_argument("--profile", choices=sorted(fair_campaign.PROFILES),
                        default="desktop",
                        help="fair profile to prepare or validate")
    parser.add_argument("--revision", default=os.environ.get("TH_SOURCE_REVISION"))
    parser.add_argument("--cpus", default="")
    parser.add_argument("--only", action="append", default=[],
                        help="run only cells of this question or label family")
    parser.add_argument("--replace", action="store_true",
                        help="overwrite an existing validation.json")
    args = parser.parse_args(argv)
    if args.command == "clean":
        if not args.tag:
            fail("clean needs at least one --tag")
        return clean(args.tag)
    if args.root is None:
        fail("--root is required")
    if args.command == "prepare":
        return prepare(args.root, args.max_keys, args.profile)
    if args.command == "distributed":
        if args.binary is None or args.libs is None or not args.tag:
            fail("distributed needs --binary, --libs and --tag")
        return run_distributed(args.root, args.binary, args.libs, args.tag[0],
                               args.hours, args.only)
    if args.command == "native":
        if args.binary is None:
            fail("native needs --binary")
        if args.revision is None:
            fail("native needs --revision or TH_SOURCE_REVISION")
        return run_native(args.root, args.binary, args.revision, args.cpus,
                          args.libs, args.only)
    return validate(args.root, args.only, args.replace)


if __name__ == "__main__":
    raise SystemExit(main())
