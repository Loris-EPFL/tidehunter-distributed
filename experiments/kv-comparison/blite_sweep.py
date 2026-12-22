#!/usr/bin/env python3
"""B-lite desktop validation sweep: c1-c256 read/write over 20+ generations.

Runs inside the privileged host-root namespace (the same nsenter wrapper as
`local_dry_run_targets.ROOT`) on the desktop lab image. It compares a base
binary (4fd49a77) with a given head binary and records, at each step:

  * throughput (ops/s) and p50/p99/p999 latency from the paper client report;
  * the live NVMe controller count per process from sysfs /sys/class/nvme,
    sampled while the client runs (peak and end-of-step), with the archive
    (`sub-arch-`) and current-generation breakdown;
  * the host setup (OS, kernel, vm.dirty_*, loop direct I/O, filesystem stack,
    lab image size, actual cgroup limits, and the shared-desktop I/O caps).

The desktop is for correctness and controller-count checks only: the shared
desktop caps make the timing numbers non-comparable with GCP. The sweep uses
small sizes and marks every timing row as correctness-only. On a GCP check
host, pass `--host gcp`: the sweep then requires that no cgroup limits its
I/O or memory, and runs at full speed.

The base shows the controller count growing with the fencing generations (one
controller per generation); the head must keep it bounded by the archive
shards (1 current + ceil(archived/1024)). The sweep gates on that: base last
generation > first generation, head last <= first, and (with
`--expect-archive`) at least one `sub-arch-` controller on the head.

Invocation (from the desktop, inside the single heavy-job slot):

  ~/th/run-slot.sh docker run --rm --privileged --network=host --pid=host \
    --cgroupns=host --cgroup-parent=th-lab.slice \
    --entrypoint nsenter tidehunter-rehearsal:latest \
    --target 1 --mount --root --wd -- \
    python3 -B /home/hybr1d/Desktop/PDM/TideHunter/scratch/W4/blite-sweep/experiments/kv-comparison/blite_sweep.py \
    --base-owner .../base/bin/kv-research --base-paper .../base/bin/paper-benchmark \
    --head-owner .../head/bin/kv-research --head-paper .../head/bin/paper-benchmark \
    --expect-archive \
    --work /var/lib/th-reh/ext4/blite-sweep \
    --output /home/hybr1d/th/work/blite-sweep
"""
import argparse
import json
import os
from pathlib import Path
import platform
import shutil
import subprocess
import sys
import threading
import time

HERE = Path(__file__).resolve().parent
REPO = HERE.parents[1]
for path in (HERE, REPO / "experiments/gcp-rdma", REPO / "experiments/nvmeof"):
    if str(path) not in sys.path:
        sys.path.insert(0, str(path))

import desktop_counter_ab as base  # noqa: E402
import paper_campaign  # noqa: E402

NQN_PREFIX = "nqn.2026-01.local.tidehunter:db-"
ARCHIVE_MARKER = "sub-arch-"
DEFAULT_CALLERS = "1,2,4,8,16,32,64,128,256"
DEFAULT_ENTRIES = 32768
DEFAULT_WORK = "/var/lib/th-reh/ext4/blite-sweep"
DEFAULT_OUTPUT = "/home/hybr1d/th/work/blite-sweep"
EXPECTED_DESKTOP_LIMITS = {
    "scope": "shared desktop correctness-only; timing is not comparable with GCP",
    "run_slot": "CPUWeight=1 MemoryHigh=16G rbps=20MB/s wbps=20MB/s riops=300 wiops=300",
    "containers": "cgroup-parent=th-lab.slice (8G shared, 20MB/s, 300 IOPS, CPUWeight=1); "
                  "lab-cap per container 2G, 20MB/s, 300 IOPS",
    "io_caps": "r/w 20 MB/s, 300 IOPS on nvme0n1 and loop0",
}
HOSTS = ("desktop", "gcp")
TIMING_SCOPE = {
    "desktop": "correctness-only under shared-desktop caps; not a performance comparison",
    "gcp": "GCP check host at full speed (no cgroup limits); small sweep sizes, "
           "not a campaign measurement",
}


def dump(path, value):
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = path.with_name(path.name + ".pending")
    temporary.write_text(json.dumps(value, indent=2, sort_keys=True) + "\n")
    temporary.replace(path)


def _read_text(path, default=None):
    try:
        return Path(path).read_text().strip()
    except OSError:
        return default


def _loop_device_for(target):
    """The loop device name backing `target`, from /proc/mounts."""
    for line in (_read_text("/proc/mounts", "") or "").splitlines():
        fields = line.split()
        if len(fields) >= 3 and fields[1] == target:
            source = fields[0]
            if source.startswith("/dev/"):
                return Path(source).name
    return None


def _cgroup_limits():
    """Actual limits of the harness process's cgroup, when readable."""
    path = None
    for line in (_read_text("/proc/self/cgroup", "") or "").splitlines():
        parts = line.split(":", 2)
        if len(parts) == 3 and parts[0] == "0":
            path = parts[2]
            break
    if not path:
        return None
    root = Path("/sys/fs/cgroup") / path.lstrip("/")
    names = ("memory.high", "memory.max", "cpu.weight", "io.max")
    values = {}
    for name in names:
        value = _read_text(root / name)
        if value is not None:
            values[name] = value
    ancestors = {}
    current = root
    base = Path("/sys/fs/cgroup")
    while current != base and current.parent != current:
        current = current.parent
        relative = str(current.relative_to(base))
        if relative in ("", "."):
            break
        ancestor = {}
        for name in names:
            value = _read_text(current / name)
            if value is not None:
                ancestor[name] = value
        if ancestor:
            ancestors[relative] = ancestor
    return {"cgroup": path, "values": values, "ancestors": ancestors}


def _finite_memory(entry):
    """The first finite memory limit in an entry, preferring memory.high."""
    for key in ("memory.high", "memory.max"):
        value = entry.get(key)
        if value and value != "max":
            return value
    return None


def _caps_ok(limits):
    """True when the process cgroup or an ancestor has the desktop I/O and memory caps."""
    if not limits:
        return False
    values = limits.get("values", {})
    ancestors = limits.get("ancestors", {})
    io_max = values.get("io.max", "")
    if not io_max:
        for ancestor in ancestors.values():
            if ancestor.get("io.max"):
                io_max = ancestor["io.max"]
                break
    for token in ("rbps=", "wbps=", "riops=", "wiops="):
        if token not in io_max:
            return False
    memory = _finite_memory(values)
    if memory is None:
        for ancestor in ancestors.values():
            memory = _finite_memory(ancestor)
            if memory is not None:
                break
    return memory is not None


def _io_limited(limits):
    """True when the process cgroup or an ancestor has any finite io.max limit."""
    entries = [limits.get("values", {})] + list(limits.get("ancestors", {}).values())
    for entry in entries:
        for line in (entry.get("io.max") or "").splitlines():
            for token in line.split()[1:]:
                if token.partition("=")[2] not in ("", "max"):
                    return True
    return False


def _full_speed(limits):
    """True when no cgroup limits the process's I/O or memory (GCP hosts)."""
    if not limits:
        return False
    if _io_limited(limits):
        return False
    if _finite_memory(limits.get("values", {})) is not None:
        return False
    return all(_finite_memory(ancestor) is None
               for ancestor in limits.get("ancestors", {}).values())


def check_host_limits(setup, host):
    """Fail unless the cgroup limits match the host: desktop caps, or none on GCP."""
    if host == "desktop" and not setup.get("caps_ok"):
        raise RuntimeError(
            "desktop caps not applied: io.max/memory.high missing in "
            "the process cgroup and its ancestors")
    if host == "gcp" and not setup.get("full_speed"):
        raise RuntimeError(
            "GCP host is limited: io.max or a finite memory limit is set in "
            "the process cgroup or its ancestors")


def host_setup():
    """Host setup recorded with every result."""
    uname = platform.uname()
    dirty = {}
    for key in ("vm.dirty_ratio", "vm.dirty_background_ratio",
                "vm.dirty_bytes", "vm.dirty_background_bytes",
                "vm.dirty_expire_centisecs", "vm.dirty_writeback_centisecs"):
        value = _read_text(f"/proc/sys/{key.replace('.', '/')}")
        if value is not None:
            dirty[key] = value
    loop_name = _loop_device_for("/var/lib/th-reh/ext4")
    loop = {}
    if loop_name:
        loop[loop_name] = {
            "direct_io": _read_text(f"/sys/block/{loop_name}/loop/dio"),
            "backing_file": _read_text(f"/sys/block/{loop_name}/loop/backing_file"),
            "discard_max_bytes": _read_text(
                f"/sys/block/{loop_name}/queue/discard_max_bytes"),
        }
    mounts = []
    for line in (_read_text("/proc/mounts", "") or "").splitlines():
        fields = line.split()
        if len(fields) >= 3 and fields[1] in ("/", "/var/lib/th-reh/ext4"):
            mounts.append({"source": fields[0], "target": fields[1],
                           "fstype": fields[2], "options": fields[3]})
    image = Path("/var/lib/th-reh/img/lab-ext4.img")
    image_bytes = image.stat().st_size if image.exists() else None
    actual_cgroup = _cgroup_limits()
    return {
        "os": f"{uname.system} {uname.release} {uname.version}",
        "kernel": uname.release,
        "machine": uname.machine,
        "vm_dirty": dirty,
        "loop_device": loop_name,
        "loop_direct_io": loop,
        "filesystem_stack": mounts,
        "lab_image": {
            "path": str(image),
            "bytes": image_bytes,
            "gib": (image_bytes // (1024 ** 3)) if image_bytes else None,
        },
        "actual_cgroup": actual_cgroup,
        "caps_ok": _caps_ok(actual_cgroup),
        "full_speed": _full_speed(actual_cgroup),
        "expected_desktop_limits": EXPECTED_DESKTOP_LIMITS,
    }


def _controller_rows(prefix=NQN_PREFIX):
    rows = []
    for path in sorted(Path("/sys/class/nvme").glob("nvme[0-9]*")):
        try:
            subsys = (path / "subsysnqn").read_text().strip()
            transport = (path / "transport").read_text().strip()
            if transport == "pcie" or not subsys.startswith(prefix):
                continue
            try:
                cntlid = int((path / "cntlid").read_text().strip())
            except (OSError, ValueError):
                cntlid = None
            rows.append({
                "controller": path.name,
                "subsysnqn": subsys,
                "transport": transport,
                "cntlid": cntlid,
                "queue_count": int((path / "queue_count").read_text().strip()),
                "sqsize": int((path / "sqsize").read_text().strip()),
                "archive": ARCHIVE_MARKER in subsys,
            })
        except (OSError, ValueError):
            continue
    return rows


class ControllerSampler:
    """Sample live NVMe controllers matching the owner NQN prefix."""

    def __init__(self, prefix=NQN_PREFIX, interval=0.25):
        self.prefix = prefix
        self.interval = interval
        self.samples = []
        self._stop = threading.Event()
        self._thread = None

    def start(self):
        self._stop.clear()
        self._thread = threading.Thread(target=self._run, daemon=True)
        self._thread.start()

    def _run(self):
        while not self._stop.is_set():
            self.samples.append({"time": time.monotonic(),
                                 "controllers": _controller_rows(self.prefix)})
            self._stop.wait(self.interval)

    def stop(self):
        self._stop.set()
        if self._thread is not None:
            self._thread.join(timeout=5)
        self.samples.append({"time": time.monotonic(),
                             "controllers": _controller_rows(self.prefix)})
        return self.summary()

    def summary(self):
        peak = peak_archive = peak_current = 0
        seen = {}
        for sample in self.samples:
            rows = sample["controllers"]
            archive = sum(1 for row in rows if row["archive"])
            current = len(rows) - archive
            peak = max(peak, len(rows))
            peak_archive = max(peak_archive, archive)
            peak_current = max(peak_current, current)
            for row in rows:
                seen[row["controller"]] = row
        return {
            "peak_controllers": peak,
            "peak_archive_controllers": peak_archive,
            "peak_current_controllers": peak_current,
            "unique_controllers": sorted(seen.values(),
                                         key=lambda row: row["controller"]),
            "samples": len(self.samples),
        }


def _phase_row(step, phase, sampler_summary, kind, host):
    latency = phase.get("latency_micros") or {}
    raw = phase.get("raw_phase") or {}
    return {
        "step": step,
        "kind": kind,
        "ops_per_second": phase.get("ops_per_second"),
        "mean_latency_micros": phase.get("mean_latency_micros"),
        "p50_micros": latency.get("p50"),
        "p99_micros": latency.get("p99"),
        "p999_micros": latency.get("p99.9"),
        "raw_phase": raw,
        "reopen_seconds": phase.get("reopen_seconds"),
        "controllers": sampler_summary,
        "timing_scope": TIMING_SCOPE[host],
    }


def _run_phase(controller, job, paper, argv, log_path, api, deadline,
               prefix=NQN_PREFIX, read_fraction=None):
    sampler = ControllerSampler(prefix)
    sampler.start()
    try:
        phase = paper_campaign.run_phase(
            controller, job, paper, argv, log_path, api,
            deadline=deadline, db_label="tidehunter-distributed",
            owner_count=job.get("owner_count", 0),
            read_fraction=read_fraction)
    finally:
        summary = sampler.stop()
    return phase, summary


def _small_generation_argv(paper_binary, paper, config_document, coordinator,
                           small_seconds):
    return [
        str(paper_binary), "--backend", paper["client_backend"],
        "--write-threads", str(paper["write_threads"]),
        "--writes", str(paper["writes_per_thread"]),
        "--write-size", str(paper["value_size"]),
        "--key-len", str(paper["key_len"]),
        "--max-maps", str(paper["max_maps"]),
        "--max-dirty-keys", str(paper_campaign.PAPER_MAX_DIRTY_KEYS),
        "--snapshot-written-bytes", str(paper.get(
            "snapshot_written_bytes",
            paper_campaign.PAPER_SNAPSHOT_WRITTEN_BYTES)),
        "--pause-between-phases-secs", "0",
        "--distributed-config", str(config_document),
        "--reuse", str(coordinator),
        "--mixed-threads", "1",
        "--mixed-duration-secs", str(small_seconds),
        "--read-mode", "get",
        # Write in the joined mixed threads, not the detached background
        # writer: the paper client's close checks Arc::get_mut and a detached
        # background thread still holds a storage clone.
        "--read-percentage", "0",
        "--zipf-exponent", "0.0",
        "--background-writes", "0",
    ]


def run_arm(arm, owner_binary, paper_binary, work_root, args):
    """Run the fill, 20+ generations, and the c1-c256 read/write sweep."""
    work = Path(work_root) / arm
    if work.exists():
        shutil.rmtree(work)
    work.mkdir(parents=True)
    case_dir = work / "case"
    case_dir.mkdir()
    controller = base.LocalHarnessController(work, owner_binary)
    api = base.Api()
    result = {
        "arm": arm,
        "owner_binary": str(owner_binary),
        "paper_binary": str(paper_binary),
        "owner_binary_sha256": base._sha256(owner_binary),
        "paper_binary_sha256": base._sha256(paper_binary),
        "entries": args.entries,
        "value_size": 4096,
        "wal_file_bytes": args.wal_file_bytes,
        "small_generations": args.small_generations,
        "small_seconds": args.small_seconds,
        "measurement_seconds": args.measurement_seconds,
        "callers": [int(value) for value in args.callers.split(",")],
        "steps": [],
    }
    try:
        job = base.make_job("after_writes", args.entries, 4096,
                            args.wal_file_bytes)
        result["value_size"] = job["paper"]["value_size"]
        job["paper"]["measurement_seconds"] = args.measurement_seconds
        job["read_lanes"] = args.read_lanes
        config_document, options = paper_campaign._prepared_document(
            controller, job, case_dir, api)
        coordinator = Path(options["path"])
        paper = job["paper"]
        fill, fill_summary = _run_phase(
            controller, job, paper,
            paper_campaign._client_argv(
                paper_binary, paper, "fill", db_path=coordinator,
                config_document=config_document),
            case_dir / "fill" / "client.log", api,
            deadline=paper_campaign._phase_deadline(
                controller, paper_campaign._fill_estimate(paper)))
        result["steps"].append(_phase_row(
            "fill", fill, fill_summary, "fill", args.host))
        for index in range(args.small_generations):
            argv = _small_generation_argv(
                paper_binary, paper, config_document, coordinator,
                args.small_seconds)
            phase, summary = _run_phase(
                controller, job, paper, argv,
                case_dir / f"small-{index:02d}" / "client.log", api,
                deadline=time.monotonic() + 300)
            result["steps"].append(_phase_row(
                f"gen-{index:02d}", phase, summary, "generation", args.host))
        for callers in result["callers"]:
            for kind in ("read", "write"):
                workload = paper_campaign._parallel_workload(kind, callers)
                workload["name"] = f"{kind}-c{callers}"
                mixed = paper_campaign._mixed_arguments(paper, workload)
                argv = paper_campaign._client_argv(
                    paper_binary, paper, workload, db_path=coordinator,
                    config_document=config_document, mixed=mixed)
                phase, summary = _run_phase(
                    controller, job, paper, argv,
                    case_dir / f"{kind}-c{callers}" / "client.log", api,
                    deadline=time.monotonic() + 300,
                    read_fraction=1.0 if kind == "read" else 0.0)
                result["steps"].append(_phase_row(
                    f"{kind}-c{callers}", phase, summary, kind, args.host))
    except BaseException as exc:
        result["error"] = repr(exc)
    finally:
        try:
            controller.stop_tide()
        finally:
            if "error" not in result:
                shutil.rmtree(work, ignore_errors=True)
    result["controller_growth"] = _controller_growth(result)
    return result


def _controller_growth(result):
    generations = [step for step in result.get("steps", [])
                   if step["kind"] == "generation"]
    if not generations:
        return None
    return {
        "first_generation_controllers": generations[0]["controllers"]["peak_controllers"],
        "last_generation_controllers": generations[-1]["controllers"]["peak_controllers"],
        "generations": len(generations),
    }


def _expected_archive_shards(result):
    """Expected archive shards for the dataset: ceil(WAL files / 1024)."""
    entries = result.get("entries")
    wal_file_bytes = result.get("wal_file_bytes")
    if not entries or not wal_file_bytes:
        return 1
    value_size = result.get("value_size", 4096)
    payload = entries * (paper_campaign.PAPER_KEY_BYTES + value_size)
    files = (payload + wal_file_bytes - 1) // wal_file_bytes
    return max(1, (files + 1023) // 1024)


def _head_flat(head_result):
    """The head is bounded by one current controller plus its archive shards.

    The bound is independent of the observed archive count: the dataset's
    expected shard count is ceil(WAL files / 1024), and the archive count must
    not grow after the first archive controller appears.
    """
    generations = [step for step in head_result.get("steps", [])
                   if step["kind"] == "generation"]
    if not generations:
        return False
    archive_counts = [step["controllers"]["peak_archive_controllers"]
                      for step in generations]
    controller_counts = [step["controllers"]["peak_controllers"]
                         for step in generations]
    expected_archive = _expected_archive_shards(head_result)
    if max(archive_counts) > expected_archive:
        return False
    # One current controller plus the expected archive shards. A head that
    # keeps an old attached controller during reconnect may need this bound
    # adjusted after a head sweep.
    if max(controller_counts) > 1 + expected_archive:
        return False
    archive_steps = [count for count in archive_counts if count >= 1]
    if archive_steps and archive_steps[-1] > archive_steps[0]:
        return False
    return True


def sweep_checks(base_result, head_result, expect_archive):
    """Pass/fail gates for the controller-count and archive-marker checks."""
    checks = {}
    if base_result is not None:
        growth = _controller_growth(base_result)
        checks["base_grows"] = bool(
            growth and growth["last_generation_controllers"]
            > growth["first_generation_controllers"])
    if head_result is not None:
        checks["head_flat"] = _head_flat(head_result)
        if expect_archive:
            generations = [step for step in head_result.get("steps", [])
                           if step["kind"] == "generation"]
            checks["head_archive_present"] = bool(
                generations and any(
                    step["controllers"]["peak_archive_controllers"] >= 1
                    for step in generations))
    return checks


def compare_arms(base_result, head_result, host="desktop"):
    """Controller-count growth and timing rows labelled with the host scope."""
    def by_step(result):
        return {step["step"]: step for step in result.get("steps", [])}

    base_steps = by_step(base_result)
    head_steps = by_step(head_result)
    rows = []
    for step in base_steps:
        if step not in head_steps:
            continue
        b, h = base_steps[step], head_steps[step]
        rows.append({
            "step": step,
            "kind": b["kind"],
            "base_controllers": b["controllers"]["peak_controllers"],
            "head_controllers": h["controllers"]["peak_controllers"],
            "base_archive_controllers": b["controllers"]["peak_archive_controllers"],
            "head_archive_controllers": h["controllers"]["peak_archive_controllers"],
            "base_ops_per_second": b["ops_per_second"],
            "head_ops_per_second": h["ops_per_second"],
            "base_p50_micros": b["p50_micros"],
            "head_p50_micros": h["p50_micros"],
            "base_p99_micros": b["p99_micros"],
            "head_p99_micros": h["p99_micros"],
            "base_p999_micros": b["p999_micros"],
            "head_p999_micros": h["p999_micros"],
            "timing_scope": TIMING_SCOPE[host],
        })
    return {
        "rows": rows,
        "timing_scope": TIMING_SCOPE[host],
        "base_controller_growth": _controller_growth(base_result),
        "head_controller_growth": _controller_growth(head_result),
    }


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--base-owner", type=Path)
    parser.add_argument("--base-paper", type=Path)
    parser.add_argument("--head-owner", type=Path)
    parser.add_argument("--head-paper", type=Path)
    parser.add_argument("--work", type=Path, default=Path(DEFAULT_WORK))
    parser.add_argument("--output", type=Path, default=Path(DEFAULT_OUTPUT))
    parser.add_argument("--entries", type=int, default=DEFAULT_ENTRIES)
    parser.add_argument("--small-generations", type=int, default=20)
    parser.add_argument("--small-seconds", type=int, default=1)
    parser.add_argument("--measurement-seconds", type=int, default=1)
    parser.add_argument("--callers", default=DEFAULT_CALLERS)
    parser.add_argument("--read-lanes", type=int, default=8)
    parser.add_argument("--wal-file-bytes", type=int, default=8 * 1024 * 1024)
    parser.add_argument("--only", choices=("base", "head"), default=None)
    parser.add_argument("--expect-archive", action="store_true",
                        help="require sub-arch- controllers on the head arm")
    parser.add_argument("--host", choices=HOSTS, default="desktop",
                        help="desktop requires the shared caps; gcp requires no limits")
    args = parser.parse_args()
    if os.geteuid() != 0:
        raise SystemExit("run through the privileged host-root nsenter wrapper")
    if args.only != "head" and (args.base_owner is None or args.base_paper is None):
        raise SystemExit("--base-owner and --base-paper are required unless --only head")
    if args.only != "base" and (args.head_owner is None or args.head_paper is None):
        raise SystemExit("--head-owner and --head-paper are required unless --only base")
    output = args.output.resolve()
    output.mkdir(parents=True, exist_ok=True)
    work = args.work.resolve()
    work.mkdir(parents=True, exist_ok=True)
    before_kernel, before_dmesg, before_journal = base.kernel_summary()
    (output / "dmesg-before.txt").write_text(before_dmesg)
    (output / "journal-before.txt").write_text(before_journal)
    result = {
        "schema_version": 1,
        "scope": f"B-lite {args.host} sweep: correctness and controller-count check",
        "host": args.host,
        "host_setup": host_setup(),
        "kernel_before": before_kernel,
        "expect_archive": args.expect_archive,
        "complete": False,
        "arms": {},
    }
    try:
        check_host_limits(result["host_setup"], args.host)
        if args.only != "head":
            result["arms"]["base"] = run_arm(
                "base", args.base_owner.resolve(), args.base_paper.resolve(),
                work, args)
        if args.only != "base":
            result["arms"]["head"] = run_arm(
                "head", args.head_owner.resolve(), args.head_paper.resolve(),
                work, args)
        base_result = result["arms"].get("base")
        head_result = result["arms"].get("head")
        if base_result is not None and head_result is not None:
            result["comparison"] = compare_arms(base_result, head_result, args.host)
        checks = sweep_checks(base_result, head_result, args.expect_archive)
        checks["arms_ok"] = all("error" not in arm
                                for arm in result["arms"].values())
        result["checks"] = checks
        result["complete"] = all(checks.values())
    except BaseException as exc:
        import traceback
        result["error"] = repr(exc)
        result["traceback"] = traceback.format_exc()
    finally:
        after_kernel, after_dmesg, after_journal = base.kernel_summary()
        (output / "dmesg-after.txt").write_text(after_dmesg)
        (output / "journal-after.txt").write_text(after_journal)
        result["kernel_after"] = after_kernel
        result["kernel_no_new_bad"] = all(
            after_kernel[source][pattern] <= before_kernel[source][pattern]
            for source in ("dmesg_bad", "journal_bad")
            for pattern in base.FORBIDDEN)
        dump(output / "sweep.json", result)
    print(json.dumps({
        "complete": result["complete"],
        "kernel_no_new_bad": result["kernel_no_new_bad"],
        "error": result.get("error"),
        "checks": result.get("checks"),
        "arms": {name: {
            "steps": len(arm.get("steps", [])),
            "error": arm.get("error"),
            "controller_growth": _controller_growth(arm),
        } for name, arm in result["arms"].items()},
        "comparison": result.get("comparison", {}).get("rows", []),
    }, sort_keys=True))
    return 0 if result["complete"] and result.get("kernel_no_new_bad") else 1


if __name__ == "__main__":
    sys.exit(main())
