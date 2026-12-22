#!/usr/bin/env python3
"""Run the six diag1 kernel cells on one host through the production paths.

The driver builds the fleet config the fair campaign would build, then calls
`cloud_controller.Controller.run_case` for each cell. Every request follows the
fleet route:

    Controller.run_case
    -> run_nvmeof_floor / run_stage_trace
    -> Controller.request -> guest_operation
    -> nvmeof_floor_export: write the floor image, campaign_targets
       target-setup publishes a kernel nvmet port, subsystem and namespace
    -> campaign_targets host-connect with the cell's io_queues, queue_size and
       poll_queues
    -> fio floor sweep or trace arm/workload/collect
    -> campaign_targets host-disconnect, then nvmeof_floor_cleanup runs
       campaign_targets target-cleanup

Substitutions, recorded in the report:

* nvmet over TCP instead of nvmet over RDMA. The cell's queue geometry, I/O
  mode (interrupt or polled) and workload are unchanged.
* One kernel stands in for the coordinator and the owner host. Both trace
  roles arm the same tracefs, and the one collected buffer is returned to both
  roles; the parser keeps host and target events apart by event name.
* The floor image is the 256 MiB minimum instead of the fleet 2 GiB, to bound
  local writes. The workload, namespace warm region and queue geometry are the
  cell's.
* The owner and coordinator guest functions run in this process rather than in
  a separate guest process.
* The run root lives on the lab ext4 image and is bind-mounted below the fleet
  run root, because the desktop Btrfs root can return NVME_SC_INTERNAL for
  nvmet buffered writes.

The desktop grants no passwordless sudo, so run as root in the privileged
rehearsal image, which carries fio, nvme-cli and the guest Python:

    docker run --rm -i --name th-kernel-cells-<tag> \
        --privileged --network host --pid host --cgroupns host \
        --cpuset-cpus 0-4,6-12,16-20,22-28 \
        --device-write-bps /dev/nvme0n1:200mb \
        --memory 8g --memory-swap 8g \
        --entrypoint nice \
        -v /sys/kernel/config:/sys/kernel/config \
        -v /sys/class/nvme:/sys/class/nvme \
        -v /sys/kernel/tracing:/sys/kernel/tracing \
        -v /dev:/dev \
        -v /var/lib/th-reh/ext4:/mnt/tidehunter-kv-comparison \
        -v <source>:/src:ro \
        tidehunter-launch-rehearsal:latest \
        -n 19 /opt/tidehunter-python/bin/python3 \
        /src/experiments/gcp-rdma/rehearse_kernel_cells.py --no-mount --tag <tag>

`--no-mount` makes the fleet run root the ext4 bind, so nothing is mounted
inside the container. On a host with passwordless sudo the `unshare -m` form
with `--storage` works instead:

    sudo -n unshare -m --propagation private \
        python3 experiments/gcp-rdma/rehearse_kernel_cells.py --tag <tag>

The report lands in <storage>/kernel-cells-<tag>/report.json.
"""
import argparse
import copy
import ipaddress
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
import time
import traceback
import uuid

# The source tree is mounted read-only in the rehearsal container.
sys.dont_write_bytecode = True

HERE = Path(__file__).resolve().parent
ENGINE = HERE.parents[1]
KV = ENGINE / "experiments" / "kv-comparison"
sys.path.insert(0, str(KV))
sys.path.insert(0, str(HERE))

import kernel_logs  # noqa: E402
import nvmeof_path_probe  # noqa: E402

import cloud_controller as controller  # noqa: E402

DATA_ROOT = Path("/mnt/tidehunter-kv-comparison")
# The fleet run root. The desktop root is Btrfs and nvmet buffered writes into
# a Btrfs file can return NVME_SC_INTERNAL, so the rehearsal runs on the lab
# ext4 image and binds it below the fleet root.
LAB_EXT4 = Path("/var/lib/th-reh/ext4")
CONFIGFS = Path("/sys/kernel/config/nvmet")
SYS_NVME = Path("/sys/class/nvme")
REHEARSAL_IMAGE_BYTES = 256 * 1024**2
KERNEL_ERRORS = ("Bad page", "BUG:", "Oops", "general protection")
MODULES = ("nvme_fabrics", "nvme_tcp", "nvmet", "nvmet_tcp")
PRIVATE = tuple(ipaddress.ip_network(value) for value in
                ("10.0.0.0/8", "172.16.0.0/12", "192.168.0.0/16"))


class RehearsalError(RuntimeError):
    pass


def run(argv, *, timeout=30, check=True):
    """Run one bounded host command."""
    completed = subprocess.run([str(value) for value in argv], capture_output=True,
                               text=True, timeout=timeout)
    if check and completed.returncode:
        raise RehearsalError("command failed: " + " ".join(str(v) for v in argv)
                             + ": " + (completed.stderr or completed.stdout)[-2000:])
    return completed


def owned_address(value):
    address = ipaddress.ip_address(value)
    if address.version != 4 or not any(address in network for network in PRIVATE):
        raise RehearsalError("rehearsal address must be an RFC1918 IPv4 address")
    return str(address)


def load_modules():
    """Load the NVMe-oF modules a rehearsal needs; module parameters are untouched."""
    loaded = {}
    for name in MODULES:
        present = (Path("/sys/module") / name).is_dir()
        if not present:
            run(["modprobe", name], check=False)
            present = (Path("/sys/module") / name).is_dir()
        loaded[name] = present
    missing = [name for name, present in loaded.items() if not present]
    if missing:
        raise RehearsalError("kernel modules unavailable: " + ", ".join(missing))
    return loaded


def ensure_configfs():
    if not CONFIGFS.is_dir():
        if not os.path.ismount("/sys/kernel/config"):
            run(["mount", "-t", "configfs", "configfs", "/sys/kernel/config"], check=False)
        if not CONFIGFS.is_dir():
            raise RehearsalError("nvmet configfs unavailable")
    return {"configfs_mounted": os.path.ismount("/sys/kernel/config"),
            "nvmet_configfs": str(CONFIGFS)}


def ensure_link(name, address):
    """Create the private dummy link that carries the TCP target address."""
    existing = run(["ip", "link", "show", name], check=False)
    created = existing.returncode != 0
    if not created:
        # A link left by a killed run may be down or lack the address; refuse it
        # by name instead of failing later at the nvmet-tcp bind.
        shown = run(["ip", "-br", "addr", "show", "dev", name], check=False)
        text = shown.stdout if shown.returncode == 0 else ""
        if " UP " not in text or address + "/32" not in text:
            raise RehearsalError("existing rehearsal link " + name
                                 + " is not up with " + address + "/32: " + text.strip())
        return False
    try:
        run(["ip", "link", "add", name, "type", "dummy"])
        run(["ip", "addr", "replace", address + "/32", "dev", name])
        run(["ip", "link", "set", "dev", name, "up"])
    except BaseException:
        remove_link(name)
        raise
    return True


def remove_link(name):
    run(["ip", "link", "del", name], check=False)


def filesystem_of(path):
    """The (fstype, mount point) of the longest mount covering path."""
    resolved = os.path.realpath(str(path))
    best = ("", "")
    for line in Path("/proc/self/mounts").read_text().splitlines():
        fields = line.split()
        if len(fields) < 3:
            continue
        target = (fields[1].replace("\\040", " ").replace("\\011", "\t")
                  .replace("\\012", "\n").replace("\\134", "\\"))
        prefix = target.rstrip("/")
        # The root mount covers every path; a nested mount covers its subtree.
        if resolved == target or not prefix or resolved.startswith(prefix + "/"):
            if len(target) >= len(best[1]):
                best = (fields[2], target)
    return best


def require_non_cow(path):
    """nvmet buffers writes into the namespace file; a CoW root returns errors."""
    fstype, mount = filesystem_of(path)
    if fstype not in ("ext4", "xfs"):
        raise RehearsalError(str(path) + " is on " + (fstype or "an unknown filesystem")
                             + " (" + (mount or "?") + "), not ext4 or xfs")
    free = shutil.disk_usage(str(path)).free
    if free < 4 * 1024**3:
        raise RehearsalError(str(path) + " has less than 4 GiB free")
    return fstype


def mount_root(storage, root):
    """Bind one exclusive directory of the lab ext4 image at the fleet run root."""
    source = storage / root.name
    source.mkdir(mode=0o700, parents=True, exist_ok=False)
    fstype = require_non_cow(source)
    root.parent.mkdir(mode=0o755, parents=True, exist_ok=True)
    root.mkdir(mode=0o700)
    run(["mount", "--bind", str(source), str(root)])
    return source, fstype


def configfs_objects():
    """The nvmet object names present now; the run must add none that survive."""
    result = {}
    for kind in ("ports", "subsystems", "hosts"):
        directory = CONFIGFS / kind
        result[kind] = sorted(entry.name for entry in directory.iterdir()) if directory.is_dir() else []
    return result


def nvme_controllers():
    return sorted(entry.name for entry in SYS_NVME.iterdir()) if SYS_NVME.is_dir() else []


def kernel_errors(since_epoch):
    """Count the reviewed kernel failure signatures since the run started."""
    # The rehearsal image has dmesg but no journalctl; either reads the
    # current boot. A missing journal is not an error, it is the fallback.
    candidates = ((["journalctl", "-k", "-b", "--no-pager", "--output=cat",
                    "--since", "@" + str(int(since_epoch))], "journalctl"),
                  (["dmesg"], "dmesg"))
    text, source = "", "unavailable"
    for argv, name in candidates:
        try:
            completed = run(argv, timeout=60, check=False)
        except OSError:
            continue
        if completed.returncode == 0:
            text, source = completed.stdout, name
            break
    lines = [line for line in text.splitlines()
             if any(pattern in line for pattern in KERNEL_ERRORS)]
    counts = kernel_logs.counts(text)
    wanted = ("bad_page", "bug", "oops", "general_protection")
    return {"source": source, "readable": source in ("journalctl", "dmesg") and bool(text.strip()),
            "counts": {name: counts[name] for name in wanted}, "lines": lines[:20]}


def kernel_increase(observed, baseline):
    """True when any reviewed signature grew above its pre-run count."""
    return any(observed["counts"][name] > baseline["counts"][name]
               for name in observed["counts"])


class LocalKernelFleet:
    """Local controller adapter that keeps the guest export path open on TCP."""

    kernel_transport = "tcp"

    def __init__(self, config):
        self.config = config
        self.collected = {}

    def validate_config(self, config):
        if config is not self.config:
            raise RehearsalError("the rehearsal controller must use its exact config")
        return config

    def guard(self):
        if os.geteuid() != 0:
            raise RehearsalError("the kernel rehearsal requires root")
        if not CONFIGFS.is_dir():
            raise RehearsalError("nvmet configfs is not mounted")
        return {"scope": "one host, nvmet over tcp", "configfs": str(CONFIGFS)}

    def identity(self, index):
        host = (self.config["fleet"]["coordinator"] if index == -1
                else self.config["fleet"]["nodes"][index])
        return {"instanceId": host["instance_id"],
                "boot_id": Path("/proc/sys/kernel/random/boot_id").read_text().strip(),
                "scope": "one host standing in for a fleet guest"}

    def monitor_spec(self, results):
        return {"schema_version": 1, "run_id": self.config["prefix"],
                "state_dir": str(self.config["fleet"]["data_root"] / "monitor-state"),
                "results_root": str(results),
                "deadline_utc": self.config["deadline_utc"],
                "hosts": [], "ports": {}, "allow_loopback_hosts": False}

    def request(self, index, request, *, case, timeout, export):
        del case, timeout, export
        action = request["action"]
        if action in ("monitor_start", "monitor_stop"):
            return {"complete": True, "inactive": True,
                    "reason": "the rehearsal does not start the monitoring stack"}
        if action not in ("nvmeof_floor_export", "nvmeof_floor_cleanup", "trace_shell"):
            raise RehearsalError("unsupported rehearsal guest action: " + action)
        if action == "trace_shell" and request.get("kind") == "collect":
            # One kernel serves both roles: the first collect returns the
            # buffer and restores tracefs, so the second role reads the same
            # text instead of an empty buffer.
            if request["case_id"] in self.collected:
                return self.collected[request["case_id"]]
            result = controller.guest_operation(self.config, request, {}, local_mode=self)
            self.collected[request["case_id"]] = result
            return result
        return controller.guest_operation(self.config, request, {}, local_mode=self)


def rehearsal_config(root, jobs, address):
    """The fair 2-host fleet config, with this host as coordinator and owner 0."""
    deadline = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(time.time() + 6 * 3600))
    nodes = [{"index": 0, "instance_id": "rehearsal-owner-0", "address": address},
             {"index": 1, "instance_id": "rehearsal-owner-1", "address": address}]
    return {
        "account": controller.ACCOUNT, "bucket": "rehearsal",
        "bucket_region": "local", "prefix": "rehearse-kernel-cells",
        "source_revision": "0" * 40, "source_sha256": "0" * 64,
        "binary_sha256": "0" * 64, "binary_blake2b512": "0" * 128,
        "repository_root": str(ENGINE),
        "binary": str(root / "runtime/bin/kv-research"),
        "fdb_library_dir": str(root / "runtime/lib"),
        "deadline_utc": deadline,
        "spec": {"mode": "standard-with-live-nvmeof",
                 "selection": jobs[0]["selection"],
                 "owner_hosts": 1,
                 "hard_deadline_seconds": 6 * 3600,
                 "export_reserve_seconds": 60},
        "fleet": {"schema_version": 1, "run_id": "rehearse-kernel-cells",
                  "region": "local", "data_root": str(root),
                  "coordinator": {"instance_id": "rehearsal-coordinator",
                                  "address": address},
                  "nodes": nodes,
                  "instance_type": "local", "server_cpus": 4,
                  "server_memory_mib": 16384, "client_cpus": 4,
                  "client_memory_mib": 16384, "replication_factor": 1},
    }


def cell_checks(runtime, job):
    """The floor or trace evidence the cell must leave behind."""
    directory = runtime.root / "cases" / job["case_id"]
    receipt = json.loads((directory / "receipt.json").read_text())
    checks = {"receipt_status": receipt.get("status")}
    if receipt.get("status") != "completed":
        # run_floor_case returns a failed receipt for a RuntimeError/ValueError
        # and writes no result file; carry its error into the report.
        checks["receipt_error"] = receipt.get("error")
        return checks
    if job["case_kind"] == "nvmeof_floor":
        result = json.loads((directory / "nvmeof_floor_result.json").read_text())
        points = result.get("points")
        checks.update(points=len(points or []),
                      positive_iops=all(point.get("iops", 0) > 0 for point in points or []),
                      target_page_cache=result.get("target_page_cache"))
    else:
        result = json.loads((directory / "trace_result.json").read_text())
        parsed = result.get("parsed", {})
        checks.update(
            host_intervals=parsed.get("coordinator", {}).get("host", {}).get("count", 0),
            target_intervals=parsed.get("owner", {}).get("target", {}).get("count", 0),
            raw_files=sorted(result.get("raw_files", {})))
    return checks


def checks_pass(job, checks):
    if checks.get("receipt_status") != "completed":
        return False
    if job["case_kind"] == "nvmeof_floor":
        return (checks.get("points") == len(job["workload"]["iodepth"])
                and checks.get("positive_iops") is True
                and checks.get("target_page_cache") == "buffered_file_page_cache")
    return checks.get("host_intervals", 0) > 0 and checks.get("target_intervals", 0) > 0


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--fixture", default=str(HERE / "fixtures" / "diag1-kernel-cells.json"))
    parser.add_argument("--tag", default=None)
    parser.add_argument("--address", default="192.168.250.1")
    parser.add_argument("--link", default="thkern0")
    parser.add_argument("--cells", default=None,
                        help="comma-separated fair_label values; default all six")
    parser.add_argument("--report", default=None)
    parser.add_argument("--storage", default=str(LAB_EXT4),
                        help="non-CoW directory that holds the run root")
    parser.add_argument("--no-mount", action="store_true",
                        help="run directly below /mnt/tidehunter-kv-comparison")
    parser.add_argument("--stop-on-kernel-error", action=argparse.BooleanOptionalAction,
                        default=True,
                        help="stop the cell loop on the first kernel failure signature")
    args = parser.parse_args(argv)

    if os.geteuid() != 0:
        raise SystemExit("the kernel rehearsal requires root")
    # The rehearsal job carries paper transport tcp, not the reviewed rdma
    # document, so the local-only unreviewed flag admits the owner count.
    os.environ["TH_LOCAL_UNREVIEWED_CELLS"] = "1"
    address = owned_address(args.address)
    tag = args.tag or time.strftime("%Y%m%dT%H%M%SZ", time.gmtime())
    root = DATA_ROOT / ("kernel-cells-" + tag)
    if root.exists():
        raise SystemExit("rehearsal root exists: " + str(root))
    jobs = json.loads(Path(args.fixture).read_text())["jobs"]
    if args.cells:
        wanted = set(args.cells.split(","))
        jobs = [job for job in jobs if job["fair_label"] in wanted]
        if len(jobs) != len(wanted):
            raise SystemExit("requested cells are not all in the fixture")
    for job in jobs:
        nvmeof_path_probe.validate_floor_job(job) \
            if job["case_kind"] == "nvmeof_floor" else nvmeof_path_probe.validate_trace_job(job)

    started_epoch = time.time()
    preflight = {"modules": load_modules(), "configfs": ensure_configfs(),
                 "nvme_cli": shutil.which("nvme"), "fio": shutil.which("fio"),
                 "ip": shutil.which("ip")}
    if not all(preflight[name] for name in ("nvme_cli", "fio", "ip")):
        raise SystemExit("nvme-cli, fio and ip are required")
    before_configfs = configfs_objects()
    before_controllers = nvme_controllers()
    DATA_ROOT.mkdir(mode=0o755, parents=True, exist_ok=True)
    mounted = not args.no_mount
    storage, fstype = root, "unmounted"

    config = rehearsal_config(root, jobs, address)
    report = {
        "schema": 1, "tag": tag, "run_root": str(root), "transport": "tcp",
        "substitutions": [
            "nvmet over TCP instead of RDMA",
            "one kernel stands in for the coordinator and the owner host",
            "the one collected trace buffer is returned to both roles",
            "the floor image is the 256 MiB minimum instead of 2 GiB",
            "guest functions run in this process, not in a separate guest process",
        ],
        "preflight": preflight, "cells": [],
    }
    failure = None
    link_created = False
    boot_before = kernel_errors(0)
    try:
        if mounted:
            storage, fstype = mount_root(Path(args.storage), root)
        else:
            fstype = require_non_cow(DATA_ROOT)
            root.mkdir(mode=0o700)
        # The fleet writes the 2 GiB floor image; the rehearsal keeps the 256 MiB
        # minimum so the local disk writes stay bounded.
        (root / "host-setup.json").write_text(json.dumps(
            {"page_cache_bytes": REHEARSAL_IMAGE_BYTES}) + "\n")
        link_created = ensure_link(args.link, address)
        runtime = controller.Controller(config, {}, local_mode=LocalKernelFleet(config))
        run_epoch = time.time()
        for job in jobs:
            cell = copy.deepcopy(job)
            cell["transport"] = "tcp"
            item = {"case_id": cell["case_id"], "fair_label": cell["fair_label"],
                    "case_kind": cell["case_kind"], "io_mode": cell["io_mode"],
                    "queue_geometry": cell["queue_geometry"], "status": "failed"}
            started = time.monotonic()
            try:
                runtime.run_case(cell)
                item["checks"] = cell_checks(runtime, cell)
                item["status"] = "completed" if checks_pass(cell, item["checks"]) else "failed"
                if item["status"] != "completed" and not item.get("error"):
                    item["error"] = item["checks"].get("receipt_error") or "case receipt is not completed"
            except Exception as exc:
                item["error"] = (type(exc).__name__ + ": " + str(exc))[:4096]
                item["traceback"] = traceback.format_exc()[-8000:]
            item["seconds"] = round(time.monotonic() - started, 1)
            report["cells"].append(item)
            print(json.dumps({"cell": item["fair_label"], "status": item["status"],
                              "seconds": item["seconds"]}), flush=True)
            if args.stop_on_kernel_error:
                # The previous boot logged a Bad page under nvme-tcp loopback
                # churn. One increase stops the loop; teardown still runs.
                observed = kernel_errors(run_epoch)
                if kernel_increase(observed, boot_before):
                    report["kernel_stop"] = {"after_cell": item["fair_label"], **observed}
                    print(json.dumps({"stopped": "kernel error",
                                      "after_cell": item["fair_label"],
                                      "counts": observed["counts"]}), flush=True)
                    break
    finally:
        after_configfs = configfs_objects()
        after_controllers = nvme_controllers()
        if link_created:
            remove_link(args.link)
        report["cleanup"] = {
            "configfs_before": before_configfs, "configfs_after": after_configfs,
            "configfs_added": {kind: sorted(set(after_configfs[kind]) - set(before_configfs[kind]))
                               for kind in before_configfs},
            "controllers_added": sorted(set(after_controllers) - set(before_controllers)),
            "floor_directories": sorted(entry.name for entry in (root / "floors").iterdir())
            if (root / "floors").is_dir() else [],
            "link_removed": not link_created or run(["ip", "link", "show", args.link],
                                                    check=False).returncode != 0,
        }
        if mounted:
            run(["umount", str(root)], check=False)
        report["root"] = str(storage)
        report["storage"] = {"path": str(storage), "filesystem": fstype,
                             "mount_removed": not mounted or not os.path.ismount(root)}
        report["kernel_errors"] = kernel_errors(started_epoch)
        report["kernel_errors_before"] = boot_before
        report["kernel_errors_after"] = kernel_errors(0)
        cleanup = report["cleanup"]
        report["passed"] = (len(report["cells"]) == len(jobs)
                            and "kernel_stop" not in report
                            and all(cell["status"] == "completed" for cell in report["cells"])
                            and not any(cleanup["configfs_added"].values())
                            and not cleanup["controllers_added"]
                            and not cleanup["floor_directories"]
                            and cleanup["link_removed"]
                            and report["storage"]["mount_removed"]
                            and report["kernel_errors"]["readable"]
                            and report["kernel_errors_before"]["readable"]
                            and report["kernel_errors_after"]["readable"]
                            and not kernel_increase(report["kernel_errors"],
                                                    report["kernel_errors_before"])
                            and not kernel_increase(report["kernel_errors_after"],
                                                    report["kernel_errors_before"]))
        path = Path(args.report) if args.report else storage / "report.json"
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(json.dumps(report, indent=1, sort_keys=True) + "\n")
        # The container runs as root; the operator must read the report.
        os.chmod(path, 0o644)
        if storage.is_dir():
            os.chmod(storage, 0o755)
        report["report"] = str(path)
        print(json.dumps({key: report[key] for key in
                          ("passed", "cells", "cleanup", "kernel_errors", "report")},
                         indent=1), flush=True)
    if not report["passed"]:
        failure = 1
    return failure


if __name__ == "__main__":
    sys.exit(main())
