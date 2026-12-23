#!/usr/bin/env python3
"""Desktop root proof that poll queues work end to end on the NVMe-oF TCP route.

The maintained CI proof in ``.github/scripts/kernel_nvme_tcp_ci.py`` runs it on
a host root with systemd.  This driver runs the same engine qualification
client from a privileged container: the kernel is the host kernel, the owner
process starts as a child, and the qualification proof itself owns connect,
reads, writes, fences, controller loss (read resume and write fail-stop), abrupt
adoption and target reuse.  It is correctness evidence only, never a performance number.

Usage inside a privileged container as root:

    python3 -B nvmeof_poll_proof.py --binary /work/target/debug/kv-research \
        --root /var/lib/th-reh/ext4/kernel-path/run1 --poll-queues 1,2,4 \
        --tiers native --seconds 180
"""

import argparse
import errno
import importlib.util
import json
import os
import shutil
import signal
import socket
import subprocess
import sys
import threading
import time
import uuid
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
for path in (ROOT / "experiments", ROOT / "experiments/kv-comparison"):
    if str(path) not in sys.path:
        sys.path.insert(0, str(path))

import cloud_campaign  # noqa: E402
import local_dry_run_targets as targets  # noqa: E402
import nvmeof_path_probe as probe  # noqa: E402

NVMET = Path("/sys/kernel/config/nvmet")
SYSFS_NVME = Path("/sys/class/nvme")


def load_ci():
    path = ROOT / ".github/scripts/kernel_nvme_tcp_ci.py"
    spec = importlib.util.spec_from_file_location("kernel_nvme_tcp_ci", path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


ci = load_ci()


def dump(path, value):
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(value, indent=2, sort_keys=True) + "\n")


def run(argv, timeout, log=None):
    argv = list(map(str, argv))
    try:
        result = subprocess.run(argv, check=False, text=True, capture_output=True,
                                timeout=timeout)
    except subprocess.TimeoutExpired as exc:
        if log is not None:
            Path(log).write_text("stdout:\n" + (exc.stdout or "") +
                                 "\nstderr:\n" + (exc.stderr or ""))
        raise
    if log is not None:
        Path(log).write_text("stdout:\n" + result.stdout + "\nstderr:\n" + result.stderr)
    if result.returncode:
        raise RuntimeError(f"command failed ({result.returncode}): {argv!r}; "
                           f"stdout={result.stdout[-3000:]!r}; stderr={result.stderr[-3000:]!r}")
    return result.stdout


def owned_controllers(services):
    return targets._owned_controllers(SYSFS_NVME, "tcp", "127.0.0.1", services, lambda host, subsys: True)


def delete_controllers(services, deadline):
    return targets._delete_owned_controllers(
        SYSFS_NVME, "tcp", "127.0.0.1", services, lambda host, subsys: True, deadline=deadline)


def configfs_inventory():
    return {
        "ports": sorted(path.name for path in (NVMET / "ports").iterdir()),
        "subsystems": sorted(path.name for path in (NVMET / "subsystems").iterdir()),
    }


def controller_inventory():
    """Geometry and identity of every host NVMe controller, for failure evidence."""
    rows = []
    for controller in sorted(SYSFS_NVME.glob("nvme*")):
        def read(name):
            try:
                return (controller / name).read_text().strip()
            except OSError:
                return None
        rows.append({
            "controller": controller.name,
            "transport": read("transport"),
            "address": read("address"),
            "subsysnqn": read("subsysnqn"),
            "queue_count": read("queue_count"),
            "sqsize": read("sqsize"),
        })
    return rows


def force_configfs_cleanup(port_id, before, database_ids=()):
    """Remove only this run's target port and the subsystems it created.

    Another owner process on the desktop can create objects after our
    inventory.  The service pair is claimed for this cell, so a port with this
    id and the subsystems linked to it can only be ours.  A subsystem can
    outlive its port when the owner exits abnormally; remove a new subsystem
    whose NQN carries this cell's database id even when the port is already
    gone.  Never touch a subsystem present in the pre-owner inventory.
    """
    name = str(port_id)
    port = NVMET / "ports" / name
    created = []
    if port.is_dir():
        if (port / "subsystems").is_dir():
            created = [link.name for link in (port / "subsystems").iterdir()]
            for link in (port / "subsystems").iterdir():
                try:
                    link.unlink()
                except OSError as error:
                    if error.errno not in (errno.ENOENT,):
                        raise
        try:
            port.rmdir()
        except OSError as error:
            if error.errno not in (errno.ENOENT, errno.ENOTEMPTY):
                raise
    extra = []
    if database_ids and (NVMET / "subsystems").is_dir():
        extra = [path.name for path in (NVMET / "subsystems").iterdir()
                 if path.name not in before["subsystems"]
                 and any("db-" + database_id + "-" in path.name
                         for database_id in database_ids)]
    for subsystem_name in dict.fromkeys(created + extra):
        if subsystem_name in before["subsystems"]:
            continue
        subsystem = NVMET / "subsystems" / subsystem_name
        namespaces = subsystem / "namespaces"
        if namespaces.is_dir():
            for entry in namespaces.iterdir():
                try:
                    entry.rmdir()
                except OSError as error:
                    if error.errno not in (errno.ENOENT, errno.ENOTEMPTY):
                        raise
        allowed = subsystem / "allowed_hosts"
        if allowed.is_dir():
            for link in allowed.iterdir():
                try:
                    link.unlink()
                except OSError as error:
                    if error.errno not in (errno.ENOENT,):
                        raise
        try:
            subsystem.rmdir()
        except OSError as error:
            if error.errno not in (errno.ENOENT, errno.ENOTEMPTY):
                raise


def copy_tls(prepared, guest, node, remote, launch):
    import yaml
    for tls, tls_root in ((remote.get("tls") or {}, guest), (launch.get("tls") or {}, node)):
        for name in ("ca", "cert", "key"):
            value = tls.get(name)
            if not value:
                continue
            destination = Path(value)
            if destination.parent != tls_root / "tls":
                raise RuntimeError(f"TLS path outside fixture: {destination}")
            source = prepared / destination.relative_to(guest)
            data = source.read_bytes()
            destination.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
            if destination.exists():
                if destination.read_bytes() != data:
                    raise RuntimeError(f"TLS material differs: {destination}")
            else:
                fd = os.open(destination, os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o600)
                with os.fdopen(fd, "wb") as stream:
                    stream.write(data)


def prepare_tier(binary, args, tier, poll_queues, index):
    directory = args.root / f"{tier}-poll{poll_queues}"
    directory.mkdir(mode=0o700)
    guest = directory / "guest"
    prepared = directory / "prepared"
    evidence = directory / "evidence"
    for path in (guest, evidence):
        path.mkdir(mode=0o700)
    state = targets.KERNEL_PORT_STATE
    state.mkdir(mode=0o700, exist_ok=True)
    import nvme_campaign_owner as owner
    owner._trusted_dir(state)
    deadline = time.monotonic() + 120
    control_port, service, commissioning, claim = targets._kernel_live_ports(
        "127.0.0.1", commissioning_address="127.0.0.1", control_address="127.0.0.1",
        state=state, evidence=evidence, deadline=deadline)
    control = f"127.0.0.1:{control_port}"
    geometry = {"io_queues": 1, "queue_size": 32, "poll_queues": poll_queues}
    polled_writes = bool(getattr(args, "polled_writes", False))
    prep = {
        "guest_root": str(guest),
        "addresses": [control],
        "transport": {"kind": "tcp"},
        "owner_wal_geometry": "research",
        "max_batches_per_partition": 16384,
        "max_admitted_batches": 16384,
        "coordinator_cache_bytes": 4 * 1024 * 1024,
        "owner_wal_member_read": "async",
        "polling": "adaptive",
        "live_nvmeof": {
            "transport": "tcp",
            "addresses": ["127.0.0.1"],
            "service": service,
            "port_id": service,
            "max_databases": 1,
            "max_inflight_requests": 32,
            "max_inflight_bytes": 16 * 1024 * 1024,
            "connect_timeout_ms": 30000,
            "io_timeout_ms": 30000,
            "inline_reads": True,
            "polled_writes": polled_writes,
            "queue_geometry": geometry,
        },
    }
    if args.owner_wal_bytes is not None:
        prep["owner_wal_file_bytes"] = args.owner_wal_bytes
    prep_path = directory / "prepare.json"
    dump(prep_path, prep)
    run([binary, "--prepare-external-case", prep_path, "--output", prepared],
        120, directory / "prepare.log")
    remote = json.loads((prepared / "remote.json").read_text())
    import yaml
    launch = yaml.safe_load((prepared / "node-0/launch.yaml").read_text())
    launch["launch_nonce"] = uuid.uuid4().hex
    node = guest / "node-0"
    node.mkdir(mode=0o700, parents=True)
    copy_tls(prepared, guest, node, remote, launch)
    launch_path = node / "launch.yaml"
    launch_path.write_text(yaml.safe_dump(launch, sort_keys=False))
    launch_path.chmod(0o600)
    return {
        "tier": tier, "index": index, "directory": directory, "guest": guest,
        "prepared": prepared, "evidence": evidence, "remote": remote,
        "launch": launch, "launch_path": launch_path, "control": control,
        "service": service, "commissioning": commissioning, "geometry": geometry,
        "polled_writes": polled_writes, "claim": str(claim),
        "configfs_before": configfs_inventory(),
    }


def wait_ready(process, launch, timeout):
    ready = Path(launch["ready_file"])
    deadline = time.monotonic() + timeout
    while not ready.is_file():
        if process.poll() is not None:
            raise RuntimeError(f"owner exited {process.returncode} before readiness")
        if time.monotonic() > deadline:
            raise RuntimeError("owner readiness expired")
        time.sleep(0.05)
    if ready.read_text().strip() != launch["listen"]:
        raise RuntimeError("owner readiness address differs")


def death_signal():
    """Kill the child when this driver dies; no orphan target process."""
    import ctypes
    libc = ctypes.CDLL("libc.so.6", use_errno=True)
    libc.prctl(1, signal.SIGKILL)


def start_owner(binary, launch_path, log_path):
    log = log_path.open("ab")
    try:
        process = subprocess.Popen([str(binary), "--experimental-storage-node", str(launch_path)],
                                   stdin=subprocess.DEVNULL, stdout=log, stderr=subprocess.STDOUT,
                                   start_new_session=True, preexec_fn=death_signal)
    finally:
        log.close()
    return process


def stop_owner(process, launch, timeout=60):
    Path(launch["stop_file"]).write_text("stop\n")
    try:
        process.wait(timeout=timeout)
    except subprocess.TimeoutExpired:
        os.killpg(process.pid, signal.SIGTERM)
        try:
            process.wait(timeout=20)
        except subprocess.TimeoutExpired:
            os.killpg(process.pid, signal.SIGKILL)
            process.wait(timeout=20)
    Path(launch["stop_file"]).unlink(missing_ok=True)
    return process.returncode


def run_tier(binary, args, prepared):
    tier = prepared["tier"]
    evidence = prepared["evidence"]
    remote = prepared["remote"]
    launch = prepared["launch"]
    directory = prepared["directory"]
    services = (prepared["service"], prepared["commissioning"])
    record = {"tier": tier, "queue_geometry": prepared["geometry"],
              "polled_writes": prepared["polled_writes"], "checks": {}, "errors": []}
    trace_collected = False
    trace_parsed = None

    def collect_trace():
        nonlocal trace_collected, trace_parsed
        if not args.trace or trace_collected:
            return
        trace_collected = True
        try:
            collected = subprocess.run(["sh", "-c", probe.trace_collect_shell()],
                                       capture_output=True, text=True, timeout=60)
        except BaseException as error:
            record["errors"].append("trace collect: " + repr(error))
            return
        if collected.returncode != 0:
            record["errors"].append("trace collect: " + collected.stderr[-1024:])
            return
        text = collected.stdout
        (evidence / "trace.txt").write_text(text)
        parsed = probe.parse_trace(text)
        trace_parsed = parsed
        dump(evidence / "stage-intervals.json", parsed)
        poll_qids = set(range(2, 2 + prepared["geometry"]["poll_queues"]))
        record["trace"] = {
            "host_intervals": parsed["host"]["count"],
            "target_intervals": parsed["target"]["count"],
            "errors": len(parsed["errors"]),
            "file": str(evidence / "trace.txt"),
            "poll_qids": sorted(poll_qids),
            "host_by_qid": parsed["host"]["by_qid"],
            "task_context_completions": parsed["host"]["task_context"],
            "polled_data_intervals": 0,
        }

    def scope_trace():
        if trace_parsed is None:
            return
        allowed = {row["controller"] for row in record.get("controller_records", [])}
        poll_qids = set(record["trace"]["poll_qids"])
        data = [row for row in trace_parsed["host"]["intervals"]
                if row["qid"] in poll_qids and row["opcode"] in ("read", "write")
                and row["flags_complete"] == "....."
                and row["controller"] in allowed
                and row["comm_complete"] not in ("<idle>",)
                and not row["comm_complete"].startswith("kworker")]
        record["trace"]["controllers"] = sorted(allowed)
        record["trace"]["polled_data_intervals"] = len(data)
        if args.require_polled_data and not data:
            record["errors"].append(
                "no data read/write completed on a poll queue for this cell's controller")
    owner = None
    client = None
    supervisor = None
    try:
        owner = start_owner(binary, prepared["launch_path"], directory / "owner.log")
        wait_ready(owner, launch, 60)
        receipt = cloud_campaign.read_owner_receipt(launch)
        record["controllers_before_client"] = controller_inventory()
        record["durability_receipt"] = receipt
        if args.trace:
            armed = subprocess.run(
                ["sh", "-c", probe.trace_arm_shell(args.trace_buffer_kb)],
                capture_output=True, text=True, timeout=30)
            if armed.returncode != 0:
                record["errors"].append("trace arm: " + armed.stderr[-1024:])
        supervisor = ci.ControllerLossSupervisor(evidence, time.monotonic() + args.seconds)
        supervisor.start()
        input_path = directory / "qualification-input.json"
        dump(input_path, {
            "remote_config": remote,
            "coordinator_path": str(directory / "database"),
            "namespace": list(uuid.uuid4().bytes),
            "expected_route": "tcp",
            "value_bytes": 1024,
            "controller_loss": not args.no_controller_loss,
        })
        with (directory / "qualification.log").open("wb") as log:
            client = subprocess.Popen(
                [str(binary), "--experimental-live-nvmeof-qualification", str(input_path),
                 "--output", str(evidence / "native")],
                stdin=subprocess.DEVNULL, stdout=log, stderr=subprocess.STDOUT,
                start_new_session=True, preexec_fn=death_signal)
            code = client.wait(timeout=args.seconds)
        if code:
            raise RuntimeError(f"qualification client exited {code}")
        if args.trace:
            collect_trace()
        supervisor.stop()
        supervisor.join(timeout=20)
        if supervisor.error is not None:
            raise RuntimeError(f"controller-loss supervision failed: {supervisor.error!r}")
        proof = json.loads((evidence / "native/qualification.json").read_text())
        checks = proof.get("checks") or {}
        if (proof.get("kind") != "live_nvmeof_qualification"
                or proof.get("schema_version") != 2
                or proof.get("expected_route") != "tcp"
                or "durability_tier" in proof):
            raise RuntimeError("qualification proof identity differs")
        required = ("scalar_write_delete", "mixed_batch", "ordered_batch_missing_exists",
                    "checkpoint_iteration", "cache_miss_hit", "flush_reopen",
                    "abrupt_tail_recovery", "fence_write_protect", "target_reuse",
                    "abrupt_controller_adoption")
        record["checks"] = {name: checks.get(name) is True for name in required}
        record["controller_loss"] = checks.get("w1_controller_loss") is True
        if not all(record["checks"].values()):
            raise RuntimeError("qualification proof incomplete: " + repr(record["checks"]))
        if not args.no_controller_loss:
            if not record["controller_loss"]:
                raise RuntimeError("controller-loss proof missing")
            roles = {row.get("role") for row in supervisor.records}
            if not {"write", "read"} <= roles:
                raise RuntimeError("controller-loss injection missed a role: " + repr(roles))
        reuse, lifecycles = targets._admit_kernel_reuse(
            proof, remote, "127.0.0.1", prepared["service"], "tcp", launch["listen"])
        targets._admit_kernel_geometry(record, lifecycles, prepared["geometry"],
                                       remote["live_nvme"]["io_timeout_ms"])
        record["target_reuse"] = {key: reuse[key] for key in ("dropped_database", "database")}
        record["controller_records"] = [row["controller"] for row in record["controller_records"]]
        scope_trace()
    except BaseException as error:
        record["errors"].append(repr(error))
    finally:
        if client is not None and client.poll() is None:
            os.killpg(client.pid, signal.SIGTERM)
            try:
                client.wait(timeout=10)
            except subprocess.TimeoutExpired:
                os.killpg(client.pid, signal.SIGKILL)
                client.wait(timeout=10)
        if supervisor is not None and supervisor.is_alive():
            supervisor.stop()
            supervisor.join(timeout=10)
        if args.trace:
            collect_trace()
        if owner is not None and owner.poll() is None:
            try:
                record["owner_stop"] = stop_owner(owner, launch)
            except BaseException as error:
                record["errors"].append("owner stop: " + repr(error))
                if owner.poll() is None:
                    os.killpg(owner.pid, signal.SIGKILL)
                    owner.wait(timeout=20)
        try:
            record["deleted_controllers"] = delete_controllers(
                services, time.monotonic() + 30)
        except BaseException as error:
            record["errors"].append("controller cleanup: " + repr(error))
        storage = prepared["guest"] / "node-0" / "storage"
        database_ids = [path.name[3:] for path in storage.iterdir()
                        if path.is_dir() and path.name.startswith("db-")
                        and len(path.name) == 35] if storage.is_dir() else []
        for port in (prepared["service"], prepared["commissioning"]):
            try:
                force_configfs_cleanup(port, prepared["configfs_before"], database_ids)
            except BaseException as error:
                record["errors"].append("configfs cleanup: " + repr(error))
        record["configfs_restored"] = not any(
            (NVMET / "ports" / str(port)).is_dir()
            for port in (prepared["service"], prepared["commissioning"]))
        record["controllers_remaining"] = [
            row["controller"] for row in owned_controllers(services)]
        if record["controllers_remaining"]:
            record["errors"].append("initiator controllers remain")
        if record["configfs_restored"] and not record["controllers_remaining"]:
            Path(prepared["claim"]).unlink(missing_ok=True)
        record["controllers_after_client"] = controller_inventory()
        record["passed"] = not record["errors"]
    return record


def main(argv=None):
    parser = argparse.ArgumentParser()
    parser.add_argument("--binary", required=True, type=Path)
    parser.add_argument("--root", required=True, type=Path)
    parser.add_argument("--poll-queues", default="1,2,4")
    parser.add_argument("--tiers", default="native")
    parser.add_argument("--seconds", type=int, default=180)
    parser.add_argument("--owner-wal-bytes", type=int, default=None,
                        help="owner WAL member bytes; default uses the engine's admitted size")
    parser.add_argument("--polled-writes", action="store_true")
    parser.add_argument("--no-controller-loss", action="store_true")
    parser.add_argument("--keep", action="store_true")
    parser.add_argument("--trace", action="store_true")
    parser.add_argument("--trace-buffer-kb", type=int, default=16384)

    parser.add_argument("--require-polled-data", action="store_true")
    args = parser.parse_args(argv)
    if os.geteuid() != 0:
        raise SystemExit("nvmeof_poll_proof requires root (configfs and /dev/nvme-fabrics)")
    args.binary = args.binary.resolve(strict=True)
    args.root = args.root.resolve()
    args.root.mkdir(mode=0o700, parents=True)
    polls = [int(value) for value in args.poll_queues.split(",")]
    tiers = [value for value in args.tiers.split(",") if value]
    if tiers != ["native"]:
        raise SystemExit("the main line has only the native durability contract")
    results = []
    for poll in polls:
        for tier in tiers:
            prepared = prepare_tier(args.binary, args, tier, poll, len(results))
            results.append(run_tier(args.binary, args, prepared))
            dump(args.root / "summary.json", {"complete": all(row["passed"] for row in results),
                                              "results": results})
    complete = all(row["passed"] for row in results)
    dump(args.root / "summary.json", {"complete": complete, "results": results})
    if not args.keep:
        for poll in polls:
            for tier in tiers:
                shutil.rmtree(args.root / f"{tier}-poll{poll}", ignore_errors=True)
    print(json.dumps({"complete": complete,
                      "cells": [{"tier": row["tier"],
                                 "poll_queues": row["queue_geometry"]["poll_queues"],
                                 "passed": row["passed"],
                                 "errors": row["errors"]} for row in results]}, sort_keys=True))
    return 0 if complete else 1


if __name__ == "__main__":
    sys.exit(main())
