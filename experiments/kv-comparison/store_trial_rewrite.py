"""Valkey's append-only file rewritten as the server does it by default, at the
end of its maximum case. The matrix sets `auto-aof-rewrite-percentage 0`: its
log only grows, which favours Valkey's writes and makes a restart replay every
write ever made. Here the default (100) is set, each process rewrites its log
once, one after the other, and the long overwrite runs with rewrites starting
on their own, with each process's memory and log size read once a second. The
recovery test follows on these logs.

A server that does not survive (no memory for the fork or for the pages copied
during a rewrite, a full disk) is a result: it is recorded, nothing is raised.
"""
from __future__ import annotations

import json
import shutil
import threading
import time
from pathlib import Path

import industry_service
import store_trial
import valkey_group

# Valkey's own values of the two settings the matrix changes or leaves.
PERCENTAGE, MIN_SIZE = "100", "64mb"
CELL = "write-c64-default-rewrite"
REWRITE_LIMIT_SECONDS = 600
# A server whose disk is busy answers late: only one silent this long is down.
ANSWER_SECONDS = 120
# The six rewrites, the reopened session, the overwrite, and as long again for
# rewrites between the write cells of the loads.
EXTRA_SECONDS = 2 * 6 * 300 + 900 + store_trial.LONG_OVERWRITE_SECONDS
# A log grows at most at the application machine's link, split over the three
# servers (100 Gbit/s).
SERVER_BYTES_PER_SECOND = 100e9 / 8 / 3
# The log's share of the disk a write cell may at most reach before it starts,
# the new file of a rewrite included, and the share at which a cell is stopped.
ROOM_SHARE, FULL_SHARE = 0.85, 0.90
DISK_CHECK_SECONDS = 30
# Per key in the log beside the value: the command, the key and the lengths.
LOG_KEY_BYTES = 70
FIELDS = ("used_memory", "used_memory_rss", "aof_current_size", "aof_base_size",
          "aof_rewrite_in_progress", "aof_last_bgrewrite_status", "aof_last_write_status",
          "current_cow_peak", "aof_last_cow_size", "latest_fork_usec", "total_forks", "loading")


def admin_endpoints(options, backend):
    """The TCP endpoints of the client's nodes: the same processes serve both."""
    shift = valkey_group.RDMA_PORT - valkey_group.PORT if backend == "valkey_rdma" else 0
    found = []
    for node in options["nodes"]:
        host, port = node.rsplit(":", 1)
        found.append(f"{host}:{int(port) - shift}")
    return found


def disk(request):
    """Host action: the room below this store's data, and whether the kernel
    lets a large process fork."""
    import store_trial_host as host
    usage = shutil.disk_usage(host.checked(request))
    return {"total_bytes": usage.total, "used_bytes": usage.used, "free_bytes": usage.free,
            "overcommit_memory": Path("/proc/sys/vm/overcommit_memory").read_text().strip()}


def disks(hosts):
    return [hosts.call(index, "disk") for index in range(len(hosts.servers))]


def admit(job, hosts, options, api_module, receipt):
    """Before the fill: the read-only calls of the step's path, to every process
    and host. Where one fails, the case runs without the step and says so."""
    try:
        for endpoint in admin_endpoints(options, job["backend"]):
            state(endpoint)
            industry_service.request(endpoint, "CONFIG", "GET", "auto-aof-rewrite-percentage")
        disks(hosts)
    except api_module.SafetyError:
        raise
    except Exception as error:  # noqa: BLE001 - the loads do not need this path
        receipt["default_rewrite"] = {"skipped": f"{type(error).__name__}: {error}"[:1000]}
        job["default_rewrite"] = None
        print(f"store-trial {job['case_id']}: the default rewrite is skipped: "
              f"{receipt['default_rewrite']['skipped']}", flush=True)


def make_room(hosts, job, endpoints, seconds, tick, record, share=ROOM_SHARE):
    """Before a write cell of `seconds`, with the automatic rewrite off: rewrite
    each log, one after the other and outside any measured time, where a cell at
    the link's full rate could end above `ROOM_SHARE` of a server's disk, the
    rewrite's own new file included. Returns whether the cell then fits below
    `FULL_SHARE`; a cell that does not is not run. The room is checked also
    where `admit` found no way to rewrite (`job["default_rewrite"]` is None)."""
    growth = seconds * SERVER_BYTES_PER_SECOND
    base = job["keys"] * (job["value_size"] + LOG_KEY_BYTES) / len(hosts.servers)

    def fits(rows, share, new_file=base):
        return all(row["used_bytes"] + growth + new_file <= share * row["total_bytes"]
                   for row in rows)

    found = {"seconds": seconds}
    try:
        found["disks"] = disks(hosts)
        if fits(found["disks"], share):
            return True
        record.setdefault("room_rewrites", []).append(found)
        if job["default_rewrite"] is None:
            found["fits"] = fits(found["disks"], FULL_SHARE, 0)
        else:
            started = time.monotonic()
            found["rewrites"] = [rewrite(endpoint, tick) for endpoint in endpoints]
            found["rewrite_seconds"] = round(time.monotonic() - started, 1)
            found["disks_after"] = disks(hosts)
            found["fits"] = fits(found["disks_after"], FULL_SHARE)
    except Exception as error:  # noqa: BLE001 - room that is not proven is not there
        found["error"], found["fits"] = f"{type(error).__name__}: {error}"[:500], False
        if found not in record.setdefault("room_rewrites", []):
            record["room_rewrites"].append(found)
    print(f"store-trial {job['case_id']}: rewrite for room: " + json.dumps(found), flush=True)
    return found["fits"]


class DiskGuard:
    """Raises from a session's tick once a server's disk is `FULL_SHARE` full:
    the cell ends with the client, the servers keep running."""

    def __init__(self, hosts):
        self.hosts, self.checked, self.peak = hosts, 0.0, 0.0

    def __call__(self):
        if time.monotonic() - self.checked < DISK_CHECK_SECONDS:
            return
        self.checked = time.monotonic()
        share = max(row["used_bytes"] / row["total_bytes"] for row in disks(self.hosts))
        self.peak = max(self.peak, share)
        if share >= FULL_SHARE:
            raise RuntimeError(f"disk {share:.0%} full: the write cell is stopped")


def ask(endpoint, *command):
    """`industry_service.request`, sent again while no answer comes in its
    5 s, for `ANSWER_SECONDS`."""
    deadline = time.monotonic() + ANSWER_SECONDS
    while True:
        try:
            return industry_service.request(endpoint, *command)
        except OSError:
            if time.monotonic() >= deadline:
                raise
            time.sleep(1)


def state(endpoint):
    found = industry_service.info(industry_service.request(endpoint, "INFO"))
    return {name: found[name] for name in FIELDS if name in found}


class Sampler:
    """Each process's `FIELDS` once a second, one JSON line per process."""

    def __init__(self, endpoints, path):
        self.endpoints, self.path = endpoints, path
        self.stopped = threading.Event()
        self.thread = threading.Thread(target=self._run, daemon=True)
        self.peaks = {endpoint: {} for endpoint in endpoints}
        self.errors = 0

    def _run(self):
        with self.path.open("w") as out:
            while not self.stopped.is_set():
                started = time.monotonic()
                for endpoint in self.endpoints:
                    row = {"t": round(time.time(), 2), "endpoint": endpoint}
                    try:
                        row.update(state(endpoint))
                    except (OSError, RuntimeError) as error:
                        self.errors += 1
                        row["error"] = str(error)[:200]
                    peaks = self.peaks[endpoint]
                    for name in ("used_memory", "used_memory_rss", "aof_current_size",
                                 "current_cow_peak", "latest_fork_usec", "total_forks"):
                        if name in row:
                            peaks[name] = max(peaks.get(name, 0), int(row[name]))
                    out.write(json.dumps(row) + "\n")
                out.flush()
                self.stopped.wait(max(0.0, 1.0 - (time.monotonic() - started)))

    def __enter__(self):
        self.thread.start()
        return self

    def __exit__(self, *_):
        self.stopped.set()
        self.thread.join(timeout=60)


def rewrite(endpoint, tick):
    """One `BGREWRITEAOF`, waited for. Returns its seconds and status."""
    def settled():
        deadline = time.monotonic() + REWRITE_LIMIT_SECONDS
        while True:
            tick()
            found = industry_service.info(ask(endpoint, "INFO", "persistence"))
            if (found["aof_rewrite_in_progress"] == "0"
                    and found.get("aof_rewrite_scheduled", "0") == "0"):
                return found
            if time.monotonic() >= deadline:
                raise RuntimeError(f"{endpoint}: the rewrite did not end in "
                                   f"{REWRITE_LIMIT_SECONDS} s")
            time.sleep(1)

    settled()
    started = time.monotonic()
    try:
        ask(endpoint, "BGREWRITEAOF")
    except RuntimeError as error:
        # Sent again after a late answer: the first one started it.
        if "already in progress" not in str(error):
            raise
    found = settled()
    return {"endpoint": endpoint, "seconds": round(time.monotonic() - started, 1),
            "status": found["aof_last_bgrewrite_status"],
            "aof_current_size": int(found["aof_current_size"])}


def alive(endpoints):
    down = []
    for endpoint in endpoints:
        try:
            ask(endpoint, "PING")
        except (OSError, RuntimeError) as error:
            down.append(f"{endpoint}: {error}"[:200])
    return down


def run(controller, job, hosts, options, directory, api_module, receipt, overwrite):
    """`overwrite(cells, check)` reopens the database and runs them, calling
    `check()` while they run. Returns whether every server still answers, so
    that the recovery test can follow."""
    chosen = job["default_rewrite"] if isinstance(job["default_rewrite"], dict) else {}
    if chosen and "test_limits" not in job:
        raise ValueError("only a rehearsal changes the default rewrite")
    seconds = chosen.get("seconds", store_trial.LONG_OVERWRITE_SECONDS)
    report = {"auto-aof-rewrite-percentage": PERCENTAGE, "auto-aof-rewrite-min-size": MIN_SIZE,
              "rewrites": []}
    receipt["default_rewrite"] = report
    endpoints = admin_endpoints(options, job["backend"])

    def export(part, record):
        try:
            controller.export_cell(job["case_id"], "rewrite", part, record)
        except Exception as error:  # noqa: BLE001 - the receipt holds it too
            report.setdefault("export_errors", []).append(repr(error)[:300])

    def room(name):
        try:
            report[name] = [hosts.call(index, "disk") for index in range(len(hosts.servers))]
        except RuntimeError as error:
            report[name] = str(error)[:300]

    sampler = Sampler(endpoints, directory / "rewrite-samples.jsonl")
    try:
        room("disk_before")
        with sampler:
            # Still off: with the default set, a log that was never rewritten
            # would start its own rewrite before the one asked for.
            for endpoint in endpoints:
                report["rewrites"].append(rewrite(endpoint, controller.guard))
                print(f"store-trial {job['case_id']}: rewrite {report['rewrites'][-1]}", flush=True)
            room("disk_rewritten")
            for endpoint in endpoints:
                ask(endpoint, "CONFIG", "SET", "auto-aof-rewrite-min-size", MIN_SIZE)
                ask(endpoint, "CONFIG", "SET", "auto-aof-rewrite-percentage", PERCENTAGE)
            cell = dict(store_trial._cell("write", 64, seconds), name=CELL)
            if "room_share" in chosen:
                # A rehearsal's log is far from any limit: the rewrite between
                # cells is made to run.
                make_room(hosts, job, endpoints, seconds, controller.guard, report,
                          chosen["room_share"])
            guard = DiskGuard(hosts)
            try:
                report["cells"] = overwrite([cell], guard)
            finally:
                report["disk_peak_share"] = round(guard.peak, 3)
    except (api_module.SafetyError, api_module.InfrastructureError):
        raise
    except Exception as error:  # noqa: BLE001 - a result of the store, kept with the case
        report["error"] = f"{type(error).__name__}: {error}"[:4000]
        print(f"store-trial {job['case_id']}: default rewrite failed: {report['error']}",
              flush=True)
    room("disk_after")
    report["peaks"], report["sample_errors"] = sampler.peaks, sampler.errors
    report["servers_down"] = alive(endpoints)
    if report["servers_down"] or "error" in report:
        for index in range(len(hosts.servers)):
            try:
                hosts.call(index, "diagnose", timeout=300)
            except Exception as error:  # noqa: BLE001 - evidence only
                report.setdefault("diagnose_errors", []).append(str(error)[:300])
    export(0, {"default_rewrite": report})
    samples = directory / "rewrite-samples.jsonl"
    print(f"store-trial {job['case_id']}: default rewrite summary: " + json.dumps({
        "error": report.get("error"), "servers_down": report["servers_down"],
        "cells": [{"name": cell["name"], "succeeded": cell["succeeded"],
                   "seconds": round(cell["exposure_ns"] / 1e9, 1),
                   "errors": cell["errors_or_wrong_values"]}
                  for cell in report.get("cells", ())],
        "samples": len(samples.read_text().splitlines()) if samples.is_file() else 0,
        "sample_errors": sampler.errors, "peaks": sampler.peaks,
        "disk_peak_share": report.get("disk_peak_share"),
        "disk": [report.get(name) for name in ("disk_before", "disk_after")],
        "room_rewrites": report.get("room_rewrites"),
        "export_errors": report.get("export_errors")}), flush=True)
    return not report["servers_down"]
