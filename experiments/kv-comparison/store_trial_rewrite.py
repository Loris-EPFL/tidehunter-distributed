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
# The six rewrites, the reopened session and the overwrite.
EXTRA_SECONDS = 6 * 300 + 900 + store_trial.LONG_OVERWRITE_SECONDS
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
            found = industry_service.info(industry_service.request(endpoint, "INFO", "persistence"))
            if (found["aof_rewrite_in_progress"] == "0"
                    and found.get("aof_rewrite_scheduled", "0") == "0"):
                return found
            if time.monotonic() >= deadline:
                raise RuntimeError(f"{endpoint}: the rewrite did not end in "
                                   f"{REWRITE_LIMIT_SECONDS} s")
            time.sleep(1)

    settled()
    started = time.monotonic()
    industry_service.request(endpoint, "BGREWRITEAOF")
    found = settled()
    return {"endpoint": endpoint, "seconds": round(time.monotonic() - started, 1),
            "status": found["aof_last_bgrewrite_status"],
            "aof_current_size": int(found["aof_current_size"])}


def alive(endpoints):
    down = []
    for endpoint in endpoints:
        try:
            industry_service.request(endpoint, "PING")
        except (OSError, RuntimeError) as error:
            down.append(f"{endpoint}: {error}"[:200])
    return down


def run(controller, job, hosts, options, directory, api_module, receipt, overwrite):
    """`overwrite(cells)` reopens the database and runs them. Returns whether
    every server still answers, so that the recovery test can follow."""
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

    # A server that dies here must not take the earlier results with it.
    export(0, {"max_throughput": receipt.get("max_throughput"), "cells": receipt.get("cells")})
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
                industry_service.request(endpoint, "CONFIG", "SET",
                                         "auto-aof-rewrite-min-size", MIN_SIZE)
                industry_service.request(endpoint, "CONFIG", "SET",
                                         "auto-aof-rewrite-percentage", PERCENTAGE)
            cell = dict(store_trial._cell("write", 64, seconds), name=CELL)
            report["cells"] = overwrite([cell])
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
    export(1, {"default_rewrite": report})
    lines = (directory / "rewrite-samples.jsonl")
    print(f"store-trial {job['case_id']}: default rewrite summary: " + json.dumps({
        "error": report.get("error"), "servers_down": report["servers_down"],
        "cells": [{"name": cell["name"], "succeeded": cell["succeeded"],
                   "seconds": round(cell["exposure_ns"] / 1e9, 1),
                   "errors": cell["errors_or_wrong_values"]}
                  for cell in report.get("cells", ())],
        "samples": sum(1 for _ in lines.open()) if lines.is_file() else 0,
        "sample_errors": sampler.errors, "peaks": sampler.peaks,
        "disk": [report.get(name) for name in ("disk_before", "disk_after")],
        "export_errors": report.get("export_errors")}), flush=True)
    return not report["servers_down"]
