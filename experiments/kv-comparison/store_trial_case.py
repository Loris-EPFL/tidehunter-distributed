"""One store of the comparison as one campaign case: start it, prove its
settings, fill it once, run its cells with `kv-research`, check them, remove it.

The controller runs on the application host. Before the first measured row the
server settings are compared with the plan and, during the fill, the fill rate
and the traffic on the data network are judged; after each cell its errors, rate
and client CPU are. A difference stops the case. A cell whose callers were not
mostly inside calls is only marked as limited by the client.
"""
import copy
import hashlib
import json
import math
import os
import re
import resource
import shutil
import subprocess
import time
from pathlib import Path

import aerospike_store
import fabric_counters
import industry_service
import store_trial
import two_clients
import valkey_group

SERVER_HOSTS = store_trial.STORAGE_HOSTS
# The largest value size whose overwrites need the client limit raised.
SMALL_WRITE_VALUE_SIZE = 1024
# Normal memory the client's machine keeps beyond the client's limit, so that a
# client at its limit is killed there instead of the machine running out and
# hanging (`mtidehunter-1k-0520`). The client's limit itself is unchanged.
CLIENT_HEADROOM_MIB = 8 * 1024
# The most the client may take in a case that reopens per batched-write cell.
REOPENED_CLIENT_LIMIT_MIB = 100_000_000_000 // 2**20
CALL_CEILING = 10_000_000_000  # above what a 30 minute cell offers


def _job_validate(job):
    if job.get("store") not in store_trial.STORES:
        raise ValueError("unknown store in the store-comparison case")
    if not job.get("cells") or type(job.get("keys")) is not int or job["keys"] < 1:
        raise ValueError("a store-comparison case needs cells and a key count")
    plan = store_trial.STORES[job["store"]]
    expected = backend_of(job["store"])
    # Valkey also runs over TCP, the network of the other stores.
    allowed = (expected, "valkey_tcp") if plan["kind"] == "valkey" else (expected,)
    if "test_limits" in job and plan["kind"] == "tidehunter":
        # One machine has only the TCP route to NVMe targets.
        allowed += ("tidehunter_nvme_tcp",)
    if job.get("backend") not in allowed:
        raise ValueError(f"{job['store']} runs on backend {expected}")


def backend_of(store):
    """The campaign backend of a store's case."""
    plan = store_trial.STORES[store]
    if plan["kind"] == "tidehunter":
        return "tidehunter_nvme_" + plan.get("transport", "rdma")
    return {"single": "native", "valkey": "valkey_rdma"}.get(plan["kind"], plan["kind"])


def make_job(selection, case_id, store, value_size, keys, cells):
    """The case of one store: one data set, filled once, and its cells."""
    plan = store_trial.STORES[store]
    floor = store_trial.fill_floor(store, value_size)
    job = {**store_trial.memory_plan(store, value_size),
           "settings_override": store_trial.scaled_settings(store, value_size),
           "case_id": case_id, "case_kind": "store_trial", "store": store, "selection": selection,
           "value_size": value_size, "keys": keys, "repeat": 0,
           "owner_count": store_trial.STORAGE_HOSTS, "cells": cells,
           **({"preload_batch": store_trial.GROUP_KEYS}
              if value_size == store_trial.GROUPED_VALUE_SIZE else {}),
           "fill_floor_keys_per_second": floor,
           "atomic_batches": plan["atomic_batches"], "reply_after": plan["reply_after"],
           "case_limit_seconds": store_trial.case_seconds(keys, floor, cells)}
    if plan["kind"] in ("tidehunter", "single"):
        job["coordinator_memory_mib"] += keys * store_trial.ORACLE_BYTES_PER_KEY // 1024**2 + 1
        # Small values are so many keys that the index's unflushed versions of
        # the overwrite cells outgrow the client's limit; its reads keep it.
        if value_size <= SMALL_WRITE_VALUE_SIZE:
            job["write_memory"] = True
    if plan["kind"] != "tidehunter":
        # The labels the campaign observer requires of every case.
        return {**job, "backend": backend_of(store), "profile": "store-comparison",
                "cohort": "primary_rf1"}
    import store_comparison_rerun
    template = copy.deepcopy(next(
        found for found in store_comparison_rerun.make_new_jobs(1)
        if found["backend"] == "tidehunter_nvme_rdma" and found["value_size"] == 1024
        and found["profile"] == "write-concurrent"))
    template.pop("repeat_estimate_seconds", None)
    # The template's 1 KiB row had 16 client shards: above 16 callers its calls
    # went through worker threads, which no other store's did.
    template.pop("client_shards", None)
    template.update({**job, **plan["job"]}, backend=backend_of(store),
                    concurrency=store_trial.FILL_CALLERS,
                    # Sizes the owners' batch history for the overwrite cells.
                    warmup_operations=0, measurement_operations=200_000_000,
                    batch_limits=store_trial.batch_limits(value_size, cells))
    return template


# Between the fill and the first measured row: the first session ends, a server
# store is given time to finish compacting, and a second session reopens, reads
# every key back once and runs the cells. TideHunter's reads then come from
# sealed files over the archive queues.
SETTLE_CELL = {"name": "after-fill-not-measured", "concurrency": 1, "seconds": 1,
               "mix": {"read": 100, "put": 0, "delete": 0, "missing_read": 0,
                       "get_many": 0, "put_batch": 0}}


def reopened(job):
    """The job with its cells behind a reopen. Their failure fails the case."""
    floor = job["fill_floor_keys_per_second"]
    cells = job["cells"]
    queues = store_trial.DEFAULT_ARCHIVE_IO_QUEUES
    limit = (store_trial.case_seconds(job["keys"], floor, cells)
             # One read-back, and one more after each cell that timed out.
             + (1 + MAX_TIMED_OUT_CELLS) * (job["keys"] // floor)
             + 2 * store_trial.limits()["settle_seconds"])
    return {**job, "cells": [SETTLE_CELL], "case_limit_seconds": limit, "contained": False,
            "rereads": [{"archive_io_queues": None, "queues": queues, "cells": cells}]}


def trial_jobs(selection):
    """The first trial: every store with 4 KiB values, one repeat."""
    keys = store_trial.keys_for(4096)
    jobs = []
    for index, store in enumerate(store_trial.TRIAL_STORES):
        cells = store_trial.trial_cells()
        job = make_job(selection, f"T{index:02d}-{store}", store, 4096, keys, cells)
        job["case_limit_seconds"] = store_trial.STORES[store].get("case_seconds",
                                                                  store_trial.STORE_CASE_SECONDS)
        if store == "tidehunter":
            # The default is left unset, so the run shows what the engine takes.
            job["rereads"] = [
                {"archive_io_queues": None if queues == store_trial.DEFAULT_ARCHIVE_IO_QUEUES
                 else queues, "queues": queues, "cells": store_trial.queue_read_cells(queues)}
                for queues in store_trial.COMPARED_ARCHIVE_IO_QUEUES]
        jobs.append(job)
    # A failure of the first store ends the fleet: nothing else would be proven.
    jobs[0]["check_case"] = True
    # The servers whose images the hosts must hold.
    jobs[0]["image_stores"] = list(store_trial.TRIAL_STORES)
    return jobs


def job_limits(job):
    """The server limits and stop rules of one job."""
    return store_trial.limits(job.get("test_limits"), job["fill_floor_keys_per_second"],
                              job["server_memory_mib"])


def fill_deadline_seconds(job):
    """A fill slower than the floor, or cells that do not end, hit this bound;
    the job's case limit bounds it too."""
    cells = sum(cell["seconds"] + 30 for cell in job["cells"])
    floor = job_limits(job)["fill_keys_per_second"]
    return min(job["keys"] // max(1, floor) + cells + 600, job["case_limit_seconds"])


def relocation_start_file(job):
    """The client asks for relocation passes while this file exists. Client and
    case run on one machine."""
    return f"/tmp/th-relocation-start-{job['selection']}-{job['case_id']}"


def client_config(job, options, revision, deadline_seconds, cells=None):
    """The `kv-research` run: one fill with 64 callers, then the timed cells.

    With `cells` it reopens the filled database instead: every key is read back
    once, then those cells run.
    """
    kind = store_trial.STORES[job["store"]]["kind"]
    client = {"tidehunter": "tidehunter", "single": "native"}.get(kind, job["backend"])
    if job.get("relocation"):
        # No marker keyspace: its filter would make every pass read every
        # record instead of copying the live ones below the target.
        options = {**options,
                   "relocation": {"interval_seconds": job["relocation"]["interval_seconds"],
                                  "start_file": relocation_start_file(job)}}
    reopen = cells is not None
    cells = cells if reopen else job["cells"]
    if engine := store_trial.STORES[job["store"]].get("engine"):
        options = {**options, "engine": {**engine, **job.get("engine_override", {})}}
    mix = {"read": 100, "put": 0, "delete": 0, "missing_read": 0, "get_many": 0, "put_batch": 0}
    # Each caller issues its own calls on a thread of its own, the same for
    # every store: handing them over from one dispatcher costs more than a call.
    # A caller hands its calls straight to the engine only while each client
    # shard has one caller; above that the client passes them to worker threads.
    # A job or a reread may set `client_shards` to the caller count of its cells;
    # a cell with fewer callers takes only as many shards as callers.
    shards = job.get("client_shards") or store_trial.FILL_CALLERS
    execution = {"mode": "closed_loop", "concurrency": max(store_trial.FILL_CALLERS, shards),
                 # The client refuses a cell with more callers than this.
                 "queue_capacity": max([128] + [cell["concurrency"] for cell in cells]),
                 "request_timeout_ms": store_trial.CALL_TIMEOUT_MS, "offered_ops_per_second": None,
                 "client_shards": shards, "caller_dispatch": True}
    return {
        "schema_version": 1, "case_id": job["case_id"], "source_revision": revision,
        "backend": {"kind": client, "options": options},
        "seed": 1775, "namespace": "store-trial",
        "key_namespace_hex": job["key_namespace_hex"],
        "dataset": {"keys": job["keys"], "value_size": job["value_size"], "entropy": 1.0},
        "workload": {"kind": "synthetic", "distribution": "uniform", "mix": mix, "batch_size": 16},
        "execution": execution,
        "phases": {"preload": not reopen,
                   "verify_existing_dataset": reopen and not job.get("unverified"),
                   **({"reopen_unverified": True} if reopen and job.get("unverified") else {}),
                   **({"preload_batch": job["preload_batch"]}
                      if "preload_batch" in job and not reopen else {}),
                   "warmup_operations": 0, "aging_operations": 0,
                   "measurement_operations": CALL_CEILING, "cells": cells},
        "limits": {"max_keys": job["keys"], "max_bytes": job["keys"] * job["value_size"] + 1,
                   "max_operations": job["keys"] + CALL_CEILING * len(cells),
                   "deadline_seconds": deadline_seconds, "shutdown_grace_seconds": 60},
        "raw_samples": False,
    }


def requeued_options(options, directory, archive_io_queues):
    """The options of the same database for a reopen, with another archive queue
    count per owner unless `None`."""
    changed = copy.deepcopy(options)
    if archive_io_queues is not None:
        changed["external_remote_config"]["live_nvme"]["archive_io_queues"] = archive_io_queues
    if "external_remote_config" in changed:
        changed["evidence"] = str(directory / "read-evidence")
    return changed


def set_server_config(endpoints, wanted):
    """`CONFIG SET` on every server, read back from each."""
    seen = {}
    for name, value in wanted.items():
        for endpoint in endpoints:
            industry_service.request(endpoint, "CONFIG", "SET", name, value)
            found = industry_service.request(endpoint, "CONFIG", "GET", name)
            if found[-1] != str(value):
                raise RuntimeError(f"{endpoint}: CONFIG {name} is {found[-1]!r}, not {value}")
        seen[name] = value
    return seen


def geometric_mean(rates):
    logs = [math.log(max(rate, 1.0)) for rate in rates]
    return math.exp(sum(logs) / len(logs))


def overridden(options, overrides):
    """`options` with the remote configuration fields of a session, merged one
    level deep."""
    remote = dict(options["external_remote_config"])
    for key, value in overrides.items():
        remote[key] = {**remote.get(key, {}), **value} if isinstance(value, dict) else value
    return {**options, "external_remote_config": remote}


def fill_head_keys(job):
    """The first keys of the fill that lie in the oldest WAL file of each of the
    three owners with room to spare: what half of one file per owner holds."""
    file_bytes = job.get("owner_wal_file_bytes", 10737377280)
    keys = min(job["keys"], file_bytes * SERVER_HOSTS // 2 // (job["value_size"] + 64))
    return keys // store_trial.GROUP_KEYS * store_trial.GROUP_KEYS


def oldest_files(files):
    """The oldest WAL file of every log directory among `files`."""
    first = {}
    for name in sorted(files):
        first.setdefault(os.path.dirname(name), name)
    return list(first.values())


def picked_window(path):
    """The write window an earlier case of the fleet picked, from `path`. A case
    that runs on it does not start without one: its writes would not be rows of
    the final settings."""
    choice = json.loads(path.read_text()) if path.is_file() else {"error": "no window was picked"}
    if "error" in choice:
        raise RuntimeError(f"no write window to run with: {choice['error']}")
    return choice


def final_options(options, settings):
    """`options` with the write window and archive queues of a `max-*` case's
    final settings, for the parts that take no session."""
    overrides = copy.deepcopy(settings.get("remote_overrides", {}))
    if queues := settings.get("archive_io_queues"):
        overrides.setdefault("live_nvme", {})["archive_io_queues"] = queues
    return overridden(options, overrides) if overrides else options


def writes(cell):
    return bool(cell["mix"]["put"] or cell["mix"]["put_batch"])


def reread(controller, job, again, options, floors, directory, environment, each_tick,
           before_writes=lambda result: None):
    """Reopen the database as `again` (an entry of `job["rereads"]`) says and
    run its cells. `each_tick(result)` runs while the client does.

    Returns their results. A wrong value or a failed call stops the case; a
    queue count or a write window other than the wanted one marks the results
    with `arm_check_failed`: the data and the errors of those cells are clean.
    """
    queues, cells = again["queues"], again["cells"]
    directory.mkdir()
    # The first client's controllers must be gone, or their queue counts would
    # be taken for the reopened one's.
    gone_by = time.monotonic() + 60
    remote = job["backend"].startswith("tidehunter") and controller.local_mode is None
    while remote and sum(queue_geometry_problems(job)[0].values()):
        if time.monotonic() >= gone_by:
            raise RuntimeError("the earlier client's NVMe controllers did not disconnect")
        time.sleep(1)
    deadline_seconds = fill_deadline_seconds({**job, "cells": cells})
    session_options = {**requeued_options(options, directory, again["archive_io_queues"]),
                       **again.get("options", {})}
    if overrides := again.get("remote_overrides"):
        session_options = overridden(session_options, overrides)
    if flushers := again.get("engine_flushers"):
        # `client_config` takes the engine's settings from the store's plan and
        # the job's overrides, not from these options.
        job = {**job, "engine_override": {**job.get("engine_override", {}), "flushers": flushers}}
    config = client_config({**job, "relocation": again.get("relocation", job.get("relocation")),
                            "client_shards": again.get("client_shards", job.get("client_shards")),
                            "unverified": again.get("unverified")},
                           session_options, controller.config["source_revision"],
                           deadline_seconds, cells)
    if diagnostics := again.get("diagnostics"):
        # The client's own profiles, for a session beside the rows.
        config["diagnostics"] = diagnostics
    judged = Judge(directory / "result", floors)
    observed = []
    raised = []
    failed_checks = []

    def arm_check(problem):
        if problem not in failed_checks:
            failed_checks.append(problem)
            print(f"store-trial {job['case_id']}: {directory.name}: {problem}", flush=True)

    # The cells are judged after the client ended: it stops itself at a failed
    # call, and only a client that ended on its own has written its last counts.
    def tick():
        if not observed and remote:
            # A named step keeps its queue count in `archive_io_queues`.
            count = again["archive_io_queues"] or job.get("archive_io_queues")
            controllers, wrong = queue_geometry_problems(
                job, count or (queues if isinstance(queues, int)
                               else store_trial.DEFAULT_ARCHIVE_IO_QUEUES),
                tcp_archive_queues=count)
            if wrong:
                arm_check("NVMe queues differ from the plan: " + "; ".join(wrong))
            if controllers["archive"] >= job.get("owner_count", SERVER_HOSTS):
                observed.append(controllers)
        # The archive queues are opened before any read.
        if remote and not observed and measuring(directory / "result"):
            arm_check(f"a cell started without the {queues} archive I/O queues")
        each_tick(directory / "result")
        # A window arm's counters as its first cell starts, beside those at its
        # end.
        if (again.get("window_arm") and measuring(directory / "result")
                and not (start := directory / "result/live-start.prom").is_file()
                and (live := directory / "result/live.prom").is_file()):
            start.write_bytes(live.read_bytes())
        if job.get("write_memory") and not raised and measuring(directory / "result"):
            done = len(cells_so_far(directory / "result"))
            if done < len(cells) and writes(cells[done]):
                before_writes(directory / "result")
                raised.append(done)

    # An earlier session's start must not begin this one's relocation during its
    # read-back.
    Path(relocation_start_file(job)).unlink(missing_ok=True)
    run_client(controller, job, config, directory, deadline_seconds, tick, environment)
    judged()
    if wanted := again.get("remote_overrides", {}).get("target_inflight"):
        manifest = json.loads((directory / "result/manifest.json").read_text())
        if problem := window_problem(wanted, config, manifest):
            arm_check(problem)
        if lines := [line for line in (directory / "client.log").read_text().splitlines()
                     if "reduc" in line.lower()]:
            arm_check("the client reports a reduction: " + lines[0][:200])
    if remote and not observed:
        arm_check(f"the {queues} archive I/O queues were never observed")
    found = json.loads((directory / "result/cells.json").read_text())
    if [cell["name"] for cell in found] != [cell["name"] for cell in cells]:
        raise RuntimeError("the reopened database has cells without a result")
    if failed_checks:
        found = [{**cell, "arm_check_failed": "; ".join(failed_checks)} for cell in found]
    return found


def window_problem(wanted, config, manifest):
    """Why a session did not run with `wanted` writes under way to one owner, or
    `None`: what its config asked for and what its client says it opened with.
    The engine counts no value of its own for it."""
    asked = config["backend"]["options"]["external_remote_config"].get("target_inflight")
    opened = manifest["backend_info"]["configuration"].get("client", {}).get("target_inflight")
    if (asked, opened) == (wanted, wanted):
        return None
    return f"write window: planned {wanted}, asked {asked}, opened with {opened}"


# The one refusal a reopen is tried again for: an owner's kernel had no
# contiguous memory for a queue pair. Nothing was written by the failed open.
REFUSED_CONNECT = "live controller connect rejected: transient fabrics connect failure"


def ended_before_a_cell(directory, messages):
    """The one of `messages` on which the client of the session in `directory`
    ended before it started a cell, else None."""
    log = directory / "client.log"
    if not log.is_file() or measuring(directory / "result"):
        return None
    text = log.read_text()
    return next((message for message in messages if message in text), None)


def refused_connect(directory):
    """Whether the client of the session in `directory` ended on that refusal
    before it started a cell."""
    return ended_before_a_cell(directory, (REFUSED_CONNECT,)) is not None


# A TideHunter session that ended on one of these before its first cell is run
# once more, and noted. The second: reads just after a reopen can wait out their
# deadline behind the owners' removal of superseded exports.
REOPEN_RETRIED = (REFUSED_CONNECT, "remote read deadline expired")


def hold_open(release, seconds, what="the filled database"):
    """Keep the machines as they are for work by hand until the file `release`
    exists or `seconds` passed. Returns the seconds held."""
    started = time.monotonic()
    print(f"store-trial: holding {what}; touch {release} to release", flush=True)
    while not release.exists() and time.monotonic() - started < seconds:
        time.sleep(10)
    return round(time.monotonic() - started)


# A wait for idle data SSDs: a sample of every machine each interval, at most
# this long.
DRAIN_INTERVAL_SECONDS = 20
DRAIN_CAP_SECONDS = 600
# A server writing less than this, in bytes a second, is idle.
DRAIN_BEFORE_BYTES_PER_SECOND = 10 * 10**6


def written_bytes(state):
    """What the namespace that has written the most has written: the data SSD,
    the boot disk takes logs only."""
    return max(int(line.split()[9]) for line in state["diskstats"]) * 512


def drain_writes(controller, hosts, limits_of, intervals, interval_seconds, cap_seconds):
    """Sample every machine each `interval_seconds` until every server wrote
    less than its limit, in bytes a second, in `intervals` intervals in a row
    with no unfinished work, at most `cap_seconds`. `limits_of(first sample)`
    gives the servers' limits; the client's machine is only read. Returns every
    sample."""

    def sample():
        servers = hosts.servers_call("disk_state", timeout=900)
        work = hosts.servers_call("compaction")
        return {"client": hosts.call(-1, "disk_state", timeout=900), "servers": servers,
                "work_idle": all(state["idle"] for state in work)}

    samples, still, started = [sample()], 0, time.monotonic()
    limits = limits_of(samples[0])
    while still < intervals and time.monotonic() - started < cap_seconds:
        controller.guard()
        time.sleep(interval_seconds)
        samples.append(sample())
        rates = [(written_bytes(new) - written_bytes(old)) / (new["epoch"] - old["epoch"])
                 for old, new in zip(samples[-2]["servers"], samples[-1]["servers"])]
        samples[-1]["bytes_per_second"] = rates
        quiet = samples[-1]["work_idle"] and all(
            rate < limit for rate, limit in zip(rates, limits))
        still = still + 1 if quiet else 0
    return {"idle": still >= intervals, "seconds": round(time.monotonic() - started),
            "limits_bytes_per_second": limits, "samples": samples}


def measuring(result):
    """Whether the client has started a cell."""
    live = result / "live.prom"
    return live.is_file() and 'phase="measurement"' in live.read_text()


# What happens to a store between its fill and its first measured row.
BETWEEN_FILL_AND_ROWS = {
    "tidehunter": "clean close; reopen; every key read back once; reads then come from sealed files",
    "single": "clean close; reopen; every key read back once",
    "kvrocks": "wait until no flush or compaction runs; every key read back once",
    "tikv": "wait until no flush or compaction runs; every key read back once",
    "aerospike": "wait until the defragmentation queue is empty; every key read back once",
    "garnet": "nothing to wait for; every key read back once",
    "valkey": "nothing to wait for; every key read back once",
}


def memory_shares(job, kind):
    """`(host index, planned MiB)` of every host whose whole memory is judged.
    Index -1 is the coordinator, the client's machine: it counts only where the
    client holds part of the store."""
    shares = [] if kind == "single" else [(index, job["server_memory_mib"])
                                          for index in range(SERVER_HOSTS)]
    if kind in ("tidehunter", "single"):
        shares.append((-1, job["coordinator_memory_mib"]))
    return shares


def store_memory_mib(row):
    """The memory the store itself holds on one host. A server in a control
    group of its own: that group, its page cache included, and the cache of its
    files charged elsewhere. TideHunter's processes are the host's: all of its
    anonymous memory and page cache."""
    cached = row["parts_mib"]["Cached"]
    held = row.get("store")
    if held is None:
        return row["parts_mib"]["AnonPages"] + cached
    return held["current_mib"] + max(0, cached - held["file_mib"])


def memory_problems(rows):
    """The hosts whose store holds more than planned. `rows` is
    `[(host index, planned MiB, what the host answered)]`."""
    return [f"host {index + 1}: the store holds {store_memory_mib(row)} MiB, page cache "
            f"included, where {planned} MiB are planned"
            for index, planned, row in rows if "parts_mib" in row
            and store_memory_mib(row) > planned * (1 + store_trial.MEMORY_TOLERANCE)]


def memory_warnings(rows):
    """The hosts that hold much beside their store: kernel, sockets, observer.
    It does not stop the case; the row holds the breakdown."""
    return [f"host {index + 1}: {beside} MiB in use beside the store's {store_memory_mib(row)}"
            for index, _, row in rows if "parts_mib" in row
            if (beside := row["used_mib"] - store_memory_mib(row))
            > store_trial.MEMORY_ALLOWANCE_MIB]


def over_plan_at_start(marks, session):
    """What the hosts held beyond their plan when `session` (or its retry)
    took its first row."""
    mark = re.compile(rf"in the first row of {re.escape(session)}(-retry|-restart\d+)*$")
    return sorted({line for when, lines in marks.items() if mark.match(when) for line in lines})


def wrong_values(metrics):
    """Reads that returned another value than the one written, or a key that
    should not exist, from the client's live Prometheus text."""
    return int(sum(float(line.rsplit(" ", 1)[1]) for line in metrics.splitlines()
                   if line.startswith("kv_comparison_error_total{")
                   and ('outcome="wrong_value"' in line
                        or 'outcome="unexpected_present"' in line)))


def contained_reread(run, directory):
    """`(cells, None)` of `run()`, or `([], error)` when it failed.

    The reread is an extra: its failure must not fail the first case, which would
    end the window before the other stores run. Wrong data still does, and so
    does a client that ran and left no counts to rule it out.
    """
    try:
        return run(), None
    except RuntimeError as error:
        result = directory / "result"
        metrics = result / "live.prom"
        if result.exists() and (not metrics.is_file() or wrong_values(metrics.read_text())):
            raise
        return [], f"{type(error).__name__}: {error}"[:2000]


# A read cell whose calls time out is a result of the store: it is marked and the
# case goes on with the next cell in a new client. More than this many end it.
MAX_TIMED_OUT_CELLS = 3


def timed_out_cell(directory):
    """`(cells, last)` of the session in `directory` when its client stopped only
    because calls of its last cell, a read, timed out; else None."""
    result = directory / "result"
    if not ((result / "cells.json").is_file() and (result / "live.prom").is_file()):
        return None
    cells = json.loads((result / "cells.json").read_text())
    last = cells[-1] if cells else {}
    if (not last.get("error") or not last.get("timeouts_or_unknown_mutations")
            or last.get("errors_or_wrong_values") or last.get("rejected")
            or last["mix"]["put"] or last["mix"]["put_batch"]
            or wrong_values((result / "live.prom").read_text())):
        return None
    return cells, last


def read_past_timeouts(session, again, directory, failed, done_before):
    """The cells of `session(again, directory)`, continued after each read cell
    that timed out in a session of the cells that are left.

    `failed` collects the case's marked cells; `done_before` says for each
    session's result directory how many of `again`'s cells ran before it.
    """
    found, path = [], directory
    while True:
        rest = again["cells"][len(found):]
        done_before[path / "result"] = len(found)
        try:
            return found + session({**again, "cells": rest}, path)
        except RuntimeError:
            stopped = timed_out_cell(path)
            if stopped is None or len(failed) >= MAX_TIMED_OUT_CELLS:
                raise
            cells, last = stopped
            if [cell["name"] for cell in cells] != [cell["name"] for cell in rest[:len(cells)]]:
                raise
            failed[last["name"]] = (f"{last['error']}: {last['timeouts_or_unknown_mutations']} "
                                    "calls timed out")
            print(f"store-trial: {last['name']} failed, going on: {failed[last['name']]}", flush=True)
            found += cells
            if len(found) == len(again["cells"]):
                return found
            path = directory.with_name(f"{directory.name}-restart{len(failed)}")


def server_options(store, backend, data_addresses, pd_address, port_stride=0, processes=1):
    """The client options of a started server store."""
    kind = store_trial.STORES[store]["kind"]
    if kind == "aerospike":
        return aerospike_store.client_options(data_addresses, store_trial.CALL_TIMEOUT_MS,
                                              stride=port_stride)
    if kind == "tikv":
        return {"pd_endpoints": [f"{pd_address}:2379"],
                "pd_api_endpoints": [f"http://{pd_address}:2379"],
                "required_replication_factor": 1,
                "request_timeout_ms": store_trial.CALL_TIMEOUT_MS}
    contract = "periodic_sync" if kind == "valkey" else "page_cache"
    nodes = [endpoint for address in data_addresses for endpoint in valkey_group.endpoints(
        address, processes, rdma=backend == "valkey_rdma")]
    return {"nodes": nodes, "cluster": True,
            "required_replication_factor": 1, "required_primary_nodes": len(nodes),
            "request_timeout_ms": store_trial.CALL_TIMEOUT_MS, "ack_contract": contract,
            **({"calls_on_caller_thread": True}
               if backend in ("valkey_rdma", "valkey_tcp", "kvrocks", "garnet") else {}),
            # Valkey over TCP takes the client of its RDMA case, over its TCP.
            **({"client": "libvalkey"} if backend == "valkey_tcp" else {})}


def queue_geometry_problems(job, archive_queues=store_trial.DEFAULT_ARCHIVE_IO_QUEUES,
                            sysfs=Path("/sys/class/nvme"), tcp_archive_queues=None):
    """NVMe-oF controllers whose queues differ from the plan, and how many of
    each kind exist: `({"write": n, "archive": n}, problems)`.

    The write controllers take the job's geometry. The archive controllers of
    sealed files take `archive_queues` on RDMA, 64 deep above four queues.
    """
    transport = job["backend"].rsplit("_", 1)[1]
    write = (job["live_io_queues"], job["live_io_queue_size"])
    archive = write if tcp_archive_queues is None else (tcp_archive_queues, 128)
    if transport == "rdma":
        archive = (archive_queues, 64 if archive_queues > 4 else 128)
    wrong, controllers = [], {"write": 0, "archive": 0}
    for path in sorted(sysfs.glob("nvme*")):
        if (path / "transport").read_text().strip() != transport:
            continue
        kind = "archive" if "sub-arch-" in (path / "subsysnqn").read_text() else "write"
        controllers[kind] += 1
        io_queues, size = archive if kind == "archive" else write
        queues = (path / "queue_count").read_text().strip()
        depth = (path / "sqsize").read_text().strip()
        # The kernel counts the admin queue and prints the size zero based.
        if (queues, depth) != (str(io_queues + 1), str(size - 1)):
            wrong.append(f"{path.name} ({kind}): queue_count {queues}, sqsize {depth}")
    return controllers, wrong


def traffic(rdma, before, after, address, minimum_bytes):
    """What the data network carried between two host samples, and why that is
    not enough. TCP shows as bytes of the interface that holds `address`; RDMA
    does not, so its operation counts must grow."""
    if rdma:
        totals, _ = fabric_counters.delta(before["fabric"], after["fabric"])
        operations = sum(totals.get(name, 0) for name in
                         ("OutRdmaReads", "OutRdmaSends", "OutRdmaWrites"))
        problem = None if operations else "no RDMA operation left the application host"
        return {"rdma_operations": operations}, problem
    # A loopback alias is not listed under `lo`.
    name = next((name for name, found in after["addresses"].items() if address in found),
                "lo" if address.startswith("127.") else None)
    if name is None:
        return {}, f"no interface holds {address}"
    moved = sum(after["counters"][name][way] - before["counters"][name][way] for way in ("rx", "tx"))
    # This shows which interface the data took, not how much of it: TideHunter
    # over TCP filled 360 GB with 353.5 GB counted on the NIC that carried it,
    # and another interface carries about a hundredth.
    problem = (None if moved >= minimum_bytes * 9 // 10
               else f"{name} moved {moved} bytes, the data alone is {minimum_bytes}")
    return {"interface": name, "bytes": moved}, problem


def cell_net(samples, cells, addresses):
    """Per cell of a session, between the samples taken when it started and when
    it ended (`(cells finished, time, [client, servers...])`): the client's
    inbound and each server's outbound Gbit/s on the interface that holds the
    host's data address, and the retransmitted segments and timeouts of all."""
    taken = {finished: (at, hosts) for finished, at, hosts in samples}
    found = {}
    for index, name in enumerate(cells):
        if index not in taken or index + 1 not in taken:
            continue
        (start, before), (end, after) = taken[index], taken[index + 1]

        def gbit(host, way):
            interface = next((ifname for ifname, held in after[host]["addresses"].items()
                              if addresses[host] in held), None)
            if interface is None or interface not in before[host]["counters"]:
                return None
            moved = (after[host]["counters"][interface][way]
                     - before[host]["counters"][interface][way])
            return round(moved * 8 / (end - start) / 1e9, 2)

        found[name] = {"client_in_gbit": gbit(0, "rx"),
                       "server_out_gbit": [gbit(host, "tx") for host in range(1, len(after))],
                       **{key: sum(row["tcp"][key] for row in after)
                          - sum(row["tcp"][key] for row in before)
                          for key in ("RetransSegs", "TCPTimeouts")}}
    return found


def arm_record(window, config, directory, found, samples):
    """Everything about one window arm's session, sent before the next reopen:
    what it asked for and opened with, the client's log and metrics, its cells
    with their per-second series, and the hosts' counters around each cell."""
    def text(name):
        path = directory / name
        return path.read_text()[-4 * 1024**2:] if path.is_file() else None

    remote = config["backend"]["options"]["external_remote_config"] if config else {}
    manifest = text("result/manifest.json")
    log = text("client.log")
    return {"window_arm": window,
            "asked": {"target_inflight": remote.get("target_inflight"),
                      "max_inflight_bytes": remote.get("live_nvme", {}).get("max_inflight_bytes")},
            "opened": json.loads(manifest)["backend_info"]["configuration"].get("client")
            if manifest else None,
            # The archive queues the client says it opened per owner.
            "archive_geometry": [line for line in (log or "").splitlines()
                                 if line.startswith("live archive geometry")],
            "client_log": log, "metrics": text("result/metrics.prom"),
            "metrics_at_start": text("result/live-start.prom"),
            "live_metrics": text("result/live.prom"), "cells": found, "host_samples": samples}


def client_cpus(count, sysfs=Path("/sys/devices/system")):
    """`count` processors in whole cores, as the list systemd's `AllowedCPUs=`
    takes: of the first NUMA node that holds them all, else of the nodes in
    order. The NIC's interrupts keep every processor. Returns that list and the
    layout it was chosen from, `{node: processors}`."""
    def parse(text):
        for part in text.strip().split(","):
            first, _, last = part.partition("-")
            yield from range(int(first), int(last or first) + 1)

    layout = {path.name: (path / "cpulist").read_text().strip()
              for path in sorted((sysfs / "node").glob("node[0-9]*"),
                                 key=lambda path: int(path.name[4:]))}

    def cores(node):
        seen = []
        for cpu in parse(layout[node]):
            if cpu not in seen:
                core = list(parse((sysfs / f"cpu/cpu{cpu}/topology/thread_siblings_list")
                                  .read_text()))
                seen += core
                yield core

    def take(nodes):
        chosen = []
        for core in (core for node in nodes for core in cores(node)):
            if len(chosen) + len(core) <= count:
                chosen += core
        return chosen if len(chosen) == count else None

    chosen = next(filter(None, (take([node]) for node in layout)), None) or take(layout)
    if chosen is None:
        raise RuntimeError(f"no {count} processors in whole cores: {layout}")
    return ",".join(map(str, sorted(chosen))), layout


def filled_keys(metrics):
    """Keys the fill has completed, from the client's live Prometheus text."""
    return int(sum(float(line.rsplit(" ", 1)[1]) for line in metrics.splitlines()
                   if line.startswith("kv_comparison_keys_completed_total{")
                   and 'phase="preload"' in line))


def cells_so_far(result):
    """The finished cells of a running client. It rewrites `cells.json` in
    place after each cell, and a long case's file is megabytes: a read that
    meets the writer finds none, and the next one does."""
    path = result / "cells.json"
    if not path.is_file():
        return []
    try:
        return json.loads(path.read_text())
    except json.JSONDecodeError:
        return []


class Judge:
    """Applies the per-cell stop rules to each new entry of `cells.json`."""

    def __init__(self, result, floors):
        self.result, self.floors = result, floors
        self.judged_cells = 0

    def __call__(self):
        cells = cells_so_far(self.result)
        problems = []
        for cell in cells[self.judged_cells:]:
            problems += store_trial.cell_problems(cell, self.floors)
        self.judged_cells = max(self.judged_cells, len(cells))
        if problems:
            raise RuntimeError("; ".join(problems))


class Watch:
    """The stop rules applied while the client runs."""

    def __init__(self, job, kind, floors, result, sample_network, fill_checks=list,
                 clock=time.monotonic):
        """`fill_checks()` lists what else must hold once the fill is judged."""
        self.job, self.kind, self.floors, self.result = job, kind, floors, result
        self.sample_network, self.clock = sample_network, clock
        self.fill_checks = fill_checks
        self.network_before = sample_network()
        self.launched = clock()
        self.first = None
        self.fill = None
        self.judge = Judge(result, floors)

    def __call__(self):
        if self.fill is None:
            self.check_fill()
        self.judge()

    def check_fill(self):
        path = self.result / "live.prom"
        keys = filled_keys(path.read_text()) if path.is_file() else 0
        if not keys:
            return
        now = self.clock()
        if self.first is None:
            self.first = (now, keys)
        since, first_keys = self.first
        if keys < self.job["keys"] and now - since < self.floors["fill_report_seconds"]:
            return
        # A fill shorter than the report window is judged over the whole client run.
        rate = ((keys - first_keys) / (now - since) if keys < self.job["keys"]
                else keys / (now - self.launched))
        if self.kind == "single":
            moved, problem = {}, None  # no network: client and engine are one process
        else:
            # Of two client machines this one, whose counters are read, loads half.
            moved, problem = traffic(self.job.get("backend", "").endswith("_rdma"),
                                     self.network_before, self.sample_network(),
                                     self.floors["data_address"],
                                     keys * self.job["value_size"] // self.job.get("clients", 1))
        # On one machine all traffic stays on the loopback device and there are
        # no RDMA counters; a test limit says so.
        if not self.floors["network_proof"]:
            problem = None
        self.fill = {"keys_done": keys, "keys_per_second": rate, "traffic": moved}
        print(f"store-trial {self.job['case_id']}: fill {json.dumps(self.fill)}", flush=True)
        problems = ([problem] if problem else []) + self.fill_checks()
        if rate < self.floors["fill_keys_per_second"]:
            problems.append(f"the fill runs at {rate:.0f} keys/s, below "
                            f"{self.floors['fill_keys_per_second']}")
        if problems:
            raise RuntimeError("; ".join(problems))


# A cell that must be served from the owners' page cache: the least resident
# share of an owner's values, and the most its device may read in the cell.
RESIDENT_SHARE = 0.99
RESIDENT_DEVICE_READ_BYTES = 256 * 1024**2


def resident_cells(samples, names, owner_bytes):
    """Per cell of one session: the least resident share of an owner before and
    after it, and the most bytes an owner's device read during it. `samples`
    is `[(finished cells, one host answer per owner)]` in the order taken;
    `owner_bytes` the values and keys an owner holds. A cell without both
    samples or above a bound is marked."""
    found = {}
    for number, name in enumerate(names):
        before = next((rows for done, rows in reversed(samples) if done <= number), None)
        after = next((rows for done, rows in samples if done > number), None)
        if before is None or after is None:
            found[name] = {"marked": True, "reason": "no sample on both sides of the cell"}
            continue
        shares = [min(1.0, min(row["resident_bytes"] for row in rows) / owner_bytes)
                  for rows in (before, after)]
        read = [None if new["device_read_bytes"] is None
                else new["device_read_bytes"] - old["device_read_bytes"]
                for old, new in zip(before, after)]
        most = None if None in read else max(read)
        found[name] = {"resident_share_before": shares[0], "resident_share_after": shares[1],
                       "device_read_bytes": most,
                       "marked": (min(shares) < RESIDENT_SHARE or most is None
                                  or most > RESIDENT_DEVICE_READ_BYTES)}
    return found


def device_reads(samples, names):
    """Per cell of one session, the bytes each owner's device read in it, from
    `samples` as `resident_cells` takes them; `None` where a side is missing."""
    found = {}
    for number, name in enumerate(names):
        before = next((rows for done, rows in reversed(samples) if done <= number), None)
        after = next((rows for done, rows in samples if done > number), None)
        found[name] = None if before is None or after is None else [
            None if new["device_read_bytes"] is None
            else new["device_read_bytes"] - old["device_read_bytes"]
            for old, new in zip(before, after)]
    return found


def window_choice(arms):
    """The write window of the final rows from `{window: [cells]}`. A cell's
    value is the median of its repeats; an arm's gain is the geometric mean of
    its rates over the window 2 arm's. The smallest window with at least 90% of
    the best gain, whose p99.9 is nowhere more than 25% above the window 4
    arm's (Main); the engine's 2 when no arm gains, 4 when the arms with the
    gain all have the longer tail. 256-caller cells, run once, do not count."""
    def medians(cells, value):
        found = {}
        for cell in cells:
            name = re.sub(r"-win\d+-r\d+$", "", cell["name"])
            if "c256" not in name:
                found.setdefault(name, []).append(value(cell))
        return {name: sorted(values)[len(values) // 2] for name, values in found.items()}

    def slowest(cell):
        return max(found["p999_upper_bound_ns"] for found in api_successes(cell))

    rates = {window: medians(cells, lambda c: c["succeeded"] * 1e9 / c["exposure_ns"])
             for window, cells in arms.items()}
    tails = {window: medians(cells, slowest) for window, cells in arms.items()}
    found = {"chosen": 2, "rates": rates, "p999_ns": tails,
             "per_second": {cell["name"]: cell.get("steady_state", {}).get("per_second_completions")
                            for cells in arms.values() for cell in cells}}
    # The base of the gains and the tail every arm is held to must be measured.
    if 2 not in rates or 4 not in rates or any(set(rates[w]) != set(rates[2]) for w in (2, 4)):
        return {**found, "error": "arms 2 and 4 are not complete: no window can be picked"}
    gains = {window: geometric_mean(own[name] / rates[2][name] for name in own) - 1
             for window, own in rates.items() if set(own) == set(rates[2])}
    best = max(gains.values())
    if best > 0:
        found["chosen"] = next(
            (window for window in sorted(gains) if gains[window] >= 0.9 * best
             and all(tails[window][name] <= 1.25 * tails[4][name] for name in tails[4])), 4)
    return {**found, "gains": gains}


def rates_by_cell(found, arm):
    """Calls per second of each cell of an arm's session, the mean of its
    repeats, by the cell's name without the arm and repeat."""
    rates = {}
    for cell in found:
        name = re.sub(rf"-{arm}-r\d+$", "", cell["name"])
        rates.setdefault(name, []).append(cell["succeeded"] * 1e9 / cell["exposure_ns"])
    return {name: sum(values) / len(values) for name, values in rates.items()}


# A smaller read queue count within this of the best one is picked.
QUEUE_PICK_SLACK = 0.03


def queue_choice(rates):
    """The read queue count the rest of the case runs with, from
    `{count: {cell: rate}}`: the highest geometric mean of the sweep's cells,
    the smallest count within 3% of it. An arm that lacks a cell of the others
    is not compared."""
    full = max(map(len, rates.values()), default=0)
    scores = {count: geometric_mean(found.values()) for count, found in rates.items()
              if len(found) == full}
    if not scores:
        raise RuntimeError("no read queue count could be picked: no arm of the sweep gave a rate")
    best = max(scores.values())
    return {"chosen": min(count for count, score in scores.items()
                          if score >= (1 - QUEUE_PICK_SLACK) * best),
            "scores": scores}


# A call this slow at the 99th percentile is the stall of the NVMe/TCP reads:
# stalls last about 205 ms, clean cells 1 to 5 ms.
STALL_P99_NS = 50_000_000


def api_successes(cell):
    """The latency summaries of a cell's successful calls, one per operation; the
    client names them `<operation>.api.success`."""
    return [found for name, found in cell.get("distributions", {}).items()
            if name.endswith(".api.success")]


def stalled(cells):
    return any(found.get("p99_upper_bound_ns", 0) > STALL_P99_NS
               for cell in cells for found in api_successes(cell))


def link_choice(rates):
    """The queueing arm the matrix runs with, from `{arm: {cell: rate}}`: the
    highest geometric mean among the arms with no cell more than 10% below A1
    (the mean of its first and last run), if it is at least 10% above A1; else
    `None`."""
    if "A1" not in rates:
        return None
    base = {cell: sum(found) / len(found) for cell, found in
            ((cell, [rates[arm][cell] for arm in ("A1", "A1b")
                     if arm in rates and cell in rates[arm]])
             for cell in rates["A1"])}
    # An arm without a cell of the base is not compared: it did not finish.
    kept = {arm: geometric_mean(found[cell] for cell in base) for arm, found in rates.items()
            if arm not in ("A1", "A1b")
            and all(cell in found and found[cell] >= 0.9 * base[cell] for cell in base)}
    best = max(kept, key=kept.get, default=None)
    return best if best and kept[best] >= 1.1 * geometric_mean(base.values()) else None


class Hosts:
    """The store actions on the application host (-1) and the storage hosts."""

    def __init__(self, controller, job, directory, floors):
        self.controller, self.job, self.directory = controller, job, directory
        self.floors = floors
        fleet = controller.config["fleet"]
        self.coordinator = fleet["coordinator"]["rdma_address"]
        # A cloud fleet has exactly the storage hosts; a local rehearsal may
        # offer more.
        nodes = fleet["nodes"]
        if job["backend"] == "native":
            # The single-machine reference has no storage host.
            self.servers = []
            return
        # A second application machine comes after the storage hosts.
        hosts = SERVER_HOSTS + job.get("clients", 1) - 1
        if len(nodes) < SERVER_HOSTS or len(nodes) != hosts and controller.local_mode is None:
            raise ValueError(f"the store comparison runs on {SERVER_HOSTS} storage hosts")
        self.servers = [node["rdma_address"] for node in nodes[:SERVER_HOSTS]]

    def valkey_binary(self):
        """The package's server, when the case's Valkey speaks RDMA, or TCP on a
        cloud fleet, which has no Valkey image."""
        backend = self.job["backend"]
        if backend != "valkey_rdma" and not (backend == "valkey_tcp"
                                             and self.controller.local_mode is None):
            return {}
        repository = Path(self.controller.config["repository_root"])
        return {"valkey_binary": str(repository.parent / "runtime/bin/valkey-server")}

    def call(self, index, operation, role="server", timeout=180, export=False, **extra):
        store = self.job["store"]
        root = Path(self.controller.config["fleet"]["data_root"])
        planned = {**store_trial.STORES[store]["settings"], **self.job.get("settings_override", {}),
                   **self.floors["settings"]}
        request = {"store": store, "role": role, "host": index + 1,
                   "run": self.controller.config["prefix"],
                   "directory": str(root / "store-trial" / f"{store}-{role}-{index + 1}"),
                   "address": self.coordinator if index < 0 else self.servers[index],
                   "pd_address": self.coordinator, "addresses": self.servers,
                   "cpus": self.floors["server_cpus"], "memory_mib": self.floors["server_memory_mib"],
                   "settings": planned, "wrong_settings": self.floors["wrong_settings"],
                   "port_stride": self.floors["port_stride"],
                   "image_stores": self.job.get("image_stores", []),
                   "memory_root": self.floors["memory_root"],
                   **self.valkey_binary(), **extra}
        result = self.controller.request(index, {"action": "store_trial", "operation": operation,
                                                 "request": request},
                                         case=self.job["case_id"], timeout=timeout, export=export)
        name = f"{operation}-{role}-{index + 1}-{time.monotonic_ns()}.json"
        (self.directory / "hosts").mkdir(exist_ok=True)
        (self.directory / "hosts" / name).write_text(json.dumps(result, sort_keys=True))
        return result

    def servers_call(self, operation, **kwargs):
        return [self.call(index, operation, **kwargs) for index in range(len(self.servers))]


def start_servers(hosts, store):
    """Start, join and check a server store. Returns the client options."""
    kind = store_trial.STORES[store]["kind"]
    if kind == "tikv":
        hosts.call(-1, "start", role="pd", timeout=900)
    hosts.servers_call("start", timeout=900)
    hosts.call(-1, "cluster", role="pd" if kind == "tikv" else "server", timeout=300)
    wrong = [f"server {index}: {line}"
             for index, row in enumerate(hosts.servers_call("settings"))
             for line in row["differences"]]
    if wrong:
        raise RuntimeError("running settings differ from the plan: " + "; ".join(wrong))
    settings = {**store_trial.STORES[store]["settings"], **hosts.job.get("settings_override", {})}
    return server_options(store, hosts.job["backend"], hosts.servers, hosts.coordinator,
                          hosts.floors["port_stride"], int(settings.get("processes", 1)))


def client_scope(job, directory):
    """The unit of the client of the session in `directory`."""
    return f"th-store-client-{job['case_id']}-{directory.name}.scope"


def run_client(controller, job, config, directory, deadline_seconds, watch, environment):
    """Run `kv-research`; `watch()` may raise to stop it."""
    binary = Path(controller.config["binary"])
    path = directory / "config.json"
    if job.get("clients") != 2:
        config = two_clients.one_client(config)
    path.write_text(json.dumps(config, indent=2, sort_keys=True))
    if job.get("clients") == 2:
        run_two_clients(controller, job, config, directory, deadline_seconds, watch, environment)
        return
    argv = [binary, "--config", path, "--output", directory / "result"]
    kind = store_trial.STORES[job["store"]]["kind"]
    memory = job["coordinator_memory_mib"] if kind in ("tidehunter", "single") else None
    pinned = job.get("client_cpus")
    if (memory or pinned) and controller.local_mode is None:
        limits = (["--property", f"MemoryMax={memory}M", "--property", "MemorySwapMax=0"]
                  if memory else [])
        if kind == "single":
            limits += ["--property", f"CPUQuota={store_trial.SERVER_CPUS * 100}%"]
        if pinned:
            allowed, layout = client_cpus(pinned)
            print(f"store-trial {job['case_id']}: client pinned to {allowed} of {layout}", flush=True)
            limits += ["--property", f"AllowedCPUs={allowed}"]
        argv = ["systemd-run", "--scope", "--quiet", "--collect",
                f"--unit={client_scope(job, directory)}", *limits, *argv]
    # The client holds an open file per namespace of the owners' WALs, which a
    # long overwrite adds to: the default soft limit of 1024 ran out.
    hard = resource.getrlimit(resource.RLIMIT_NOFILE)[1]
    resource.setrlimit(resource.RLIMIT_NOFILE, (hard, hard))
    with (directory / "client.log").open("w") as log:
        process = subprocess.Popen([str(part) for part in argv], stdout=log, stderr=subprocess.STDOUT,
                                   env=environment)
        end = time.monotonic() + min(deadline_seconds + 120, max(60, controller.remaining()))
        try:
            while process.poll() is None:
                # A store case runs for hours and the launcher waits some
                # minutes for a stopped window's export: end the case here.
                if (controller.root / "campaign-stop").is_file():
                    raise RuntimeError("campaign stop requested by the operator")
                if time.monotonic() >= end:
                    raise RuntimeError("the fill or a cell was too slow for the case deadline")
                watch()
                time.sleep(5)
        finally:
            if process.poll() is None:
                process.kill()
                process.wait(timeout=60)
    if process.returncode:
        watch()  # names the failed cell, if the client wrote one
        raise RuntimeError(f"kv-research ended with code {process.returncode}")


def run_two_clients(controller, job, config, directory, deadline_seconds, watch, environment):
    """As `run_client`, on both application machines at once."""
    import fleet_app_hosts
    binary = controller.config["binary"]
    machines = [
        two_clients.Machine([], binary, directory / "client-a"),
        two_clients.Machine(fleet_app_hosts.peer_argv(controller, job), binary,
                            f"/tmp/th-two-clients-{controller.config['prefix']}-{job['case_id']}-{directory.name}")]

    def tick():
        if (controller.root / "campaign-stop").is_file():
            raise RuntimeError("campaign stop requested by the operator")
        watch()

    two_clients.run(machines, config, directory,
                    min(deadline_seconds, max(60, controller.remaining())), tick, environment)


# The keys and the cell of the check before a fill of two client machines.
PAIR_CHECK_KEYS = 10_000
PAIR_CHECK_SECONDS = 5


def check_client_pair(controller, job, options, directory, environment):
    """Both application machines run one short cell before the long fill, so a
    broken channel to the second one ends the case in its first minutes. The
    few keys have a namespace of their own."""
    path = directory / "client-pair-check"
    path.mkdir()
    small = {**job, "keys": PAIR_CHECK_KEYS,
             "cells": [store_trial._cell("read", 16, PAIR_CHECK_SECONDS)],
             "key_namespace_hex": hashlib.sha256(job["key_namespace_hex"].encode()).hexdigest()[:32]}
    config = client_config(small, options, controller.config["source_revision"], 600)
    run_two_clients(controller, small, config, path, 600, lambda: None, environment)
    cells = json.loads((path / "result/cells.json").read_text())
    floors = {"client_cpus": os.cpu_count()}
    if problems := [found for cell in cells for found in store_trial.cell_problems(cell, floors)]:
        raise RuntimeError("the check of the two clients failed: " + "; ".join(problems))
    return cells


def run_case(controller, job, api_module):
    if job.get("window_from_fleet"):
        job = {**job, "window": picked_window(controller.root / "window-choice.json")}
    if "needs_seconds" in job and (left := controller.remaining()) < job["needs_seconds"]:
        raise RuntimeError(f"the case needs {job['needs_seconds']} s and the fleet has "
                           f"{left:.0f} s left")
    # An earlier case could not stop its owners: their data and targets are still
    # on the hosts, and the controller, which keeps that data, would refuse this
    # case's stop as well.
    if (store_trial.STORES.get(job.get("store"), {}).get("kind") == "tidehunter"
            and controller.tide_cleanup_forbidden):
        raise RuntimeError("not started on owners an earlier case left behind: "
                           f"{controller.tide_cleanup_forbidden}")
    if (seconds := job.get("hold_before_fill_seconds")) and controller.local_mode is None:
        # Main looks into the machines before the first fill.
        hold_open(Path("/run/th-release-fill"), seconds, "before the fill")
    if job.get("sui_trace"):
        import store_trial_sui
        return store_trial_sui.run_case(controller, job, api_module)
    _job_validate(job)
    if controller.config.get("spec", {}).get("selection") != job["selection"]:
        raise api_module.SafetyError("store-comparison selection differs from admitted fleet")
    if "test_limits" in job and controller.local_mode is None:
        raise api_module.SafetyError("test limits are for local correctness runs, never a cloud fleet")
    job = dict(job)
    api_module.apply_case_namespace(job, job, controller.config["prefix"])
    floors = job_limits(job)
    store = job["store"]
    kind = store_trial.STORES[store]["kind"]
    # The single-node engine runs inside the client: its CPU is the store's.
    floors["client_cpus"] = 10**6 if kind == "single" else os.cpu_count()
    floors["data_address"] = controller.config["fleet"]["coordinator"]["rdma_address"]
    single = Path(controller.config["fleet"]["data_root"]) / "store-trial" / f"single-{job['case_id']}"
    fleet = controller.config["fleet"]
    if (kind == "tidehunter" and controller.local_mode is None
            and (fleet["server_cpus"], fleet["server_memory_mib"])
            != (store_trial.SERVER_CPUS, job["server_memory_mib"])):
        raise api_module.SafetyError("the storage servers' limits differ from the plan")
    directory = controller.root / "cases" / job["case_id"]
    directory.mkdir(parents=True, exist_ok=False)
    receipt = {"job": job, "status": "failed", "binary_blake2b512": controller.config["binary_blake2b512"],
               "artifacts_sha256": {}, "raw_artifacts_validated": False}
    failure = None
    hosts = Hosts(controller, job, directory, floors)
    try:
        controller.guard()
        if job.get("check_case"):
            # Minutes into the window, not after the first store's fill.
            # The single-node fleet has no storage host.
            receipt["images"] = [hosts.call(index, "images")
                                 for index in range(-1, len(hosts.servers))]
        # Before the fill: the same limit holds from the first byte. A server
        # store's limit is its container's, so nothing may stay reserved.
        if kind in ("tidehunter", "single"):
            receipt["reservation"] = [
                hosts.call(index, "reserve", timeout=900,
                           share_mib=share + (CLIENT_HEADROOM_MIB if index < 0 else 0),
                           min_free_mib=1024 if index >= 0 else 0)
                for index, share in memory_shares(job, kind)]
        else:
            receipt["released"] = [hosts.call(index, "release", timeout=900)
                                   for index in range(-1, SERVER_HOSTS)]

        def judge_memory(when):
            rows = [(index, share, hosts.call(index, "memory"))
                    for index, share in memory_shares(job, kind)]
            receipt.setdefault("memory", {})[when] = rows
            if store == "garnet":
                for index, share, row in rows:
                    if (index >= 0 and "parts_mib" in row
                            and (held := store_memory_mib(row)) >= floors["garnet_stop_mib"]):
                        raise RuntimeError(f"Garnet server {index + 1} holds {held} MiB of {share}: "
                                           f"stopped before the kernel kills it ({when})")
            if warnings := memory_warnings(rows):
                receipt.setdefault("memory_warnings", {})[when] = warnings
                print(f"store-trial {job['case_id']}: memory {when}: " + "; ".join(warnings),
                      flush=True)
            # A mark on the rows, not a stop.
            if over := memory_problems(rows):
                receipt.setdefault("memory_over_plan", {})[when] = over
                print(f"store-trial {job['case_id']}: memory {when}: " + "; ".join(over),
                      flush=True)

        if wanted := job.get("client_link"):
            found = hosts.call(-1, "link", role="link", **wanted)
            if controller.local_mode is None and "skipped" in found:
                raise RuntimeError(f"no data interface for the client settings: {found}")
            receipt["client_link"] = found
        if kind == "tidehunter":
            options = controller.prepare_tide(job, directory)
        elif kind == "single":
            single.mkdir(parents=True)
            options = {"path": str(single / "database"), "key_count": job["keys"]}
        else:
            options = start_servers(hosts, store)
        if job.get("default_rewrite"):
            import store_trial_rewrite
            store_trial_rewrite.admit(job, hosts, options, api_module, receipt)
        # A case's own remote settings, and the archive queues of every session
        # without a count of its own, from the fill on.
        options = final_options(options, job)
        geometry = []

        def observe_queues():
            # Local rehearsals have no NVMe-oF controller to read.
            if kind == "tidehunter" and controller.local_mode is None:
                controllers, wrong = queue_geometry_problems(
                    job, job.get("archive_io_queues") or store_trial.DEFAULT_ARCHIVE_IO_QUEUES)
                if wrong:
                    raise RuntimeError("NVMe queues differ from the plan: " + "; ".join(wrong))
                if controllers["write"] >= job.get("owner_count", SERVER_HOSTS):
                    geometry.append(controllers)
                    receipt["nvme_controllers"] = controllers

        def fill_checks():
            """What must hold before the first measured row, beside the network
            and the rate: the queues were seen, or the blob files are as planned."""
            judge_memory("during the fill")
            problems = []
            if kind == "tidehunter":
                observe_queues()
                seen = geometry or controller.local_mode is not None
                return [] if seen else ["the NVMe queue settings were never observed"]
            if kind == "single":
                return problems
            receipt["blob_bytes_at_fill"] = blobs = [
                row["blob_bytes"] for row in hosts.servers_call("blobs")]
            problem = store_trial.blob_problem(store, blobs, job["value_size"])
            if problem and store_trial.separates_values(store, job["value_size"]):
                # The first flush may still be running: look again later.
                unflushed.append(time.monotonic() + floors["blob_wait_seconds"])
                return problems
            return problems + ([problem] if problem else [])

        def await_blobs():
            """Fail once a store that separates values has had its time and a
            server still holds no blob file."""
            if not unflushed or time.monotonic() - sampled[-1] < floors["disk_sample_seconds"]:
                return
            sampled.append(time.monotonic())
            blobs = [row["blob_bytes"] for row in hosts.servers_call("blobs")]
            problem = store_trial.blob_problem(store, blobs, job["value_size"])
            if not problem:
                unflushed.clear()
            elif time.monotonic() > unflushed[0]:
                raise RuntimeError(problem)

        watch = Watch(job, kind, floors, directory / "result",
                      lambda: None if kind == "single" else hosts.call(-1, "net"), fill_checks)
        # A long cell shows how the servers' disk use grows.
        every_cell = job["cells"] + [cell for again in job.get("rereads", ()) for cell in again["cells"]]
        long_cell = any(cell["seconds"] >= floors["long_cell_seconds"] for cell in every_cell)
        sampled = [time.monotonic()]
        unflushed = []

        # Read cells that timed out, and where each continued session began.
        failed_cells = {}
        done_before = {}
        rows_started = set()
        current = {"cell": None, "since": 0.0, "judged": False}

        def judge_activity(result):
            """In the first cell with `FILL_CALLERS` callers: the hosts' memory,
            and each server has a connection for every caller and its workers
            are at work."""
            if not measuring(result):
                return
            finished = done_before.get(result, 0) + len(cells_so_far(result))
            wanted = next((again.get("relocation", job.get("relocation"))
                           for again in job.get("rereads", ())
                           if re.sub(r"-(retry|restart\d+)$", "", result.parent.name)
                           == f"reread-a{again['queues']}"), job.get("relocation"))
            if wanted and result.parent != directory and finished >= wanted["after_cells"]:
                Path(relocation_start_file(job)).touch()
            if current["judged"]:
                return
            # The cells of this session, in order: a reopened one has its own.
            cells = job["rereads"][0]["cells"] if result.parent != directory else job["cells"]
            if finished >= len(cells):
                return
            if current["cell"] != (result, finished):
                current.update(cell=(result, finished), since=time.monotonic())
                return
            if (cells[finished]["concurrency"] < store_trial.FILL_CALLERS
                    or time.monotonic() - current["since"] < floors["activity_after_seconds"]):
                return
            current["judged"] = True
            judge_memory("in the first cell with 64 callers")
            if kind in ("tidehunter", "single"):
                return
            rows = hosts.servers_call("activity")
            receipt["activity_at_c64"] = {"cell": cells[finished]["name"], "servers": rows}
            if problems := store_trial.activity_problems(store, rows, floors["activity"]):
                receipt["activity_marks"] = problems
                print(f"store-trial {job['case_id']}: " + "; ".join(problems), flush=True)

        exported = {}

        def export_cells(result):
            """Send each finished cell to the bucket. A failed upload is recorded
            and tried again; it does not stop the case."""
            found = cells_so_far(result)
            for number in range(exported.get(result, 0), len(found)):
                try:
                    controller.export_cell(job["case_id"], result.parent.name, number,
                                           {"cell": found[number], "fill": watch.fill,
                                            "memory": receipt.get("memory")})
                except Exception as error:
                    receipt.setdefault("cell_export_errors", []).append(repr(error))
                    return
                exported[result] = number + 1

        def raise_client_memory(result):
            """Before the first write cell of a session: the client's scope may
            take the machine, unless the case keeps its normal limit."""
            if job.get("normal_memory"):
                return
            found = hosts.call(-1, "writes_memory")
            if job.get("reopen_scheme") and "off" not in found:
                # A cell that passes it ends, and is marked, before it thrashes.
                found["limit_mib"] = min(found["limit_mib"], REOPENED_CLIENT_LIMIT_MIB)
            if controller.local_mode is None:
                if "off" in found:
                    raise RuntimeError("the client's memory limit cannot be raised")
                subprocess.run(["systemctl", "set-property", "--runtime",
                                client_scope(job, result.parent),
                                f"MemoryMax={found['limit_mib']}M"],
                               check=True, capture_output=True, timeout=60)
            receipt.setdefault("client_memory_raised", {})[result.parent.name] = found
            print(f"store-trial {job['case_id']}: client memory for the writes: {found}", flush=True)

        samples, client_samples, net_samples = {}, {}, {}
        off_cpu_taken = set()

        def sample_net(result, finished):
            taken = net_samples.setdefault(result, [])
            if not taken or taken[-1][0] != finished:
                taken.append((finished, time.time(), [
                    hosts.call(index, "net") for index in (-1, *range(len(hosts.servers)))]))

        def sample_client(result, finished):
            taken = client_samples.setdefault(result, [])
            if not taken or taken[-1][0] != finished:
                taken.append((finished, [hosts.call(
                    -1, "resident", root=controller.config["fleet"]["data_root"],
                    device_only=True)]))

        def sample_resident(result, finished, device_only=False):
            taken = samples.setdefault(result, [])
            if not taken or taken[-1][0] != finished:
                root = str(Path(controller.config["fleet"]["data_root"]) / "cells" / job["case_id"])
                taken.append((finished, [hosts.call(index, "resident", root=root,
                                                    device_only=device_only)
                                         for index in range(len(hosts.servers))]))

        def session_of(result):
            """The session of the job whose client writes to `result`."""
            return next((again for again in job.get("rereads", ())
                         if re.sub(r"-(retry|restart\d+)$", "", result.parent.name)
                         == f"reread-a{again['queues']}"), {})

        def each_row(result):
            """Export finished cells; in the first cell of a session, look at the
            hosts' memory and the stores' unfinished work; in a long cell, at the
            disk use."""
            export_cells(result)
            if measuring(result) and (job.get("net_samples") or session_of(result).get("window_arm")):
                sample_net(result, len(cells_so_far(result)))
            if measuring(result) and session_of(result).get("client_reads"):
                sample_client(result, len(cells_so_far(result)))
            if (result not in off_cpu_taken and measuring(result)
                    and session_of(result).get("off_cpu")):
                off_cpu_taken.add(result)
                # Once per session, in the middle of its first cell.
                receipt.setdefault("off_cpu", {})[result.parent.name] = hosts.call(
                    -1, "off_cpu", delay=5, seconds=1, timeout=300)
            resident = job.get("prove_resident") and not session_of(result).get("diagnostics")
            if measuring(result) and (resident or session_of(result).get("device_reads")):
                sample_resident(result, len(cells_so_far(result)), device_only=not resident)
            judge_activity(result)
            if result not in rows_started and measuring(result):
                rows_started.add(result)
                judge_memory(f"in the first row of {result.parent.name}")
                if kind not in ("tidehunter", "single"):
                    receipt.setdefault("activity_in_first_row", {})[result.parent.name] = (
                        hosts.servers_call("activity"))
                    receipt.setdefault("compaction_in_first_row", {})[result.parent.name] = (
                        hosts.servers_call("compaction"))
            if (long_cell and watch.fill and kind not in ("tidehunter", "single")
                    and time.monotonic() - sampled[-1] >= floors["disk_sample_seconds"]):
                sampled.append(time.monotonic())
                receipt.setdefault("disk_use", []).append(
                    {"seconds": round(sampled[-1] - sampled[0]),
                     "data_bytes": [row["data_bytes"] for row in hosts.servers_call("blobs")]})

        def tick():
            observe_queues()
            watch()
            await_blobs()
            each_row(directory / "result")

        def settle():
            """Wait, for a bounded time, until a server store finishes the work
            its fill left."""
            started = time.monotonic()
            while True:
                states = hosts.servers_call("compaction")
                idle = all(state["idle"] for state in states)
                if idle or time.monotonic() - started >= floors["settle_seconds"]:
                    return {"seconds": round(time.monotonic() - started), "idle": idle,
                            "servers": states}
                controller.guard()
                time.sleep(10)

        if job.get("clients") == 2:
            receipt["placement_mark"] = ("two application machines: the fleet spans one availability "
                                         "domain more than a one-client fleet; the domain of each "
                                         "instance is in placement.json")
            receipt["client_pair_check"] = check_client_pair(
                controller, job, options, directory, api_module.environment(controller.config))
            print(f"store-trial {job['case_id']}: both client machines ran the check cell", flush=True)
        deadline_seconds = fill_deadline_seconds(job)
        config = client_config(job, options, controller.config["source_revision"], deadline_seconds)
        run_client(controller, job, config, directory, deadline_seconds, tick,
                   api_module.environment(controller.config))
        watch()
        judge_memory("at the end of the fill")
        # The client names what it ran in the manifest it writes at its end:
        # the fill's run says it before the long cells start.
        if engine := store_trial.STORES[store].get("engine"):
            manifest = json.loads((directory / "result/manifest.json").read_text())
            running = manifest["backend_info"]["configuration"]
            receipt["engine"] = {name: running.get(name)
                                 for name in store_trial.ENGINE_READ_BACK.values()}
            if wrong := store_trial.engine_differences(
                    {**engine, **job.get("engine_override", {})}, running):
                raise RuntimeError("the engine runs other settings than planned: "
                                   + "; ".join(wrong))
            if wanted := job.get("engine_override", {}).get("index_format"):
                found = running.get("keyshape_index_format")
                receipt["engine"]["keyshape_index_format"] = found
                if found != wanted:
                    raise RuntimeError(f"index format: planned {wanted}, running {found}")
        cells = json.loads((directory / "result/cells.json").read_text())
        planned = [cell["name"] for cell in job["cells"]]
        receipt["cells"] = cells
        receipt["fill"] = watch.fill
        contained = job.get("contained", True)
        if not contained:
            receipt["between_fill_and_rows"] = BETWEEN_FILL_AND_ROWS[kind]
            if scheme := job.get("reopen_scheme"):
                receipt["reopen_scheme"] = scheme
            if kind not in ("tidehunter", "single"):
                receipt["settle"] = settle()
        max_run = None
        if job.get("max_throughput"):
            import store_trial_max
            max_run = store_trial_max.MaxRun(controller, job, hosts, options, directory, api_module,
                                             receipt, judge_memory, raise_client_memory)
            parts = job.get("max_parts", ("reads", "writes"))
            if "reads" in parts:
                max_run.reads()
        worker_scores = {}
        variant_scores = {}
        link_rates, link_settings, stalled_arms, chosen_link = {}, {}, set(), None
        queue_rates = {}
        link_rings = {}

        def data_files():
            """Per owner, the WAL files that hold data."""
            root = str(Path(controller.config["fleet"]["data_root"]) / "cells" / job["case_id"])
            found = [row["files"] for row in hosts.servers_call("wal_files", root=root)]
            if not all(found):
                raise RuntimeError(f"an owner without a WAL file below {root}: {found}")
            return found
        window_cells = {}
        own_settings = job.get("settings_override", {})
        if any(again.get("move") for again in job.get("rereads", ())):
            # Listed before any reopen: each owner's directory holds the fill only.
            receipt["move"] = {"files_before": [oldest_files(found) for found in data_files()],
                               "sessions": 0}
        for again in job.get("rereads", ()):
            if (only := again.get("only_if_stalled")) and only not in stalled_arms:
                continue
            if again.get("fill_head"):
                head = fill_head_keys(job)
                receipt["fill_head_keys"] = head
                again = {**again, "cells": [{**cell, "key_range": [0, head], "read_back_keys": head}
                                            for cell in again["cells"]]}
            if again.get("needs_moved") and (left := sum(map(len, receipt["move"].get(
                    "files_left", receipt["move"]["files_before"])))):
                problem = f"not measured: {left} of the fill's oldest files are left after cleanup"
                receipt.setdefault("reread_errors", {})[str(again["queues"])] = problem
                print(f"store-trial {job['case_id']}: grouped reads after cleanup {problem}", flush=True)
                continue
            if again.get("server_link") == "best-link":
                if "best_link" not in receipt:
                    chosen_link = link_choice(link_rates)
                    receipt["best_link"] = chosen_link
                if chosen_link is None:
                    print(f"store-trial {job['case_id']}: no queueing arm is 10% above the "
                          f"image's: {again['queues']} is not run", flush=True)
                    continue
            if again.get("queue_pick"):
                if "queue_choice" not in receipt:
                    receipt["queue_choice"] = queue_choice(queue_rates)
                    print(f"store-trial {job['case_id']}: read queues {receipt['queue_choice']}",
                          flush=True)
                chosen = receipt["queue_choice"]["chosen"]
                again = {**again, "archive_io_queues": chosen,
                         # A session named by its queue count is named by this one.
                         "queues": chosen if isinstance(again["queues"], int) else again["queues"]}
            if again.get("window_pick"):
                receipt["window"] = job["window"]
                again = {**again, "remote_overrides": {
                    **again.get("remote_overrides", {}),
                    "target_inflight": job["window"]["chosen"]}}
            if (bound := again.get("index_maps")) is not None:
                again = {**again, "remote_overrides": {**again.get("remote_overrides", {}),
                                                       "index": {"max_index_maps": bound}}}
            if again.get("move") and "files_left" in receipt["move"] \
                    and not any(receipt["move"]["files_left"]):
                continue
            path = directory / f"reread-a{again['queues']}"
            if (variant := again.get("server_settings")) is not None:
                if variant == "best-variant":
                    if not variant_scores:
                        raise RuntimeError("no settings variant of the sweep gave a result")
                    name = max(variant_scores, key=lambda found: variant_scores[found][0])
                    variant = variant_scores[name][1]
                    receipt["best_variant"] = name
                job["settings_override"] = {**own_settings, **variant}
                if kind == "aerospike":
                    # Its thread count is dynamic: no restart and no cold start.
                    aerospike_store.apply(hosts.servers, variant, hosts.floors["port_stride"])
                else:
                    # Thread pools are read at start: the server restarts on its data.
                    hosts.servers_call("restart", timeout=600)
                    # Above the 600 s the operation itself waits for the leaders.
                    hosts.call(-1, "cluster", role="pd", timeout=660, restarted=True)
                wrong = [line for row in hosts.servers_call("settings")
                         for line in row["differences"]]
                if wrong:
                    raise RuntimeError("running settings differ from the plan: " + "; ".join(wrong))
                receipt.setdefault("settings_settle", []).append({path.name: settle()})
            if wanted := again.get("server_config"):
                if wanted == "best-workers":
                    wanted = {"workers": max(worker_scores, key=worker_scores.get, default=None)}
                    if wanted["workers"] is None:
                        raise RuntimeError("no worker count of the sweep gave a result")
                receipt["server_config"] = set_server_config(options["nodes"], wanted)
            if again.get("settle"):
                receipt.setdefault("settled_before", {})[path.name] = settle()

            if wanted := again.get("link"):
                for index in (-1, *range(len(hosts.servers))):
                    hosts.call(index, "link", role="link", **wanted)
            try:
                if wanted := again.get("client_link"):
                    receipt.setdefault("client_links", {})[str(again["queues"])] = hosts.call(
                        -1, "link", role="link", **wanted)
                if wanted := again.get("server_link"):
                    if wanted == "best-link":
                        wanted = link_settings[chosen_link]
                        # An arm measured with a client ring of its own carries
                        # it into the matrix.
                        if ring := link_rings.get(chosen_link):
                            receipt.setdefault("client_links", {})["matrix"] = hosts.call(
                                -1, "link", role="link", **ring)
                    rows = [hosts.call(index, "link", role="link", **wanted)
                            for index in range(len(hosts.servers))]
                    if controller.local_mode is None and any("skipped" in row for row in rows):
                        raise RuntimeError(f"no data interface for the server settings: {rows}")
                    receipt.setdefault("server_link", {})[path.name] = rows
            except RuntimeError as error:
                if "link_arm" not in again:
                    raise
                # An arm whose queueing the hosts refuse is not run.
                receipt.setdefault("reread_errors", {})[str(again["queues"])] = str(error)[:2000]
                print(f"store-trial {job['case_id']}: arm not run: {error}", flush=True)
                if wanted := again.get("client_link_after"):
                    hosts.call(-1, "link", role="link", **wanted)
                continue

            # The directory each session ran in, in order: a refused reopen and a
            # timed-out cell go on in another one, and the counters are there.
            ran = []

            def session(plan, path):
                job_here = job
                if "client_cpus" in again:
                    job_here = {**job, "client_cpus": again["client_cpus"]}
                if (memory := again.get("client_memory")) is not None:
                    found = hosts.call(-1, "writes_memory",
                                       **{key: memory[key] for key in ("release_mib",) if key in memory})
                    if controller.local_mode is None and "off" in found:
                        raise RuntimeError("the client's memory cannot be changed")
                    limit = memory.get("limit_mib", found.get("limit_mib", job["coordinator_memory_mib"]))
                    job_here = {**job_here, "coordinator_memory_mib": limit}
                    receipt.setdefault("client_memory", {})[path.name] = {**found, "set_mib": limit}
                if kind == "tidehunter":
                    # Queue pairs need contiguous memory on the owners.
                    hosts.servers_call("compact")
                environment = api_module.environment(controller.config)
                ran.append(path)
                try:
                    return reread(controller, job_here, plan, options, floors, path, environment,
                                  each_row, raise_client_memory)
                except RuntimeError as error:
                    if not (kind == "tidehunter" and (why := ended_before_a_cell(path, REOPEN_RETRIED))):
                        raise
                    receipt.setdefault("reopen_retried", []).append(f"{path.name}: {why}: {error}")
                    print(f"store-trial {job['case_id']}: {path.name}: {why}, trying once more",
                          flush=True)
                    path = path.with_name(path.name + "-retry")
                    hosts.servers_call("compact")
                    ran.append(path)
                    return reread(controller, job_here, plan, options, floors, path, environment,
                                  each_row, raise_client_memory)

            def idle_disks():
                return drain_writes(
                    controller, hosts,
                    lambda _: [DRAIN_BEFORE_BYTES_PER_SECOND] * len(hosts.servers), 3,
                    DRAIN_INTERVAL_SECONDS, DRAIN_CAP_SECONDS)

            # What the SSDs wrote for this session's cells: from idle to idle.
            drained = idle_disks() if again.get("drain") else None

            def run():
                return read_past_timeouts(session, again, path, failed_cells, done_before)

            # A batched-write cell of its own may end at its memory limit.
            found, error = (contained_reread(run, path) if contained or again.get("unverified")
                            else (run(), None))
            if error:
                receipt.setdefault("reread_errors", {})[str(again["queues"])] = error
                print(f"store-trial {job['case_id']}: reread failed: {error}", flush=True)
            if drained:
                after = idle_disks()
                receipt.setdefault("drained", {})[path.name] = {
                    "before": drained, "after": after,
                    "server_written_bytes": [
                        written_bytes(new) - written_bytes(old) for old, new in
                        zip(drained["samples"][-1]["servers"], after["samples"][-1]["servers"])]}
            if again.get("settle"):
                # What the step left behind: compaction state and write stalls.
                receipt.setdefault("compaction_after", {})[path.name] = hosts.servers_call("compaction")
            if count := again.get("client_cpus", job.get("client_cpus")):
                found = [{**cell, "client_cpus": count} for cell in found]
            samples_of = []
            if net_samples and found:
                result = list(net_samples)[-1]
                sample_net(result, len(cells_so_far(result)))
                samples_of = net_samples.pop(result)
                receipt.setdefault("cell_net", {}).update(cell_net(
                    samples_of, [cell["name"] for cell in found],
                    [hosts.coordinator, *hosts.servers]))
            if window := again.get("window_arm"):
                run_path = ran[-1]
                used = run_path / "config.json"
                # Once more before the next reopen: the record is nowhere else
                # until the case ends. A session too broken to describe must not
                # end the case either.
                for attempt in (1, 2):
                    try:
                        config = json.loads(used.read_text()) if used.is_file() else None
                        controller.export_cell(job["case_id"], run_path.name, 10_000,
                                               arm_record(window, config, run_path, found, samples_of))
                        break
                    except Exception as error:
                        receipt.setdefault("cell_export_errors", []).append(repr(error))
            if failed := sorted({cell["arm_check_failed"] for cell in found
                                 if "arm_check_failed" in cell}):
                receipt.setdefault("reread_errors", {})[str(again["queues"])] = "; ".join(failed)
            if over := over_plan_at_start(receipt.get("memory_over_plan", {}), path.name):
                # A store with more memory than planned read what the others
                # have to fetch from the device: the block's rows do not count.
                receipt.setdefault("reread_errors", {})[str(again["queues"])] = (
                    "the store held more than its plan: " + "; ".join(over))
                found = [{**cell, "memory_over_plan": True} for cell in found]
            if job.get("prove_resident") and found and "diagnostics" not in again:
                # The session whose cells these are: a retry has its own directory.
                result = list(samples)[-1] if samples else None
                if result is not None:
                    sample_resident(result, len(cells_so_far(result)))
                    receipt.setdefault("resident_samples", {})[result.parent.name] = samples[result]
                    rows = resident_cells(samples.pop(result), [cell["name"] for cell in found],
                                          job["keys"] * (job["value_size"] + store_trial.KEY_BYTES)
                                          // SERVER_HOSTS)
                else:
                    rows = {cell["name"]: {"marked": True, "reason": "never sampled"} for cell in found}
                receipt.setdefault("resident_cells", {}).update(rows)
                if marked := sorted(name for name, row in rows.items() if row["marked"]):
                    print(f"store-trial {job['case_id']}: not served from the page cache: "
                          + ", ".join(marked), flush=True)
            if again.get("device_reads") and samples:
                result = list(samples)[-1]
                sample_resident(result, len(cells_so_far(result)), device_only=True)
                receipt.setdefault("device_reads", {}).update(
                    device_reads(samples.pop(result), [cell["name"] for cell in found]))
            cells += found
            planned += [cell["name"] for cell in found]
            sound = not (over or failed)
            if again.get("move"):
                left = [sorted(set(old) & set(new)) for old, new
                        in zip(receipt["move"]["files_before"], data_files())]
                receipt["move"].update(files_left=left, sessions=receipt["move"]["sessions"] + 1)
                print(f"store-trial {job['case_id']}: {sum(map(len, left))} of the fill's oldest "
                      f"files left after {again['queues']}: {left}", flush=True)
            if again.get("relocation") and (metrics := ran[-1] / "result/live.prom").is_file():
                # The counter starts at zero in every session.
                receipt.setdefault("relocation_steps", {})[path.name] = next(
                    (int(line.split()[1]) for line in metrics.read_text().splitlines()
                     if line.startswith("relocation_stripes ")), None)
            if window and sound:
                window_cells.setdefault(window, []).extend(found)
            if job.get("worker_sweep") and isinstance(again.get("server_config"), dict) and found and sound:
                worker_scores[again["server_config"]["workers"]] = geometric_mean(
                    cell["succeeded"] * 1e9 / cell["exposure_ns"]
                    for cell in found if cell.get("exposure_ns"))
                receipt["worker_scores"] = worker_scores
            if again.get("client_reads") and client_samples:
                result = list(client_samples)[-1]
                sample_client(result, len(cells_so_far(result)))
                receipt.setdefault("client_device_reads", {}).update(
                    device_reads(client_samples.pop(result), [cell["name"] for cell in found]))
            if "index_maps" in again:
                found_metrics = ran[-1] / "result/live.prom"
                receipt.setdefault("index_lookups", {})[str(again["queues"])] = [
                    line for line in (found_metrics.read_text().splitlines()
                                      if found_metrics.is_file() else ())
                    if line.startswith(("lookup_mcs_count", "wal_mmap_bytes"))]
            if wanted := again.get("client_link_after"):
                hosts.call(-1, "link", role="link", **wanted)
            if "queue_arm" in again and found and sound:
                count = again["queue_arm"]
                queue_rates[count] = rates_by_cell(found, f"q{count}")
                receipt.setdefault("queue_rates", {})[count] = queue_rates[count]
            if "link_arm" in again and found and sound:
                arm = again["link_arm"]
                link_rates[arm], link_settings[arm] = rates_by_cell(found, arm), again["server_link"]
                link_rings[arm] = again.get("client_link")
                if stalled(found):
                    stalled_arms.add(arm)
                receipt["link_rates"] = link_rates
                receipt["stalled_arms"] = sorted(stalled_arms)
            if "variant" in again and found and sound:
                variant_scores[again["variant"]] = (geometric_mean(
                    cell["succeeded"] * 1e9 / cell["exposure_ns"]
                    for cell in found if cell.get("exposure_ns")), again["server_settings"])
                receipt["variant_scores"] = {name: score for name, (score, _) in variant_scores.items()}
        # Picked from whatever arms ran, for this case's export and a later case.
        if window_cells:
            receipt["window"] = window_choice(window_cells)
            print(f"store-trial {job['case_id']}: write window {receipt['window']['chosen']} "
                  f"of {receipt['window'].get('gains')} {receipt['window'].get('error', '')}",
                  flush=True)
            for path_of in (directory / "window-choice.json",
                            controller.root / "window-choice.json"):
                path_of.write_text(json.dumps(receipt["window"]))
        if max_run and "writes" in parts:
            max_run.writes()
        if seconds := job.get("hold_seconds"):
            receipt["held_seconds"] = hold_open(directory / "release", seconds)
        receipt["time_inside_calls"] = {cell["name"]: store_trial.time_inside_calls(cell)
                                        for cell in cells if cell.get("exposure_ns")}
        receipt["client_limited"] = {cell["name"]: share for cell in cells
                                     if (share := store_trial.client_limited(cell, floors)) is not None}
        judge_memory("at the end")
        receipt["below_rate_floor"] = {cell["name"]: rate for cell in cells
                                       if (rate := store_trial.below_floor(cell, floors)) is not None}
        problems = []
        if failed_cells:
            receipt["failed_cells"] = failed_cells
        missing = [name for name in planned
                   if name not in receipt["time_inside_calls"] and name not in failed_cells]
        if missing:
            problems.append("cells without a result: " + ", ".join(missing))
        if watch.fill is None:
            problems.append("the fill was never judged")
        if kind not in ("tidehunter", "single"):
            deadline = time.monotonic() + floors["blob_wait_seconds"]
            while True:
                blobs = [row["blob_bytes"] for row in hosts.servers_call("blobs")]
                problem = store_trial.blob_problem(store, blobs, job["value_size"])
                if (not problem or not store_trial.separates_values(store, job["value_size"])
                        or time.monotonic() > deadline):
                    break
                controller.guard()
                time.sleep(floors["disk_sample_seconds"])
            receipt["blob_bytes"] = blobs
            if problem:
                problems.append(problem)
        if problems:
            raise RuntimeError("; ".join(problems))
        restart = job.get("restart_test")
        ladders = max_run and job.get("ladders")
        if restart or ladders:
            # A server that does not come back must not take the results with it.
            try:
                controller.export_cell(job["case_id"], "before-restart", 0,
                                       {"max_throughput": receipt.get("max_throughput"),
                                        "cells": receipt.get("cells")})
            except Exception as error:  # noqa: BLE001 - the receipt holds them too
                receipt.setdefault("cell_export_errors", []).append(repr(error))
        if job.get("default_rewrite"):
            import store_trial_rewrite

            def overwrite(cells, check):
                def tick(result):
                    check()
                    each_row(result)

                return reread(controller, job,
                              {"queues": "rewrite", "cells": cells, "unverified": True,
                               "archive_io_queues": None},
                              options, floors, directory / "reread-arewrite",
                              api_module.environment(controller.config), tick,
                              raise_client_memory)

            if not store_trial_rewrite.run(controller, job, hosts, options, directory, api_module,
                                           receipt, overwrite) and restart:
                restart = None
                receipt["restart_test"] = {"status": "INCOMPLETE: not run",
                                           "skipped": "a server did not survive the default rewrite"}
        ladder_run, ladder_failure = None, None
        if ladders:

            def pending_check():
                """The faster of `max_pending_batches` 128 and 512, by writes at
                512 to 64 callers; one off-CPU sample under each."""
                found = {}
                for pending in store_trial_max.PENDING_CHECK:
                    again = store_trial_max.check_session(pending)
                    sampled = []

                    def tick(result, name=again["queues"]):
                        if not sampled and measuring(result):
                            sampled.append(name)
                            receipt.setdefault("off_cpu", {})[name] = hosts.call(
                                -1, "off_cpu", delay=5, seconds=1, timeout=300)
                        each_row(result)

                    found[pending] = reread(controller, job, again, options, floors,
                                            directory / f"reread-a{again['queues']}",
                                            api_module.environment(controller.config), tick,
                                            raise_client_memory)
                scores = {pending: geometric_mean(
                    cell["succeeded"] * 1e9 / cell["exposure_ns"]
                    for cell in rows if cell.get("exposure_ns")) for pending, rows in found.items()}
                chosen = max(scores, key=scores.get)
                receipt["pending_check"] = {"puts_per_second_geometric_mean": scores,
                                            "chosen": chosen, "cells": found}
                controller.export_cell(job["case_id"], "pending-check", 0, receipt["pending_check"])
                return chosen

            ladder_run, ladder_failure = store_trial_max.ladder_run(
                controller, job, hosts, options, directory, api_module, receipt, judge_memory,
                raise_client_memory, pending_check)
        if restart:
            import store_trial_restart
            settings = job.get("max_throughput")
            store_trial_restart.run(
                controller, job, hosts,
                final_options(options, settings) if isinstance(settings, dict) else options,
                directory, api_module, receipt)
        if max_run:
            max_run.verdict()
        if ladder_failure:
            raise ladder_failure
        if ladder_run:
            ladder_run.verdict()
        receipt["status"] = "completed"
    except BaseException as error:
        failure = error
        receipt["error"] = f"{type(error).__name__}: {error}"[:4000]
        if kind not in ("tidehunter", "single"):
            # Before the servers go: without this a failure teaches nothing.
            for index in range(SERVER_HOSTS):
                try:
                    hosts.call(index, "diagnose", timeout=300)
                except BaseException as cause:  # noqa: BLE001 - kept with the case
                    receipt.setdefault("diagnose_errors", []).append(
                        f"host {index + 1}: {cause}"[:400])
        if controller.local_mode is None and not (controller.root / "campaign-stop").is_file():
            receipt["evidence_wait_seconds"] = hold_open(directory / "release",
                                                         floors["evidence_wait_seconds"])
    finally:
        teardown = []
        if kind in ("tidehunter", "single"):
            for index, _ in memory_shares(job, kind):
                try:
                    hosts.call(index, "release", timeout=900)
                except BaseException as error:  # noqa: BLE001 - kept with the case
                    teardown.append(f"release on host {index + 1}: {error}")
        try:
            if kind == "tidehunter":
                controller.stop_tide()
            elif kind == "single":
                shutil.rmtree(single, ignore_errors=True)
            else:
                for index in range(SERVER_HOSTS):
                    teardown.append(hosts.call(index, "stop", timeout=900, export=True))
                if kind == "tikv":
                    teardown.append(hosts.call(-1, "stop", role="pd", timeout=300, export=True))
        except Exception as error:
            found = f"{type(error).__name__}: {error}"[:2000]
            last = next((name for name in ("restart_test", "default_rewrite")
                         if name in receipt), None)
            if failure is None and last and receipt["status"] == "completed":
                # Only the stop after the last tests failed: the cells were
                # checked before them. The controller still keeps the owners' data.
                receipt[last]["teardown_error"] = found
                print(f"store-trial {job['case_id']}: restart: teardown failed: {found}",
                      flush=True)
            else:
                receipt["teardown_error"] = found
                failure = failure or error
        for name in ("config.json", "result/cells.json", "result/summary.json"):
            if (directory / name).is_file():
                receipt["artifacts_sha256"][name] = hashlib.sha256((directory / name).read_bytes()).hexdigest()
        (directory / "receipt.json").write_text(json.dumps(receipt, indent=2, sort_keys=True))
    if failure is not None:
        if isinstance(failure, (api_module.SafetyError, api_module.InfrastructureError)):
            raise failure
        raise RuntimeError(receipt["error"]) from failure
    return receipt
