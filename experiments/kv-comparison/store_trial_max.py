"""Maximum throughput: callers are added until each load's rate stops rising, so
that the test client no longer sets the limit.

The case runs on one application machine (z4m-highmem-48, all its processors).
A client-server store is driven by eight `kv-research` processes on it. Each has
at most 64 callers and keeps the matrix's 64 connections to every server, so no
caller waits for a connection. TideHunter's index lives in its client: one
process.

One session plans every cell of its loads; at the processes' cell gate the ones
`wanted` does not ask for are skipped, and the rest start in all processes at
once. All reads are measured before any write. The result is `report`, the rule
is `RULE`, fixed here before the first result.
"""
import json
import queue
import shlex
import subprocess
import sys
import threading
import time
from dataclasses import dataclass, replace
from pathlib import Path

import store_trial
import store_trial_case
import two_clients


@dataclass(frozen=True)
class Load:
    name: str
    operation: str  # "read" or "write"
    batch: int | None
    group: int | None
    callers: tuple  # total callers of the steps, ascending


SINGLE_CALLERS = (32, 64, 128, 256, 512)
BATCH_CALLERS = (8, 16, 32, 64, 128)
LOADS = (
    Load("get1", "read", None, None, SINGLE_CALLERS),
    Load("get16", "read", 16, None, BATCH_CALLERS),
    # Sixteen neighbours of one batch of the fill: written together.
    Load("group16", "read", 16, store_trial.GROUP_KEYS, BATCH_CALLERS),
    Load("put1", "write", None, None, SINGLE_CALLERS),
)


@dataclass(frozen=True)
class Fixed:
    """A load run `FIXED_REPEATS` times as it is, without a search."""
    name: str
    operation: str  # "read", "write" or "mixed" (half of each)
    callers: int  # total
    zipf: float | None = None
    # Offered rate: the share `share` of the maximum of the load `of`, or `rate`
    # calls per second where that is well below this store's maximum.
    of: str | None = None
    share: float | None = None
    rate: int | None = None


ZIPF_EXPONENT = 0.99
# Callers of an offered rate: the most the maximum's ladder reaches, so that a
# caller is seldom still busy when its next call is planned.
LATENCY_CALLERS = 512
SHARES = (("p50", 0.5), ("p80", 0.8))
# One rate for every store: a share of each store's own maximum is another load
# for each.
COMMON_RATES = {"get1": 200_000, "put1": 80_000}
COMMON_BELOW = 0.95
# An offered rate is sustained when at least this share of it was achieved.
SUSTAINED = 0.98


def _latency(of, operation):
    return (tuple(Fixed(f"lat-{of}-{tag}", operation, LATENCY_CALLERS, of=of, share=share)
                  for tag, share in SHARES)
            + (Fixed(f"lat-{of}-common", operation, LATENCY_CALLERS, of=of,
                     rate=COMMON_RATES[of]),))


FIXED = (Fixed("zipf-get1", "read", 64, zipf=ZIPF_EXPONENT),
         *_latency("get1", "read"),
         Fixed("zipf-mixed", "mixed", 64, zipf=ZIPF_EXPONENT),
         *_latency("put1", "write"))
FIXED_SECONDS = 60
FIXED_REPEATS = 2
# The kinds of call a cell may hold, as its mix and histograms name them.
OPERATIONS = ("read", "get_many", "put", "put_batch")
NOTES = (
    "latency at an offered rate: the calls are planned at the rate across the callers (512, each a "
    "thread with its own share, as wrk2); a caller starts a call at its planned time, or at once "
    "when its previous call ran past it, and the latency is counted from the planned time",
    "one application machine; a client-server store has eight client processes on it, TideHunter "
    "one. Gbit/s are those of the network interfaces, which count no RDMA on the cloud hosts: the "
    "payload is beside them",
)


def zipf_note(kind):
    """Where the hot keys of the Zipfian loads are."""
    # TideHunter keeps one write batch on one owner (FAIRNESS-AUDIT-2026-12-25).
    placed = ("TideHunter places a batch of the fill on one owner, so the 64 hottest keys, about "
              "23% of the Zipfian calls, are on one server (see server_load)"
              if kind == "tidehunter" else
              "each key is placed by its own hash, so the hot keys are spread over the servers")
    return (f"Zipfian {ZIPF_EXPONENT}: rank is the key id, so the hot keys are the ids written "
            f"first in the fill, in batches of 64 consecutive ids; {placed}")
SECONDS = 30
# A doubling of the callers that brings less than this counts as flat.
GAIN = 1.05
FLAT_STEPS = 2
# A step whose processes did not share a window is run once more.
SEARCH_TRIES = 2
REPEATS = 3
REPEAT_TRIES = 5
MAX_REPEAT_ERRORS = 2
MIN_OVERLAP = 0.95
# A machine, core or device above this share of the window is full; a network
# interface from 90% of its rated speed.
FULL = 0.90
RULE = (f"per load, {SECONDS} s steps of rising total callers until two doublings in a row bring "
        f"less than {GAIN - 1:.0%}, a step fails, or the ladder ends; a step whose client processes "
        f"overlap less than {MIN_OVERLAP:.0%} is run once more; the best step is the highest rate "
        f"of the search (ties: fewer callers); it is run again until {REPEATS} repeats are valid "
        f"(at most {REPEAT_TRIES} tries); the maximum is the median of those {REPEATS}. A call "
        f"that fails, times out, is rejected or returns a wrong value makes its cell unusable. "
        f"The maximum is marked 'client still full' when a client machine was above {FULL:.0%} "
        f"CPU on average over the repeats. The Zipfian loads and the latency at offered rates "
        f"({', '.join(f'{share:.0%}' for _, share in SHARES)} of the store's own maximum and one "
        f"common rate, run only below {COMMON_BELOW:.0%} of that maximum) are {FIXED_REPEATS} "
        f"runs of {FIXED_SECONDS} s each")

# Client processes of a client-server store, 64 callers each at the widest step.
PROCESSES = 8
CALLERS_PER_PROCESS = 64
# z4m-highmem-48 (application) and z4m-highmem-16 (storage);
# `server_nic_gbit` of a job's settings overrides the latter.
CLIENT_NIC_GBIT = 100
NIC_GBIT = 32
MAX_SESSIONS = 6
# How long the other processes get to reach their gate after one failed.
FAILURE_GRACE_SECONDS = 90
# Beyond a cell's seconds, for its drain and the collection of its results.
CELL_DRAIN_SECONDS = 240
LOG_NAME = "client.log"


class CaseError(RuntimeError):
    """A wrong value, a failed read-back or a server about to run out of memory:
    the case fails."""


def cell_name(load, callers, kind, number):
    """`kind` "s": a step of the search; "r": a repeat of the best step."""
    return f"max-{load.name}-c{callers}-{kind}{number}"


def cell_of(load, callers, seconds, name):
    cell = {**store_trial._cell(load.operation, callers, seconds, batch=load.batch), "name": name}
    if load.group:
        cell["group"] = load.group
    return cell


def fixed_cell(fixed, seconds, name):
    cell = {**store_trial._cell(fixed.operation, fixed.callers, seconds), "name": name}
    if fixed.zipf:
        cell["distribution"] = {"zipf": {"exponent": fixed.zipf}}
    if fixed.of:
        # The gate gives the rate, which the maximum decides.
        cell["offered_ops_per_second"] = 1.0
    return cell


def plan(loads, seconds, fixed=(), fixed_seconds=FIXED_SECONDS, repeats=FIXED_REPEATS):
    """Every cell a session of `loads` and `fixed` may run, in gate order, and
    per name its `(load, callers, kind, number)`, or `(fixed, number)`."""
    cells, table = [], {}
    for load in loads:
        for kind, tries in (("s", SEARCH_TRIES), ("r", REPEAT_TRIES)):
            for callers in load.callers:
                for number in range(1, tries + 1):
                    name = cell_name(load, callers, kind, number)
                    cells.append(cell_of(load, callers, seconds, name))
                    table[name] = (load, callers, kind, number)
    for number in range(1, repeats + 1):
        for found in fixed:
            name = f"max-{found.name}-r{number}"
            cells.append(fixed_cell(found, fixed_seconds, name))
            table[name] = (found, number)
    return cells, table


def load_named(name):
    return next(load for load in LOADS if load.name == name)


def offered_rate(fixed, records):
    """`(calls per second, None)` of a load with an offered rate, or `(None,
    why it is not run)`. `records` are all loads' records by name."""
    maximum = summarize(load_named(fixed.of), records[fixed.of]).get("calls_per_second")
    if maximum is None:
        return None, f"no maximum of {fixed.of}"
    if fixed.rate is None:
        return fixed.share * maximum, None
    if fixed.rate > COMMON_BELOW * maximum:
        return None, (f"{fixed.rate} calls/s are above {COMMON_BELOW:.0%} of this store's "
                      f"maximum of {maximum:.0f}")
    return float(fixed.rate), None


def fixed_pending(fixed, records, repeats=FIXED_REPEATS):
    """Whether `fixed` has a run left that a later session could make."""
    if len(records[fixed.name]) >= repeats:
        return False
    if not fixed.of or wanted(load_named(fixed.of), records[fixed.of]):
        return True
    return offered_rate(fixed, records)[0] is not None


def summarize_fixed(fixed, records):
    """What the runs of `fixed` gave: rates and latencies, or why there is none."""
    runs = records[fixed.name]
    valid = [found for found in runs if found["status"] == "valid"]
    result = {"cells": [found["name"] for found in runs],
              "statuses": [found["status"] for found in runs]}
    if fixed.of:
        rate, reason = offered_rate(fixed, records)
        if reason:
            return {**result, "no_result": reason}
        result["offered_calls_per_second"] = rate
    if not valid:
        return {**result, "no_result": "no valid run"}
    result["calls_per_second"] = [found["rate"] for found in valid]
    # Calls the server refused as busy, retried within their latency.
    result["refused_retries"] = [found["refused_retries"] for found in valid]
    if fixed.of:
        # Callers that fell behind made the rate lower than offered: the latency
        # is then that of an overloaded store or client.
        result["sustained"] = all(found["rate"] >= SUSTAINED * rate for found in valid)
    result["latency"] = {
        operation: {key: [found["latency"][operation][key] for found in valid]
                    for key in valid[0]["latency"][operation]}
        for operation in valid[0]["latency"]}
    result["full"] = sorted({line for found in valid for line in found["full"]})
    if fixed.zipf:
        # Per server, per run: a hot server shows here.
        result["server_load"] = [
            [{key: server.get(key) for key in ("cpu_busy", "cores_full", "disk_read_bytes_s",
                                               "net_tx_bytes_s")}
             for server in found["servers"]]
            for found in valid]
    return result


def best(records):
    """The search step with the highest rate, of equal ones the fewest callers."""
    valid = [found for found in records if found["kind"] == "s" and found["status"] == "valid"]
    return min(valid, key=lambda found: (-found["rate"], found["callers"]), default=None)


def wanted(load, records):
    """The name of the next cell of `load` to measure, or None when it is done."""
    flat, previous = 0, None
    for callers in load.callers:
        tries = [found for found in records
                 if found["kind"] == "s" and found["callers"] == callers]
        found = next((each for each in tries if each["status"] == "valid"), None)
        if found is None:
            # An error ends the search; so do steps that never shared a window.
            if (all(each["status"] != "error" for each in tries)
                    and len(tries) < SEARCH_TRIES):
                return cell_name(load, callers, "s", len(tries) + 1)
            break
        if previous is not None:
            flat = flat + 1 if found["rate"] < GAIN * previous else 0
        previous = found["rate"]
        if flat == FLAT_STEPS:
            break
    top = best(records)
    if top is None:
        return None
    repeats = [found for found in records
               if found["kind"] == "r" and found["callers"] == top["callers"]]
    statuses = [found["status"] for found in repeats]
    if (statuses.count("valid") >= REPEATS or len(repeats) >= REPEAT_TRIES
            or statuses.count("error") >= MAX_REPEAT_ERRORS):
        return None
    return cell_name(load, top["callers"], "r", len(repeats) + 1)


def summarize(load, records):
    """What `load` gave: the steps of the search and the maximum or why there is
    none."""
    top = best(records)
    result = {"search": [{"callers": found["callers"], "calls_per_second": found.get("rate"),
                          "status": found["status"]}
                         for found in records if found["kind"] == "s"]}
    if top is None:
        return {**result, "no_maximum": "no step of the search gave a valid result"}
    repeats = [found for found in records if found["kind"] == "r"
               and found["callers"] == top["callers"] and found["status"] == "valid"][:REPEATS]
    if len(repeats) < REPEATS:
        return {**result, "no_maximum": f"{len(repeats)} valid repeats of {REPEATS} at "
                                        f"{top['callers']} callers"}
    median = sorted(repeats, key=lambda found: found["rate"])[REPEATS // 2]
    last = [found for found in result["search"] if found["status"] == "valid"]
    # The ladder ended while the rate still rose: the maximum may be higher.
    still_rising = (top["callers"] == load.callers[-1] and len(last) > 1
                    and last[-1]["calls_per_second"] >= GAIN * last[-2]["calls_per_second"])
    busy = [found["client"]["host"]["cpu_busy"] for found in repeats
            if "cpu_busy" in found["client"].get("host", {})]
    return {**result, "callers": top["callers"], "calls_per_second": median["rate"],
            "values_per_second": median["rate"] * median["keys_per_call"],
            "median_cell": median["name"], "repeats": [found["name"] for found in repeats],
            "still_rising_at_last_step": still_rising,
            "client_cpu_busy": sum(busy) / len(busy) if busy else None,
            # Unknown without a sample of the client machine in every repeat.
            "client_still_full": (None if len(busy) < REPEATS else sum(busy) / REPEATS > FULL),
            "full": sorted({line for found in repeats for line in found["full"]})}


def overlap(parts):
    """The share of the time from the first start to the last end in which every
    process was measuring."""
    spans = [(part["started_unix_s"], part["started_unix_s"] + part["exposure_ns"] / 1e9)
             for part in parts]
    whole = max(end for _, end in spans) - min(start for start, _ in spans)
    shared = min(end for _, end in spans) - max(start for start, _ in spans)
    return max(0.0, shared) / whole if whole > 0 else 0.0


def full_resources(record, server_nic_gbit):
    """What was full in the cell, by name; empty when nothing measured was."""
    found = []
    sides = ([("client", record["client"].get("host", {}), CLIENT_NIC_GBIT)]
             + [(f"server {number + 1}", server, server_nic_gbit)
                for number, server in enumerate(record["servers"])])
    for who, row, gbit in sides:
        if row.get("cpu_busy", 0) > FULL:
            found.append(f"{who} CPU")
        elif row.get("cores_full"):
            found.append(f"{who}: {row['cores_full']} of {row['cpus']} cores")
        if who.startswith("server") and row.get("disk_busy", 0) > FULL:
            found.append(f"{who} SSD busy")
        for way in ("rx", "tx"):
            moved = max(row.get(f"net_{way}_bytes_s", 0), row.get(f"rdma_{way}_bytes_s", 0))
            if gbit and moved * 8 >= FULL * gbit * 1e9:
                found.append(f"{who} network {way}")
    return found


def percentiles(histogram):
    return {"p50_ns": two_clients.quantile(histogram, 50, 100),
            "p99_ns": two_clients.quantile(histogram, 99, 100),
            "p999_ns": two_clients.quantile(histogram, 999, 1000),
            "max_ns": histogram["max_ns"]}


def gbit_rates(record):
    """The network of the cell by its sample: into and out of the client, and
    out of every server."""
    def gbit(row, way):
        moved = max(row.get(f"net_{way}_bytes_s", 0), row.get(f"rdma_{way}_bytes_s", 0))
        return round(moved * 8 / 1e9, 3) if f"net_{way}_bytes_s" in row else None

    host = record["client"].get("host", {})
    return {"client_in_gbit_s": gbit(host, "rx"), "client_out_gbit_s": gbit(host, "tx"),
            "server_out_gbit_s": [gbit(server, "tx") for server in record["servers"]]}


def measure(parts, value_size):
    """The record of one cell from its processes' `cells.json` entries."""
    merged = two_clients.merge_cell(parts)
    for key in ("distribution", "offered_ops_per_second"):
        if key in parts[0]:
            merged[key] = parts[0][key]
    offered = "offered_ops_per_second" in merged
    if offered:
        merged["offered_ops_per_second"] = sum(part["offered_ops_per_second"] for part in parts)
    operations = [name for name in OPERATIONS if merged["mix"].get(name)]
    keys_per_call = merged["batch_size"] if operations[0] in ("get_many", "put_batch") else 1
    record = {"keys_per_call": keys_per_call,
              "errors": merged.get("errors_or_wrong_values", 0),
              "timeouts": merged.get("timeouts_or_unknown_mutations", 0),
              "rejected": merged.get("rejected", 0),
              "refused_retries": merged.get("refused_retries"),
              "client": {"processes": len(parts)},
              "servers": []}
    if merged.get("error"):
        return {**record, "status": "error", "error": merged["error"]}, merged
    used = [store_trial.client_cores(part) for part in parts]
    record["client"]["process_cores"] = None if None in used else round(sum(used), 2)
    # At an offered rate the latency runs from the planned start of each call.
    kind = "response" if offered else "api"
    latency = {name: percentiles(merged["histograms"][f"{name}.{kind}.success"])
               for name in operations}
    rate = merged["succeeded"] * 1e9 / merged["exposure_ns"]
    shared = overlap(parts)
    record.update(
        rate=rate, values_per_second=rate * keys_per_call, latency=latency,
        **latency[operations[0]], overlap=round(shared, 4),
        payload_gbit_s=rate * keys_per_call * (value_size + store_trial.KEY_BYTES) * 8 / 1e9,
        started_unix_s=max(part["started_unix_s"] for part in parts),
        ended_unix_s=min(part["started_unix_s"] + part["exposure_ns"] / 1e9 for part in parts))
    if offered:
        record["offered_calls_per_second"] = merged["offered_ops_per_second"]
        # From the planned start until a worker began the call.
        for name in operations:
            latency[name]["wait_p99_ns"] = two_clients.quantile(
                merged["histograms"][f"{name}.scheduling.success"], 99, 100)
    else:
        caller_time = sum(part["exposure_ns"] * part["concurrency"] for part in parts)
        record["share_in_calls"] = sum(store_trial.time_inside_calls(part)
                                       * part["exposure_ns"] * part["concurrency"]
                                       for part in parts) / caller_time
    bad = record["errors"] or record["timeouts"] or record["rejected"]
    record["status"] = ("error" if bad else "overlap" if shared < MIN_OVERLAP else "valid")
    return record, merged


def split(config, index, processes):
    """The config of process `index` of `processes`: its share of each cell's
    callers and of the keys it reads back, and its own key stream."""
    part = json.loads(json.dumps(config))
    keys = part["dataset"]["keys"]
    most = max(cell["concurrency"] for cell in part["phases"]["cells"])
    for cell in part["phases"]["cells"]:
        if cell["concurrency"] % processes:
            raise ValueError(f"{cell['name']}: callers do not divide by {processes} processes")
        cell["concurrency"] //= processes
    # The read-back of a session runs with these callers, not with a cell's.
    callers = max(CALLERS_PER_PROCESS, most // processes)
    if processes > 1:
        part["phases"]["key_range"] = [keys * index // processes,
                                       keys * (index + 1) // processes]
    part["execution"].update(concurrency=callers, client_shards=callers,
                             queue_capacity=max(128, 2 * callers), generator_stream=index)
    part["phases"]["cell_gate_stdio"] = True
    return part


class Process:
    """One `kv-research` run behind the cell gate."""

    def __init__(self, machine, config, log, environment, events, index, launch):
        self.machine, self.index = machine, index
        work = shlex.quote(machine.work)
        machine.run(f"rm -rf {work}/result && mkdir -p {work}")
        machine.run(f"cat > {work}/config.json", input=json.dumps(config, indent=2, sort_keys=True))
        exports = "".join(f"{key}={shlex.quote(environment[key])} "
                          for key in two_clients.LIBRARY_VARIABLES if key in environment)
        command = (f"ulimit -n $(ulimit -Hn) && exec env {exports}{shlex.quote(machine.binary)} "
                   f"--config {work}/config.json --output {work}/result")
        self.log = log.open("a")
        self.child = subprocess.Popen([*launch, *machine.argv(command)], stdin=subprocess.PIPE,
                                      stdout=subprocess.PIPE, stderr=self.log, env=environment,
                                      text=True, bufsize=1)
        self.reader = threading.Thread(target=self._drain, args=(events,), daemon=True)
        self.reader.start()

    def _drain(self, events):
        for line in self.child.stdout:
            if line.startswith("cell-ready "):
                events.put((self.index, line.split(" ", 1)[1].strip()))
            else:
                self.log.write(line)
                self.log.flush()

    def answer(self, verb, name):
        try:
            self.child.stdin.write(f"{verb} {name}\n")
            self.child.stdin.flush()
        except (BrokenPipeError, OSError):
            pass  # it ended: the exit code says why

    def entry(self, name):
        """Its `cells.json` entry of the cell `name`, or None."""
        text = self.machine.read("result/cells.json")
        return next((cell for cell in json.loads(text or "[]") if cell["name"] == name), None)

    def stop(self):
        if self.child.poll() is None:
            self.child.kill()
            self.child.wait(timeout=60)
        # A remote run outlives its connection until its next gate; the bracket
        # keeps the pattern from matching the shell that runs it.
        if self.machine.prefix:
            pattern = f"[{self.machine.work[0]}]{self.machine.work[1:]}/config.json"
            self.machine.run(f"pkill -KILL -f {shlex.quote(pattern)}", check=False)
        self.reader.join(timeout=10)
        for stream in (self.child.stdin, self.child.stdout, self.log):
            try:
                stream.close()
            except BrokenPipeError:
                pass  # an answer it never read


class Session:
    """The processes of one run, their gates and their merged live metrics."""

    def __init__(self, machines, configs, directory, environment, launch, tick):
        self.directory, self.tick = directory, tick
        self.events, self.ready, self.processes = queue.Queue(), {}, []
        (directory / "result").mkdir(parents=True, exist_ok=True)
        try:
            for index, (machine, config) in enumerate(zip(machines, configs)):
                log = directory / (LOG_NAME if not index else f"client-p{index}.log")
                (directory / f"config-p{index}.json").write_text(
                    json.dumps(config, indent=2, sort_keys=True))
                self.processes.append(Process(machine, config, log, environment, self.events,
                                              index, launch))
        except BaseException:
            self.close()
            raise

    def _take(self, timeout):
        try:
            index, name = self.events.get(timeout=timeout)
        except queue.Empty:
            return
        self.ready.setdefault(name, set()).add(index)

    def wait(self, name, seconds):
        """Until every process waits at the gate of `name` ("ready"), or, with
        `name` None, has ended well ("finished"); "failed" when one ended badly."""
        end = time.monotonic() + seconds
        failed_at, checked = None, 0.0
        while True:
            self._take(0.2)
            codes = [process.child.poll() for process in self.processes]
            waiting = self.ready.get(name, set())
            if failed_at is None and any(code not in (None, 0) for code in codes):
                failed_at = time.monotonic()
            if failed_at is None:
                if name is not None and len(waiting) == len(self.processes):
                    return "ready"
                if all(code is not None for code in codes):
                    # Ended without reaching the gate of `name`.
                    return "finished" if name is None else "failed"
            elif (all(code is not None or index in waiting for index, code in enumerate(codes))
                    or time.monotonic() - failed_at >= FAILURE_GRACE_SECONDS):
                return "failed"
            if time.monotonic() >= end:
                raise RuntimeError(f"no client reached {name or 'its end'} in {seconds:.0f} s")
            if time.monotonic() - checked >= 5:
                checked = time.monotonic()
                self.live()
                self.tick()

    def live(self):
        """Merge the processes' live metrics where watchers look, and fail on a
        wrong value."""
        texts = [process.machine.read("result/live.prom") or "" for process in self.processes]
        merged = "".join(texts)
        partial = self.directory / "result/live.prom.partial"
        partial.write_text(merged)
        partial.replace(self.directory / "result/live.prom")
        if wrong := store_trial_case.wrong_values(merged):
            raise CaseError(f"{wrong} reads returned a wrong or missing value")

    def answer(self, verb, name):
        for process in self.processes:
            process.answer(verb, name)

    def close(self):
        for process in self.processes:
            process.stop()


class Samples:
    """One window on every machine, taken beside a cell."""

    def __init__(self, hosts, script, start, end):
        self.found, self.threads = {}, []
        request = {"start": start, "end": end}
        for index in range(len(hosts.servers)):
            self._start(("server", index), lambda index=index: hosts.call(
                index, "max_sample", timeout=int(end - time.time()) + 150, **request))
        self._start(("client", 0), lambda: json.loads(subprocess.run(
            [sys.executable, "-B", str(script), json.dumps(request)], check=True,
            capture_output=True, text=True, timeout=int(end - time.time()) + 150).stdout))

    def _start(self, key, call):
        def run():
            try:
                self.found[key] = call()
            except Exception as error:  # noqa: BLE001 - a lost sample marks the cell, no more
                self.found[key] = {"error": f"{type(error).__name__}: {error}"[:300]}

        thread = threading.Thread(target=run, daemon=True)
        thread.start()
        self.threads.append(thread)

    def attach(self, record):
        for thread in self.threads:
            thread.join(timeout=600)
        for (side, number), row in sorted(self.found.items()):
            if "t1" in row and "ended_unix_s" in record:
                # Clocks of one zone: a second of slack.
                if (row["t0"] < record["started_unix_s"] - 1
                        or row["t1"] > record["ended_unix_s"] + 1):
                    row = {"error": "the window left the cell", "t0": row["t0"], "t1": row["t1"]}
            if side == "client":
                record["client"]["host"] = row
            else:
                record["servers"].append(row)


def oom_events(pid):
    """`oom` and `oom_kill` of the cgroup of process `pid`, or None where there
    is none to read: under its memory limit a client may fail one call's
    allocation without a kill."""
    try:
        group = Path(f"/proc/{pid}/cgroup").read_text().split("::", 1)[1].strip()
        fields = Path(f"/sys/fs/cgroup{group}/memory.events").read_text().split()
    except (OSError, IndexError):
        return None
    events = dict(zip(fields[::2], map(int, fields[1::2])))
    return {name: events.get(name) for name in ("oom", "oom_kill")}


class MaxRun:
    """The max-throughput loads of one case: `reads()` before the case's own
    cells, `writes()` after them, which ends with a read of every key."""

    def __init__(self, controller, job, hosts, options, directory, api_module, receipt,
                 judge_memory, before_writes, name="max"):
        settings = job["max_throughput"] if isinstance(job["max_throughput"], dict) else {}
        if settings.keys() & {"seconds", "fixed_seconds", "common_rates"} and "test_limits" not in job:
            raise ValueError("only a rehearsal changes the cells")
        kind = store_trial.STORES[job["store"]]["kind"]
        if job.get("clients", 1) != 1:
            raise ValueError("the loads run on one application machine")
        # TideHunter's client is one process; the single-node engine is in it.
        self.processes = 1 if kind in ("tidehunter", "single") else PROCESSES
        self.controller, self.job, self.hosts, self.options = controller, job, hosts, options
        self.directory, self.api, self.receipt = directory, api_module, receipt
        self.judge_memory, self.before_writes, self.kind = judge_memory, before_writes, kind
        self.seconds = settings.get("seconds", SECONDS)
        # The case's final TideHunter settings, where they are a session's and
        # not the job's.
        self.archive_io_queues = settings.get("archive_io_queues")
        self.remote_overrides = settings.get("remote_overrides")
        self.fixed_seconds = settings.get("fixed_seconds", FIXED_SECONDS)
        common = settings.get("common_rates", COMMON_RATES)
        # A job may run some of the loads only (`hot_key_job`).
        names = settings.get("loads")
        self.loads = tuple(load for load in LOADS if names is None or load.name in names)
        names = settings.get("fixed")
        self.fixed = tuple(replace(found, rate=common[found.of]) if found.rate else found
                           for found in FIXED if names is None or found.name in names)
        self.fixed_repeats = settings.get("fixed_repeats", FIXED_REPEATS)
        self.server_nic_gbit = settings.get("server_nic_gbit", NIC_GBIT)
        self.records = {load.name: [] for load in (*LOADS, *FIXED)}
        self.sessions = 0
        self.exported = 0
        self.name = name
        # The kinds of load this case was asked for, by `reads()` and `writes()`.
        self.asked = set()
        self.report = {"rule": RULE, "notes": [zipf_note(kind), *NOTES], "loads": {}, "fixed": {},
                       "cells": [], "errors": []}
        receipt["max_throughput" if name == "max" else name] = self.report

    def reads(self):
        self.asked.add("read")
        self._guarded(lambda: self._loads(("read",)))

    def writes(self):
        """The loads that write, mixed ones among them."""
        self.asked.add("write")
        self._guarded(self._default_server_link)
        self._guarded(lambda: self._loads(("write", "mixed")))
        self._guarded(self._read_back)

    def verdict(self):
        """Raise where the loads did not deliver: a maximum of every load asked
        for (of a job without searched loads, a run of every fixed one) and,
        after writes, the read of every key. Called after everything else of
        the case has run, so that a failed load costs no other measurement."""
        problems = [f"no maximum of {load.name}" for load in self.loads
                    if load.operation in self.asked
                    and "calls_per_second" not in self.report["loads"].get(load.name, {})]
        if not self.loads:
            problems += [f"no result of {found.name}" for found in self.fixed
                         if "calls_per_second" not in self.report["fixed"].get(found.name, {})]
        if "write" in self.asked and "read_back_after_writes" not in self.report:
            problems.append("no read of every key after the writes")
        if problems:
            raise CaseError("max throughput: " + "; ".join(problems + self.report["errors"])[:2000])

    def _default_server_link(self):
        """The case's `fq` reads leave `fq` on the servers; the loads write with
        the link the loads' reads had."""
        if self.job.get("fq_reads"):
            self.report["server_link_before_writes"] = [
                self.hosts.call(index, "link", role="link", qdisc="default")
                for index in range(len(self.hosts.servers))]

    def _guarded(self, run):
        """A failure of the added loads keeps the case's own cells; wrong data,
        a stop and the campaign's limits end the case."""
        try:
            run()
        except (CaseError, self.api.SafetyError, self.api.InfrastructureError):
            raise
        except Exception as error:  # noqa: BLE001 - kept in the report
            if (self.controller.root / "campaign-stop").is_file():
                raise
            text = f"{type(error).__name__}: {error}"[:2000]
            self.report["errors"].append(text)
            print(f"store-trial {self.job['case_id']}: max throughput: {text}", flush=True)

    def _loads(self, operations):
        """Every load of these operations, in as many sessions as errors need."""
        loads = [load for load in self.loads if load.operation in operations]
        fixed = [found for found in self.fixed if found.operation in operations]
        for _ in range(MAX_SESSIONS):
            pending = [load for load in loads if wanted(load, self.records[load.name])]
            left = [found for found in fixed
                    if fixed_pending(found, self.records, self.fixed_repeats)]
            if not pending and not left:
                break
            self._session(pending, left)
        else:
            self.report["errors"].append(f"gave up after {MAX_SESSIONS} sessions")
        for load in loads:
            found = summarize(load, self.records[load.name])
            self.report["loads"][load.name] = found
            print(f"store-trial {self.job['case_id']}: max {load.name}: "
                  + (found.get("no_maximum") or f"{found['calls_per_second']:.0f} calls/s at "
                                               f"{found['callers']} callers"), flush=True)
        for each in fixed:
            self.report["fixed"][each.name] = summarize_fixed(each, self.records)

    def _config(self, directory, cells):
        """The run of one reopened session: every key is read back, then `cells`."""
        options = store_trial_case.requeued_options(self.options, directory,
                                                    self.archive_io_queues)
        if self.remote_overrides:
            options = store_trial_case.overridden(options, self.remote_overrides)
        keys = self.job["keys"]
        deadline = keys // max(1, self.job["fill_floor_keys_per_second"]) + 3600
        if "default_rewrite" in self.job:
            # Logs are rewritten between cells while the clients wait.
            deadline += 1800
        return store_trial_case.client_config(self.job, options,
                                              self.controller.config["source_revision"],
                                              deadline, cells)

    def _open(self, cells):
        """A new session over `cells`, its directory, processes and machines."""
        self.sessions += 1
        directory = self.directory / f"{self.name}-{self.sessions}"
        directory.mkdir()
        config = self._config(directory, cells)
        machines = [two_clients.Machine([], self.controller.config["binary"], directory / f"p{index}")
                    for index in range(self.processes)]
        launch = []
        if self.kind == "tidehunter":
            # Queue pairs need contiguous memory on the owners.
            self.hosts.servers_call("compact")
        if self.kind in ("tidehunter", "single") and self.controller.local_mode is None:
            # No CPU limit: the maximum is measured on every processor.
            launch = ["systemd-run", "--scope", "--quiet", "--collect",
                      f"--unit={store_trial_case.client_scope(self.job, directory)}",
                      "--property", f"MemoryMax={self.job['coordinator_memory_mib']}M",
                      "--property", "MemorySwapMax=0"]
        session = Session(machines,
                          [split(config, index, self.processes) for index in range(self.processes)],
                          directory, self.api.environment(self.controller.config), launch,
                          self._tick)
        return session, directory, config["limits"]["deadline_seconds"]

    def _tick(self):
        if (self.controller.root / "campaign-stop").is_file():
            raise RuntimeError("campaign stop requested by the operator")
        self.controller.guard()

    def _judge(self, label):
        try:
            self.judge_memory(label)
        except RuntimeError as error:
            raise CaseError(str(error)) from error
        return self.receipt.get("memory_over_plan", {}).get(label, [])

    def _ended_early(self, directory, session):
        """A session that failed before its first cell: the read-back or the
        open."""
        session.live()
        logs = "".join(path.read_text()[-4000:] for path in sorted(directory.glob("client*.log")))
        if "dataset preparation failed" in logs:
            raise CaseError(f"the read-back failed: {logs[-2000:]}")
        raise RuntimeError(f"the clients ended before their first cell: {logs[-2000:]}")

    def _go(self, entry, name):
        """What the gate of `name` is answered: `None` to skip it, else the line's
        rest after `go`, with the calls per second of one process where the cell
        offers a rate."""
        if isinstance(entry[0], Load):
            load = entry[0]
            return name if wanted(load, self.records[load.name]) == name else None
        fixed, number = entry
        if len(self.records[fixed.name]) != number - 1:
            return None
        if not fixed.of:
            return name
        rate, _ = offered_rate(fixed, self.records)
        return None if rate is None else f"{name} {rate / self.processes!r}"

    def _session(self, loads, fixed):
        cells, table = plan(loads, self.seconds, fixed, self.fixed_seconds, self.fixed_repeats)
        session, directory, deadline = self._open(cells)
        script = (Path(self.controller.config["repository_root"])
                  / "experiments/kv-comparison/store_trial_max_sample.py")
        running, samples, merged_cells, over, writing = None, None, [], None, False
        by_name = {cell["name"]: cell for cell in cells}
        try:
            seconds = deadline
            for name in [*table, None]:
                status = session.wait(name, seconds)
                if running is not None:
                    merged_cells.append(self._record(session, directory, running, table[running],
                                                     samples, over))
                    (directory / "result/cells.json").write_text(json.dumps(merged_cells, indent=2))
                    running = None
                if status != "ready":
                    if status == "failed" and samples is None:
                        if self.kind == "tidehunter" and store_trial_case.refused_connect(directory):
                            self.report["errors"].append(f"{directory.name}: reopen refused")
                            return
                        self._ended_early(directory, session)
                    session.live()
                    return
                answer = self._go(table[name], name)
                if answer is None:
                    session.answer("skip", name)
                    continue
                cell = by_name[name]
                if (cell["mix"]["put"] or cell["mix"]["put_batch"]) and not writing:
                    writing = True
                    self._start_writes(directory)
                # Also where the rewrite step itself is skipped: the disks stay.
                if ("default_rewrite" in self.job
                        and (cell["mix"]["put"] or cell["mix"]["put_batch"])):
                    import store_trial_rewrite
                    if not store_trial_rewrite.make_room(
                            self.hosts, self.job,
                            store_trial_rewrite.admin_endpoints(self.options, self.job["backend"]),
                            cell["seconds"], self._tick, self.report):
                        self.report["errors"].append(f"{name}: not run, no room on a server's disk")
                        session.answer("skip", name)
                        continue
                length = cell["seconds"]
                seconds = length + CELL_DRAIN_SECONDS
                lead = max(0.2, length / 10)
                now = time.time()
                first = samples is None
                samples = Samples(self.hosts, script, now + lead, now + length - lead)
                session.answer("go", answer)
                running = name
                if first:
                    over = self._judge(f"in the first row of {directory.name}")
        finally:
            session.close()

    def _start_writes(self, directory):
        """TideHunter's writes take the machine's memory, and relocation runs
        beside them where the case plans it."""
        if self.kind not in ("tidehunter", "single"):
            return
        self.before_writes(directory / "result")
        if self.job.get("relocation"):
            Path(store_trial_case.relocation_start_file(self.job)).touch()

    def _record(self, session, directory, name, entry, samples, over):
        if isinstance(entry[0], Load):
            load, callers, kind, number = entry
        else:
            load, number = entry
            callers, kind = load.callers, "f"
        session.live()
        parts = [process.entry(name) for process in session.processes]
        if None in parts:
            record = {"status": "error", "error": "a client process left no result",
                      "client": {}, "servers": []}
            merged = {"name": name, "error": record["error"]}
        else:
            record, merged = measure(parts, self.job["value_size"])
        record = {"name": name, "load": load.name, "callers": callers, "kind": kind,
                  "number": number, "session": directory.name, **record}
        samples.attach(record)
        record.update(gbit_rates(record))
        record["full"] = full_resources(record, self.server_nic_gbit)
        if over:
            record["memory_over_plan"] = over
        # TideHunter's one client runs in a scope with a memory limit: its
        # counters since the session's start, after every cell.
        if self.kind in ("tidehunter", "single"):
            record["client_oom"] = oom_events(session.processes[0].child.pid)
        self.records[load.name].append(record)
        self.report["cells"].append(record)
        print(f"store-trial {self.job['case_id']}: {name}: {record['status']}"
              + (f", {record['rate']:.0f} calls/s, full: {', '.join(record['full']) or 'nothing'}"
                 if "rate" in record else f", {record.get('error', '')[:300]}")
              + (f", client cgroup {record['client_oom']}" if record.get("client_oom") else ""),
              flush=True)
        try:
            self.controller.export_cell(self.job["case_id"], directory.name, self.exported,
                                        {"cell": merged, "record": record})
        except Exception as error:  # noqa: BLE001 - tried again at the case's end by export
            self.report["errors"].append(f"export of {name}: {error!r}"[:500])
        self.exported += 1
        return merged

    def _read_back(self):
        """Every key once more, split over the processes, after the writes."""
        name = "max-read-back-not-measured"
        cell = {**store_trial._cell("read", self.processes, 1), "name": name}
        session, directory, deadline = self._open([cell])
        try:
            if session.wait(name, deadline) != "ready":
                self._ended_early(directory, session)
            session.answer("go", name)
            if session.wait(None, CELL_DRAIN_SECONDS) != "finished":
                self._ended_early(directory, session)
            session.live()
        finally:
            session.close()
        self.report["read_back_after_writes"] = self.job["keys"]


# Store per case `max-<name>`, and what it needs beside the common fields. The
# settings are those of the 4 KiB matrix.
CASES = {
    "kvrocks": ("kvrocks", {}),
    "kvrocks-blob": ("kvrocks-blob", {"settings_override": {"workers": "128"}}),
    # Its log is never rewritten in any other case: here the default is, before
    # the recovery test, which then replays what a running server would.
    "valkey": ("valkey", {"settings_override": {"processes": "2"}, "default_rewrite": True,
                          "restart_test": {"recover_limit_seconds": 1800},
                          # The NIC of the larger storage machines is not stated.
                          "max_throughput": {"server_nic_gbit": None}}),
    # Filled with single puts as `tikv-two`: its group16 keys were not written
    # in one batch.
    "tikv": ("tikv", {"preload_batch": None, "settings_override": {"server.grpc-concurrency": 12}}),
    "tidehunter": ("tidehunter", {}),
    "tidehunter-tcp": ("tidehunter-tcp", {"client_link": {"nvme_tcp_wq_unbound": True}}),
    "tidehunter-single": ("tidehunter-single", {}),
}
# TideHunter's client is one process. Its cases run the Zipfian loads with the
# other parts, and the ladders and the latency at an offered rate (512 callers)
# as the last part before the recovery test, after everything else is exported.
TIDEHUNTER_PARTS = {
    "max_throughput": {"loads": [], "fixed": [found.name for found in FIXED if found.zipf]},
    "ladders": {"fixed": [found.name for found in FIXED if not found.zipf]}}
# The ladders' `max_pending_batches`: the check at the head of the RDMA case's
# last part picks the faster of these; the TCP case takes that pick.
PENDING_CHECK = (128, 512)
# `mmax-tidehunter-0133`: 604k against 406k puts/s.
TCP_LADDER_PENDING = 512
CHECK_CALLERS = (512, 256, 128, 64)


def check_session(pending):
    """Writes of one client shard per caller under `pending` batches in flight."""
    queues = f"pending{pending}"
    cells = [store_trial._cell("write", callers, 20) for callers in CHECK_CALLERS]
    return {"archive_io_queues": None, "queues": queues, "relocation": None, "unverified": True,
            "client_shards": CHECK_CALLERS[0],
            "remote_overrides": {"max_pending_batches": pending},
            "cells": [{**cell, "name": f"{cell['name']}-{queues}"} for cell in cells]}


def ladder_run(controller, job, hosts, options, directory, api_module, receipt, judge_memory,
               before_writes, check):
    """The last part of a TideHunter maximum case: `check()` picks the pending
    batches unless the job names them, then every ladder and latency load.
    Returns the run and the `CaseError` that ended it, if any: the recovery
    test runs on restarted owners all the same."""
    pending, failed = job.get("ladder_pending"), None
    # The single-node engine has no owners and no batches to them.
    remote = store_trial.STORES[job["store"]]["kind"] != "single"
    if remote and not pending:
        try:
            pending = check()
        except (CaseError, api_module.SafetyError, api_module.InfrastructureError):
            raise
        except Exception as error:  # noqa: BLE001 - the ladders and the recovery test still run
            if (controller.root / "campaign-stop").is_file():
                raise
            pending, failed = PENDING_CHECK[0], f"{type(error).__name__}: {error}"[:2000]
    settings = dict(job["max_throughput"]) if isinstance(job["max_throughput"], dict) else {}
    settings.update(job["ladders"])
    settings.pop("loads", None)
    settings["loads"] = job["ladders"].get("loads")
    if remote:
        settings["remote_overrides"] = {**settings.get("remote_overrides", {}),
                                        "max_pending_batches": pending}
    run = MaxRun(controller, {**job, "max_throughput": settings}, hosts, options, directory,
                 api_module, receipt, judge_memory, before_writes, name="ladders")
    if remote:
        run.report["max_pending_batches"] = pending
    if failed:
        run.report["errors"].append(f"the check of 128 against 512 failed, {pending} taken: {failed}")
    try:
        run.reads()
        run.writes()
    except CaseError as error:
        return run, error
    return run, None
# The two-client fleets that `max-<name>` replaces, with the settings of their
# 4 KiB matrix: their cells stay, as the case's own, from one client.
REPLACED = {"aerospike": ("aerospike-two", {"service.service-threads": "160"}),
            "garnet": ("garnet-two", {})}
# Cell numbers never reached: the case starts no relocation, the loads do
# before their first write.
NO_RELOCATION_BY_THE_CASE = 10**6


def add_cases(cases, fleet_fields, keys_of, relocation_interval_seconds, net_fields,
              pinned_cells, pinned_cpus):
    """Register the `max-*` cases in `store_matrix.CUSTOM_CASES`: one application
    machine (`net_fields`), and `pinned_cells(store)` with the client on
    `pinned_cpus` processors before the loads."""
    def added(store):
        """What every case of `store` gets."""
        pinned = pinned_cells(store)
        session = {"archive_io_queues": None, "queues": "pinned", "client_cpus": pinned_cpus,
                   "cells": pinned}
        if store_trial.STORES[store]["kind"] in ("tidehunter", "single"):
            # Relocation runs beside the writes, as in the 4 KiB matrix.
            session["relocation"] = {
                "interval_seconds": relocation_interval_seconds,
                "after_cells": sum(1 for cell in pinned if not store_trial_case.writes(cell))}
        found = {"max_throughput": True, "net_samples": True, "pinned_session": session}
        # Main: Garnet's recovery is measured with `--recover` (without it a
        # server comes back empty); none with Kvrocks' value files or over TCP.
        if store not in ("kvrocks-blob", "tidehunter-tcp"):
            found["restart_test"] = {"garnet_recover": True} if store == "garnet" else True
        return found

    for suffix, (planned, settings) in REPLACED.items():
        size, build = cases[planned]

        def replacing(build=build, name=f"max-{suffix}", settings=settings):
            # Named apart from the pinned cells, which have the small machine's names.
            return tuple((name, store, keys,
                          [{**cell, "name": f"max-{cell['name']}"} for cell in cells],
                          {**{key: value for key, value in extra.items() if key != "clients"},
                           "fq_reads": [f"max-{read}" for read in extra["fq_reads"]],
                           **added(store), "settings_override": settings}, more)
                         for _, store, keys, cells, extra, more in build())

        cases[f"max-{suffix}"] = (size, replacing)
        fleet_fields[f"max-{suffix}"] = dict(net_fields)
    for suffix, (store, fields) in CASES.items():
        name = f"max-{suffix}"

        def build(name=name, store=store, fields=fields):
            extra = {**added(store), "no_planned_cells": True, **fields}
            if store_trial.STORES[store]["kind"] in ("tidehunter", "single"):
                extra["relocation"] = {"interval_seconds": relocation_interval_seconds,
                                       "after_cells": NO_RELOCATION_BY_THE_CASE}
                if store == "tidehunter-tcp":
                    # As the other stores: the read ladders on the filled store,
                    # before any write (Main, 28 Dec). The pending batches are
                    # those the RDMA case's check picked.
                    extra["max_throughput"] = {"remote_overrides": {
                        "max_pending_batches": TCP_LADDER_PENDING}}
                else:
                    extra.update(TIDEHUNTER_PARTS)
            return ((name, store, keys_of(store, 4096), [], extra, ()),)

        cases[name] = (4096, build)
        fleet_fields[name] = dict(net_fields)
    fleet_fields["max-valkey"]["storage_machine"] = fleet_fields["valkey"]["storage_machine"]
    # Nine SSDs: four hours cap the fleet below USD 150 (Main). What was measured
    # before the rewrite step is exported first, so the cap costs only that step.
    fleet_fields["max-valkey"]["reservation_hours"] = 4
    # `hot_key_job`: a fill, two read-backs and three cells of a minute. The
    # writes with value files off at 64 KiB: a fill of their own and six cells.
    fleet_fields["max-kvrocks-blob"]["job_hours"] = {"aerospike": 0.75, "kvrocks": 0.35}


def finish_job(job):
    """Put the pinned cells, where the case has them, before every other session
    of a `max-*` case and add the time the loads take."""
    pinned = job.pop("pinned_session", None)
    planned = [] if job.pop("no_planned_cells", False) else job["rereads"]
    job["rereads"] = [pinned, *planned] if pinned else planned
    job["case_limit_seconds"] += extra_seconds(job)
    if "ladders" in job:
        job["case_limit_seconds"] += extra_seconds({**job, "max_throughput": job["ladders"]})
        job["case_limit_seconds"] += sum(
            store_trial.case_seconds(job["keys"], job["fill_floor_keys_per_second"],
                                     check_session(pending)["cells"])
            for pending in PENDING_CHECK)
    if pinned:
        job["case_limit_seconds"] += store_trial.case_seconds(
            job["keys"], job["fill_floor_keys_per_second"], pinned["cells"])


def extra_seconds(job):
    """What the loads add to a case: a reopened session per part and one for the
    read-back, each reading every key back, and the cells."""
    settings = job["max_throughput"] if isinstance(job["max_throughput"], dict) else {}
    reopen = job["keys"] // max(1, job["fill_floor_keys_per_second"]) + 900
    names = settings.get("loads")
    cells = sum(len(load.callers) + REPEATS
                for load in LOADS if names is None or load.name in names)
    names = settings.get("fixed")
    fixed = (len([found for found in FIXED if names is None or found.name in names])
             * settings.get("fixed_repeats", FIXED_REPEATS))
    sessions = 1 + len(job.get("max_parts", ("reads", "writes")))
    return sessions * reopen + cells * (SECONDS + 30) + fixed * (FIXED_SECONDS + 30) + 900


def hot_key_job(keys_of):
    """Aerospike's Zipfian mix of the `max-*` cases three times more, on a fill
    of its own: its fleet ran without the retry of a put refused as "hot key"
    and lost it."""
    extra = {"max_throughput": {"loads": [], "fixed": ["zipf-mixed"], "fixed_repeats": 3},
             "max_parts": ["writes"], "no_planned_cells": True, "net_samples": True,
             "settings_override": dict(REPLACED["aerospike"][1])}
    return (("aerospike-zipf", "aerospike", keys_of("aerospike", 4096), [], extra, ()),)
