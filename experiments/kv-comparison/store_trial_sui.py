"""Sui's real object multi-gets on TideHunter: the job `sui-trace` of the store
comparison, at the end of the `max-tidehunter` fleet.

One database of its own on the three owners: the trace of `sui_trace_prepare.py`
is written in the frames of the original checkpoints, its multi-gets are read
(state S0), relocation moves the loaded data, and they are read again (S1). The
same plan then runs on the single-node engine, on the client's machine.

A row is the recorded multi-gets or the same reads in random sets, at a number
of callers. Before the rows of a state one pass reads every multi-get, so that
the client's index is loaded, as a running node's is. In a cold row, the main
one, every machine that holds data then empties its page cache every
`DROP_SECONDS`: the trace would fit in memory, Sui's data does not. A warm row
reads from a primed cache. `kv-research sui-trace` holds
the database open and runs one command of this module at a time; every value it
reads is checked byte for byte.
"""
import contextlib
import hashlib
import json
import lzma
import os
import queue
import resource
import shutil
import subprocess
import threading
import time
from pathlib import Path

import store_trial
import store_trial_case

LABEL = "sui-trace"
FLEET = "max-tidehunter"
TRACE = "sui-trace.bin.xz"
# The keys and values of the trace come from the record number and this.
SEED = 1775
CALLERS = (64, 16, 1)
SETS = ("recorded", "shuffled")
STATES = ("s0", "s1")
ROW_SECONDS = 30
DROP_SECONDS = 0.2
REPLY = "@sui "
# Records of one batch: a checkpoint is one frame, but for the largest.
BATCH_RECORDS = 512
# Junk after the single-node load fills its WAL file (10 GiB), so that relocation
# can retire it. The owners' files are sealed by the next open already.
JUNK_BYTES = {"distributed": 0, "single": 11 * 1024**3}
# Junk after relocation: the single-node engine maps the end of its log, and
# mapped pages cannot be dropped, so the copies must not lie there.
JUNK_AFTER = {"distributed": 0, "single": 3 * 1024**3}
JUNK_WRITERS = 8
RELOCATION_SECONDS = 900
RELOCATION_INTERVAL_SECONDS = 10
# Between two looks at the WAL files, while relocation runs, and the writes
# under way meanwhile.
CHURN_MILLIS = 5000
CHURN_WRITERS = 16
# The job's limit: Main's ceiling of USD 13 on four machines. Within it, what
# runs last is left out first: the distributed cold rows, then its warm rows,
# then the single-node engine.
CASE_SECONDS = 3500
TEARDOWN_SECONDS = 300
# Seconds that must be left to begin the warm rows of a state, and the
# single-node engine.
WARM_NEEDS = {"s0": 900, "s1": 120}
SINGLE_NEEDS = 1000


def add_job(cases, keys_of):
    """Append the job to the `max-tidehunter` fleet of `store_matrix.CUSTOM_CASES`."""
    size, build = cases[FLEET]

    def with_trace():
        nominal = {**store_trial._cell("read", store_trial.FILL_CALLERS, CASE_SECONDS,
                                       batch=BATCH_RECORDS),
                   "name": "sui-trace-not-a-row"}
        # First: the maximum case's last parts may leave the fleet unfit.
        return ((LABEL, "tidehunter", keys_of("tidehunter", 4096), [nominal],
                 {"sui_trace": True}, ()), *build())

    cases[FLEET] = (size, with_trace)


class Client:
    """One `kv-research sui-trace` process: a command in, its reply out."""

    def __init__(self, argv, log_path, environment, tick):
        self.log_path = Path(log_path)
        self.log = self.log_path.open("w")
        self.process = subprocess.Popen([str(part) for part in argv], stdin=subprocess.PIPE,
                                        stdout=subprocess.PIPE, stderr=self.log,
                                        env=environment, text=True)
        self.tick = tick
        self.replies = queue.Queue()
        threading.Thread(target=self._drain, daemon=True).start()

    def _drain(self):
        for line in self.process.stdout:
            if line.startswith(REPLY):
                self.replies.put(json.loads(line[len(REPLY):]))
            else:
                self.log.write(line)
        self.replies.put(None)

    def reply(self, op, seconds):
        end = time.monotonic() + seconds
        while True:
            try:
                found = self.replies.get(timeout=5)
            except queue.Empty:
                self.tick()
                if time.monotonic() >= end:
                    raise RuntimeError(f"sui-trace did not answer `{op}` in {seconds} s")
                continue
            if found is None:
                code = self.process.wait()
                self.log.flush()
                raise RuntimeError(f"sui-trace ended at `{op}` with code {code}: "
                                   + self.log_path.read_text(errors="replace")[-2000:])
            if found["op"] != op:
                raise RuntimeError(f"sui-trace answered `{found['op']}` to `{op}`")
            return found

    def command(self, op, seconds, **fields):
        self.process.stdin.write(json.dumps({"op": op, **fields}) + "\n")
        self.process.stdin.flush()
        return self.reply(op, seconds)

    def close(self):
        """Shut the database: the reply to `quit` is named `closed`."""
        self.process.stdin.write(json.dumps({"op": "quit"}) + "\n")
        self.process.stdin.flush()
        self.reply("closed", 600)
        if code := self.process.wait(timeout=600):
            raise RuntimeError(f"sui-trace ended with code {code} after closing")
        self.log.close()

    def kill(self):
        if self.process.poll() is None:
            self.process.kill()
            self.process.wait(timeout=60)
        self.log.close()


def checked(found, where):
    """A read reply with a wrong, missing or failed value ends the job."""
    if found["wrong"] or found["missing"] or found["errors"]:
        raise RuntimeError(f"{where}: {found['wrong']} wrong, {found['missing']} missing, "
                           f"{found['errors']} failed calls: {found['first_problem']}")
    return found


def difference(before, after):
    """`after - before` of two lists of byte counts; `None` where one is missing."""
    if before is None or after is None:
        return None
    return [None if old is None or new is None else new - old for old, new in zip(before, after)]


def read_rows(client, engine, state, cold, device_bytes, keep, callers=CALLERS,
              seconds=ROW_SECONDS, moved=None, warm=lambda: True):
    """The cold rows, then the warm ones while `warm()`. `cold()` keeps the page
    caches empty around a row and yields the proof of it; `moved` is what
    relocation did before these rows. Returns what the first pass, which loads
    the index, took."""

    def one(name, count):
        before = device_bytes()
        found = client.command("read", seconds + 600, set=name, callers=count,
                               millis=seconds * 1000, once=False)
        return {"engine": engine, "state": state, "set": name, "callers": count,
                "device_read_bytes": difference(before, device_bytes()),
                **({"load_moved_share": moved["share"]} if moved else {}), **found}

    def done(row):
        keep(row)
        checked(row, f"{engine} {state} {row['temperature']} {row['set']} c{row['callers']}")

    def whole_pass():
        # Both sets read the same records.
        found = client.command("read", 3600, set="recorded", callers=max(callers),
                               millis=1_800_000, once=True)
        return checked(found, f"{engine} {state} priming")

    first = whole_pass()
    for count in callers:
        for name in SETS:
            with cold() as proof:
                row = one(name, count)
            done({**row, **proof, "temperature": "cold"})
    if warm():
        primed = whole_pass()
        for count in callers:
            for name in SETS:
                done({**one(name, count), "temperature": "warm",
                      "primed_whole_set": primed["whole_set"]})
    return {key: first[key] for key in ("multigets", "values", "elapsed_ns", "whole_set")}


def files_left(load_files, now):
    """The WAL files that held data after the load and are still there, per host."""
    return [sorted(set(old) & set(new)) for old, new in zip(load_files, now)]


def share_moved(load, load_files, left, before, after):
    """The share of the load that relocation moved. All of it, once no file
    that held it is left: a file goes only when nothing in it lives."""
    before, after = before["counters"], after["counters"]
    written = after.get("relocation_written_bytes", 0) - before.get("relocation_written_bytes", 0)
    remaining = sum(map(len, left))
    return {"share": min(1.0, written / load["value_bytes"]) if remaining else 1.0,
            "proof": "bytes relocation wrote over bytes loaded, at most: files of the load are left"
            if remaining else "every WAL file that held data after the load is gone",
            "load_files": load_files, "load_files_left": left,
            "retired_files": after.get("wal_retired_files", 0) - before.get("wal_retired_files", 0),
            "relocation_written_bytes": written, "loaded_value_bytes": load["value_bytes"]}


def replay(engine, owners, open_client, start_file, cold, device_bytes, wal_files, keep,
           junk_bytes, junk_after=0, callers=CALLERS, seconds=ROW_SECONDS,
           relocation_seconds=RELOCATION_SECONDS, time_left=lambda: float("inf")):
    """Load, S0 rows, relocation, S1 rows on one database. `open_client(name,
    relocation)` opens it again for each step, so that every row reads sealed
    files with cold client caches. `wal_files()` names, per owner, the WAL
    files that hold data."""
    found = {}

    def session(name, relocation, step):
        client = open_client(name, relocation)
        try:
            found.setdefault("open", {})[name] = client.reply("open", 900)
            step(client)
            client.close()
        except BaseException:
            client.kill()
            raise

    def load(client):
        found["load"] = client.command("load", 1800)
        found["load_files"] = wal_files()
        if len(found["load_files"]) != owners or not all(found["load_files"]):
            raise RuntimeError(f"no WAL file with data after the load: {found['load_files']}")
        if junk_bytes:
            found["junk"] = client.command("junk", 1800, bytes=junk_bytes, writers=JUNK_WRITERS)

    def relocate(client):
        before = client.command("counters", 600)
        began = time.monotonic()
        limit = min(relocation_seconds, max(60, time_left() - 300))
        Path(start_file).touch()
        try:
            while True:
                client.command("churn", 600, millis=CHURN_MILLIS, writers=CHURN_WRITERS)
                left = files_left(found["load_files"], wal_files())
                now = client.command("counters", 600)["counters"]
                print(f"sui-trace {engine}: relocation {time.monotonic() - began:.0f} s: "
                      f"{sum(map(len, left))} files of the load left, "
                      f"{now.get('relocation_stripes')} stripes", flush=True)
                if not any(left) or time.monotonic() - began >= limit:
                    break
        finally:
            Path(start_file).unlink()
        found["relocation_seconds"] = time.monotonic() - began
        found["moved"] = share_moved(found["load"], found["load_files"], left, before,
                                     client.command("counters", 600))
        if junk_after:
            client.command("junk", 1800, bytes=junk_after, writers=JUNK_WRITERS)

    Path(start_file).unlink(missing_ok=True)
    session("load", False, load)
    for state in STATES:
        if state == "s1":
            session("relocate", True, relocate)
            if not found["moved"]["share"]:
                # Its rows would be those of S0 under another name.
                found["s1_skipped"] = "relocation moved nothing"
                break
        def rows(client, state=state):
            found.setdefault("index_priming", {})[state] = read_rows(
                client, engine, state, cold, device_bytes, keep, callers, seconds,
                found.get("moved"), lambda: time_left() > WARM_NEEDS[state])

        session(state, False, rows)
    return found


def client_settings(job, options, directory, revision, relocation):
    """The backend of one session: that of the fleet's other rows of the store."""
    changed = store_trial_case.requeued_options(options, directory, None)
    if "final_settings" in job and "external_remote_config" in changed:
        # The fleet's one write window and archive queues, as its other rows.
        changed = store_trial_case.final_options(changed, job["final_settings"])
    if relocation:
        job = {**job, "relocation": {"interval_seconds": RELOCATION_INTERVAL_SECONDS}}
        changed["relocation_max_reclaim_pct"] = 100
    else:
        job = {key: value for key, value in job.items() if key != "relocation"}
    return store_trial_case.client_config(job, changed, revision, 3600)["backend"]


def trace_config(job, backend, trace):
    limits = job["batch_limits"]
    return {"backend": backend, "trace": str(trace), "seed": SEED,
            "max_batch_records": limits["max_operations"],
            # The engine's bound counts the encoded batch.
            "max_batch_bytes": limits["max_encoded_bytes"] - 4096,
            "max_callers": max(CALLERS)}


def unpack(source, directory):
    """The trace of the package, and its checksum for the receipt."""
    target = directory / "sui-trace.bin"
    with lzma.open(source) as packed, target.open("wb") as plain:
        shutil.copyfileobj(packed, plain)
    return target, hashlib.sha256(Path(source).read_bytes()).hexdigest()


def summaries(passes):
    """Per row: rates and reads from the sums of its passes; percentiles cannot
    be added, so the median p50 and the worst p99 and p99.9 of the passes."""
    rows = {}
    for found in passes:
        name = "-".join(str(found[key]) for key in
                        ("engine", "state", "temperature", "set")) + f"-c{found['callers']}"
        rows.setdefault(name, []).append(found)
    table = {}
    for name, parts in rows.items():
        seconds = sum(part["elapsed_ns"] for part in parts) / 1e9
        values, multigets, value_bytes = (sum(part[key] for part in parts)
                                          for key in ("values", "multigets", "value_bytes"))
        row = {"passes": len(parts), "seconds": seconds, "multigets": multigets,
               "values": values, "values_per_second": values / seconds,
               "values_per_multiget": values / multigets if multigets else None,
               **{key: parts[0][key]
                  for key in ("load_moved_share", "primed_whole_set",
                              "cache_dropped_throughout", "resident_bytes_after_drop")
                  if key in parts[0]}}
        for latency in ("latency", "latency_two_or_more"):
            medians = sorted(part[latency]["p50_ns"] for part in parts)
            row[latency] = {"p50_ns": medians[len(medians) // 2],
                            "p99_ns": max(part[latency]["p99_ns"] for part in parts),
                            "p999_ns": max(part[latency]["p999_ns"] for part in parts)}
        counts = {}
        for key in ("completed_read_ops", "completed_read_bytes"):
            deltas = [counter_delta(part, key) for part in parts]
            counts[key] = None if None in deltas else sum(deltas)
        row["nvmeof"] = counts
        # One command reads one value or several neighbouring ones.
        if commands := counts["completed_read_ops"]:
            row["commands_per_multiget"] = commands / multigets
            row["values_per_command"] = values / commands
            row["merged_members"] = values - commands
        device = [part["device_read_bytes"] for part in parts]
        if all(part is not None and None not in part for part in device):
            row["device_read_bytes"] = total = sum(map(sum, device))
            # The last host of every pass is the client's machine.
            row["client_device_read_bytes"] = sum(part[-1] for part in device)
            if values:
                row["device_bytes_per_value"] = total / values
                row["device_bytes_per_value_byte"] = total / value_bytes
        table[name] = row
    return table


def counter_delta(found, key):
    """The change of one NVMe-oF counter over a pass; `None` without it."""
    sides = []
    for side in ("before", "after"):
        stats = found[side]["observation"].get("live_nvmeof") or {}
        if key not in stats:
            return None
        sides.append(stats[key])
    return sides[1] - sides[0]


def run_case(controller, job, api_module):
    store_trial_case._job_validate(job)
    if controller.config.get("spec", {}).get("selection") != job["selection"]:
        raise api_module.SafetyError("store-comparison selection differs from admitted fleet")
    if "test_limits" in job and controller.local_mode is None:
        raise api_module.SafetyError("test limits are for local correctness runs, never a cloud fleet")
    # A rehearsal shortens the rows and reads a part of the trace.
    short = job["sui_trace"] if isinstance(job["sui_trace"], dict) else {}
    if short and "test_limits" not in job:
        raise ValueError("only a rehearsal shortens the trace job")
    deadline = time.monotonic() + job["case_limit_seconds"] - TEARDOWN_SECONDS
    job = dict(job)
    api_module.apply_case_namespace(job, job, controller.config["prefix"])
    floors = store_trial_case.job_limits(job)
    floors["client_cpus"] = os.cpu_count()
    floors["data_address"] = controller.config["fleet"]["coordinator"]["rdma_address"]
    data_root = Path(controller.config["fleet"]["data_root"])
    single = data_root / "store-trial" / f"single-{job['case_id']}"
    directory = controller.root / "cases" / job["case_id"]
    directory.mkdir(parents=True, exist_ok=False)
    receipt = {"job": job, "status": "failed", "binary_blake2b512": controller.config["binary_blake2b512"],
               "artifacts_sha256": {}, "raw_artifacts_validated": False}
    failure = None
    hosts = store_trial_case.Hosts(controller, job, directory, floors)
    owners = range(len(hosts.servers))
    shares = store_trial_case.memory_shares(job, "tidehunter")
    environment = api_module.environment(controller.config)
    passes, clients = [], []
    start_file = store_trial_case.relocation_start_file(job)

    def tick():
        if (controller.root / "campaign-stop").is_file():
            raise RuntimeError("campaign stop requested by the operator")
        controller.guard()

    def keep(row):
        passes.append(row)
        receipt["rows"] = summaries(passes)
        print(f"store-trial {job['case_id']}: {row['engine']} {row['state']} "
              f"{row['temperature']} {row['set']} c{row['callers']}: "
              f"{row['values'] * 1e9 / row['elapsed_ns']:.0f} values/s", flush=True)
        (directory / "passes.json").write_text(json.dumps(passes, indent=2))
        try:
            controller.export_cell(job["case_id"], f"{row['engine']}-{row['state']}",
                                   len(passes), {"row": row})
        except Exception as error:  # noqa: BLE001 - the case's export has it too
            receipt.setdefault("cell_export_errors", []).append(repr(error))

    def run_engine(engine, owner_count, engine_job, options, indices, data_indices, root, trace):
        def open_client(name, relocation):
            session = directory / f"{engine}-{name}"
            session.mkdir()
            backend = client_settings(engine_job, options, session,
                                      controller.config["source_revision"], relocation)
            config = session / "config.json"
            config.write_text(json.dumps(trace_config(job, backend, trace), indent=2))
            argv = [controller.config["binary"], "sui-trace", "--config", config]
            if controller.local_mode is None:
                argv = ["systemd-run", "--scope", "--quiet", "--collect",
                        f"--unit={store_trial_case.client_scope(job, session)}",
                        "--property", f"MemoryMax={job['coordinator_memory_mib']}M",
                        "--property", "MemorySwapMax=0", *argv]
            if engine == "distributed":
                # Queue pairs need contiguous memory on the owners.
                hosts.servers_call("compact")
            client = Client(argv, session / "client.log", environment, tick)
            clients.append(client)
            return client

        def data_call(operation, **fields):
            return [hosts.call(index, operation, **fields) for index in data_indices]

        # `indices` are the hosts whose page cache holds the database: the
        # owners' values and, last, the client's index.
        @contextlib.contextmanager
        def cold():
            for index in indices:
                hosts.call(index, "drop_caches", timeout=900)
            proof = {"resident_bytes_after_drop":
                     [row["resident_bytes"] for row in data_call("resident", root=str(root))]}
            started = [hosts.call(index, "drop_every", seconds=DROP_SECONDS) for index in indices]
            stopped = []
            try:
                yield proof
            finally:
                stopped += [hosts.call(index, "stop_dropping") for index in indices]
            proof["cache_dropped_throughout"] = all(
                "off" not in up and down.get("was_active") is True
                for up, down in zip(started, stopped))
            if controller.local_mode is None and not proof["cache_dropped_throughout"]:
                raise RuntimeError(f"the page cache was not emptied during the row: {started} {stopped}")

        def device_bytes():
            return [hosts.call(index, "resident", root=str(root), device_only=True)
                    ["device_read_bytes"] for index in indices]

        def wal_files():
            return [row["files"] for row in data_call("wal_files", root=str(root))]

        return replay(engine, owner_count, open_client, start_file, cold, device_bytes,
                      wal_files, keep, short.get("junk_bytes", JUNK_BYTES)[engine],
                      junk_after=short.get("junk_after", JUNK_AFTER)[engine],
                      callers=tuple(short.get("callers", CALLERS)),
                      seconds=short.get("seconds", ROW_SECONDS),
                      time_left=lambda: deadline - time.monotonic())

    try:
        tick()
        source = (Path(controller.config["repository_root"]) / "experiments/kv-comparison"
                  / short.get("trace", TRACE))
        trace, receipt["trace_sha256"] = unpack(source, directory)
        receipt["reservation"] = [
            hosts.call(index, "reserve", timeout=900, share_mib=share,
                       min_free_mib=1024 if index >= 0 else 0) for index, share in shares]
        hard = resource.getrlimit(resource.RLIMIT_NOFILE)[1]
        resource.setrlimit(resource.RLIMIT_NOFILE, (hard, hard))
        options = controller.prepare_tide(job, directory)
        receipt["distributed"] = run_engine(
            "distributed", len(hosts.servers), job, options, [*owners, -1], list(owners),
            data_root / "cells" / job["case_id"], trace)
        if deadline - time.monotonic() > SINGLE_NEEDS:
            single.mkdir(parents=True)
            native = {"path": str(single / "database"), "key_count": job["keys"],
                      **short.get("native", {})}
            receipt["single"] = run_engine("single", 1, {**job, "store": "tidehunter-single"},
                                           native, [-1], [-1], single, trace)
        else:
            receipt["single_skipped"] = "not enough of the job's time left"
        receipt["memory"] = [(index, share, hosts.call(index, "memory"))
                             for index, share in shares]
        if unmoved := [name for name in ("distributed", "single")
                       if "s1_skipped" in receipt.get(name, {})]:
            raise RuntimeError("no S1 rows, relocation moved nothing: " + ", ".join(unmoved))
        receipt["status"] = "completed"
    except BaseException as error:
        failure = error
        receipt["error"] = f"{type(error).__name__}: {error}"[:4000]
        if controller.local_mode is None and not (controller.root / "campaign-stop").is_file():
            receipt["evidence_wait_seconds"] = store_trial_case.hold_open(
                directory / "release", floors["evidence_wait_seconds"])
    finally:
        teardown = []
        for client in clients:
            client.kill()
        for index, _ in shares:
            try:
                hosts.call(index, "release", timeout=900)
            except BaseException as error:  # noqa: BLE001 - kept with the case
                teardown.append(f"release on host {index + 1}: {error}")
        try:
            controller.stop_tide()
            shutil.rmtree(single, ignore_errors=True)
        except Exception as error:
            receipt["teardown_error"] = f"{type(error).__name__}: {error}"[:2000]
            failure = failure or error
        # The unpacked trace is in the package already.
        (directory / "sui-trace.bin").unlink(missing_ok=True)
        if teardown:
            receipt["teardown"] = teardown
        if (directory / "passes.json").is_file():
            receipt["artifacts_sha256"]["passes.json"] = hashlib.sha256(
                (directory / "passes.json").read_bytes()).hexdigest()
        (directory / "receipt.json").write_text(json.dumps(receipt, indent=2, sort_keys=True))
        print(f"store-trial {job['case_id']}: sui-trace result: " + json.dumps(
            {"rows": receipt.get("rows"),
             **{engine: {key: found.get(key)
                         for key in ("moved", "s1_skipped", "index_priming")}
                for engine, found in ((name, receipt.get(name) or {})
                                      for name in ("distributed", "single"))}}), flush=True)
    if failure is not None:
        if isinstance(failure, (api_module.SafetyError, api_module.InfrastructureError)):
            raise failure
        raise RuntimeError(receipt["error"]) from failure
    return receipt
