"""One `kv-research` run on two client machines at once.

Both clients run the same cells, started together through a gate: a client
prints `cell-ready <name>` before a timed cell and waits for `go <name>`. The
callers of a cell are split between them, a cell of one caller runs on the
first client only, and the fill and the read-back are split by key range.

The merged run is written where one client would write it (`result/`): counts
and rates add, and latency quantiles come from the added histogram buckets of
both clients, never from their quantiles.
"""
import copy
import json
import queue
import shlex
import subprocess
import threading
import time

# A cell named so is not measured: each client runs it, with its one caller.
UNMEASURED = "not-measured"
# Cells whose starts are further apart are marked: their rates do not add fully.
MAX_START_SKEW_S = 1.0
SUM_FIELDS = ("offered", "completed", "succeeded", "rejected",
              "timeouts_or_unknown_mutations", "errors_or_wrong_values")
# Of `report::Histogram`: 2^7 buckets per power of two.
SUB_BUCKET_BITS = 7
# How long the other client goes on after one failed.
FAILURE_GRACE_SECONDS = 90
# What the client needs of the case's environment on either machine.
LIBRARY_VARIABLES = ("LD_LIBRARY_PATH", "FDB_CLIENT_LIB_DIR", "FDB_CLIENT_LIB_PATH")


def split_callers(callers):
    """(first, second) client's share; the second may be zero."""
    return (callers + 1) // 2, callers // 2


def take_read_back(part):
    """Removes `read_back_keys`, which `kv-research` does not know, from the cells
    of `part` and returns the keys its reopen reads back. A short session on
    already verified data may read back fewer keys than the dataset holds; every
    read in a cell is still checked."""
    read_back = part["dataset"]["keys"]
    for cell in part["phases"]["cells"]:
        wanted = cell.pop("read_back_keys", None)
        if wanted is not None:
            if part["phases"].get("preload"):
                raise ValueError("a fill writes every key")
            read_back = min(read_back, wanted)
    return read_back


def one_client(config):
    """The config of the run of `config` on one client machine."""
    part = copy.deepcopy(config)
    read_back = take_read_back(part)
    if read_back < part["dataset"]["keys"]:
        part["phases"]["key_range"] = [0, read_back]
    return part


def split_config(config, index):
    """The config of client `index` (0 or 1) of the two-client run of `config`."""
    part = copy.deepcopy(config)
    cells = []
    read_back = take_read_back(part)
    for cell in part["phases"]["cells"]:
        if UNMEASURED in cell["name"]:
            cells.append(cell)
            continue
        share = split_callers(cell["concurrency"])[index]
        if share:
            cells.append({**cell, "concurrency": share})
    if not cells:
        raise ValueError("a client without a cell would run an unbounded measurement")
    # At a multiple of the fill's batch: a group read finds the keys that one
    # batch wrote.
    batch = part["phases"].get("preload_batch") or 1
    middle = ((read_back + 1) // 2 + batch - 1) // batch * batch
    if not 0 < middle < read_back:
        raise ValueError("too few keys to split between two clients")
    execution = part["execution"]
    callers = split_callers(execution["concurrency"])[index]
    execution.update(concurrency=callers, client_shards=callers, generator_stream=index)
    part["phases"].update(cells=cells, cell_gate_stdio=True,
                          key_range=[0, middle] if index == 0 else [middle, read_back])
    return part


def bucket_upper_bound(index, sub_bucket_bits=SUB_BUCKET_BITS):
    """The largest value of bucket `index`, as `Histogram::upper_bound`."""
    if index < 2 << sub_bucket_bits:
        return index
    shift = (index >> sub_bucket_bits) - 1
    base = index - (shift << sub_bucket_bits)
    return min(((base + 1) << shift) - 1, 2**64 - 1)


def merge_histograms(histograms):
    """The histogram of the union of the populations."""
    found = [item for item in histograms if item["count"]]
    if len({item["sub_bucket_bits"] for item in histograms}) != 1:
        raise ValueError("histograms of different bucket widths do not add")
    bins = {}
    for item in found:
        for index, count in item["bins"]:
            bins[index] = bins.get(index, 0) + count
    return {"sub_bucket_bits": histograms[0]["sub_bucket_bits"],
            "count": sum(item["count"] for item in found),
            "sum_ns": sum(item["sum_ns"] for item in found),
            "min_ns": min((item["min_ns"] for item in found), default=0),
            "max_ns": max((item["max_ns"] for item in found), default=0),
            "bins": sorted([index, count] for index, count in bins.items())}


def quantile(histogram, numerator, denominator):
    """As `Histogram::quantile_upper_bound`."""
    count = histogram["count"]
    if not count:
        return None
    target = max(1, -(-count * numerator // denominator))
    seen = 0
    for index, found in histogram["bins"]:
        seen += found
        if seen >= target:
            return bucket_upper_bound(index, histogram["sub_bucket_bits"])
    return histogram["max_ns"]


def summary(histogram):
    """A `DistributionSummary`."""
    count = histogram["count"]
    return {"count": count,
            "min_ns": histogram["min_ns"] if count else None,
            "max_ns": histogram["max_ns"] if count else None,
            "mean_ns": histogram["sum_ns"] // count if count else None,
            "p50_upper_bound_ns": quantile(histogram, 50, 100),
            "p90_upper_bound_ns": quantile(histogram, 90, 100),
            "p99_upper_bound_ns": quantile(histogram, 99, 100),
            "p999_upper_bound_ns": quantile(histogram, 999, 1000),
            "quantile_method": "upper bound of a log-linear nanosecond histogram bucket, "
                               "at most 1/128 above the value; buckets of all clients added"}


def _cores(cell):
    record = cell.get("client_cpu") or {}
    ticks = (record.get("process") or {}).get("cpu_ticks")
    if ticks is None or not cell.get("exposure_ns"):
        return None
    return ticks / record["clock_ticks_per_second"] / (cell["exposure_ns"] / 1e9)


def merge_cell(parts):
    """One `cells.json` entry from the entries of the clients that ran the cell.

    `exposure_ns` is chosen so that `succeeded / exposure_ns` is the sum of the
    clients' rates. The client CPU record is the busier client's: the limit is
    per machine.
    """
    if len({part["name"] for part in parts}) != 1:
        raise ValueError("the clients' cells are out of step: "
                         + ", ".join(part["name"] for part in parts))
    merged = {key: parts[0][key] for key in ("name", "seconds", "batch_size", "group", "mix")
              if key in parts[0]}
    merged["concurrency"] = sum(part["concurrency"] for part in parts)
    for field in SUM_FIELDS:
        if all(field in part for part in parts):
            merged[field] = sum(part[field] for part in parts)
    merged["refused_retries"] = {
        key: sum(part["refused_retries"][key] for part in parts) for key in ("retries", "waited_ns")}
    merged["clients"] = [
        {"concurrency": part["concurrency"], "succeeded": part.get("succeeded"),
         "exposure_ns": part.get("exposure_ns"), "cores": _cores(part),
         "started_unix_s": part.get("started_unix_s"),
         "steady_state": part.get("steady_state")} for part in parts]
    starts = [part["started_unix_s"] for part in parts if "started_unix_s" in part]
    if len(starts) > 1 and max(starts) - min(starts) > MAX_START_SKEW_S:
        merged["start_skew_mark"] = max(starts) - min(starts)
    failures = [f"client {index + 1}: {part['error']}"
                for index, part in enumerate(parts) if part.get("error")]
    if failures:
        # As for one client: no rate may be derived from a failed cell.
        for field in ("offered", "completed", "succeeded"):
            merged.pop(field, None)
        merged["error"] = "; ".join(failures)
        return merged
    histograms = {}
    for key in sorted({key for part in parts for key in part["histograms"]}):
        histograms[key] = merge_histograms(
            [part["histograms"][key] for part in parts if key in part["histograms"]])
    merged["histograms"] = histograms
    merged["distributions"] = {key: summary(found) for key, found in histograms.items()}
    rate = sum(part["succeeded"] / part["exposure_ns"] for part in parts)
    merged["exposure_ns"] = (round(merged["succeeded"] / rate) if rate
                             else max(part["exposure_ns"] for part in parts))
    merged["end"] = parts[0]["end"]
    merged["drain_seconds"] = max(part["drain_seconds"] for part in parts)
    busiest = max(parts, key=lambda part: _cores(part) or 0.0)
    merged["client_cpu"] = busiest.get("client_cpu")
    return merged


def merge_cells(planned, found):
    """The merged entries of the cells that every client of the cell finished,
    in plan order. `planned[i]` and `found[i]` are client `i`'s cell names and
    finished entries."""
    merged = []
    for cell in planned[0] + [name for name in planned[1] if name not in planned[0]]:
        owners = [index for index in range(2) if cell in planned[index]]
        parts = [next((entry for entry in found[index] if entry["name"] == cell), None)
                 for index in owners]
        if None in parts:
            break
        if UNMEASURED in cell:
            merged.append(parts[0])
        else:
            merged.append(merge_cell(parts))
    return merged


class Machine:
    """One client machine: `prefix` runs a command there (`[]`: here; else for
    example `["ssh", ..., "user@address"]`), `binary` and `work` are paths on it."""

    def __init__(self, prefix, binary, work):
        self.prefix, self.binary, self.work = list(prefix), str(binary), str(work)

    def argv(self, command):
        return self.prefix + [command] if self.prefix else ["sh", "-c", command]

    def run(self, command, input=None, check=True):
        done = subprocess.run(self.argv(command), input=input, capture_output=True, text=True,
                              timeout=120)
        if check and done.returncode:
            raise RuntimeError(f"client command failed: {command}: {done.stderr[-2000:]}")
        return done.stdout if not done.returncode else None

    def read(self, name):
        """The text of a file of the client's run, or None while it is missing."""
        return self.run(f"cat {shlex.quote(f'{self.work}/{name}')}", check=False)


class Client:
    def __init__(self, machine, config, log, environment, events, index):
        self.machine, self.log = machine, log
        work = shlex.quote(machine.work)
        # The client refuses an output directory left by an earlier attempt.
        machine.run(f"rm -rf {work}/result && mkdir -p {work}")
        machine.run(f"cat > {work}/config.json", input=json.dumps(config, indent=2, sort_keys=True))
        # A remote shell gets none of this process's environment, and the
        # binary finds its libraries through it.
        exports = "".join(f"{key}={shlex.quote(environment[key])} "
                          for key in LIBRARY_VARIABLES if key in environment)
        command = (f"ulimit -n $(ulimit -Hn) && exec env {exports}{shlex.quote(machine.binary)} "
                   f"--config {work}/config.json --output {work}/result")
        self.process = subprocess.Popen(machine.argv(command), stdin=subprocess.PIPE,
                                        stdout=subprocess.PIPE, stderr=log,
                                        env=environment, text=True, bufsize=1)
        self.reader = threading.Thread(target=self._drain, args=(events, index), daemon=True)
        self.reader.start()

    def _drain(self, events, index):
        for line in self.process.stdout:
            if line.startswith("cell-ready "):
                events.put((index, line.split(" ", 1)[1].strip()))
            else:
                self.log.write(line)
                self.log.flush()

    def go(self, cell):
        self.process.stdin.write(f"go {cell}\n")
        self.process.stdin.flush()

    def stop(self):
        if self.process.poll() is None:
            # A remote client ends at the end of file of its next gate, or with
            # its connection.
            self.process.stdin.close()
            self.process.kill()
            self.process.wait(timeout=60)
        self.reader.join(timeout=10)


def _write(path, text):
    partial = path.with_name(path.name + ".partial")
    partial.write_text(text)
    partial.replace(path)


def run(machines, config, directory, deadline_seconds, watch, environment, poll_seconds=5.0):
    """Run `config` on both `machines` and merge into `directory/result`.
    `watch()` may raise to stop both."""
    result = directory / "result"
    result.mkdir(parents=True, exist_ok=True)
    configs = [split_config(config, index) for index in range(2)]
    planned = [[cell["name"] for cell in part["phases"]["cells"]] for part in configs]
    for index, part in enumerate(configs):
        (directory / f"config-client{index + 1}.json").write_text(
            json.dumps(part, indent=2, sort_keys=True))
    events = queue.Queue()
    waiting = {}
    clients = []

    def collect():
        """Merge what both clients have written so far."""
        found, live = [], []
        for machine in machines:
            cells = machine.read("result/cells.json")
            try:
                found.append(json.loads(cells) if cells else [])
            except json.JSONDecodeError:
                return  # being written: the next poll reads it
            live.append(machine.read("result/live.prom") or "")
        # The fill's progress is the sum of both clients' completed keys.
        preload = "".join(line + "\n" for line in live[1].splitlines()
                          if line.startswith("kv_comparison_keys_completed_total{")
                          and 'phase="preload"' in line)
        _write(result / "live.prom", live[0] + preload)
        merged = merge_cells(planned, found)
        if merged:
            _write(result / "cells.json", json.dumps(merged, indent=2))

    with (directory / "client.log").open("a") as log, (directory / "client2.log").open("a") as second:
        try:
            for index, (machine, part) in enumerate(zip(machines, configs)):
                clients.append(Client(machine, part, [log, second][index], environment, events, index))
            end = time.monotonic() + deadline_seconds + 120
            checked = 0.0
            failed_at = None
            while any(client.process.poll() is None for client in clients):
                try:
                    index, cell = events.get(timeout=0.2)
                except queue.Empty:
                    pass
                else:
                    ready = waiting.setdefault(cell, set())
                    ready.add(index)
                    if ready == {i for i in range(2) if cell in planned[i]}:
                        for i in sorted(ready):
                            clients[i].go(cell)
                # The other client would wait at the next gate for ever, but may
                # still be writing what it saw of a failure.
                if any(client.process.poll() not in (None, 0) for client in clients):
                    failed_at = failed_at or time.monotonic()
                    if time.monotonic() - failed_at >= FAILURE_GRACE_SECONDS:
                        break
                if time.monotonic() >= end:
                    raise RuntimeError("the fill or a cell was too slow for the case deadline")
                if time.monotonic() - checked >= poll_seconds:
                    checked = time.monotonic()
                    collect()
                    watch()
        finally:
            for client in clients:
                client.stop()
            collect()
    for name in ("manifest.json", "summary.json"):
        texts = [machine.read(f"result/{name}") for machine in machines]
        for index, text in enumerate(texts):
            if text:
                (directory / f"{name[:-5]}-client{index + 1}.json").write_text(text)
        if texts[0]:
            _write(result / name, texts[0])
    codes = [client.process.returncode for client in clients]
    if any(codes):
        watch()  # names the failed cell, if a client wrote one
        raise RuntimeError(f"kv-research ended with codes {codes} on the two clients")
