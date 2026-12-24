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
import os
import subprocess
import time
from pathlib import Path

import fabric_counters
import store_trial

SERVER_HOSTS = store_trial.STORAGE_HOSTS
CALL_CEILING = 1_000_000_000


def _job_validate(job):
    if job.get("store") not in store_trial.STORES:
        raise ValueError("unknown store in the store-comparison case")
    if not job.get("cells") or type(job.get("keys")) is not int or job["keys"] < 1:
        raise ValueError("a store-comparison case needs cells and a key count")
    kind = store_trial.STORES[job["store"]]["kind"]
    expected = "tidehunter_nvme_rdma" if kind == "tidehunter" else kind
    # A local rehearsal has only the TCP route to its NVMe targets.
    allowed = (expected, "tidehunter_nvme_tcp") if "test_limits" in job and kind == "tidehunter" else (expected,)
    if job.get("backend") not in allowed:
        raise ValueError(f"{job['store']} runs on backend {expected}")


def trial_jobs(selection):
    """The first trial: every store with 4 KiB values, one repeat."""
    import store_comparison_rerun
    template = next(job for job in store_comparison_rerun.make_new_jobs(1)
                    if job["backend"] == "tidehunter_nvme_rdma" and job["value_size"] == 1024
                    and job["profile"] == "write-concurrent")
    keys = store_trial.keys_for(4096)
    jobs = []
    for index, store in enumerate(store_trial.TRIAL_STORES):
        plan = store_trial.STORES[store]
        common = {"case_id": f"T{index:02d}-{store}", "case_kind": "store_trial", "store": store,
                  "selection": selection, "value_size": 4096, "keys": keys, "repeat": 0,
                  "owner_count": store_trial.STORAGE_HOSTS, "cells": store_trial.trial_cells(),
                  "fill_floor_keys_per_second": plan.get("fill_floor", store_trial.MIN_FILL_KEYS_PER_SECOND),
                  "case_limit_seconds": plan.get("case_seconds", store_trial.STORE_CASE_SECONDS)}
        if plan["kind"] == "tidehunter":
            job = copy.deepcopy(template)
            job.pop("repeat_estimate_seconds", None)
            queues = plan["job"]["live_io_queues"]
            common["cells"] = common["cells"] + store_trial.queue_read_cells(queues)
            common["reread"] = {"io_queues": store_trial.REREAD_IO_QUEUES,
                                "cells": store_trial.queue_read_cells(store_trial.REREAD_IO_QUEUES)}
            job.update({**common, **plan["job"]}, concurrency=store_trial.FILL_CALLERS, client_shards=16,
                       # Sizes the owners' batch history for the overwrite cells.
                       warmup_operations=0, measurement_operations=200_000_000)
        else:
            job = {**common, "backend": plan["kind"]}
        jobs.append(job)
    # A failure of the first store ends the fleet: nothing else would be proven.
    jobs[0]["check_case"] = True
    return jobs


def job_limits(job):
    """The server limits and stop rules of one job."""
    return store_trial.limits(job.get("test_limits"), job["fill_floor_keys_per_second"])


def fill_deadline_seconds(job):
    """A fill slower than the floor, or cells that do not end, hit this bound;
    the job's case limit bounds it too."""
    cells = sum(cell["seconds"] + 30 for cell in job["cells"])
    floor = job_limits(job)["fill_keys_per_second"]
    return min(job["keys"] // max(1, floor) + cells + 600, job["case_limit_seconds"])


def client_config(job, options, revision, deadline_seconds, cells=None):
    """The `kv-research` run: one fill with 64 callers, then the timed cells.

    With `cells` it reopens the filled database instead: every key is read back
    once, then those cells run.
    """
    kind = store_trial.STORES[job["store"]]["kind"]
    reopen = cells is not None
    cells = cells if reopen else job["cells"]
    mix = {"read": 100, "put": 0, "delete": 0, "missing_read": 0, "get_many": 0, "put_batch": 0}
    execution = {"mode": "closed_loop", "concurrency": store_trial.FILL_CALLERS,
                 "queue_capacity": 128, "request_timeout_ms": 10_000, "offered_ops_per_second": None}
    if "client_shards" in job:
        execution["client_shards"] = job["client_shards"]
    return {
        "schema_version": 1, "case_id": job["case_id"], "source_revision": revision,
        "backend": {"kind": "tidehunter" if kind == "tidehunter" else kind, "options": options},
        "seed": 1775, "namespace": "store-trial",
        "key_namespace_hex": job["key_namespace_hex"],
        "dataset": {"keys": job["keys"], "value_size": job["value_size"], "entropy": 1.0},
        "workload": {"kind": "synthetic", "distribution": "uniform", "mix": mix, "batch_size": 16},
        "execution": execution,
        "phases": {"preload": not reopen, "verify_existing_dataset": reopen,
                   "warmup_operations": 0, "aging_operations": 0,
                   "measurement_operations": CALL_CEILING, "cells": cells},
        "limits": {"max_keys": job["keys"], "max_bytes": job["keys"] * job["value_size"] + 1,
                   "max_operations": job["keys"] + CALL_CEILING * len(cells),
                   "deadline_seconds": deadline_seconds, "shutdown_grace_seconds": 60},
        "raw_samples": False,
    }


def requeued_options(options, directory, io_queues):
    """The options of the same database with another I/O queue count per owner."""
    changed = copy.deepcopy(options)
    changed["external_remote_config"]["live_nvme"]["queue_geometry"]["io_queues"] = io_queues
    changed["evidence"] = str(directory / "read-evidence")
    return changed


def reread(controller, job, options, floors, directory, environment):
    """Reopen the database with the queue count of `job["reread"]` and run its
    cells.

    Returns their results. A queue count other than the wanted one, a wrong
    value or a failed call stops the case.
    """
    queues, cells = job["reread"]["io_queues"], job["reread"]["cells"]
    directory.mkdir()
    # The first client's controllers must be gone, or their queue count would
    # be taken for the reopened one's.
    gone_by = time.monotonic() + 60
    while controller.local_mode is None and queue_geometry_problems(job)[0]:
        if time.monotonic() >= gone_by:
            raise RuntimeError("the first client's NVMe controllers did not disconnect")
        time.sleep(1)
    deadline_seconds = fill_deadline_seconds({**job, "cells": cells})
    config = client_config(job, requeued_options(options, directory, queues),
                           controller.config["source_revision"], deadline_seconds, cells)
    judged = Judge(directory / "result", floors)
    observed = []

    # The cells are judged after the client ended: it stops itself at a failed
    # call, and only a client that ended on its own has written its last counts.
    def tick():
        if not observed and controller.local_mode is None:
            controllers, wrong = queue_geometry_problems({**job, "live_io_queues": queues})
            if wrong:
                raise RuntimeError("NVMe queues differ from the plan: " + "; ".join(wrong))
            if controllers >= SERVER_HOSTS:
                observed.append(controllers)

    run_client(controller, job, config, directory, deadline_seconds, tick, environment)
    judged()
    if not observed and controller.local_mode is None:
        raise RuntimeError(f"the {queues} I/O queues were never observed")
    found = json.loads((directory / "result/cells.json").read_text())
    if [cell["name"] for cell in found] != [cell["name"] for cell in cells]:
        raise RuntimeError("the reopened database has cells without a result")
    return found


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


def server_options(store, data_addresses, pd_address):
    if store_trial.STORES[store]["kind"] == "kvrocks":
        return {"nodes": [f"{address}:6379" for address in data_addresses], "cluster": True,
                "required_replication_factor": 1, "required_primary_nodes": len(data_addresses),
                "request_timeout_ms": 10_000, "ack_contract": "page_cache"}
    return {"pd_endpoints": [f"{pd_address}:2379"],
            "pd_api_endpoints": [f"http://{pd_address}:2379"],
            "required_replication_factor": 1, "request_timeout_ms": 10_000}


def queue_geometry_problems(job, sysfs=Path("/sys/class/nvme")):
    """NVMe-oF controllers whose queues differ from the job's, and how many exist."""
    # The kernel counts the admin queue and prints the size zero based.
    planned = (str(job["live_io_queues"] + 1), str(job["live_io_queue_size"] - 1))
    wrong, controllers = [], 0
    for path in sorted(sysfs.glob("nvme*")):
        if (path / "transport").read_text().strip() != "rdma":
            continue
        controllers += 1
        queues = (path / "queue_count").read_text().strip()
        depth = (path / "sqsize").read_text().strip()
        if (queues, depth) != planned:
            wrong.append(f"{path.name}: queue_count {queues}, sqsize {depth}")
    return controllers, wrong


def traffic(kind, before, after, address, minimum_bytes):
    """What the data network carried between two host samples, and why that is
    not enough. TCP stores show as bytes of the interface that holds `address`;
    TideHunter's RDMA does not, so its operation counts must grow."""
    if kind == "tidehunter":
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
    problem = (None if moved >= minimum_bytes
               else f"{name} moved {moved} bytes, the data alone is {minimum_bytes}")
    return {"interface": name, "bytes": moved}, problem


def filled_keys(metrics):
    """Keys the fill has completed, from the client's live Prometheus text."""
    return int(sum(float(line.rsplit(" ", 1)[1]) for line in metrics.splitlines()
                   if line.startswith("kv_comparison_keys_completed_total{")
                   and 'phase="preload"' in line))


class Judge:
    """Applies the per-cell stop rules to each new entry of `cells.json`."""

    def __init__(self, result, floors):
        self.result, self.floors = result, floors
        self.judged_cells = 0

    def __call__(self):
        path = self.result / "cells.json"
        if not path.is_file():
            return
        cells = json.loads(path.read_text())
        problems = []
        for cell in cells[self.judged_cells:]:
            problems += store_trial.cell_problems(cell, self.floors)
        self.judged_cells = len(cells)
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
        moved, problem = traffic(self.kind, self.network_before, self.sample_network(),
                                 self.floors["data_address"], keys * self.job["value_size"])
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
        if (len(nodes) < SERVER_HOSTS
                or len(nodes) != SERVER_HOSTS and controller.local_mode is None):
            raise ValueError(f"the store comparison runs on {SERVER_HOSTS} storage hosts")
        self.servers = [node["rdma_address"] for node in nodes[:SERVER_HOSTS]]

    def call(self, index, operation, role="server", timeout=180, export=False):
        store = self.job["store"]
        root = Path(self.controller.config["fleet"]["data_root"])
        planned = {**store_trial.STORES[store]["settings"], **self.floors["settings"]}
        request = {"store": store, "role": role, "host": index + 1,
                   "run": self.controller.config["prefix"],
                   "directory": str(root / "store-trial" / f"{store}-{role}-{index + 1}"),
                   "address": self.coordinator if index < 0 else self.servers[index],
                   "pd_address": self.coordinator, "addresses": self.servers,
                   "cpus": self.floors["server_cpus"], "memory_mib": self.floors["server_memory_mib"],
                   "settings": planned, "wrong_settings": self.floors["wrong_settings"]}
        result = self.controller.request(index, {"action": "store_trial", "operation": operation,
                                                 "request": request},
                                         case=self.job["case_id"], timeout=timeout, export=export)
        name = f"{operation}-{role}-{index + 1}-{time.monotonic_ns()}.json"
        (self.directory / "hosts").mkdir(exist_ok=True)
        (self.directory / "hosts" / name).write_text(json.dumps(result, sort_keys=True))
        return result

    def servers_call(self, operation, **kwargs):
        return [self.call(index, operation, **kwargs) for index in range(SERVER_HOSTS)]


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
    return server_options(store, hosts.servers, hosts.coordinator)


def run_client(controller, job, config, directory, deadline_seconds, watch, environment):
    """Run `kv-research`; `watch()` may raise to stop it."""
    binary = Path(controller.config["binary"])
    path = directory / "config.json"
    path.write_text(json.dumps(config, indent=2, sort_keys=True))
    argv = [binary, "--config", path, "--output", directory / "result"]
    if job["store"] == "tidehunter" and controller.local_mode is None:
        argv = ["systemd-run", "--scope", "--quiet",
                "--property", f"MemoryMax={store_trial.TIDEHUNTER_COORDINATOR_MEMORY_MIB}M",
                "--property", "MemorySwapMax=0", *argv]
    with (directory / "client.log").open("w") as log:
        process = subprocess.Popen([str(part) for part in argv], stdout=log, stderr=subprocess.STDOUT,
                                   env=environment)
        end = time.monotonic() + min(deadline_seconds + 120, max(60, controller.remaining()))
        try:
            while process.poll() is None:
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


def run_case(controller, job, api_module):
    _job_validate(job)
    if controller.config.get("spec", {}).get("selection") != job["selection"]:
        raise api_module.SafetyError("store-comparison selection differs from admitted fleet")
    if "test_limits" in job and controller.local_mode is None:
        raise api_module.SafetyError("test limits are for local correctness runs, never a cloud fleet")
    job = dict(job)
    api_module.apply_case_namespace(job, job, controller.config["prefix"])
    floors = job_limits(job)
    floors["client_cpus"] = os.cpu_count()
    floors["data_address"] = controller.config["fleet"]["coordinator"]["rdma_address"]
    store = job["store"]
    kind = store_trial.STORES[store]["kind"]
    fleet = controller.config["fleet"]
    if (kind == "tidehunter" and controller.local_mode is None
            and (fleet["server_cpus"], fleet["server_memory_mib"])
            != (store_trial.SERVER_CPUS, store_trial.TIDEHUNTER_OWNER_MEMORY_MIB)):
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
            receipt["images"] = [hosts.call(index, "images") for index in range(-1, SERVER_HOSTS)]
        if kind == "tidehunter":
            options = controller.prepare_tide(job, directory)
        else:
            options = start_servers(hosts, store)
        geometry = []

        def observe_queues():
            # Local rehearsals have no NVMe-oF controller to read.
            if kind == "tidehunter" and not geometry and controller.local_mode is None:
                controllers, wrong = queue_geometry_problems(job)
                if wrong:
                    raise RuntimeError("NVMe queues differ from the plan: " + "; ".join(wrong))
                if controllers >= SERVER_HOSTS:
                    geometry.append(controllers)

        def fill_checks():
            """What must hold before the first measured row, beside the network
            and the rate: the queues were seen, or the blob files are as planned."""
            if kind == "tidehunter":
                observe_queues()
                seen = geometry or controller.local_mode is not None
                return [] if seen else ["the NVMe queue settings were never observed"]
            receipt["blob_bytes_at_fill"] = blobs = [
                row["blob_bytes"] for row in hosts.servers_call("blobs")]
            problem = store_trial.blob_problem(store, blobs)
            return [problem] if problem else []

        watch = Watch(job, kind, floors, directory / "result",
                      lambda: hosts.call(-1, "net"), fill_checks)

        def tick():
            observe_queues()
            watch()

        deadline_seconds = fill_deadline_seconds(job)
        config = client_config(job, options, controller.config["source_revision"], deadline_seconds)
        run_client(controller, job, config, directory, deadline_seconds, tick,
                   api_module.environment(controller.config))
        watch()
        cells = json.loads((directory / "result/cells.json").read_text())
        planned = [cell["name"] for cell in job["cells"]]
        receipt["cells"] = cells
        receipt["fill"] = watch.fill
        if "reread" in job:
            again, error = contained_reread(
                lambda: reread(controller, job, options, floors, directory / "reread",
                               api_module.environment(controller.config)),
                directory / "reread")
            if error:
                receipt["reread_error"] = error
                print(f"store-trial {job['case_id']}: reread failed: {error}", flush=True)
            cells += again
            planned += [cell["name"] for cell in again]
        receipt["time_inside_calls"] = {cell["name"]: store_trial.time_inside_calls(cell)
                                        for cell in cells if cell.get("exposure_ns")}
        receipt["client_limited"] = {cell["name"]: share for cell in cells
                                     if (share := store_trial.client_limited(cell, floors)) is not None}
        problems = []
        missing = [name for name in planned if name not in receipt["time_inside_calls"]]
        if missing:
            problems.append("cells without a result: " + ", ".join(missing))
        if watch.fill is None:
            problems.append("the fill was never judged")
        if kind != "tidehunter":
            blobs = [row["blob_bytes"] for row in hosts.servers_call("blobs")]
            receipt["blob_bytes"] = blobs
            problem = store_trial.blob_problem(store, blobs)
            if problem:
                problems.append(problem)
        if problems:
            raise RuntimeError("; ".join(problems))
        receipt["status"] = "completed"
    except BaseException as error:
        failure = error
        receipt["error"] = f"{type(error).__name__}: {error}"[:4000]
    finally:
        teardown = []
        try:
            if kind == "tidehunter":
                controller.stop_tide()
            else:
                for index in range(SERVER_HOSTS):
                    teardown.append(hosts.call(index, "stop", timeout=900, export=True))
                if kind == "tikv":
                    teardown.append(hosts.call(-1, "stop", role="pd", timeout=300, export=True))
        except Exception as error:
            receipt["teardown_error"] = f"{type(error).__name__}: {error}"[:2000]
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
