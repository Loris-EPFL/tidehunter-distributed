"""3FS (branch vnext, KVCache client) of the store comparison: pins, settings as
data, config files, and the cluster setup on one or several hosts.

`python3 threefs_store.py smoke --source DIR --device rocep3s0f0 --address IP`
runs the whole setup on one host with real RDMA and checks writes and reads with
`kvcache-bench`. It is a correctness run, not a measurement.
"""

import argparse
import copy
import json
import os
import re
import shutil
import subprocess
import time
import tomllib
from pathlib import Path

COMMIT = "20e7166e210ee281e4a9994f148545c1e6a21006"
IMAGES = {name: f"3fs-{name}:{COMMIT[:7]}" for name in ("mgmtd", "storage", "admin-cli")}
FDB_IMAGE = ("foundationdb/foundationdb:7.1.11@sha256:"
             "4993377ef6ac36cf3e49b876a5bf283f97ccecf8cfa36e8a0936a68ccd086f57")
STORAGE_NODES = 3
TABLE = "bench_demo"
# Our Google `irdma` devices report 14 scatter-gather entries; 3FS asks for 16
# and aborts.
MAX_SGE = 14

# What the comparison changes against the shipped defaults (given beside each).
COMPARISON = {
    "max_sge": MAX_SGE,                          # shipped 16
    "sync_when_write": False,                    # shipped True: a write waits for the metadata sync
    "exact_chunk_size": False,                   # shipped False; True for the 4 KiB cells (32 KiB slot)
    "read_cr_buffer_size": "4KB",                # shipped 0: metadata, then data
    "read_update_all_replicas_access_ts": False, # shipped True: a read also writes
    # A cache refuses to overwrite a young value; a store must not. Shipped 30 s.
    "overwrite_existing_after": "0s",
    "targets_per_node": 8,
    "rdmabuf_count": 1024,                       # shipped 1024 x 4 MB
    "big_rdmabuf_count": 64,                     # shipped 64 x 64 MB
    "hot_chunk_cache": "24GB",                   # shipped 4 GB; 3FS reads bypass the page cache
    "server_memory_mib": 40 * 1024,
    "server_cpus": 16,
    "client_connections": 8,                     # demo 2
    "client_requests_per_server": 32,            # demo admin_cli 2
}
# What one small machine replaces in a correctness run.
TEST = {**COMPARISON, "targets_per_node": 4, "rdmabuf_count": 32, "big_rdmabuf_count": 2,
        "hot_chunk_cache": "256MB", "server_memory_mib": 6 * 1024, "server_cpus": 4}


def ibsocket_paths(defaults):
    """Every table of the shipped default file that owns an `ibsocket`."""
    return [match.group(1) for match in re.finditer(r"^\[(\S+)\.ibsocket\]$", defaults, re.MULTILINE)]


def set_path(document, path, key, value):
    """Set `key` in the table `path`; arrays of tables get it in every entry."""
    tables = [document]
    for part in path.split("."):
        found = []
        for table in tables:
            child = table.setdefault(part, {})
            found += child if isinstance(child, list) else [child]
        tables = found
    for table in tables:
        table[key] = value


def toml_text(document):
    """TOML for nested tables, arrays of tables, strings, numbers, booleans and lists."""
    lines = []

    def scalar(value):
        if isinstance(value, bool):
            return "true" if value else "false"
        if isinstance(value, list):
            return "[" + ", ".join(scalar(item) for item in value) + "]"
        return json.dumps(value) if isinstance(value, str) else str(value)

    def tables(value):
        return isinstance(value, list) and value and all(isinstance(item, dict) for item in value)

    def emit(table, prefix):
        for key, value in table.items():
            if not isinstance(value, dict) and not tables(value):
                lines.append(f"{key} = {scalar(value)}")
        for key, value in table.items():
            name = f"{prefix}{key}"
            if isinstance(value, dict):
                lines.append(f"[{name}]")
                emit(value, name + ".")
            elif tables(value):
                for item in value:
                    lines.append(f"[[{name}]]")
                    emit(item, name + ".")

    emit(document, "")
    return "\n".join(lines) + "\n"


class Sources:
    """The demo files of the pinned checkout and the shipped default files."""

    def __init__(self, source, address):
        source, self.address = Path(source), address
        self.demo = source / "deploy/demo/kvcache"
        self.defaults = source / "runtime/configs"

    def load(self, name):
        # The demo's README replaces this documentation address by the host's.
        return tomllib.loads((self.demo / name).read_text().replace("192.0.2.1", self.address))

    def sges(self, document, default_name, sge, prefix="", into=""):
        """Set `max_sge` in every `ibsocket` owner that the shipped file
        `default_name` lists under `prefix`, renamed to `into`."""
        for path in ibsocket_paths((self.defaults / default_name).read_text()):
            if path.startswith(prefix):
                set_path(document, into + path[len(prefix):] + ".ibsocket", "max_sge", sge)


def table_config(document, settings):
    """The one KVCache table, identical in every file that names it."""
    table = document["kvcache"]["table_configs"][0]
    table.update({
        # Values up to 64 KiB stay on the replicated chains: no erasure coding.
        "direct_write_ec_threshold": "1MB",
        "overwrite_existing_after": settings["overwrite_existing_after"],
        "read_cr_buffer_size": settings["read_cr_buffer_size"],
        "read_update_all_replicas_access_ts": settings["read_update_all_replicas_access_ts"],
    })


def client_limits(document, path, settings):
    set_path(document, path + ".net_client.io_worker.transport_pool", "max_connections",
             settings["client_connections"])
    set_path(document, path + ".traffic_control.read", "max_concurrent_requests_per_server",
             settings["client_requests_per_server"])
    set_path(document, path + ".traffic_control.read", "max_concurrent_requests", 128)


def configs(sources, settings, address, device, nodes):
    """{file name: text} of every host. `nodes` maps a storage node id to its
    (RDMA port, local port); one file set per node."""
    mgmtd = f"RDMA://{address}:8000"
    ib = {"device_filter": [device]}
    files = {}

    admin = sources.load("admin_cli.toml")
    admin["cluster_id"] = "trial"
    admin["mgmtd_client"]["mgmtd_server_addresses"] = [mgmtd]
    admin["ib_devices"] = ib
    client_limits(admin, "storage_client", settings)
    table_config(admin, settings)
    sources.sges(admin, "admin_cli.toml", settings["max_sge"])
    files["admin_cli.toml"] = admin

    for name in ("mgmtd_main_launcher.toml", "mgmtd_main.toml"):
        document = sources.load(name)
        if name.endswith("launcher.toml"):
            document["cluster_id"] = "trial"
            document["ib_devices"] = ib
        else:
            sources.sges(document, "mgmtd_main.toml", settings["max_sge"])
        files[name] = document

    for node, (rdma_port, local_port) in nodes.items():
        launcher = sources.load("server_launcher.toml")
        launcher["cluster_id"] = "trial"
        launcher["mgmtd_client"]["mgmtd_server_addresses"] = [mgmtd]
        launcher["ib_devices"] = ib
        sources.sges(launcher, "storage_main_launcher.toml", settings["max_sge"])
        files[f"server_launcher_{node}.toml"] = launcher

        storage = sources.load("storage_main.toml")
        groups = storage["server"]["base"]["groups"]
        groups[0]["listener"]["listen_port"], groups[1]["listener"]["listen_port"] = rdma_port, local_port
        server = storage["server"]
        server["targets"].update({"target_num_per_path": settings["targets_per_node"],
                                  "target_paths": ["/data"]})
        set_path(storage, "server.targets.storage_target", "exact_chunk_size", settings["exact_chunk_size"])
        set_path(storage, "server.targets.storage_target.kv_store", "sync_when_write",
                 settings["sync_when_write"])
        server["buffer_pool"].update({key: settings[key] for key in ("rdmabuf_count", "big_rdmabuf_count")})
        server["hot_chunk_cache"]["capacity"] = settings["hot_chunk_cache"]
        sources.sges(storage, "storage_main.toml", settings["max_sge"])
        files[f"storage_main_{node}.toml"] = storage

    client = sources.load("kvcache_launcher.toml")
    client["cluster_id"] = "trial"
    client["mgmtd"]["mgmtd_server_addresses"] = [mgmtd]
    client["ib_devices"] = ib
    sources.sges(client, "storage_main_launcher.toml", settings["max_sge"])
    files["kvcache_launcher.toml"] = client

    runtime = sources.load("kvcache.toml")
    table_config(runtime, settings)
    client_limits(runtime, "storage", settings)
    sources.sges(runtime, "admin_cli.toml", settings["max_sge"], prefix="storage_client.", into="storage.")
    sources.sges(runtime, "storage_main_launcher.toml", settings["max_sge"])
    files["kvcache.toml"] = runtime

    return {name: toml_text(document) for name, document in files.items()}


def chain_files(settings, node_ids):
    """One chain per target and one copy: chains.csv, cr.csv and the target list."""
    targets = []
    for index in range(settings["targets_per_node"]):
        for position, node in enumerate(node_ids, 1):
            chain = index * len(node_ids) + position
            targets.append((chain, node, position * 1_000_000 + index + 1))
    chains = "ChainId,TargetId\n" + "".join(f"{chain},{target}\n" for chain, _, target in targets)
    table = "ChainId\n" + "".join(f"{chain}\n" for chain, _, _ in targets)
    return chains, table, targets


def container(name, image, config_dir, data_dir=None, settings=None):
    """`docker run` of a 3FS process: host network, the RDMA devices, io_uring."""
    argv = ["docker", "run", "--network", "host", "--device", "/dev/infiniband",
            "--cap-add", "IPC_LOCK", "--security-opt", "seccomp=unconfined",
            "--ulimit", "memlock=-1", "--ulimit", "nofile=1048576:1048576",
            "-v", f"{config_dir}:/cfg", "-w", "/cfg"]
    if data_dir:
        argv += ["-v", f"{data_dir}:/data", "--detach", "--name", name,
                 "--cpus", str(settings["server_cpus"]),
                 "--memory", f"{settings['server_memory_mib']}m",
                 "--memory-swap", f"{settings['server_memory_mib']}m"]
    elif name:
        argv += ["--detach", "--name", name]
    else:
        argv += ["--rm"]
    return argv + [image]


def run(argv, timeout=120, check=True):
    done = subprocess.run([str(part) for part in argv], capture_output=True, text=True, timeout=timeout)
    if check and done.returncode:
        raise RuntimeError(f"{' '.join(map(str, argv[:12]))}...: {done.returncode}\n"
                           f"{(done.stdout + done.stderr)[-3000:]}")
    return done.stdout + done.stderr


class Cluster:
    """The setup of one host's smoke run; the same steps serve several hosts."""

    PREFIX = "threefs-smoke"

    def __init__(self, source, root, address, device, settings, wrong_settings=None):
        self.sources, self.root = Sources(source, address), Path(root)
        self.address, self.device, self.settings = address, device, settings
        # Reach the server files only: the read-back must reject them.
        self.wrong_settings = wrong_settings or {}
        self.nodes = {10001 + index: (8002 + 10 * index, 9002 + 10 * index) for index in range(STORAGE_NODES)}
        self.config = self.root / "cfg"

    def admin(self, *command, timeout=120, check=True):
        argv = container(None, IMAGES["admin-cli"], self.config)
        return run(argv + ["--cfg", "admin_cli.toml", "--", *command], timeout=timeout, check=check)

    def wait_nodes(self, pattern, count, seconds=90):
        deadline = time.monotonic() + seconds
        while True:
            listed = self.admin("list-nodes", check=False)
            if len(re.findall(pattern, listed)) >= count:
                return listed
            if time.monotonic() > deadline:
                raise RuntimeError(f"nodes not ready ({pattern}):\n{listed[-3000:]}")
            time.sleep(2)

    def names(self):
        return [f"{self.PREFIX}-{part}" for part in ("fdb", "mgmtd", *(str(n) for n in self.nodes))]

    def start(self):
        self.config.mkdir(parents=True)
        written = {**self.settings, **self.wrong_settings}
        for name, text in configs(self.sources, written, self.address, self.device, self.nodes).items():
            (self.config / name).write_text(text)
        cluster_file = f"trial:trial@{self.address}:4500"
        (self.config / "fdb.cluster").write_text(cluster_file + "\n")
        chains, table, targets = chain_files(self.settings, list(self.nodes))
        (self.config / "chains.csv").write_text(chains)
        (self.config / "cr.csv").write_text(table)
        fdb = f"{self.PREFIX}-fdb"
        run(["docker", "run", "--detach", "--name", fdb, "--network", "host",
             "-e", "FDB_NETWORKING_MODE=host", "-e", "FDB_PORT=4500",
             "-e", f"FDB_CLUSTER_FILE_CONTENTS={cluster_file}", "--memory", "4g", FDB_IMAGE])
        time.sleep(3)
        run(["docker", "exec", fdb, "fdbcli", "--exec", "configure new single memory"], timeout=60)
        token = re.search(r"Token\s+([^\s(]+)", self.admin("user-add", "--root", "--admin", "0", "root"))
        with (self.config / "admin_cli.toml").open("a") as config:
            config.write(f'[user_info]\nuid = 0\ngid = 0\ntoken = "{token.group(1)}"\n')
        self.admin("init-cluster", "1", "1048576", "4")
        mgmtd = container(f"{self.PREFIX}-mgmtd", IMAGES["mgmtd"], self.config)
        run(mgmtd + ["--app_config.node_id=1", "--launcher_cfg", "mgmtd_main_launcher.toml",
                     "--cfg", "mgmtd_main.toml"])
        self.wait_nodes("PRIMARY_MGMTD", 1)
        for node in self.nodes:
            data = self.root / f"data-{node}"
            data.mkdir()
            storage = container(f"{self.PREFIX}-{node}", IMAGES["storage"], self.config, data, self.settings)
            run(storage + [f"--app_config.node_id={node}", "--launcher_cfg", f"server_launcher_{node}.toml",
                           "--cfg", f"storage_main_{node}.toml"])
        self.wait_nodes("HEARTBEAT_CONNECTED", len(self.nodes))
        for chain, node, target in targets:
            self.admin("create-target", "--node-id", str(node), "--disk-index", "0",
                       "--chain-id", str(chain), "--target-id", str(target))
        self.admin("upload-chains", "chains.csv")
        self.admin("upload-chain-table", "1", "cr.csv", "--desc", "cr")
        deadline = time.monotonic() + 90
        while self.admin("list-chains").count("SERVING-UPTODATE") < len(targets):
            if time.monotonic() > deadline:
                raise RuntimeError("not every chain serves:\n" + self.admin("list-chains")[-3000:])
            time.sleep(2)
        self.admin("set-config", "-t", "KVCACHE", "-f", "kvcache.toml")
        return len(targets)

    def bench(self, size, operation, prefix, extra=()):
        verify = ["--verify"] if operation == "read" else []
        return self.admin("kvcache-bench", "--table", TABLE, "--prefix", prefix, "--bs", size,
                          "--trees", "64", "--rw", operation, *verify, *extra, timeout=300)

    def differences(self):
        """Where a running storage server differs from the plan, by its own report."""
        wanted = {("server", "targets", "storage_target", "exact_chunk_size"): self.settings["exact_chunk_size"],
                  ("server", "targets", "storage_target", "kv_store", "sync_when_write"):
                      self.settings["sync_when_write"],
                  ("server", "targets", "target_num_per_path"): self.settings["targets_per_node"],
                  ("server", "buffer_pool", "rdmabuf_count"): self.settings["rdmabuf_count"],
                  ("server", "forward_client", "io_worker", "ibsocket", "max_sge"): self.settings["max_sge"]}
        wrong = []
        for node in self.nodes:
            self.admin("get-config", "--node-id", str(node), "--output-file", f"real-{node}.toml")
            running = tomllib.loads((self.config / f"real-{node}.toml").read_text())
            for path, value in wanted.items():
                found = running
                for part in path:
                    found = found.get(part) if isinstance(found, dict) else None
                if found != value:
                    wrong.append(f"node {node} {'.'.join(path)}: planned {value!r}, running {found!r}")
        return wrong

    def sample(self):
        """Who carries the load: the client's QPs and threads, the CPU of the
        management processes."""
        pids = run(["pgrep", "-x", "kv-research"], check=False).split()
        # A QP's owner is named by its process or, in a container, by its thread.
        owners = {int(pid) for pid in pids}
        owners |= {int(task) for pid in pids for task in os.listdir(f"/proc/{pid}/task")
                   if os.path.isdir(f"/proc/{pid}/task")}
        listed = run(["rdma", "resource", "show", "qp"], check=False)
        queues = sum(int(found) in owners for found in re.findall(r"\bpid (\d+)\b", listed))
        threads = run(["ps", "-o", "nlwp=", "-C", "kv-research"], check=False).split()
        cpu = run(["docker", "stats", "--no-stream", "--format", "{{.Name}} {{.CPUPerc}}",
                   f"{self.PREFIX}-fdb", f"{self.PREFIX}-mgmtd"], check=False).split()
        return {"client_qps": queues, "client_threads": max(map(int, threads), default=0),
                "cpu_percent": dict(zip(cpu[::2], (float(value.rstrip("%")) for value in cpu[1::2])))}

    def client_options(self, value_bytes, settings):
        """Options of the `3fs` backend of `kv-research`, for a client that sees
        the configuration directory as `/cfg`."""
        return {"launcher": "/cfg/kvcache_launcher.toml", "table": TABLE, "max_value_bytes": value_bytes,
                "max_batch": 64, "request_timeout_ms": 10_000, "required_replication_factor": 1,
                "server_settings": settings}

    def client(self, binary, sdk, image, value_bytes, keys, kill=None, tag="run"):
        """A correctness run of `kv-research` through the adapter; returns its
        cells, the end of its output, the number planned and load samples.
        `kill` = (container, seconds) kills a server during the run."""
        import store_trial
        import store_trial_case
        batch = [store_trial._cell("read", 16, 5, batch=16), store_trial._cell("write", 16, 5, batch=16)]
        cells = [store_trial._cell("read", 16, 5), store_trial._cell("write", 16, 5),
                 store_trial._cell("mixed", 16, 5), *batch, store_trial._cell("read", 64, 5)]
        job = {"store": "kvrocks", "backend": "kvrocks", "value_size": value_bytes, "keys": keys,
               "cells": cells, "case_limit_seconds": 900, "fill_floor_keys_per_second": 100,
               "case_id": f"v{value_bytes}", "repeat": 0, "test_limits": {}, "owner_count": STORAGE_NODES,
               "selection": "smoke", "key_namespace_hex": "ab" * 16}
        options = self.client_options(value_bytes, self.settings)
        config = store_trial_case.client_config(job, options, "0" * 40, 600)
        config["backend"] = {"kind": "3fs", "options": options}
        name = f"{tag}-{value_bytes}"
        (self.config / f"client-{name}.json").write_text(json.dumps(config))
        argv = container(None, image, self.config)
        argv[-1:-1] = ["-v", f"{Path(binary).resolve().parent}:/client:ro", "-v", f"{sdk}:/sdk:ro",
                       "-e", "LD_LIBRARY_PATH=/sdk"]
        argv += [f"/client/{Path(binary).name}", "--config", f"client-{name}.json",
                 "--output", f"result-{name}"]
        log = self.config / f"client-{name}.out"
        samples, started = [], time.monotonic()
        with log.open("w") as output:
            process = subprocess.Popen([str(part) for part in argv], stdout=output, stderr=subprocess.STDOUT)
            while process.poll() is None:
                if time.monotonic() - started > 900:
                    process.kill()
                    break
                if kill and time.monotonic() - started > kill[1]:
                    run(["docker", "kill", kill[0]])
                    kill = None
                samples.append(self.sample())
                time.sleep(3)
        process.wait(timeout=60)
        cells_file = self.config / f"result-{name}/cells.json"
        found = json.loads(cells_file.read_text()) if cells_file.is_file() else []
        keys_of = ("name", "succeeded", "errors_or_wrong_values", "timeouts_or_unknown_mutations", "error")
        rows = []
        for cell in found:
            row = {key: cell.get(key) for key in keys_of}
            if cell.get("exposure_ns"):
                row["inside_calls"] = round(store_trial.time_inside_calls(cell), 2)
            rows.append(row)
        load = {"client_qps": max((s["client_qps"] for s in samples), default=0),
                "client_threads": max((s["client_threads"] for s in samples), default=0),
                "cpu_percent_max": {name: max(s["cpu_percent"].get(name, 0) for s in samples)
                                    for s in samples for name in s["cpu_percent"]}}
        return rows, log.read_text()[-2000:], len(cells), load

    def logs(self, directory):
        directory.mkdir(parents=True, exist_ok=True)
        for name in self.names():
            state = run(["docker", "inspect", "--format", "{{.State.Status}} {{.State.ExitCode}}", name], check=False)
            (directory / f"{name}.log").write_text(
                state + run(["docker", "logs", "--tail", "400", name], check=False))
        # The servers write their logs beside their configuration.
        for path in self.config.glob("*.log"):
            shutil.copyfile(path, directory / path.name)

    def stop(self):
        for name in self.names():
            run(["docker", "rm", "--force", "--volumes", name], check=False)
        if self.root.exists():
            # The servers run as root inside their containers.
            run(["docker", "run", "--rm", "-v", f"{self.root.parent}:/parent", "--entrypoint", "rm",
                 IMAGES["storage"], "-rf", f"/parent/{self.root.name}"], check=False)


def smoke(arguments):
    settings = copy.deepcopy(TEST)
    settings.update(json.loads(arguments.settings))
    cluster = Cluster(arguments.source, arguments.root, arguments.address, arguments.device, settings,
                      json.loads(arguments.wrong_settings))
    cluster.stop()
    try:
        print("targets", cluster.start(), flush=True)
        wrong = cluster.differences()
        print("differences", wrong, flush=True)
        if cluster.wrong_settings:
            if not wrong:
                raise RuntimeError("a wrong setting was not seen by the read-back")
            return
        if wrong:
            raise RuntimeError("the running settings differ from the plan")
        for size in arguments.sizes.split(","):
            for operation in ("write", "read"):
                print(f"== {size} {operation}\n" + cluster.bench(size, operation, f"s{size}")[-1500:], flush=True)
            used = run(["du", "-sc", "--block-size=1", *(cluster.root / f"data-{n}" for n in cluster.nodes)],
                       check=False).split()
            print(f"== {size} data directory bytes {used[-2]}", flush=True)
        if arguments.client:
            for size, keys in ((4096, 20_000), (16_384, 10_000), (65_536, 2_000)):
                cells, output, planned, load = cluster.client(arguments.client, arguments.sdk,
                                                              arguments.client_image, size, keys)
                for cell in cells:
                    print(size, json.dumps(cell), flush=True)
                print(size, "load", json.dumps(load), flush=True)
                if len(cells) != planned:
                    print(output, flush=True)
                    raise RuntimeError(f"{len(cells)} of {planned} cells at {size} bytes")
            cells, output, planned, _ = cluster.client(arguments.client, arguments.sdk, arguments.client_image,
                                                       4096, 20_000, kill=(f"{cluster.PREFIX}-10002", 12),
                                                       tag="killed")
            print("killed", json.dumps(cells), flush=True)
            if len(cells) == planned and not any(cell["timeouts_or_unknown_mutations"] or
                                                  cell["errors_or_wrong_values"] for cell in cells):
                raise RuntimeError("a killed storage server did not fail the run")
    finally:
        cluster.logs(Path(arguments.logs))
        cluster.stop()


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("command", choices=["smoke"])
    parser.add_argument("--source", required=True, help="pinned 3FS checkout with runtime/configs")
    parser.add_argument("--root", default=os.path.expanduser("~/th/3fs/smoke"))
    parser.add_argument("--logs", default=os.path.expanduser("~/th/3fs/smoke-logs"))
    parser.add_argument("--address", required=True, help="IPv4 address of the RDMA interface")
    parser.add_argument("--device", required=True)
    parser.add_argument("--sizes", default="4KB,16KB,64KB")
    parser.add_argument("--settings", default="{}", help="JSON replacing entries of the settings")
    parser.add_argument("--client", help="a `kv-research` built with the `threefs` feature")
    parser.add_argument("--sdk", help="directory of libhf3fs_kvcache.so")
    parser.add_argument("--client-image", default=f"3fs-build-env:{COMMIT[:7]}",
                        help="an image with the client's shared libraries")
    parser.add_argument("--wrong-settings", default="{}",
                        help="JSON written to the servers but not planned; the run ends at the read-back")
    smoke(parser.parse_args())


if __name__ == "__main__":
    main()
