"""3FS (branch vnext, KVCache client) of the store comparison: pins, settings as
data, config files, and the cluster setup on one or several hosts.

`smoke` runs the whole setup on one host with real RDMA and checks writes and
reads: a correctness run, not a measurement. `trial` is the paid test on several
hosts, in two parts with a stop after the first. `agent` is what a storage host
of a trial runs: it takes commands from a mailbox (a bucket, or a directory in a
local rehearsal), because the guests have no SSH path.
"""

import argparse
import contextlib
import copy
import hashlib
import json
import math
import os
import re
import shutil
import subprocess
import threading
import time
import tomllib
import urllib.error
import urllib.parse
import urllib.request
from pathlib import Path

COMMIT = "20e7166e210ee281e4a9994f148545c1e6a21006"
IMAGES = {name: f"3fs-{name}:{COMMIT[:7]}" for name in ("mgmtd", "storage", "admin-cli")}
FDB_IMAGE = ("foundationdb/foundationdb:7.1.11@sha256:"
             "4993377ef6ac36cf3e49b876a5bf283f97ccecf8cfa36e8a0936a68ccd086f57")
STORAGE_NODES = 3
TABLE = "bench_demo"
# More than the keys in flight: a fill that was killed resumes this far before
# the count it had completed.
RESUME_OVERLAP = 10_000
# Our Google `irdma` devices report 14 scatter-gather entries; 3FS asks for 16
# and aborts.
MAX_SGE = 14

# What the comparison changes against the shipped defaults (given beside each).
COMPARISON = {
    "max_sge": MAX_SGE,                          # shipped 16
    "sync_when_write": False,                    # shipped True: a write waits for the metadata sync
    "exact_chunk_size": True,                    # shipped False: 64 KiB slots; True allows 32 KiB
    "read_cr_buffer_size": "4KB",                # shipped 0: metadata, then data
    "read_update_all_replicas_access_ts": False, # shipped True: a read also writes
    # A cache refuses to overwrite a young value; a store must not. Shipped 30 s.
    "overwrite_existing_after": "0s",
    "targets_per_node": 8,
    # 35 M values of 4 KiB to 48 GiB of memory in all, about 3 to 1 as for the
    # other stores; 3FS reads bypass the page cache.
    "rdmabuf_count": 410,                        # shipped 1024 x 4 MB
    "big_rdmabuf_count": 26,                     # shipped 64 x 64 MB
    "hot_chunk_cache": "6400MB",                 # shipped 4 GB
    "server_memory_mib": 40 * 1024,              # as every store (store_trial.SERVER_MEMORY_MIB)
    "server_cpus": 16,
    "client_connections": 8,                     # demo 2
    "client_requests_per_server": 32,            # demo admin_cli 2
    # Each of the client's network pools. Shipped 2. The library runs every
    # call on the processing threads of its own network client (`client`), not
    # of the storage client's: two threads then run at full load while the
    # servers idle.
    "client_proc_threads": 16,
    "client_io_threads": 8,
    # 0: the demo's pools (4 io, 8 processing, 4 read and 8 write threads);
    # else each of the four has this many, as 32 in the shipped file.
    "server_pools": 0,
    "merge_pending_read_batches": False,         # shipped False
    "log_level": "INFO",                         # the admin's demo file logs at debug level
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


def client_pool(document, settings):
    """The threads of the KVCache library's own network client."""
    for pool in ("proc", "io"):
        set_path(document, "client.thread_pool", f"num_{pool}_threads", settings[f"client_{pool}_threads"])

def client_limits(document, path, settings):
    # Reads go over `net_client`, writes over `net_client_for_updates`.
    for net in (".net_client", ".net_client_for_updates"):
        set_path(document, path + net + ".io_worker.transport_pool", "max_connections",
                 settings["client_connections"])
        for pool in ("proc", "io"):
            set_path(document, path + net + ".thread_pool", f"num_{pool}_threads", settings[f"client_{pool}_threads"])
    # Writes the same as reads; shipped 32 in flight, 8 per server.
    for operation in ("read", "write"):
        set_path(document, f"{path}.traffic_control.{operation}", "max_concurrent_requests_per_server",
                 settings["client_requests_per_server"])
        set_path(document, f"{path}.traffic_control.{operation}", "max_concurrent_requests", 128)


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
    admin["log"] = f"{settings['log_level']}:normal; normal=file:path=cli.log,async=true,sync_level=ERR"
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
        # The demo serves the admin's `Core` service on loopback, and the admin
        # runs on the client host. TCP, not RDMA: a client that retries a write
        # takes any RDMA address of the node, and `Core`'s does not know writes.
        groups[1]["network_type"] = "TCP"
        server = storage["server"]
        server["targets"].update({"target_num_per_path": settings["targets_per_node"],
                                  "target_paths": ["/data"]})
        set_path(storage, "server.targets.storage_target", "exact_chunk_size", settings["exact_chunk_size"])
        set_path(storage, "server.targets.storage_target.kv_store", "sync_when_write",
                 settings["sync_when_write"])
        server["buffer_pool"].update({key: settings[key] for key in ("rdmabuf_count", "big_rdmabuf_count")})
        server["hot_chunk_cache"]["capacity"] = settings["hot_chunk_cache"]
        sources.sges(storage, "storage_main.toml", settings["max_sge"])
        if pool := settings["server_pools"]:
            set_path(storage, "server.base.thread_pool", "num_io_threads", pool)
            set_path(storage, "server.base.thread_pool", "num_proc_threads", pool)
            set_path(storage, "server.aio_read_worker", "num_threads", pool)
            set_path(storage, "server.storage.write_worker", "num_threads", pool)
        files[f"storage_main_{node}.toml"] = storage

    client = sources.load("kvcache_launcher.toml")
    client["cluster_id"] = "trial"
    client["mgmtd"]["mgmtd_server_addresses"] = [mgmtd]
    client["ib_devices"] = ib
    sources.sges(client, "storage_main_launcher.toml", settings["max_sge"])
    client_pool(client, settings)
    files["kvcache_launcher.toml"] = client

    runtime = sources.load("kvcache.toml")
    table_config(runtime, settings)
    client_limits(runtime, "storage", settings)
    set_path(runtime, "storage.traffic_control", "merge_pending_read_batches", settings["merge_pending_read_batches"])
    client_pool(runtime, settings)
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


class DirectoryMailbox:
    def __init__(self, path):
        self.path = Path(path)

    def put(self, name, data):
        target = self.path / name
        target.parent.mkdir(parents=True, exist_ok=True)
        partial = target.with_name(target.name + ".partial")
        partial.write_bytes(data)
        partial.rename(target)

    def get(self, name):
        target = self.path / name
        return target.read_bytes() if target.is_file() else None


class BucketMailbox:
    """`gs://bucket/prefix` through the JSON API with the guest's own token."""

    def __init__(self, url):
        self.bucket, _, self.prefix = url.removeprefix("gs://").partition("/")

    def _send(self, url, data=None):
        token = urllib.request.urlopen(urllib.request.Request(
            "http://metadata.google.internal/computeMetadata/v1/instance/service-accounts/default/token",
            headers={"Metadata-Flavor": "Google"}), timeout=10)
        request = urllib.request.Request(url, data=data, headers={
            "Authorization": "Bearer " + json.load(token)["access_token"],
            "Content-Type": "application/octet-stream"})
        with urllib.request.urlopen(request, timeout=600) as response:
            return response.read()

    def put(self, name, data):
        query = urllib.parse.urlencode({"uploadType": "media", "name": f"{self.prefix}/{name}"})
        self._send(f"https://storage.googleapis.com/upload/storage/v1/b/{self.bucket}/o?{query}", data)

    def get(self, name):
        item = urllib.parse.quote(f"{self.prefix}/{name}", safe="")
        try:
            return self._send(f"https://storage.googleapis.com/storage/v1/b/{self.bucket}/o/{item}?alt=media")
        except urllib.error.HTTPError as error:
            if error.code == 404:
                return None
            raise


def mailbox(url):
    return BucketMailbox(url) if url.startswith("gs://") else DirectoryMailbox(url)


class Remote:
    """One storage host behind its mailbox agent."""

    def __init__(self, box, node):
        self.box, self.node, self.sequence = box, node, 0

    def run(self, argv, files=None, timeout=300, check=True):
        self.sequence += 1
        order = {"argv": [str(part) for part in argv], "files": files or {}, "timeout": timeout}
        self.box.put(f"node-{self.node}/order-{self.sequence}", json.dumps(order).encode())
        deadline = time.monotonic() + timeout + 60
        while (found := self.box.get(f"node-{self.node}/answer-{self.sequence}")) is None:
            if time.monotonic() > deadline:
                raise RuntimeError(f"storage host {self.node} did not answer: {order['argv'][:6]}")
            time.sleep(1)
        answer = json.loads(found)
        if check and answer["code"]:
            raise RuntimeError(f"storage host {self.node}: {order['argv'][:8]}: {answer['output'][-3000:]}")
        return answer["output"]


def agent(box, node):
    """Execute the orders for one storage host, in order, until `stop`."""
    sequence = 1
    while True:
        found = box.get(f"node-{node}/order-{sequence}")
        if found is None:
            time.sleep(1)
            continue
        order = json.loads(found)
        if order["argv"] == ["stop"]:
            box.put(f"node-{node}/answer-{sequence}", json.dumps({"code": 0, "output": ""}).encode())
            return
        for path, text in order["files"].items():
            Path(path).parent.mkdir(parents=True, exist_ok=True)
            Path(path).write_text(text)
        try:
            done = subprocess.run(order["argv"], capture_output=True, text=True, errors="replace",
                                  timeout=order["timeout"])
            answer = {"code": done.returncode, "output": (done.stdout + done.stderr)[-200_000:]}
        except (OSError, subprocess.TimeoutExpired) as error:
            answer = {"code": -1, "output": str(error)}
        box.put(f"node-{node}/answer-{sequence}", json.dumps(answer).encode())
        sequence += 1


def run(argv, timeout=120, check=True):
    done = subprocess.run([str(part) for part in argv], capture_output=True, text=True, timeout=timeout)
    if check and done.returncode:
        raise RuntimeError(f"{' '.join(map(str, argv[:12]))}...: {done.returncode}\n"
                           f"{(done.stdout + done.stderr)[-3000:]}")
    return done.stdout + done.stderr


class Cluster:
    """The setup of one host's smoke run; the same steps serve several hosts."""

    PREFIX = "threefs-smoke"

    def __init__(self, source, root, address, device, settings, wrong_settings=None, box=None):
        self.sources, self.root = Sources(source, address), Path(root)
        # Without a mailbox every storage server runs on this host.
        self.box = box
        self.address, self.device, self.settings = address, device, settings
        # Reach the server files only: the read-back must reject them.
        self.wrong_settings = wrong_settings or {}
        self.nodes = {10001 + index: (8002 + 10 * index, 9002 + 10 * index) for index in range(STORAGE_NODES)}
        self.config = self.root / "cfg"
        self.remotes = {node: Remote(box, node) for node in self.nodes} if box else {}

    def on(self, node, argv, **options):
        """Run `argv` where storage server `node` runs."""
        remote = self.remotes.get(node)
        if remote:
            return remote.run(argv, **options)
        options.pop("files", None)
        return run(argv, **options)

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
            files = {str(self.config / name): (self.config / name).read_text()
                     for name in ("fdb.cluster", f"server_launcher_{node}.toml", f"storage_main_{node}.toml")}
            self.on(node, ["mkdir", "-p", self.root / f"data-{node}"], files=files)
            self.start_server(node)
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


    def rewrite(self):
        """The configuration files of the present settings, for admin and
        clients, and for the servers when they start next."""
        written = configs(self.sources, self.settings, self.address, self.device, self.nodes)
        for name, text in written.items():
            path = self.config / name
            # The admin's token was appended to its file after the start.
            old = path.read_text() if name == "admin_cli.toml" else ""
            path.write_text(text + old[old.find("[user_info]"):] if "[user_info]" in old else text)
        self.admin("set-config", "-t", "KVCACHE", "-f", "kvcache.toml")

    def save(self, **found):
        """What a resumed trial needs: the settings in use and the value size."""
        path = self.root / "resume.json"
        saved = json.loads(path.read_text()) if path.is_file() else {}
        path.write_text(json.dumps({**saved, "settings": self.settings, **found}))
        return saved

    def saved(self):
        return json.loads((self.root / "resume.json").read_text())

    def attach(self):
        """Take over servers that run and hold data, after the trial that
        started them was killed: continue its mailbox and give the clients the
        configuration of this run."""
        for node, remote in self.remotes.items():
            while self.box.get(f"node-{node}/order-{remote.sequence + 1}") is not None:
                remote.sequence += 1
        self.settings = self.saved()["settings"]
        self.rewrite()
        return len(chain_files(self.settings, list(self.nodes))[2])

    def start_server(self, node):
        storage = container(f"{self.PREFIX}-{node}", IMAGES["storage"], self.config, self.root / f"data-{node}",
                            self.settings)
        self.on(node, storage + [f"--app_config.node_id={node}", "--launcher_cfg",
                                 f"server_launcher_{node}.toml", "--cfg", f"storage_main_{node}.toml"])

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
                  ("server", "buffer_pool", "big_rdmabuf_count"): self.settings["big_rdmabuf_count"],
                  ("server", "hot_chunk_cache", "capacity"): self.settings["hot_chunk_cache"],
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

    def client(self, binary, sdk, image, value_bytes, keys, kill=None, tag="run", cells=None,
               deadline_seconds=900, reopen=False, progress=None, preload_batch=1, preload_start=0):
        """A run of `kv-research` through the adapter; returns its cells, the end
        of its output, the number planned and load samples. Without `cells` it is
        the short correctness set. `kill` = (container, seconds) kills a server
        during the run."""
        import store_trial
        import store_trial_case
        if cells is None:
            batch = [store_trial._cell("read", 16, 5, batch=16), store_trial._cell("write", 16, 5, batch=16)]
            cells = [store_trial._cell("read", 16, 5), store_trial._cell("write", 16, 5),
                     store_trial._cell("mixed", 16, 5), *batch, store_trial._cell("read", 64, 5)]
        job = {"store": "kvrocks", "backend": "kvrocks", "value_size": value_bytes, "keys": keys,
               "cells": cells, "case_limit_seconds": deadline_seconds, "fill_floor_keys_per_second": 100,
               "case_id": f"v{value_bytes}", "repeat": 0, "test_limits": {}, "owner_count": STORAGE_NODES,
               "selection": "smoke",
               "key_namespace_hex": hashlib.sha256(f"3fs-{value_bytes}".encode()).hexdigest()[:32]}
        options = self.client_options(value_bytes, self.settings)
        # With `reopen` the client reads every key back once before the cells.
        config = store_trial_case.client_config(job, options, "0" * 40, deadline_seconds,
                                                cells if reopen else None)
        config["backend"] = {"kind": "3fs", "options": options}
        if preload_batch > 1:
            config["phases"]["preload_batch"] = preload_batch
        if preload_start:
            config["phases"]["preload_start"] = preload_start
        name = f"{tag}-{value_bytes}"
        # The client wants a fresh output directory; keep a killed attempt's.
        earlier = self.config / f"result-{name}"
        if earlier.exists():
            earlier.rename(earlier.with_name(f"{earlier.name}-{time.time_ns()}"))
        (self.config / f"client-{name}.json").write_text(json.dumps(config))
        argv = container(None, image, self.config)
        argv[-1:-1] = ["-v", f"{Path(binary).resolve().parent}:/client:ro", "-v", f"{sdk}:/sdk:ro",
                       "-e", "LD_LIBRARY_PATH=/sdk", "--entrypoint", f"/client/{Path(binary).name}"]
        argv += ["--config", f"client-{name}.json", "--output", f"result-{name}"]
        log = self.config / f"client-{name}.out"
        samples, started = [], time.monotonic()
        with log.open("w") as output:
            process = subprocess.Popen([str(part) for part in argv], stdout=output, stderr=subprocess.STDOUT)
            while process.poll() is None:
                if time.monotonic() - started > deadline_seconds:
                    process.kill()
                    break
                if kill and time.monotonic() - started > kill[1]:
                    run(["docker", "kill", kill[0]])
                    kill = None
                samples.append(self.sample())
                if progress:
                    progress(name, samples[-1])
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
            node = next((node for node in self.nodes if name.endswith(f"-{node}")), None)
            state = self.on(node, ["docker", "inspect", "--format", "{{.State.Status}} {{.State.ExitCode}}", name],
                            check=False)
            (directory / f"{name}.log").write_text(
                state + self.on(node, ["docker", "logs", "--tail", "400", name], check=False))
        # The servers write their logs beside their configuration.
        for path in self.config.glob("*.log"):
            shutil.copyfile(path, directory / path.name)
        for node in self.remotes:
            (directory / f"storage-{node}.err.log").write_text(
                self.on(node, ["tail", "-n", "400", self.config / "Storage.err.log"], check=False))

    def stop(self):
        for name in self.names():
            node = next((node for node in self.nodes if name.endswith(f"-{node}")), None)
            self.on(node, ["docker", "rm", "--force", "--volumes", name], check=False)
        # The servers run as root inside their containers.
        remove = ["docker", "run", "--rm", "-v", f"{self.root.parent}:/parent", "--entrypoint", "rm",
                  IMAGES["storage"], "-rf", f"/parent/{self.root.name}"]
        for node in self.remotes:
            self.on(node, remove, check=False)
        if self.root.exists():
            run(remove, check=False)

    def server_load(self):
        """Memory and busiest threads of every storage server and bytes its host's
        local SSDs took."""
        load = {}
        for node in self.nodes:
            memory = self.on(node, ["docker", "stats", "--no-stream", "--format", "{{.MemUsage}}",
                                    f"{self.PREFIX}-{node}"], check=False).strip()
            # Sectors of 512 bytes written, over all NVMe namespaces but the partitions.
            written = self.on(node, ["awk", r'$3 ~ /^nvme[0-9]+n[0-9]+$/ {print $3 ":" $10}',
                                     "/proc/diskstats"], check=False).split()
            pid = self.on(node, ["docker", "inspect", "--format", "{{.State.Pid}}", f"{self.PREFIX}-{node}"],
                          check=False).strip()
            # Columns of `top -H`: the thread's share of one CPU is the ninth, its name the rest.
            listed = self.on(node, ["top", "-H", "-bn1", "-d1", "-p", pid], check=False).splitlines()
            threads = [[" ".join(row[11:]), float(row[8])] for row in map(str.split, listed)
                       if len(row) > 11 and row[0].isdigit()]
            load[node] = {"memory": memory, "sectors_written": written,
                          "busiest_threads": sorted(threads, key=lambda thread: -thread[1])[:6]}
        return load

    def used_bytes(self):
        """Bytes allocated under the data directories of all storage servers."""
        return sum(int(self.on(node, ["du", "-s", "--block-size=1", self.root / f"data-{node}"],
                               check=False).split()[0]) for node in self.nodes)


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
            print(f"== {size} data directory bytes {cluster.used_bytes()}", flush=True)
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


# Stop points of the paid test. A fill slower than this cannot finish in time.
TRIAL_FILL_SECONDS = 2700


# The sweep of the first minutes, each change on top of the best so far, on a
# small set; the best goes into the matrix.
SWEEP = (("demo pools, client 16", {}),
         ("server pools 32", {"server_pools": 32}),
         ("client 64 processing threads", {"client_proc_threads": 64}),
         ("merge pending read batches", {"merge_pending_read_batches": True}))
SWEEP_KEYS = 1_000_000
# A change is taken if the geometric mean of its three rates grows by this much.
SWEEP_GAIN = 1.03


def trial(arguments):
    """Part A: the fabric, the services and verified writes and reads; it stops
    the run when anything is wrong. Part B, for each value size: the fill and the
    cells of the comparison exactly as the other stores run them, then at 4 KiB
    one write cell with the metadata sync and 3FS's own tool as a control. Before
    the first fill a sweep picks the thread pools on a small set."""
    import store_matrix
    import store_trial
    import store_trial_case
    box = mailbox(arguments.mailbox) if arguments.mailbox else None
    settings = copy.deepcopy(COMPARISON)
    settings.update(json.loads(arguments.settings))
    cluster = Cluster(arguments.source, arguments.root, arguments.address, arguments.device, settings, box=box)
    out = Path(arguments.logs)
    out.mkdir(parents=True, exist_ok=True)
    report = {"settings": settings, "stage": "setup"}

    def note(**found):
        report.update(found)
        (out / "report.json").write_text(json.dumps(report, indent=1, sort_keys=True))
        print(json.dumps(found, sort_keys=True), flush=True)
        if box:
            box.put("results/report.json", (out / "report.json").read_bytes())

    watched = {"at": 0.0, "filled": []}

    def progress(name, sample):
        """Every half minute: the fill rate, the servers' load and the cells so
        far, so that a run cut by the VMs' time limit keeps its results."""
        if time.monotonic() - watched["at"] < 30:
            return
        watched["at"] = time.monotonic()
        result = cluster.config / f"result-{name}"
        found = {"client": sample, "servers": cluster.server_load()}
        metrics = result / "live.prom"
        if metrics.is_file() and (done := store_trial_case.filled_keys(metrics.read_text())):
            filled = watched["filled"]
            filled.append((time.monotonic(), done))
            found["keys_done"] = done
            if len(filled) > 1:
                found["fill_keys_per_second"] = int((done - filled[0][1]) / (filled[-1][0] - filled[0][0]))
        print(json.dumps({"progress": name, **found}), flush=True)
        if box:
            box.put(f"results/progress-{name}.json", json.dumps(found).encode())
            if (result / "cells.json").is_file():
                box.put(f"results/cells-{name}.json", (result / "cells.json").read_bytes())

    def cells_run(tag, value_bytes, keys, cells, deadline, **how):
        watched["filled"] = []
        found, output, planned, load = cluster.client(
            arguments.client, arguments.sdk, arguments.client_image, value_bytes, keys, tag=tag, cells=cells,
            deadline_seconds=deadline, progress=progress, **how)
        note(**{tag: found, tag + "_load": load})
        cells_file = cluster.config / f"result-{tag}-{value_bytes}/cells.json"
        if box and cells_file.is_file():
            box.put(f"results/cells-{tag}-{value_bytes}.json", cells_file.read_bytes())
        if len(found) != planned or any(cell["errors_or_wrong_values"] or cell["timeouts_or_unknown_mutations"]
                                        for cell in found):
            note(**{tag + "_output": output})
            raise RuntimeError(f"{tag}: a call failed or a cell is missing")
        return found

    def timed(cells):
        if arguments.cell_seconds == store_trial.CELL_SECONDS:
            return cells
        return [{**cell, "seconds": arguments.cell_seconds} for cell in cells]

    def sweep():
        seconds = arguments.sweep_seconds
        cells = [{**cell, "seconds": seconds} for cell in (
            store_trial._cell("read", 1), store_trial._cell("read", 64),
            store_trial._cell("read", 16, batch=16), store_trial._cell("write", 64))]
        rows = []

        def measure(number, label, candidate):
            # A fresh store: restarted servers take minutes to serve their chains again.
            cluster.stop()
            cluster.settings = candidate
            cluster.start()
            if wrong := cluster.differences():
                raise RuntimeError(f"sweep {label}: settings differ: {wrong}")
            keys = min(SWEEP_KEYS, arguments.keys or SWEEP_KEYS)
            found = cells_run(f"sweep{number}", 4096, keys, cells, 900, preload_batch=store_trial.GROUP_KEYS)
            rates = {row["name"]: row["succeeded"] / seconds for row in found}
            c1, c64, b16, write = (rates[cell["name"]] for cell in cells)
            rows.append({"setting": label, "c1_us": round(1e6 / c1), "c64_per_second": round(c64),
                         "b16_values_per_second": round(b16 * 16), "write_c64_per_second": round(write)})
            note(sweep=rows)
            each = [c1, c64, b16, write]
            return math.prod(each) ** (1 / len(each)), each

        best = settings
        first, one = measure(0, SWEEP[0][0], best)
        second, two = measure(1, SWEEP[0][0] + ", again", best)
        best_score = max(first, second)
        # A change counts only above what the same settings differ by.
        gain = max(SWEEP_GAIN, best_score / min(first, second))
        spread = [max(SWEEP_GAIN, max(pair) / min(pair)) for pair in zip(one, two)]
        for number, (label, change) in enumerate(SWEEP[1:], 2):
            candidate = {**best, **change}
            score, _ = measure(number, label, candidate)
            rows[-1]["taken"] = score > best_score * gain
            if rows[-1]["taken"]:
                best, best_score = candidate, score
        if best != settings:
            # Once more, back to back: the winner stays only if it wins again
            # and no cell falls by more than the base runs differed.
            base_score, base = measure(len(rows), SWEEP[0][0] + ", to confirm", settings)
            score, won = measure(len(rows), "winner, to confirm", best)
            rows[-1]["taken"] = (score > base_score * gain
                                 and all(new * noise >= old for new, old, noise in zip(won, base, spread)))
            if not rows[-1]["taken"]:
                best = settings
        note(sweep=rows, sweep_gain_needed=round(gain, 3), settings=best)
        return best

    @contextlib.contextmanager
    def heartbeat(label):
        """The tool is silent while it runs: tell the watch that it still does."""
        done = threading.Event()

        def beat():
            while not done.wait(60):
                try:
                    if box:
                        box.put("results/heartbeat.json", json.dumps({"at": time.time(), "in": label}).encode())
                except OSError as error:  # the next beat tries again
                    print(f"heartbeat failed: {error}", flush=True)

        thread = threading.Thread(target=beat)
        thread.start()
        try:
            yield
        finally:
            done.set()
            thread.join()

    def control(keys):
        """3FS's own tool on keys of its own, all of them written."""
        common = ["--table", TABLE, "--prefix", "thbench-16chars0", "--trees", str(keys), "--tree_depth", "1",
                  "--bs", "4KB", "--threads", "16"]
        rows = []
        for label, rw, batch, coroutines in (("write all", "write", 32, 64), ("c1", "randread", 1, 1),
                                             ("c16", "randread", 1, 16), ("c32", "randread", 1, 32),
                                             ("c64", "randread", 1, 64), ("b4", "randread", 4, 16),
                                             ("b16", "randread", 16, 16), ("b32", "randread", 32, 16),
                                             ("b64", "randread", 64, 16)):
            extra = [] if rw == "write" else ["--seconds", str(arguments.control_seconds), "--skip_update_access_ts"]
            with heartbeat(f"control {label}"):
                output = cluster.admin("kvcache-bench", *common, "--rw", rw, "--batch", str(batch), "--coroutines",
                                       str(coroutines), *extra, timeout=2 * TRIAL_FILL_SECONDS)
            summary = re.findall(r"--- summary: (.*?) ---", output)
            rows.append({"cell": label, "summary": summary[-1:],
                         "latency": [line.strip() for line in output.splitlines() if "latency (ms)" in line][-2:]})
            note(control=rows)
            if not summary or " 0 errors" not in summary[-1] or " 0 not_found" not in summary[-1]:
                raise RuntimeError(f"control {label}: {output[-2000:]}")

    try:
        resumed = arguments.resume is not None
        note(stage="part A: services", targets=cluster.attach() if resumed else cluster.start())
        wrong = cluster.differences()
        note(differences=wrong)
        if wrong:
            raise RuntimeError("the running settings differ from the plan")
        for size in () if resumed else ("4KB", "64KB"):
            note(stage=f"part A: verified writes and reads of {size}")
            for operation in ("write", "read"):
                output = cluster.bench(size, operation, f"a{size}")
                summary = re.findall(r"--- summary: (.*?) ---", output)
                note(**{f"bench_{operation}_{size}": summary})
                if not summary or " 0 errors" not in summary[-1] or " 0 not_found" not in summary[-1]:
                    raise RuntimeError(f"kvcache-bench {operation} {size} failed: {output[-2000:]}")
        note(stage="part A passed")
        if arguments.part == "a":
            return
        sizes = [int(value) for value in arguments.values.split(",")]
        if resumed:
            sizes = sizes[sizes.index(cluster.saved()["value_bytes"]):]
            settings.update(cluster.settings)
        else:
            settings.update(sweep())
        for index, value_bytes in enumerate(sizes):
            keys = arguments.keys or store_matrix.keys_of("aerospike", value_bytes)
            cells = timed(store_matrix.cells_of(value_bytes, "aerospike"))
            batch = store_trial.GROUP_KEYS if value_bytes == store_trial.GROUPED_VALUE_SIZE else 1
            if not (resumed and index == 0):
                # Every size fills an empty store, as for the other stores.
                cluster.stop()
                cluster.settings = dict(settings)
                cluster.start()
            cluster.save(value_bytes=value_bytes)
            note(stage=f"{value_bytes}: fill", **{f"keys_{value_bytes}": keys,
                                                  f"server_load_empty_{value_bytes}": cluster.server_load()})
            # A resumed fill repeats the calls that may have been in flight.
            start = max(0, arguments.resume - RESUME_OVERLAP) if resumed and index == 0 else 0
            cells_run(f"fill-{value_bytes}", value_bytes, keys, [store_trial_case.SETTLE_CELL],
                      2 * TRIAL_FILL_SECONDS, preload_batch=batch, preload_start=start)
            note(**{f"used_bytes_{value_bytes}": cluster.used_bytes(),
                    f"server_load_filled_{value_bytes}": cluster.server_load()})
            note(stage=f"{value_bytes}: read-back and cells", cells=len(cells))
            cells_run(f"plan-{value_bytes}", value_bytes, keys, cells, 4 * 3600, reopen=True)
            note(**{f"used_bytes_after_{value_bytes}": cluster.used_bytes(),
                    f"server_load_after_{value_bytes}": cluster.server_load()})
            if value_bytes != 4096:
                continue
            # One write cell with the metadata sync, over the first million
            # keys (the client reads a filled set back before it writes).
            cluster.settings = {**cluster.settings, "sync_when_write": True}
            for node in cluster.nodes:
                cluster.admin("hot-update-config", "--node-id", str(node), "--string",
                              "server.targets.storage_target.kv_store.sync_when_write=true")
            if wrong := cluster.differences():
                raise RuntimeError(f"the sync setting did not take effect: {wrong}")
            write = timed([store_trial._cell("write", 64)])
            cells_run("sync", value_bytes, min(SWEEP_KEYS, keys), write, 900, reopen=True)
        # 3FS's own tool last, on an empty store: whatever it does cannot cost
        # a result of the matrix.
        try:
            note(stage="control: 3FS's own tool")
            cluster.stop()
            cluster.settings = dict(settings)
            cluster.start()
            control(arguments.keys or store_matrix.keys_of("aerospike", 4096))
        except Exception as error:
            note(control_error=f"{type(error).__name__}: {error}"[:2000])
        note(stage="done")
    except BaseException as error:
        note(error=f"{type(error).__name__}: {error}"[:4000])
        raise
    finally:
        cluster.logs(out / "logs")
        if box:
            for path in (out / "logs").iterdir():
                box.put(f"results/logs/{path.name}", path.read_bytes()[-2_000_000:])
        cluster.stop()
        for remote in cluster.remotes.values():
            remote.run(["stop"], check=False)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("command", choices=["smoke", "trial", "agent"])
    parser.add_argument("--source", help="pinned 3FS checkout with runtime/configs")
    parser.add_argument("--root", default=os.path.expanduser("~/th/3fs/smoke"))
    parser.add_argument("--logs", default=os.path.expanduser("~/th/3fs/smoke-logs"))
    parser.add_argument("--address", help="IPv4 address of the RDMA interface of the management host")
    parser.add_argument("--device")
    parser.add_argument("--mailbox", help="gs://bucket/prefix or a directory; storage servers run behind it")
    parser.add_argument("--node", type=int, help="of `agent`")
    parser.add_argument("--part", choices=["a", "ab"], default="ab")
    parser.add_argument("--keys", type=int, help="of `trial`: instead of the plan's keys per value size")
    parser.add_argument("--values", default="4096,16384,65536", help="of `trial`: value sizes, in order")
    parser.add_argument("--sweep-seconds", type=int, default=20)
    parser.add_argument("--control-seconds", type=int, default=30)
    parser.add_argument("--resume", type=int, metavar="KEYS_DONE",
                        help="of `trial`: a killed trial's servers run and hold that many keys")
    parser.add_argument("--cell-seconds", type=int, default=60)
    parser.add_argument("--sizes", default="4KB,16KB,64KB")
    parser.add_argument("--settings", default="{}", help="JSON replacing entries of the settings")
    parser.add_argument("--client", help="a `kv-research` built with the `threefs` feature")
    parser.add_argument("--sdk", help="directory of libhf3fs_kvcache.so")
    parser.add_argument("--client-image", default=f"3fs-build-env:{COMMIT[:7]}",
                        help="an image with the client's shared libraries")
    parser.add_argument("--wrong-settings", default="{}",
                        help="JSON written to the servers but not planned; the run ends at the read-back")
    arguments = parser.parse_args()
    if arguments.command == "agent":
        agent(mailbox(arguments.mailbox), arguments.node)
        return
    if not (arguments.source and arguments.address and arguments.device):
        parser.error("--source, --address and --device are needed")
    {"smoke": smoke, "trial": trial}[arguments.command](arguments)


if __name__ == "__main__":
    main()
