#!/usr/bin/env python3
"""The work on one host of the store comparison: run, read back and remove one
store server.

    store_trial_host.py <action> <request.json>

The request names the store, this host's role (`server` or `pd`), its address on
the data network, the address of the placement driver, the data directory on the
local SSD and a label that marks the containers of this run. Every action prints
one JSON object.
"""
import ctypes
import json
import mmap
import os
import re
import subprocess
import sys
import time
import urllib.request
from pathlib import Path

import aerospike_store
import shipped_images
import fabric_counters
import industry_service
import local
import store_trial
import store_trial_max_sample
import store_trial_restart
import store_trial_rewrite
import valkey_group

LABEL = "io.tidehunter.store-trial"
TIKV_REGIONS = 48


def run(argv, timeout=60):
    return subprocess.run([str(x) for x in argv], check=True, capture_output=True, text=True,
                          timeout=timeout).stdout


def checked(request):
    # Everything below the directory is removed at the end: it must be one of ours.
    directory = Path(request["directory"])
    if not directory.is_absolute() or ".." in directory.parts or directory.parent.name != "store-trial":
        raise ValueError("the data directory must be a child of a store-trial directory")
    if request["role"] not in ("server", "pd") or request["store"] not in store_trial.STORES:
        raise ValueError("unknown role or store")
    return directory


def container_name(request):
    return f"trial-{request['run']}-{request['store']}-{request['role']}-{request['host']}"


def container(request):
    """The `docker run` arguments of this host's server."""
    directory = checked(request)
    store, role = request["store"], request["role"]
    kind = store_trial.STORES[store]["kind"]
    address, pd = request["address"], request.get("pd_address")
    argv = ["docker", "run", "--detach", "--name", container_name(request), "--network", "host",
            "--restart", "no", "--label", f"{LABEL}={request['run']}",
            "--cpus", str(request["cpus"]), "--memory", f"{request['memory_mib']}m",
            "--memory-swap", f"{request['memory_mib']}m",
            "--ulimit", f"nofile={local.TIKV_NOFILE}:{local.TIKV_NOFILE}",
            "--mount", f"type=bind,src={directory / 'data'},dst=/data",
            "--mount", f"type=bind,src={directory / 'config'},dst=/config,readonly"]
    if role == "pd":
        return argv + [local.IMAGES["pd"], "--name=pd0", "--data-dir=/data",
                       f"--client-urls=http://{address}:2379", f"--advertise-client-urls=http://{address}:2379",
                       f"--peer-urls=http://{address}:2380", f"--advertise-peer-urls=http://{address}:2380",
                       f"--initial-cluster=pd0=http://{address}:2380", "--config=/config/pd.toml"]
    if kind == "kvrocks":
        # The image runs as its own user, which cannot write the directory made here.
        return argv + ["--user", "0:0", "--entrypoint", "kvrocks", local.IMAGES["kvrocks"],
                       "-c", "/config/kvrocks.conf"]
    if kind == "tikv":
        return argv + [local.IMAGES["tikv"], "--addr", f"{address}:20160",
                       "--advertise-addr", f"{address}:20160", "--status-addr", f"{address}:20180",
                       "--pd", f"{pd}:2379", "--data-dir", "/data", "--config", "/config/tikv.toml",
                       "--labels", f"host={address}"]
    if kind == "aerospike":
        return argv + aerospike_store.container_arguments()
    if kind == "garnet":
        return argv + ["--user", "0:0", "--env", "DOTNET_GCDynamicAdaptationMode=0",
                       "--pull", "never", "--entrypoint", "/app/GarnetServer",
                       shipped_images.GARNET.tag, *garnet_args(request)]
    if kind == "valkey":
        # The image has no RDMA module: this container serves TCP only.
        return argv + ["--user", "0:0", "--entrypoint", "valkey-server", local.IMAGES["valkey_tcp"],
                       *valkey_args(request, "/data")]
    raise ValueError(f"{store} has no container on a host")


def garnet_args(request):
    """The server command line; `wrong_settings` reaches the server only."""
    address = request["address"]
    args = ["--bind", address, "--port", "6379", "--cluster-announce-ip", address,
            "--cluster-announce-port", "6379", "--logdir", "/data", "--checkpointdir", "/data"]
    for flag, value in {**request["settings"], **request["wrong_settings"]}.items():
        args += [flag] if value is None else [flag, value]
    return args


def valkey_settings(request):
    """`(processes, settings of each)`: the memory limit is the server's,
    split over its processes. `processes` is no setting of Valkey's."""
    settings = dict(request["settings"])
    count = int(settings.pop("processes", 1))
    if "maxmemory" in settings:
        settings["maxmemory"] = str(int(settings["maxmemory"]) // count)
    return count, settings


def valkey_args(request, data):
    address = request["address"]
    args = ["--bind", address, "--port", "6379", "--protected-mode", "no", "--dir", str(data),
            "--cluster-enabled", "yes", "--cluster-config-file", f"{data}/nodes.conf",
            "--cluster-announce-ip", address]
    for key, value in {**valkey_settings(request)[1], **request["wrong_settings"]}.items():
        args += [f"--{key}", value]
    return args


def unit_name(request):
    return container_name(request) + ".service"


def native_valkey(request):
    """The RDMA server has no image: the package's binary runs as a unit."""
    directory = checked(request)
    address = request["address"]
    return ["systemd-run", "--unit", unit_name(request),
            "--property", f"MemoryMax={request['memory_mib']}M", "--property", "MemorySwapMax=0",
            "--property", f"CPUQuota={request['cpus'] * 100}%",
            "--property", f"LimitNOFILE={local.TIKV_NOFILE}", "--property", "LimitMEMLOCK=infinity",
            # The launcher pins every process (and the RDMA interrupts) to
            # `cpus` vCPUs of one NUMA node.
            sys.executable, "-B", str(Path(__file__).with_name("valkey_group.py")),
            "--processes", str(valkey_settings(request)[0]), "--cpus", str(request["cpus"]),
            request["valkey_binary"], *valkey_args(request, directory / "data"),
            "--rdma-bind", address, "--rdma-port", "6380"]


def config_files(request):
    store, role = request["store"], request["role"]
    if role == "pd":
        return {"pd.toml": ('[replication]\nmax-replicas = 1\nenable-placement-rules = true\n'
                            'location-labels = ["host"]\n')}
    # `wrong_settings` reaches the server only: the read-back must reject it.
    settings_text = {**request["settings"], **request["wrong_settings"]}
    kind = store_trial.STORES[store]["kind"]
    if kind == "kvrocks":
        return {"kvrocks.conf": store_trial.kvrocks_config(settings_text, request["address"])}
    if kind == "tikv":
        return {"tikv.toml": store_trial.tikv_config(settings_text)}
    if kind == "aerospike":
        return {"aerospike.conf": aerospike_store.config_text(
            settings_text, request["address"], request["addresses"], request["host"],
            request["port_stride"])}
    return {}


def start(request):
    directory = checked(request)
    if directory.exists() and any(directory.iterdir()):
        raise ValueError("the data directory is not empty")
    (directory / "data").mkdir(parents=True)
    (directory / "config").mkdir()
    for name, text in config_files(request).items():
        (directory / "config" / name).write_text(text)
    if store_trial.STORES[request["store"]]["kind"] == "aerospike":
        aerospike_store.ensure_image()
    if store_trial.STORES[request["store"]]["kind"] == "garnet":
        shipped_images.ensure(shipped_images.GARNET)
    command = native_valkey(request) if request.get("valkey_binary") else container(request)
    identity = run(command, timeout=600).strip()
    return {"server": identity, "command": [str(part) for part in command],
            "files": config_files(request)}


def restart(request):
    """Write the config files again and restart the server on its data: some
    settings are read only at start."""
    directory = checked(request)
    for name, text in config_files(request).items():
        (directory / "config" / name).write_text(text)
    name = container_name(request)
    run(["docker", "stop", "--time", "30", name], timeout=180)
    # Pages the stopped container read stay cached and are charged to nobody:
    # the next one would have them beside its whole memory limit.
    files = memory_files(request)
    if files is not None and files[2]:
        drop_caches()
    run(["docker", "start", name], timeout=180)
    return {"files": config_files(request)}


def http_json(address, path, body=None):
    opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))
    request = urllib.request.Request(f"http://{address}{path}",
                                     data=None if body is None else json.dumps(body).encode(),
                                     headers={"Content-Type": "application/json"})
    with opener.open(request, timeout=10) as response:
        return json.loads(response.read(32 * 1024 * 1024))


def settings(request):
    """The settings the running server reports, and where they differ."""
    checked(request)
    store, address = request["store"], request["address"]
    kind = store_trial.STORES[store]["kind"]
    command, image, limits = None, None, None
    wanted = valkey_settings(request)[1] if kind == "valkey" else request["settings"]
    if request.get("valkey_binary"):
        shown = dict(line.split("=", 1) for line in run(
            ["systemctl", "show", unit_name(request), "-p", "ActiveState", "-p", "MemoryMax",
             "-p", "CPUQuotaPerSecUSec"]).split())
        if shown["ActiveState"] != "active":
            raise RuntimeError("the server is not running")
        limits = (int(shown["MemoryMax"]), shown["CPUQuotaPerSecUSec"])
        planned_limits = (request["memory_mib"] * 1024**2, f"{request['cpus']}s")
    else:
        inspect = json.loads(run(["docker", "inspect", container_name(request)]))[0]
        if not inspect["State"]["Running"]:
            raise RuntimeError("the server is not running")
        command, image = inspect["Config"]["Cmd"], inspect["Config"]["Image"]
        limits = (inspect["HostConfig"]["Memory"], inspect["HostConfig"]["NanoCpus"])
        planned_limits = (request["memory_mib"] * 1024**2, request["cpus"] * 10**9)
    if kind in ("kvrocks", "valkey"):
        endpoint = f"{address}:6379"
        observed = {}
        for key in wanted:
            value = industry_service.request(endpoint, "CONFIG", "GET", key)
            observed[key] = value[1] if len(value) == 2 and value[0] == key else None
    elif kind == "garnet":
        # Garnet reports few settings; its command line is what it runs with.
        observed = store_trial.garnet_flags(command, request["settings"])
    elif kind == "aerospike":
        observed = aerospike_store.running(address, aerospike_store.port(
            aerospike_store.SERVICE_PORT, request["host"], request["port_stride"]))
    else:
        observed = http_json(f"{address}:20180", "/config")
    compare = (aerospike_store.differences if kind == "aerospike"
               else lambda planned, found: store_trial.differences(kind, planned, found))
    wrong = compare(wanted, observed)
    if limits != planned_limits:
        wrong.append(f"server limits: {limits}, planned {planned_limits}")
    return {"observed": observed, "differences": wrong, "image": image}


def joined(nodes, members):
    """Whether one server's `CLUSTER NODES` shows every member as a healthy
    primary with its link up, which the client asks of every server."""
    rows = [line.split() for line in nodes.splitlines() if line]
    return len(rows) == members and all(
        len(row) >= 8 and row[3] == "-" and row[7] == "connected"
        and "master" in (flags := row[2].split(","))
        and not {"slave", "fail", "fail?", "handshake", "noaddr"}.intersection(flags)
        for row in rows)


def cluster(request):
    """Join the servers into one cluster of one copy and prove every server
    holds a part. Runs on the application host, with every server started.

    `addresses` lists the data addresses of the storage servers.
    """
    checked(request)
    addresses, store = request["addresses"], request["store"]
    # After a restart a server opens all its regions before they elect.
    deadline = time.monotonic() + (600 if request.get("restarted") else 120)
    kind = store_trial.STORES[store]["kind"]
    if kind == "aerospike":
        return {"views": aerospike_store.cluster(addresses, stride=request["port_stride"])}
    if kind != "tikv":
        endpoints = [f"{address}:6379" for address in addresses]
        if kind == "valkey":
            count = valkey_settings(request)[0]
            endpoints = [endpoint for address in addresses
                         for endpoint in valkey_group.endpoints(address, count)]
        # Garnet and Valkey join by the same CLUSTER commands.
        industry_service.initialize("kvrocks" if kind == "kvrocks" else "garnet", endpoints,
                                    request["run"], 120)
        while True:
            # The client asks every server; gossip reaches the others later.
            states = [industry_service.info(industry_service.request(endpoint, "CLUSTER", "INFO"))
                      for endpoint in endpoints]
            # The state can be "ok" while a link between two servers is down.
            views = [industry_service.request(endpoint, "CLUSTER", "NODES")
                     for endpoint in endpoints]
            if all(state.get("cluster_state") == "ok" and state.get("cluster_slots_assigned") == "16384"
                   and state.get("cluster_known_nodes") == str(len(endpoints)) for state in states) \
                    and all(joined(view, len(endpoints)) for view in views):
                return {"cluster_info": states}
            if time.monotonic() > deadline:
                raise RuntimeError(f"the cluster is not ready: {states}; nodes seen: {views}")
            time.sleep(1)
    pd = f"{request['pd_address']}:2379"
    while True:
        try:
            up = [row for row in http_json(pd, "/pd/api/v1/stores")["stores"]
                  if row["store"].get("state_name") == "Up"]
        except (OSError, ValueError):
            up = []
        if len(up) == len(addresses):
            break
        if time.monotonic() > deadline:
            raise RuntimeError(f"{len(up)} of {len(addresses)} TiKV stores are up")
        time.sleep(2)
    if http_json(pd, "/pd/api/v1/config/replicate").get("max-replicas") != 1:
        raise RuntimeError("the placement driver does not keep one copy")
    # Restarted servers hold their regions already: moving them again would run
    # beside the client's first calls.
    if not request.get("restarted"):
        # 32-byte keys are uniform hashes: equal prefixes give equal regions.
        keys = [f"{i * 256 // TIKV_REGIONS:02X}" for i in range(1, TIKV_REGIONS)]
        http_json(pd, "/pd/api/v1/regions/split", {"split_keys": keys, "retry_limit": 3})
        regions = http_json(pd, "/pd/api/v1/regions")["regions"]
        http_json(pd, "/pd/api/v1/regions/scatter",
                  {"regions_id": [row["id"] for row in regions], "group": request["run"],
                   "retry_limit": 3})
    identities = {row["store"]["id"] for row in up}
    while True:
        regions = http_json(pd, "/pd/api/v1/regions")["regions"]
        leaders = [row.get("leader", {}).get("store_id") for row in regions]
        # PD keeps the leaders of before a restart until new heartbeats come:
        # ask the stores themselves how many regions they lead now.
        if set(leaders) == identities and sum(map(tikv_leader_count, addresses)) == len(regions):
            return {"regions": len(regions),
                    "leaders_per_store": {str(store_id): leaders.count(store_id) for store_id in identities}}
        if time.monotonic() > deadline:
            raise RuntimeError(f"not every TiKV store leads a region: {len(regions)} regions, "
                               f"PD says {[leaders.count(store_id) for store_id in identities]}, "
                               f"the stores say {[tikv_leader_count(found) for found in addresses]}")
        time.sleep(2)


def tikv_leader_count(address):
    opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))
    try:
        with opener.open(f"http://{address}:20180/metrics", timeout=30) as response:
            text = response.read(64 * 1024 * 1024).decode()
    except OSError:
        return 0
    return int(sum(float(line.rsplit(" ", 1)[1]) for line in text.splitlines()
                   if line.startswith('tikv_raftstore_region_count{type="leader"}')))


def blob_bytes(request):
    directory = checked(request)
    pattern = store_trial.STORES[request["store"]].get("tier_files", "*.blob")
    return {"blob_bytes": sum(path.stat().st_size for path in (directory / "data").rglob(pattern)
                              if path.is_file()),
            # The space the files take, not their length: some servers preallocate sparsely.
            "data_bytes": sum(path.stat().st_blocks * 512
                              for path in (directory / "data").rglob("*") if path.is_file())}


def memory_files(request):
    """`(meminfo, huge page knob, is the machine's own)`, or None when this run
    leaves memory alone."""
    root = request["memory_root"]
    if root == "off":
        return None
    if root:
        return Path(root) / "meminfo", Path(root) / "nr_hugepages", False
    return Path("/proc/meminfo"), Path("/proc/sys/vm/nr_hugepages"), True


def meminfo(path):
    """`/proc/meminfo` in KiB (huge page counts are plain numbers)."""
    values = {}
    for line in path.read_text().splitlines():
        name, _, rest = line.partition(":")
        values[name] = int(rest.split()[0])
    return values


# Where the value of `vm.min_free_kbytes` from before a reservation is kept.
MIN_FREE_SAVED = Path("/run/store-trial-min-free")
MIN_FREE = Path("/proc/sys/vm/min_free_kbytes")
# Normal memory the kernel and the OS need beside a store's share and the free
# floor. A TideHunter host's page cache fills whatever is left, and its whole
# page cache counts as the store's: with more than this the store would hold
# more than its share by the design of the reservation (4 GiB left an owner of
# the first fleet 33.3 GiB of cache for a share of 33).
HOST_OS_MIB = 1536


def drop_caches():
    subprocess.run(["sync"], check=True, timeout=600)
    Path("/proc/sys/vm/drop_caches").write_text("3")


def drop_page_cache(request):
    """Empty the page cache and keep the reserved huge pages."""
    files = memory_files(request)
    if files is None or not files[2]:
        return {"off": True}
    drop_caches()
    return {"dropped": True}


DROP_UNIT = "th-sui-drop"


def drop_every(request):
    """Empty the page cache every `seconds` until `stop_dropping`: reads then find
    there only what a data set far larger than memory would leave."""
    files = memory_files(request)
    if files is None or not files[2]:
        return {"off": True}
    run(["systemd-run", f"--unit={DROP_UNIT}", "--collect", "--property", "RuntimeMaxSec=900",
         "/bin/sh", "-c", "while :; do echo 1 > /proc/sys/vm/drop_caches; "
                          f"sleep {float(request['seconds'])}; done"])
    return {"dropping": True}


def stop_dropping(request):
    files = memory_files(request)
    if files is None or not files[2]:
        return {"off": True}
    active = subprocess.run(["systemctl", "is-active", "--quiet", DROP_UNIT],
                            timeout=60).returncode == 0
    if active:
        run(["systemctl", "stop", DROP_UNIT])
    return {"was_active": active}


def wal_files(request):
    """The WAL files below `root` that hold data: a prepared next file is zeros."""
    root = Path(request["root"])
    found = []
    for path in sorted(root.rglob("wal_*")):
        if path.is_file():
            with path.open("rb") as wal:
                if any(wal.read(4096)):
                    found.append(str(path.relative_to(root)))
    return {"files": found}


def reserve(request):
    """Leave this host `share_mib` of normal memory beside the OS's, page cache
    included, by reserving the rest as huge pages. A short reservation fails."""
    files = memory_files(request)
    if files is None:
        return {"off": True}
    info_path, knob, own = files
    info = meminfo(info_path)
    min_free = request["min_free_mib"]
    keep = (request["share_mib"] + HOST_OS_MIB + min_free) * 1024
    pages = max(0, (info["MemTotal"] - keep) // info["Hugepagesize"])
    if own:
        if min_free:
            if not MIN_FREE_SAVED.exists():
                MIN_FREE_SAVED.write_text(MIN_FREE.read_text())
            MIN_FREE.write_text(str(max(min_free * 1024, int(MIN_FREE_SAVED.read_text()))))
        drop_caches()
        Path("/proc/sys/vm/compact_memory").write_text("1")
    knob.write_text(str(pages))
    got = meminfo(info_path)["HugePages_Total"]
    if got < 0.98 * pages:
        raise RuntimeError(f"short huge page reservation: {got} of {pages} pages")
    return {"pages": pages, "got": got, "share_mib": request["share_mib"]}


def compact(request):
    """Join free memory into large blocks, which new RDMA queue pairs need."""
    files = memory_files(request)
    if files is None or not files[2]:
        return {"off": True}
    Path("/proc/sys/vm/compact_memory").write_text("1")
    return {"compacted": True}


def release(request):
    """Give the reserved pages back and empty the page cache."""
    files = memory_files(request)
    if files is None:
        return {"off": True}
    info_path, knob, own = files
    knob.write_text("0")
    if own:
        if MIN_FREE_SAVED.exists():
            MIN_FREE.write_text(MIN_FREE_SAVED.read_text())
            MIN_FREE_SAVED.unlink()
        drop_caches()
    left = meminfo(info_path)["HugePages_Total"]
    if left:
        raise RuntimeError(f"{left} huge pages stay reserved")
    return {"pages": 0}


MEMINFO_PARTS = ("Cached", "AnonPages", "Shmem", "Slab", "SReclaimable", "SUnreclaim",
                 "KernelStack", "PageTables", "Percpu", "Buffers")
CGROUP_PARTS = ("anon", "file", "kernel", "slab", "sock", "shmem")
CGROUP_ROOT = Path("/sys/fs/cgroup")


def group_memory(path, root=CGROUP_ROOT):
    """What one control group holds, in MiB."""
    current = int((path / "memory.current").read_text())
    stat = dict(line.split() for line in (path / "memory.stat").read_text().splitlines())
    return {"name": path.relative_to(root).as_posix(), "current_mib": current // 1024**2,
            **{f"{part}_mib": int(stat.get(part, 0)) // 1024**2 for part in CGROUP_PARTS}}


def store_group(request):
    """The control group of the server a store runs here in a container or a
    unit of its own; None for TideHunter, whose processes are the host's."""
    if store_trial.STORES[request["store"]]["kind"] in ("tidehunter", "single"):
        return None
    if request.get("valkey_binary"):
        where = run(["systemctl", "show", unit_name(request), "-p", "ControlGroup",
                     "--value"]).strip()
    else:
        pid = run(["docker", "inspect", "--format", "{{.State.Pid}}",
                   container_name(request)]).strip()
        where = Path(f"/proc/{pid}/cgroup").read_text().strip().partition("::")[2]
    return group_memory(CGROUP_ROOT / where.lstrip("/"))


def socket_memory_mib(text):
    """The memory of the sockets' buffers: `/proc/net/sockstat` counts pages."""
    pages = sum(int(words[words.index("mem") + 1]) for line in text.splitlines()
                if "mem" in (words := line.split()))
    return pages * os.sysconf("SC_PAGE_SIZE") // 1024**2


def cgroup_memory(root=CGROUP_ROOT, shown=10):
    """The largest control groups of this host, so that a failed memory check
    names who holds the memory: a container, a service, or none of them."""
    groups = []
    for path in [*root.glob("*"), *root.glob("system.slice/*")]:
        try:
            groups.append(group_memory(path, root))
        except (OSError, ValueError):
            continue
    return sorted(groups, key=lambda group: -group["current_mib"])[:shown]


def memory(request):
    """What the whole machine holds: everything but free memory and the
    reserved pages, so page cache and kernel memory count."""
    files = memory_files(request)
    if files is None:
        return {"off": True}
    info = meminfo(files[0])
    reserved = info["HugePages_Total"] * info["Hugepagesize"]
    return {"used_mib": (info["MemTotal"] - info["MemFree"] - reserved) // 1024,
            "cached_mib": info.get("Cached", 0) // 1024, "huge_pages": info["HugePages_Total"],
            "total_mib": info["MemTotal"] // 1024,
            "parts_mib": {name: info.get(name, 0) // 1024 for name in MEMINFO_PARTS},
            "sockets_mib": socket_memory_mib(Path("/proc/net/sockstat").read_text()),
            "store": store_group(request), "cgroups": cgroup_memory()}


def compaction(request):
    """The unfinished background work a running server reports."""
    checked(request)
    address = request["address"]
    kind = store_trial.STORES[request["store"]]["kind"]
    raw, idle = {}, True
    if kind == "kvrocks":
        text = industry_service.request(f"{address}:6379", "INFO")
        for line in text.splitlines():
            # Write stalls too: how often level 0 slowed or stopped writes.
            if any(word in line for word in ("compaction", "flush", "stall", "slowdown", "level0")) \
                    and ":" in line:
                name, _, value = line.partition(":")
                raw[name] = value.strip()
        idle = all(value == "0" for name, value in raw.items() if "running" in name)
    elif kind == "tikv":
        opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))
        with opener.open(f"http://{address}:20180/metrics", timeout=30) as response:
            text = response.read(64 * 1024 * 1024).decode()
        running = 0.0
        for line in text.splitlines():
            if 'db="kv"' in line and line.startswith(("tikv_engine_pending_compaction_bytes",
                                                      "tikv_engine_num_immutable_mem_table",
                                                      "tikv_engine_running_compactions",
                                                      "tikv_engine_running_flushes")):
                name, _, value = line.rpartition(" ")
                raw[name] = value
                if "running" in name:
                    running += float(value)
        # Regions that split, merge or move are unfinished work too.
        operators = http_json(f"{request['pd_address']}:2379", "/pd/api/v1/operators") or []
        raw["pd_operators"] = len(operators)
        idle = running == 0 and not operators
    elif kind == "aerospike":
        namespace = f"namespace/{aerospike_store.NAMESPACE}"
        service_port = aerospike_store.port(aerospike_store.SERVICE_PORT, request["host"],
                                            request["port_stride"])
        stored = aerospike_store.pairs(
            aerospike_store.info(address, namespace, service_port=service_port)[namespace])
        raw = {name: value for name, value in stored.items() if "defrag" in name and "_q" in name}
        idle = all(value == "0" for value in raw.values())
    return {"idle": idle, "raw": raw}


def thread_ticks(process):
    """`{thread id: (name, CPU ticks)}` of a process."""
    found = {}
    for task in Path(f"/proc/{process}/task").iterdir():
        try:
            text = (task / "stat").read_text()
        except OSError:
            continue  # the thread ended
        name = text[text.index("(") + 1:text.rindex(")")]
        fields = text[text.rindex(")") + 2:].split()
        found[task.name] = (name, int(fields[11]) + int(fields[12]))
    return found


def activity(request):
    """The client's connections to this server, how many of its threads of each
    name used a tenth of a CPU over two seconds, and the machine's busy share."""
    checked(request)
    kind = store_trial.STORES[request["store"]]["kind"]
    port = {"tikv": 20160, "aerospike": None}.get(kind, 6379)
    if kind == "aerospike":
        port = aerospike_store.port(aerospike_store.SERVICE_PORT, request["host"],
                                    request["port_stride"])
    connections = None
    if not request.get("valkey_binary"):  # RDMA connections are not TCP sockets
        rows = run(["ss", "-Htn", "state", "established", f"( sport = :{port} )"]).splitlines()
        # The local column; a dual-stack listener shows `[::ffff:address]:port`.
        connections = sum(request["address"] in row.split()[2] for row in rows)
    if request.get("valkey_binary"):
        process = run(["systemctl", "show", unit_name(request), "-p", "MainPID", "--value"]).strip()
    else:
        process = run(["docker", "inspect", "--format", "{{.State.Pid}}",
                       container_name(request)]).strip()

    def machine():
        values = [int(x) for x in Path("/proc/stat").read_text().split("\n", 1)[0].split()[1:9]]
        return sum(values), values[3] + values[4]

    processes = [process]
    if request.get("valkey_binary"):  # the unit's main process is the launcher
        processes = Path(f"/proc/{process}/task/{process}/children").read_text().split()

    def ticks():
        return {thread: row for each in processes for thread, row in thread_ticks(each).items()}

    seconds = 2
    before, total_before = ticks(), machine()
    time.sleep(seconds)
    after, total_after = ticks(), machine()
    tick = os.sysconf("SC_CLK_TCK")
    threads = {}
    for identity, (name, ticks) in after.items():
        used = ticks - before.get(identity, (name, ticks))[1]
        entry = threads.setdefault(name, [0, 0])
        entry[0] += used >= tick * seconds / 10
        entry[1] += 1
    total, idle = (after_value - before_value
                   for after_value, before_value in zip(total_after, total_before))
    return {"connections": connections, "threads": threads,
            "cpu_busy": round(1 - idle / max(1, total), 3)}


def net_counters(request):
    """Bytes each network interface has moved and the RDMA operation counts, to
    prove which network carried the data."""
    counters = {}
    for interface in Path("/sys/class/net").iterdir():
        statistics = interface / "statistics"
        try:
            counters[interface.name] = {name: int((statistics / f"{name}_bytes").read_text())
                                        for name in ("rx", "tx")}
        except OSError:
            # An interface that goes away while it is read (a container's) holds
            # no address: nothing of a host's traffic is judged on it.
            continue
    addresses = json.loads(run(["ip", "-j", "-4", "address"]))
    named = {row["ifname"]: [info["local"] for info in row.get("addr_info", [])] for row in addresses}
    disks = {row[2]: {"read_sectors": int(row[5]), "written_sectors": int(row[9])}
             for row in (line.split() for line in Path("/proc/diskstats").read_text().splitlines())
             if re.fullmatch(r"nvme\d+n\d+", row[2])}
    return {"counters": counters, "addresses": named, "fabric": fabric_counters.sample(),
            "tcp": {**snmp_row("/proc/net/snmp", "Tcp", "RetransSegs"),
                    **snmp_row("/proc/net/netstat", "TcpExt", "TCPTimeouts")},
            # The clock ticks of all processors, by state, since boot.
            "disks": disks, "cpu_ticks": [int(tick) for tick in
                                          Path("/proc/stat").read_text().split("\n", 1)[0].split()[1:]]}


def snmp_row(path, group, name):
    """`{name: value}` of a `/proc/net` table that names a group's columns on
    one line and counts them on the next."""
    names, values = [line.split()[1:] for line in Path(path).read_text().splitlines()
                     if line.startswith(group + ":")]
    return {name: int(values[names.index(name)])}


def set_qdisc(name, wanted, maxrate=None):
    """Set the queueing of `name` from a removed root and read every queue back.
    `fq` replaces the root, so one queue with one lock serves all hardware
    queues; `mq+fq` keeps a multi-queue root and gives each of its queues an
    `fq`; `default` is what the image set. `maxrate` caps every flow of the
    `fq`, and must read back exactly where it is set."""
    queues = len(list(Path("/sys/class/net", name, "queues").glob("tx-*")))
    cap = ["maxrate", maxrate] if maxrate else []
    # Removing a root that is the image's own fails; that is the wanted state.
    subprocess.run(["tc", "qdisc", "del", "dev", name, "root"], capture_output=True, timeout=60)
    if wanted == "fq":
        run(["tc", "qdisc", "replace", "dev", name, "root", "fq", *cap])
    elif wanted == "mq+fq":
        run(["tc", "qdisc", "replace", "dev", name, "root", "handle", "1:", "mq"])
        for queue in range(1, queues + 1):
            run(["tc", "qdisc", "replace", "dev", name, "parent", f"1:{queue:x}", "fq", *cap])
    rows = run(["tc", "qdisc", "show", "dev", name]).splitlines()
    fq = [row for row in rows if row.split()[1] == "fq"]
    root = next((row.split()[1] for row in rows if " root " in row), None)
    expected = {"default": 0, "fq": 1, "mq+fq": queues}[wanted]
    capped = [row for row in fq if "maxrate 3Gbit" in row]
    held = (len(fq) == expected and len(capped) == (len(fq) if maxrate else 0)
            and (root == "fq") == (wanted == "fq") and (wanted != "mq+fq" or root == "mq"))
    if not held:
        raise RuntimeError(f"{name} does not run the qdisc {wanted} {maxrate or ''}: {rows}")
    return rows


def link(request):
    """Network settings of one host, each set only when asked and read back:
    `rx` (receive ring) with `rto_min_ms` for the TCP loss test, `qdisc` of the
    data interface, `nvme_tcp_wq_unbound` of the NVMe/TCP initiator."""
    def interface():
        rows = json.loads(run(["ip", "-j", "-4", "address"]))
        return next((row["ifname"] for row in rows
                     if any(info.get("local") == request["address"] for info in row.get("addr_info", []))),
                    None)

    name = interface()
    # A rehearsal holds the address on a dummy or loopback link: nothing to set.
    if name is None or not Path("/sys/class/net", name, "device").exists():
        return {"skipped": name}

    found = {"interface": name}
    if request.get("nvme_tcp_wq_unbound"):
        # A module parameter at load only; the unload fails while a controller
        # is connected, so this comes before the first connect.
        run(["modprobe", "-r", "nvme_tcp"])
        run(["modprobe", "nvme_tcp", "wq_unbound=1"])
        value = Path("/sys/module/nvme_tcp/parameters/wq_unbound").read_text().strip()
        if value != "Y":
            raise RuntimeError(f"nvme_tcp wq_unbound reads {value}")
        found["nvme_tcp_wq_unbound"] = value
    if qdisc := request.get("qdisc"):
        found["qdisc"] = set_qdisc(name, qdisc, request.get("maxrate"))
    if "rx" not in request:
        return found

    def ring():
        current = run(["ethtool", "-g", name]).split("Current hardware settings:", 1)[1]
        return int(next(line.split()[1] for line in current.splitlines() if line.startswith("RX:")))

    if ring() != request["rx"]:
        run(["ethtool", "-G", name, "rx", request["rx"]])
    # A ring change resets the link; wait until its address is back.
    deadline = time.monotonic() + 60
    while interface() != name:
        if time.monotonic() >= deadline:
            raise RuntimeError(f"{name} did not get its address back")
        time.sleep(1)
    time.sleep(5)
    for route in run(["ip", "-4", "route", "show", "dev", name]).splitlines():
        words = route.split()
        while "rto_min" in words:
            found = words.index("rto_min")
            del words[found:found + 2]
        if request.get("rto_min_ms"):
            words += ["rto_min", f"{request['rto_min_ms']}ms"]
        run(["ip", "-4", "route", "replace", *words, "dev", name])
    return {**found, "rx": ring(),
            "routes": run(["ip", "-4", "route", "show", "dev", name]).splitlines()}


def stop(request):
    """Remove the server and its data; the container log is returned first."""
    directory = checked(request)
    name = container_name(request)
    present = run(["docker", "ps", "-aq", "--filter", f"name=^/{name}$",
                   "--filter", f"label={LABEL}={request['run']}"]).split()
    log = ""
    if request.get("valkey_binary"):
        subprocess.run(["systemctl", "stop", unit_name(request)], capture_output=True, timeout=60)
        log = run(["journalctl", "--unit", unit_name(request), "--lines", "200", "--no-pager"])[-32_000:]
    if present:
        run(["docker", "stop", "--time", "30", name], timeout=90)
        done = subprocess.run(["docker", "logs", "--tail", "200", name], capture_output=True, text=True,
                              timeout=60)
        log = (done.stdout + done.stderr)[-32_000:]
        run(["docker", "rm", name])
    if directory.exists():
        run(["rm", "--recursive", "--one-file-system", "--", directory], timeout=600)
    return {"removed": bool(present), "log": log}


def images(request):
    """Every server image of the fleet's stores is in this host's Docker cache
    at its pinned digest. The hosts have no route to a registry."""
    if not request["image_stores"]:
        raise ValueError("the image check names no store of the fleet")
    pinned = {}
    for store in request["image_stores"]:
        kind = store_trial.STORES[store]["kind"]
        if kind == "aerospike":
            aerospike_store.ensure_image()
            pinned["aerospike"] = aerospike_store.TAG
        elif kind == "kvrocks":
            pinned[kind] = local.IMAGES[kind]
        elif kind == "garnet":
            shipped_images.ensure(shipped_images.GARNET)
            pinned[kind] = shipped_images.GARNET.tag
        elif kind == "tikv":
            pinned.update({name: local.IMAGES[name] for name in ("tikv", "pd")})
    return {"images": {name: run(["docker", "image", "inspect", "--format", "{{.Id}}", image]).strip()
                       for name, image in pinned.items()}}


def main_thread(process):
    """What the server's main thread is doing: its state and kernel stack."""
    task = Path(f"/proc/{process}/task/{process}")
    status = (task / "status").read_text()
    return {"state": [line for line in status.splitlines() if line.startswith("State")],
            "stack": (task / "stack").read_text().splitlines()}


def diagnose(request):
    """What a failed case leaves to be read about one server: its log, what it
    says about itself, its main thread and the host's dirty memory. Every part
    is taken on its own: a server that hangs still gives the others."""
    checked(request)
    kind = store_trial.STORES[request["store"]]["kind"]
    found = {}

    def take(name, value):
        try:
            found[name] = value()
        except Exception as error:  # noqa: BLE001 - the part is named as failed
            found[name] = f"unavailable: {type(error).__name__}: {error}"[:500]

    if request.get("valkey_binary"):
        take("log", lambda: run(["journalctl", "-u", unit_name(request), "-n", "300",
                                 "--no-pager"]).splitlines())
        def servers():
            launcher = run(["systemctl", "show", unit_name(request), "-p", "MainPID",
                            "--value"]).strip()
            children = Path(f"/proc/{launcher}/task/{launcher}/children").read_text().split()
            return [main_thread(child) for child in children]

        take("main_thread", servers)
    else:
        # Exit code, whether it still runs, and whether its limit killed it.
        take("container", lambda: json.loads(run(
            ["docker", "inspect", "--format", "{{json .State}}", container_name(request)])))
        # Both streams: Aerospike logs to stderr.
        take("log", lambda: subprocess.run(
            ["docker", "logs", "--tail", "300", container_name(request)], check=True,
            stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True,
            timeout=60).stdout.splitlines())
        take("main_thread", lambda: main_thread(run(
            ["docker", "inspect", "--format", "{{.State.Pid}}",
             container_name(request)]).strip()))
    if kind in ("kvrocks", "valkey", "garnet"):
        endpoint = f"{request['address']}:6379"
        take("info", lambda: industry_service.request(endpoint, "INFO"))
    if kind == "valkey":
        take("latency", lambda: industry_service.request(endpoint, "LATENCY", "LATEST"))
        take("latency_doctor", lambda: industry_service.request(endpoint, "LATENCY", "DOCTOR"))
    take("dirty", lambda: {name: Path(f"/proc/sys/vm/{name}").read_text().strip() for name in
                           ("dirty_bytes", "dirty_ratio", "dirty_background_ratio")})
    take("meminfo", lambda: {name: value for name, value in meminfo(Path("/proc/meminfo")).items()
                             if name in ("MemFree", "Cached", "Dirty", "Writeback")})
    take("kernel", lambda: run(["dmesg", "--ctime"]).splitlines()[-40:])
    return found


def resident(request):
    """How much of the WAL files below `root` the page cache holds (mincore),
    and what the block device below `root` has read since it came up."""
    libc = ctypes.CDLL(None, use_errno=True)
    libc.mmap.restype = ctypes.c_void_p
    libc.mmap.argtypes = [ctypes.c_void_p, ctypes.c_size_t, ctypes.c_int, ctypes.c_int,
                          ctypes.c_int, ctypes.c_long]
    libc.munmap.argtypes = [ctypes.c_void_p, ctypes.c_size_t]
    libc.mincore.argtypes = [ctypes.c_void_p, ctypes.c_size_t, ctypes.c_void_p]
    root = Path(request["root"])
    page = os.sysconf("SC_PAGE_SIZE")
    files = file_bytes = resident_bytes = 0
    for path in sorted(root.rglob("wal_*") if not request.get("device_only") else ()):
        size = path.stat().st_size
        if not size:
            continue
        with path.open("rb") as found:
            # A shared read mapping touches no page.
            address = libc.mmap(None, size, mmap.PROT_READ, mmap.MAP_SHARED, found.fileno(), 0)
            if address == ctypes.c_void_p(-1).value:
                raise OSError(ctypes.get_errno(), f"mmap {path}")
            try:
                pages = ctypes.create_string_buffer((size + page - 1) // page)
                if libc.mincore(address, size, pages):
                    raise OSError(ctypes.get_errno(), f"mincore {path}")
            finally:
                libc.munmap(address, size)
        files += 1
        file_bytes += size
        resident_bytes += (len(pages.raw) - pages.raw.count(0)) * page
    device = os.stat(root).st_dev
    stat = Path(f"/sys/dev/block/{os.major(device)}:{os.minor(device)}/stat")
    return {"files": files, "file_bytes": file_bytes, "resident_bytes": resident_bytes,
            # Sectors of 512 bytes, whatever the device's own.
            "device_read_bytes": int(stat.read_text().split()[2]) * 512 if stat.exists() else None}


# What stays for the kernel and the OS when the client may take the machine.
CLIENT_KERNEL_RESERVE_MIB = 8 * 1024


def writes_memory(request):
    """Give reserved huge pages back, `release_mib` of them or all that are
    free, without dropping the page cache, and say how large the client's
    limit may be: the machine less the huge pages still held and the kernel's
    reserve."""
    files = memory_files(request)
    if files is None:
        return {"off": True}
    info_path, knob, _ = files
    keep = 0
    if release := request.get("release_mib"):
        info = meminfo(info_path)
        keep = max(0, info["HugePages_Total"] - release * 1024 // info["Hugepagesize"])
    knob.write_text(str(keep))
    info = meminfo(info_path)
    held = info["HugePages_Total"] * info["Hugepagesize"]
    return {"huge_pages_held": info["HugePages_Total"],
            "limit_mib": (info["MemTotal"] - held) // 1024 - CLIENT_KERNEL_RESERVE_MIB}


# One line of `perf sched timehist -g`: time, CPU, `name[tid/pid]`, the
# milliseconds asleep, waiting for a CPU and running, then the stack. The name
# column has a fixed width: a 15-byte thread name with two 7-digit ids loses
# the closing bracket, as every `kv-research-cli` line does.
SWITCH = re.compile(r"^\s*[\d.]+\s+\[\d+\]\s+(.+?)\[\d+(?:/\d*)?\]?\s+([\d.]+)\s+([\d.]+)\s+[\d.]+\s*(.*)$")
CLIENT_THREADS = ("kv-research", "value-wal", "tokio", "flusher", "pending")


def long_waits(lines, threshold_ms=10.0):
    """The switches of the client's threads that slept, or waited for a CPU,
    for `threshold_ms` or more, summed by thread name, kind and stack."""
    found, switches = {}, {}
    for line in lines:
        match = SWITCH.match(line)
        if not match or not match[1].startswith(CLIENT_THREADS):
            continue
        thread = re.sub(r"[-_ ]?\d+$", "", match[1])
        switches[thread] = switches.get(thread, 0) + 1
        stack = " <- ".join(frame for frame in match[4].strip().split(" <- ") if frame != "[unknown]")
        for kind, spent in (("slept", float(match[2])), ("waited for a CPU", float(match[3]))):
            if spent >= threshold_ms:
                count, total = found.get((thread, kind, stack), (0, 0.0))
                found[(thread, kind, stack)] = (count + 1, total + spent)
    most = sorted(found.items(), key=lambda entry: -entry[1][1])[:40]
    # Per thread name, so that a name without long waits differs from a name the
    # sample missed.
    return {"client_switches": sum(switches.values()), "switches_by_thread": switches,
            "waits": [{"thread": thread, "kind": kind, "count": count, "total_ms": round(total),
                       "stack": stack} for (thread, kind, stack), (count, total) in most]}


def off_cpu(request):
    """Every context switch of this host for `seconds`, after `delay` seconds,
    reduced to the long waits of the client's threads."""
    data = Path(f"/var/tmp/store-trial-off-cpu-{os.getpid()}.data")
    time.sleep(request["delay"])
    try:
        # 16 MiB of buffer per CPU: the default lost 17% of the samples at 2
        # million switches a second, and a lost switch reads as a long wait.
        run(["perf", "sched", "record", "-g", "-m", "16M", "-o", data, "--", "sleep", request["seconds"]],
            timeout=request["seconds"] + 60)
        listing = subprocess.run(
            ["perf", "sched", "timehist", "-i", str(data), "-g", "--max-stack", "24"],
            check=True, capture_output=True, text=True, timeout=200)
    except (OSError, subprocess.SubprocessError) as error:
        # A host without `perf`, or a rehearsal container that may not use it.
        return {"off": repr(error)[:500]}
    finally:
        data.unlink(missing_ok=True)
    return {**long_waits(listing.stdout.splitlines()), "warnings": listing.stderr[-1000:]}


def disk_state(request):
    """What write amplification is computed from (user, 28 Dec): the
    `/proc/diskstats` line of every NVMe namespace and the kernel settings that
    decide when a write reaches the device."""
    checked(request)
    return {"epoch": time.time(),
            "diskstats": [line for line in Path("/proc/diskstats").read_text().splitlines()
                          if re.fullmatch(r"nvme\d+n\d+", line.split()[2])],
            "kernel": os.uname().release,
            "vm_dirty": {name: Path(f"/proc/sys/vm/dirty_{name}").read_text().strip()
                         for name in ("ratio", "background_ratio", "expire_centisecs",
                                      "writeback_centisecs")}}


ACTIONS = {"disk_state": disk_state, "max_sample": store_trial_max_sample.sample,
           "restart_kill": store_trial_restart.restart_kill, "disk": store_trial_rewrite.disk,
           "off_cpu": off_cpu,
           "images": images, "start": start, "restart": restart, "cluster": cluster, "settings": settings,
           "blobs": blob_bytes, "net": net_counters, "stop": stop, "reserve": reserve,
           "release": release, "memory": memory, "compaction": compaction, "compact": compact,
           "activity": activity, "diagnose": diagnose, "link": link, "resident": resident,
           "writes_memory": writes_memory, "drop_caches": drop_page_cache, "wal_files": wal_files,
           "drop_every": drop_every, "stop_dropping": stop_dropping}


def main(argv):
    action, path = argv
    request = json.loads(Path(path).read_text())
    print(json.dumps(ACTIONS[action](request), sort_keys=True))


if __name__ == "__main__":
    main(sys.argv[1:])
