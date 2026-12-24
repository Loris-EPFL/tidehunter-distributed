#!/usr/bin/env python3
"""The work on one host of the store comparison: run, read back and remove one
store server.

    store_trial_host.py <action> <request.json>

The request names the store, this host's role (`server` or `pd`), its address on
the data network, the address of the placement driver, the data directory on the
local SSD and a label that marks the containers of this run. Every action prints
one JSON object.
"""
import json
import subprocess
import sys
import time
import urllib.request
from pathlib import Path

import fabric_counters
import industry_service
import local
import store_trial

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
    raise ValueError(f"{store} has no container on a host")


def config_files(request):
    store, role = request["store"], request["role"]
    if role == "pd":
        return {"pd.toml": ('[replication]\nmax-replicas = 1\nenable-placement-rules = true\n'
                            'location-labels = ["host"]\n')}
    # `wrong_settings` reaches the server only: the read-back must reject it.
    settings_text = {**request["settings"], **request["wrong_settings"]}
    if store_trial.STORES[store]["kind"] == "kvrocks":
        return {"kvrocks.conf": store_trial.kvrocks_config(settings_text, request["address"])}
    return {"tikv.toml": store_trial.tikv_config(settings_text)}


def start(request):
    directory = checked(request)
    if directory.exists() and any(directory.iterdir()):
        raise ValueError("the data directory is not empty")
    (directory / "data").mkdir(parents=True)
    (directory / "config").mkdir()
    for name, text in config_files(request).items():
        (directory / "config" / name).write_text(text)
    identity = run(container(request), timeout=600).strip()
    return {"container": identity, "files": config_files(request)}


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
    inspect = json.loads(run(["docker", "inspect", container_name(request)]))[0]
    limits = inspect["HostConfig"]
    if not inspect["State"]["Running"]:
        raise RuntimeError("the server is not running")
    if store_trial.STORES[store]["kind"] == "kvrocks":
        endpoint = f"{address}:6379"
        observed = {}
        for key in request["settings"]:
            value = industry_service.request(endpoint, "CONFIG", "GET", key)
            observed[key] = value[1] if len(value) == 2 and value[0] == key else None
    else:
        observed = http_json(f"{address}:20180", "/config")
    wrong = store_trial.differences(store_trial.STORES[store]["kind"], request["settings"], observed)
    if (limits["Memory"] != request["memory_mib"] * 1024**2
            or limits["NanoCpus"] != request["cpus"] * 10**9):
        wrong.append(f"container limits: memory {limits['Memory']}, nano CPUs {limits['NanoCpus']}")
    return {"observed": observed, "differences": wrong, "image": inspect["Config"]["Image"]}


def cluster(request):
    """Join the servers into one cluster of one copy and prove every server
    holds a part. Runs on the application host, with every server started.

    `addresses` lists the data addresses of the storage servers.
    """
    checked(request)
    addresses, store = request["addresses"], request["store"]
    deadline = time.monotonic() + 120
    if store_trial.STORES[store]["kind"] == "kvrocks":
        endpoints = [f"{address}:6379" for address in addresses]
        industry_service.initialize("kvrocks", endpoints, request["run"], 120)
        while True:
            state = industry_service.info(industry_service.request(endpoints[0], "CLUSTER", "INFO"))
            if state.get("cluster_state") == "ok" and state.get("cluster_slots_assigned") == "16384":
                return {"cluster_info": state}
            if time.monotonic() > deadline:
                raise RuntimeError(f"the cluster is not ready: {state}")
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
    # 32-byte keys are uniform hashes: equal prefixes give equal regions.
    keys = [f"{i * 256 // TIKV_REGIONS:02X}" for i in range(1, TIKV_REGIONS)]
    http_json(pd, "/pd/api/v1/regions/split", {"split_keys": keys, "retry_limit": 3})
    regions = http_json(pd, "/pd/api/v1/regions")["regions"]
    http_json(pd, "/pd/api/v1/regions/scatter",
              {"regions_id": [row["id"] for row in regions], "group": request["run"], "retry_limit": 3})
    identities = {row["store"]["id"] for row in up}
    while True:
        regions = http_json(pd, "/pd/api/v1/regions")["regions"]
        leaders = [row.get("leader", {}).get("store_id") for row in regions]
        if set(leaders) == identities:
            return {"regions": len(regions),
                    "leaders_per_store": {str(store_id): leaders.count(store_id) for store_id in identities}}
        if time.monotonic() > deadline:
            raise RuntimeError("not every TiKV store leads a region")
        time.sleep(2)


def blob_bytes(request):
    directory = checked(request)
    return {"blob_bytes": sum(path.stat().st_size for path in (directory / "data").rglob("*.blob")),
            "data_bytes": sum(path.stat().st_size for path in (directory / "data").rglob("*")
                              if path.is_file())}


def net_counters(request):
    """Bytes each network interface has moved and the RDMA operation counts, to
    prove which network carried the data."""
    counters = {}
    for interface in Path("/sys/class/net").iterdir():
        statistics = interface / "statistics"
        counters[interface.name] = {name: int((statistics / f"{name}_bytes").read_text())
                                    for name in ("rx", "tx")}
    addresses = json.loads(run(["ip", "-j", "-4", "address"]))
    named = {row["ifname"]: [info["local"] for info in row.get("addr_info", [])] for row in addresses}
    return {"counters": counters, "addresses": named, "fabric": fabric_counters.sample()}


def stop(request):
    """Remove the server and its data; the container log is returned first."""
    directory = checked(request)
    name = container_name(request)
    present = run(["docker", "ps", "-aq", "--filter", f"name=^/{name}$",
                   "--filter", f"label={LABEL}={request['run']}"]).split()
    log = ""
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
    """Every server image of the trial is in this host's Docker cache at its
    pinned digest. The hosts have no route to a registry."""
    present = {}
    for name in ("kvrocks", "tikv", "pd"):
        present[name] = run(["docker", "image", "inspect", "--format", "{{.Id}}",
                             local.IMAGES[name]]).strip()
    return {"images": present}


ACTIONS = {"images": images, "start": start, "cluster": cluster, "settings": settings,
           "blobs": blob_bytes, "net": net_counters, "stop": stop}


def main(argv):
    action, path = argv
    request = json.loads(Path(path).read_text())
    print(json.dumps(ACTIONS[action](request), sort_keys=True))


if __name__ == "__main__":
    main(sys.argv[1:])
