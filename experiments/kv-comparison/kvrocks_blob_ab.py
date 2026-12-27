#!/usr/bin/env python3
"""Desktop A/B: do RocksDB's recommended BlobDB file sizes change the write
slowdowns of Kvrocks 2.17.0 with value files? One server, the store trial's
client, one fill per size and arm, each measured run on a reflink copy of it.

    kvrocks_blob_ab.py fill SIZE ARM ROOT CLIENT
    kvrocks_blob_ab.py run SIZE ARM REPEAT ROOT CLIENT
    kvrocks_blob_ab.py report ROOT

Every step is one hold of the desktop slot."""

import csv
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
import threading
import time

import kvrocks_batch_commands as resp
import local
import store_trial
import store_trial_case

NAME = "kvb-ab-server"
PORT = resp.PORT
MEMORY = "4g"
DATA_BYTES = 16_000_000_000
FREE_FLOOR = 125 * 10**9
MIB = 1024**2
COMMON = {
    "rocksdb.block_cache_size": "1365",
    "rocksdb.max_background_jobs": "8",
    "rocksdb.write_buffer_size": "256",
    "rocksdb.max_write_buffer_number": "6",
    "rocksdb.write_options.sync": "no",
    "rocksdb.write_options.disable_wal": "no",
    "rocksdb.enable_blob_files": "yes",
    "rocksdb.min_blob_size": "4096",
    "rocksdb.enable_blob_garbage_collection": "yes",
    "rocksdb.blob_garbage_collection_age_cutoff": "25",
}


def arm_settings(size, arm):
    """The settings of an arm. The A arms are what mmax-kvrocks-blob-1615 ran."""
    def files(split, target_mib, base_mib):
        return {"rocksdb.max_subcompactions": str(split),
                "rocksdb.target_file_size_base": str(target_mib),
                "rocksdb.max_bytes_for_level_base": str(base_mib * MIB)}
    if size == 4096:
        table = {"A": files(2, 128, 256), "B": files(2, 4, 32),
                 "A8": files(8, 128, 256), "B8": files(8, 4, 32)}
        return {**COMMON, "workers": "128", **table[arm]}
    table = {"A": files(8, 128, 1024), "B": files(8, 1, 8)}
    return {**COMMON, "workers": "64", "rocksdb.max_total_wal_size": "3072", **table[arm]}


def write_cells():
    cell = store_trial._cell
    return [cell("write", 16, 120), cell("write", 16, 60, batch=16),
            cell("read", 16, 30), cell("read", 16, 30, batch=16)]


def docker(*arguments, check=True):
    return subprocess.run(["docker", *arguments], check=check, capture_output=True, text=True).stdout


def info():
    return dict(line.split(":", 1) for line in resp.ask(b"INFO", b"rocksdb").splitlines() if ":" in line)


def start_server(directory, settings):
    docker("rm", "-f", NAME, check=False)
    lines = ["bind 127.0.0.1", f"port {PORT}", "dir /data", "cluster-enabled yes"]
    lines += [f"{key} {value}" for key, value in settings.items()]
    (directory / "kvrocks.conf").write_text("\n".join(lines) + "\n")
    docker("run", "-d", "--name", NAME, "--network", "host", "--cgroup-parent", "th-lab.slice",
           "--memory", MEMORY, "--memory-swap", MEMORY, "--ulimit", "nofile=1048576:1048576",
           "--user", f"{os.getuid()}:{os.getgid()}", "-v", f"{directory}:/data",
           "--entrypoint", "kvrocks", local.IMAGES["kvrocks"], "-c", "/data/kvrocks.conf")
    for _ in range(1200):
        try:
            if resp.ask(b"PING").startswith("+PONG"):
                break
        except OSError:
            pass
        time.sleep(0.5)
    else:
        raise RuntimeError("server did not start: " + docker("logs", "--tail", "20", NAME, check=False))
    resp.ask(b"CLUSTERX", b"SETNODEID", b"a" * 40)
    reply = resp.ask(b"CLUSTERX", b"SETNODES", b"%s 127.0.0.1 %d master - 0-16383" % (b"a" * 40, PORT), b"1")
    if not reply.startswith("+OK"):
        raise RuntimeError("cluster setup refused: " + reply)


def settle():
    """Until no compaction runs or waits for 10 s, at most 900 s."""
    began, quiet = time.monotonic(), None
    while time.monotonic() - began < 900:
        state = info()
        idle = all(state.get(key, "1").strip() == "0"
                   for key in ("num_running_compactions", "compaction_pending", "num_running_flushes"))
        quiet = (quiet or time.monotonic()) if idle else None
        if quiet and time.monotonic() - quiet >= 10:
            return {"seconds": round(time.monotonic() - began), "idle": True}
        time.sleep(2)
    return {"seconds": 900, "idle": False}


def session(directory, client, size, keys, reopen_cells, label):
    """One `kv-research` run against the server."""
    job = {"store": "kvrocks-blob", "backend": "kvrocks", "case_id": label, "keys": keys,
           "value_size": size, "key_namespace_hex": f"{size:032x}",
           "cells": [store_trial._cell("read", 1, 1)],
           **({"preload_batch": 64} if size == 4096 else {})}
    options = store_trial_case.server_options("kvrocks-blob", "kvrocks", ["127.0.0.1"], None)
    options.update(nodes=[f"127.0.0.1:{PORT}"], required_primary_nodes=1)
    config = store_trial_case.client_config(job, options, "0" * 40, 3600, reopen_cells)
    (directory / "config.json").write_text(json.dumps(config))
    with (directory / "client.log").open("w") as log:
        status = subprocess.run([client, "--config", directory / "config.json", "--output",
                                 directory / "result"], stdout=log, stderr=log).returncode
    if status:
        raise RuntimeError(f"client failed with {status}: {(directory / 'client.log').read_text()[-1500:]}")
    return json.loads((directory / "result/cells.json").read_text())


def device_of(path):
    source = subprocess.run(["findmnt", "-n", "-o", "SOURCE", "-T", str(path)], check=True,
                            capture_output=True, text=True).stdout.strip().split("[")[0]
    return Path(source).name


def sample(device, root, stop, rows):
    """Once a second: the tree, the compaction debt, the disk and the free space."""
    while not stop.wait(1):
        row = {"time": time.time()}
        for line in Path("/proc/diskstats").read_text().splitlines():
            fields = line.split()
            if fields[2] == device:
                row.update(read_bytes=int(fields[5]) * 512, write_bytes=int(fields[9]) * 512)
        try:
            state = info()
            row.update(l0=int(state["num_files_at_level[metadata]"].strip().strip("[]").split(",")[0]),
                       pending=int(state["estimate_pending_compaction_bytes[metadata]"]),
                       running=int(state["num_running_compactions"]))
        except (OSError, KeyError, ValueError):
            pass
        row["free"] = shutil.disk_usage(root).free
        rows.append(row)
        if row["free"] < FREE_FLOOR:
            print("free space below the floor: stopping the server", flush=True)
            docker("stop", "-t", "5", NAME, check=False)
            return


def drop_cache(directory):
    os.sync()
    for path in directory.rglob("*"):
        if path.is_file():
            descriptor = os.open(path, os.O_RDONLY)
            os.posix_fadvise(descriptor, 0, 0, os.POSIX_FADV_DONTNEED)
            os.close(descriptor)


def log_facts(log, settings):
    """What RocksDB's LOG says: the options it ran with, its slowdowns and its
    level-0 compactions."""
    wanted = {"max_subcompactions": settings["rocksdb.max_subcompactions"],
              "target_file_size_base": str(int(settings["rocksdb.target_file_size_base"]) * MIB),
              "max_bytes_for_level_base": settings["rocksdb.max_bytes_for_level_base"]}
    found, delayed, stopped, level0, jobs = {}, [], 0, {}, []
    for line in log.read_text(errors="replace").splitlines():
        for key in wanted:
            if f"Options.{key}:" in line:
                found.setdefault(key, set()).add(line.rsplit(":", 1)[1].strip())
        if "Stalling writes" in line:
            delayed.append(int(line.rsplit(" ", 1)[1]))
        elif "Stopping writes" in line:
            stopped += 1
        elif "EVENT_LOG_v1" in line and "compaction_" in line:
            event = json.loads(line[line.index("{"):])
            if event["event"] == "compaction_started" and event.get("files_L0"):
                level0[event["job"]] = event.get("input_data_size", 0)
            elif event["event"] == "compaction_finished" and event["job"] in level0:
                jobs.append({"at": event["time_micros"] / 1e6, "input_bytes": level0.pop(event["job"]),
                             "seconds": event["compaction_time_micros"] / 1e6,
                             "records": event["num_input_records"],
                             "threads": event.get("num_subcompactions", 1)})
    for key, value in wanted.items():
        if found.get(key) != {value}:
            raise RuntimeError(f"the LOG shows {key} = {found.get(key)}, planned {value}")
    return {"options": wanted, "delayed_lines": len(delayed), "lowest_delayed_rate": min(delayed, default=None),
            "stop_lines": stopped, "level0_compactions": jobs}


def fill(size, arm, root, client):
    directory = root / f"{size}-{arm}"
    data = directory / "snapshot"
    data.mkdir(parents=True)
    # Random values: the file system must neither compress nor spend time trying.
    subprocess.run(["btrfs", "property", "set", str(data), "compression", "none"], check=True)
    keys = DATA_BYTES // size
    start_server(data, arm_settings(size, arm))
    began = time.monotonic()
    session(directory, client, size, keys, None, f"fill-{size}-{arm}")
    filled = round(time.monotonic() - began)
    settled = settle()
    docker("stop", "-t", "120", NAME)
    log_facts(data / "db/LOG", arm_settings(size, arm))
    docker("rm", "-f", NAME)
    record = {"keys": keys, "fill_seconds": filled, "settle": settled}
    (directory / "fill.json").write_text(json.dumps(record))
    print(json.dumps(record), flush=True)


def run(size, arm, repeat, root, client):
    directory = root / f"{size}-{arm}"
    output = directory / f"r{repeat}"
    output.mkdir()
    work = directory / "work"
    subprocess.run(["rm", "-rf", str(work)], check=True)
    subprocess.run(["cp", "-a", "--reflink=always", str(directory / "snapshot"), str(work)], check=True)
    (work / "db/LOG").unlink()
    settings = arm_settings(size, arm)
    keys = json.loads((directory / "fill.json").read_text())["keys"]
    drop_cache(work)
    start_server(work, settings)
    record = {"size": size, "arm": arm, "repeat": repeat, "settle_before": settle(),
              "started": time.time(), "load_before": os.getloadavg()}
    rows, stop = [], threading.Event()
    sampler = threading.Thread(target=sample, args=(device_of(root), root, stop, rows))
    sampler.start()
    try:
        cells = session(output, client, size, keys, write_cells(), f"ab-{size}-{arm}-r{repeat}")
    finally:
        stop.set()
        sampler.join()
        (output / "samples.json").write_text(json.dumps(rows))
        shutil.copyfile(work / "db/LOG", output / "LOG")
    pid = docker("inspect", "-f", "{{.State.Pid}}", NAME).strip()
    record["open_files"] = len(os.listdir(f"/proc/{pid}/fd"))
    files = [path for path in (work / "db").iterdir() if path.suffix in (".sst", ".blob")]
    record["files"] = {suffix: sum(path.suffix == suffix for path in files) for suffix in (".sst", ".blob")}
    record["disk_bytes"] = sum(path.stat().st_size for path in files)
    docker("rm", "-f", NAME)
    subprocess.run(["rm", "-rf", str(work)], check=True)
    record["log"] = log_facts(output / "LOG", settings)
    record["cells"] = []
    for cell in cells:
        with (output / f"result/rate-trace-{cell['name']}.csv").open() as stream:
            rates = [int(row["success"]) for row in csv.DictReader(stream)][:int(cell["seconds"])]
        median = sorted(rates)[len(rates) // 2]
        latency = max((value for key, value in cell["distributions"].items() if key.endswith(".api.success")),
                      key=lambda value: value["count"])
        record["cells"].append({
            "name": cell["name"], "calls_per_second": round(cell["succeeded"] * 1e9 / cell["exposure_ns"]),
            "median_second": median, "share_below_tenth": round(sum(r < median / 10 for r in rates) / len(rates), 3),
            "p99_us": round(latency["p99_upper_bound_ns"] / 1e3),
            "bad": cell["errors_or_wrong_values"] + cell["timeouts_or_unknown_mutations"] + cell["rejected"]})
    record["ssd_read_bytes"] = rows[-1]["read_bytes"] - rows[0]["read_bytes"]
    record["ssd_write_bytes"] = rows[-1]["write_bytes"] - rows[0]["write_bytes"]
    record["peak_l0"] = max(row.get("l0", 0) for row in rows)
    record["peak_pending_bytes"] = max(row.get("pending", 0) for row in rows)
    kernel = subprocess.run(["journalctl", "-k", "--since", f"@{int(record['started'])}", "--no-pager"],
                            capture_output=True, text=True).stdout
    record["kernel_bad_lines"] = sum(any(word in line for word in ("Bad page", "BUG:", "Oops", "general protection"))
                                     for line in kernel.splitlines())
    (output / "run.json").write_text(json.dumps(record))
    brief = {key: value for key, value in record.items() if key != "log"}
    brief["log"] = {key: value for key, value in record["log"].items() if key != "level0_compactions"}
    print(json.dumps(brief), flush=True)


def report(root):
    for path in sorted(root.glob("*/r*/run.json")):
        record = json.loads(path.read_text())
        jobs = record["log"]["level0_compactions"]
        writes = " ".join(f"{c['name']}={c['calls_per_second']}/s low={c['share_below_tenth']} bad={c['bad']}"
                          for c in record["cells"])
        print(record["size"], record["arm"], record["repeat"], writes,
              f"delayed={record['log']['delayed_lines']} min_rate={record['log']['lowest_delayed_rate']}",
              f"stops={record['log']['stop_lines']} peakL0={record['peak_l0']}",
              f"L0jobs={len(jobs)} threads={sorted({j['threads'] for j in jobs})}",
              f"ssd_read_GB={record['ssd_read_bytes'] / 1e9:.0f} files={record['files']} fds={record['open_files']}",
              f"disk_GB={record['disk_bytes'] / 1e9:.0f} kernel_bad={record['kernel_bad_lines']}")


if __name__ == "__main__":
    action = sys.argv[1]
    if action == "report":
        report(Path(sys.argv[2]).resolve())
    elif action == "fill":
        size, arm, root, client = sys.argv[2:6]
        fill(int(size), arm, Path(root).resolve(), Path(client).resolve())
    else:
        size, arm, repeat, root, client = sys.argv[2:7]
        run(int(size), arm, int(repeat), Path(root).resolve(), Path(client).resolve())
