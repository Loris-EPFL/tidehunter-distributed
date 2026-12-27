"""A/B of RocksDB's BlobDB file sizes on a one-server Kvrocks 2.17 with value
files, 64 KiB values, client on the same machine. A: target file 128 MiB, level
base 1 GiB (what mmax-kvrocks-blob-1615 ran); B: 1 MiB and 8 MiB. One settled
fill, restored by hard links (RocksDB never rewrites a table or value file), so
every run starts from the same state. Runs go in pairs of alternating order and
no pair starts that cannot end before the deadline; a second start in the same
root keeps the fill and the finished runs.

`all ROOT CLIENT` runs on a dedicated machine or, scaled down, in a desktop
slot; `report ROOT` prints the table."""

import argparse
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
SIZE = 65536
MIB = 1024**2
ARMS = {"A": (128, 1024), "B": (1, 8)}
ORDER = [("B", "A"), ("A", "B"), ("B", "A")]
ARGS = None


def arm_settings(arm):
    """The store profile of the fleet with its 64 KiB overrides; only the two
    file sizes differ between the arms."""
    target_mib, base_mib = ARMS[arm]
    return {**store_trial._KVROCKS_BLOB, "workers": "64", "rocksdb.max_total_wal_size": "3072",
            "rocksdb.block_cache_size": str(ARGS.memory_mib // 3), "rocksdb.max_subcompactions": "8",
            "rocksdb.target_file_size_base": str(target_mib),
            "rocksdb.max_bytes_for_level_base": str(base_mib * MIB)}


def write_cells():
    cell = store_trial._cell
    return [cell("write", 16, ARGS.write_seconds), cell("write", 16, ARGS.write_seconds, batch=16),
            cell("read", 16, ARGS.read_seconds), cell("read", 16, ARGS.read_seconds, batch=16)]


def docker(*arguments, check=True):
    return subprocess.run(["docker", *arguments], check=check, capture_output=True, text=True).stdout


def info():
    return dict(line.split(":", 1) for line in resp.ask(b"INFO", b"rocksdb").splitlines() if ":" in line)


def start_server(directory, settings):
    docker("rm", "-f", NAME, check=False)
    (directory / "kvrocks.conf").write_text(store_trial.kvrocks_config(settings, "127.0.0.1")
                                            .replace("port 6379", f"port {PORT}"))
    memory = f"{ARGS.memory_mib}m"
    extra = ["--cgroup-parent", ARGS.cgroup_parent] if ARGS.cgroup_parent else []
    docker("run", "-d", "--name", NAME, "--network", "host", *extra, "--cpuset-cpus", ARGS.server_cpus,
           "--memory", memory, "--memory-swap", memory, "--ulimit", "nofile=1048576:1048576",
           "--user", f"{os.getuid()}:{os.getgid()}", "-v", f"{directory}:/data",
           "--entrypoint", "kvrocks", ARGS.image, "-c", "/data/kvrocks.conf")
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


def session(directory, client, keys, reopen_cells, label):
    """One `kv-research` run against the server."""
    job = {"store": "kvrocks-blob", "backend": "kvrocks", "case_id": label, "keys": keys,
           "value_size": SIZE, "key_namespace_hex": f"{SIZE:032x}",
           "cells": [store_trial._cell("read", 1, 1)]}
    options = store_trial_case.server_options("kvrocks-blob", "kvrocks", ["127.0.0.1"], None)
    options.update(nodes=[f"127.0.0.1:{PORT}"], required_primary_nodes=1)
    config = store_trial_case.client_config(job, options, "0" * 40, 3600, reopen_cells)
    # A stalled server holds a batch for minutes. The client ends a case at its
    # first timeout, so a cell waits the stall out and shows it in its rates.
    (directory / "config.json").write_text(json.dumps(config).replace('"request_timeout_ms": 60000',
                                                                     '"request_timeout_ms": 300000'))
    with (directory / "client.log").open("w") as log:
        status = subprocess.run(["taskset", "-c", ARGS.client_cpus, client, "--config", directory / "config.json",
                                 "--output", directory / "result"], stdout=log, stderr=log).returncode
    cells = directory / "result/cells.json"
    if status and reopen_cells and cells.exists():
        note(f"MARK {label}: the client failed after finishing some cells")
    elif status:
        raise RuntimeError(f"client failed with {status}: {(directory / 'client.log').read_text()[-1500:]}")
    return json.loads(cells.read_text())


def device_of(path):
    source = subprocess.run(["findmnt", "-n", "-o", "SOURCE", "-T", str(path)], check=True,
                            capture_output=True, text=True).stdout.strip().split("[")[0]
    return Path(source).name


def cpu_list(text):
    cpus = set()
    for part in text.split(","):
        first, _, last = part.partition("-")
        cpus.update(range(int(first), int(last or first) + 1))
    return cpus


def cpu_ticks():
    """(busy, total) of the server's and of the client's CPUs."""
    groups = {"server": cpu_list(ARGS.server_cpus), "client": cpu_list(ARGS.client_cpus)}
    ticks = {name: [0, 0] for name in groups}
    for line in Path("/proc/stat").read_text().splitlines():
        fields = line.split()
        if not fields[0].startswith("cpu") or fields[0] == "cpu":
            continue
        values = [int(value) for value in fields[1:9]]
        for name, cpus in groups.items():
            if int(fields[0][3:]) in cpus:
                ticks[name][0] += sum(values) - values[3] - values[4]
                ticks[name][1] += sum(values)
    return ticks


def sample(device, root, stop, rows):
    """Once a second: the tree, the compaction debt, the CPUs, the disk and the
    free space. Says so after 10 s without a command served."""
    served, moved, before = -1, time.monotonic(), cpu_ticks()
    while not stop.wait(1):
        row = {"time": time.time()}
        for line in Path("/proc/diskstats").read_text().splitlines():
            fields = line.split()
            if fields[2] == device:
                row.update(read_bytes=int(fields[5]) * 512, write_bytes=int(fields[9]) * 512)
        ticks = cpu_ticks()
        for name in ticks:
            total = ticks[name][1] - before[name][1]
            row[f"{name}_cpu"] = round((ticks[name][0] - before[name][0]) / total, 3) if total else 0
        before = ticks
        try:
            state = info()
            row.update(l0=int(state["num_files_at_level[metadata]"].strip().strip("[]").split(",")[0]),
                       pending=int(state["estimate_pending_compaction_bytes[metadata]"]),
                       running=int(state["num_running_compactions"]))
            count = int(dict(line.split(":", 1) for line in resp.ask(b"INFO", b"stats").splitlines()
                             if ":" in line)["total_commands_processed"])
            # This sampler's own two requests count too.
            if count - served > 4:
                moved = time.monotonic()
            served = row["served"] = count
        except (OSError, KeyError, ValueError):
            pass
        quiet = time.monotonic() - moved
        if quiet >= 10 and int(quiet) % 10 == 0:
            print(f"ALARM no command served for {quiet:.0f} s", flush=True)
        row["free"] = shutil.disk_usage(root).free
        rows.append(row)
        if row["free"] < ARGS.free_floor_gb * 10**9:
            print("ALARM free space below the floor: stopping the server", flush=True)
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
    """What RocksDB's LOG says: every option it ran with, its slowdowns by
    cause and its level-0 compactions."""
    wanted = {"max_subcompactions": settings["rocksdb.max_subcompactions"],
              "target_file_size_base": str(int(settings["rocksdb.target_file_size_base"]) * MIB),
              "max_bytes_for_level_base": settings["rocksdb.max_bytes_for_level_base"]}
    options, delayed, stops, level0, jobs = {}, [], {}, {}, []
    for line in log.read_text(errors="replace").splitlines():
        if " Options." in line:
            key, _, value = line.split(" Options.", 1)[1].partition(":")
            if not value.strip().startswith("0x"):
                options.setdefault(key.strip(), set()).add(value.strip())
        if "Stalling writes" in line or "Stopping writes" in line:
            cause = ("memtables" if "immutable memtables" in line else
                     "level0" if "level-0 files" in line else "pending_bytes")
            if "Stalling writes" in line:
                delayed.append(int(line.rsplit(" ", 1)[1]))
                cause = "delayed_" + cause
            else:
                cause = "stopped_" + cause
            stops[cause] = stops.get(cause, 0) + 1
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
        if options.get(key) != {value}:
            raise RuntimeError(f"the LOG shows {key} = {options.get(key)}, planned {value}")
    return {"options": {key: sorted(values) for key, values in options.items()}, "causes": stops,
            "lowest_delayed_rate": min(delayed, default=None), "level0_compactions": jobs}


def note(text):
    print(f"{time.strftime('%H:%M:%S')} {text}", flush=True)


def fill(root, client):
    data = root / "snapshot"
    data.mkdir(parents=True)
    keys = ARGS.data_bytes // SIZE
    start_server(data, arm_settings("A"))
    began = time.monotonic()
    note(f"fill of {keys} keys")
    session(root, client, keys, None, "fill")
    filled = round(time.monotonic() - began)
    settled = settle()
    docker("stop", "-t", "120", NAME)
    log_facts(data / "db/LOG", arm_settings("A"))
    docker("rm", "-f", NAME)
    record = {"keys": keys, "fill_seconds": filled, "settle": settled,
              "bytes": sum(path.stat().st_size for path in data.rglob("*") if path.is_file())}
    (root / "fill.json").write_text(json.dumps(record))
    note(f"filled {json.dumps(record)}")
    return keys


def restore(snapshot, work):
    """`work` as the settled fill: table and value files are never rewritten in
    place, so they are hard links; the rest is copied."""
    subprocess.run(["rm", "-rf", str(work)], check=True)

    def place(source, target):
        if source.endswith((".sst", ".blob")):
            os.link(source, target)
        else:
            shutil.copy2(source, target)

    shutil.copytree(snapshot, work, copy_function=place)
    (work / "db/LOG").unlink()


def run(root, arm, repeat, client, keys):
    output = root / f"{arm}-r{repeat}"
    if (output / "run.json").exists():
        return
    subprocess.run(["rm", "-rf", str(output)], check=True)
    output.mkdir()
    work = root / "work"
    restore(root / "snapshot", work)
    settings = arm_settings(arm)
    drop_cache(work)
    start_server(work, settings)
    record = {"arm": arm, "repeat": repeat, "settle_before": settle(), "started": time.time()}
    note(f"run {arm} r{repeat}")
    rows, stop = [], threading.Event()
    sampler = threading.Thread(target=sample, args=(device_of(root), root, stop, rows))
    sampler.start()
    try:
        cells = session(output, client, keys, write_cells(), f"ab-{arm}-r{repeat}")
    finally:
        stop.set()
        sampler.join()
        (output / "samples.json").write_text(json.dumps(rows))
        shutil.copyfile(work / "db/LOG", output / "LOG")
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
    for name in ("server", "client"):
        record[f"peak_{name}_cpu"] = max(row[f"{name}_cpu"] for row in rows)
        record[f"mean_{name}_cpu"] = round(sum(row[f"{name}_cpu"] for row in rows) / len(rows), 3)
    kernel = subprocess.run(["journalctl", "-k", "--since", f"@{int(record['started'])}", "--no-pager"],
                            capture_output=True, text=True).stdout
    record["kernel_bad_lines"] = sum(any(word in line for word in ("Bad page", "BUG:", "Oops", "general protection"))
                                     for line in kernel.splitlines())
    (output / "run.json").write_text(json.dumps(record))
    report(root)
    if any(cell["bad"] for cell in record["cells"]) or record["kernel_bad_lines"]:
        note(f"MARK {arm} r{repeat}: a wrong value, a failed or timed-out call or a kernel line")


def run_all(root, client):
    """The fill, then the pairs; a pair starts only if one as long as the last
    fits before the deadline."""
    done = root / "fill.json"
    keys = json.loads(done.read_text())["keys"] if done.exists() else fill(root, client)
    pair_seconds = 2 * (2 * ARGS.write_seconds + 2 * ARGS.read_seconds + 120)
    for repeat, pair in enumerate(ORDER[:ARGS.repeats], 1):
        left = ARGS.deadline - time.time()
        if left < pair_seconds * 1.1:
            note(f"budget stop: {left:.0f} s left, a pair takes {pair_seconds:.0f} s; {repeat - 1} pairs done")
            break
        began = time.monotonic()
        for arm in pair:
            run(root, arm, repeat, client, keys)
        pair_seconds = time.monotonic() - began
        note(f"pair {repeat} done in {pair_seconds:.0f} s")
    note("end")


def report(root):
    runs = [json.loads(path.read_text()) for path in sorted(root.glob("*/run.json"))]
    lines = [(root / "fill.json").read_text()]
    for record in runs:
        jobs = record["log"]["level0_compactions"]
        cells = " | ".join(f"{c['name']} {c['calls_per_second']}/s stall={c['share_below_tenth']} "
                           f"p99={c['p99_us']}us bad={c['bad']}" for c in record["cells"])
        lines.append(
            f"{record['arm']} r{record['repeat']}: {cells}\n  causes={record['log']['causes']} "
            f"min_delayed_rate={record['log']['lowest_delayed_rate']} peakL0={record['peak_l0']} "
            f"L0jobs={len(jobs)} threads_per_job={[j['threads'] for j in jobs]}\n  "
            f"ssd_read_GB={record['ssd_read_bytes'] / 1e9:.0f} disk_GB={record['disk_bytes'] / 1e9:.0f} "
            f"files={record['files']} cpu server mean/peak={record['mean_server_cpu']}/{record['peak_server_cpu']} "
            f"client={record['mean_client_cpu']}/{record['peak_client_cpu']} kernel_bad={record['kernel_bad_lines']}")
    first = {arm: next((r for r in runs if r["arm"] == arm), None) for arm in ARMS}
    if all(first.values()):
        a, b = (first[arm]["log"]["options"] for arm in ("A", "B"))
        lines.append(f"options that differ in the LOG: { {k: (a.get(k), b.get(k)) for k in a.keys() | b.keys() if a.get(k) != b.get(k)} }")
    (root / "report.txt").write_text("\n".join(lines) + "\n")


def main():
    global ARGS
    parser = argparse.ArgumentParser()
    parser.add_argument("action", choices=["all", "report"])
    parser.add_argument("root", type=Path)
    parser.add_argument("client", type=Path, nargs="?")
    parser.add_argument("--data-bytes", type=int, default=120 * 10**9)
    parser.add_argument("--memory-mib", type=int, default=store_trial.SERVER_MEMORY_MIB)
    parser.add_argument("--write-seconds", type=int, default=180)
    parser.add_argument("--read-seconds", type=int, default=30)
    parser.add_argument("--repeats", type=int, default=3)
    parser.add_argument("--deadline", type=float, default=float("inf"), help="epoch seconds")
    # 16 vCPUs, 8 cores: the client gets two whole cores.
    parser.add_argument("--server-cpus", default="0-5,8-13")
    parser.add_argument("--client-cpus", default="6,7,14,15")
    parser.add_argument("--cgroup-parent", default="")
    parser.add_argument("--image", default=local.IMAGES["kvrocks"])
    parser.add_argument("--free-floor-gb", type=int, default=200)
    ARGS = parser.parse_args()
    root = ARGS.root.resolve()
    if ARGS.action == "all":
        run_all(root, ARGS.client.resolve())
    report(root)


if __name__ == "__main__":
    main()
