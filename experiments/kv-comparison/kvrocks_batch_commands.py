#!/usr/bin/env python3
"""Kvrocks' batch commands against pipelines of single commands, on one server:
MGET against pipelined GETs, MSET against pipelined SETs, 4 KiB values, data
larger than the memory limit. One process per caller on a raw socket, so that
the client costs little. Desktop: `run-slot.sh python3 kvrocks_batch_commands.py DIR`."""

import base64
import json
import multiprocessing
import os
from pathlib import Path
import random
import socket
import subprocess
import sys
import time

import local

PORT = 16666
NAME = "kvb-commands"
KEYS = 3_000_000  # 12 GB of values
MEMORY = "4g"
CALLERS = 16
BATCHES = (16, 64)
SECONDS = 15
WARMUP = 3
ROUNDS = 2
VALUE_SIZE = 4096
# `$4096\r\n` + value + `\r\n`
GET_REPLY = VALUE_SIZE + 9
OK = b"+OK\r\n"
SETTINGS = {
    "workers": "16",
    "rocksdb.block_cache_size": "1300",
    "rocksdb.max_background_jobs": "8",
    "rocksdb.write_buffer_size": "128",
    "rocksdb.max_write_buffer_number": "4",
    "rocksdb.write_options.sync": "no",
}
BLOB = {
    "rocksdb.enable_blob_files": "yes",
    "rocksdb.min_blob_size": "4096",
    "rocksdb.enable_blob_garbage_collection": "yes",
    "rocksdb.blob_garbage_collection_age_cutoff": "25",
}


def values():
    generator = random.Random(7)
    return [base64.b64encode(generator.randbytes(3 * VALUE_SIZE // 4)) for _ in range(997)]


def bulk(data):
    return b"$%d\r\n%s\r\n" % (len(data), data)


def command(*parts):
    return b"*%d\r\n" % len(parts) + b"".join(map(bulk, parts))


def key(number):
    return b"key:%012d" % number


def connect():
    connection = socket.create_connection(("127.0.0.1", PORT), timeout=60)
    connection.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
    return connection


def exchange(connection, request, expected, buffer):
    """Send one call and read exactly its reply."""
    connection.sendall(request)
    view = memoryview(buffer)
    read = 0
    while read < expected:
        count = connection.recv_into(view[read:expected])
        if not count:
            raise RuntimeError("server closed the connection")
        if read == 0 and buffer[0] == ord("-"):
            raise RuntimeError(bytes(buffer[:count]).decode(errors="replace"))
        read += count


def ask(*parts):
    """A command with a short reply: an error, a status or one bulk string."""
    with connect() as connection:
        connection.sendall(command(*parts))
        reply = connection.recv(1 << 16)
        if reply.startswith(b"$"):
            header, _, rest = reply.partition(b"\r\n")
            while len(rest) < int(header[1:]) + 2:
                rest += connection.recv(1 << 16)
            return rest.decode(errors="replace")
        return reply.decode(errors="replace")


def fill_part(part, parts):
    pool = values()
    buffer = bytearray(len(OK))
    with connect() as connection:
        for start in range(part * KEYS // parts, (part + 1) * KEYS // parts, 64):
            numbers = range(start, min(start + 64, (part + 1) * KEYS // parts))
            pairs = [item for n in numbers for item in (key(n), pool[n % len(pool)])]
            exchange(connection, command(b"MSET", *pairs), len(OK), buffer)


def caller(mode, batch, seed, start, results):
    generator = random.Random(seed)
    pool = values()
    if mode == "get":
        expected = batch * GET_REPLY
    elif mode == "mget":
        expected = len(b"*%d\r\n" % batch) + batch * GET_REPLY
    elif mode == "set":
        expected = batch * len(OK)
    else:
        expected = len(OK)
    buffer = bytearray(expected)
    latencies = []
    with connect() as connection:
        while time.monotonic() < start + WARMUP + SECONDS:
            keys = [key(generator.randrange(KEYS)) for _ in range(batch)]
            if mode == "get":
                request = b"".join(command(b"GET", found) for found in keys)
            elif mode == "mget":
                request = command(b"MGET", *keys)
            elif mode == "set":
                request = b"".join(command(b"SET", found, generator.choice(pool)) for found in keys)
            else:
                request = command(b"MSET", *[item for found in keys
                                             for item in (found, generator.choice(pool))])
            began = time.monotonic()
            exchange(connection, request, expected, buffer)
            if began >= start + WARMUP:
                latencies.append(time.monotonic() - began)
    results.put(latencies)


def disk_reads(device):
    for line in Path("/proc/diskstats").read_text().splitlines():
        fields = line.split()
        if fields[2] == device:
            return int(fields[3])
    raise RuntimeError(f"no disk {device}")


def server_cpu():
    pid = subprocess.run(["docker", "inspect", "-f", "{{.State.Pid}}", NAME], check=True,
                         capture_output=True, text=True).stdout.strip()
    fields = Path(f"/proc/{pid}/stat").read_text().rsplit(")", 1)[1].split()
    return (int(fields[11]) + int(fields[12])) / os.sysconf("SC_CLK_TCK")


def cell(mode, batch, device):
    results = multiprocessing.Queue()
    start = time.monotonic() + 1
    processes = [multiprocessing.Process(target=caller, args=(mode, batch, seed, start, results), daemon=True)
                 for seed in range(CALLERS)]
    for process in processes:
        process.start()
    time.sleep(start + WARMUP - time.monotonic())
    reads, cpu = disk_reads(device), server_cpu()
    time.sleep(SECONDS)
    reads, cpu = disk_reads(device) - reads, server_cpu() - cpu
    latencies = sorted(value for _ in processes for value in results.get(timeout=120))
    for process in processes:
        process.join()
        if process.exitcode:
            raise RuntimeError(f"{mode} b{batch}: a caller failed")
    keys = len(latencies) * batch
    return {"mode": mode, "batch": batch, "calls_per_second": round(len(latencies) / SECONDS),
            "keys_per_second": round(keys / SECONDS),
            "p50_ms": round(latencies[len(latencies) // 2] * 1000, 2),
            "p99_ms": round(latencies[len(latencies) * 99 // 100] * 1000, 2),
            "disk_reads_per_key": round(reads / keys, 2),
            "server_cpu_us_per_key": round(cpu * 1e6 / keys, 1)}


def docker(*arguments, check=True):
    return subprocess.run(["docker", *arguments], check=check, capture_output=True, text=True).stdout


def start_server(directory, settings, cluster):
    docker("rm", "-f", NAME, check=False)
    lines = ["bind 127.0.0.1", f"port {PORT}", "dir /data",
             f"cluster-enabled {'yes' if cluster else 'no'}"]
    lines += [f"{name} {value}" for name, value in settings.items()]
    (directory / "kvrocks.conf").write_text("\n".join(lines) + "\n")
    docker("run", "-d", "--name", NAME, "--network", "host", "--cgroup-parent", "th-lab.slice",
           "--memory", MEMORY, "--memory-swap", MEMORY, "--ulimit", "nofile=1048576:1048576",
           "--user", f"{os.getuid()}:{os.getgid()}", "-v", f"{directory}:/data",
           "--entrypoint", "kvrocks", local.IMAGES["kvrocks"], "-c", "/data/kvrocks.conf")
    for _ in range(600):
        try:
            if ask(b"PING").startswith("+PONG"):
                return
        except OSError:
            pass
        time.sleep(0.5)
    raise RuntimeError("server did not start: " + docker("logs", "--tail", "20", NAME, check=False))


def settle():
    deadline = time.monotonic() + 600
    while time.monotonic() < deadline:
        info = dict(line.split(":", 1) for line in ask(b"INFO", b"rocksdb").splitlines() if ":" in line)
        if all(info.get(name, "0").strip() == "0"
               for name in ("compaction_pending", "num_running_compactions")):
            return
        time.sleep(5)
    print("compaction still running after 600 s", flush=True)


def drop_cache(directory):
    subprocess.run(["sync"], check=True)
    for path in directory.rglob("*"):
        if path.is_file():
            descriptor = os.open(path, os.O_RDONLY)
            os.posix_fadvise(descriptor, 0, 0, os.POSIX_FADV_DONTNEED)
            os.close(descriptor)


def main():
    root = Path(sys.argv[1]).resolve()
    source = subprocess.run(["findmnt", "-n", "-o", "SOURCE", "-T", str(root.parent)], check=True,
                            capture_output=True, text=True).stdout.strip().split("[")[0]
    device = Path(source).name
    rows = []
    for store, extra in (("kvrocks", {}), ("kvrocks-blob", BLOB)):
        directory = root / store
        directory.mkdir(parents=True)
        settings = {**SETTINGS, **extra}
        # The cluster mode of the matrix refuses keys of different slots.
        start_server(directory, settings, cluster=True)
        ask(b"CLUSTERX", b"SETNODEID", b"a" * 40)
        ask(b"CLUSTERX", b"SETNODES",
            b"%s 127.0.0.1 %d master - 0-16383" % (b"a" * 40, PORT), b"1")
        refused = {name: ask(*parts).strip() for name, parts in (
            ("MGET two slots", (b"MGET", key(1), key(2))),
            ("MSET two slots", (b"MSET", key(1), b"x", key(2), b"x")),
            ("MGET one hash tag", (b"MGET", b"{t}a", b"{t}b")))}
        print(store, "cluster mode:", json.dumps(refused), flush=True)
        start_server(directory, settings, cluster=False)
        began = time.monotonic()
        with multiprocessing.Pool(8) as workers:
            workers.starmap(fill_part, [(part, 8) for part in range(8)])
        print(store, f"filled {KEYS} keys in {time.monotonic() - began:.0f} s", flush=True)
        settle()
        docker("stop", NAME)
        drop_cache(directory)
        start_server(directory, settings, cluster=False)
        for modes in (("get", "mget"), ("set", "mset")):
            for repeat in range(ROUNDS):
                for batch in BATCHES:
                    for mode in modes:
                        row = {"store": store, "repeat": repeat + 1, **cell(mode, batch, device)}
                        rows.append(row)
                        print(json.dumps(row), flush=True)
        docker("rm", "-f", NAME)
        subprocess.run(["rm", "-rf", str(directory)], check=True)
    (root / "rows.json").write_text(json.dumps(rows, indent=1))


if __name__ == "__main__":
    main()
