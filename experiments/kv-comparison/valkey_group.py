"""Several Valkey server processes of one host, in one unit.

    valkey_group.py --processes N --cpus 16 BINARY SERVER_ARGS...

`SERVER_ARGS` are those of one server with `--port`, `--rdma-port`, `--dir` and
`--cluster-config-file`; process `i` takes each port plus `PORT_STRIDE * i`
and its own directory below `--dir`. The servers, and on a cloud host the RDMA
interrupts, run on `--cpus` vCPUs that are whole physical cores of one NUMA
node, so that only the memory differs from the other stores' servers. The unit
ends, with all of them, when one of them ends.

The unit's journal also records what the RDMA device sent (egress of the
server): a line a minute, and at the end, so that the tail of the journal holds
it, the bytes of each counter, its highest rate and every interval at or above
`LIMIT_GBIT`. A counter proves a cell stayed below the limit only if its bytes
cover the payload the cell read from this server; some count no RDMA data.
"""
from __future__ import annotations

import argparse
import json
import os
from pathlib import Path
import signal
import sys
import threading
import time

LIMIT_GBIT = 32
PORT_STRIDE = 100
PORT = 6379
RDMA_PORT = 6380


def endpoints(address, processes, rdma=False):
    """The endpoints of one host's servers, process 0 first."""
    base = RDMA_PORT if rdma else PORT
    return [f"{address}:{base + PORT_STRIDE * index}" for index in range(processes)]


def cpu_list(text):
    """The numbers of a kernel CPU list: `0-3,8`."""
    found = []
    for part in text.strip().split(","):
        first, _, last = part.partition("-")
        found.extend(range(int(first), int(last or first) + 1))
    return found


def pick_cpus(count, system=Path("/sys/devices/system")):
    """`count` vCPUs that are whole physical cores of one NUMA node."""
    for node in sorted(system.glob("node/node*"), key=lambda path: int(path.name[4:])):
        chosen, seen = [], set()
        for cpu in cpu_list((node / "cpulist").read_text()):
            if cpu in seen:
                continue
            siblings = cpu_list(
                (system / f"cpu/cpu{cpu}/topology/thread_siblings_list").read_text())
            seen.update(siblings)
            if len(chosen) + len(siblings) <= count:
                chosen.extend(siblings)
            if len(chosen) == count:
                return sorted(chosen)
    raise ValueError(f"no NUMA node has whole cores for {count} vCPUs")


def pin_interrupts(cpus, proc=Path("/proc")):
    """Put the RDMA device's interrupts on `cpus`; returns those moved."""
    moved = []
    for line in (proc / "interrupts").read_text().splitlines():
        number = line.partition(":")[0].strip()
        if number.isdigit() and "irdma" in line:
            try:
                (proc / "irq" / number / "smp_affinity_list").write_text(
                    ",".join(map(str, cpus)))
                moved.append(int(number))
            except OSError:
                pass  # a managed interrupt cannot be moved
    return moved


def sent_bytes(root=Path("/sys/class/infiniband")):
    """The bytes each RDMA device has sent, by every counter it has; which one
    counts RDMA data differs between drivers. `{(device, counter): bytes}`."""
    found = {}
    for device in sorted(root.glob("*")):
        port = device / "ports" / "1"
        paths = {"port_xmit_data": (port / "counters" / "port_xmit_data", 4),
                 "ip4OutOctets": (port / "hw_counters" / "ip4OutOctets", 1),
                 **{f"netdev {net.name}": (net / "statistics" / "tx_bytes", 1)
                    for net in (device / "device" / "net").glob("*")}}
        for name, (path, unit) in paths.items():
            try:
                found[(device.name, name)] = int(path.read_text()) * unit
            except (OSError, ValueError):
                pass  # this driver has no such counter
    return found


def gbit_rates(before, after, seconds):
    """The rate of each counter between two samples; a reset counter is left out."""
    return {" ".join(key): (value - before[key]) * 8 / 1e9 / seconds
            for key, value in after.items() if key in before and value >= before[key]}


class Egress:
    """What this host's RDMA devices have sent since it was made."""

    def __init__(self):
        self.first = self.before = sent_bytes()
        self.since = time.time()
        self.highest, self.minute, self.over = {}, {}, {}

    def sample(self):
        after, now = sent_bytes(), time.time()
        for name, rate in gbit_rates(self.before, after, now - self.since).items():
            self.highest[name] = max(rate, self.highest.get(name, 0))
            self.minute[name] = max(rate, self.minute.get(name, 0))
            if rate >= LIMIT_GBIT:
                # Samples that follow one another are one interval.
                episodes = self.over.setdefault(name, [])
                if episodes and episodes[-1][1] >= self.since:
                    episodes[-1][1] = now
                else:
                    episodes.append([self.since, now])
        self.before, self.since = after, now

    def summary(self):
        return {
            "sent_bytes": {" ".join(key): value - self.first[key]
                           for key, value in self.before.items() if key in self.first},
            "highest_gbit": {name: round(rate, 2) for name, rate in self.highest.items()},
            "over_limit": {name: [[round(start), round(end)] for start, end in episodes]
                           for name, episodes in self.over.items()},
        }

    def run(self, interval=5.0, report=60.0):
        last = time.time()
        while True:
            time.sleep(interval)
            self.sample()
            if self.since - last >= report:
                print("valkey-group: egress peak Gbit/s " + json.dumps(
                    {name: round(rate, 2) for name, rate in self.minute.items()}), flush=True)
                self.minute.clear()
                last = self.since


def server_args(args, index):
    """The arguments of process `index`."""
    result = list(args)
    for flag in ("--port", "--rdma-port"):
        at = result.index(flag) + 1
        result[at] = str(int(result[at]) + PORT_STRIDE * index)
    if index:
        directory = Path(result[result.index("--dir") + 1]) / f"p{index}"
        directory.mkdir(exist_ok=True)
        result[result.index("--dir") + 1] = str(directory)
        at = result.index("--cluster-config-file") + 1
        result[at] = str(directory / Path(result[at]).name)
    return result


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__,
                                     formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--processes", type=int, required=True)
    parser.add_argument("--cpus", type=int, default=16)
    parser.add_argument("binary")
    parser.add_argument("args", nargs=argparse.REMAINDER)
    options = parser.parse_args(argv)
    available = os.sched_getaffinity(0)
    cpus = pick_cpus(options.cpus) if options.cpus < len(available) else sorted(available)
    os.sched_setaffinity(0, cpus)
    product = Path("/sys/class/dmi/id/product_name")
    # The desktop's interrupts are never touched.
    cloud = product.is_file() and "Google" in product.read_text()
    print("valkey-group: " + json.dumps(
        {"processes": options.processes, "cpus": cpus,
         "interrupts": pin_interrupts(cpus) if cloud else []}), flush=True)
    children = {}
    for index in range(options.processes):
        command = [options.binary, *server_args(options.args, index)]
        children[os.spawnv(os.P_NOWAIT, options.binary, command)] = index

    def stop(*_):
        for child in children:
            try:
                os.kill(child, signal.SIGTERM)
            except ProcessLookupError:
                pass

    signal.signal(signal.SIGTERM, stop)
    egress = Egress()
    threading.Thread(target=egress.run, daemon=True).start()
    child, status = os.wait()
    index = children.pop(child)
    print(f"valkey-group: server {index} ended with status {status}", flush=True)
    stop()
    while children:
        done, _ = os.wait()
        children.pop(done, None)
    egress.sample()
    print("valkey-group: egress of the run " + json.dumps(egress.summary()), flush=True)
    # A failed transient unit stays loaded and the next case could not take its
    # name; a server that ended is seen by the unit no longer being active.
    return 0


if __name__ == "__main__":
    sys.exit(main())
