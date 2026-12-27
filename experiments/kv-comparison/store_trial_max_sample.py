"""What one machine did between two moments: CPU, block devices, network.

Runs on a storage host through `store_trial_host.py` (operation `max_sample`)
and on an application machine as `python3 store_trial_max_sample.py <json>`.
The request gives the window as epoch seconds, so a late start shortens the
window instead of moving it past the cell.
"""
import json
import os
import sys
import time
from pathlib import Path

# A core busy for more than this share of the window counts as full.
CORE_FULL = 0.90


def cpu_ticks(text):
    """`{name: (total, idle)}` of the `cpu*` lines of `/proc/stat`."""
    found = {}
    for line in text.splitlines():
        if not line.startswith("cpu"):
            break
        name, *values = line.split()
        values = [int(value) for value in values[:8]]
        found[name] = (sum(values), values[3] + values[4])
    return found


def device_stats(root=Path("/sys/block")):
    """`{device: (sectors read, sectors written, ms with a request)}` of every
    block device with hardware behind it (not loop, md or ramdisk)."""
    found = {}
    for device in root.iterdir():
        if not (device / "device").exists():
            continue
        fields = (device / "stat").read_text().split()
        found[device.name] = (int(fields[2]), int(fields[6]), int(fields[9]))
    return found


def interface_bytes(root=Path("/sys/class/net")):
    """`(received, sent)` summed over every interface but the loopback."""
    received = sent = 0
    for interface in root.iterdir():
        if interface.name == "lo" or not (interface / "device").exists():
            continue
        received += int((interface / "statistics/rx_bytes").read_text())
        sent += int((interface / "statistics/tx_bytes").read_text())
    return received, sent


def fabric_bytes(root=Path("/sys/class/infiniband")):
    """`(received, sent)` of every RDMA port, or `None` without one. The counters
    are in units of four bytes; some drivers leave the sending one at zero."""
    ports = list(root.glob("*/ports/*/counters")) if root.is_dir() else []
    if not ports:
        return None
    return tuple(4 * sum(int((port / name).read_text()) for port in ports)
                 for name in ("port_rcv_data", "port_xmit_data"))


def server_processes(root=Path("/proc")):
    """`{pid: (ticks of the process, ticks of its main thread)}` of every Valkey
    server: its main thread does the RDMA work, so a full one is its limit."""
    found = {}
    for directory in root.glob("[0-9]*"):
        try:
            if (directory / "comm").read_text().strip() != "valkey-server":
                continue
            found[directory.name] = tuple(
                sum(int(value) for value in (path / "stat").read_text().rsplit(")", 1)[1]
                    .split()[11:13])
                for path in (directory, directory / "task" / directory.name))
        except OSError:
            continue
    return found


def snapshot():
    return {"time": time.time(), "cpu": cpu_ticks(Path("/proc/stat").read_text()),
            "devices": device_stats(), "net": interface_bytes(), "fabric": fabric_bytes(),
            "processes": server_processes()}


def difference(before, after):
    """The rates between two snapshots."""
    seconds = after["time"] - before["time"]
    if seconds <= 0:
        raise ValueError("the window is empty")
    busy = {}
    for name, (total, idle) in after["cpu"].items():
        was_total, was_idle = before["cpu"].get(name, (total, idle))
        busy[name] = 1 - (idle - was_idle) / max(1, total - was_total)
    cores = [share for name, share in busy.items() if name != "cpu"]
    devices = [(after["devices"][name], before["devices"][name])
               for name in after["devices"] if name in before["devices"]]
    found = {
        "t0": before["time"], "t1": after["time"], "seconds": seconds,
        "cpu_busy": round(busy.get("cpu", 0.0), 4), "cpus": len(cores),
        "cores_full": sum(share > CORE_FULL for share in cores),
        "disk_read_bytes_s": sum(new[0] - old[0] for new, old in devices) * 512 / seconds,
        "disk_written_bytes_s": sum(new[1] - old[1] for new, old in devices) * 512 / seconds,
        # The busiest device: the share of the window with a request on it.
        "disk_busy": round(max((new[2] - old[2] for new, old in devices), default=0)
                           / (1000 * seconds), 4),
        "net_rx_bytes_s": (after["net"][0] - before["net"][0]) / seconds,
        "net_tx_bytes_s": (after["net"][1] - before["net"][1]) / seconds,
    }
    if after.get("processes"):
        # In CPUs: of each server process, and of its main thread alone.
        ticks = os.sysconf("SC_CLK_TCK") * seconds
        found["server_processes"] = {
            pid: [round((new - old) / ticks, 3)
                  for new, old in zip(counts, before["processes"][pid])]
            for pid, counts in after["processes"].items() if pid in before["processes"]}
    if after["fabric"] is not None and before["fabric"] is not None:
        found["rdma_rx_bytes_s"] = (after["fabric"][0] - before["fabric"][0]) / seconds
        found["rdma_tx_bytes_s"] = (after["fabric"][1] - before["fabric"][1]) / seconds
    return found


def sample(request):
    """The rates from `request["start"]` to `request["end"]`, or from now where
    the start has passed."""
    time.sleep(max(0.0, request["start"] - time.time()))
    before = snapshot()
    time.sleep(max(0.05, request["end"] - time.time()))
    return difference(before, snapshot())


def main(argv):
    print(json.dumps(sample(json.loads(argv[0])), sort_keys=True))


if __name__ == "__main__":
    main(sys.argv[1:])
