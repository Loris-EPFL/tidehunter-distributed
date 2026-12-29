"""Watch the NVMe-oF controllers of TideHunter in sysfs, without privileges:
one JSON line when a controller appears, changes its state or namespace count,
or disappears. Usage: restart_gap_watch.py <out.jsonl>; ends when killed."""
import json
import os
import sys
import time

ROOT = "/sys/class/nvme"


def read(path):
    try:
        with open(path) as found:
            return found.read().strip()
    except OSError:
        return None


def controllers():
    found = {}
    try:
        names = os.listdir(ROOT)
    except OSError:
        return found
    for name in names:
        nqn = read(f"{ROOT}/{name}/subsysnqn")
        if not nqn or "tidehunter" not in nqn:
            continue
        try:
            namespaces = sum(entry.startswith("nvme") for entry in os.listdir(f"{ROOT}/{name}"))
        except OSError:
            continue
        found[(name, nqn)] = (read(f"{ROOT}/{name}/state"), namespaces)
    return found


def main():
    seen = {}
    with open(sys.argv[1], "a", buffering=1) as out:
        while True:
            now = time.time()
            current = controllers()
            for key in seen.keys() | current.keys():
                if seen.get(key) != current.get(key):
                    state, namespaces = current.get(key, ("gone", 0))
                    out.write(json.dumps({"t": round(now, 3), "ctrl": key[0], "nqn": key[1],
                                          "state": state, "namespaces": namespaces}) + "\n")
            seen = current
            time.sleep(0.05)


if __name__ == "__main__":
    main()
