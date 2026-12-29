"""Controller removals of a restart_gap.sh run, from controllers.jsonl (the
sysfs watcher) and kernel.log. A removal starts at the kernel's "Removing ctrl"
line and ends when the controller leaves sysfs. Usage:
restart_gap_removals.py <result dir>"""
import json
import re
import sys
from datetime import datetime
from pathlib import Path

directory = Path(sys.argv[1])
rows = [json.loads(line) for line in (directory / "controllers.jsonl").read_text().splitlines()]
started = {}
for line in (directory / "kernel.log").read_text(errors="replace").splitlines():
    found = re.match(r"(\w{3} \d\d [\d:.]+) .*nvme (nvme\d+): Removing ctrl: NQN \"([^\"]+)\"", line)
    if found:
        at = datetime.strptime(f"{datetime.now().year} {found[1]}", "%Y %b %d %H:%M:%S.%f")
        started.setdefault((found[2], found[3]), []).append(at.timestamp())
# Per controller: most namespaces seen, the state when the removal started, and
# when it was gone.
seen = {}
for row in rows:
    key = (row["ctrl"], row["nqn"])
    entry = seen.setdefault(key, {"namespaces": 0, "states": [], "gone": None})
    if row["state"] == "gone":
        entry["gone"] = row["t"]
    else:
        entry["namespaces"] = max(entry["namespaces"], row["namespaces"])
        entry["states"].append((row["t"], row["state"]))
removals = []
for key, entry in seen.items():
    for at in started.get(key, []):
        if entry["gone"] is None or entry["gone"] < at:
            continue
        before = [state for t, state in entry["states"] if t <= at]
        removals.append((at, entry["gone"], key[0], key[1], entry["namespaces"],
                         before[-1] if before else "?"))
removals.sort()
print("start | seconds | gap to previous end | ctrl | namespaces | ms per namespace | state at start | nqn")
previous = None
for at, gone, name, nqn, namespaces, state in removals:
    gap = "" if previous is None else f"{at - previous:.2f}"
    previous = gone
    short = nqn.split("tidehunter:")[-1]
    short = re.sub(r"db-\w+-", "", short)[:44]
    print(f"{datetime.fromtimestamp(at):%H:%M:%S.%f} | {gone - at:.2f} | {gap} | {name} | {namespaces} | "
          f"{1000 * (gone - at) / max(namespaces, 1):.1f} | {state} | {short}")
