"""Sample the desktop while a restart_gap.sh kill runs, and take stacks when the
load falls behind. Runs as root on the host (the lab's privileged nsenter).
One JSON line a second to <out>/samples.jsonl: the load generator's last
second, pressure, memory, the SSD, each rehearsal container's CPU throttling
and reclaim, and the threads in uninterruptible wait. When a second is below
the threshold: <out>/stack-N.txt with the user stacks (eu-stack) of the
application and the owners and the kernel stacks of the waiting threads.
Usage: restart_gap_stall.py <rehearsal work dir> <out dir>"""
import glob
import json
import os
import subprocess
import sys
import time

WORK, OUT = sys.argv[1], sys.argv[2]
RATE = 7_000
DUMPS, DUMP_GAP = 8, 8.0


def read(path):
    try:
        with open(path) as found:
            return found.read()
    except OSError:
        return ""


def table(path, keys):
    found = {}
    for line in read(path).splitlines():
        parts = line.replace(":", " ").split()
        if parts and parts[0] in keys:
            found[parts[0]] = int(parts[1])
    return found


def containers():
    listed = subprocess.run(["docker", "ps", "--no-trunc", "--format", "{{.ID}} {{.Names}}"],
                            capture_output=True, text=True).stdout.split()
    return {name: f"/sys/fs/cgroup/system.slice/docker-{ident}.scope"
            for ident, name in zip(listed[::2], listed[1::2]) if name.startswith("reh-rsgap-")}


def processes():
    """The application and the owners: kv-research processes."""
    found = {}
    for entry in os.listdir("/proc"):
        if not entry.isdigit():
            continue
        command = read(f"/proc/{entry}/cmdline").split("\0")
        if command and command[0].endswith("/kv-research"):
            found[int(entry)] = command[1] if len(command) > 1 else ""
    return found


def waiting():
    """Threads in uninterruptible wait, of any process: pid, name, wait channel."""
    found = []
    for task in glob.glob("/proc/[0-9]*/task/[0-9]*"):
        stat = read(f"{task}/stat")
        if ") D " in stat:
            found.append((task, stat[stat.find("(") + 1:stat.rfind(")")], read(f"{task}/wchan")))
    return found


def last_line():
    paths = glob.glob(f"{WORK}/fixture/**/restart/*/timeline.jsonl", recursive=True)
    if not paths:
        return None, None
    path = max(paths, key=os.path.getmtime)
    lines = read(path).split("\n")[-3:-1]
    try:
        return path, json.loads(lines[-1]) if lines else None
    except ValueError:
        return path, None


GDB_DUMP = """
import gdb
wanted = {TIDS}
shown = 0
for thread in gdb.selected_inferior().threads():
    if thread.ptid[1] in wanted and shown < 80:
        thread.switch()
        print("== thread", thread.ptid[1], thread.name)
        gdb.execute("bt 25")
        shown += 1
"""


def app_cpu(pid):
    """(user ticks, system ticks) of a process."""
    stat = read(f"/proc/{pid}/stat")
    fields = stat[stat.rfind(")") + 2:].split()
    return (int(fields[11]), int(fields[12])) if len(fields) > 12 else (0, 0)


def profile(number, pid):
    """Where the running threads of the application are, with symbols: the
    threads that run now, then their stacks by gdb, which reads the container's
    files through /proc."""
    running = []
    for task in glob.glob(f"/proc/{pid}/task/*"):
        if ") R " in read(f"{task}/stat"):
            running.append(int(os.path.basename(task)))
    script = f"{OUT}/gdb-{number}.py"
    with open(script, "w") as out:
        out.write(GDB_DUMP.replace("{TIDS}", repr(set(running))))
    with open(f"{OUT}/profile-{number}.txt", "w") as out:
        out.write(f"{time.time():.2f} running threads {len(running)} user/system ticks {app_cpu(pid)}\n")
        out.write(read(f"/proc/{pid}/maps")[:4000])
        out.flush()
        subprocess.run(["timeout", "90", "gdb", "-batch", "-ex", f"set sysroot /proc/{pid}/root",
                        "-ex", f"attach {pid}", "-x", script, "-ex", "detach"],
                       stdout=out, stderr=subprocess.STDOUT)


def dump(number, row):
    with open(f"{OUT}/stack-{number}.txt", "w") as out:
        out.write(json.dumps(row) + "\n")
        for pid, role in processes().items():
            out.write(f"\n===== process {pid} {role}\n")
            out.flush()
            subprocess.run(["timeout", "20", "eu-stack", "-p", str(pid)], stdout=out,
                           stderr=subprocess.STDOUT)
            out.write(f"----- threads of {pid} not sleeping, with their kernel stacks\n")
            for task in glob.glob(f"/proc/{pid}/task/*"):
                stat = read(f"{task}/stat")
                if ") S " not in stat:
                    out.write(f"{os.path.basename(task)} {read(f'{task}/comm').strip()} "
                              f"{stat[stat.rfind(')') + 2]}\n{read(f'{task}/stack')}")
        out.write("\n===== every thread in uninterruptible wait\n")
        for task, name, wchan in waiting():
            out.write(f"{task} {name} {wchan}\n{read(f'{task}/stack')}")


def main():
    os.makedirs(OUT, exist_ok=True)
    seen = {}
    dumped, last_dump, last_t, started = 0, 0.0, None, {}
    profiled, last_profile, spent = 0, 0.0, {}
    with open(f"{OUT}/samples.jsonl", "a", buffering=1) as out:
        while True:
            now = time.time()
            path, line = last_line()
            row = {"t": round(now, 2), "load": line, "test": path and path.split("/")[-4:-1]}
            for kind in ("cpu", "io", "memory"):
                row[f"psi_{kind}"] = [part.split("avg10=")[1].split()[0]
                                      for part in read(f"/proc/pressure/{kind}").splitlines()]
            row["mem_kb"] = table("/proc/meminfo", {"MemAvailable", "Dirty", "Writeback", "SwapFree"})
            for disk in read("/proc/diskstats").splitlines():
                fields = disk.split()
                if fields[2] in ("nvme0n1", "loop0", "loop1", "loop2", "loop3", "loop4"):
                    # read sectors, written sectors, ms with requests in flight
                    row.setdefault("disk", {})[fields[2]] = [int(fields[5]), int(fields[9]), int(fields[12])]
            for name, group in containers().items():
                found = table(f"{group}/cpu.stat", {"usage_usec", "nr_throttled", "throttled_usec"})
                found.update(table(f"{group}/memory.stat",
                                   {"anon", "file", "file_dirty", "file_writeback",
                                    "workingset_refault_file", "pgscan", "pgsteal"}))
                found["memory"] = int(read(f"{group}/memory.current") or 0)
                row.setdefault("groups", {})[name.removeprefix("reh-rsgap-")] = found
            row["processes"] = {}
            for pid, role in processes().items():
                stat = read(f"/proc/{pid}/stat")
                fields = stat[stat.rfind(")") + 2:].split()
                if len(fields) > 20:
                    row["processes"][pid] = {"role": role, "cpu_ticks": int(fields[11]) + int(fields[12]),
                                             "system_ticks": int(fields[12]),
                                             "threads": int(fields[17]), "major_faults": int(fields[9])}
                if role == "--restart-load":
                    ticks, before = sum(app_cpu(pid)), spent.get(pid)
                    spent.setdefault(pid, (now, ticks))
                    if before and now - before[0] >= 5:
                        cores = (ticks - before[1]) / 100 / (now - before[0])
                        spent[pid] = (now, ticks)
                        if cores > 8 and profiled < 4 and now - last_profile > 30:
                            profile(profiled, pid)
                            profiled, last_profile = profiled + 1, time.time()
            row["d_state"] = [[name, wchan] for _, name, wchan in waiting()][:40]
            out.write(json.dumps(row) + "\n")
            # A new application's first seconds have no load yet.
            if path != seen.get("path"):
                seen["path"], started[path] = path, now
            fresh = line and line["t"] != last_t
            last_t = line["t"] if line else None
            if (fresh and now - started.get(path, now) > 30 and dumped < DUMPS
                    and now - last_dump > DUMP_GAP
                    and (line["writes_ok"] < RATE or line["reads_ok"] < RATE / 2 or line["reads_failed"])):
                dump(dumped, row)
                dumped, last_dump = dumped + 1, time.time()
            time.sleep(1)


if __name__ == "__main__":
    main()
