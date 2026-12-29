"""Time the removal of NVMe/TCP controllers outside the engine: serial against
one thread per controller, with the target still exported or already taken off
the port (as an owner does with the previous epoch's subsystems). Runs as root
in a privileged container with /sys, /dev and /run/udev of the host; creates
its own nvmet port and subsystems and removes only controllers of its own NQNs.
Usage: restart_gap_rmbench.py <backing file> <CxN:method:target>...
  C controllers with N namespaces each, method serial|parallel,
  target live|unlinked."""
import collections
import os
import sys
import threading
import time
import uuid

NVMET = "/sys/kernel/config/nvmet"
PORT = f"{NVMET}/ports/900"
SERVICE = "4791"
PREFIX = "nqn.2026-12.local.restartgap:"
HOST = PREFIX + "host"
HOSTID = str(uuid.UUID("7c9e6679-7425-40de-944b-e07fc1f90ae7"))
BACKING = sys.argv[1]


def put(path, value):
    with open(path, "w") as out:
        out.write(value)


def get(path):
    with open(path) as found:
        return found.read().strip()


def create(count, namespaces):
    os.mkdir(PORT)
    for name, value in (("addr_trtype", "tcp"), ("addr_adrfam", "ipv4"),
                        ("addr_traddr", "127.0.0.1"), ("addr_trsvcid", SERVICE)):
        put(f"{PORT}/{name}", value)
    for index in range(count):
        sub = f"{NVMET}/subsystems/{PREFIX}c{index}"
        os.mkdir(sub)
        put(f"{sub}/attr_allow_any_host", "1")
        for nsid in range(1, namespaces + 1):
            ns = f"{sub}/namespaces/{nsid}"
            os.mkdir(ns)
            put(f"{ns}/device_path", BACKING)
            put(f"{ns}/buffered_io", "1")
            put(f"{ns}/enable", "1")
        os.symlink(sub, f"{PORT}/subsystems/{PREFIX}c{index}")


def destroy(count):
    for index in range(count):
        link = f"{PORT}/subsystems/{PREFIX}c{index}"
        if os.path.islink(link):
            os.unlink(link)
        sub = f"{NVMET}/subsystems/{PREFIX}c{index}"
        if not os.path.isdir(sub):
            continue
        for nsid in os.listdir(f"{sub}/namespaces"):
            put(f"{sub}/namespaces/{nsid}/enable", "0")
            os.rmdir(f"{sub}/namespaces/{nsid}")
        os.rmdir(sub)
    if os.path.isdir(PORT):
        os.rmdir(PORT)


def connect(index):
    options = (f"transport=tcp,traddr=127.0.0.1,trsvcid={SERVICE},nqn={PREFIX}c{index},"
               f"hostnqn={HOST},hostid={HOSTID},nr_io_queues=4,queue_size=128")
    fd = os.open("/dev/nvme-fabrics", os.O_RDWR)
    try:
        os.write(fd, options.encode())
        reply = os.read(fd, 4096).decode()
    finally:
        os.close(fd)
    return "nvme" + dict(part.split("=") for part in reply.strip().split(","))["instance"]


def own_controller(name):
    """The sysfs directory of `name`, only if it is one of ours."""
    path = f"/sys/class/nvme/{name}"
    if not get(f"{path}/subsysnqn").startswith(PREFIX):
        raise RuntimeError(f"{name} is not a controller of this benchmark")
    return path


def visible(name):
    return sum(entry.startswith("nvme") for entry in os.listdir(f"/sys/class/nvme/{name}"))


def settle(names, namespaces):
    deadline = time.monotonic() + 120
    while any(visible(name) < namespaces for name in names) or os.path.lexists("/run/udev/queue"):
        if time.monotonic() > deadline:
            raise RuntimeError("the namespaces did not appear")
        time.sleep(0.05)


def delete(path, ends, stacks, done):
    tid = threading.get_native_id()
    started = time.monotonic()
    sampler = threading.Thread(target=sample, args=(tid, stacks, done), daemon=True)
    sampler.start()
    put(f"{path}/delete_controller", "1")
    ends.append((started, time.monotonic()))
    done.set()
    sampler.join()


def sample(tid, stacks, done):
    """What the deleting thread waits in: its kernel stack every 20 ms."""
    while not done.wait(0.02):
        try:
            frames = get(f"/proc/self/task/{tid}/stack").splitlines()
        except OSError:
            continue
        names = [frame.split()[1].split("+")[0] for frame in frames if len(frame.split()) > 1]
        stacks[" < ".join(names[:7])] += 1


def run(spec):
    shape, method, target = spec.split(":")
    count, namespaces = map(int, shape.split("x"))
    destroy(count)
    names = []
    try:
        create(count, namespaces)
        started = time.monotonic()
        names = [connect(index) for index in range(count)]
        settle(names, namespaces)
        connected = time.monotonic() - started
        if target == "unlinked":
            for index in range(count):
                os.unlink(f"{PORT}/subsystems/{PREFIX}c{index}")
            deadline = time.monotonic() + 30
            while any(get(f"/sys/class/nvme/{name}/state") == "live" for name in names):
                if time.monotonic() > deadline:
                    raise RuntimeError("the controllers stayed live")
                time.sleep(0.05)
            time.sleep(1)
        paths = [own_controller(name) for name in names]
        ends, stacks = [], collections.Counter()
        threads = [threading.Thread(target=delete, args=(path, ends, stacks, threading.Event()))
                   for path in paths]
        started = time.monotonic()
        for thread in threads:
            thread.start()
            if method == "serial":
                thread.join()
        for thread in threads:
            thread.join()
        total = time.monotonic() - started
        names = []
        each = " ".join(f"{end - begin:.2f}" for begin, end in sorted(ends))
        print(f"RESULT {spec} total_s={total:.2f} each_s=[{each}] "
              f"ms_per_namespace={1000 * total / (count * namespaces):.1f} connect_s={connected:.1f}")
        samples = sum(stacks.values())
        for stack, hits in stacks.most_common(5):
            print(f"  STACK {100 * hits / max(samples, 1):.0f}% {stack}")
    finally:
        for name in names:
            try:
                put(f"{own_controller(name)}/delete_controller", "1")
            except OSError as error:
                print(f"cleanup of {name}: {error}")
        destroy(count)
    sys.stdout.flush()


print(os.uname().release, "cpus", os.cpu_count())
for spec in sys.argv[2:]:
    run(spec)
