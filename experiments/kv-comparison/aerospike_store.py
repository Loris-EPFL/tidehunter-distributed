"""Aerospike Community Edition of the store comparison: settings, server files,
`docker run` arguments, join and read-back.

Settings are data (`SETTINGS`), named as `get-config` prints them, with the
prefix `service.` or `namespace.`. The config file is generated from them and the
running server's answers are compared with them.
"""

import socket
import subprocess
import time
from pathlib import Path

# What the package is built from. Hosts never pull it: `save_image` puts it into
# the package and `ensure_image` loads it there.
IMAGE = ("aerospike/aerospike-server:8.2.0.2@sha256:"
         "efc554e47965cc8a27f89398f2316d736e7c28ca9c8abb009b891e905f84f75c")
# A loaded archive keeps the tag, not the registry digest.
TAG = "kv-aerospike:8.2.0.2"
# The ID Docker gives this image: the image index with the containerd store, the
# linux/amd64 configuration with the classic store. Both are content hashes.
IMAGE_IDS = ("sha256:efc554e47965cc8a27f89398f2316d736e7c28ca9c8abb009b891e905f84f75c",
             "sha256:ffac8f3f1db61b678169c5caf053b06081a015f54611ad96a663932dcae1d490")
# The archive in the package, relative to its root, which holds `source/`.
ARCHIVE = "runtime/images/aerospike-server.tar"
PACKAGE_ARCHIVE = Path(__file__).resolve().parents[3] / ARCHIVE
SERVER_VERSION = "8.2.0.2"
NAMESPACE = "kv"
SERVICE_PORT, FABRIC_PORT, HEARTBEAT_PORT, ADMIN_PORT = 3000, 3001, 3002, 3003


def port(base, host, stride):
    """A port of storage server `host` (1, 2, 3). `stride` is zero except where
    servers share a machine: the server also listens on 127.0.0.1."""
    return base + stride * (host - 1)
CONFIG_PATH = "/config/aerospike.conf"
# Not a setting the server prints: the number of data files of the namespace.
FILES = "namespace.files"
_ENGINE = "namespace.storage-engine."
# The Community Edition refuses these in the file; they are its fixed defaults,
# still compared with what the server reports.
_NOT_IN_FILE = (_ENGINE + "commit-to-device",)

# The maker's figure for data on SSD is 5 service threads per processor (also the
# default); several files take the place of several partitions; 128 KiB is its
# advice for NVMe. `read-page-cache` lets reads use the memory the other stores
# also cache in. ADAPTERS.md cites each.
SETTINGS = {
    "service.service-threads": "80",
    # The default. When true, active page cache counts against the 90% of the
    # container's memory at which the server refuses writes (Community cannot
    # change that figure), and reads through the page cache fill the container.
    "service.cgroup-mem-tracking": "false",
    "namespace.replication-factor": "1",
    "namespace.default-ttl": "0",
    "namespace.nsup-period": "0",
    # Acts only when copies are merged, as after a server comes back: writes
    # acknowledged while it was down survive its return (the default keeps the
    # record with the higher generation). The maximum fleet onwards; the rows
    # measured before kept the default.
    "namespace.conflict-resolution-policy": "last-update-time",
    "namespace.storage-engine": "device",
    FILES: "8",
    # 8 files make 640 GiB, the Community Edition's storage limit per node at
    # one copy.
    _ENGINE + "filesize": str(80 * 1024**3),
    # The maker's default, and the only way files work on a disk with 4096-byte
    # sectors (the cloud's Local SSD): for a file the server assumes a smallest
    # I/O of 512 bytes (drv_ssd.c), and its first direct write fails with EINVAL.
    # Flushed buffers then reach the file through the page cache.
    _ENGINE + "direct-files": "false",
    _ENGINE + "read-page-cache": "true",
    _ENGINE + "flush-size": str(128 * 1024),
    # Blocks waiting for the SSD, per file. At the default of 64 MiB a burst of
    # writes is refused with "queue too deep"; the maker's remedy is more of it.
    _ENGINE + "max-write-cache": str(512 * 1024**2),
    # The defaults that decide what a returned write means.
    _ENGINE + "commit-to-device": "false",
    _ENGINE + "disable-odsync": "false",
    _ENGINE + "flush-max-ms": "1000",
}
# What a correctness run on one small machine replaces (values per server).
TEST_SETTINGS = {"service.service-threads": "10", FILES: "4",
                 _ENGINE + "filesize": str(2 * 1024**3),
                 # Below the plan's, so that a small run meets the refusal.
                 _ENGINE + "max-write-cache": str(256 * 1024**2),
                 # A desktop's loop device cannot take synchronous direct blocks as
                 # fast as the callers write, and the device queue fills.
                 _ENGINE + "disable-odsync": "true", _ENGINE + "direct-files": "false"}


def files(settings):
    return [f"/data/kv-{index}.dat" for index in range(int(settings[FILES]))]


def config_text(settings, address, addresses, host, stride=0):
    """`aerospike.conf` of storage server `host` (1, 2, 3) on `address`."""
    def block(prefix):
        return [f"{key[len(prefix):]} {value}" for key, value in settings.items()
                if key.startswith(prefix) and "." not in key[len(prefix):] and key not in _NOT_IN_FILE]

    def section(name, lines):
        return [name + " {"] + ["    " + line for line in lines] + ["}"]

    service = [f"node-id A{host}", "cluster-name trial", "proto-fd-max 15000"] + block("service.")
    heartbeat = ["mode mesh", f"address {address}", f"port {port(HEARTBEAT_PORT, host, stride)}"]
    heartbeat += [f"mesh-seed-address-port {seed} {port(HEARTBEAT_PORT, peer, stride)}"
                  for peer, seed in enumerate(addresses, 1)]
    heartbeat += ["interval 150", "timeout 10"]
    network = []
    for name, lines in (("service", [f"address {address}", f"port {port(SERVICE_PORT, host, stride)}"]),
                        ("heartbeat", heartbeat),
                        ("fabric", [f"address {address}", f"port {port(FABRIC_PORT, host, stride)}"]),
                        ("admin", [f"address {address}", f"port {port(ADMIN_PORT, host, stride)}"])):
        network += section(name, lines)
    storage = [f"file {path}" for path in files(settings)] + block(_ENGINE)
    namespace = [line for line in block("namespace.")
                 if not line.startswith(("storage-engine ", "files "))]
    namespace += section("storage-engine " + settings["namespace.storage-engine"], storage)
    lines = (section("service", service)
             + section("logging", section("console", ["context any info"]))
             + section("network", network)
             + section("namespace " + NAMESPACE, namespace))
    return "\n".join(lines) + "\n"


def docker(*args, timeout=600):
    return subprocess.run(["docker", *map(str, args)], check=True, capture_output=True, text=True,
                          timeout=timeout).stdout.strip()


def tag_image():
    """`TAG` on the image this host has cached. A host that loaded it from an
    archive has the tag but no registry digest to tag it from."""
    try:
        if docker("image", "inspect", "--format", "{{.Id}}", TAG, timeout=60) in IMAGE_IDS:
            return
    except subprocess.CalledProcessError:
        pass  # no image of that name yet
    docker("tag", IMAGE, TAG)


def save_image(archive):
    """Write the server image into the package. The builder has it cached."""
    archive.parent.mkdir(parents=True, exist_ok=True)
    tag_image()
    docker("save", "--output", archive, TAG)


def ensure_image(archive=PACKAGE_ARCHIVE):
    """The pinned image under `TAG` on this host, loaded from the package; a run
    from a checkout, which has no archive, takes the builder's cached image."""
    if archive.is_file():
        docker("load", "--input", archive)
    else:
        tag_image()
    found = docker("image", "inspect", "--format", "{{.Id}}", TAG, timeout=60)
    if found not in IMAGE_IDS:
        raise RuntimeError(f"{TAG} is {found}, not the pinned server image")
    return found


def container_arguments():
    """What follows the common `docker run` options (host network, CPU and
    memory limits, `/data` and `/config` mounts, open files)."""
    # The image's entrypoint writes its own configuration; start the server itself.
    return ["--user", "0:0", "--pull", "never", "--entrypoint", "/usr/bin/asd", TAG,
            "--foreground", "--config-file", CONFIG_PATH]


def info(address, *names, timeout=10, service_port=None):
    """The info protocol on the service port: {name: answer}."""
    request = "".join(name + "\n" for name in names).encode()
    with socket.create_connection((address, service_port or SERVICE_PORT), timeout=timeout) as connection:
        connection.sendall(bytes((2, 1)) + len(request).to_bytes(6, "big") + request)

        def receive(length):
            data = bytearray()
            while len(data) < length:
                part = connection.recv(length - len(data))
                if not part:
                    raise OSError("the server closed the info connection")
                data += part
            return bytes(data)

        header = receive(8)
        if header[:2] != bytes((2, 1)):
            raise OSError("not an info answer")
        body = receive(int.from_bytes(header[2:], "big")).decode()
    answers = dict(line.split("\t", 1) for line in body.split("\n") if "\t" in line)
    missing = [name for name in names if name not in answers]
    if missing:
        raise OSError(f"no answer to {missing}")
    return answers


def pairs(text):
    """`name=value;...` as `statistics` and `get-config` answer."""
    return dict(pair.split("=", 1) for pair in text.split(";") if "=" in pair)


def running(address, service_port=None):
    """The effective settings of one server, named as in `SETTINGS`."""
    service = "get-config:context=service"
    namespace = f"get-config:context=namespace;namespace={NAMESPACE}"
    answers = info(address, "build", "edition", service, namespace, service_port=service_port)
    observed = {"build": answers["build"], "edition": answers["edition"]}
    observed.update({"service." + key: value for key, value in pairs(answers[service]).items()})
    observed.update({"namespace." + key: value for key, value in pairs(answers[namespace]).items()})
    observed[FILES] = str(sum(key.startswith("namespace.storage-engine.file[") for key in observed))
    return observed


def differences(planned, observed):
    """The settings of one server that differ from the plan; empty means equal."""
    wrong = [f"{key}: planned {wanted!r}, running {observed.get(key)!r}"
             for key, wanted in planned.items() if observed.get(key) != wanted]
    if observed.get("build") != SERVER_VERSION:
        wrong.append(f"build: planned {SERVER_VERSION}, running {observed.get('build')!r}")
    if "Community" not in observed.get("edition", ""):
        wrong.append(f"edition: not the Community Edition: {observed.get('edition')!r}")
    return wrong


def apply(addresses, settings, stride=0):
    """Set dynamic `service.` settings on every running server."""
    for host, address in enumerate(addresses, 1):
        for key, value in settings.items():
            command = f"set-config:context=service;{key.removeprefix('service.')}={value}"
            answer = info(address, command, service_port=port(SERVICE_PORT, host, stride))[command]
            if answer != "ok":
                raise RuntimeError(f"{address}: {command}: {answer}")


def cluster(addresses, timeout=120, stride=0):
    """Wait until the servers, which join by their mesh seeds, form one cluster
    of one copy with no migration left. Returns each server's view."""
    deadline = time.monotonic() + timeout
    namespace = "namespace/" + NAMESPACE
    while True:
        try:
            views = []
            for host, address in enumerate(addresses, 1):
                answers = info(address, "statistics", namespace,
                               service_port=port(SERVICE_PORT, host, stride))
                statistics, stored = pairs(answers["statistics"]), pairs(answers[namespace])
                views.append({
                    "cluster_size": statistics.get("cluster_size"),
                    "cluster_key": statistics.get("cluster_key"),
                    "ns_cluster_size": stored.get("ns_cluster_size"),
                    "replication_factor": stored.get("effective_replication_factor"),
                    "migrations_left": (stored.get("migrate_tx_partitions_remaining"),
                                        stored.get("migrate_rx_partitions_remaining"))})
        except OSError as error:
            views = f"{address}: {error}"
        else:
            size = str(len(addresses))
            if (len({view["cluster_key"] for view in views}) == 1
                    and all(view["cluster_size"] == size and view["ns_cluster_size"] == size
                            and view["replication_factor"] == "1"
                            and view["migrations_left"] == ("0", "0") for view in views)):
                return views
        if time.monotonic() > deadline:
            raise RuntimeError(f"the Aerospike cluster is not ready: {views}")
        time.sleep(1)


def client_options(addresses, request_timeout_ms=10_000, stride=0):
    """Options of the `aerospike` backend of `kv-research`."""
    return {"nodes": [f"{address}:{port(SERVICE_PORT, host, stride)}"
                      for host, address in enumerate(addresses, 1)],
            "namespace": NAMESPACE, "required_replication_factor": 1,
            "request_timeout_ms": request_timeout_ms}
