#!/usr/bin/env python3
"""Whole-cell KV matrix rehearsal on one laptop kernel.

Six privileged containers stand in for the six-VM fleet: one coordinator and
five owners. They share the host network namespace, because `nvmet` creates its
listen sockets in the initial network namespace. The driver creates one scoped
dummy link in that namespace; each owner exports on 198.18.0.11 to 198.18.0.15
and the coordinator uses 198.18.0.10.

The driver is the real campaign controller. `cloud_controller.Controller` runs
with a local adapter, `ContainerMode`, that executes owner and client processes
inside their containers. The owner process creates its own `nvmet` host, port,
and subsystem objects through `live_target.rs`. The harness never pre-creates
those objects, because `LiveTargetManager` refuses to share a `configfs` object
that another owner wrote.

Evidence goes to the real `Controller.checkpoint_case` and `Controller.export`
paths. The client dictionary is the one the GCP platform makes
(`gcp_api.campaign_client(...).objects(bucket)`), pointed at `rehearse_store`,
so every upload, generation check, and head check is the production code path.

The default selection is one cell for each of the eight workload families at
both durability tiers: 16 whole cells. Each cell runs on all five owners.

Scoped cleanup cannot use the NQN prefix, because the coordinator chooses the
database id at provisioning time. Ownership is proved from the ten fixed port
ids and their bound addresses instead. Only subsystems linked from those ports
and the hosts linked from those subsystems are removed. Owners create host
objects that outlive the subsystems that allow them, so every host NQN a
scoped subsystem links is recorded in the run's work directory, and each
admitted owner launch contributes its own initiator and commissioning host
NQNs, whose linkage exists only for the span of one commissioning publish. A
host-schema launch carries only its partition and storage root, so the durable
per-database identities come from the owner's own catalogue under that root;
`setup` creates those host objects before any export. Cleanup removes a
recorded host only when no subsystem links it anymore, and owner storage only
when every component from the work directory down is a real directory.

The host invocation needs no `sudo`. It starts one privileged driver container
with the source, binary, libraries, `/var/lib/th-reh`, `/dev`, configfs and the
Docker socket mounted. The whole matrix runs as root inside that container, so
the production owner-trust checks, owner identity capture, database removal and
scoped configfs cleanup are unchanged. The owner starts the modules once from
`scratch/KvRehearsal/ROOT-SETUP.md` and confirms it.
"""
import argparse
import copy
from dataclasses import dataclass, field
import fcntl
import hashlib
import ipaddress
import json
import os
from pathlib import Path
import re
import select
import shutil
import signal
import stat
import subprocess
import sys
import threading
import time
import uuid
import zlib

HERE = Path(__file__).resolve().parent
ENGINE = HERE.parents[1]
KV = ENGINE / "experiments" / "kv-comparison"
sys.path.insert(0, str(HERE))
sys.path.insert(0, str(KV))

import lab_storage  # noqa: E402

NVMET = Path("/sys/kernel/config/nvmet")
NQN_PREFIX = "nqn.2026-01.local.tidehunter:db-"
CONTAINER_PREFIX = "reh-"
COORDINATOR = "coordinator"
OWNER_COUNT = 5
# Coordinator container memory. The read charge needs 2624 MiB; a Sui mainnet
# replay client peaks near 4.2 GiB (native VmHWM on the desktop), so a chunk
# that contains a replay cell gives the coordinator twice the base bound.
COORDINATOR_MEMORY_MIB = 4096
REPLAY_COORDINATOR_MEMORY_MIB = 8192


def coordinator_memory_mib(cells):
    """Memory of the coordinator container that hosts the campaign client."""
    if any(cell.get("case_kind") == "mainnet_replay" for cell in cells):
        return REPLAY_COORDINATOR_MEMORY_MIB
    return COORDINATOR_MEMORY_MIB


# Fragment bytes of each owner WAL geometry, as in cloud_controller's geometry map.
REHEARSAL_FRAGMENT_BYTES = {"research": 4 * 1024**2, "native_default": 128 * 1024**2,
                            "paper": 1024 * 1024**2 - 4096}
# RFC 2544 benchmarking space: private, not loopback, so the production live
# route validator admits it. The driver creates these on a scoped dummy link.
COORDINATOR_ADDRESS = "198.18.0.10"
OWNER_ADDRESSES = tuple(f"198.18.0.{11 + index}" for index in range(OWNER_COUNT))
GLOBAL_LOCK = ".kv-rehearsal.lock"
RECORDED_HOSTS = "recorded-hosts.json"
CATALOG = "tcp-owner-host-v1"
CATALOG_BYTES = 8 << 20
CATALOG_FORMAT = 1
OWNER_STOP_SECONDS = 60
OWNER_CONTROL_PORT = 9400
LIVE_SERVICE_BASE = 4420
LIVE_PORT_ID_BASE = 1000
BUCKET = "reh-kv-matrix"
PROJECT = "rehearsal"
FAMILIES = ("point-mixed", "read-concurrent", "write-concurrent", "read-many32",
            "write-batch32", "offered", "zipf-read", "cold-os-large")
TIERS = ("synchronous", "native")
CASE_ID = re.compile(r"[A-Za-z0-9_-]{1,160}")
# The local route keeps the five-owner fleet, but a cell may address one or two
# logical owners inside it. The reviewed fleet path still admits only exact
# reviewed cases; see TH_LOCAL_UNREVIEWED_CELLS.
LOCAL_OWNER_COUNTS = (1, 2, OWNER_COUNT)
TAG = re.compile(r"[a-z0-9][a-z0-9-]{0,11}")


class RehearsalError(RuntimeError):
    """A rehearsal precondition or step failed; the run must stop."""


class RehearsalStopped(Exception):
    """The operator stopped the run; owners must be reaped before cleanup."""


class CatalogueRejected(RehearsalError):
    """An owner host catalogue failed verification; it contributes no hosts."""


# Owner teardown runs on several threads; the recorded host list is one file.
_RECORD_LOCK = threading.Lock()


def run(argv, *, check=True, timeout=600, capture=True, env=None, errors="strict"):
    result = subprocess.run([str(item) for item in argv], text=True, errors=errors,
                            capture_output=capture, timeout=timeout, env=env)
    if check and result.returncode != 0:
        raise RehearsalError("command failed: " + " ".join(map(str, argv)) + "\n"
                             + (result.stderr or "")[-4000:])
    return result


ROOT_ONLY_HOST_TOKENS = ("sudo", "mount", "umount", "modprobe", "rmmod", "systemctl")


def assert_host_command(argv):
    """Refuse a host-side command that would need root.

    Root-only work is done in containers. The host may start containers, run
    git, and run the unprivileged driver; nothing else.
    """
    for part in argv:
        if Path(str(part)).name in ROOT_ONLY_HOST_TOKENS:
            raise RehearsalError("host-side command needs root: " + " ".join(map(str, argv)))
    return [str(part) for part in argv]


def host(argv, *, check=True, timeout=600, env=None):
    return run(assert_host_command(argv), check=check, timeout=timeout, env=env)


def docker(*argv, check=True, timeout=600):
    return host(["docker", *argv], check=check, timeout=timeout)


def sha256_file(path):
    digest = hashlib.sha256()
    with Path(path).open("rb") as stream:
        for block in iter(lambda: stream.read(1 << 20), b""):
            digest.update(block)
    return digest.hexdigest()


def sanitize_tag(tag):
    value = re.sub(r"[^a-z0-9-]", "-", str(tag).lower()).strip("-")
    value = value[:12].strip("-")
    if not value:
        raise RehearsalError("a nonempty lowercase tag is required")
    return value


# ---------------------------------------------------------------------------
# Scope: the only `nvmet` names this run may ever remove.
# ---------------------------------------------------------------------------

@dataclass(frozen=True)
class Scope:
    """The exact container, file, and port surface this run may touch.

    A kernel target's subsystem NQN carries the database id that the
    coordinator chooses at provisioning time, so the NQN cannot carry the run
    tag. Ownership is proved from the port side instead: the ten port ids,
    their bound addresses, and their services are fixed for this rehearsal.
    Only subsystems linked from those ports are ours.
    """
    tag: str
    addresses: tuple
    container_prefix: str
    interface: str
    work: Path
    image_root: Path

    def ports(self):
        values = []
        for index in range(OWNER_COUNT):
            values.append((LIVE_PORT_ID_BASE + 2 * index,
                           self.addresses[index], LIVE_SERVICE_BASE + 2 * index))
            values.append((LIVE_PORT_ID_BASE + 2 * index + 1,
                           "127.0.0.1", LIVE_SERVICE_BASE + 2 * index + 1))
        return tuple(values)

    def port_ids(self):
        return tuple(port for port, _, _ in self.ports())

    def containers(self):
        return tuple(self.container_prefix + name for name in
                     (COORDINATOR, *(f"o{index}" for index in range(OWNER_COUNT))))


def scope_for(tag, work, addresses=OWNER_ADDRESSES):
    tag = sanitize_tag(tag)
    if tuple(addresses) != tuple(OWNER_ADDRESSES):
        raise RehearsalError("owner addresses must be 198.18.0.11..15")
    return Scope(tag=tag, addresses=tuple(addresses),
                 container_prefix=CONTAINER_PREFIX + tag + "-",
                 interface=("reh" + re.sub(r"[^a-z0-9]", "", tag))[:15],
                 work=Path(work), image_root=Path(work) / "images" / ("reh-" + tag))


def _covering_mount(path, mounts=None):
    """The mount whose target longest-prefixes `path`, as (target, source, fstype)."""
    found = lab_storage.covering_mount(path, mounts)
    if found is None:
        return None
    return (found.target, found.source, found.fstype)


def require_owner_storage(path, mounts=None):
    """Refuse owner WAL and store storage on btrfs, naming the path and filesystem.

    The owners export their WAL files through nvmet's buffered file backend.
    On btrfs a buffered write can return a short positive count; nvmet maps
    that to NVME_SC_INTERNAL with DNR, so the coordinator sees EIO and must
    recover. ext4 completes the same write. The rehearsal therefore keeps all
    owner storage and the coordinator store on the ext4 loop filesystem.
    """
    resolved = Path(path).resolve()
    found = _covering_mount(resolved, mounts)
    if found is None:
        raise RehearsalError("no mount covers owner storage " + str(path))
    target, _, fstype = found
    if fstype == "btrfs":
        raise RehearsalError(
            f"owner storage {path} is on {fstype} ({target}); the live rehearsal "
            "needs a filesystem whose buffered writes complete, such as the ext4 "
            "loop at " + OWNER_WORK)
    return found


def _mount_source_device(path):
    """The major:minor of the whole disk whose mount longest-prefixes `path`.

    `cold_device_trace.resolve_device` derives the device from st_dev, which
    is not a block-device number on some filesystems (btrfs) and is a loop
    device on the ext4 rehearsal loop. The snapshot falls back to the mount
    source of the owner storage path.
    """
    text = str(path)
    best = _covering_mount(text)
    if best is None:
        raise ValueError("no mount covers the path: " + text)
    name = Path(best[1]).name
    if re.fullmatch(r".+p\d+", name):
        # A partition (nvme0n1p1) resolves to its whole disk.
        name = re.sub(r"p\d+$", "", name)
    device = (Path("/sys/block") / name / "dev").read_text().strip()
    if not re.fullmatch(r"\d+:\d+", device):
        raise ValueError("mount source is not a block device: " + best[1])
    return device


# ---------------------------------------------------------------------------
# Cell selection.
# ---------------------------------------------------------------------------

def family_of(job):
    profile = job.get("profile", "")
    if profile.startswith("offered-"):
        return "offered"
    if profile in FAMILIES:
        if job.get("cohort") == "cold_os_cache" and profile != "cold-os-large":
            return None
        return profile
    return None


def offered_rate(job):
    value = job.get("offered_ops_per_second")
    return value if type(value) is int else 1 << 30


def family_sort_key(job):
    family = family_of(job)
    value = job.get("value_size")
    size = value if type(value) is int else 1 << 30
    rate = offered_rate(job) if family == "offered" else 0
    return (size, rate, str(job.get("case_id", "")))


def one_tier_clone(job, tier):
    clone = copy.deepcopy(job)
    clone["durability_tier"] = tier
    suffix = "-" + tier
    base = str(clone.get("case_id", clone.get("profile", "cell")))
    if not base.endswith(suffix):
        base += suffix
    clone["case_id"] = base
    return clone


def with_both_tiers(jobs):
    """Return each job plus a clone for the other tier, without duplicates."""
    result, seen = [], set()
    for job in jobs:
        tier = job.get("durability_tier", "native")
        if tier not in TIERS:
            raise RehearsalError("invalid durability tier: " + str(tier))
        for value in (job, one_tier_clone(job, "native" if tier == "synchronous" else "synchronous")):
            key = (family_of(value), value["durability_tier"], value.get("profile"),
                   value.get("value_size"), value.get("offered_ops_per_second"), value["case_id"])
            if key in seen:
                continue
            seen.add(key)
            result.append(value)
    return result


def _choose_cells(jobs):
    chosen = {}
    for job in jobs:
        family = family_of(job)
        if family is None or job.get("backend") not in (
                "tidehunter_nvme_tcp", "tidehunter_nvme_rdma"):
            continue
        key = (family, job["durability_tier"])
        if key not in chosen or family_sort_key(job) < family_sort_key(chosen[key]):
            chosen[key] = job
    return chosen


def select_cells(jobs):
    """One cell per family and durability tier, deterministic and bounded.

    A two-tier matrix is used as it is. A one-tier matrix gets a clone for the
    other tier, so the rehearsal always covers both tiers.
    """
    chosen = _choose_cells(jobs)
    missing = {(family, tier) for family in FAMILIES for tier in TIERS
               if (family, tier) not in chosen}
    if missing:
        chosen = _choose_cells(with_both_tiers(jobs))
        missing = {(family, tier) for family in FAMILIES for tier in TIERS
                   if (family, tier) not in chosen}
    if missing:
        raise RehearsalError("matrix lacks a cell for "
                             + ", ".join(f"{a}/{b}" for a, b in sorted(missing)))
    return [chosen[(family, tier)] for family in FAMILIES for tier in TIERS]


def rehearsal_case_id(job, tag):
    tier = job["durability_tier"]
    base = str(job["case_id"])
    if not base.endswith("-" + tier):
        base += "-" + tier
    value = f"reh-{sanitize_tag(tag)}-{base}"
    value = re.sub(r"[^A-Za-z0-9_-]", "-", value)[:160].strip("-")
    if not CASE_ID.fullmatch(value):
        raise RehearsalError("cannot derive a bounded rehearsal case id")
    return value


def rehearsal_owner_count(job):
    """The logical owners a cell addresses on the local route.

    The reviewed fleet admits only exact reviewed cases (cloud_campaign.
    active_owner_count). A local rehearsal cell that names one or two owners is
    not a reviewed case, so the operator states that with
    TH_LOCAL_UNREVIEWED_CELLS=1; the paid-fleet guard is unchanged.
    """
    count = job.get("owner_count", OWNER_COUNT)
    if count == OWNER_COUNT:
        return count
    if os.environ.get("TH_LOCAL_UNREVIEWED_CELLS") != "1":
        raise RehearsalError(
            "a cell with a non-default owner count needs TH_LOCAL_UNREVIEWED_CELLS=1")
    if count not in LOCAL_OWNER_COUNTS:
        raise RehearsalError("the local rehearsal admits 1, 2 or 5 owners")
    return count


def prepare_cell(job, tag, max_keys):
    """Bind a selected campaign cell to the TCP live route and the local budget."""
    cell = copy.deepcopy(job)
    cell["backend"] = "tidehunter_nvme_tcp"
    cell["nvmeof_route"] = "live"
    cell["nvmeof_target"] = cell.get("nvmeof_target", "kernel")
    cell["target_io"] = cell.get("target_io", "buffered")
    cell["owner_count"] = rehearsal_owner_count(job)
    cell.setdefault("drop_os_caches", False)
    cell.setdefault("coordinator_cache_bytes", 0)
    # 64 MiB owner WAL files bound laptop disk use and exercise file rollover;
    # the engine admits no file below two fragments of the cell's geometry
    # (benchmarks/kv-research/src/backends/tidehunter.rs), so a geometry with
    # larger fragments gets that minimum instead.
    geometry = cell.get("owner_wal_geometry", "research")
    if geometry not in REHEARSAL_FRAGMENT_BYTES:
        raise RehearsalError(f"unknown owner WAL geometry {geometry!r}")
    cell.setdefault("owner_wal_file_bytes",
                    max(64 * 1024**2, 2 * REHEARSAL_FRAGMENT_BYTES[geometry]))
    original = cell.get("keys")
    if type(original) is int and original > max_keys:
        cell["rehearsal_dataset_keys_from"] = original
        cell["keys"] = max_keys
    cell["case_id"] = rehearsal_case_id(job, tag)
    return cell


# ---------------------------------------------------------------------------
# Root setup gate and scoped cleanup.
# ---------------------------------------------------------------------------

def root_setup_problems(configfs=NVMET, dev=Path("/dev/nvme-fabrics"),
                        modules=("nvmet", "nvmet_tcp", "nvme_fabrics", "nvme_tcp")):
    problems = []
    if not Path(configfs).is_dir():
        problems.append(f"{configfs} is absent: run scratch/KvRehearsal/ROOT-SETUP.md")
    else:
        mounts = Path("/proc/self/mountinfo").read_text()
        covering = [line for line in mounts.splitlines()
                    if " - " in line and "configfs" in line.split(" - ", 1)[1].split()[:1]
                    and "/sys/kernel/config" in line.split(" - ")[0]]
        if not covering:
            problems.append(f"{configfs} exists but is not on mounted configfs")
    for name in modules:
        if not (Path("/sys/module") / name).is_dir():
            problems.append(f"kernel module {name} is not loaded")
    if not Path(dev).exists():
        problems.append(f"{dev} is absent: load nvme-fabrics")
    return problems


def require_root_setup(confirmed, **kwargs):
    problems = root_setup_problems(**kwargs)
    if problems:
        raise RehearsalError("; ".join(problems))
    if not confirmed:
        raise RehearsalError(
            "the owner must confirm the root setup before any privileged container starts; "
            "pass --root-setup-ok after running scratch/KvRehearsal/ROOT-SETUP.md")


def directory_entries(path):
    path = Path(path)
    if not path.is_dir():
        return []
    return sorted(entry.name for entry in path.iterdir())


def owned_ports(configfs, scope, *, strict=True):
    """Ports this run may remove: exact id, address, and service.

    In strict mode a mismatching object aborts cleanup. The teardown report is
    not strict: a foreign object is simply not ours and stays out of the list.
    """
    configfs = Path(configfs)
    result = []
    for port_id, address, service in scope.ports():
        port = configfs / "ports" / str(port_id)
        if not port.is_dir():
            continue
        try:
            actual_address = (port / "addr_traddr").read_text().strip()
            actual_service = (port / "addr_trsvcid").read_text().strip()
            links = directory_entries(port / "subsystems")
        except OSError as error:
            raise RehearsalError(f"cannot inspect nvmet port {port_id}: {error}") from error
        if actual_address != address or actual_service != str(service):
            if not strict:
                continue
            raise RehearsalError(
                f"nvmet port {port_id} belongs to another run "
                f"({actual_address}:{actual_service}); refusing to remove it")
        result.append((port_id, links))
    return result


def subsystem_port_links(configfs):
    """Every subsystem link, with the port ids that carry it."""
    configfs = Path(configfs)
    links = {}
    ports = configfs / "ports"
    if not ports.is_dir():
        return links
    for port in sorted(ports.iterdir(), key=lambda path: path.name):
        try:
            port_id = int(port.name)
        except ValueError:
            continue
        group = port / "subsystems"
        if not group.is_dir():
            continue
        for link in directory_entries(group):
            links.setdefault(link, set()).add(port_id)
    return {name: sorted(ports) for name, ports in links.items()}


def foreign_subsystem_links(configfs, scope, candidates):
    """Candidates that a port outside this run also links, by port id."""
    ours = set(scope.port_ids())
    links = subsystem_port_links(configfs)
    return {name: [port for port in links.get(name, []) if port not in ours]
            for name in candidates if any(port not in ours for port in links.get(name, []))}


def owned_subsystems(configfs, scope, *, strict=True):
    """Subsystems linked from this run's ports and from no other port.

    A subsystem linked from any port outside 1000-1009 is refused: removing it
    could tear down another run's target.
    """
    configfs = Path(configfs)
    ours = set(scope.port_ids())
    links = subsystem_port_links(configfs)
    result = [name for name, ports in links.items() if ours & set(ports)]
    foreign = foreign_subsystem_links(configfs, scope, result)
    if foreign:
        if strict:
            raise RehearsalError("subsystem is linked from a foreign port: "
                                 + json.dumps(foreign, sort_keys=True))
        result = [name for name in result if name not in foreign]
    for name in result:
        if not (configfs / "subsystems" / name).is_dir():
            raise RehearsalError("a port names a subsystem that does not exist: " + name)
    return sorted(result)


def owned_hosts(configfs, scope, *, strict=True):
    """Host objects named by this run's subsystems."""
    configfs = Path(configfs)
    result = []
    for name in owned_subsystems(configfs, scope, strict=strict):
        subsystem = configfs / "subsystems" / name
        try:
            links = directory_entries(subsystem / "allowed_hosts")
        except OSError as error:
            raise RehearsalError(f"cannot inspect subsystem hosts: {error}") from error
        for host in links:
            if not (configfs / "hosts" / host).is_dir():
                raise RehearsalError("a subsystem names a host that does not exist: " + host)
            if host not in result:
                result.append(host)
    return sorted(result)


def scoped_linked_hosts(configfs, scope):
    """Host NQNs that a subsystem linked from this run's ports allows."""
    configfs = Path(configfs)
    result = set()
    for _, links in owned_ports(configfs, scope, strict=False):
        for name in links:
            group = configfs / "subsystems" / name / "allowed_hosts"
            result.update(directory_entries(group))
    return sorted(result)


def recorded_hosts_path(scope):
    return Path(scope.work) / RECORDED_HOSTS


def valid_recorded_scope(entry):
    return (isinstance(entry, dict)
            and isinstance(entry.get("root"), str) and bool(entry["root"])
            and type(entry.get("partition")) is int
            and 0 <= entry["partition"] <= 0xffffffff)


def read_record(scope):
    """The hosts and host-launch scopes this run has proven ownership of."""
    path = recorded_hosts_path(scope)
    if not path.is_file():
        return {"hosts": [], "scopes": []}
    try:
        value = json.loads(path.read_text())
    except (OSError, ValueError) as error:
        raise RehearsalError("cannot read the recorded host list: " + str(error)) from error
    if not isinstance(value, dict):
        raise RehearsalError("the recorded host list has an unexpected shape")
    hosts = value.get("hosts", [])
    scopes = value.get("scopes", [])
    if (not isinstance(hosts, list)
            or any(not isinstance(host, str) or not host for host in hosts)):
        raise RehearsalError("the recorded host list has an unexpected shape")
    if not isinstance(scopes, list) or any(not valid_recorded_scope(entry)
                                           for entry in scopes):
        raise RehearsalError("the recorded host scope list has an unexpected shape")
    pairs = sorted({(entry["root"], entry["partition"]) for entry in scopes})
    return {"hosts": sorted(set(hosts)),
            "scopes": [{"root": root, "partition": partition}
                       for root, partition in pairs]}


def read_recorded_hosts(scope):
    """The host NQNs this run has proven ownership of, oldest run first."""
    return read_record(scope)["hosts"]


def read_recorded_scopes(scope):
    """Host-schema storage roots this run recorded before their owners started."""
    return read_record(scope)["scopes"]


def launch_host_nqns(launch):
    """Every host object one owner launch creates under its database scope.

    `live_target.rs` mirrors this rule: the manager strips the trailing `host`
    from the launch's initiator NQN to get its scope, then creates
    `hosts/<scope>host` in `setup` and `hosts/<scope>commission` for the
    commissioning controller. The commissioning link is created and removed
    inside one publish, so only the launch identity proves that host object.
    """
    if not isinstance(launch, dict):
        raise RehearsalError("owner launch is not a mapping")
    target = launch.get("node", {}).get("live_target")
    if target is None:
        return []
    if not isinstance(target, dict):
        raise RehearsalError("owner launch carries an invalid live target")
    host_nqn = target.get("host_nqn")
    if (not isinstance(host_nqn, str) or not host_nqn.startswith(NQN_PREFIX)
            or not host_nqn.endswith("host")):
        raise RehearsalError("owner launch carries an invalid live initiator NQN")
    scope = host_nqn[:-len("host")]
    if not scope.endswith("-"):
        raise RehearsalError("owner launch live initiator has no database scope")
    return [host_nqn, scope + "commission"]


def merge_recorded_identity(scope, *, hosts=(), scopes=()):
    """Persist host NQNs and host-launch scopes; the record outlives links.

    The write is atomic and serialised: owner teardown runs on several threads
    at once. Nothing is added except the run's own ports, its admitted owner
    launches, and the durable catalogues under its own fixture.
    """
    path = recorded_hosts_path(scope)
    with _RECORD_LOCK:
        current = read_record(scope)
        merged_hosts = sorted(set(current["hosts"]) | set(hosts))
        pairs = {(entry["root"], entry["partition"]) for entry in current["scopes"]}
        pairs |= {(entry["root"], entry["partition"]) for entry in scopes}
        merged_scopes = [{"root": root, "partition": partition}
                         for root, partition in sorted(pairs)]
        if (not path.is_file() or merged_hosts != current["hosts"]
                or merged_scopes != current["scopes"]):
            path.parent.mkdir(parents=True, exist_ok=True)
            temporary = path.with_suffix(".json.tmp")
            temporary.write_text(json.dumps(
                {"schema_version": 1, "hosts": merged_hosts, "scopes": merged_scopes},
                indent=2, sort_keys=True) + "\n")
            temporary.replace(path)
    return merged_hosts


def merge_recorded_hosts(scope, hosts):
    return merge_recorded_identity(scope, hosts=hosts)


def record_owned_hosts(configfs, scope):
    """Persist every host NQN this run can prove, before any removal."""
    hosts = set(scoped_linked_hosts(configfs, scope))
    hosts.update(owner_evidence(scope)[0])
    return merge_recorded_identity(scope, hosts=hosts)


def recorded_host_candidates(scope):
    """Persisted host NQNs plus the commissioning twin each one names.

    The persisted name is the proof, so derive the twin before any existence
    filter: the service host is often removed while the commissioning host
    remains.
    """
    recorded = read_recorded_hosts(scope)
    return set(recorded) | {host[:-len("-host")] + "-commission"
                            for host in recorded if host.endswith("-host")}


def reject_symlinks(base, target, what):
    """Refuse any symlink from `base` down to `target`; return the path.

    Ownership evidence is read through this check, never through a resolved
    path: resolving a symlinked work directory or fixture root would make an
    outside tree look trusted, and a symlinked catalogue or launch would feed
    foreign NQNs into the record that cleanup then removes.
    """
    base = Path(base)
    target = Path(target)
    try:
        relative = target.relative_to(base)
    except ValueError:
        raise RehearsalError(f"{what} is outside this run's work directory: "
                             + str(target)) from None
    if not relative.parts or any(part in ("", "..") for part in relative.parts):
        raise RehearsalError(f"{what} has an unsafe path: " + str(target))
    if base.is_symlink():
        raise RehearsalError(f"{what} path crosses a symlink: " + str(base))
    current = base
    for part in relative.parts:
        current = current / part
        if current.is_symlink():
            raise RehearsalError(f"{what} path crosses a symlink: " + str(current))
    return target


def owner_storage_root(scope, root):
    """Validate one host-schema storage root against this run's fixture.

    The capsule carries only launch.yaml and TLS, and the owner creates
    `host.root` after this record is written. A missing tail is therefore
    valid: every existing component from the work directory down must be a
    real directory, and the whole path must stay inside the fixture. Whether
    the root exists is checked only when a catalogue is read.
    """
    work = Path(scope.work)
    fixture = work / "fixture"
    target = Path(root)
    try:
        target.relative_to(fixture)
    except ValueError:
        raise RehearsalError("owner host storage is outside this run's fixture: "
                             + str(root)) from None
    reject_symlinks(work, target, "owner host storage")
    current = work
    for part in target.relative_to(work).parts:
        current = current / part
        if current.exists() and not current.is_dir():
            raise RehearsalError(
                "owner host storage path has a non-directory component: "
                + str(current))
    return target


def read_catalog_file(path):
    """Read one catalogue through O_NOFOLLOW; regular files only, bounded.

    O_NONBLOCK keeps a FIFO from blocking the open before the regular-file
    check can reject it; it has no effect on a regular file.
    """
    path = Path(path)
    if not os.path.lexists(path):
        return None
    try:
        descriptor = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_CLOEXEC
                             | os.O_NONBLOCK)
    except OSError as error:
        raise RehearsalError("cannot open an owner host catalogue: "
                             + str(error)) from error
    try:
        if not stat.S_ISREG(os.fstat(descriptor).st_mode):
            raise RehearsalError("an owner host catalogue is not a regular file")
        chunks = []
        remaining = CATALOG_BYTES + 1
        while remaining > 0:
            chunk = os.read(descriptor, min(remaining, 1 << 20))
            if not chunk:
                break
            chunks.append(chunk)
            remaining -= len(chunk)
    finally:
        os.close(descriptor)
    raw = b"".join(chunks)
    if len(raw) > CATALOG_BYTES:
        raise RehearsalError("an owner host catalogue exceeds its bound")
    return raw


_CATALOG_LOADER = None


def catalog_loader():
    """A SafeLoader that accepts serde_yaml's `!Variant` enum tags.

    The engine writes a struct-valued `HostState` variant as
    `!Dropping {final_generation, phase}` (serde_yaml 0.9); a plain
    SafeLoader refuses the tag and would discard a valid catalogue. The tag is
    kept as data, and every engine state variant stays valid for identity
    derivation. The subclass is local: the global SafeLoader is untouched.
    """
    global _CATALOG_LOADER
    if _CATALOG_LOADER is None:
        import yaml

        class Loader(yaml.SafeLoader):
            pass

        def construct_tagged(loader, suffix, node):
            if isinstance(node, yaml.MappingNode):
                value = loader.construct_mapping(node, deep=True)
            elif isinstance(node, yaml.SequenceNode):
                value = loader.construct_sequence(node, deep=True)
            else:
                value = loader.construct_scalar(node)
            return {"tag": suffix, "value": value}

        Loader.add_multi_constructor("!", construct_tagged)
        _CATALOG_LOADER = Loader
    return _CATALOG_LOADER


def catalog_entries(scope, root, partition):
    """Verified (database hex, partition) pairs of one owner host catalogue.

    Mirrors `storage::read_metadata` and `HostCatalog::load`/`validate`: an
    8-byte big-endian length then CRC-32 (`crc32fast`) header, YAML payload,
    format 1, strictly sorted unique databases, unique slots, no zero
    database, `spec.partition.inventory.database` equal to the entry database,
    and every partition equal to the recorded scope partition. Anything else
    raises `CatalogueRejected`; the catalogue then contributes no hosts.
    """
    import yaml
    try:
        directory = owner_storage_root(scope, root)
        if not directory.is_dir():
            return []
        path = reject_symlinks(Path(scope.work), directory / CATALOG,
                               "owner host catalogue")
        raw = read_catalog_file(path)
    except CatalogueRejected:
        raise
    except RehearsalError as error:
        raise CatalogueRejected(str(error)) from error
    if raw is None:
        return []
    if len(raw) < 8:
        raise CatalogueRejected("an owner host catalogue is truncated")
    length = int.from_bytes(raw[0:4], "big")
    checksum = int.from_bytes(raw[4:8], "big")
    if length in (0, 0xffffffff) or checksum == 0xffffffff:
        raise CatalogueRejected("an owner host catalogue has no metadata frame")
    if length + 8 != len(raw):
        raise CatalogueRejected("an owner host catalogue frame length differs")
    payload = raw[8:]
    if zlib.crc32(payload) != checksum:
        raise CatalogueRejected("an owner host catalogue CRC differs")
    try:
        value = yaml.load(payload, Loader=catalog_loader())
    except yaml.YAMLError as error:
        raise CatalogueRejected("an owner host catalogue is not YAML: "
                                + str(error)) from error
    if not isinstance(value, dict) or value.get("format") != CATALOG_FORMAT:
        raise CatalogueRejected("an owner host catalogue format differs")
    entries = value.get("entries")
    if not isinstance(entries, list):
        raise CatalogueRejected("an owner host catalogue has no entry list")
    result = set()
    previous = None
    slots = set()
    for entry in entries:
        database = entry.get("database") if isinstance(entry, dict) else None
        spec = entry.get("spec") if isinstance(entry, dict) else None
        config = spec.get("partition") if isinstance(spec, dict) else None
        inventory = config.get("inventory") if isinstance(config, dict) else None
        index = config.get("partition") if isinstance(config, dict) else None
        slot = entry.get("slot") if isinstance(entry, dict) else None
        if (not isinstance(database, list) or len(database) != 16
                or any(type(byte) is not int or not 0 <= byte <= 255
                       for byte in database)):
            raise CatalogueRejected("an owner host catalogue entry is invalid")
        identifier = bytes(database)
        if identifier == bytes(16):
            raise CatalogueRejected("an owner host catalogue entry has no database")
        if previous is not None and previous >= identifier:
            raise CatalogueRejected("an owner host catalogue is not strictly sorted")
        previous = identifier
        if (type(slot) is not int or slot < 0 or slot in slots
                or not isinstance(inventory, dict)
                or inventory.get("database") != database):
            raise CatalogueRejected("an owner host catalogue entry identity differs")
        slots.add(slot)
        if type(index) is not int or index != partition:
            raise CatalogueRejected(
                "an owner host catalogue partition differs from the recorded scope")
        result.add((identifier.hex(), index))
    return sorted(result)


def database_host_nqns(database, partition):
    """The service and commissioning host NQNs of one provisioned database."""
    scope = NQN_PREFIX + f"{database}-p{partition:08x}-"
    return [scope + "host", scope + "commission"]


def scope_host_nqns(scope, root, partition):
    """Host NQNs named by one host-schema storage root's catalogue."""
    result = []
    for database, index in catalog_entries(scope, root, partition):
        result.extend(database_host_nqns(database, index))
    return result


def host_launch_scopes(scope, launch):
    """Per-database scopes of a host-schema launch (partition plus storage root).

    The real prepared launch has `partition` and `host.root` and no `node`
    block: the coordinator chooses the database id at provisioning, so the
    durable catalogue under `host.root` supplies it.
    """
    if not isinstance(launch, dict):
        raise RehearsalError("owner launch is not a mapping")
    host = launch.get("host")
    if host is None:
        return []
    if not isinstance(host, dict):
        raise RehearsalError("owner launch carries an invalid host block")
    root = host.get("root")
    partition = launch.get("partition")
    if (not isinstance(root, str) or not root or type(partition) is not int
            or not 0 <= partition <= 0xffffffff):
        raise RehearsalError("owner host launch carries no storage root or partition")
    # The capsule carries only launch.yaml and TLS: the owner creates
    # `host.root` when it opens the host, after this record is written. Check
    # containment and symlinks without requiring the directory to exist.
    owner_storage_root(scope, root)
    return [{"root": root, "partition": partition}]


def record_launch_identity(scope, launch):
    """Record one admitted owner launch's hosts and host-schema scopes."""
    scopes = host_launch_scopes(scope, launch)
    hosts = list(launch_host_nqns(launch))
    for entry in scopes:
        try:
            hosts.extend(scope_host_nqns(scope, entry["root"], entry["partition"]))
        except CatalogueRejected:
            continue
    return merge_recorded_identity(scope, hosts=hosts, scopes=scopes)


def owner_evidence(scope):
    """(host NQNs, catalogue rejections) of this run's fixture and record.

    Launch documents are written before the owner starts and the owner's own
    catalogue is durable before a host is created, so both identify a host
    object even when the owner crashed between setup and export and no link
    was ever recorded. A catalogue that fails verification contributes no
    hosts; the rejection is reported instead. Evidence only: removal records
    it first.
    """
    import yaml
    root = Path(scope.work) / "fixture" / "cells"
    hosts = set()
    rejected = []

    def resolve(entry):
        try:
            hosts.update(scope_host_nqns(scope, entry["root"], entry["partition"]))
        except CatalogueRejected as error:
            rejected.append({"root": entry["root"], "reason": str(error)})

    for path in sorted(root.glob("*/node-*/launch.yaml")):
        reject_symlinks(Path(scope.work), path, "owner launch")
        try:
            descriptor = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_CLOEXEC)
            with os.fdopen(descriptor, "r", encoding="utf-8") as stream:
                launch = yaml.safe_load(stream)
        except (OSError, UnicodeDecodeError, yaml.YAMLError):
            continue
        try:
            hosts.update(launch_host_nqns(launch))
            scopes = host_launch_scopes(scope, launch)
        except RehearsalError:
            continue
        for entry in scopes:
            resolve(entry)
    for entry in read_recorded_scopes(scope):
        resolve(entry)
    unique = {(item["root"], item["reason"]): item for item in rejected}
    return sorted(hosts), [unique[key] for key in sorted(unique)]


def owner_identity_hosts(scope):
    return owner_evidence(scope)[0]


def owner_host_candidates(scope):
    """Host NQNs this run identifies, whether or not a link was recorded."""
    return recorded_host_candidates(scope) | set(owner_identity_hosts(scope))


def owner_host_report(configfs, scope):
    """(existing owner host objects, catalogue rejections) for the teardown."""
    configfs = Path(configfs)
    hosts, rejected = owner_evidence(scope)
    candidates = recorded_host_candidates(scope) | set(hosts)
    existing = sorted(host for host in candidates
                      if (configfs / "hosts" / host).is_dir())
    return existing, rejected


def leftover_owner_hosts(configfs, scope):
    """Owner host objects that still exist in configfs, by identity or record."""
    return owner_host_report(configfs, scope)[0]


def leftover_recorded_hosts(configfs, scope):
    """Recorded host candidates that still exist in configfs."""
    configfs = Path(configfs)
    return sorted(host for host in recorded_host_candidates(scope)
                  if (configfs / "hosts" / host).is_dir())


def removable_recorded_hosts(configfs, scope, subsystems):
    """Recorded hosts and their commissioning twins that no foreign subsystem links."""
    configfs = Path(configfs)
    linked = {}
    for name in directory_entries(configfs / "subsystems"):
        for host in directory_entries(configfs / "subsystems" / name / "allowed_hosts"):
            linked.setdefault(host, set()).add(name)
    ours = set(subsystems)
    candidates = recorded_host_candidates(scope)
    return sorted(host for host in candidates
                  if (configfs / "hosts" / host).is_dir()
                  and not linked.get(host, set()) - ours)


def owned_endpoints(configfs, scope, *, strict=False):
    """Exact (NQN, target address, service) triples published by our ports."""
    owned = set(owned_subsystems(configfs, scope, strict=strict))
    services = {port_id: (address, str(service))
                for port_id, address, service in scope.ports()}
    triples = set()
    for port_id, links in owned_ports(configfs, scope, strict=strict):
        address, service = services[port_id]
        for link in links:
            if link in owned:
                triples.add((link, address, service))
    return triples


def _controller_attribute(descriptor, name):
    attribute = os.open(name, os.O_RDONLY | os.O_NOFOLLOW | os.O_CLOEXEC,
                        dir_fd=descriptor)
    try:
        return os.read(attribute, 4096).decode("utf-8", "replace").strip()
    finally:
        os.close(attribute)


def controller_identity(descriptor):
    """Identity read through one O_DIRECTORY fd, pinned to that directory."""
    stat = os.fstat(descriptor)
    transport = _controller_attribute(descriptor, "transport")
    address = _controller_attribute(descriptor, "address")
    nqn = _controller_attribute(descriptor, "subsysnqn")
    try:
        cntlid = _controller_attribute(descriptor, "cntlid")
    except OSError:
        cntlid = None
    fields = dict(part.split("=", 1) for part in address.split(",") if "=" in part)
    return {"nqn": nqn,
            "address": fields.get("traddr", address),
            "service": fields.get("trsvcid", ""),
            "transport": fields.get("trtype", transport),
            "cntlid": cntlid,
            "device_inode": [stat.st_dev, stat.st_ino]}


def owned_controller_identities(configfs, sysfs_nvme, scope, *, strict=False):
    """Identity of controllers bound to an exact triple this run published."""
    triples = owned_endpoints(configfs, scope, strict=strict)
    result = {}
    for name in directory_entries(sysfs_nvme):
        path = Path(sysfs_nvme) / name
        try:
            # /sys/class/nvme/nvmeN is a class symlink. Follow only this
            # final link; every attribute below is opened with O_NOFOLLOW.
            descriptor = os.open(path, os.O_RDONLY | os.O_DIRECTORY | os.O_CLOEXEC)
        except OSError:
            continue
        try:
            identity = controller_identity(descriptor)
        except OSError:
            continue
        finally:
            os.close(descriptor)
        if (identity["transport"] == "tcp"
                and (identity["nqn"], identity["address"], identity["service"]) in triples):
            result[name] = identity
    return result


def owned_controllers(configfs, sysfs_nvme, scope, *, strict=False):
    """Controllers bound to one exact (NQN, address, service) triple we published."""
    return sorted(owned_controller_identities(configfs, sysfs_nvme, scope,
                                              strict=strict))


def delete_pinned_controller(sysfs_nvme, name, expected):
    """Delete only the controller directory that was read, through the same fd.

    The ordinal name is not an identity. The directory fd pins the object; the
    attributes are re-read through it immediately before the delete write.
    Any difference leaves the controller in place.
    """
    path = Path(sysfs_nvme) / name
    try:
        # Follow the class symlink once; the open fd then pins the object and
        # every attribute open below refuses a nested symlink.
        descriptor = os.open(path, os.O_RDONLY | os.O_DIRECTORY | os.O_CLOEXEC)
    except OSError as error:
        raise RehearsalError(f"cannot open controller {name}: {error}") from error
    try:
        if controller_identity(descriptor) != expected:
            raise RehearsalError(f"controller {name} identity changed before deletion")
        if controller_identity(descriptor) != expected:
            raise RehearsalError(f"controller {name} identity changed before delete write")
        target = os.open("delete_controller", os.O_WRONLY | os.O_NOFOLLOW | os.O_CLOEXEC,
                         dir_fd=descriptor)
        try:
            os.write(target, b"1")
        finally:
            os.close(target)
    finally:
        os.close(descriptor)


@dataclass
class CleanupPlan:
    subsystems: list = field(default_factory=list)
    hosts: list = field(default_factory=list)
    recorded_hosts: list = field(default_factory=list)
    ports: list = field(default_factory=list)
    controllers: list = field(default_factory=list)
    controller_identities: dict = field(default_factory=dict)
    storage: list = field(default_factory=list)
    fixture: Path = None
    sysfs_nvme: Path = None
    steps: list = field(default_factory=list)

    def empty(self):
        return not (self.subsystems or self.hosts or self.ports or self.controllers
                    or self.storage)


def cleanup_plan(configfs, sysfs_nvme, scope):
    """Build the exact removal steps; every nvmet path is inside the scope.

    Host removal needs recorded evidence: a scoped subsystem link still visible
    now is persisted before the first step, and only recorded candidates that
    no subsystem outside this plan links are planned. A host object that was
    never recorded is left alone.
    """
    configfs = Path(configfs)
    plan = CleanupPlan()
    plan.subsystems = owned_subsystems(configfs, scope)
    record_owned_hosts(configfs, scope)
    plan.recorded_hosts = removable_recorded_hosts(configfs, scope, plan.subsystems)
    plan.hosts = list(plan.recorded_hosts)
    plan.ports = owned_ports(configfs, scope)
    plan.sysfs_nvme = Path(sysfs_nvme)
    plan.fixture = Path(scope.work) / "fixture"
    # A rejected catalogue contributes no hosts, so its storage root is the
    # only remaining evidence of the database it names. Keep it rather than
    # delete the reason the teardown is not empty.
    plan.storage = ([] if owner_evidence(scope)[1]
                    else owner_storage_paths(scope))
    plan.controller_identities = owned_controller_identities(
        configfs, sysfs_nvme, scope, strict=True)
    plan.controllers = sorted(plan.controller_identities)
    for name in plan.controllers:
        plan.steps.append(("delete_controller", Path(sysfs_nvme) / name))
    for port_id, links in plan.ports:
        port = configfs / "ports" / str(port_id)
        for link in links:
            plan.steps.append(("unlink", port / "subsystems" / link))
        plan.steps.append(("rmdir", port))
    for name in plan.subsystems:
        subsystem = configfs / "subsystems" / name
        if not subsystem.is_dir():
            raise RehearsalError("refusing to remove an unknown subsystem")
        for host in directory_entries(subsystem / "allowed_hosts"):
            plan.steps.append(("unlink", subsystem / "allowed_hosts" / host))
        for namespace in directory_entries(subsystem / "namespaces"):
            handle = subsystem / "namespaces" / namespace
            plan.steps.append(("write", handle / "enable", "0"))
            plan.steps.append(("rmdir", handle))
        plan.steps.append(("rmdir", subsystem))
    for name in plan.hosts:
        plan.steps.append(("rmdir", configfs / "hosts" / name))
    for path in plan.storage:
        plan.steps.append(("storage", Path(path)))
    return plan


def remove_configfs_dir(path):
    """Remove one empty configfs object.

    Attributes are not directory entries in configfs, so `rmdir` is the whole
    operation. Named separately because a fixture filesystem needs another
    removal primitive to model that rule.
    """
    Path(path).rmdir()


def remove_owner_storage(fixture, path):
    """Remove one owner storage tree this run created inside its fixture.

    Every component from the run's work directory down to the storage
    directory is lstat-checked: a symlink at the work directory, the fixture
    root, or any descendant would otherwise let `--clean-previous` delete a
    tree outside this run.
    """
    fixture = Path(fixture)
    target = Path(path)
    if not os.path.lexists(target):
        return
    try:
        relative = target.relative_to(fixture)
    except ValueError:
        raise RehearsalError("owner storage is outside this run's fixture: "
                             + str(target)) from None
    if not relative.parts or any(part in ("", "..") for part in relative.parts):
        raise RehearsalError("owner storage has an unsafe path: " + str(target))
    reject_symlinks(fixture.parent, target, "owner storage")
    if not target.is_dir():
        raise RehearsalError("owner storage is not a directory: " + str(target))
    shutil.rmtree(target)


def apply_cleanup(plan):
    errors = []
    for kind, path, *payload in plan.steps:
        try:
            if kind == "write":
                Path(path).write_text(payload[0])
            elif kind == "unlink":
                Path(path).unlink()
            elif kind == "rmdir":
                remove_configfs_dir(path)
            elif kind == "storage":
                try:
                    remove_owner_storage(plan.fixture, path)
                except RehearsalError as error:
                    errors.append(f"{kind} {path}: {error}")
            elif kind == "delete_controller":
                delete_pinned_controller(plan.sysfs_nvme, path.name,
                                         plan.controller_identities[path.name])
            else:
                raise RehearsalError("unknown cleanup step")
        except FileNotFoundError:
            continue
        except OSError as error:
            errors.append(f"{kind} {path}: {error}")
    return errors


def configfs_report(configfs, sysfs_nvme, scope, *, strict=False):
    ours = set(scope.port_ids())
    links = subsystem_port_links(configfs)
    candidates = [name for name, ports in links.items() if ours & set(ports)]
    foreign = foreign_subsystem_links(configfs, scope, candidates)
    owner_hosts, catalogue_rejected = owner_host_report(configfs, scope)
    return {
        "subsystems": owned_subsystems(configfs, scope, strict=strict),
        "ports": [f"{port_id}" for port_id, _ in owned_ports(configfs, scope, strict=strict)],
        "hosts": owned_hosts(configfs, scope, strict=strict),
        "owner_hosts": owner_hosts,
        "catalogue_rejected": catalogue_rejected,
        "controllers": owned_controllers(configfs, sysfs_nvme, scope, strict=strict),
        "foreign_links": foreign,
    }


def owner_storage_paths(scope):
    root = scope.work / "fixture" / "cells"
    if not root.is_dir():
        return []
    return sorted(str(path) for path in root.glob("*/node-*/storage") if path.is_dir())


def container_filter(scope):
    return "^" + re.escape(scope.container_prefix) + r"(coordinator|o[0-4])$"


def assemble_teardown(scope, configfs_parts, owner_storage, interfaces=(),
                      live_owners=()):
    report = dict(configfs_parts)
    report.setdefault("catalogue_rejected", [])
    report.update({
        "interfaces": sorted(interfaces),
        "containers": sorted(name for name in docker(
            "ps", "-a", "--format", "{{.Names}}",
            "--filter", "name=" + container_filter(scope)).stdout.splitlines() if name),
        "images": directory_entries(scope.image_root),
        "cells": directory_entries(scope.work / "cells"),
        "owner_storage": list(owner_storage),
        "live_owners": list(live_owners),
    })
    report["empty"] = not any(report[key] for key in
                              ("subsystems", "ports", "hosts", "owner_hosts",
                               "catalogue_rejected", "controllers", "foreign_links",
                               "interfaces", "containers", "images", "cells",
                               "owner_storage", "live_owners"))
    return report


def teardown_report(configfs, sysfs_nvme, scope, *, interfaces=(), live_owners=()):
    return assemble_teardown(scope, configfs_report(configfs, sysfs_nvme, scope),
                             owner_storage_paths(scope), interfaces, live_owners)


def assert_teardown_empty(report):
    if not report.get("empty"):
        dirty = {key: value for key, value in report.items()
                 if key != "empty" and value}
        raise RehearsalError("teardown is not empty: " + json.dumps(dirty, sort_keys=True))


# ---------------------------------------------------------------------------
# Container fleet.
# ---------------------------------------------------------------------------

def interface_present(name):
    return run(["ip", "link", "show", name], check=False, timeout=10).returncode == 0


def host_ipv4_addresses():
    output = run(["ip", "-o", "-4", "addr", "show"], timeout=10).stdout
    result = set()
    for line in output.splitlines():
        parts = line.split()
        if "inet" in parts:
            result.add(parts[parts.index("inet") + 1].split("/", 1)[0])
    return result


ALLOWED_ROUTE_TYPES = ("local", "broadcast", "unreachable")


def route_blocks_fleet(routes, addresses):
    """True when a non-default route prefix covers one of the addresses.

    `ip -j -4 route show table all` is the input. Gateway presence is not the
    test: a device route such as `198.18.0.0/16 dev tun0` also owns the range.
    """
    targets = [ipaddress.ip_address(address) for address in addresses]
    for route in routes:
        if not isinstance(route, dict):
            raise RehearsalError("invalid route entry")
        destination = route.get("dst", "")
        if destination == "default":
            continue
        if route.get("type") in ALLOWED_ROUTE_TYPES:
            continue
        try:
            network = ipaddress.ip_network(destination, strict=False)
        except ValueError as error:
            raise RehearsalError("unreadable route destination: "
                                 + repr(destination)) from error
        if any(target in network for target in targets):
            return True
    return False


def require_no_proxy_route(addresses):
    result = run(["ip", "-4", "-j", "route", "show", "table", "all"],
                 check=False, timeout=10)
    if result.returncode != 0:
        raise RehearsalError("cannot inspect the host route table: "
                             + (result.stderr or "")[-1000:])
    try:
        routes = json.loads(result.stdout or "[]")
    except ValueError as error:
        raise RehearsalError("host route table is not JSON") from error
    if not isinstance(routes, list):
        raise RehearsalError("host route table has an unexpected shape")
    if route_blocks_fleet(routes, addresses):
        raise RehearsalError("a non-default route covers the rehearsal address range")


def may_clear(report, cleanup_errors):
    return bool(report.get("empty")) and not cleanup_errors


def fixture_decision(report, cleanup_errors, keep):
    if keep:
        return "retain"
    return "clear" if may_clear(report, cleanup_errors) else "retain"


def dirty_action(report, clean_previous):
    if report.get("empty"):
        return "proceed"
    return "clean" if clean_previous else "refuse"


def settle_previous(scope, clean_previous, *, interfaces=(), report=None,
                    plan=None, cleanup=None):
    """Inspect a previous run before touching it; cleanup is opt-in."""
    report = report or (lambda: teardown_report(
        NVMET, Path("/sys/class/nvme"), scope, interfaces=interfaces))
    plan = plan or (lambda: cleanup_plan(NVMET, Path("/sys/class/nvme"), scope))
    cleanup = cleanup or apply_cleanup
    current = report()
    action = dirty_action(current, clean_previous)
    if action == "refuse":
        return current, [], "refuse"
    errors = []
    if action == "clean":
        try:
            errors = cleanup(plan())
        except Exception as error:
            errors = [type(error).__name__ + ": " + str(error)]
        current = report()
    return current, errors, fixture_decision(current, errors, False)


def create_dummy_interface(scope):
    """Create the scoped dummy link and its six /32 addresses."""
    if interface_present(scope.interface):
        raise RehearsalError("interface already exists: " + scope.interface)
    present = host_ipv4_addresses()
    conflict = [address for address in (COORDINATOR_ADDRESS, *scope.addresses)
                if address in present]
    if conflict:
        raise RehearsalError("rehearsal addresses already exist on the host: "
                             + ", ".join(conflict))
    require_no_proxy_route((COORDINATOR_ADDRESS, *scope.addresses))
    created = False
    try:
        run(["ip", "link", "add", scope.interface, "type", "dummy"], timeout=15)
        created = True
        for address in (COORDINATOR_ADDRESS, *scope.addresses):
            run(["ip", "addr", "add", address + "/32", "dev", scope.interface], timeout=15)
        run(["ip", "link", "set", scope.interface, "up"], timeout=15)
    except Exception:
        if created:
            run(["ip", "link", "del", scope.interface], check=False, timeout=15)
        raise
    return scope.interface


def remove_dummy_interface(name):
    if interface_present(name):
        run(["ip", "link", "del", name], check=False, timeout=15)
    return name if interface_present(name) else None


def acquire_global_lock(root):
    path = Path(root) / GLOBAL_LOCK
    path.parent.mkdir(parents=True, exist_ok=True)
    handle = path.open("a+")
    try:
        fcntl.flock(handle.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
    except BlockingIOError:
        handle.close()
        raise RehearsalError("another KV rehearsal holds " + str(path)) from None
    return handle


def release_global_lock(handle):
    if handle is None:
        return
    try:
        fcntl.flock(handle.fileno(), fcntl.LOCK_UN)
    finally:
        handle.close()


def install_stop_signals():
    """Turn SIGINT/SIGTERM into one stop request that finalisation can honour.

    The first signal aborts the running step so no new cell starts. Later
    signals are ignored while the bounded owner stop and the cleanup report
    run, so evidence cannot be interrupted into an early "empty" claim.
    Returns (ignore, restore): call `ignore` when finalisation starts and
    `restore` when it ends.
    """
    if threading.current_thread() is not threading.main_thread():
        return (lambda: None), (lambda: None)
    state = {"stopped": False}

    def handler(signum, frame):
        del frame
        if state["stopped"]:
            return
        state["stopped"] = True
        raise RehearsalStopped("rehearsal stopped by "
                               + signal.Signals(signum).name)

    def quiet(_signum, _frame):
        return None

    previous = {}
    for name in ("SIGINT", "SIGTERM"):
        number = getattr(signal, name)
        previous[number] = signal.getsignal(number)
        signal.signal(number, handler)

    def ignore():
        for number in previous:
            signal.signal(number, quiet)

    def restore():
        for number, value in previous.items():
            signal.signal(number, value)

    return ignore, restore


class ContainerFleet:
    def __init__(self, scope, image, fixture, mounts, env,
                 coordinator_memory_mib=COORDINATOR_MEMORY_MIB):
        self.scope = scope
        self.image = image
        self.fixture = Path(fixture)
        self.mounts = [(Path(source), str(target), mode) for source, target, mode in mounts]
        self.env = dict(env)
        self.coordinator_memory_mib = coordinator_memory_mib
        self.started = []

    def name(self, role):
        return self.scope.container_prefix + role

    def start(self):
        self.fixture.mkdir(parents=True, exist_ok=True)
        for role in (COORDINATOR, *(f"o{index}" for index in range(OWNER_COUNT))):
            name = self.name(role)
            if docker("inspect", name, check=False).returncode == 0:
                docker("rm", "-f", name, check=False, timeout=60)
            # The coordinator container hosts the campaign client and the
            # campaign-B read charge: 4 lanes x 5 owners x 8 grants x 16 MiB +
            # 64 MiB pending window = 2624 MiB, or the replay client's ~4.2 GiB.
            memory = (f"{self.coordinator_memory_mib}m"
                      if role == COORDINATOR else "900m")
            # This host is shared: keep the reserved CPUs free and cap the
            # lab's disk writes when the operator names them. The coordinator
            # quota can be lifted to measure the engine instead of the cgroup
            # (TH_REHEARSAL_COORDINATOR_CPUS: a number, or "none").
            quota = ["--cpus", "2"]
            if role == COORDINATOR:
                stated = os.environ.get("TH_REHEARSAL_COORDINATOR_CPUS")
                if stated == "none":
                    quota = []
                elif stated:
                    quota = ["--cpus", stated]
            limits = []
            if os.environ.get("TH_REHEARSAL_CPUSET"):
                limits += ["--cpuset-cpus", os.environ["TH_REHEARSAL_CPUSET"]]
            if os.environ.get("TH_REHEARSAL_WRITE_BPS"):
                limits += ["--device-write-bps",
                           "/dev/nvme0n1:" + os.environ["TH_REHEARSAL_WRITE_BPS"]]
            if os.environ.get("TH_REHEARSAL_CGROUP_PARENT"):
                limits += ["--cgroup-parent",
                           os.environ["TH_REHEARSAL_CGROUP_PARENT"]]
            argv = ["run", "-d", "--name", self.name(role),
                    "--privileged", "--network", "host", "--pid", "host",
                    "--cgroupns", "host", "--memory", memory,
                    "--memory-swap", memory, *quota, *limits,
                    "--tmpfs", "/run/lock:rw,mode=1777,size=16m",
                    "--ulimit", "nofile=1048576:1048576",
                    "-v", str(self.fixture) + ":" + str(self.fixture),
                    "-v", "/sys/kernel/config:/sys/kernel/config",
                    "-v", "/sys:/sys", "-v", "/dev:/dev"]
            for source, target, mode in self.mounts:
                argv += ["-v", f"{source}:{target}:{mode}"]
            for key, value in self.env.items():
                argv += ["-e", f"{key}={value}"]
            argv += [self.image, "sleep", "infinity"]
            docker(*argv)
            self.started.append(self.name(role))

    def container(self, index):
        return self.name(COORDINATOR if index == -1 else f"o{index}")

    def exec_argv(self, index, argv, pidfile=None, environment=None):
        command = ["docker", "exec", "-i", "--workdir", str(self.fixture)]
        for key, value in (environment or {}).items():
            command += ["-e", f"{key}={value}"]
        command.append(self.container(index))
        if pidfile is None:
            command += [str(item) for item in argv]
        else:
            command += ["sh", "-c", 'echo $$ > "$1"; shift; exec "$@"', "reh",
                        str(pidfile), *(str(item) for item in argv)]
        return command

    def pid(self, index):
        return int(docker("inspect", "-f", "{{.State.Pid}}", self.container(index)).stdout.strip())

    def running(self):
        for name in self.started:
            if docker("inspect", "-f", "{{.State.Running}}", name,
                      check=False).stdout.strip() != "true":
                return False
        return True

    def stop(self):
        for name in reversed(self.started):
            docker("rm", "-f", name, check=False, timeout=60)
        self.started = []


class ManagedProcess:
    def __init__(self, argv, pidfile, log):
        self.pidfile = Path(pidfile)
        self.log_path = Path(log)
        self.log = self.log_path.open("ab")
        self.process = subprocess.Popen(assert_host_command(argv),
                                        stdin=subprocess.DEVNULL,
                                        stdout=self.log, stderr=subprocess.STDOUT)
        self.pid = None
        deadline = time.monotonic() + 30
        while time.monotonic() < deadline:
            try:
                value = int(self.pidfile.read_text().strip())
            except (OSError, ValueError):
                value = None
            if value and value > 0:
                self.pid = value
                break
            if self.process.poll() is not None and self.pid is None:
                self.pid = None
                break
            time.sleep(0.05)

    def poll(self):
        return self.process.poll()

    def alive(self):
        return self.process.poll() is None

    def wait(self, timeout):
        try:
            return self.process.wait(timeout=timeout)
        except subprocess.TimeoutExpired:
            return None

    def close(self):
        self.log.close()


def pidfd_exited(descriptor):
    """True when a pidfd reports that its process has exited."""
    poller = select.poll()
    poller.register(descriptor, select.POLLIN)
    return bool(poller.poll(0))


def owner_running(entry):
    """True when the owner's own process is alive, or its identity is unknown.

    The `docker exec` client is not the owner: it can exit (or be killed)
    while the owner keeps publishing. Only the pidfd for the host PID read
    from `owner.pid` proves the owner's life. An unresolved launch is reported
    as running, so finalisation fails closed instead of claiming an empty
    teardown.
    """
    descriptor = entry.get("pidfd")
    if descriptor is None:
        return bool(entry.get("unresolved")) or entry.get("owner_pid") is None
    return not pidfd_exited(descriptor)


class ContainerMode:
    """Local controller adapter that executes every process in its container."""

    def __init__(self, fleet, config, fixture, controller=None, record=None,
                 record_launch=None):
        import campaign
        import cloud_controller
        self.cloud = cloud_controller
        self.fleet = fleet
        self.config = config
        self.fixture = Path(fixture)
        self.controller = controller
        self.record = record
        self.record_launch = record_launch
        self.units = {}
        self.logs = {}
        self.owners = {}
        self.owner_processes = []
        self.qualification = None
        self.original_unit_status = cloud_controller.unit_status
        self.original_command = cloud_controller.command
        self.original_admit = campaign.admit_config
        cloud_controller.unit_status = self.unit_status
        cloud_controller.command = self.command
        campaign.admit_config = self.admit_config
        self.layout_fleet = {
            "schema_version": 1, "run_id": config["prefix"],
            "data_root": str(self.fixture), "qualification_only": True,
            "replication_factor": 1,
            "coordinator": {"instance_id": "rehearsal-client", "address": COORDINATOR_ADDRESS},
            "nodes": [{"index": index, "instance_id": f"rehearsal-{index}",
                       "address": address, "rdma_address": address}
                      for index, address in enumerate(OWNER_ADDRESSES)],
            "client_cpus": config["fleet"]["client_cpus"],
            "client_memory_mib": config["fleet"]["client_memory_mib"],
            "server_cpus": config["fleet"]["server_cpus"],
            "server_memory_mib": config["fleet"]["server_memory_mib"],
        }

    def close(self):
        for entry in self.units.values():
            if entry["process"].alive():
                self.kill(entry["process"])
            entry["process"].close()
        for entry in self.owner_processes:
            process = entry["process"]
            if owner_running(entry):
                pid = entry.get("owner_pid") or process.pid
                self.kill_in_container(entry["index"], pid)
                if not self.wait_owner(entry, 5):
                    self.kill_in_container(entry["index"], pid, "KILL")
                    self.wait_owner(entry, 5)
            process.close()
        self.close_pidfds()
        self.units.clear()
        self.owners.clear()
        self.owner_processes = []
        self.cloud.unit_status = self.original_unit_status
        self.cloud.command = self.original_command
        import campaign
        campaign.admit_config = self.original_admit

    def wait_owner(self, entry, timeout):
        """Wait for the owner identity, not the docker exec client."""
        descriptor = entry.get("pidfd")
        if descriptor is None:
            return not owner_running(entry) or entry["process"].wait(timeout) is not None
        poller = select.poll()
        poller.register(descriptor, select.POLLIN)
        return bool(poller.poll(max(1, int(float(timeout) * 1000))))

    def close_pidfds(self):
        for entry in self.owner_processes:
            descriptor = entry.get("pidfd")
            if descriptor is None:
                continue
            entry["pidfd"] = None
            try:
                os.close(descriptor)
            except OSError:
                continue

    def validate_config(self, config):
        if config is not self.config:
            raise RehearsalError("the rehearsal controller must use its exact config")
        return config

    def guard(self):
        if not self.fleet.running():
            raise RehearsalError("a rehearsal container is not running")
        return {"scope": "six containers on one laptop kernel", "fixture": str(self.fixture)}

    def identity(self, index):
        return {"logical_guest": index,
                "boot_id": Path("/proc/sys/kernel/random/boot_id").read_text().strip(),
                "instanceId": (self.config["fleet"]["coordinator"]["instance_id"]
                               if index == -1 else self.config["fleet"]["nodes"][index]["instance_id"]),
                "scope": "container on one laptop kernel"}

    def planning_job(self, case):
        return next((job for job in self.config.get("jobs", [])
                     if job.get("case_id") == case), None)

    def monitor_spec(self, results):
        return {"schema_version": 1, "run_id": self.config["prefix"],
                "state_dir": str(self.fixture / "monitor-state"),
                "results_root": str(results),
                "deadline_utc": self.config["deadline_utc"],
                "hosts": [], "ports": {}, "allow_loopback_hosts": True}

    def request(self, index, request, *, case, timeout, export):
        del export
        action = request["action"]
        if action == "tide_start":
            return self.start_owner(index, request, case, timeout)
        if action == "tide_stop":
            return self.stop_owner(index, request, case)
        if action == "snapshot":
            return self.snapshot_host(index, request)
        if action in ("monitor_start", "monitor_stop"):
            return {"complete": True, "inactive": True,
                    "reason": "the rehearsal does not start the monitoring stack"}
        raise RehearsalError("unsupported rehearsal guest action: " + action)

    def stop_owners(self, timeout):
        """Signal every owner of this run to stop, then wait for its exit.

        The stop file is an owner's reviewed shutdown request; touching every
        one first lets all five stop in parallel. Liveness comes from the
        owner's own pidfd, so a dead `docker exec` client cannot pass for a
        dead owner. The wait is one deadline, not one per owner. Owners still
        alive at the deadline, and launches whose identity is unresolved, are
        returned so finalisation refuses to claim an empty teardown.
        """
        live_entries = [entry for entry in self.owner_processes
                        if owner_running(entry)]
        for entry in live_entries:
            stop_file = entry["launch"].get("stop_file")
            if not isinstance(stop_file, str) or not stop_file:
                continue
            try:
                Path(stop_file).touch(exist_ok=True)
            except OSError:
                continue
        deadline = time.monotonic() + max(0.0, float(timeout))
        waiting = {}
        for entry in live_entries:
            descriptor = entry.get("pidfd")
            if descriptor is not None:
                waiting[descriptor] = entry
        if waiting:
            poller = select.poll()
            for descriptor in waiting:
                poller.register(descriptor, select.POLLIN)
            while waiting:
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    break
                events = poller.poll(max(1, int(remaining * 1000)))
                if not events:
                    continue
                for descriptor, _event in events:
                    poller.unregister(descriptor)
                    waiting.pop(descriptor, None)
        live = []
        for entry in self.owner_processes:
            if not owner_running(entry):
                continue
            item = {"case": entry["case"], "index": entry["index"],
                    "pid": entry.get("owner_pid")}
            if entry.get("unresolved"):
                item["unresolved"] = entry["unresolved"]
            live.append(item)
        return sorted(live, key=lambda item: item["index"])

    def environment(self):
        libs = self.config["fdb_library_dir"]
        return {"LD_LIBRARY_PATH": libs + ":/opt/amazon/efa/lib",
                "FDB_CLIENT_LIB_DIR": libs, "FDB_CLIENT_LIB_PATH": libs}

    def exec_capture(self, argv, timeout, *, check=False):
        command = ["docker", "exec", "-i"]
        for key, value in self.environment().items():
            command += ["-e", f"{key}={value}"]
        command += [self.fleet.container(-1), *(str(item) for item in argv)]
        return host(command, check=check, timeout=timeout)

    def command(self, argv, *, timeout=60, env=None):
        argv = [str(item) for item in argv]
        if len(argv) > 1 and argv[1] == "--prepare-external-case":
            result = self.exec_capture(argv, timeout)
            if result.returncode:
                raise RehearsalError("container preparation failed: "
                                     + (result.stderr or "")[-4000:])
            return result.stdout
        return self.original_command(argv, timeout=timeout, env=env)

    def admit_config(self, binary, config_path, run_dir, environment=None, *, timeout=30):
        del environment
        result = self.exec_capture([str(binary), "--config", str(config_path),
                                    "--validate-config"], timeout)
        if len(result.stdout) + len(result.stderr) > 96 * 1024 * 1024:
            raise RehearsalError("configuration admission output exceeds its bound")
        (Path(run_dir) / "admission.log").write_text(result.stdout + result.stderr)
        if result.returncode:
            raise RuntimeError(f"configuration preflight failed ({result.returncode}); "
                               "see admission.log")
        envelope = json.loads(result.stdout)
        normalized = envelope.get("admitted_config")
        if not isinstance(normalized, dict):
            raise RehearsalError("preflight omitted JSON admitted_config")
        path = Path(run_dir) / "normalized-config.json"
        temporary = path.with_suffix(".json.tmp")
        temporary.write_text(json.dumps(normalized, sort_keys=True, separators=(",", ":")) + "\n")
        temporary.replace(path)
        return normalized

    def start_owner(self, index, request, case, timeout):
        import nvme_campaign_owner
        import yaml
        job = self.planning_job(case) or self.cloud.case_owner_job(self.config, case)
        if index not in range(OWNER_COUNT) or case != request["case_id"]:
            raise RehearsalError("invalid rehearsal owner identity")
        expected_key = f"{self.config['prefix']}/deploy/cells/{case}/storage-{index}.tar.gz"
        if request["key"] != expected_key:
            raise RehearsalError("capsule object identity differs")
        guest = self.fixture / "cells" / case / f"node-{index}"
        guest.parent.mkdir(parents=True, exist_ok=True)
        archive = guest.parent / f"capsule-{index}.tar.gz"
        self.cloud.download_object(self.controller.clients, self.config, expected_key, archive)
        if self.cloud.digest(archive) != request["sha256"]:
            raise RehearsalError("capsule checksum differs")
        self.cloud.safe_extract_capsule(archive, guest, request["files"])
        archive.unlink()
        launch_path = guest / "launch.yaml"
        launch = yaml.safe_load(launch_path.read_text())
        self.cloud.bind_owner_wal_prewrite(job, launch)
        launch_path.write_text(yaml.safe_dump(launch, sort_keys=False))
        self.cloud.validate_launch(self.config, launch, case, index, planning_job=job)
        if self.record_launch is not None:
            # The owner creates these host objects in setup and links the
            # commissioning one only for the span of one publish. Record them
            # from the admitted launch identity before that span begins.
            self.record_launch(launch)
        live = launch.get("node", {}).get("live_target")
        if live is not None:
            Path(live["state_dir"]).mkdir(mode=0o700)
        elif "host" not in launch:
            raise RehearsalError("the owner launch carries no live target pool")
        environment = self.environment()
        if request.get("owner_history_diagnostics"):
            environment["TIDEHUNTER_HISTORY_DIAGNOSTICS"] = "1"
        if request.get("owner_trace"):
            environment["TIDEHUNTER_OWNER_EVENTS"] = "1"
        argv = self.fleet.exec_argv(
            index, [self.config["binary"], "--experimental-storage-node", launch_path],
            pidfile=guest / "owner.pid", environment=environment)
        process = ManagedProcess(argv, guest / "owner.pid", guest / "owner.log")
        entry = {"process": process, "launch": launch, "path": launch_path,
                 "guest": guest, "case": case, "index": index,
                 "owner_pid": process.pid, "pidfd": None,
                 "unresolved": None}
        if process.pid is None:
            # The launch cannot be observed: keep it in the stop ledger and
            # fail closed, because an unreaped owner may still be publishing.
            entry["unresolved"] = "owner did not publish its identity"
            self.owner_processes.append(entry)
            if process.alive():
                process.process.kill()
            process.close()
            raise RehearsalError("owner process did not publish its identity")
        try:
            entry["pidfd"] = os.pidfd_open(process.pid)
        except ProcessLookupError:
            entry["pidfd"] = None
        except OSError as error:
            entry["unresolved"] = type(error).__name__ + ": " + str(error)
        self.owners[(case, index)] = entry
        # Kept after stop_owner pops the case entry: finalisation must reach
        # every process this run started, even one whose stop was interrupted.
        self.owner_processes.append(entry)
        seconds = max(1, min(request["timeout"], int(self.controller.remaining())))
        deadline = time.monotonic() + min(90, seconds)
        while time.monotonic() < deadline:
            if process.poll() is not None:
                raise RehearsalError("owner exited before readiness; see " + str(guest / "owner.log"))
            marker = Path(launch["ready_file"])
            if marker.is_file():
                address = marker.read_text().strip()
                if address != launch["listen"]:
                    raise RehearsalError("owner readiness differs from the typed launch")
                status = self.owner_status(process, ready=True)
                result = {"ready": address,
                          "launch_sha256": self.cloud.digest(launch_path),
                          "unit": status,
                          "durability_receipt": self.cloud.owner_durability_receipt(launch)}
                if self.cloud.cloud_campaign.owner_launch_live(launch):
                    result["live_owner_identity"] = nvme_campaign_owner.capture_live_owner_identity(
                        guest, launch_path, status)
                if self.record is not None:
                    self.record()
                return result
            time.sleep(0.1)
        raise RehearsalError("owner readiness expired")

    def stop_owner(self, index, request, case):
        import nvme_campaign_owner
        import yaml
        entry = self.owners.pop((case, index), None)
        if entry is None:
            return {"complete": True, "already_stopped": True}
        process, launch, launch_path, guest = (entry["process"], entry["launch"],
                                               entry["path"], entry["guest"])
        if self.record is not None:
            # The owner removes its nvmet objects on stop; record the host NQNs
            # its scoped subsystems allow while they still exist.
            self.record()
        self.cloud.validate_launch(self.config, launch, case, index,
                                   planning_job=self.planning_job(case))
        Path(launch["stop_file"]).touch(exist_ok=True)
        returned = process.wait(60)
        decision = self.stop_decision(returned)
        graceful = decision == "graceful"
        if decision == "kill":
            self.kill_in_container(index, process.pid)
            process.wait(10)
        status = self.owner_status(process, ready=False, graceful=graceful)
        process.close()
        result = {"after": status, "stop_command_completed": True,
                  "logs": (guest / "owner.log").read_text(errors="replace")}
        if self.cloud.cloud_campaign.owner_launch_live(launch):
            result["live_target_shutdown"] = nvme_campaign_owner.admit_live_shutdown(
                guest, launch_path, launch, index, status)
        root = self.cloud.cloud_campaign.owner_launch_config(launch)["root"]
        database = self.cloud.guarded(root, launch_path.parent)
        result["database_removed"] = None
        if database.exists():
            shutil.rmtree(database)
            result["database_removed"] = str(database)
        return result

    @staticmethod
    def stop_decision(returned):
        if returned is None:
            return "kill"
        return "graceful" if returned == 0 else "exited"

    def kill_in_container(self, index, pid, signal_name="TERM"):
        if pid is None:
            return
        result = run(self.fleet.exec_argv(index, ["kill", "-s", signal_name, str(pid)]),
                     check=False, timeout=15)
        return result.returncode

    def owner_status(self, process, *, ready, graceful=True):
        pid = process.pid
        if ready and process.alive():
            return {"LoadState": "loaded", "MainPID": str(pid), "ActiveState": "active",
                    "SubState": "running", "Result": "success", "ExecMainStatus": "0"}
        if graceful:
            return {"LoadState": "loaded", "MainPID": "0", "ActiveState": "inactive",
                    "SubState": "exited", "Result": "success", "ExecMainStatus": "0"}
        return {"LoadState": "loaded", "MainPID": "0", "ActiveState": "failed",
                "SubState": "failed", "Result": "exit-code",
                "ExecMainStatus": str(process.poll() if process.poll() is not None else -1)}

    def start_client(self, name, executable, budget, seconds):
        del budget
        entry = self.units.get(name)
        if entry is not None and not entry.get("stopped"):
            raise RehearsalError("client unit already exists")
        output = Path(executable[-1]).parent
        argv = self.fleet.exec_argv(-1, executable, pidfile=output / "client.pid",
                                    environment=self.environment())
        process = ManagedProcess(argv, output / "client.pid", output / "container-client.log")
        if process.pid is None:
            raise RehearsalError("client process did not publish its identity")
        self.units[name] = {"process": process, "deadline": time.monotonic() + seconds}
        self.logs[name] = process.log_path

    def unit_status(self, name):
        entry = self.units.get(name)
        if entry is None:
            return self.original_unit_status(name)
        process = entry["process"]
        if process.alive():
            return {"LoadState": "loaded", "MainPID": str(process.pid), "ActiveState": "active",
                    "SubState": "running", "Result": "success", "ExecMainStatus": "0",
                    "ControlGroup": ""}
        code = process.poll()
        return {"LoadState": "loaded", "MainPID": "0", "ActiveState": "inactive",
                "SubState": "exited", "Result": "success" if code == 0 else "exit-code",
                "ExecMainStatus": str(code), "ControlGroup": ""}

    def stop_client(self, name):
        entry = self.units.get(name)
        if entry is None:
            if name in self.logs:
                return
            raise RehearsalError("client unit is not owned")
        if entry.get("stopped"):
            return
        process = entry["process"]
        if process.alive():
            self.kill_in_container(-1, process.pid)
            if process.wait(5) is None:
                self.kill_in_container(-1, process.pid, "KILL")
                process.wait(5)
            if process.alive():
                self.kill(process)
                process.wait(5)
        entry["stopped"] = True
        process.close()

    def client_logs(self, name):
        path = self.logs.get(name)
        if path is None or not Path(path).is_file():
            return ""
        return Path(path).read_text(errors="replace")

    def snapshot_client(self, name, *, completed=False):
        entry = self.units.get(name)
        if entry is None:
            raise RehearsalError("client unit is not owned")
        process = entry["process"]
        pid = process.pid
        result = {"unit": self.unit_status(name), "process_io": None, "cgroup": None}
        if pid and not completed and process.alive():
            try:
                result["process_io"] = (Path("/proc") / str(pid) / "io").read_text()
            except OSError:
                pass
            group = self.cgroup_of(pid)
            if group:
                directory = Path("/sys/fs/cgroup") / group.lstrip("/")
                if directory.is_dir():
                    result["cgroup"] = {field: (directory / field).read_text()
                                        for field in ("cpu.stat", "memory.current", "memory.events",
                                                      "io.stat", "cpu.max", "memory.max")
                                        if (directory / field).is_file()}
        return result

    def snapshot_host(self, index, request):
        import resource_accounting
        boot = Path("/proc/sys/kernel/random/boot_id").read_text().strip()
        role = "client" if index == -1 else f"storage-{index}"
        group = self.cgroup_of(self.fleet.pid(index)) or ("/rehearsal-missing-" + self.fleet.scope.tag)
        result = {"observed_utc": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
                  "monotonic_ns": time.monotonic_ns(),
                  "nvme": {"host_identity": {"boot_id": boot},
                           "scope": "local rehearsal kernel; no physical disk claim"},
                  "drop_os_caches": False, "application_caches_evicted": False,
                  "diskstats": Path("/proc/diskstats").read_text(),
                  "vmstat": Path("/proc/vmstat").read_text(),
                  "host_cpu_stat": Path("/proc/stat").read_text(),
                  "host_cpu_hz": os.sysconf("SC_CLK_TCK")}
        if request.get("drop"):
            job = request["resource_job"]
            case = request.get("resource_owner_case") or job["case_id"]
            roots = []
            if index == -1:
                roots.append(Path(self.fixture) / "results" / "cases" / case / "database")
            else:
                roots.append(Path(self.fixture) / "cells" / case / f"node-{index}" / "storage")
            paths = [path for root in roots if root.exists() for path in root.rglob("*")
                     if path.is_file() and not path.is_symlink()]
            if paths:
                import local_dry_run
                result["scoped_file_eviction"] = local_dry_run.scoped_file_eviction(
                    self.fixture, paths)
        # The guest-side snapshot proves a GCP Local SSD model before it records
        # device counters. This kernel has no such device, and the work tree can
        # sit on a file system whose st_dev is not a block-device number: resolve
        # the owner's backing device and, when that is impossible, the device
        # mounting the owner storage path. The snapshot keeps its "no physical
        # disk claim" scope and names the source it used.
        resource_job = request.get("resource_job")
        if (isinstance(resource_job, dict) and resource_job.get("device_counters")
                and 0 <= index < resource_job.get("owner_count", OWNER_COUNT)):
            import cloud_campaign
            import cold_device_trace
            if resource_job.get("backend") in cloud_campaign.TRANSPORTS:
                try:
                    owner_case = request.get("resource_owner_case") or resource_job["case_id"]
                    owner_root = (Path(self.fixture) / "cells" / owner_case
                                  / f"node-{index}" / "storage")
                    try:
                        mapping = cold_device_trace.resolve_device(owner_root)
                        device_source = "owner_storage_device"
                    except (OSError, ValueError):
                        device_source = "mount_source_device"
                        mapping = {"device": _mount_source_device(owner_root)}
                    major, minor = map(int, mapping["device"].split(":"))
                    matches = [tuple(int(row[column]) for column in (3, 5, 7, 9))
                               for row in (line.split()
                                           for line in result["diskstats"].splitlines())
                               if len(row) >= 10 and row[0] == str(major)
                               and row[1] == str(minor)]
                    if len(matches) != 1 or any(value < 0 for value in matches[0]):
                        raise ValueError("physical device counters unavailable")
                    result["media_device"] = dict(
                        zip(("owner_index", "major", "minor", "read_ops", "read_sectors",
                             "write_ops", "write_sectors", "device_source"),
                            (index, major, minor, *matches[0], device_source)))
                except (OSError, ValueError, KeyError) as exc:
                    result["media_device_error"] = f"{type(exc).__name__}: {exc}"
        if group:
            result["resource_accounting"] = resource_accounting.capture(
                index, boot, [{"role": role, "cgroup": group}])
        return result

    @staticmethod
    def cgroup_of(pid):
        try:
            text = (Path("/proc") / str(pid) / "cgroup").read_text()
        except OSError:
            return None
        for line in text.splitlines():
            if line.startswith("0::"):
                return line[3:].strip() or None
        return None

    @staticmethod
    def kill(process):
        try:
            process.process.send_signal(signal.SIGTERM)
            if process.wait(5) is None:
                process.process.kill()
        except (ProcessLookupError, OSError):
            pass

    def admit_live_qualification(self, job):
        proof = self.qualification
        if not isinstance(proof, dict) or proof.get("complete") is not True:
            raise RehearsalError("the five-owner live qualification did not complete")
        if proof.get("binary_sha256") != self.config["binary_sha256"]:
            raise RehearsalError("the live qualification used another executable")
        return proof


# ---------------------------------------------------------------------------
# Job loading and the controller cell loop.
# ---------------------------------------------------------------------------

def catalogue_spec(args):
    if args.spec is not None:
        spec = json.loads(Path(args.spec).read_text())
    else:
        spec = {"schema_version": 1, "seed": 1775, "repeats": 1,
                "value_sizes": [64, 256, 1024, 8192, 65536],
                "backends": ["tidehunter_nvme_tcp"], "keys": 4096, "max_cases": 2000,
                "offered_rates": [1000, 10000, 50000], "offered_seconds": 10,
                "case_deadline_seconds": 300, "hard_deadline_seconds": 14400,
                "export_reserve_seconds": 300,
                "mode": "standard-with-live-nvmeof",
                "native_durability_cohort": False,
                "durability_tier": "synchronous"}
    if not isinstance(spec, dict):
        raise RehearsalError("the matrix spec must be a JSON object")
    return spec


def catalogue_jobs(spec):
    import cloud_campaign
    campaign_spec = dict(spec)
    campaign_spec.pop("suite", None)
    if campaign_spec.get("mode") == "focused":
        import manual_campaign
        return manual_campaign._reviewed_jobs(campaign_spec)
    # The rehearsal asks for the live route explicitly; the campaign spec that
    # reaches this driver keeps its own mode.
    return cloud_campaign.make_matrix(campaign_spec)


def generation_spec(spec):
    """The cloud spec used to build jobs; its backends and mode stay untouched."""
    result = dict(spec)
    for key in ("suite", "tiers", "cohorts"):
        result.pop(key, None)
    return result


def normalise_spec(spec):
    """Bind the catalogue to the TCP live route the rehearsal can run."""
    if spec.get("mode") == "focused":
        raise RehearsalError("a focused selection cannot be rewritten to the rehearsal route")
    result = dict(spec)
    result.pop("tiers", None)
    result.pop("cohorts", None)
    result["mode"] = "standard-with-live-nvmeof"
    if result.get("perf_variant"):
        # The reviewed perf spec names the RDMA route; the local rehearsal has
        # only TCP targets. The explicit flag admits TCP and keeps the reviewed
        # cell table, which the cloud path refuses.
        result["backends"] = ["tidehunter_nvme_tcp"]
        result["rehearsal"] = True
        result["native_durability_cohort"] = False
        result.setdefault("case_deadline_seconds", 300)
        result.setdefault("hard_deadline_seconds", 14400)
        result.setdefault("export_reserve_seconds", 300)
        return result
    result["backends"] = ["tidehunter_nvme_tcp"]
    result["native_durability_cohort"] = False
    result.setdefault("case_deadline_seconds", 300)
    result.setdefault("hard_deadline_seconds", 14400)
    result.setdefault("export_reserve_seconds", 300)
    return result


def load_cells(args, tag):
    raw = catalogue_spec(args)
    if raw.get("mode") == "native-twin":
        # The twin has no owners: its client runs in process on one host. This
        # driver owns a five-owner live fleet and a live pair qualification, so
        # it cannot run that topology. The local perf-lab driver can.
        raise RehearsalError(
            "the native twin runs in one process on one host; this driver owns a "
            "five-owner live fleet. Rehearse it with local_dry_run.py and an order "
            "from risk_order.py --spec")
    if args.jobs is not None:
        payload = json.loads(Path(args.jobs).read_text())
        jobs = payload.get("jobs") if isinstance(payload, dict) else payload
        if not isinstance(jobs, list) or not jobs:
            raise RehearsalError("the jobs file must hold a nonempty job list")
    else:
        jobs = catalogue_jobs(generation_spec(raw))
    spec = normalise_spec(raw)
    if raw.get("perf_variant"):
        # Perf cells carry no workload-family tier, so an explicit set names
        # them by the reviewed cell id instead of the family selection.
        if args.cells is None:
            raise RehearsalError("a perf spec requires an explicit --cells set")
        wanted = {name.strip() for name in args.cells.split(",") if name.strip()}
        by_id = {job.get("perf_cell"): job for job in jobs}
        unknown = wanted - set(by_id)
        if unknown:
            raise RehearsalError("selected perf cells are unknown: "
                                 + ", ".join(sorted(str(name) for name in unknown)))
        return spec, apply_contract_arm(
            [prepare_cell(by_id[name], tag, args.max_keys) for name in sorted(wanted)],
            args)
    # An explicit job list bypasses the family selection: campaign-B profiles
    # are not among the legacy families and select_cells would refuse them. The
    # given jobs still pass through prepare_cell like any selected cell.
    selected = jobs if args.jobs is not None else select_cells(jobs)
    cells = [prepare_cell(job, tag, args.max_keys) for job in selected]
    if args.cells is not None:
        wanted = {name.strip() for name in args.cells.split(",") if name.strip()}
        known = {cell["case_id"] for cell in cells}
        if not wanted <= known:
            raise RehearsalError("selected cells are unknown: "
                                 + ", ".join(sorted(wanted - known)))
        cells = [cell for cell in cells if cell["case_id"] in wanted]
    return spec, apply_contract_arm(cells, args)


def apply_contract_arm(cells, args):
    """Apply an explicit visibility/recovery arm to the chosen cells only.

    The default native arm writes nothing, so the 16-cell structure, ids and
    digests are unchanged. A non-default arm gets a suffix so its case id can
    never collide with the native cell's evidence.
    """
    visibility = args.visibility
    recovery = args.recovery
    if visibility not in ('native', 'global_prefix'):
        raise RehearsalError("invalid visibility: " + str(visibility))
    if recovery not in ('native', 'committed_witness'):
        raise RehearsalError("invalid recovery: " + str(recovery))
    if visibility == 'native' and recovery == 'native':
        return cells
    suffix = ("-vis-" + visibility if visibility != 'native' else "") + (
        "-rec-" + recovery if recovery != 'native' else "")
    for cell in cells:
        if visibility != 'native':
            cell["visibility"] = visibility
        if recovery != 'native':
            cell["recovery"] = recovery
        if not cell["case_id"].endswith(suffix):
            cell["case_id"] = (cell["case_id"] + suffix)[:160].strip("-")
        if not CASE_ID.fullmatch(cell["case_id"]):
            raise RehearsalError("cannot derive a bounded contract-arm case id")
    return cells


def qualification_cell(job):
    """The tiny synthetic read probe of the live route.

    The probe is independent of the cell that occupies the first position: a
    replay or sealed cell must not bind the probe owners to its layout, and a
    count-bound probe states no wall-clock window.
    """
    small = copy.deepcopy(job)
    small["case_id"] = job["case_id"] + "-qualify"
    small["keys"] = 16
    small["warmup_operations"] = 16
    small["measurement_operations"] = 32
    small["coordinator_cache_bytes"] = 0
    small["drop_os_caches"] = False
    # A read-only mix preloads every key before the measurement, so the
    # qualification never asks the strict oracle about an absent key.
    small["mix"] = {"read": 100, "put": 0, "delete": 0, "missing_read": 0,
                    "get_many": 0, "put_batch": 0}
    # The probe preloads its own keys and then only reads. A write policy keyed
    # to the original cell's mix (new, which admits no read operation) must not
    # survive the replaced mix, or preflight refuses the probe.
    small["put_key_policy"] = "overwrite"
    small.pop("sealed_dataset", None)
    small.pop("case_kind", None)
    small.pop("measurement_sizing", None)
    small.pop("repetitions", None)
    small.pop("minimum_measurement_seconds", None)
    small.pop("checkpoint_pipeline_depth", None)
    small.pop("replay_node_db_id", None)
    small["measurement_seconds"] = None
    small["warmup_seconds"] = None
    small["offered_ops_per_second"] = None
    return small


def run_qualification(controller, mode, job, transport="tcp"):
    """Start all five owners and run a tiny real client through the live route."""
    import analyze
    import campaign
    import cloud_campaign
    import cloud_controller
    small = qualification_cell(job)
    directory = Path(controller.root) / "cases" / small["case_id"]
    directory.mkdir(parents=True, exist_ok=False)
    controller.config["jobs"] = [*controller.config["jobs"], small]
    options = None
    stopping = False
    try:
        options = controller.prepare_tide(small, directory)
        revision = controller.config["source_revision"]
        seconds = 180
        config = cloud_campaign.make_run_config(small, directory, options, revision, seconds)
        cloud_controller.apply_case_namespace(config, small, controller.config["prefix"])
        config["limits"]["deadline_seconds"] = seconds
        (directory / "config.json").write_text(json.dumps(config, indent=2, sort_keys=True))
        admitted = campaign.admit_config(Path(controller.config["binary"]),
                                         directory / "config.json", directory,
                                         cloud_controller.environment(controller.config),
                                         timeout=120)
        analyze.verify_normalization(config, admitted)
        executable = [controller.config["binary"], "--config", directory / "config.json",
                      "--output", directory / "result"]
        mode.start_client("qualification-client", executable,
                          {"cpus": 2, "memory_mib": 1024}, seconds)
        ready = directory / "measurement.ready"
        deadline = time.monotonic() + 120
        while not ready.exists():
            if time.monotonic() > deadline:
                raise RehearsalError("qualification client never reached its gate")
            if mode.unit_status("qualification-client").get("SubState") == "exited":
                raise RehearsalError("qualification client exited before its gate")
            time.sleep(0.1)
        (directory / "measurement.release").touch(exist_ok=False)
        complete = directory / "measurement.complete"
        deadline = time.monotonic() + seconds
        while not complete.exists():
            if time.monotonic() > deadline:
                raise RehearsalError("qualification client never completed")
            if mode.unit_status("qualification-client").get("SubState") == "exited":
                break
            time.sleep(0.1)
        # The client stops at the completion gate until the controller releases
        # it. `run_case` releases it after its end snapshots; the qualification
        # has no snapshots, so it releases immediately.
        (directory / "measurement.observed").touch(exist_ok=False)
        mode.units["qualification-client"]["process"].wait(30)
        status = mode.unit_status("qualification-client")
        mode.stop_client("qualification-client")
        summary = json.loads((directory / "result" / "summary.json").read_text())
        if (summary.get("status") != "completed" or status.get("ExecMainStatus") != "0"
                or status.get("SubState") != "exited"):
            raise RehearsalError("qualification client did not complete: "
                                 + json.dumps({"status": summary.get("status"),
                                               "exit": status.get("ExecMainStatus")}))
        prep = cloud_controller.live_nvme_preparation(controller.config, small["case_id"], transport)
        identity = options["external_remote_config"]["live_nvme"]
        expected = {"addresses": prep["addresses"], "transport": transport,
                    "service": prep["service"], "host_nqn": identity["host_nqn"],
                    "host_id": identity["host_id"], "identity_scope": "database",
                    "owners": {str(index): {"address": address,
                                            "service": prep["service"] + 2 * index,
                                            **identity["owner_identities"][str(index)]}
                               for index, address in enumerate(prep["addresses"])}}
        evidence = json.loads((directory / "result" /
                               "measurement-read-evidence.json").read_text())
        qualification = cloud_campaign.qualify_live_nvme_route(
            evidence, small, expected, summary["backend"])
        if qualification.get("qualified") is not True:
            raise RehearsalError("the live route did not qualify: "
                                 + "; ".join(qualification.get("reasons", [])))
        receipt = {"job": small, "status": "completed",
                   "qualification": qualification,
                   "artifacts_sha256": {"summary.json": sha256_file(directory / "result" / "summary.json")}}
        (directory / "receipt.json").write_text(json.dumps(receipt, indent=2, sort_keys=True))
        controller.checkpoint_case(small, receipt)
        return {"complete": True, "binary_sha256": controller.config["binary_sha256"],
                "cell": small["case_id"], "route_qualified": True,
                "summary_sha256": receipt["artifacts_sha256"]["summary.json"],
                "scope": "five-owner kernel nvmet-tcp live qualification"}
    except RehearsalStopped:
        stopping = True
        raise
    finally:
        if not stopping and (options is not None or controller.active_tide):
            try:
                controller.stop_tide()
            except Exception as error:
                # Do not mask the failure that brought us here; the run's own
                # teardown still reaps the owners and reports its result.
                print("qualification cleanup: " + repr(error), file=sys.stderr,
                      flush=True)
        controller.config["jobs"] = [job for job in controller.config["jobs"]
                                     if job["case_id"] != small["case_id"]]


def failed_receipt(directory, job, error):
    path = Path(directory) / "receipt.json"
    if path.is_file():
        try:
            receipt = json.loads(path.read_text())
            if isinstance(receipt, dict):
                return receipt
        except (OSError, ValueError):
            pass
    return {"job": job, "status": "failed",
            "error": type(error).__name__ + ": " + str(error)}


def run_cell(controller, mode, job, progress):
    directory = Path(controller.root) / "cases" / job["case_id"]
    receipt = {"job": job, "status": "failed"}
    failure = None
    stopping = False
    try:
        receipt = controller.run_case(job)
    except RehearsalStopped:
        # Finalisation reaps every owner under one deadline; a per-owner
        # controller teardown here would break that bound.
        stopping = True
        raise
    except Exception as error:
        failure = error
        receipt = failed_receipt(directory, job, error)
    finally:
        if not stopping:
            try:
                controller.stop_tide()
            except RehearsalStopped:
                raise
            except Exception as error:  # keep the receipt, but refuse later cells
                controller.tide_cleanup_forbidden = True
                receipt.setdefault("cleanup_errors", []).append(
                    {"phase": "stop_tide", "type": type(error).__name__, "message": str(error)})
    stored = controller.checkpoint_case(job, receipt)
    key = stored.get("key") if isinstance(stored, dict) else None
    progress.append({"case_id": job["case_id"], "status": receipt["status"],
                     "checkpoint": key})
    controller.persist("progress.json", {"schema_version": 1, "cells": progress})
    if failure is not None:
        raise RehearsalError(f"{job['case_id']} failed: {receipt.get('error')}") from failure
    if receipt.get("status") != "completed":
        raise RehearsalError(f"{job['case_id']} did not complete: {receipt.get('error')}")
    if receipt.get("cleanup_errors"):
        raise RehearsalError(f"{job['case_id']} left owner cleanup unconfirmed: "
                             + json.dumps(receipt["cleanup_errors"]))
    return receipt


def verify_checkpoint(store, prefix, job):
    key = f"{prefix}/results/case-checkpoints/{job['case_id']}.tar.gz"
    head = store.head(key)
    expected = f"{prefix}/results/case-checkpoints/{job['case_id']}.json"
    manifest = json.loads(store.get(expected, generation=None, max_bytes=1 << 20))
    if (manifest.get("case_id") != job["case_id"]
            or manifest.get("archive", {}).get("key") != key
            or manifest["archive"].get("bytes") != int(head["size"])
            or manifest["archive"].get("sha256") != head.get("metadata", {}).get("sha256")):
        raise RehearsalError("checkpoint head check differs for " + job["case_id"])
    return {"key": key, "bytes": int(head["size"]),
            "sha256": head["metadata"]["sha256"]}


# ---------------------------------------------------------------------------
# Driver.
# ---------------------------------------------------------------------------

def build_config(*, scope, spec, cells, binary, libs, engine, revision, deadline,
                 source_sha256):
    return {
        "fleet": {"run_id": "reh-" + scope.tag, "data_root": str(scope.work / "fixture"),
                  "coordinator": {"instance_id": "rehearsal-client",
                                  "address": COORDINATOR_ADDRESS,
                                  "rdma_address": COORDINATOR_ADDRESS},
                  "nodes": [{"instance_id": f"rehearsal-{index}",
                             "address": address, "rdma_address": address}
                            for index, address in enumerate(OWNER_ADDRESSES)],
                  "client_cpus": 2, "client_memory_mib": coordinator_memory_mib(cells),
                  "server_cpus": 1, "server_memory_mib": 800},
        "prefix": "reh-" + scope.tag, "binary": str(binary),
        "binary_sha256": sha256_file(binary),
        "binary_blake2b512": hashlib.blake2b(Path(binary).read_bytes()).hexdigest(),
        "source_sha256": source_sha256,
        "source_revision": revision, "repository_root": str(engine),
        "fdb_library_dir": str(libs), "deadline_utc": deadline,
        "spec": spec, "jobs": cells,
    }


def source_digest(engine, revision, explicit):
    if explicit is not None:
        if not re.fullmatch(r"[0-9a-f]{64}", explicit):
            raise RehearsalError("--source-sha256 must be 64 lowercase hex digits")
        return explicit
    tree = host(["git", "-C", str(engine), "ls-tree", "-r", "--full-tree", revision]).stdout
    return hashlib.sha256(tree.encode()).hexdigest()


def preflight(args):
    require_root_setup(args.root_setup_ok)
    if args.binary is None or not Path(args.binary).is_file():
        raise RehearsalError("the kv-research binary is missing: " + str(args.binary))
    if args.libs is None or not Path(args.libs).is_dir():
        raise RehearsalError("the runtime library directory is missing: " + str(args.libs))
    docker("image", "inspect", args.image)
    # The host-side call is the gate, before the driver container starts: the
    # container has no /etc/snapper configs, so there the check cannot see a
    # snapshotted subvolume and passes.
    require_image_storage()


def require_image_storage(work_root=None):
    """Refuse an image in a snapshotted subvolume or a full backing filesystem."""
    if work_root is None:
        work_root = OWNER_WORK
    try:
        return lab_storage.require_image_storage(
            work_root, floor=lab_storage.free_floor_bytes())
    except lab_storage.LabStorageError as error:
        raise RehearsalError(str(error)) from error


def checklist(args, scope, cells):
    print("rehearsal scope", flush=True)
    print(f"  tag            {scope.tag}", flush=True)
    ports = ", ".join(str(port) for port in scope.port_ids())
    print(f"  owned ports    {ports}", flush=True)
    print(f"  containers     {', '.join(scope.containers())}", flush=True)
    print(f"  addresses      {', '.join(scope.addresses)}", flush=True)
    print(f"  image root     {scope.image_root}", flush=True)
    print(f"  cells          {len(cells)}", flush=True)
    for cell in cells:
        print(f"    {cell['case_id']} ({cell.get('value_size')} B, "
              f"{cell['durability_tier']})", flush=True)


def native_rehearsal_jobs(spec, cells):
    """The exact reviewed native cells this host will run."""
    import manual_campaign
    jobs = manual_campaign._reviewed_jobs(spec)
    digest = manual_campaign._digest(manual_campaign._json(jobs))
    if digest != manual_campaign.NATIVE_TWIN_MATRIX_SHA256:
        raise RehearsalError("native twin matrix differs from its reviewed digest")
    by_id = {job["case_id"]: job for job in jobs}
    unknown = set(cells) - set(by_id)
    if unknown:
        raise RehearsalError("unknown native cells: " + ", ".join(sorted(unknown)))
    return [by_id[case] for case in cells]


def _native_gate(process, case, trigger, release, timeout, label):
    """Wait for the client's gate file, then release it; never wait forever."""
    deadline = time.monotonic() + timeout
    while not (case / trigger).is_file():
        if process.poll() is not None:
            raise RehearsalError("native client exited before its " + label + " gate")
        if time.monotonic() > deadline:
            raise RehearsalError("native client never reached its " + label + " gate")
        time.sleep(0.05)
    (case / release).touch(exist_ok=False)


def run_native_cell(binary, job, root, *, revision, seconds):
    """Run one native cell on this host with the real engine and its gates.

    No container, root, RDMA or SPDK is involved: the native backend runs in
    this process tree against the case directory, exactly as the coordinator
    starts it on the single cloud host.
    """
    import cloud_campaign
    case = Path(root) / job["case_id"]
    case.mkdir(parents=True, exist_ok=False)
    options = {"path": str(case / "database"),
               "key_count": max(1048576, job["keys"]),
               "durability": job["native_durability"]}
    config = cloud_campaign.make_run_config(job, case, options, revision,
                                            deadline_seconds=seconds)
    (case / "config.json").write_text(json.dumps(config, indent=2, sort_keys=True) + "\n")
    started = time.monotonic()
    with (case / "client.log").open("wb") as log:
        process = subprocess.Popen(
            [str(binary), "--config", str(case / "config.json"),
             "--output", str(case / "result")],
            stdout=log, stderr=subprocess.STDOUT, start_new_session=True)
        try:
            _native_gate(process, case, "measurement.ready", "measurement.release",
                         seconds, "measurement")
            _native_gate(process, case, "measurement.complete", "measurement.observed",
                         seconds, "completion")
            code = process.wait(seconds + 60)
        except BaseException:
            process.kill()
            process.wait(30)
            raise
    summary_path = case / "result" / "summary.json"
    summary = json.loads(summary_path.read_text()) if summary_path.is_file() else {}
    if code != 0 or summary.get("status") != "completed":
        raise RehearsalError(
            job["case_id"] + " did not complete: "
            + json.dumps({"exit": code, "status": summary.get("status"),
                          "log": str(case / "client.log")}))
    return {"case_id": job["case_id"], "status": "completed",
            "native_durability": job["native_durability"],
            "native_wal_geometry": job["native_wal_geometry"],
            "value_size": job["value_size"], "profile": job["profile"],
            "measurement_operations": job["measurement_operations"],
            "elapsed_seconds": round(time.monotonic() - started, 3),
            "summary_sha256": hashlib.sha256(summary_path.read_bytes()).hexdigest()}


def run_native_rehearsal(args):
    """Run reviewed native twin cells on this host; no containers or root."""
    import manual_campaign
    cells = [name.strip() for name in (args.native_cells or "").split(",") if name.strip()]
    if args.spec is None or args.binary is None or not cells:
        raise SystemExit("--native-cells requires --spec, --binary and one or more case ids")
    spec = json.loads(Path(args.spec).read_text())
    if spec.get("mode") != "native-twin":
        raise SystemExit("--native-cells requires the native twin specification")
    tag = sanitize_tag(args.tag or uuid.uuid4().hex[:8])
    work = Path(args.work).resolve() / "native" / tag
    work.mkdir(parents=True, exist_ok=False)
    binary = Path(args.binary).resolve(strict=True)
    revision = args.source_revision or host(
        ["git", "-C", str(ENGINE), "rev-parse", "HEAD"]).stdout.strip()
    jobs = native_rehearsal_jobs(spec, cells)
    seconds = int(spec.get("case_deadline_seconds", 600))
    receipts = [run_native_cell(binary, job, work, revision=revision, seconds=seconds)
                for job in jobs]
    result = {"schema_version": 1, "kind": "native-twin-rehearsal", "tag": tag,
              "topology": spec.get("topology"),
              "matrix_sha256": manual_campaign.NATIVE_TWIN_MATRIX_SHA256,
              "cells": receipts, "complete": True}
    (work / "native-rehearsal.json").write_text(
        json.dumps(result, indent=2, sort_keys=True) + "\n")
    print(json.dumps({"complete": True, "cells": len(receipts), "output": str(work)},
                     sort_keys=True), flush=True)
    return 0


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--kv-matrix", action="store_true",
                        help="accepted for the rehearse_fleet.py entry point")
    parser.add_argument("--binary", type=Path, default=None,
                        help="the kv-research executable the campaign would admit")
    parser.add_argument("--libs", type=Path, default=None,
                        help="the runtime library directory the campaign binds")
    parser.add_argument("--source-sha256", default=None,
                        help="the sealed source digest; defaults to the git tree manifest")
    parser.add_argument("--source-revision", default=None,
                        help="internal: revision resolved on the host")
    parser.add_argument("--clean-previous", action="store_true",
                        help="clean a previous run's scoped state after operator quiescence")
    parser.add_argument("--inside-driver", action="store_true",
                        help="internal: run the matrix inside the privileged driver container")
    parser.add_argument("--driver-image", default=None,
                        help="image for the privileged driver container; defaults to --image")
    parser.add_argument("--spec", type=Path, default=None,
                        help="the reviewed matrix spec; the default derives the 30-cell shape")
    parser.add_argument("--jobs", type=Path, default=None,
                        help="an explicit job list (JSON list or {jobs: [...]})")
    parser.add_argument("--work", type=Path,
                        default=Path("/home/hybr1d/Desktop/PDM/TideHunter/scratch/KvRehearsal/work"))
    parser.add_argument("--tag", default=None,
                        help="bounded lowercase scope tag; defaults to a new hex tag")
    parser.add_argument("--image", default="tidehunter-rehearsal:latest")
    parser.add_argument("--cells", default=None,
                        help="comma-separated derived case ids; default is all selected cells")
    parser.add_argument("--visibility", choices=("native", "global_prefix"),
                        default="native",
                        help="coordinator live-visibility arm of the chosen cells")
    parser.add_argument("--recovery", choices=("native", "committed_witness"),
                        default="native",
                        help="coordinator recovery contract arm of the chosen cells")
    parser.add_argument("--native-cells", default=None,
                        help="comma-separated native twin case ids; runs on this host "
                             "with no containers, root, RDMA or SPDK")
    parser.add_argument("--max-keys", type=int, default=4096,
                        help="cap a cell's dataset keys to fit the local disk and memory")
    parser.add_argument("--hours", type=float, default=4)
    parser.add_argument("--root-setup-ok", action="store_true",
                        help="the owner confirmed scratch/KvRehearsal/ROOT-SETUP.md ran")
    parser.add_argument("--keep", action="store_true",
                        help="keep containers and fixture for inspection")
    args = parser.parse_args(argv)
    if args.native_cells is not None:
        if args.visibility != "native" or args.recovery != "native":
            raise SystemExit("the native twin has no remote database; a contract arm needs the mixed fleet")
        return run_native_rehearsal(args)
    if not 1024 <= args.max_keys <= 8192:
        raise SystemExit("--max-keys must be 1024..8192")
    try:
        tag = sanitize_tag(args.tag or uuid.uuid4().hex[:8])
        args.tag = tag
        scope = scope_for(tag, Path(args.work) / ("reh-" + tag))
        preflight(args)
        spec, cells = load_cells(args, tag)
    except RehearsalError as error:
        print("rehearsal refused: " + str(error), file=sys.stderr)
        return 2
    checklist(args, scope, cells)
    if not args.inside_driver:
        return run_driver_container(args, argv)
    try:
        return run_rehearsal(args, scope, spec, cells)
    except RehearsalError as error:
        print("rehearsal failed: " + str(error), file=sys.stderr)
        return 1


DRIVER_WORK = "/var/lib/th-reh"
# Owner WAL files and the coordinator store live on the ext4 loop, not on the
# btrfs root: btrfs returns short buffered writes that nvmet reports as
# NVME_SC_INTERNAL. The loop is a recursive bind mount of DRIVER_WORK.
OWNER_WORK = DRIVER_WORK + "/ext4"


def driver_argv(*, image, engine, binary, libs, tag, inner, extra_mounts=()):
    name = CONTAINER_PREFIX + sanitize_tag(tag) + "-driver"
    limits = []
    if os.environ.get("TH_REHEARSAL_CPUSET"):
        limits += ["--cpuset-cpus", os.environ["TH_REHEARSAL_CPUSET"]]
    if os.environ.get("TH_REHEARSAL_CGROUP_PARENT"):
        limits += ["--cgroup-parent", os.environ["TH_REHEARSAL_CGROUP_PARENT"]]
    forwarded = []
    for key in ("TH_REHEARSAL_CPUSET", "TH_REHEARSAL_WRITE_BPS",
                "TH_REHEARSAL_CGROUP_PARENT",
                "TH_REHEARSAL_COORDINATOR_CPUS", "TH_LOCAL_UNREVIEWED_CELLS"):
        if os.environ.get(key):
            forwarded += ["-e", f"{key}={os.environ[key]}"]
    argv = ["docker", "run", "--rm", "-i", "--name", name,
            "--privileged", "--network", "host", "--pid", "host", "--cgroupns", "host",
            *limits, *forwarded,
            "-v", f"{NVMET.parent}:/sys/kernel/config",
            "-v", "/sys/class/nvme:/sys/class/nvme",
            "-v", "/dev:/dev",
            "-v", "/sys/fs/cgroup:/sys/fs/cgroup:ro",
            "-v", "/var/run/docker.sock:/var/run/docker.sock",
            "-v", f"{DRIVER_WORK}:{DRIVER_WORK}",
            # The ext4 loop is a recursive bind mount of DRIVER_WORK, but name
            # it explicitly so the owner work root cannot silently degrade to
            # the btrfs root filesystem.
            "-v", f"{OWNER_WORK}:{OWNER_WORK}",
            "-v", f"{engine}:{engine}:ro",
            "-v", f"{binary.parent}:{binary.parent}:ro",
            "-v", f"{libs}:{libs}:ro",
            *[item for path in extra_mounts
              for item in ("-v", f"{path}:{path}:ro")],
            image, "/opt/tidehunter-python/bin/python3",
            str(Path(__file__).resolve()), *inner]
    return assert_host_command(argv)


def strip_option(argv, name):
    result, index = [], 0
    while index < len(argv):
        value = argv[index]
        if value == name:
            index += 2
            continue
        if value.startswith(name + "="):
            index += 1
            continue
        result.append(value)
        index += 1
    return result


def inner_driver_args(original, *, tag, binary, libs, spec, jobs):
    inner = strip_option(list(original), "--inside-driver")
    for name in ("--binary", "--libs", "--spec", "--jobs", "--work", "--tag"):
        inner = strip_option(inner, name)
    inner += ["--inside-driver", "--work", OWNER_WORK, "--tag", tag]
    for name, value in (("--binary", binary), ("--libs", libs),
                        ("--spec", spec), ("--jobs", jobs)):
        if value is not None:
            inner += [name, str(Path(value).resolve())]
    return inner


def run_driver_container(args, argv):
    """Start the privileged driver container; the host stays unprivileged."""
    original = list(sys.argv[1:] if argv is None else argv)
    tag = sanitize_tag(args.tag or uuid.uuid4().hex[:8])
    inner = inner_driver_args(original, tag=tag, binary=args.binary,
                              libs=args.libs, spec=args.spec, jobs=args.jobs)
    engine = Path(ENGINE).resolve(strict=True)
    binary = Path(args.binary).resolve(strict=True)
    libs = Path(args.libs).resolve(strict=True)
    revision = (args.source_revision or os.environ.get("TH_SOURCE_REVISION")
                or host(["git", "-C", str(engine), "rev-parse", "HEAD"]).stdout.strip())
    source = source_digest(engine, revision,
                           args.source_sha256 or os.environ.get("TH_SOURCE_SHA256"))
    inner += ["--source-revision", revision, "--source-sha256", source]
    image = args.driver_image or args.image
    docker("image", "inspect", image)
    extra = [str(Path(path).resolve().parent) for path in (args.spec, args.jobs)
             if path is not None]
    command = driver_argv(image=image, engine=engine, binary=binary, libs=libs,
                          tag=tag, inner=inner, extra_mounts=extra)
    # An existing name is left alone: Docker refuses the launch atomically, so
    # a second run cannot kill the active driver and leave its sibling fleet.
    print("driver: " + " ".join(command), flush=True)
    result = subprocess.run(command)
    return result.returncode


def run_rehearsal(args, scope, spec, cells):
    import cloud_controller
    import gcp_api
    import rehearse_store

    work = Path(scope.work).resolve()
    require_owner_storage(work)
    work.mkdir(parents=True, exist_ok=True)
    lock = acquire_global_lock(work.parent)
    fixture = work / "fixture"
    store_dir = work / "store"
    engine = Path(ENGINE).resolve(strict=True)
    previous, previous_errors, previous_decision = settle_previous(
        scope, args.clean_previous,
        interfaces=([scope.interface] if interface_present(scope.interface) else ()))
    if previous_decision != "clear":
        print("previous rehearsal state retained: " + json.dumps(previous, sort_keys=True),
              file=sys.stderr, flush=True)
        raise RehearsalError(
            ("previous rehearsal state is not clean; evidence retained at " + str(work)
             + ". Inspect it, stop any leftover object, then rerun with --clean-previous.")
            if previous_decision == "retain" else
            ("previous rehearsal state is not clean; evidence retained at " + str(work)
             + ". Rerun with --clean-previous after confirming nothing is active."))
    for path in (fixture, store_dir):
        if path.exists():
            shutil.rmtree(path)
    fixture.mkdir(parents=True)
    work.joinpath("cells").mkdir(parents=True, exist_ok=True)
    server = None
    interface_created = None
    prefix = "reh-" + scope.tag
    fleet = None
    mode = None
    controller = None
    result = {"schema_version": 1, "tag": scope.tag, "prefix": prefix,
              "cells": [], "complete": False}
    ignore_stop, restore_stop = install_stop_signals()
    try:
        server = rehearse_store.Server(store_dir, BUCKET, host="127.0.0.1", port=0)
        server.__enter__()
        os.environ[gcp_api.REHEARSAL_ENDPOINT] = f"http://127.0.0.1:{server.port}"
        binary = Path(args.binary).resolve(strict=True)
        libs = Path(args.libs).resolve(strict=True)
        env = {"LD_LIBRARY_PATH": str(libs) + ":/opt/amazon/efa/lib",
               "FDB_CLIENT_LIB_DIR": str(libs), "FDB_CLIENT_LIB_PATH": str(libs)}
        image = docker("image", "inspect", "-f", "{{.Id}}", args.image).stdout.strip()
        interface_created = create_dummy_interface(scope)
        fleet = ContainerFleet(scope, args.image, fixture,
                               [(engine, str(engine), "ro"),
                                (binary.parent, str(binary.parent), "ro"),
                                (libs, str(libs), "ro")], env,
                               coordinator_memory_mib=coordinator_memory_mib(cells))
        fleet.start()
        clients = {"objects": gcp_api.campaign_client(
            {"project_id": PROJECT}).objects(BUCKET)}
        # D1: capture this host's real NVMe block sizes once, under the same
        # fleet key the production readiness phase uploads, so the controller
        # copies and binds the artifact exactly as it does on a GCP fleet.
        deadline = time.strftime("%Y-%m-%dT%H:%M:%SZ",
                                 time.gmtime(time.time() + args.hours * 3600))
        revision = args.source_revision or host(
            ["git", "-C", str(engine), "rev-parse", "HEAD"]).stdout.strip()
        source = args.source_sha256 or source_digest(engine, revision, None)
        config = build_config(scope=scope, spec=spec, cells=cells, binary=binary,
                              libs=libs, engine=engine, revision=revision,
                              deadline=deadline, source_sha256=source)
        import mailbox_exec
        local_sizes = mailbox_exec.local_block_sizes()
        fleet_sizes = {"schema_version": 1, "scope": "fleet_readiness",
                       "hosts": [{"name": "rehearsal-host", "index": 0, "role": "coordinator",
                                  "available": True, **local_sizes}]}
        clients["objects"].put(config["prefix"] + "/block-sizes.json",
                               json.dumps(fleet_sizes, sort_keys=True).encode(),
                               content_type="application/json")
        mode = ContainerMode(fleet, config, fixture,
                             record=lambda: record_owned_hosts(NVMET, scope),
                             record_launch=lambda launch: record_launch_identity(
                                 scope, launch))
        controller = cloud_controller.Controller(config, clients, local_mode=mode)
        mode.controller = controller
        controller.root.mkdir(mode=0o700)
        controller.root_owned = True
        controller.package = {}
        controller.monitoring_attempted = False
        (controller.root / "matrix.json").write_text(
            json.dumps({"schema_version": 1, "spec": spec, "jobs": cells}, indent=2) + "\n")
        (controller.root / "image-receipt.json").write_text(
            json.dumps({"image": args.image, "id": image}, indent=2) + "\n")
        print("[PASS] containers and store: " + ", ".join(fleet.started), flush=True)
        mode.qualification = run_qualification(controller, mode, cells[0])
        print("[PASS] five-owner live qualification: " + mode.qualification["cell"], flush=True)
        progress = []
        for job in cells:
            print("$ cell " + job["case_id"], flush=True)
            run_cell(controller, mode, job, progress)
            result["cells"].append({"case_id": job["case_id"],
                                    "status": "completed"})
            print("[PASS] " + job["case_id"], flush=True)
        mode.qualification = None
        controller.export(None)
        store = clients["objects"]
        checkpoints = [verify_checkpoint(store, prefix, job) for job in cells]
        result["checkpoints"] = checkpoints
        result["progress"] = json.loads(store.get(prefix + "/results/progress.json",
                                                  generation=None, max_bytes=1 << 20))
        result["export"] = store.head(prefix + "/results/controller.tar.gz")
        result["complete"] = True
    except RehearsalStopped as error:
        result["stopped"] = True
        result["error"] = type(error).__name__ + ": " + str(error)
        print("rehearsal stopped: " + result["error"], file=sys.stderr, flush=True)
    except Exception as error:
        result["error"] = type(error).__name__ + ": " + str(error)
        print("rehearsal failed: " + result["error"], file=sys.stderr, flush=True)
    finally:
        # A second signal must not abort the bounded stop or the report.
        ignore_stop()
        live_owners = []
        if mode is not None:
            try:
                live_owners = mode.stop_owners(OWNER_STOP_SECONDS)
            except Exception as error:
                result["stop_owners_error"] = repr(error)
                live_owners = [{"error": result["stop_owners_error"]}]
            if live_owners:
                print("owners alive after the stop deadline: "
                      + json.dumps(live_owners, sort_keys=True), file=sys.stderr, flush=True)
        if controller is not None and not live_owners:
            try:
                controller.stop_tide()
            except Exception as error:
                result["stop_tide_error"] = repr(error)
        elif controller is not None:
            result["stop_tide_skipped"] = "owners alive after the stop deadline"
        if mode is not None:
            mode.close()
        if fleet is not None and not args.keep:
            fleet.stop()
        if server is not None:
            server.__exit__(None, None, None)
        cleanup_errors = []
        if live_owners:
            cleanup_errors.append("owners alive after the stop deadline: "
                                  + json.dumps(live_owners, sort_keys=True))
        elif not args.keep:
            try:
                record_owned_hosts(NVMET, scope)
            except Exception as error:
                cleanup_errors.append(type(error).__name__ + ": " + str(error))
            if not root_setup_problems():
                try:
                    cleanup_errors += apply_cleanup(
                        cleanup_plan(NVMET, Path("/sys/class/nvme"), scope))
                except Exception as error:
                    cleanup_errors.append(type(error).__name__ + ": " + str(error))
        leftover_interface = (remove_dummy_interface(scope.interface)
                              if interface_created is not None else None)
        try:
            report = teardown_report(NVMET, Path("/sys/class/nvme"), scope,
                                     interfaces=([leftover_interface]
                                                 if leftover_interface else ()),
                                     live_owners=live_owners)
        except Exception as error:
            report = {"empty": False, "error": repr(error)}
        report["cleanup_errors"] = cleanup_errors
        if cleanup_errors:
            report["empty"] = False
        result["teardown"] = report
        print("teardown: " + ("EMPTY" if report.get("empty") else json.dumps(
            {key: value for key, value in report.items() if key != "empty"}, sort_keys=True)),
            flush=True)
        if fixture_decision(report, cleanup_errors, args.keep) == "clear":
            shutil.rmtree(fixture, ignore_errors=True)
        else:
            result["fixture_retained"] = str(fixture)
        release_global_lock(lock)
        work.joinpath("summary.json").write_text(json.dumps(result, indent=2, sort_keys=True) + "\n")
        print(json.dumps({"complete": result.get("complete"),
                          "cells": len(result.get("cells", [])),
                          "teardown_empty": report.get("empty"),
                          "error": result.get("error")}, sort_keys=True), flush=True)
        restore_stop()
    return 0 if result.get("complete") and result["teardown"].get("empty") else 1


if __name__ == "__main__":
    sys.exit(main())
