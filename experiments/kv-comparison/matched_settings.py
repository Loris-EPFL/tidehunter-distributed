"""One settings table and pair check for matched native and distributed arms.

Every setting that both arms have is named once here.  The table maps the
native engine Config key (read from the engine-written config.yaml) to the
distributed HybridIndexConfig or RemoteDatabaseConfig path (read from the
engine's effective configuration).  A field emitted by either engine struct
that has no row in the table is refused, so a new setting cannot be forgotten.

Native and distributed values are the actual values the engine opened with,
not the launcher input.  The comparison also records workload flags, TH_*
environment and binary hashes.  Distributed-only RemoteDatabaseConfig rows are
listed separately and never reported as differences.
"""
from __future__ import annotations

from dataclasses import dataclass
import functools
import hashlib
import json
import mmap
import os
from pathlib import Path
import re

import yaml

# The coordinator probes every new writable RDMA controller before its first
# write and logs the result under the controller's subsystem name.
_INLINE_PROBE = re.compile(
    r"-p(\d{8})-[^\s:]*: in-capsule writes of \d+ bytes proven \(16 KiB: (yes|no)\)")


def require_inline_writes(log_text, owners):
    """Refuse a log that lacks a 16 KiB proof for some owner or shows a fallback."""
    results = _INLINE_PROBE.findall(log_text)
    proven = {partition for partition, verdict in results if verdict == "yes"}
    fallbacks = sum(verdict == "no" for _, verdict in results)
    if fallbacks or len(proven) < owners:
        raise RuntimeError(
            f"16 KiB in-capsule writes not proven: {len(proven)} of {owners} owners "
            f"yes, {fallbacks} fallbacks")


class MatchedSettingsError(ValueError):
    """A pair of arms is not matched or its evidence is incomplete."""


@dataclass(frozen=True)
class SettingRule:
    """One row of the mapping table."""

    name: str
    native: str | None
    distributed: str | None
    transform: str = "identity"
    scope: str = "shared"
    description: str = ""


# Native Config fields emitted by Db::open in config.yaml.
NATIVE_CONFIG_FIELDS = (
    "frag_size", "max_maps", "max_index_maps", "max_dirty_keys", "l0_max_entries",
    "snapshot_written_bytes", "snapshot_unload_threshold", "unload_jitter_pct",
    "direct_io", "num_flusher_threads", "sync_flush", "wal_file_size",
    "relocation_strategy", "relocation_max_reclaim_pct",
    "relocation_batch_max_bytes", "relocation_stripe_bytes",
    "side_wal_min_occupancy_pct", "index_min_occupancy_pct", "metrics_enabled",
    "replay_buffer_max_entries", "memory_gauge_interval_secs",
    "commit_pool_size", "num_pending_promotion_threads", "open_lock_retry_timeout",
    "index_auto_shard_threshold", "batch_codec", "compressed_batch_cache_bytes",
    "index_blob_cache_bytes", "index_blob_cache_min_bytes", "wal_generations",
)

# Distributed HybridIndexConfig fields.  commit_pool_size is the C8 shared
# setting; a build that lacks it fails the check as a missing shared field.
HYBRID_INDEX_FIELDS = (
    "frag_size", "max_maps", "max_index_maps", "max_dirty_keys", "l0_max_entries",
    "snapshot_written_bytes", "snapshot_unload_threshold", "unload_jitter_pct",
    "direct_io", "num_flusher_threads", "sync_flush", "wal_file_size",
    "relocation_strategy", "relocation_max_reclaim_pct",
    "relocation_stripe_bytes", "relocation_batch_max_bytes",
    "index_min_occupancy_pct", "metrics_enabled",
    "memory_gauge_interval_secs", "commit_pool_size",
    "num_pending_promotion_threads", "open_lock_retry_timeout",
    "index_auto_shard_threshold", "batch_codec", "compressed_batch_cache_bytes",
    "index_blob_cache_bytes", "index_blob_cache_min_bytes", "wal_generations",
)
# Index fields with no native setting. The engine writes one only when it is on.
HYBRID_ONLY_INDEX_FIELDS = ("paced_cleanup_save",)

# RemoteDatabaseConfig top-level fields.  The shared index rows live in its
# nested `index` field and are checked by the HybridIndexConfig table.
REMOTE_CONFIG_FIELDS = (
    "storage", "endpoints", "tls", "timeout", "admission_timeout",
    "max_pending_batches", "max_pending_bytes",
    "owner_append_occupancy", "leased_submit_redrain",
    "target_inflight", "max_wait_us", "leased_min_batches_per_frame",
    "leased_seal_mode", "inbox_spin_us", "ack_spin_us",
    "tracker_linger_us", "read_cache_bytes", "read_memory_allowance_bytes",
    "read_grants_per_owner", "cpu_dma_latency",
    "max_pending_reads", "max_pending_read_bytes", "write_profile_limit",
    "coordinator_lease_ms", "resume_transient_writes", "live_nvme",
    "index",
)
# Keys the engine no longer has. Older evidence still carries them.
REMOVED_REMOTE_FIELDS = ("pipelined_writes", "durable_cut", "frame_packing", "max_admitted_batches")

SHARED_INDEX_DESCRIPTIONS = {
    "frag_size": "WAL fragment size",
    "max_maps": "WAL map window",
    "max_index_maps": "index WAL map window",
    "max_dirty_keys": "dirty keys per cell",
    "l0_max_entries": "L0 promotion threshold",
    "snapshot_written_bytes": "index snapshot cadence",
    "snapshot_unload_threshold": "index unload threshold",
    "unload_jitter_pct": "index unload jitter",
    "direct_io": "WAL direct I/O",
    "num_flusher_threads": "flusher threads",
    "sync_flush": "synchronous flush",
    "wal_file_size": "WAL file size",
    "relocation_strategy": "relocation strategy",
    "relocation_max_reclaim_pct": "relocation share",
    "relocation_stripe_bytes": "relocation stripe range",
    "relocation_batch_max_bytes": "relocation batch bound",
    "index_min_occupancy_pct": "index relocation occupancy floor",
    "metrics_enabled": "engine metrics",
    "memory_gauge_interval_secs": "memory gauge interval",
    "commit_pool_size": "batch commit pool threads",
    "num_pending_promotion_threads": "pending promotion threads",
    "open_lock_retry_timeout": "database lock timeout",
    "index_auto_shard_threshold": "index auto-shard threshold",
    "batch_codec": "value batch codec",
    "compressed_batch_cache_bytes": "compressed batch cache",
    "index_blob_cache_bytes": "index blob cache",
    "index_blob_cache_min_bytes": "index blob cache floor",
    "wal_generations": "WAL generation count",
}

# The owner Value-WAL geometry keeps the native fragment/file ratio and removes
# the 4 KiB live-extent headroom from each fragment (OwnerWalGeometry::Paper:
# fragment = native fragment - 4096; file = ratio * fragment). The paper arm
# therefore has a 4096-byte smaller fragment and a 10 * 4096 = 40960-byte
# smaller file, not a 4096-byte smaller file. These two rows catch the B-07 W2
# mismatch (16 MiB/256 MiB versus 1 GiB/10 GiB).
NATIVE_ONLY_CONFIG_FIELDS = (
    "side_wal_min_occupancy_pct", "replay_buffer_max_entries",
)
SHARED_RULES = (
    tuple(
        SettingRule(
            name=name,
            native=name,
            distributed="hybrid_index_config." + name,
            description=SHARED_INDEX_DESCRIPTIONS[name],
        )
        for name in NATIVE_CONFIG_FIELDS
        if name not in NATIVE_ONLY_CONFIG_FIELDS
    )
    + (
        SettingRule(
            name="owner_fragment_bytes",
            native="frag_size",
            distributed="remote_database_config.storage.fragment_bytes",
            transform="minus_4096",
            description="owner Value-WAL fragment size",
        ),
        SettingRule(
            name="owner_wal_file_bytes",
            native="wal_file_size",
            distributed="remote_database_config.storage.wal_file_bytes",
            transform="owner_wal_ratio",
            description="owner Value-WAL file size (native fragment/file ratio)",
        ),
    )
)

NATIVE_ONLY_RULES = (
    SettingRule(
        name="side_wal_min_occupancy_pct",
        native="side_wal_min_occupancy_pct",
        distributed=None,
        scope="native_only",
        description="native side-WAL reclamation floor; distributed uses its own cells",
    ),
    SettingRule(
        name="replay_buffer_max_entries",
        native="replay_buffer_max_entries",
        distributed=None,
        scope="native_only",
        description="native WAL replay spill bound; distributed replays through its authority",
    ),
)

# Ordered table used by reports and by unmapped-field validation.
SETTING_TABLE = SHARED_RULES + NATIVE_ONLY_RULES

# Profiles carry the reviewed values.  W1/W3 use the present W3 paper values;
# W2/W2N use Sui's release thdb_config values.
PAPER_W1_W3_VALUES = {
    "frag_size": 1 << 30,
    "max_maps": 46,  # round(100 * 117 GiB / 256 GiB)
    "max_index_maps": None,
    "max_dirty_keys": 1024,
    "l0_max_entries": None,
    "snapshot_written_bytes": 128 << 30,
    "snapshot_unload_threshold": 64 << 30,
    "unload_jitter_pct": 30,
    "direct_io": False,
    "num_flusher_threads": 8,
    "sync_flush": False,
    "wal_file_size": 10 << 30,
    "relocation_strategy": "WalBased",
    "relocation_max_reclaim_pct": 5,
    "relocation_batch_max_bytes": None,
    "relocation_stripe_bytes": 64 << 30,
    "side_wal_min_occupancy_pct": 50,
    "index_min_occupancy_pct": 15,
    "metrics_enabled": True,
    "replay_buffer_max_entries": None,
    "memory_gauge_interval_secs": 0,
    "commit_pool_size": 0,
    "num_pending_promotion_threads": 4,
    "open_lock_retry_timeout": 5,
    "index_auto_shard_threshold": None,
    "batch_codec": None,
    "compressed_batch_cache_bytes": None,
    "index_blob_cache_bytes": None,
    "index_blob_cache_min_bytes": 64 << 20,
    "wal_generations": 1,
    "owner_fragment_bytes": (1 << 30) - 4096,
    "owner_wal_file_bytes": 10 * ((1 << 30) - 4096),
}

SUI_W2_W2N_VALUES = {
    "frag_size": 1 << 30,
    "max_maps": 8,
    "max_index_maps": 3,
    "max_dirty_keys": 1024,
    "l0_max_entries": None,
    "snapshot_written_bytes": 8 << 30,
    "snapshot_unload_threshold": (15 << 30) // 2,
    "unload_jitter_pct": 30,
    "direct_io": False,
    "num_flusher_threads": 4,
    "sync_flush": False,
    "wal_file_size": 10 << 30,
    "relocation_strategy": "WalBased",
    "relocation_max_reclaim_pct": 100,
    "relocation_batch_max_bytes": None,
    "relocation_stripe_bytes": 64 << 30,
    "side_wal_min_occupancy_pct": 50,
    "index_min_occupancy_pct": 15,
    "metrics_enabled": True,
    "replay_buffer_max_entries": None,
    "memory_gauge_interval_secs": 0,
    "commit_pool_size": 8,
    "num_pending_promotion_threads": 4,
    "open_lock_retry_timeout": 5,
    "index_auto_shard_threshold": None,
    "batch_codec": None,
    "compressed_batch_cache_bytes": None,
    "index_blob_cache_bytes": None,
    "index_blob_cache_min_bytes": 64 << 20,
    "wal_generations": 1,
    "owner_fragment_bytes": (1 << 30) - 4096,
    "owner_wal_file_bytes": 10 * ((1 << 30) - 4096),
}

# Desktop rehearsal keeps the four-lane small geometry: native fragment
# 4 MiB + 4096 B and file 32 fragments, owner research geometry 4 MiB /
# 128 MiB. The paper ratio rule maps both pairs exactly. Smaller files leave
# thousands of sealed files after a few seconds of writes, and their
# retirement at an open outlasts the database timeout.
REHEARSAL_FRAGMENT_BYTES = 4 * 1024 * 1024 + 4096
REHEARSAL_WAL_RATIO = 32
REHEARSAL_WAL_FILE_BYTES = REHEARSAL_WAL_RATIO * REHEARSAL_FRAGMENT_BYTES
DESKTOP_REHEARSAL_VALUES = {
    "frag_size": REHEARSAL_FRAGMENT_BYTES,
    "max_maps": 8,
    "max_index_maps": None,
    "max_dirty_keys": 1024,
    "l0_max_entries": None,
    "snapshot_written_bytes": 1 << 30,
    "snapshot_unload_threshold": 64 << 30,
    "unload_jitter_pct": 30,
    "direct_io": False,
    "num_flusher_threads": 8,
    "sync_flush": False,
    "wal_file_size": REHEARSAL_WAL_FILE_BYTES,
    "relocation_strategy": "WalBased",
    "relocation_max_reclaim_pct": 5,
    "relocation_batch_max_bytes": None,
    "relocation_stripe_bytes": 64 << 30,
    "side_wal_min_occupancy_pct": 50,
    "index_min_occupancy_pct": 15,
    "metrics_enabled": True,
    "replay_buffer_max_entries": None,
    "memory_gauge_interval_secs": 0,
    "commit_pool_size": 0,
    "num_pending_promotion_threads": 4,
    "open_lock_retry_timeout": 5,
    "index_auto_shard_threshold": None,
    "batch_codec": None,
    "compressed_batch_cache_bytes": None,
    "index_blob_cache_bytes": None,
    "index_blob_cache_min_bytes": 64 << 20,
    "wal_generations": 1,
    "owner_fragment_bytes": REHEARSAL_FRAGMENT_BYTES - 4096,
    "owner_wal_file_bytes": REHEARSAL_WAL_RATIO * (REHEARSAL_FRAGMENT_BYTES - 4096),
}

PROFILE_VALUES = {
    "paper_w1_w3": PAPER_W1_W3_VALUES,
    "sui_w2_w2n": SUI_W2_W2N_VALUES,
    "desktop_rehearsal": DESKTOP_REHEARSAL_VALUES,
    # The desktop Sui restore runs the fork's release settings; only the
    # fixture's epoch differs from the cloud windows.
    "desktop_sui_rehearsal": SUI_W2_W2N_VALUES,
}

PROFILE_WORKLOAD = {
    "paper_w1_w3": {
        "write_threads": 12,
        "key_len": 32,
        "max_maps": 46,
        "max_dirty_keys": 1024,
        "snapshot_written_bytes": 128 << 30,
        "measurement_seconds": 60,
        "gap_seconds": 30,
        "cooldown_seconds": 0,
        "seed": 1775,
    },
    "sui_w2_w2n": {
        "epoch": 1287,
        "num_parallel_downloads": 32,
        "num_parallel_chunks": 8,
        "num_verify_threads": 16,
        "num_parallel_ingest": 14,
        "memory_reserve_gib": 8,
        "sample_interval_seconds": 60,
        "memory_gauge_interval_secs": 0,
        "seed": 1775,
    },
    "desktop_rehearsal": {
        "write_threads": 4,
        "key_len": 32,
        "max_maps": 8,
        "max_dirty_keys": 1024,
        "snapshot_written_bytes": 1 << 30,
    },
}
PROFILE_WORKLOAD["desktop_sui_rehearsal"] = {
    name: value for name, value in PROFILE_WORKLOAD["sui_w2_w2n"].items()
    if name != "epoch"
}

WINDOW_PROFILES = {
    "fair_sui_restore": "sui_w2_w2n",
    "fair_sui_restore_native": "sui_w2_w2n",
    "fair_nextfleet_w1a": "paper_w1_w3",
    "fair_nextfleet_w1b": "paper_w1_w3",
    "fair_nextfleet_w3a": "paper_w1_w3",
    "fair_nextfleet_w3b": "paper_w1_w3",
    **{f"fair_scaling_o{owners}": "paper_w1_w3" for owners in (1, 3, 5)},
}

SHARED_NATIVE_KEYS = frozenset(
    rule.native for rule in SHARED_RULES if rule.native is not None)
SHARED_DISTRIBUTED_INDEX_KEYS = frozenset(
    rule.distributed.split(".", 1)[1]
    for rule in SHARED_RULES
    if rule.distributed and rule.distributed.startswith("hybrid_index_config."))
SHARED_DISTRIBUTED_REMOTE_PATHS = frozenset(
    rule.distributed[len("remote_database_config."):]
    for rule in SHARED_RULES
    if rule.distributed and rule.distributed.startswith("remote_database_config."))


def profile_for_window(selection):
    """The settings profile of one next-fleet window selection."""
    try:
        return WINDOW_PROFILES[selection]
    except KeyError as error:
        raise MatchedSettingsError(f"no matched-settings profile for window {selection!r}") from error


def profile_values(profile, database=None):
    """Expected engine values for a profile, optionally for one database.

    Sui's release thdb_config doubles max_maps for databases whose metric name
    starts with perpetual.  The caller passes the database name when it has
    one; a comparison without a database uses the base value.
    """
    try:
        values = dict(PROFILE_VALUES[profile])
    except KeyError as error:
        raise MatchedSettingsError(f"unknown settings profile {profile!r}") from error
    if (values == SUI_W2_W2N_VALUES and database is not None
            and str(database).rsplit("/", 1)[-1].startswith("perpetual")):
        values["max_maps"] = 16
    return values


def capture_environment(environment=None):
    """Return the TH_* environment that a child process receives."""
    source = os.environ if environment is None else environment
    return {str(key): str(value) for key, value in sorted(source.items())
            if str(key).startswith("TH_") or str(key) == "RUST_LOG"}


def _read_text(path, default=None):
    try:
        return Path(path).read_text().strip()
    except OSError:
        return default


def _read_int(path, default=None):
    text = _read_text(path)
    if text is None:
        return default
    try:
        return int(text)
    except ValueError:
        return default


def _mount_fingerprint(directory):
    if directory is None:
        return None
    try:
        target = os.path.abspath(str(directory))
        rows = Path("/proc/self/mountinfo").read_text().splitlines()
    except OSError:
        return None
    best = None
    for row in rows:
        parts = row.split()
        if len(parts) < 10 or "-" not in parts:
            continue
        idx = parts.index("-")
        if idx < 6 or len(parts) < idx + 4:
            continue
        mountpoint = parts[4].replace("\\040", " ").replace("\\011", "\t")
        if target == mountpoint or target.startswith(mountpoint.rstrip("/") + "/"):
            if best is None or len(mountpoint) > len(best[0]):
                best = (mountpoint, parts[5], parts[idx + 1], parts[idx + 2],
                        parts[idx + 3])
    if best is None:
        return None
    mountpoint, options, fstype, source, super_options = best
    return {
        "fstype": fstype,
        "source": source,
        "options": sorted(options.split(",")),
        "super_options": sorted(super_options.split(",")),
    }


# Codegen settings a build receipt states; `features` differ between the arms.
BUILD_RECEIPT_KEYS = ("cargo_profile", "lto", "codegen_units", "panic",
                      "target_cpu", "rustflags", "sui_commit", "engine_commit")
_RUSTC_VERSION = re.compile(rb"rustc version ([0-9][0-9.a-z-]* \([0-9a-f]+ [0-9-]+\))")
# Symbol prefixes of the allocators a Rust binary can link instead of glibc.
_ALLOCATOR_SYMBOLS = ((b"_rjem_", "jemalloc"), (b"mi_malloc", "mimalloc"))


def _binary_facts(path):
    """Compiler and allocator recorded in the binary itself."""
    with open(path, "rb") as stream, mmap.mmap(
            stream.fileno(), 0, access=mmap.ACCESS_READ) as image:
        rustc = _RUSTC_VERSION.search(image)
        allocator = next((name for symbol, name in _ALLOCATOR_SYMBOLS
                          if image.find(symbol) >= 0), "system_glibc")
        return rustc.group(1).decode() if rustc else None, allocator


def _build_receipt(path, digest):
    """Codegen of one binary from its sidecar receipt or its sealed package."""
    sidecar = path.with_name(path.name + ".build.json")
    if sidecar.is_file():
        receipt = json.loads(sidecar.read_text())
        if receipt.get("sha256") == digest:
            return {key: receipt[key] for key in BUILD_RECEIPT_KEYS if key in receipt}
        return None
    # A sealed package holds the binary at runtime/bin/<name>.
    manifest = path.parents[2] / "manifest.json"
    if manifest.is_file():
        document = json.loads(manifest.read_text())
        entry = document.get("files", {}).get("runtime/bin/" + path.name)
        if entry and entry.get("sha256") == digest:
            return dict(document.get("codegen") or {}) or None
    return None


@functools.lru_cache(maxsize=8)
def _profile_of(path, digest):
    rustc, allocator = _binary_facts(path)
    receipt = _build_receipt(Path(path), digest)
    return {**(receipt or {}), "rustc": rustc, "allocator": allocator,
            "receipt": receipt is not None}


def build_profile(binary):
    """How the binary of one arm was built, read from it and its build receipt."""
    if binary is None:
        return {"receipt": False}
    path = Path(binary).resolve()
    return dict(_profile_of(str(path), binary_sha256(path)))


def host_fingerprint(directory=None, environment=None, *, metrics_enabled=None,
                     instance_type=None, memory_limit_mib=None, binary=None):
    """Host and build environment that must match between the two arms.

    Reads the running host, not the launcher document. The settings check
    compares this object field by field.
    """
    source = os.environ if environment is None else environment
    vm_files = sorted(Path("/proc/sys/vm").glob("dirty_*"))
    vm = {path.name: _read_text(path) for path in vm_files}
    for name in ("swappiness", "min_free_kbytes"):
        vm[name] = _read_text(Path("/proc/sys/vm") / name)
    governors = sorted({
        text for path in Path("/sys/devices/system/cpu").glob(
            "cpu*/cpufreq/scaling_governor")
        if (text := _read_text(path)) is not None
    })
    nvme = {}
    for device in sorted(Path("/sys/block").glob("nvme*")):
        if ":" in device.name:
            continue
        nvme[device.name] = {
            "model": _read_text(device / "device/model"),
            "size_sectors": _read_int(device / "size"),
            "rotational": _read_int(device / "queue/rotational"),
        }
    meminfo = {}
    try:
        for line in Path("/proc/meminfo").read_text().splitlines():
            if line.startswith(("MemTotal:", "MemAvailable:")):
                key, _, rest = line.partition(":")
                meminfo[key] = int(rest.split()[0]) * 1024
    except (OSError, ValueError):
        pass
    try:
        affinity = sorted(os.sched_getaffinity(0))
    except (AttributeError, OSError):
        affinity = None
    status = {}
    try:
        for line in Path("/proc/self/status").read_text().splitlines():
            for key in ("Cpus_allowed_list", "Mems_allowed_list"):
                if line.startswith(key + ":"):
                    status[key] = line.split(":", 1)[1].strip()
    except OSError:
        pass
    os_release = {}
    try:
        for line in Path("/etc/os-release").read_text().splitlines():
            if line.startswith(("PRETTY_NAME=", "VERSION_ID=")):
                key, _, value = line.partition("=")
                os_release[key] = value.strip().strip('"')
    except OSError:
        pass
    cgroup_max = (_read_text("/sys/fs/cgroup/memory.max")
                  or _read_text("/sys/fs/cgroup/memory/memory.limit_in_bytes"))
    return {
        "instance_type": instance_type,
        "memory_limit_mib": memory_limit_mib,
        "dmi_product": _read_text("/sys/class/dmi/id/product_name"),
        "kernel": os.uname().release,
        "os": os_release,
        "cpu_model": next(
            (line.split(":", 1)[1].strip()
             for line in _read_text("/proc/cpuinfo", "").splitlines()
             if line.startswith("model name")), None),
        "cpus": os.cpu_count(),
        "cpu_affinity": affinity,
        "cpu_governors": governors,
        "numa_online": _read_text("/sys/devices/system/node/online"),
        "cpu_allowed_list": status.get("Cpus_allowed_list"),
        "mem_allowed_list": status.get("Mems_allowed_list"),
        "mem_total_bytes": meminfo.get("MemTotal"),
        "cgroup_memory_max": cgroup_max,
        "vm_dirty": vm,
        "local_ssd": nvme,
        "nvme_core_multipath": _read_text("/sys/module/nvme_core/parameters/multipath"),
        "io_uring_disabled": _read_text("/proc/sys/kernel/io_uring_disabled"),
        "io_uring_group": _read_text("/proc/sys/kernel/io_uring_group"),
        "mount": _mount_fingerprint(directory),
        "build_profile": build_profile(binary),
        "log_level": source.get("RUST_LOG") if isinstance(source, dict) else None,
        "metrics_enabled": metrics_enabled,
    }


def _flatten(value, prefix=""):
    if isinstance(value, dict):
        result = {}
        for key, child in value.items():
            path = f"{prefix}.{key}" if prefix else str(key)
            result.update(_flatten(child, path))
        return result
    if isinstance(value, list):
        result = {}
        for index, child in enumerate(value):
            result.update(_flatten(child, f"{prefix}[{index}]"))
        return result
    return {prefix: value}


def _host_differences(native, distributed):
    if not isinstance(native, dict) or not isinstance(distributed, dict):
        return [{
            "setting": "host_fingerprint",
            "native": native if isinstance(native, dict) else None,
            "distributed": distributed if isinstance(distributed, dict) else None,
            "description": "host fingerprint missing or not a mapping",
        }]
    left = _flatten(native)
    right = _flatten(distributed)
    result = []
    for key in sorted(set(left) | set(right)):
        if (key == "mem_total_bytes" and type(left.get(key)) is int
                and type(right.get(key)) is int
                # Two boots of one machine type reserve a few pages differently.
                and abs(left[key] - right[key]) <= max(left[key], right[key]) // 1000):
            continue
        if _norm(left.get(key)) != _norm(right.get(key)):
            result.append({
                "setting": "host_fingerprint." + key,
                "native": left.get(key),
                "distributed": right.get(key),
                "description": "host environment differs between arms",
            })
    return result

def _cli_value(text):
    if text in ("true", "false"):
        return text == "true"
    try:
        return int(text)
    except ValueError:
        try:
            return float(text)
        except ValueError:
            return text


PAPER_WORKLOAD_FLAGS = (
    "write_threads", "writes", "write_size", "key_len", "max_maps",
    "max_dirty_keys", "snapshot_written_bytes", "pause_between_phases_secs",
    "mixed_threads", "mixed_duration_secs", "read_mode", "read_percentage",
    "zipf_exponent", "overwrite_ratio", "write_batch_size", "read_batch_size",
    "measure_open", "first_read_samples",
)


def paper_workload(argv):
    """The shared workload flags of one paper-benchmark invocation."""
    args = [str(item) for item in argv[1:]]
    flags = {}
    for index in range(0, len(args) - 1, 2):
        if args[index].startswith("--"):
            flags[args[index][2:].replace("-", "_")] = args[index + 1]
    return {name: _cli_value(flags[name]) for name in PAPER_WORKLOAD_FLAGS
            if name in flags}


SUI_WORKLOAD_FIELDS = (
    "epoch", "network", "verify", "num_parallel_downloads",
    "num_parallel_chunks", "num_verify_threads", "num_parallel_ingest",
    "memory_reserve_gib", "sample_interval_seconds",
    "memory_gauge_interval_secs",
)


def sui_workload(job):
    """The shared settings of one Sui restore job."""
    result = {name: job[name] for name in SUI_WORKLOAD_FIELDS if name in job}
    result.setdefault("memory_gauge_interval_secs", 0)
    return result


# Paper job settings that name the arm's engine side and are not compared.
ARM_SPECIFIC_PAPER_KEYS = frozenset(("client_backend", "fill_rate", "batch_limits"))


def compare_arm_jobs(native_job, distributed_job):
    """Refuse two cells that would not run the same rows with the same settings.

    A row that sets `live_poll_queues` (the removed NVMe-oF polling, present in
    archived jobs) has no single-node counterpart; every other row and setting
    must be equal.
    """
    def shared(job):
        paper = {key: value for key, value in job["paper"].items()
                 if key not in ARM_SPECIFIC_PAPER_KEYS}
        paper["workloads"] = [row for row in paper["workloads"]
                              if row.get("live_poll_queues") is None]
        return {"value_size": job["value_size"], **paper}

    native, distributed = shared(native_job), shared(distributed_job)
    differences = [key for key in sorted(set(native) | set(distributed))
                   if key != "workloads" and native.get(key) != distributed.get(key)]
    native_rows, distributed_rows = native["workloads"], distributed["workloads"]
    if native_rows != distributed_rows:
        names = lambda rows: [row["name"] for row in rows]
        differences.append(
            f"rows or their order: single node {names(native_rows)}, "
            f"distributed {names(distributed_rows)}")
    if differences:
        raise MatchedSettingsError("the arms differ: " + "; ".join(differences))


# What an open logs when it takes NVMe queues below the configured ones to fit
# the RDMA device's registrations; nothing else reports it.
_QUEUE_BUDGET_LINE = re.compile(r"live (?:controller|archive) budget")
# Logs of binaries with NVMe-oF polling also state `poll_queues`.
_QUEUE_GEOMETRY = re.compile(
    r"LiveQueueGeometry \{ io_queues: (\d+), queue_size: (\d+)(?:, poll_queues: (\d+))? \}")
_ARCHIVE_GEOMETRY = re.compile(
    r"live archive geometry: io_queues=(\d+) queue_size=(\d+)(?: poll_queues=(\d+))?")


def _geometry(numbers):
    return {name: int(number) for name, number
            in zip(("io_queues", "queue_size", "poll_queues"), numbers) if number}


def queue_geometry_evidence(log_text, requested=None):
    """The queue geometry of the opens in one log against the `requested` one.

    `reduced` holds every shrink line, with the write and archive geometry it
    left when the line states them; an empty list means the opens kept the
    requested queues. `archive` lists the archive geometries the opens logged.
    """
    archive, reduced = [], []
    for line in log_text.splitlines():
        found = _ARCHIVE_GEOMETRY.search(line)
        if found and _geometry(found.groups()) not in archive:
            archive.append(_geometry(found.groups()))
        if _QUEUE_BUDGET_LINE.search(line):
            # "write <asked> -> <left>, archive <asked> -> <left>"
            stated = _QUEUE_GEOMETRY.findall(line)
            entry = {"line": line.strip()[:512]}
            if len(stated) == 4:
                entry.update(write=_geometry(stated[1]), archive=_geometry(stated[3]))
            reduced.append(entry)
    return {"requested": requested, "archive": archive, "reduced": reduced}


def binary_sha256(path):
    """SHA-256 of an arm binary; None when the path is not given."""
    if path is None:
        return None
    digest = hashlib.sha256()
    with Path(path).open("rb") as stream:
        for block in iter(lambda: stream.read(1 << 20), b""):
            digest.update(block)
    return digest.hexdigest()


class _YamlLoader(yaml.SafeLoader):
    pass


def _unknown_yaml_tag(loader, suffix, node):
    if isinstance(node, yaml.ScalarNode):
        value = loader.construct_scalar(node)
        return suffix if value in ("", suffix) else suffix + ":" + value
    if isinstance(node, yaml.SequenceNode):
        return loader.construct_sequence(node)
    return loader.construct_mapping(node)


_YamlLoader.add_multi_constructor("!", _unknown_yaml_tag)


def _load_yaml(path):
    path = Path(path)
    try:
        return yaml.load(path.read_text(), Loader=_YamlLoader)
    except OSError as error:
        raise MatchedSettingsError(f"cannot read {path}: {error}") from error
    except yaml.YAMLError as error:
        raise MatchedSettingsError(f"cannot parse {path}: {error}") from error


def _norm(value):
    """Compare engine serializations (YAML tags, Duration objects, etc.)."""
    if isinstance(value, dict):
        if set(value) == {"secs", "nanos"}:
            return float(value["secs"]) + float(value["nanos"]) / 1e9
        return tuple(sorted((str(key), _norm(item)) for key, item in value.items()))
    if isinstance(value, (list, tuple)):
        return tuple(_norm(item) for item in value)
    if isinstance(value, str):
        text = value.strip()
        if text.startswith("!"):
            text = text[1:]
        match = re.fullmatch(r"(-?\d+(?:\.\d+)?)s", text)
        if match:
            return float(match.group(1))
        return text
    if isinstance(value, float) and value.is_integer():
        return int(value)
    return value


def _get_path(document, path):
    current = document
    for part in path.split("."):
        if not isinstance(current, dict) or part not in current:
            return None, False
        current = current[part]
    return current, True


def _transform_native(rule, value):
    if rule.transform == "identity":
        return value
    if rule.transform == "minus_4096":
        if not isinstance(value, (int, float)) or isinstance(value, bool):
            raise MatchedSettingsError(
                f"{rule.name}: cannot apply {rule.transform} to {value!r}")
        return int(value) - 4096
    raise MatchedSettingsError(f"unknown setting transform {rule.transform!r}")


def load_native_evidence(database_dir, *, binary=None, binary_sha256=None,
                         workload=None, environment=None, database=None):
    """Read the native engine's effective config.yaml and shape_v2.yaml."""
    directory = Path(database_dir)
    config_path = directory / "config.yaml"
    if not config_path.is_file():
        raise MatchedSettingsError(
            f"native engine effective config missing: {config_path} "
            "(Db::open writes config.yaml; do not substitute the input file)")
    shape_path = directory / "shape_v2.yaml"
    if not shape_path.is_file():
        shape_path = directory / "shape.yaml"
    if not shape_path.is_file():
        raise MatchedSettingsError(
            f"native engine key shape missing under {directory}")
    config = _load_yaml(config_path)
    shape = _load_yaml(shape_path)
    if not isinstance(config, dict) or not isinstance(shape, dict):
        raise MatchedSettingsError(f"native engine evidence under {directory} is not a mapping")
    return {
        "arm": "native",
        "database": database,
        "config": config,
        "shape": shape,
        "shape_yaml": shape_path.read_text(),
        "config_path": str(config_path),
        "shape_path": str(shape_path),
        "binary_sha256": binary_sha256 if binary_sha256 is not None else binary_sha256_of(binary),
        "workload": dict(workload or {}),
        "environment": capture_environment(environment),
    }


def binary_sha256_of(binary):
    return binary_sha256(binary)


def load_distributed_evidence(effective, *, binary=None, binary_sha256=None,
                              workload=None, environment=None, database=None):
    """Read the engine's distributed effective configuration.

    `effective` is the JSON object printed after "Distributed effective
    configuration:" by paper-benchmark, or the equivalent engine evidence
    document.  The new keys hybrid_index_config, remote_database_config and
    key_shape_yaml are required; a launcher input file is not accepted.
    """
    if isinstance(effective, (str, Path)):
        path = Path(effective)
        if path.suffix == ".log":
            effective = extract_distributed_effective_configuration(path.read_text())
        else:
            effective = json.loads(path.read_text())
    if not isinstance(effective, dict):
        raise MatchedSettingsError("distributed effective configuration is not an object")
    for key in ("hybrid_index_config", "remote_database_config", "key_shape_yaml"):
        if key not in effective:
            raise MatchedSettingsError(
                f"distributed engine evidence lacks {key}; rebuild the distributed "
                "exporter to print HybridIndexConfig, RemoteDatabaseConfig and shape")
    index = effective["hybrid_index_config"]
    remote = effective["remote_database_config"]
    if not isinstance(index, dict) or not isinstance(remote, dict):
        raise MatchedSettingsError("distributed index/remote configuration is not a mapping")
    shape_text = effective["key_shape_yaml"]
    if not isinstance(shape_text, str):
        raise MatchedSettingsError("distributed key_shape_yaml is not a string")
    shape = yaml.load(shape_text, Loader=_YamlLoader)
    if not isinstance(shape, dict):
        raise MatchedSettingsError("distributed key shape YAML is not a mapping")
    return {
        "arm": "distributed",
        "database": database if database is not None else effective.get("database"),
        "effective": effective,
        "index": index,
        "remote": remote,
        "hybrid_index_config": index,
        "remote_database_config": remote,
        "shape": shape,
        "owners": effective.get("owners"),
        "requested_max_pending_bytes": effective.get("requested_max_pending_bytes"),
        "binary_sha256": (binary_sha256 if binary_sha256 is not None
                          else effective.get("binary_sha256", binary_sha256_of(binary))),
        "workload": dict(workload if workload is not None
                         else (effective.get("workload") or {})),
        "environment": capture_environment(
            environment if environment is not None
            else (effective.get("environment") or {})),
        "host_fingerprint": effective.get("host_fingerprint"),
    }


_EFFECTIVE_LINE = re.compile(r"Distributed effective configuration:\s*(\{.*\})\s*$")


def extract_distributed_effective_configuration(log_text):
    """Parse the last Distributed effective configuration JSON line."""
    for line in reversed(str(log_text).splitlines()):
        match = _EFFECTIVE_LINE.search(line)
        if match:
            try:
                return json.loads(match.group(1))
            except json.JSONDecodeError as error:
                raise MatchedSettingsError(
                    f"distributed effective configuration line is not JSON: {error}") from error
    raise MatchedSettingsError("client log has no Distributed effective configuration line")

def phase_evidence(path):
    """Load one saved phase evidence file (native or distributed)."""
    path = Path(path)
    document = json.loads(path.read_text())
    if not isinstance(document, dict):
        raise MatchedSettingsError(f"{path}: evidence is not an object")
    if document.get("kind") == "native" or (
            "config" in document and "remote_database_config" not in document):
        config = document.get("config")
        shape_text = document.get("shape_yaml")
        if not isinstance(config, dict) or not isinstance(shape_text, str):
            raise MatchedSettingsError(f"{path}: native evidence lacks config or shape_yaml")
        shape = yaml.load(shape_text, Loader=_YamlLoader)
        if not isinstance(shape, dict):
            raise MatchedSettingsError(f"{path}: native shape is not a mapping")
        return {
            "arm": "native",
            "database": document.get("database"),
            "config": config,
            "shape": shape,
            "shape_yaml": shape_text,
            "binary_sha256": document.get("binary_sha256"),
            "workload": dict(document.get("workload") or {}),
            "environment": capture_environment(document.get("environment") or {}),
            "host_fingerprint": document.get("host_fingerprint"),
        }
    if "remote_database_config" in document:
        return load_distributed_evidence(
            document,
            binary_sha256=document.get("binary_sha256"),
            workload=document.get("workload"),
            environment=document.get("environment"),
            database=document.get("database"))
    raise MatchedSettingsError(f"{path}: unknown phase evidence format")


def write_phase_evidence(path, document):
    """Write one phase evidence file atomically (temporary file, then rename)."""
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = path.with_name(path.name + ".tmp")
    temporary.write_text(json.dumps(document, indent=2, sort_keys=True) + "\n")
    temporary.replace(path)
    return path


def native_phase_document(database_dir, *, environment=None, workload=None,
                          binary_sha256=None, database=None, instance_type=None,
                          memory_limit_mib=None, binary=None):
    """The JSON evidence harness saves for a native engine open."""
    native = load_native_evidence(
        database_dir, binary_sha256=binary_sha256,
        workload=workload, environment=environment, database=database)
    return {
        "schema_version": 1,
        "kind": "native",
        "database": database,
        "config": native["config"],
        "shape_yaml": native["shape_yaml"],
        "environment": native["environment"],
        "workload": native["workload"],
        "binary_sha256": native["binary_sha256"],
        "host_fingerprint": host_fingerprint(
            database_dir, environment=environment,
            metrics_enabled=native["config"].get("metrics_enabled"),
            instance_type=instance_type, memory_limit_mib=memory_limit_mib,
            binary=binary),
    }


def distributed_phase_document(source, *, environment=None, workload=None,
                               binary_sha256=None, database=None,
                               instance_type=None, memory_limit_mib=None,
                               binary=None):
    """The JSON evidence harness saves for a distributed engine open."""
    source = Path(source)
    document = json.loads(source.read_text())
    if not isinstance(document, dict):
        raise MatchedSettingsError(f"{source}: engine settings file is not an object")
    document = dict(document)
    index = (document.get("hybrid_index_config")
             or (document.get("remote_database_config") or {}).get("index") or {})
    document["database"] = database
    document["environment"] = capture_environment(environment)
    document["workload"] = dict(workload or {})
    if binary_sha256 is not None:
        document["binary_sha256"] = binary_sha256
    document["host_fingerprint"] = host_fingerprint(
        source.parent, environment=environment,
        metrics_enabled=index.get("metrics_enabled"),
        instance_type=instance_type, memory_limit_mib=memory_limit_mib,
        binary=binary)
    return document


def _validate_fields(native_config, distributed_index, remote_config):
    """An emitted field must have a table row; shared rows are checked below."""
    errors = []
    unknown_native = sorted(set(native_config) - set(NATIVE_CONFIG_FIELDS))
    if unknown_native:
        errors.append("native Config fields missing from the settings table: "
                      + ", ".join(unknown_native))
    unknown_index = sorted(set(distributed_index) - set(HYBRID_INDEX_FIELDS)
                           - set(HYBRID_ONLY_INDEX_FIELDS))
    if unknown_index:
        errors.append("HybridIndexConfig fields missing from the settings table: "
                      + ", ".join(unknown_index))
    unknown_remote = sorted(set(remote_config) - set(REMOTE_CONFIG_FIELDS)
                            - set(REMOVED_REMOTE_FIELDS))
    if unknown_remote:
        errors.append("RemoteDatabaseConfig fields missing from the settings table: "
                      + ", ".join(unknown_remote))
    return errors


def _validate_owner_settings(remote, shape, owners):
    """Each owner must serve the storage and shape the coordinator opened."""
    errors = []
    if not isinstance(owners, list) or not owners:
        return ["distributed engine evidence lacks per-owner served settings"]
    storage = remote.get("storage") if isinstance(remote.get("storage"), dict) else {}
    partitions = sorted(storage.get("partitions") or [])
    seen = []
    for row in owners:
        if not isinstance(row, dict):
            errors.append("owner served settings row is not an object")
            continue
        partition = row.get("partition")
        seen.append(partition)
        for field in ("fragment_bytes", "wal_file_bytes", "batch_limits",
                      "group_limits", "max_reference_metadata_bytes"):
            if _norm(row.get(field)) != _norm(storage.get(field)):
                errors.append(
                    f"owner {partition} served {field}={row.get(field)!r}, "
                    f"coordinator storage has {storage.get(field)!r}")
        if _norm(row.get("max_batches")) != _norm(storage.get("max_batches_per_partition")):
            errors.append(
                f"owner {partition} served max_batches={row.get('max_batches')!r}, "
                f"coordinator has {storage.get('max_batches_per_partition')!r}")
        if _norm(row.get("inventory_partitions")) != _norm(partitions):
            errors.append(f"owner {partition} inventory partitions differ")
        owner_shape = row.get("shape_yaml")
        try:
            owner_shape_value = (
                yaml.load(owner_shape, Loader=_YamlLoader)
                if isinstance(owner_shape, str) else None)
        except yaml.YAMLError as error:
            errors.append(f"owner {partition} shape YAML is invalid: {error}")
            continue
        if _norm(owner_shape_value) != _norm(shape):
            errors.append(f"owner {partition} served a different key shape")
    if sorted(seen) != partitions:
        errors.append(
            f"owner partitions {sorted(seen)!r} differ from storage partitions {partitions!r}")
    return errors


def compare_arm_evidence(native, distributed, profile):
    """Compare two arm evidence documents field by field."""
    if native.get("arm") != "native" or distributed.get("arm") != "distributed":
        raise MatchedSettingsError("compare_arm_evidence needs native and distributed evidence")
    expected = profile_values(profile, database=native.get("database")
                              or distributed.get("database"))
    native_config = native.get("config")
    index = distributed.get("index")
    remote = distributed.get("remote")
    if not isinstance(native_config, dict) or not isinstance(index, dict) or not isinstance(remote, dict):
        raise MatchedSettingsError("arm evidence has no effective engine settings")
    errors = _validate_fields(native_config, index, remote)
    errors.extend(_validate_owner_settings(remote, distributed.get("shape"),
                                           distributed.get("owners")))
    requested = distributed.get("requested_max_pending_bytes")
    if requested is not None and remote.get("max_pending_bytes") != requested:
        errors.append(
            f"distributed max_pending_bytes is {remote.get('max_pending_bytes')!r}, "
            f"the job set {requested!r}")
    if remote.get("read_cache_bytes") != 0:
        errors.append(
            "distributed read_cache_bytes must be 0: native has no coordinator "
            "read cache; only the shared key-space value LRU exists")
    if remote.get("cpu_dma_latency") not in (None, False):
        errors.append(
            "distributed cpu_dma_latency must be off: native has no PM QoS request; "
            "both arms must stay equal")
    for arm, document in (("native", native), ("distributed", distributed)):
        profile_of_binary = (document.get("host_fingerprint") or {}).get("build_profile")
        if not (profile_of_binary or {}).get("receipt"):
            errors.append(f"{arm} binary has no build receipt that matches it")
    differences = []
    profile_mismatches = []

    native_frag = native_config.get("frag_size")
    native_wal = native_config.get("wal_file_size")
    owner_ratio = None
    if (isinstance(native_frag, int) and not isinstance(native_frag, bool)
            and isinstance(native_wal, int) and not isinstance(native_wal, bool)
            and native_frag > 0 and native_wal % native_frag == 0):
        owner_ratio = native_wal // native_frag
    for rule in SHARED_RULES:
        native_raw = native_config.get(rule.native)
        if rule.native not in native_config:
            errors.append(f"native effective config lacks {rule.native} for {rule.name}")
            continue
        if rule.transform == "owner_wal_ratio":
            if owner_ratio is None or owner_ratio < 1 or native_frag <= 4096:
                errors.append(
                    "native wal_file_size is not a positive multiple of frag_size; "
                    "owner WAL ratio cannot be derived")
                continue
            native_value = owner_ratio * (native_frag - 4096)
        else:
            native_value = _transform_native(rule, native_raw)
        distributed_value, present = _get_path(distributed, rule.distributed)
        if not present:
            errors.append(f"distributed effective config lacks {rule.distributed} for {rule.name}")
            continue
        if _norm(native_value) != _norm(distributed_value):
            differences.append({
                "setting": rule.name,
                "native": native_value,
                "distributed": distributed_value,
                "description": rule.description,
            })
        if rule.name in expected:
            wanted = _norm(expected[rule.name])
            if _norm(native_value) != wanted:
                profile_mismatches.append({
                    "setting": rule.name, "arm": "native",
                    "value": native_value, "expected": expected[rule.name]})
            if _norm(distributed_value) != wanted:
                profile_mismatches.append({
                    "setting": rule.name, "arm": "distributed",
                    "value": distributed_value, "expected": expected[rule.name]})

    native_shape = native.get("shape")
    distributed_shape = distributed.get("shape")
    shape_match = _norm(native_shape) == _norm(distributed_shape)
    if not shape_match:
        differences.append({
            "setting": "key_shape",
            "native": native_shape,
            "distributed": distributed_shape,
            "description": "index format, key layout and per-keyspace value caches",
        })

    native_workload = dict(native.get("workload") or {})
    distributed_workload = dict(distributed.get("workload") or {})
    workload_differences = []
    expected_workload = PROFILE_WORKLOAD[profile]
    for key in sorted(set(native_workload) | set(distributed_workload)):
        nv = native_workload.get(key)
        dv = distributed_workload.get(key)
        if key not in native_workload or key not in distributed_workload:
            workload_differences.append({
                "setting": key, "native": nv, "distributed": dv,
                "reason": "missing workload flag"})
            continue
        if _norm(nv) != _norm(dv):
            workload_differences.append({
                "setting": key, "native": nv, "distributed": dv})
        elif key in expected_workload and _norm(nv) != _norm(expected_workload[key]):
            workload_differences.append({
                "setting": key, "native": nv, "distributed": dv,
                "expected": expected_workload[key], "reason": "profile mismatch"})

    native_env = capture_environment(native.get("environment") or {})
    distributed_env = capture_environment(distributed.get("environment") or {})
    environment_differences = [
        {"variable": key, "native": native_env.get(key), "distributed": distributed_env.get(key)}
        for key in sorted(set(native_env) | set(distributed_env))
        if native_env.get(key) != distributed_env.get(key)
    ]
    host_differences = _host_differences(
        native.get("host_fingerprint"), distributed.get("host_fingerprint"))

    distributed_only = {
        "remote_database_config." + key: value
        for key, value in sorted(remote.items())
        if key != "index"
    }
    native_only = {
        rule.name: native_config.get(rule.native)
        for rule in NATIVE_ONLY_RULES
    }
    matched = not (differences or profile_mismatches or errors
                   or workload_differences or environment_differences
                   or host_differences)
    return {
        "profile": profile,
        "matched": matched,
        "differences": differences,
        "profile_mismatches": profile_mismatches,
        "workload_differences": workload_differences,
        "environment_differences": environment_differences,
        "host_differences": host_differences,
        "errors": errors,
        "distributed_only": distributed_only,
        "native_only": native_only,
        "binary_sha256": {
            "native": native.get("binary_sha256"),
            "distributed": distributed.get("binary_sha256"),
        },
        "shape_match": shape_match,
        "owners": distributed.get("owners"),
    }


def compare_phase_files(native_path, distributed_path, profile):
    """Load two saved phase evidence files and refuse any difference."""
    return assert_matched(
        phase_evidence(native_path), phase_evidence(distributed_path), profile)


def assert_matched(native, distributed, profile):
    """Return the comparison or refuse the pair with a readable list."""
    result = compare_arm_evidence(native, distributed, profile)
    if not result["matched"]:
        lines = []
        for row in result["errors"]:
            lines.append(f"error: {row}")
        for row in result["differences"]:
            lines.append(f"{row['setting']}: native={row['native']!r} "
                         f"distributed={row['distributed']!r}")
        for row in result["profile_mismatches"]:
            lines.append(f"{row['setting']} ({row['arm']}): {row['value']!r} "
                         f"!= reviewed {row['expected']!r}")
        for row in result["workload_differences"]:
            lines.append(f"workload {row['setting']}: native={row['native']!r} "
                         f"distributed={row['distributed']!r}")
        for row in result["environment_differences"]:
            lines.append(f"env {row['variable']}: native={row['native']!r} "
                         f"distributed={row['distributed']!r}")
        for row in result.get("host_differences") or []:
            lines.append(f"{row['setting']}: native={row['native']!r} "
                         f"distributed={row['distributed']!r}")
        raise MatchedSettingsError(
            f"{profile} arms are not matched:\n" + "\n".join(lines))
    return result


def settings_table(profile):
    """A reportable copy of the table with the reviewed values."""
    values = profile_values(profile)
    return [{
        "name": rule.name,
        "native": rule.native,
        "distributed": rule.distributed,
        "scope": rule.scope,
        "transform": rule.transform,
        "expected": values.get(rule.name),
        "description": rule.description,
    } for rule in SETTING_TABLE]
