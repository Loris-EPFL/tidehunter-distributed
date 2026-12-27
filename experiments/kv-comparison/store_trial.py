"""The plan of the store comparison as data: stores, settings, cells and stop rules.

Settings are stated once, here. The server files are generated from them and the
values read back from the running servers are compared with them.
"""

import aerospike_store

GIB = 1024**3
STORAGE_HOSTS = 3
SERVER_CPUS = 16
# Every store gets 120 GiB over the fleet. A disk store has it on the three
# storage servers; TideHunter's coordinator counts 20 GiB of it.
SERVER_MEMORY_MIB = 40 * 1024
TIDEHUNTER_OWNER_MEMORY_MIB = 33 * 1024
TIDEHUNTER_COORDINATOR_MEMORY_MIB = 20 * 1024
KEY_BYTES = 32
TRIAL_DATA_BYTES = 360_000_000_000
# A fill slower than this would not fit the reservation.
MIN_FILL_KEYS_PER_SECOND = 100_000
FILL_CALLERS = 64
CELL_SECONDS = 60
LONG_OVERWRITE_SECONDS = 1800

# Kvrocks 2.17 sizes its caches and buffers in MiB.
_KVROCKS = {
    # Measured 16, 32, 64 before the 4 KiB matrix: 89k, 96k, 105k calls/s (geometric
    # mean of the sweep cells).
    "workers": "64",
    "rocksdb.block_cache_size": str(SERVER_MEMORY_MIB // 3),
    "rocksdb.max_background_jobs": "8",
    "rocksdb.write_buffer_size": "256",
    "rocksdb.max_write_buffer_number": "6",
    "rocksdb.write_options.sync": "no",
    "rocksdb.write_options.disable_wal": "no",
    "rocksdb.disable_auto_compactions": "no",
    "rocksdb.enable_blob_files": "no",
}
_KVROCKS_BLOB = {
    **_KVROCKS,
    "rocksdb.enable_blob_files": "yes",
    "rocksdb.min_blob_size": "4096",
    "rocksdb.enable_blob_garbage_collection": "yes",
    "rocksdb.blob_garbage_collection_age_cutoff": "25",
}
# TiKV's thread pools stay at their defaults. The keys are the paths of
# `GET /config`; sizes are written as TiKV prints them.
# `min-blob-size`: the default is 32 KiB; the maker advises a smaller one for
# point reads and writes without scans
# (https://docs.pingcap.com/tidb/v8.5/tikv-configuration-file). The limit is
# inclusive, so 1,024 B values are in blob files (seen on a running server);
# 256 B values stay in the LSM tree.
_TIKV = {
    "storage.block-cache.capacity": "16GiB",
    "rocksdb.titan.enabled": True,
    "rocksdb.defaultcf.titan.min-blob-size": "1KiB",
    "raft-engine.enable": True,
}

# Garnet 2.2.15: the log of values spills to the SSD, the index stays in memory,
# the append-only file is committed at once and no reply waits for the commit.
_GARNET = {
    # Log, index and read cache outside the GC heap, whose limit is 75% of the
    # container's memory: 24g+4g+4g+1g do not fit.
    "--use-native-allocator": None,
    "--cluster": None,
    "--storage-tier": None,
    "--memory": "24g",
    "--index": "4g",
    "--segment": "1g",
    "--readcache": None,
    "--readcache-memory": "4g",
    "--aof": None,
    "--aof-commit-freq": "0",
    "--aof-memory": "1g",
    # Garnet refuses an append-only page smaller than two log pages.
    "--page": "32m",
    "--aof-page-size": "64m",
    # The maker's default, no compaction: with "Lookup" a read returned a live
    # key as missing (microsoft/garnet#2510, open, in 2.2.15). The log only grows.
    "--compaction-type": "None",
}
# Valkey 9.0.7, everything in memory: no eviction, no snapshot and no rewrite of
# the append-only file, both of which would fork and could swap.
# 87.9M keys of 4 KiB over three servers cost 5,207 bytes each (measured), so
# 142 GiB of data per server; 85% of this limit holds them.
VALKEY_MEMORY_MIB = 170 * 1024
_VALKEY = {
    "maxmemory": str(VALKEY_MEMORY_MIB * 1024**2),
    "maxmemory-policy": "noeviction",
    "appendonly": "yes",
    "appendfsync": "everysec",
    "auto-aof-rewrite-percentage": "0",
    "save": "",
    # One thread: with I/O threads the main thread of Valkey 9.0.7 spun for good
    # under 64 RDMA connections (reproduced on RoCE with valkey-benchmark, with
    # and without the append-only file), and RDMA I/O is not threaded anyway.
    "io-threads": "1",
    # Events that took longer are kept for `LATENCY DOCTOR` after a failure.
    "latency-monitor-threshold": "100",
}


# name -> store. `chart` says which write chart a store may join: "memory"
# replies before a sync, "synced" waits for its log.
# A store's own `fill_floor` (keys per second) and `case_seconds` replace these.
# At 45,000 keys/s the fill takes 33 minutes: TiKV, run last, still fits the
# window.
STORE_CASE_SECONDS = 2700

# For the captions, per store: whether one batched write is atomic, and what
# holds a write when its reply leaves.
_PAGE_CACHE = "the operating system's page cache"
# Weaker than a page cache: a crash of the server process alone can lose it.
_PROCESS_MEMORY = "the server process's own memory"

# The paper's large table and index settings, for both TideHunter arms. One rule
# for every key count: 131,072 cells of one mutex each, as in the paper's runs
# (87.9M keys at 4 KiB are 671 keys a cell, 250M keys at 256 B are 1,907). The
# snapshot every 8 GiB of values, which unloads cells dirtier than 7.5 GiB,
# writes the index inside each timed cell.
ENGINE = {"mutexes": 131072, "cells_per_mutex": 1, "flushers": 8, "max_dirty_keys": 1024,
          "snapshot_written_bytes": 8 * 1024**3,
          "snapshot_unload_threshold": 15 * 1024**3 // 2}
# What the client reports for it, by the names of its configuration.
ENGINE_READ_BACK = {"mutexes": "keyshape_mutexes", "cells_per_mutex": "keyshape_cells_per_mutex",
                    "flushers": "index_flusher_threads", "max_dirty_keys": "index_max_dirty_keys",
                    "snapshot_written_bytes": "index_snapshot_written_bytes",
                    "snapshot_unload_threshold": "index_snapshot_unload_threshold_bytes"}

STORES = {
    "tidehunter": {
        "atomic_batches": True, "reply_after": _PAGE_CACHE,
        # `live_io_queues` carries the reads: 8 gave 2.2 times 4 on one owner.
        "kind": "tidehunter", "chart": "memory", "settings": {},
        "engine": ENGINE,
        "job": {"owner_wal_geometry": "paper", "live_io_queues": 4, "live_io_queue_size": 128,
                "owner_wal_prewrite": True},
    },
    "kvrocks": {"kind": "kvrocks", "chart": "memory", "settings": _KVROCKS, "blobs": False,
                "atomic_batches": False, "reply_after": _PAGE_CACHE},
    "kvrocks-blob": {"kind": "kvrocks", "chart": "memory", "settings": _KVROCKS_BLOB, "blobs": True, "blob_min": 4096,
                     "atomic_batches": False, "reply_after": _PAGE_CACHE},
    "tikv": {"kind": "tikv", "chart": "synced", "settings": _TIKV, "blobs": True, "blob_min": 1024,
             "atomic_batches": False, "reply_after": "a synced Raft log",
             "fill_floor": 45_000, "case_seconds": 3000},
    "tidehunter-tcp": {
        "atomic_batches": True, "reply_after": _PAGE_CACHE,
        "kind": "tidehunter", "chart": "memory", "settings": {}, "transport": "tcp",
        "engine": ENGINE,
        "job": {"owner_wal_geometry": "paper", "live_io_queues": 4, "live_io_queue_size": 128,
                "owner_wal_prewrite": True},
    },
    # A reference line: one machine, the client and the engine in one process.
    "tidehunter-single": {"kind": "single", "chart": "memory", "settings": {}, "reference": True,
                          "engine": ENGINE,
                          "atomic_batches": True, "reply_after": _PAGE_CACHE},
    # `tier_files` must hold data: the SSD tier is in use.
    "garnet": {"kind": "garnet", "chart": "memory", "settings": _GARNET, "blobs": True,
               "tier_files": "*hlog*", "atomic_batches": False, "reply_after": _PROCESS_MEMORY},
    # Community Edition: the index in memory, records on the SSD.
    "aerospike": {"kind": "aerospike", "chart": "memory", "settings": aerospike_store.SETTINGS,
                  "atomic_batches": False, "reply_after": _PROCESS_MEMORY},
    # A reference in memory: a smaller data set, more memory per server.
    "valkey": {"kind": "valkey", "chart": "memory", "settings": _VALKEY, "reference": True,
               # `appendfsync everysec`: the reply leaves before the append-only
               # file's buffer need have reached the kernel.
               "memory_mib": 205 * 1024, "atomic_batches": False, "reply_after": _PROCESS_MEMORY},
}
TRIAL_STORES = ("tidehunter", "kvrocks", "kvrocks-blob", "tikv")

# How long a call may take before its outcome counts as unknown, which stops the
# cell. No shorter than a stall a server itself allows (a write held back by an
# fsync, a write stall of an LSM tree): a stall then shows in the latency.
CALL_TIMEOUT_MS = 60_000

# The connections each server must have from the client at 64 callers.
MIN_CONNECTIONS = 16
# The threads of each server that serve the clients' requests: the start of
# their names and how many the settings give.
WORKERS = {
    "kvrocks": ("worker", int(_KVROCKS["workers"])),
    "kvrocks-blob": ("worker", int(_KVROCKS["workers"])),
    "tikv": ("grpc-server", 5),
}


def activity_problems(store, rows, judge=True):
    """Why a server is not at work in a cell of 64 callers. `rows` are the
    servers' answers: connections, busy threads by name, share of busy CPU."""
    if not judge:
        return []
    problems = []
    name, count = WORKERS.get(store, (None, 0))
    for index, row in enumerate(rows):
        if row["connections"] is not None and row["connections"] < MIN_CONNECTIONS:
            problems.append(f"server {index + 1} has {row['connections']} connections from the client")
        if name is None:
            continue
        busy = sum(active for thread, (active, _) in row["threads"].items() if thread.startswith(name))
        if busy < (count + 1) // 2 and row["cpu_busy"] < 0.5:
            problems.append(f"server {index + 1}: {busy} of {count} {name} threads are busy while "
                            f"its CPUs are {row['cpu_busy']:.0%} busy")
    return problems

# A Garnet server of 40 GiB is stopped here, before the kernel kills it.
GARNET_STOP_MIB = 39 * 1024
# What a server host may use beside the store's share, page cache included:
# the kernel, the OS and the container runtime.
MEMORY_ALLOWANCE_MIB = 6 * 1024
# How far a store may be over its share before it stops.
MEMORY_TOLERANCE = 0.05
# The load generator's own state per key: what it expects to read back. Where
# the client holds part of the store, this comes on top of the store's share, as
# it does for a server store, whose client is not limited.
ORACLE_BYTES_PER_KEY = 24
# Values this small give each disk store a third of the memory, so that at most
# about half of the data set fits.
SMALL_MEMORY_VALUE_SIZE = 256


def scale_of(store, value_size):
    """The divisor of a store's memory at one value size. Valkey keeps its
    memory: it is the reference that holds everything there."""
    reference = STORES[store]["kind"] == "valkey"
    return 3 if value_size == SMALL_MEMORY_VALUE_SIZE and not reference else 1


# The single machine: the fleet's total less 5 GiB, which does not fit its
# 119.4 GiB of memory.
SINGLE_MEMORY_MIB = 114 * 1024


def memory_plan(store, value_size):
    """The memory of each storage host and of the coordinator, page cache
    included. TideHunter's three owners and coordinator have together what the
    three server stores' containers have. The single-machine reference has that
    total on its one machine."""
    scale = scale_of(store, value_size)
    owner = TIDEHUNTER_OWNER_MEMORY_MIB // scale
    coordinator = TIDEHUNTER_COORDINATOR_MEMORY_MIB // scale
    kind = STORES[store]["kind"]
    if kind == "tidehunter":
        return {"server_memory_mib": owner, "coordinator_memory_mib": coordinator}
    total = STORAGE_HOSTS * owner + coordinator
    if kind == "single":
        single = SINGLE_MEMORY_MIB // scale
        return {"server_memory_mib": single, "coordinator_memory_mib": single}
    server = STORES[store].get("memory_mib", SERVER_MEMORY_MIB) // scale
    return {"server_memory_mib": server, "coordinator_memory_mib": coordinator}


def scaled_settings(store, value_size):
    """The settings that replace the store's own at a smaller memory: its caches
    keep their share of it."""
    if scale_of(store, value_size) == 1:
        return {}
    server = memory_plan(store, value_size)["server_memory_mib"]
    kind = STORES[store]["kind"]
    if kind == "kvrocks":
        return {"rocksdb.block_cache_size": str(server // 3)}
    if kind == "tikv":
        return {"storage.block-cache.capacity": f"{server * 2 // 5}MiB"}
    if kind == "garnet":
        # The maker's rule is 16 bytes of index per key: 1.33 GB for a server's
        # third of the keys of 256 B.
        return {"--memory": "8g", "--index": "2g", "--readcache-memory": "1g", "--aof-memory": "256m"}
    if kind == "aerospike":
        # Per data file.
        return {"namespace.storage-engine.max-write-cache": str(128 * 1024**2)}
    return {}

# Lowest rate, in calls per second, that a correctly set up store reaches in a
# 64-caller cell; far below the published figures of section 10. A rate below it
# means wrong settings.
RATE_FLOORS = {"read": 20_000, "write": 10_000}
# A cell whose callers spend less of their time inside store calls is marked as
# limited by the client; its rate is then a lower bound of the store's.
MIN_SHARE_IN_CALLS = 0.95
# A client busier than this over a cell, across all its CPUs, stops the case.
CLIENT_CPU_SATURATION = 0.9
# Fill rate and traffic are judged this long after the first stored keys.
FILL_REPORT_SECONDS = 120


def limits(test=None, fill_floor=MIN_FILL_KEYS_PER_SECOND, memory_mib=SERVER_MEMORY_MIB):
    """Server limits and stop rules; `test` replaces them in a correctness run."""
    values = {"server_cpus": SERVER_CPUS, "server_memory_mib": memory_mib,
              "rates": RATE_FLOORS, "garnet_stop_mib": GARNET_STOP_MIB, "share_in_calls": MIN_SHARE_IN_CALLS,
              "fill_keys_per_second": fill_floor,
              "fill_report_seconds": FILL_REPORT_SECONDS, "network_proof": True,
              # A cell at least this long records the servers' disk use, this often.
              "long_cell_seconds": 600, "disk_sample_seconds": 60,
              # A failed case keeps its machines this long for the watcher, who
              # ends the wait with the file `release` in the case's directory.
              "evidence_wait_seconds": 300,
              # A store that separates values may not have flushed any yet.
              "blob_wait_seconds": 600,
              # Zero but where the servers share one machine (Aerospike's ports).
              "port_stride": 0,
              # "" reads and sets the machine's memory; "off" leaves it alone (a
              # desktop is shared); a directory holds stand-in files.
              "memory_root": "",
              # How long a store may take to finish compacting after its fill.
              "settle_seconds": 900,
              # The servers' connections and threads are judged this far into the
              # first cell of 64 callers.
              "activity_after_seconds": 20, "activity": True,
              "settings": {}, "wrong_settings": {}}
    unknown = set(test or {}) - set(values)
    if unknown:
        raise ValueError(f"unknown test limits: {sorted(unknown)}")
    values.update(test or {})
    return values


def keys_for(value_size, data_bytes=TRIAL_DATA_BYTES):
    return data_bytes // value_size


def fill_floor(store, value_size):
    """The fill floor in keys per second: the store's 4 KiB floor, and the same
    bytes per second for larger values."""
    floor = STORES[store].get("fill_floor", MIN_FILL_KEYS_PER_SECOND)
    return floor if value_size <= 4096 else floor * 4096 // value_size


def case_seconds(keys, floor, cells):
    """Room for a fill at the floor, every cell, and start and removal."""
    return keys // floor + sum(cell["seconds"] + 30 for cell in cells) + 900


def batch_limits(value_size, cells):
    """TideHunter's admitted batch: the widest one the cells or the fill send."""
    widest = max((cell.get("batch_size") or 1 for cell in cells), default=1)
    widest = max(widest, GROUP_KEYS if value_size == GROUPED_VALUE_SIZE else 32)
    return {"max_operations": widest,
            "max_encoded_bytes": max(3 * 1024**2, (value_size + 2 * KEY_BYTES) * widest + 4096)}


def _cell(operation, callers, seconds=CELL_SECONDS, batch=None):
    mix = {"read": 0, "put": 0, "delete": 0, "missing_read": 0, "get_many": 0, "put_batch": 0}
    if operation == "read":
        mix["read" if batch is None else "get_many"] = 100
    elif operation == "write":
        mix["put" if batch is None else "put_batch"] = 100
    elif operation == "mixed":
        mix.update(read=50, put=50)
    else:
        raise ValueError("unknown operation " + operation)
    name = f"{operation}-c{callers}" + ("" if batch is None else f"-b{batch}")
    if seconds != CELL_SECONDS:
        name += f"-{seconds}s"
    cell = {"name": name, "concurrency": callers, "seconds": seconds, "mix": mix}
    if batch is not None:
        cell["batch_size"] = batch
    return cell


def trial_cells():
    """Reads at 1, 16 and 64 callers, overwrites at 16 and 64, then reads at 64
    at once, while the data just written is not yet sealed."""
    return ([_cell("read", callers) for callers in (1, 16, 64)]
            + [_cell("write", callers) for callers in (16, 64)]
            + [{**_cell("read", 64), "name": "read-c64-after-writes"}])


# TideHunter reads sealed files through a controller of their own, with these
# many I/O queues per owner: the engine's default on RDMA, and half of it. A
# session reads what it wrote itself over the write queues, so each count is
# measured after a reopen.
# 16 since #725, which this branch's engine has.
DEFAULT_ARCHIVE_IO_QUEUES = 16
COMPARED_ARCHIVE_IO_QUEUES = (DEFAULT_ARCHIVE_IO_QUEUES, 4)


def queue_read_cells(queues):
    """The pair that compares archive queue counts: single reads and batches of 16."""
    return [{**cell, "name": f"{cell['name']}-a{queues}"}
            for cell in (_cell("read", 64), _cell("read", 16, batch=16))]


# The values of 4 KiB are filled in put batches of this many consecutive ids,
# so that a group of neighbouring keys was written together: every store's
# data set is this one. Smaller and larger values are filled key by key.
GROUP_KEYS = 64
GROUPED_VALUE_SIZE = 4096


def grouped_cells():
    """A call picks a random group and reads neighbouring keys of it; the random
    batches on the same data are the control."""
    return [{**_cell("read", 16, batch=size), "name": f"read-c16-g{size}", "group": GROUP_KEYS}
            for size in (4, 16, 32, 64)]


# Read once after the writes without a reopen: the data was just written.
RECENT_READ = {**_cell("read", 64), "name": "read-c64-recent"}


def block_cells(value_size):
    """The cells of one value size: the reads first, on the data as filled and
    settled, then what writes."""
    if value_size > 4096:
        return [_cell("read", 16), _cell("read", 16, batch=16),
                _cell("write", 16), _cell("write", 16, batch=16)]
    sizes = (4, 16, 32, 64)
    cells = ([_cell("read", callers) for callers in (1, 16, 32, 64)]
             + [_cell("read", 16, batch=size) for size in sizes]
             + (grouped_cells() if value_size == GROUPED_VALUE_SIZE else [])
             + [_cell(op, callers) for op in ("write", "mixed") for callers in (1, 16, 32, 64)]
             + [_cell("write", 16, batch=size) for size in sizes])
    if value_size == 4096:
        cells.append(_cell("write", 64, LONG_OVERWRITE_SECONDS))
    return cells


def kvrocks_config(settings, address):
    lines = [f"bind {address}", "port 6379", "dir /data", "cluster-enabled yes",
             "persist-cluster-nodes-enabled yes"]
    lines += [f"{key} {value}" for key, value in settings.items()]
    return "\n".join(lines) + "\n"


def tikv_config(settings):
    """The TOML of one TiKV store: the wanted paths and nothing else."""
    tables = {}
    for path, value in settings.items():
        table, _, key = path.rpartition(".")
        text = (("true" if value else "false") if isinstance(value, bool)
                else str(value) if isinstance(value, int) else f'"{value}"')
        tables.setdefault(table, []).append(f"{key} = {text}")
    tables.setdefault("raft-engine", []).append('dir = "/data/raft-engine"')
    return "".join(f"[{table}]\n" + "\n".join(lines) + "\n" for table, lines in sorted(tables.items()))


def lookup(document, path):
    for key in path.split("."):
        if not isinstance(document, dict) or key not in document:
            return None
        document = document[key]
    return document


def garnet_flags(command, planned):
    """The planned flags as a server command line has them; a flag without a
    value reads as None when present and as "absent" when not."""
    found = {}
    for flag, value in planned.items():
        if flag not in command:
            found[flag] = "absent"
        else:
            found[flag] = None if value is None else command[command.index(flag) + 1]
    return found


def engine_differences(planned, configuration):
    """Where the shape and index settings the client says it runs differ from
    the plan; empty means equal."""
    return [f"{name}: planned {planned[key]}, running {configuration.get(name)}"
            for key, name in ENGINE_READ_BACK.items() if configuration.get(name) != planned[key]]


def differences(kind, planned, observed):
    """The settings of one server that differ from the plan; empty means equal.

    `observed` is `CONFIG GET` of a Kvrocks server (name to string) or the
    `/config` document of a TiKV server.
    """
    wrong = []
    for key, wanted in planned.items():
        got = lookup(observed, key) if kind == "tikv" else observed.get(key)
        if got != wanted:
            wrong.append(f"{key}: planned {wanted!r}, running {got!r}")
    return wrong


def separates_values(store, value_size):
    """Whether this store writes values of this size outside its index; None
    where blob files are not looked at."""
    blobs = STORES[store].get("blobs")
    return blobs and value_size >= STORES[store].get("blob_min", 0)


def blob_problem(store, blob_bytes_per_server, value_size):
    """Blob files must hold data exactly where the store separates values."""
    separates = separates_values(store, value_size)
    if separates is None:
        return None
    if separates and not all(size > 0 for size in blob_bytes_per_server):
        return f"{store}: a storage server holds no blob file: {blob_bytes_per_server}"
    if not separates and any(blob_bytes_per_server):
        return f"{store}: blob files exist with blob files off: {blob_bytes_per_server}"
    return None


def client_limited(cell, floors):
    """The share of the callers' time inside store calls when it is too low to
    read the cell's rate as the store's, else None."""
    if not cell.get("exposure_ns"):
        return None
    share = time_inside_calls(cell)
    return share if share < floors["share_in_calls"] else None


def cell_problems(cell, floors):
    """Why the result of one `cells.json` entry must stop the store, if it must:
    a failed call or a saturated client (`floors["client_cpus"]` CPUs in all)."""
    problems = []
    name = cell["name"]
    if cell.get("error"):
        problems.append(f"{name}: {cell['error']}")
    for field in ("errors_or_wrong_values", "timeouts_or_unknown_mutations", "rejected"):
        if cell.get(field):
            problems.append(f"{name}: {field} = {cell[field]}")
    if not cell.get("exposure_ns"):
        return problems
    used = client_cores(cell)
    if used is None:
        problems.append(f"{name}: no client CPU record")
    elif used >= CLIENT_CPU_SATURATION * floors["client_cpus"]:
        problems.append(f"{name}: the client uses {used:.1f} of {floors['client_cpus']} CPUs")
    return problems


def below_floor(cell, floors):
    """The rate of a cell of 64 single calls when it is under the floor, a mark
    that the store may be set up wrong; else None."""
    mix = cell["mix"]
    if not cell.get("exposure_ns") or cell["concurrency"] != 64 or mix["get_many"] or mix["put_batch"]:
        return None
    rate = cell["succeeded"] * 1e9 / cell["exposure_ns"]
    floor = floors["rates"].get(cell["name"].split("-")[0])
    return rate if floor is not None and rate < floor else None


def time_inside_calls(cell):
    """The share of the callers' time spent inside store calls."""
    spent = 0
    for operation, field in (("read", "read"), ("put", "put"), ("get_many", "get_many"),
                             ("put_batch", "put_batch")):
        if cell["mix"][field]:
            api = cell["distributions"][f"{operation}.api.success"]
            spent += api["mean_ns"] * api["count"]
    return spent / (cell["exposure_ns"] * cell["concurrency"])


def client_cores(cell):
    """CPUs the client process used during the cell, or None without a record."""
    record = cell.get("client_cpu") or {}
    ticks = (record.get("process") or {}).get("cpu_ticks")
    if ticks is None:
        return None
    return ticks / record["clock_ticks_per_second"] / (cell["exposure_ns"] / 1e9)
