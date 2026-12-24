"""The plan of the store comparison as data: stores, settings, cells and stop rules.

Settings are stated once, here. The server files are generated from them and the
values read back from the running servers are compared with them.
"""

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
    "workers": "16",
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
    # The tree holds only keys and blob references: smaller files and levels.
    "rocksdb.target_file_size_base": "32",
}
# TiKV's thread pools stay at their defaults. The keys are the paths of
# `GET /config`; sizes are written as TiKV prints them.
_TIKV = {
    "storage.block-cache.capacity": "16GiB",
    "rocksdb.titan.enabled": True,
    "rocksdb.defaultcf.titan.min-blob-size": "1KiB",
    "raft-engine.enable": True,
}

# name -> store. `chart` says which write chart a store may join: "memory"
# replies before a sync, "synced" waits for its log.
# A store's own `fill_floor` (keys per second) and `case_seconds` replace these.
# At 45,000 keys/s the fill takes 33 minutes: TiKV, run last, still fits the
# window.
STORE_CASE_SECONDS = 2700

STORES = {
    "tidehunter": {
        # `live_io_queues` carries the reads: 8 gave 2.2 times 4 on one owner.
        "kind": "tidehunter", "chart": "memory", "settings": {},
        "job": {"owner_wal_geometry": "paper", "live_io_queues": 4, "live_io_queue_size": 128},
    },
    "kvrocks": {"kind": "kvrocks", "chart": "memory", "settings": _KVROCKS, "blobs": False},
    "kvrocks-blob": {"kind": "kvrocks", "chart": "memory", "settings": _KVROCKS_BLOB, "blobs": True},
    "tikv": {"kind": "tikv", "chart": "synced", "settings": _TIKV, "blobs": True,
             "fill_floor": 45_000, "case_seconds": 3000},
}
TRIAL_STORES = ("tidehunter", "kvrocks", "kvrocks-blob", "tikv")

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


def limits(test=None, fill_floor=MIN_FILL_KEYS_PER_SECOND):
    """Server limits and stop rules; `test` replaces them in a correctness run."""
    values = {"server_cpus": SERVER_CPUS, "server_memory_mib": SERVER_MEMORY_MIB,
              "rates": RATE_FLOORS, "share_in_calls": MIN_SHARE_IN_CALLS,
              "fill_keys_per_second": fill_floor,
              "fill_report_seconds": FILL_REPORT_SECONDS, "network_proof": True,
              "settings": {}, "wrong_settings": {}}
    unknown = set(test or {}) - set(values)
    if unknown:
        raise ValueError(f"unknown test limits: {sorted(unknown)}")
    values.update(test or {})
    return values


def keys_for(value_size, data_bytes=TRIAL_DATA_BYTES):
    return data_bytes // value_size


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
    """Reads at 1, 16 and 64 callers, overwrites at 16 and 64."""
    return ([_cell("read", callers) for callers in (1, 16, 64)]
            + [_cell("write", callers) for callers in (16, 64)])


# TideHunter reads the filled, overwritten data once more with this many I/O
# queues per owner, after a reopen. The queues carry reads and writes alike.
REREAD_IO_QUEUES = 8


def queue_read_cells(queues):
    """The pair that compares queue counts: single reads and batches of 16."""
    return [{**cell, "name": f"{cell['name']}-q{queues}"}
            for cell in (_cell("read", 64), _cell("read", 16, batch=16))]


def block_cells(value_size):
    """The cells of one value size after the trial (plan section 12)."""
    if value_size != 4096:
        return ([_cell(op, 16) for op in ("read", "write")]
                + [_cell(op, 16, batch=16) for op in ("read", "write")])
    cells = [_cell(op, callers) for op in ("read", "write", "mixed") for callers in (1, 16, 32, 64)]
    cells += [_cell(op, 16, batch=size) for op in ("read", "write") for size in (4, 16, 32, 64)]
    return cells + [_cell("write", 64, LONG_OVERWRITE_SECONDS)]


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
        text = ("true" if value else "false") if isinstance(value, bool) else f'"{value}"'
        tables.setdefault(table, []).append(f"{key} = {text}")
    tables.setdefault("raft-engine", []).append('dir = "/data/raft-engine"')
    return "".join(f"[{table}]\n" + "\n".join(lines) + "\n" for table, lines in sorted(tables.items()))


def lookup(document, path):
    for key in path.split("."):
        if not isinstance(document, dict) or key not in document:
            return None
        document = document[key]
    return document


def differences(kind, planned, observed):
    """The settings of one server that differ from the plan; empty means equal.

    `observed` is `CONFIG GET` of a Kvrocks server (name to string) or the
    `/config` document of a TiKV server.
    """
    wrong = []
    for key, wanted in planned.items():
        got = observed.get(key) if kind == "kvrocks" else lookup(observed, key)
        if got != wanted:
            wrong.append(f"{key}: planned {wanted!r}, running {got!r}")
    return wrong


def blob_problem(store, blob_bytes_per_server):
    """Blob files must hold data exactly in the stores that separate values."""
    separates = STORES[store].get("blobs")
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
    a failed call, a rate below the floor, or a saturated client
    (`floors["client_cpus"]` CPUs in all)."""
    problems = []
    name = cell["name"]
    if cell.get("error"):
        problems.append(f"{name}: {cell['error']}")
    for field in ("errors_or_wrong_values", "timeouts_or_unknown_mutations", "rejected"):
        if cell.get(field):
            problems.append(f"{name}: {field} = {cell[field]}")
    if not cell.get("exposure_ns"):
        return problems
    mix = cell["mix"]
    batched = mix["get_many"] or mix["put_batch"]
    if cell["concurrency"] == 64 and not batched:
        rate = cell["succeeded"] * 1e9 / cell["exposure_ns"]
        floor = floors["rates"].get(name.split("-")[0])
        if floor is not None and rate < floor:
            problems.append(f"{name}: {rate:.0f} calls/s is below the floor of {floor}")
    used = client_cores(cell)
    if used is None:
        problems.append(f"{name}: no client CPU record")
    elif used >= CLIENT_CPU_SATURATION * floors["client_cpus"]:
        problems.append(f"{name}: the client uses {used:.1f} of {floors['client_cpus']} CPUs")
    return problems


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
