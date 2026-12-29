"""The full store comparison as data: value sizes, stores, cells, fleets and cost.

    python3 store_matrix.py            prints the case list and the cost table
"""
import re
import store_trial
import store_trial_max
import store_trial_sui

REPEATS = 3
MEASURED_STORES = ("tidehunter", "tidehunter-tcp", "kvrocks", "kvrocks-blob", "tikv",
                   "aerospike", "garnet", "valkey", "tidehunter-single")
# Data bytes per value size (plan section 10): 256 B fits in memory.
DATA_BYTES = {256: 64_000_000_000, 1024: 360_000_000_000, 4096: 360_000_000_000,
              16384: 360_000_000_000, 65536: 240_000_000_000}
# Kvrocks separates values from 4 KiB (`min_blob_size`).
BLOB_FROM = 4096
# The share of `maxmemory` the Valkey data set may fill, so that no write meets
# the limit: no eviction and no swap.
VALKEY_FILL = 0.85
# Per key beside the value: the object, the dictionary entry and the key.
VALKEY_KEY_OVERHEAD = 128
# Assumed fill rates in keys per second at 4 KiB, for the time table only.
# Measured at 4 KiB in the trial of 25 December (one connection per server for
# the Redis protocol stores: pooled clients should fill faster).
ASSUMED_FILL = {"tidehunter": 230_000, "tidehunter-tcp": 230_000, "tidehunter-single": 230_000,
                "kvrocks": 135_000, "kvrocks-blob": 135_000, "tikv": 80_000}
ASSUMED_FILL_OTHER = 100_000
# Keys per second of the read-back after a reopen; TiKV's is its trial rate, the
# others' an assumption.
VERIFY_RATES = {"tikv": 115_000}
VERIFY_RATE = 200_000
# Start and removal of one store, beside its fill and cells.
CASE_OVERHEAD_SECONDS = 600
CELL_GAP_SECONDS = 10
VM_USD_PER_HOUR = 3.287109973
CEILING_FACTOR = 14500 / 11834
# A fleet starts in about a quarter of an hour and keeps a quarter to export.
FLEET_OVERHEAD_SECONDS = 1800
MAX_FLEET_HOURS = 6
# The single-node line runs on one machine. Its fleets have a second one all the
# same: a fleet is admitted on a proof between two hosts, and the one-host route
# belongs to the native twin with its own pinned image receipt.
FLEET_VMS = {"single": 2}


def jemalloc_class(size):
    """The bytes jemalloc hands out for a request: four classes per doubling."""
    if size <= 128:
        return max(8, -(-size // 16) * 16)
    step = 1 << ((size - 1).bit_length() - 3)
    return -(-size // step) * step


# 1 KiB: every key of the other stores needs more than the usual limit. A key
# takes 1,360 B measured, 149 GiB a server, 85% of this limit.
VALKEY_1K_MEMORY_MIB = 176 * 1024


def valkey_keys(value_size):
    """The key count of every store, refused where three Valkey servers do not
    hold it safely: every store loads the same data."""
    keys = store_trial.keys_for(value_size, DATA_BYTES[value_size])
    if value_size == 1024:
        per_key, memory_mib = 1360, VALKEY_1K_MEMORY_MIB
    else:
        per_key = jemalloc_class(value_size + 8) + VALKEY_KEY_OVERHEAD
        memory_mib = store_trial.VALKEY_MEMORY_MIB
    if keys * per_key > store_trial.STORAGE_HOSTS * memory_mib * 1024**2 * VALKEY_FILL:
        raise ValueError(f"Valkey does not hold {keys} keys of {value_size} B in "
                         f"{memory_mib} MiB a server")
    return keys


def keys_of(store, value_size):
    if store == "valkey":
        return valkey_keys(value_size)
    return store_trial.keys_for(value_size, DATA_BYTES[value_size])


def stores_of(value_size):
    return tuple(store for store in MEASURED_STORES
                 if (store != "kvrocks-blob" or value_size >= BLOB_FROM)
                 # The transport comparison is made at one size.
                 and (store != "tidehunter-tcp" or value_size == 4096))


def cells_of(value_size, store):
    """Every cell `REPEATS` times, then, at 4 KiB, the long overwrite once."""
    # Every store runs the write batches; `atomic_batches` marks which are atomic.
    # All repeats of the reads come before the first write.
    block = store_trial.block_cells(value_size)
    short = [cell for cell in block if cell["seconds"] < store_trial.LONG_OVERWRITE_SECONDS]
    reads = [cell for cell in short if not (cell["mix"]["put"] or cell["mix"]["put_batch"])]
    writes = [cell for cell in short if cell not in reads]

    def repeated(cells):
        return [{**cell, "name": f"{cell['name']}-r{repeat}"}
                for repeat in range(1, REPEATS + 1) for cell in cells]

    return (repeated(reads) + repeated(writes) + [store_trial.RECENT_READ]
            + [cell for cell in block if cell not in short])


def jobs(selection, value_size, stores=None):
    """The cases of one value size. A store without an adapter yet is left out."""
    import store_trial_case
    return [store_trial_case.reopened(store_trial_case.make_job(
                selection, f"C{value_size}-{store}", store, value_size,
                keys_of(store, value_size), cells_of(value_size, store)))
            for store in (stores or stores_of(value_size)) if store in store_trial.STORES]


# Fleets outside the packed matrix.
def _memory():
    """TideHunter over RDMA with everything in the owners' page cache: every
    read repeat first, then more archive queues, the writes last, so that no
    read follows data that pushed values out of the cache."""
    cell = store_trial._cell
    reads = ([cell("read", callers) for callers in (1, 16, 32, 64)]
             + [cell("read", 16, batch=size) for size in (4, 16, 64)])
    reads = [{**found, "name": f"{found['name']}-r{repeat}"}
             for repeat in range(1, REPEATS + 1) for found in reads]
    faster = [{**found, "name": f"{found['name']}-a{MEMORY_QUEUES}-r{repeat}"}
              for repeat in range(1, REPEATS + 1)
              for found in (cell("read", 64), cell("read", 16, batch=16), cell("read", 16, batch=64))]
    faster += [cell("write", callers) for callers in (1, 16, 64)]
    # Time for a block-device read benchmark of the archive namespaces, run
    # beside the client from outside: its own data is filled and cached.
    idle = {**cell("read", 1, 360), "name": "fio-window-not-measured"}
    return ("memory", "tidehunter", MEMORY_KEYS, [idle] + reads, {}, faster)


def _memory_kvrocks():
    """The memory-only rows, then Kvrocks without blob files again with the
    leaner client."""
    return (_memory(),
            ("kvrocks", "kvrocks", keys_of("kvrocks", 4096), cells_of(4096, "kvrocks"),
             {"worker_sweep": list(KVROCKS_WORKERS)}, ()))


# The memory-only rows: 60 GB, 20 GB per owner, stays in the owners' page cache.
MEMORY_KEYS = 15_000_000
MEMORY_QUEUES = 16
RELOCATION_INTERVAL_SECONDS = 10  # a pass reclaims about a file per owner


# A worker of Kvrocks blocks in its device read and its connections wait for it,
# so the worker count is measured before the matrix runs with the best one.
KVROCKS_WORKERS = (16, 32, 64)


def _sweep(job):
    """The reread of each worker count, then the job's own with the best."""
    cell = store_trial._cell
    cells = ([cell("read", 64, 30), cell("read", 16, 30, batch=64)] if job.get("short_sweep") else
             [cell("read", 16), cell("read", 64), cell("read", 16, batch=16), cell("write", 64),
              cell("mixed", 64)])
    swept = [{"archive_io_queues": None, "queues": f"w{count}", "server_config": {"workers": count},
              "cells": [{**found, "name": f"{found['name']}-w{count}"} for found in cells]}
             for count in job["worker_sweep"]]
    job["rereads"][-1]["server_config"] = "best-workers"
    job["rereads"][:0] = swept
    floor = job["fill_floor_keys_per_second"]
    job["case_limit_seconds"] += len(swept) * (store_trial.case_seconds(job["keys"], floor, cells))


def _each(cells):
    return [{**found, "name": f"{found['name']}-r{repeat}"}
            for repeat in range(1, REPEATS + 1) for found in cells]


# Aerospike's `service-threads`: its default of 80 (5 per processor) against the
# least it advises for SSD (3 per processor) and twice the default. A read holds
# a thread while it reads the device; the matrix runs with the best count.
AEROSPIKE_THREADS = ("48", "80", "160")


def _thread_sweep(job):
    """A short reread of each thread count, then the job's own with the best:
    the highest geometric mean of the sweep's rates."""
    cell = store_trial._cell
    cells = [cell("read", 64, 30), cell("read", 16, 30, batch=16)]
    swept = [{"archive_io_queues": None, "queues": f"t{count}", "variant": f"t{count}",
              "server_settings": {"service.service-threads": count},
              "cells": [{**found, "name": f"{found['name']}-t{count}"} for found in cells]}
             for count in job["thread_sweep"]]
    job["rereads"][-1]["server_settings"] = "best-variant"
    job["rereads"][:0] = swept
    floor = job["fill_floor_keys_per_second"]
    job["case_limit_seconds"] += len(swept) * (store_trial.case_seconds(job["keys"], floor, cells))


def _aerospike():
    """The matrix of Aerospike at 4 KiB behind a sweep of its service threads."""
    return (("aerospike", "aerospike", keys_of("aerospike", 4096), cells_of(4096, "aerospike"),
             {"thread_sweep": list(AEROSPIKE_THREADS)}, ()),)


def _reloc_tcp():
    """TideHunter over RDMA: the long overwrite with relocation beside it and
    the read after it. The fleet's name is from the TCP case it began with,
    which is left out: why its fill stops a fleet is not known."""
    cell = store_trial._cell
    # The reads and the short writes over settled data are measured: only the
    # long overwrite and the read after it are left.
    writes = [cell("write", 64, store_trial.LONG_OVERWRITE_SECONDS), cell("read", 64)]
    relocation = {"relocation": {"interval_seconds": RELOCATION_INTERVAL_SECONDS,
                                 "after_cells": 0}}
    return (("relocation", "tidehunter", keys_of("tidehunter", 4096), writes, relocation, ()),)


def _matrix_in_one_session(label, store, long_last=False):
    """TideHunter's whole 4 KiB matrix in one session: the reads, the first
    round of the writes, the long overwrite (early, so that a late failure
    loses little), the other rounds and the recent read. With `long_last` the
    order of the other stores' rows: every round, the recent read, then the long
    overwrite. Relocation runs beside everything that writes, at the engine's 5
    percent."""
    cells = cells_of(4096, store)
    reads = [found for found in cells if found is not store_trial.RECENT_READ
             and not (found["mix"]["put"] or found["mix"]["put_batch"])]
    long = [found for found in cells if found["seconds"] >= store_trial.LONG_OVERWRITE_SECONDS]
    writes = [found for found in cells if found not in reads and found not in long
              and found is not store_trial.RECENT_READ]
    first = [found for found in writes if found["name"].endswith("-r1")]
    ordered = (reads + writes + [store_trial.RECENT_READ] + long if long_last else
               reads + first + long + [found for found in writes if found not in first]
               + [store_trial.RECENT_READ])
    relocation = {"relocation": {"interval_seconds": RELOCATION_INTERVAL_SECONDS,
                                 "after_cells": len(reads)}}
    return (label, store, keys_of(store, 4096), ordered, relocation, ())


def _tidehunter_main():
    """Over RDMA, and a last session that overwrites once more with relocation
    free to reclaim all it can."""
    label, store, keys, cells, extra, more = _matrix_in_one_session("tidehunter-main", "tidehunter")
    return ((label, store, keys, cells, {**extra, "reclaim_last": 100}, more),)


def _tidehunter_tcp():
    """The same matrix over NVMe/TCP on the image's qdisc, the initiator's work
    queue unbound, and its reads again with `fq` on the owners."""
    label, store, keys, cells, extra, more = _matrix_in_one_session("tidehunter-tcp-main",
                                                                   "tidehunter-tcp", long_last=True)
    reads = [found["name"] for found in cells
             if re.fullmatch(r"read-c64-r\d+|read-c16-[bg]\d+-r\d+", found["name"])]
    return ((label, store, keys, cells,
             {**extra, "client_link": {"nvme_tcp_wq_unbound": True}, "fq_reads": reads,
              "queue_sweep": list(QUEUE_SWEEP)}, more),)


# The memory of a Valkey server's container: owner processes and page cache.
PAGE_CACHE_OWNER_MIB = store_trial.STORES["valkey"]["memory_mib"]


def _tidehunter_memory():
    """TideHunter's reads of a data set wholly in the owners' page cache, on
    Valkey's servers with its memory: grouped batches, then random batches, then
    single reads, and the largest batch of each and c64 once more with more
    archive queues. No write and no relocation."""
    cells = [found for found in cells_of(4096, "tidehunter")
             if found is not store_trial.RECENT_READ
             and not (found["mix"]["put"] or found["mix"]["put_batch"])
             and found["seconds"] < store_trial.LONG_OVERWRITE_SECONDS]
    kinds = ("-g", "-b", "")
    cells.sort(key=lambda found: next(rank for rank, kind in enumerate(kinds)
                                      if re.search(rf"^read-c\d+{kind}\d*-r\d+$", found["name"])))
    # Once more only where more queues than every session's default would run.
    more = [{**found, "name": found["name"].replace("-r", f"-a{MEMORY_QUEUES}-r")}
            for found in cells if re.fullmatch(r"(read-c16-g64|read-c16-b64|read-c64)-r\d+",
                                               found["name"])
            and MEMORY_QUEUES != store_trial.DEFAULT_ARCHIVE_IO_QUEUES]
    return (("tidehunter-memory", "tidehunter", keys_of("tidehunter", 4096), cells,
             {"server_memory_mib": PAGE_CACHE_OWNER_MIB, "prove_resident": True,
              "put_stages": True}, more),)


# The callers of the put-stage sessions, each with the stride of the client's
# write timeline: it keeps the first 4096 puts it samples, and each stride
# spreads them over the whole window at the rate z4m machines reach (about
# 16k, 182k and 384k puts a second).
PUT_STAGE_STRIDES = {1: 128, 16: 1536, 64: 3072}


# Writes the client may have under way to one owner, each arm a reopened
# session on the same data: the engine's 2 first and last, 4 and 8 between.
WINDOW_ARMS = (("w2a", 2), ("w4", 4), ("w8", 8), ("w2b", 2))
# The client's byte budget in every arm: 8 writes of 4 MiB and more do not fit
# 16 MiB.
WINDOW_INFLIGHT_BYTES = 17 * 1024**2
# Two long overwrites at the engine's window, each after a reopen, under the
# client memory of the main row's long cell (L: 8 GiB of the reserved huge
# pages given back, 30 GiB) and with all of them given back (H).
WINDOW_MEMORY_SECONDS = 600
WINDOW_MEMORY_ARMS = (("L", {"release_mib": 8 * 1024, "limit_mib": 30 * 1024}), ("H", {}))
# Reads with 8, 16 and again 8 archive queues (64 deep), first, on the data as
# filled.
WINDOW_READ_ARMS = (("q8a", 8), ("q16", 16), ("q8b", 8))


def _tidehunter_window():
    """Short write cells of TideHunter over RDMA under each write window."""
    return (("tidehunter-window", "tidehunter", keys_of("tidehunter", 4096),
             [store_trial.RECENT_READ], {"window_steps": True}, ()),)


def _tidehunter_window_writes():
    """`tidehunter-window` without its read arms, which its first run finished."""
    return (("tidehunter-window-2", "tidehunter", keys_of("tidehunter", 4096),
             [store_trial.RECENT_READ], {"window_steps": True, "no_read_arms": True}, ()),)


# The window of the final TideHunter rows, picked in `max-tidehunter` before its
# matrix: the engine's 2 as the base and three arms (16 writes of 4 MiB do not
# fit the engine's 64 MiB of page writes), each three times in rotated order,
# with one byte budget for all.
WINDOW_PICK_ARMS = (2, 4, 8, 15)
WINDOW_PICK_BYTES = 32 * 1024**2


def window_pick_sessions():
    """Bare reopens without relocation, short write cells; the arm's first
    session also writes with 256 callers. `store_trial_case.window_choice`
    reads them."""
    cell = store_trial._cell
    cells = [cell("write", 16, 30), cell("write", 64, 30), cell("write", 16, 30, batch=16)]
    sessions = []
    for repeat in range(1, 4):
        order = WINDOW_PICK_ARMS[repeat - 1:] + WINDOW_PICK_ARMS[:repeat - 1]
        for window in order:
            own = cells + ([cell("write", 256, 30)] if repeat == 1 else [])
            sessions.append({
                "archive_io_queues": None, "queues": f"win{window}-{repeat}", "relocation": None,
                "unverified": True, "window_arm": window,
                "remote_overrides": {"target_inflight": window,
                                     "live_nvme": {"max_inflight_bytes": WINDOW_PICK_BYTES}},
                "cells": [{**found, "name": f"{found['name']}-win{window}-r{repeat}"}
                          for found in own]})
    return sessions


# Over TCP the engine takes 4 read queues per server, and the other stores have a
# connection per caller: `tidehunter-tcp` tries these before its matrix.
QUEUE_SWEEP = (4, 8, 16)


def _queue_sweep(job):
    """Before the sessions so far, one reopened session per count in
    `job["queue_sweep"]` with reads of the settled fill; every session after
    them runs with the picked count (`store_trial_case.queue_choice`)."""
    cell = store_trial._cell
    reads = [cell("read", 64, 30), cell("read", 16, 30, batch=16), cell("read", 16, 30, batch=64)]
    arms = [{"archive_io_queues": count, "queues": f"sweep{count}", "queue_arm": count,
             "relocation": None,
             "cells": [{**found, "name": f"{found['name']}-q{count}-r{repeat}"}
                       for repeat in (1, 2) for found in reads]}
            for count in job["queue_sweep"]]
    job["rereads"] = arms + [{**again, "queue_pick": True} for again in job["rereads"]]
    job["case_limit_seconds"] += sum(
        store_trial.case_seconds(job["keys"], job["fill_floor_keys_per_second"], arm["cells"])
        for arm in arms)


def _put_stage_sessions(job):
    """After every session, one per caller count that only writes, with the
    client's write timeline armed: where a single put loses its time. No
    read-back: its cells are a diagnostic, not rows."""
    cell = store_trial._cell
    for callers, stride in PUT_STAGE_STRIDES.items():
        found = cell("write", callers, 30)
        cells = [{**found, "name": f"{found['name']}-timeline"}]
        job["rereads"].append({
            "archive_io_queues": None, "queues": f"timeline{callers}", "relocation": None,
            "unverified": True,
            "diagnostics": {"write_timeline_limit": 4096, "write_timeline_sample_every": stride},
            "cells": cells})
        job["case_limit_seconds"] += store_trial.case_seconds(
            job["keys"], job["fill_floor_keys_per_second"], cells)


def _window_steps(job):
    """One reopened session per arm and per memory cell, relocation on as
    beside the matrix's writes, and a last one whose read-back proves every
    acknowledged value."""
    cell = store_trial._cell
    cells = [cell("write", 16, 60), cell("write", 64, 60), cell("write", 16, 60, batch=16)]
    relocation = {"interval_seconds": RELOCATION_INTERVAL_SECONDS, "after_cells": 0}
    job["rereads"] = [
        {"archive_io_queues": None, "queues": arm, "relocation": relocation,
         "remote_overrides": {"target_inflight": window,
                              "live_nvme": {"max_inflight_bytes": WINDOW_INFLIGHT_BYTES}},
         "cells": [{**found, "name": f"{found['name']}-{arm}"} for found in cells]}
        for arm, window in WINDOW_ARMS]
    long = cell("write", 64, WINDOW_MEMORY_SECONDS)
    job["rereads"] += [
        {**job["rereads"][0], "queues": arm, "client_memory": memory,
         "cells": [{**long, "name": f"{long['name']}-{arm}"}]}
        for arm, memory in WINDOW_MEMORY_ARMS]
    job["rereads"].append({"archive_io_queues": None, "queues": "readback", "relocation": None,
                           "cells": [cell("read", 16, 30)]})
    reads = [cell("read", 1, 30, batch=64), cell("read", 16, 30, batch=16),
             cell("read", 16, 30, batch=64), cell("read", 64, 30)]
    job["rereads"][:0] = [
        {"archive_io_queues": queues, "queues": arm, "relocation": None,
         # What the owners' devices read in each cell.
         "device_reads": True,
         "remote_overrides": {"live_nvme": {"max_inflight_bytes": WINDOW_INFLIGHT_BYTES,
                                            "archive_queue_size": 64}},
         "cells": [{**found, "name": f"{found['name']}-{arm}-r{repeat}"}
                   for repeat in (1, 2) for found in reads]}
        for arm, queues in ([] if job.get("no_read_arms") else WINDOW_READ_ARMS)]
    job["case_limit_seconds"] += sum(
        store_trial.case_seconds(job["keys"], job["fill_floor_keys_per_second"], again["cells"])
        for again in job["rereads"])


def _fq_session(job):
    """A session of its own after the others: the cells `job["fq_reads"]` once
    more with the `fq` qdisc on the servers, named `-fq`, without relocation."""
    every = {found["name"]: found for again in job["rereads"] for found in again["cells"]}
    cells = [{**every[name], "name": f"{name}-fq"} for name in job["fq_reads"]]
    job["rereads"].append({"archive_io_queues": None, "queues": "fq", "relocation": None,
                           "server_link": {"qdisc": "fq"}, "cells": cells})
    job["case_limit_seconds"] += store_trial.case_seconds(
        job["keys"], job["fill_floor_keys_per_second"], cells)


def _reclaim_last(job):
    """A session of its own after the others: the long overwrite with a
    relocation pass allowed to reclaim `job["reclaim_last"]` percent of the log."""
    cells = [{**store_trial._cell("write", 64, store_trial.LONG_OVERWRITE_SECONDS),
              "name": f"write-c64-{store_trial.LONG_OVERWRITE_SECONDS}s-reclaim100"}]
    job["rereads"].append(
        {"archive_io_queues": None, "queues": "reclaim100",
         "options": {"relocation_max_reclaim_pct": job["reclaim_last"]},
         "relocation": {"interval_seconds": RELOCATION_INTERVAL_SECONDS, "after_cells": 0},
         "cells": cells})
    job["case_limit_seconds"] += store_trial.case_seconds(
        job["keys"], job["fill_floor_keys_per_second"], cells)


def _tikv_two():
    """TiKV at 4 KiB driven from two application machines, with the gRPC
    threads the sweep of 26 December found best (`SIZE_SETTINGS`): no sweep and
    no server restart between the fill and the matrix.

    Filled with single puts, not put batches: the run whose full read-back
    passed did so (m05-1406), and three keys of a batch-filled one did not come
    back (mtikv-two-1803; cause open)."""
    return (("tikv-two", "tikv", keys_of("tikv", 4096), cells_of(4096, "tikv"),
             {"clients": 2, "preload_batch": None}, ()),)


# The stores whose single writes were client-limited: one client machine spent
# under 95% of its callers' time inside their calls.
TWO_CLIENT_WRITE_STORES = ("aerospike", "garnet")


def _two_writes(store):
    """The single writes of the matrix at 16 to 64 callers, driven from two
    application machines."""
    def cases():
        cells = [found for found in cells_of(4096, store)
                 if re.fullmatch(r"write-c(16|32|64)-r\d+", found["name"])]
        # Two reads at the end, once more with `fq` on the servers.
        fq = ["read-c64-r1", "read-c16-b64-r1"]
        cells += [found for found in cells_of(4096, store) if found["name"] in fq]
        return ((f"{store}-two", store, keys_of(store, 4096), cells,
                 {"clients": 2, "fq_reads": fq}, ()),)
    return cases


# The two index formats of TideHunter, one data set each.
INDEX_FORMATS = ("header", "uniform-744")


def _index_ab_single():
    """Point and batch reads of single-node TideHunter under each index format,
    over its own fill; no writes."""
    cell = store_trial._cell
    cells = [cell("read", 1), cell("read", 16), cell("read", 64), cell("read", 16, batch=64)]
    cells = [{**found, "name": f"{found['name']}-r{repeat}"}
             for repeat in range(1, REPEATS + 1) for found in cells]
    return tuple((f"index-single-{form}", "tidehunter-single", keys_of("tidehunter-single", 4096),
                  cells, {"engine_override": {"index_format": form}}, ())
                 for form in INDEX_FORMATS)


# The batched reads that run again with 16 reader threads per call.
SINGLE_WIDE_CELLS = ("read-c16-b16", "read-c16-b64", "read-c16-g16", "read-c16-g64")


def _single():
    """Single-node TideHunter at 4 KiB on its own machines."""
    return (("tidehunter-single", "tidehunter-single", keys_of("tidehunter-single", 4096),
             cells_of(4096, "tidehunter-single"), {}, ()),)


def _split_single(job):
    """The reads, some batches again with 16 reader threads per call (not an
    engine API), then the writes with relocation, each in a session of its own.
    The overwrite with relocation free to reclaim all it can is measured on the
    distributed store only."""
    every = job["rereads"][0]["cells"]
    writes = [found for found in every
              if found["mix"]["put"] or found["mix"]["put_batch"]
              or found["name"] == "read-c64-recent"]
    reads = [found for found in every if found not in writes]
    wide = [{**found, "name": found["name"].replace("-r", "-w16-r")} for found in reads
            if found["name"].rsplit("-r", 1)[0] in SINGLE_WIDE_CELLS]
    queues = job["rereads"][0]["queues"]
    job["rereads"] = [
        {**job["rereads"][0], "cells": reads},
        {"archive_io_queues": None, "queues": "w16", "options": {"native_read_width": 16},
         "cells": wide},
        {"archive_io_queues": None, "queues": "writes",
         "relocation": {"interval_seconds": RELOCATION_INTERVAL_SECONDS, "after_cells": 1},
         "cells": writes}]
    job["rereads"][0]["queues"] = queues
    floor = job["fill_floor_keys_per_second"]
    # Two more read-backs.
    job["case_limit_seconds"] += 2 * store_trial.case_seconds(job["keys"], floor, [])


# Two processes per server: the sweep of mvalkey-1248 gave 410k (p2) against 415k
# (p4) and 332k (p1) ops/s over read c64, b16, write c64 and mixed c64, and half
# of p4's connections.
VALKEY_PROCESSES = "2"


def _valkey_cells():
    """Every cell of the 4 KiB matrix; after the read-back, the first round of the
    batched and grouped reads comes first."""
    cells = cells_of(4096, "valkey")
    first = [cell for cell in cells
             if cell["name"].startswith(("read-c16-b", "read-c16-g")) and cell["name"].endswith("-r1")]
    return first + [cell for cell in cells if cell not in first]


def _valkey(backend="valkey_rdma", name="valkey"):
    return ((name, "valkey", keys_of("valkey", 4096), _valkey_cells(),
             {"backend": backend, "settings_override": {"processes": VALKEY_PROCESSES}}, ()),)


def _valkey_tcp():
    """The same matrix over TCP, the network of the other stores."""
    return _valkey("valkey_tcp", "valkey-tcp")


# Fields a fleet of these cases carries beside the matrix's own.
CUSTOM_FLEET_FIELDS = {"valkey": {"storage_machine": "z4m-highmem-32"},
                       "valkey-tcp": {"storage_machine": "z4m-highmem-32"},
                       "tikv-two": {"application_hosts": 2},
                       "single": {"hosts": FLEET_VMS["single"], "owners": 1, "backend": "native"}}
CUSTOM_FLEET_FIELDS.update({f"{store}-two": {"application_hosts": 2}
                            for store in TWO_CLIENT_WRITE_STORES})
CUSTOM_FLEET_FIELDS["index-ab-single"] = CUSTOM_FLEET_FIELDS["single"]


def _kvrocks_4k():
    """Every cell of Kvrocks with blob files, then, on a fill of its own, the
    random and grouped read batches without them."""
    extra = [cell for cell in cells_of(4096, "kvrocks")
             if cell["name"].startswith(("read-c16-b", "read-c16-g"))]
    # 64 workers beat 32 by 10% in the sweep: a short read-only check of more,
    # which leaves the fill untouched.
    check = {"worker_sweep": [64, 96, 128], "short_sweep": True}
    return (("kvrocks-blob", "kvrocks-blob", keys_of("kvrocks-blob", 4096),
             cells_of(4096, "kvrocks-blob"), check, ()),
            # A name of its own: a case id names one job over all fleets.
            ("kvrocks-batches", "kvrocks", keys_of("kvrocks", 4096), extra, check, ()))


# The best settings of each store's 4 KiB run, kept at every other size; the
# settings that follow the memory size are `store_trial.scaled_settings`. An
# empty entry is the store's own settings. A store missing here has no result
# yet: its size fleets run its defaults and are not approved in `budget.json`.
SIZE_SETTINGS = {
    # 64 workers: the settings' own, best of 16/32/64.
    "kvrocks": {},
    "kvrocks-blob": {},
    # No setting is swept for Garnet.
    "garnet": {},
    # Best of 48/80/160 at 4 KiB (maerospike-0705), within noise of 80.
    "aerospike": {"service.service-threads": "160"},
    # The best of `tikv_two.VARIANTS` at 4 KiB: the geometric mean of read c64
    # (381k against 281k calls/s) and b16 (473k against 359k values/s).
    "tikv": {"server.grpc-concurrency": 12},
    # Two processes per server, the setting of the 4 KiB run: in its sweep of
    # 1/2/4 the geometric mean of read c64, b16, write c64 and mixed c64 was 410k
    # ops/s at 2 and 415k at 4 (mvalkey-1248). Memory per key measured with valkey-server 9.0.7: 396 B at
    # 256 B, 1,360 B at 1 KiB, 20,599 B at 16 KiB, 82,109 B at 64 KiB; 170 GiB
    # maxmemory per server holds 250M, 330M (of 351.6M), 21.97M and 3.66M keys.
    "valkey": {"processes": "2"},
}


def _sizes(stores, sizes):
    """Each store's matrix at sizes other than 4 KiB, in one fleet."""
    def fields(store, cells):
        if store != "tidehunter":
            return {}
        # Its overwrites run with relocation passes beside them, after the
        # reads. The single-node line gets its own sessions (`_split_single`).
        reads = sum(1 for found in cells if not (found["mix"]["put"] or found["mix"]["put_batch"])
                    and found["name"] != store_trial.RECENT_READ["name"])
        return {"relocation": {"interval_seconds": RELOCATION_INTERVAL_SECONDS,
                               "after_cells": reads}}

    def cases():
        return tuple((store, store, keys_of(store, size), cells_of(size, store),
                      {"value_size": size, **fields(store, cells_of(size, store))}, ())
                     for store in stores for size in sizes if store in stores_of(size))
    return sizes[0], cases


def _redo(store, size, first_missing):
    """A fill and the cells of `store` from `first_missing` on: what a case that
    stopped there did not measure. Cells run in their usual order."""
    def cases():
        cells = cells_of(size, store)
        names = [cell["name"] for cell in cells]
        return ((f"{store}-redo", store, keys_of(store, size), cells[names.index(first_missing):],
                 {}, ()),)
    return size, cases


def _garnet_checkpoint():
    """Garnet's long overwrite once more with the maker's scheduled checkpoint,
    which cuts the append-only file so that a restart replays little: a fill, one
    minute of writes, the long overwrite and the recovery tests (Main)."""
    names = {"write-c64-r1", f"write-c64-{store_trial.LONG_OVERWRITE_SECONDS}s"}
    cells = [cell for cell in cells_of(4096, "garnet") if cell["name"] in names]
    # The recovery tests read `max_throughput`; False: no loads.
    extra = {"settings_override": {"--checkpoint-freq": "300"}, "max_throughput": False,
             "restart_test": {"garnet_recover": True}}
    return (("garnet-ckpt", "garnet", keys_of("garnet", 4096), cells, extra, ()),)


# Kvrocks' compaction threads, set at run time on the filled data, and more
# workers than the 4 KiB sweep had.
TUNE_WORKERS = (128, 192, 256)
TUNE_BACKGROUND_JOBS = (8, 16)
TUNE_SUBCOMPACTIONS = (2, 4, 8)
# Overwrites under the step's settings before its measured cell.
TUNE_WARM_SECONDS = 120


def _tune(job):
    """A sweep only, each step a session of its own: more workers on reads,
    then every pair of compaction settings on overwrites."""
    cell = store_trial._cell
    reads = [cell("read", 64, 30), cell("read", 16, 30, batch=64)]
    writes = [{**cell("write", 64, TUNE_WARM_SECONDS), "name": "warm"}, cell("write", 64)]

    def step(name, settings, cells):
        return {"archive_io_queues": None, "queues": name,
                "server_config": {"rocksdb.max_background_jobs": 8,
                                  "rocksdb.max_subcompactions": 2, "workers": 64, **settings},
                "cells": [{**found, "name": f"{found['name']}-{name}"} for found in cells]}

    # What a step leaves behind slows the next: each write step waits for the
    # store to settle, and the pairs run again in the reverse order.
    pairs = [(jobs, split) for jobs in TUNE_BACKGROUND_JOBS for split in TUNE_SUBCOMPACTIONS]
    order = [(*pair, "") for pair in pairs] + [(*pair, "-b") for pair in reversed(pairs)]
    job["rereads"] = ([step(f"w{workers}", {"workers": workers}, reads) for workers in TUNE_WORKERS]
                      + [{**step(f"j{jobs}-s{split}{again}",
                                 {"rocksdb.max_background_jobs": jobs,
                                  "rocksdb.max_subcompactions": split}, writes), "settle": True}
                         for jobs, split, again in order])
    floor = job["fill_floor_keys_per_second"]
    job["case_limit_seconds"] += sum(
        store_trial.case_seconds(job["keys"], floor, again["cells"])
        + (store_trial.limits()["settle_seconds"] if again.get("settle") else 0)
        for again in job["rereads"])


def _kvrocks_tune(store):
    """One store a fleet: its fifteen sessions fill a window."""
    def cases():
        return ((f"{store}-tune", store, keys_of(store, 4096), [], {"tune": True}, ()),)
    return cases


def _single_rest():
    """A fill, then the single-node writes from the cell its 4 KiB case stopped
    in."""
    return (("tidehunter-single-rest", "tidehunter-single", keys_of("tidehunter-single", 4096),
             cells_of(4096, "tidehunter-single"), {"writes_from": "mixed-c64-r2"}, ()),)


def _rest_of_single(job):
    _split_single(job)
    sessions = {again["queues"]: again for again in job["rereads"]}
    writes = sessions["writes"]["cells"]
    first = [found["name"] for found in writes].index(job["writes_from"])
    job["rereads"] = [{**sessions["writes"], "cells": writes[first:]}]


# Repeats of the cells a stopped case is missing.
REDO_CASES = {
    # Stopped by a read of a half-written cells file (msingle-0404).
    "single-rest": (4096, _single_rest),
    # Stopped by timeouts in this cell (m07-0349).
    "garnet-redo": _redo("garnet", 4096, "read-c16-b64-r3"),
}


SMALL_SIZES = (1024, 256)
LARGE_SIZES = (16384, 65536)
# name -> (first size, cases). One fleet per store and size, one for the large sizes.
SIZE_CASES = {
    "kvrocks-1k": _sizes(("kvrocks",), (1024,)),
    "kvrocks-large": _sizes(("kvrocks", "kvrocks-blob"), LARGE_SIZES),
    "tikv-1k": _sizes(("tikv",), (1024,)),
    "tikv-256": _sizes(("tikv",), (256,)),
    "tikv-large": _sizes(("tikv",), LARGE_SIZES),
    "aerospike-1k": _sizes(("aerospike",), (1024,)),
    "aerospike-256": _sizes(("aerospike",), (256,)),
    "aerospike-large": _sizes(("aerospike",), LARGE_SIZES),
    "garnet-1k": _sizes(("garnet",), (1024,)),
    "garnet-256": _sizes(("garnet",), (256,)),
    "garnet-large": _sizes(("garnet",), LARGE_SIZES),
    "valkey-1k": _sizes(("valkey",), (1024,)),
    "valkey-256": _sizes(("valkey",), (256,)),
    "valkey-large": _sizes(("valkey",), LARGE_SIZES),
    "tidehunter-1k": _sizes(("tidehunter",), (1024,)),
    "tidehunter-256": _sizes(("tidehunter",), (256,)),
    "tidehunter-large": _sizes(("tidehunter",), LARGE_SIZES),
    "single-1k": _sizes(("tidehunter-single",), (1024,)),
    "single-256": _sizes(("tidehunter-single",), (256,)),
    "single-large": _sizes(("tidehunter-single",), LARGE_SIZES),
}
# The single-node line's machines, as at 4 KiB.
CUSTOM_FLEET_FIELDS.update({name: {"hosts": FLEET_VMS["single"], "owners": 1, "backend": "native"}
                            for name in SIZE_CASES if name.startswith("single-")})
CUSTOM_FLEET_FIELDS["single-rest"] = CUSTOM_FLEET_FIELDS["single"]
# Cases one client machine cannot drive (TiKV's costs about 65 us a call), and
# servers that need the large machine (Valkey's data set in memory, the same
# servers at every size).
CUSTOM_FLEET_FIELDS.update({name: {"application_hosts": 2} for name in SIZE_CASES
                            if name.startswith("tikv-")})
# 256 B needs 31 GiB of data a server, so it runs on the servers of the other
# stores (16 vCPUs, one SSD) with the same limits; the other sizes need 93 to
# 141 GiB and take z4m-highmem-32 with 16 of 32 vCPUs.
CUSTOM_FLEET_FIELDS.update({name: {"storage_machine": "z4m-highmem-32"} for name in SIZE_CASES
                            if name.startswith("valkey-") and name != "valkey-256"})


# 16M keys of 4 KiB: the fill and each step's read-back stay short.
LOSS_KEYS = 16_000_000
CUSTOM_CASES = {"kvrocks-4k": (4096, _kvrocks_4k), "single": (4096, _single), "tikv-two": (4096, _tikv_two), "reloc-tcp": (4096, _reloc_tcp),
                "memory-kvrocks": (4096, _memory_kvrocks), "valkey": (4096, _valkey),
                "valkey-tcp": (4096, _valkey_tcp),
                "aerospike": (4096, _aerospike), "kvrocks-tune": (4096, _kvrocks_tune("kvrocks")),
                "kvrocks-blob-tune": (4096, _kvrocks_tune("kvrocks-blob")),
                **SIZE_CASES, **REDO_CASES}


# The application machine of the `-large-net` fleets: its 100 Gbit/s inbound
# take what the three servers can send; its client is pinned to as many
# processors as the usual machine has.
NET_CLIENT_MACHINE = "z4m-highmem-48"
NET_CLIENT_CPUS = 16


def _net_cells(value_size):
    """The cells a 32 Gbit/s client limits: the grouped read at 16 KiB; at
    64 KiB every read, write and batch at 16 callers and single ones at 1 and 4."""
    cell = store_trial._cell
    batch = cell("read", 16, 60, batch=16)
    if value_size == 16384:
        short = [batch]
    else:
        short = [cell("read", 1, 60), cell("read", 4, 60), cell("read", 16, 60), batch,
                 cell("write", 1, 60), cell("write", 4, 60), cell("write", 16, 60),
                 cell("write", 16, 60, batch=16)]
    reads = [found for found in short if not writes_of(found)]
    return [{**found, "name": f"{found['name']}-r{repeat}"}
            for part in (reads, [found for found in short if writes_of(found)])
            for repeat in range(1, REPEATS + 1) for found in part]


def writes_of(cell):
    return bool(cell["mix"]["put"] or cell["mix"]["put_batch"])


# The default application machine of every fleet not launched yet (Main); only
# TideHunter's 4 KiB tuned matrix and the 1 KiB fleets keep the small one.
NET_FIELDS = {"machine": NET_CLIENT_MACHINE, "storage_machine": "z4m-highmem-16"}
# The 4 KiB cells near the small client's 32 Gbit/s, per store: `(callers, keys,
# grouped)` of a read, `("write", keys)` of a write batch.
NET_4K_CELLS = {
    "aerospike": (("read", 32, False), ("read", 64, False), ("read", 32, True), ("read", 64, True),
                  ("write", 32, False), ("write", 64, False)),
    "garnet": (("read", 32, True), ("read", 64, False), ("read", 64, True)),
    "tidehunter-tcp": (("read", 16, True), ("read", 32, True), ("read", 64, True)),
}


def pinned_cells(store):
    """The 4 KiB cells the maximum-test fleet of `store` runs with its client
    pinned to `NET_CLIENT_CPUS`: the control against the small-machine rows
    (read and write at 16 and 64 callers, twice), then the network-limited
    cells three times; reads before writes. They keep the names and lengths of
    the small-machine rows; no unpinned cell may take these names."""
    cell = store_trial._cell

    def one(operation, keys, grouped):
        return (_grouped(keys, store_trial.CELL_SECONDS) if grouped
                else cell(operation, 16, batch=keys))

    control = [cell(operation, callers) for operation in ("read", "write")
               for callers in (16, 64)]
    limited = [one(*spec) for spec in NET_4K_CELLS.get(store, ())]
    # Kvrocks runs under new settings here (`KVROCKS_COMPANIONS`): its writes
    # three times and a long overwrite, to set them beside its earlier rows.
    again = [cell("write", callers) for callers in (16, 64)] if store == "kvrocks" else []
    long = ([{**cell("write", 64, KVROCKS_OVERWRITE_SECONDS),
              "name": f"write-c64-{KVROCKS_OVERWRITE_SECONDS}s"}] if store == "kvrocks" else [])
    return sorted([{**item, "name": f"{item['name']}-r{repeat}"}
                   for repeats, part in ((2, control), (3, limited))
                   for repeat in range(1, repeats + 1) for item in part]
                  + [{**item, "name": f"{item['name']}-r3"} for item in again] + long,
                  key=writes_of)


# The two settings that the documentation pairs with Kvrocks' write buffer of
# 256 MiB (bytes; MiB), for the fleets not run yet (Main, KvrocksBlob).
KVROCKS_COMPANIONS = {"rocksdb.max_bytes_for_level_base": str(1024**3),
                      "rocksdb.max_total_wal_size": "3072"}
KVROCKS_COMPANION_FLEETS = ("kvrocks-large-net", "max-kvrocks", "kvrocks-1k")
# Under the default, writes pause for seconds. With eight subcompactions no
# second without a write was seen so far: 6 minutes at 16 KiB, the compaction
# backlog still rising, and `kvrocks-1k` (KvrocksBlob). Rows run with it carry
# `-sub8` in their case's name.
KVROCKS_SUBCOMPACTIONS = {"rocksdb.max_subcompactions": "8"}
KVROCKS_OVERWRITE_SECONDS = 600


def _control_cells():
    """The pinned cells that have small-machine rows at 4 KiB, three times; all
    reads before the first write, as in those rows."""
    cell = store_trial._cell
    four = [cell(operation, callers) for operation in ("read", "write") for callers in (16, 64)]
    return sorted([{**found, "name": f"{found['name']}-r{repeat}"}
                   for repeat in (1, 2, 3) for found in four], key=writes_of)


def _large_net(stores):
    def cases():
        found = []
        if stores == ("aerospike",):
            # The control of the big client, early: the fill and settings of
            # the small-machine row (maerospike-0705).
            found.append(("aerospike-net-control", "aerospike", keys_of("aerospike", 4096),
                          _control_cells(), {"value_size": 4096, "client_cpus": NET_CLIENT_CPUS,
                                             "net_samples": True}, ()))
        for store in stores:
            for size in LARGE_SIZES:
                cells = _net_cells(size)
                if store.startswith(("kvrocks", "tidehunter")):
                    # Every cell of the size. Kvrocks: its settings changed, so
                    # its earlier small-machine rows do not stand beside these.
                    # TideHunter: the TCP twin of `tidehunter-large-tuned`.
                    own = cells_of(size, "tidehunter" if store == "tidehunter-tcp" else store)
                    names = {found["name"] for found in own}
                    extras = [found for found in cells if found["name"] not in names]
                    # The single calls go before the first write and before the
                    # read of what the writes left.
                    first = next(i for i, found in enumerate(own) if writes_of(found))
                    recent = own.index(store_trial.RECENT_READ)
                    cells = (own[:first] + [found for found in extras if not writes_of(found)]
                             + own[first:recent] + [found for found in extras if writes_of(found)]
                             + own[recent:])
                extra = {"value_size": size, "client_cpus": NET_CLIENT_CPUS, "net_samples": True}
                if store.startswith("tidehunter"):
                    extra["relocation"] = {
                        "interval_seconds": RELOCATION_INTERVAL_SECONDS,
                        "after_cells": next(i for i, cell in enumerate(cells) if writes_of(cell))}
                if store == "tidehunter-tcp":
                    extra["client_link"] = {"nvme_tcp_wq_unbound": True}
                found.append((f"{store}-net", store,
                              keys_of("tidehunter" if store == "tidehunter-tcp" else store, size),
                              cells, extra, ()))
        if stores == ("tidehunter-tcp",):
            # `read-c64-recent` over RDMA again: `tidehunter-large-tuned` had 16
            # client shards for its 64 callers. Its writes come first, as there.
            for size in LARGE_SIZES:
                cells = [cell for cell in cells_of(size, "tidehunter")
                         if writes_of(cell) or cell["name"] == store_trial.RECENT_READ["name"]]
                found.append(("tidehunter-recent", "tidehunter", keys_of("tidehunter", size), cells,
                              {"value_size": size, "client_cpus": NET_CLIENT_CPUS, "clients": 1,
                               "relocation": {"interval_seconds": RELOCATION_INTERVAL_SECONDS,
                                              "after_cells": 0}}, ()))
        return tuple(found)
    return LARGE_SIZES[0], cases


# The size and repeat fleets on the big client with their cells as they are:
# one application machine, the load pinned.
NET_PINNED_FLEETS = ("tikv-large", "valkey-large", "valkey-tcp", "tidehunter-large-tuned",
                     "tidehunter-tcp-tuned", "tidehunter-groups")
for _name in NET_PINNED_FLEETS:
    _fields = {**CUSTOM_FLEET_FIELDS.get(_name, {})}
    _fields.pop("application_hosts", None)
    CUSTOM_FLEET_FIELDS[_name] = {**NET_FIELDS, **_fields, "machine": NET_CLIENT_MACHINE}


for _fleet, _stores in (("aerospike", ("aerospike",)), ("garnet", ("garnet",)),
                        # Value files off only (Main).
                        ("kvrocks", ("kvrocks",)),
                        ("tidehunter", ("tidehunter-tcp",))):
    CUSTOM_CASES[f"{_fleet}-large-net"] = _large_net(_stores)
    CUSTOM_FLEET_FIELDS[f"{_fleet}-large-net"] = {"machine": NET_CLIENT_MACHINE,
                                                  "storage_machine": "z4m-highmem-16"}


# The measured step of the TCP loss test: what holds on every host's data
# interface, and the client's archive queues. The settings under test are then
# changed by hand while the case holds the filled database open.
LOSS_STEPS = (("base", {"rx": 512}, None),)
# How long the case holds its database for that work.
LOSS_HOLD_SECONDS = 3600


def _loss_steps(job):
    """One reopened session per step, each with the same four read cells twice."""
    cell = store_trial._cell
    grouped = next(found for found in store_trial.grouped_cells() if found["name"] == "read-c16-g64")
    cells = [cell("read", 16, 30, batch=16), cell("read", 16, 30, batch=64),
             {**grouped, "seconds": 30}, cell("read", 64, 30)]
    job["rereads"] = [
        {"archive_io_queues": queues, "queues": name, "link": link,
         "cells": [{**found, "name": f"{found['name']}-r{repeat}-{name}"}
                   for repeat in (1, 2) for found in cells]}
        for name, link, queues in LOSS_STEPS]
    job["hold_seconds"] = LOSS_HOLD_SECONDS
    job["case_limit_seconds"] += LOSS_HOLD_SECONDS + len(LOSS_STEPS) * store_trial.case_seconds(
        job["keys"], job["fill_floor_keys_per_second"], job["rereads"][0]["cells"])


def _reloc_tcp_loss():
    """Where TideHunter's NVMe/TCP reads lose packets: the TCP case alone."""
    cells = [store_trial._cell("read", 16, batch=64)]
    return (("tidehunter-tcp-loss", "tidehunter-tcp", LOSS_KEYS, cells,
             {"loss_steps": True}, ()),)


CUSTOM_CASES["reloc-tcp-loss"] = (4096, _reloc_tcp_loss)


CUSTOM_CASES.update({f"{store}-two": (4096, _two_writes(store))
                     for store in TWO_CLIENT_WRITE_STORES})


CUSTOM_CASES["index-ab-single"] = (4096, _index_ab_single)


CUSTOM_CASES["tidehunter-main"] = (4096, _tidehunter_main)
CUSTOM_CASES["tidehunter-tcp"] = (4096, _tidehunter_tcp)
CUSTOM_CASES["tidehunter-window"] = (4096, _tidehunter_window)
CUSTOM_CASES["tidehunter-window-2"] = (4096, _tidehunter_window_writes)
CUSTOM_CASES["tidehunter-memory"] = (4096, _tidehunter_memory)
# Valkey's servers, their memory and their share of the processors.
CUSTOM_FLEET_FIELDS["tidehunter-memory"] = {
    "storage_machine": CUSTOM_FLEET_FIELDS["valkey"]["storage_machine"],
    "owner_memory_mib": PAGE_CACHE_OWNER_MIB, "owner_cpus": store_trial.SERVER_CPUS}
# Callers are added until each store's rate stops rising: the `max-*` fleets,
# which also replace the two-client fleets of Aerospike and Garnet.
store_trial_max.add_cases(CUSTOM_CASES, CUSTOM_FLEET_FIELDS, keys_of, RELOCATION_INTERVAL_SECONDS,
                          NET_FIELDS, pinned_cells, NET_CLIENT_CPUS)


# The single-node maximum fleet's long write, as long as the distributed one.
SINGLE_LONG_SECONDS = 1800


def _single_max():
    """The single-node engine's maximum fleet on one z4m-highmem-48 (Main): the
    16 and 64 KiB rows with the client on the small machine's processors and the
    overwrite with relocation free to reclaim all it can, a 30 min write at
    4 KiB with the cleanup of the distributed main row, and last the maximum
    case on every processor (Zipfian loads, ladders, latency, restart)."""
    large = tuple((f"{label}-max", store, keys, cells,
                   {**extra, "client_cpus": NET_CLIENT_CPUS, "reclaim_last": 100}, more)
                  for label, store, keys, cells, extra, more in CUSTOM_CASES["single-large"][1]())
    long_write = {**store_trial._cell("write", 64, SINGLE_LONG_SECONDS),
                  "name": f"write-c64-{SINGLE_LONG_SECONDS}s"}
    sustained = (("tidehunter-single-long", "tidehunter-single",
                  keys_of("tidehunter-single", 4096), [long_write],
                  {"value_size": 4096, "client_cpus": NET_CLIENT_CPUS,
                   "relocation": {"interval_seconds": RELOCATION_INTERVAL_SECONDS,
                                  "after_cells": 0}}, ()),)
    maximum = tuple(("single-max-loads", store, keys, cells, {**extra, "value_size": 4096}, more)
                    for _, store, keys, cells, extra, more
                    in CUSTOM_CASES["max-tidehunter-single"][1]())
    return large + sustained + maximum


def _tidehunter_4k():
    """`tidehunter-tcp`'s case over RDMA, on the same machines, so that only the
    transport differs from it and from the other stores' 4 KiB rows; then the
    overwrite with relocation free to reclaim all it can."""
    label, store, keys, cells, extra, more = _matrix_in_one_session("tidehunter-4k", "tidehunter",
                                                                   long_last=True)
    return ((label, store, keys, cells, {**extra, "reclaim_last": 100}, more),)


def _single_max_rest():
    """What the maximum case of `single-max` did not reach before its deadline:
    the latency of reads at offered rates, the put ladder, the latency of puts
    and the restart test, on a fresh fill, reads before writes as the other
    stores had them. The get1 ladder runs again: the offered read rates are
    shares of its maximum. No Zipfian loads and no pinned cells: those are
    done."""
    (_, store, keys, cells, extra, more), = CUSTOM_CASES["max-tidehunter-single"][1]()
    extra = {**{key: value for key, value in extra.items() if key != "pinned_session"},
             "value_size": 4096, "max_parts": [],
             "max_throughput": {"loads": [], "fixed": []},
             "ladders": {**extra["ladders"], "loads": ["get1", "put1"]}}
    return (("single-max-rest", store, keys, cells, extra, more),)


CUSTOM_CASES["tidehunter-4k"] = (4096, _tidehunter_4k)
CUSTOM_CASES["single-max"] = (LARGE_SIZES[0], _single_max)
CUSTOM_CASES["single-max-rest"] = (4096, _single_max_rest)


# The maximum's read loads with 4 read queues a server (the sweep's pick, made
# at 16 to 64 callers) against 16, over TCP on the big client: whether the pick
# holds under the maximum's callers (Main, 28 Dec). Every session reads the
# freshly filled store; two cells of 20 s each.
TCP_ARM_QUEUES = (4, 16)
TCP_ARM_LOADS = (("get1", 128), ("get1", 256), ("get1", 512), ("get16", 64), ("get16", 128),
                 ("group16", 64), ("group16", 128))
TCP_ARM_SECONDS = 20


def _tidehunter_tcp_arms():
    return (("tidehunter-tcp-arms", "tidehunter-tcp", keys_of("tidehunter", 4096),
             [store_trial.RECENT_READ],
             {"client_link": {"nvme_tcp_wq_unbound": True}, "tcp_arms": list(TCP_ARM_QUEUES)},
             ()),)


def _tcp_arm_sessions(job):
    """One reopened session per count in `job["tcp_arms"]` with the maximum's
    read cells at `TCP_ARM_LOADS`."""
    import store_trial_max
    most = max(callers for _, callers in TCP_ARM_LOADS)
    job["rereads"] = []
    for count in job["tcp_arms"]:
        cells = []
        for repeat in (1, 2):
            for name, callers in TCP_ARM_LOADS:
                load = store_trial_max.load_named(name)
                label = f"{store_trial_max.cell_name(load, callers, 'r', repeat)}-q{count}"
                cells.append(store_trial_max.cell_of(load, callers, TCP_ARM_SECONDS, label))
        job["rereads"].append({"archive_io_queues": count, "queues": f"q{count}",
                               "relocation": None, "client_shards": most, "cells": cells})
        job["case_limit_seconds"] += store_trial.case_seconds(
            job["keys"], job["fill_floor_keys_per_second"], cells)


CUSTOM_CASES["tidehunter-tcp-arms"] = (4096, _tidehunter_tcp_arms)
CUSTOM_FLEET_FIELDS["tidehunter-tcp-arms"] = dict(NET_FIELDS)
# Its storage hosts are idle. Two of them: image qualification pairs two hosts
# of one machine type, in a role-typed fleet the first two storage hosts, and
# with one it paired the client with it and failed (`msingle-max-0845`).
CUSTOM_FLEET_FIELDS["single-max"] = {
    "hosts": 3, "owners": 2, "backend": "native",
    "machine": NET_CLIENT_MACHINE, "storage_machine": "z4m-highmem-16",
    # Expected 3.5 h, a quarter more and the export.
    "reservation_hours": 5}
# The same machines. Expected 1.85 h with the export, and 60% more (Main: a
# real 40% reserve).
CUSTOM_FLEET_FIELDS["single-max-rest"] = {**CUSTOM_FLEET_FIELDS["single-max"],
                                          "reservation_hours": 3}


# The big client is the baseline of 16 and 64 KiB (Main). What no other fleet
# measures on it are further cases of maximum fleets, on fills of their own,
# with no loads.
def _big_settings(store, size):
    return {**SIZE_SETTINGS.get(store, {}), **store_trial.scaled_settings(store, size)}


def _big_singles(store):
    """Beside the batched read of the store's `-large-net` fleet at 16 KiB: the
    single calls, the batched writes and the read of what they left, under the
    names of its small-machine rows."""
    size = LARGE_SIZES[0]
    names = {"read-c16", "write-c16", "write-c16-b16", store_trial.RECENT_READ["name"]}
    cells = [found for found in cells_of(size, store)
             if re.sub(r"-r\d+$", "", found["name"]) in names]
    extra = {"value_size": size, "client_cpus": NET_CLIENT_CPUS, "net_samples": True,
             "settings_override": _big_settings(store, size)}
    return ((f"{store}-16k", store, keys_of(store, size), cells, extra, ()),)


def _big_value_files():
    """Kvrocks with value files on at 16 and 64 KiB, every cell as
    `kvrocks-large-net` runs them with value files off, with eight
    subcompactions."""
    return tuple(
        (f"{label}-sub8", store, keys, cells,
         {**extra, "settings_override": {**_big_settings(store, extra["value_size"]),
                                         **KVROCKS_COMPANIONS, **KVROCKS_SUBCOMPACTIONS}}, more)
        for label, store, keys, cells, extra, more in _large_net(("kvrocks-blob",))[1]())


def _kvrocks_writes_check():
    """Kvrocks' 4 KiB writes and its long overwrite again under
    `KVROCKS_COMPANIONS`, on the small client of its other 4 KiB rows: on the
    big one the machine alone moves them by more than the settings are asked to
    (Main: a difference of 10% or more replaces the long overwrite's row)."""
    names = {"write-c16", "write-c64", f"write-c64-{store_trial.LONG_OVERWRITE_SECONDS}s"}
    cells = [found for found in cells_of(4096, "kvrocks")
             if re.sub(r"-r\d+$", "", found["name"]) in names]
    # `extra` replaces the job's settings: eight subcompactions belong in it too.
    extra = {"value_size": 4096,
             "settings_override": {**KVROCKS_COMPANIONS, **KVROCKS_SUBCOMPACTIONS}}
    return (("kvrocks-4k-check", "kvrocks", keys_of("kvrocks", 4096), cells, extra, ()),)


def _kvrocks_subcompactions(size=LARGE_SIZES[0]):
    """The writes of `kvrocks-large-net` at `size` once more with eight
    subcompactions per compaction, values in the tree (Main)."""
    names = {"write-c16", "write-c16-b16"}
    cells = [found for found in cells_of(size, "kvrocks")
             if re.sub(r"-r\d+$", "", found["name"]) in names]
    extra = {"value_size": size, "client_cpus": NET_CLIENT_CPUS, "net_samples": True,
             "settings_override": {**_big_settings("kvrocks", size), **KVROCKS_COMPANIONS,
                                   **KVROCKS_SUBCOMPACTIONS}}
    return (("kvrocks-sub8", "kvrocks", keys_of("kvrocks", size), cells, extra, ()),)


BIG_CLIENT_CASES = {"max-aerospike": lambda: _big_singles("aerospike"),
                    "max-garnet": lambda: _big_singles("garnet"),
                    "max-kvrocks": _kvrocks_subcompactions,
                    "max-kvrocks-blob": lambda: _big_value_files()
                                                + _kvrocks_subcompactions(LARGE_SIZES[1])
                                                + store_trial_max.hot_key_job(keys_of)}
# The further cases of each fleet: the big client's and, on the small one,
# Kvrocks' check beside its 1 KiB rows.
for _name, _added in {**BIG_CLIENT_CASES, "kvrocks-1k": _kvrocks_writes_check}.items():
    _size, _planned = CUSTOM_CASES[_name]
    CUSTOM_CASES[_name] = (_size, lambda planned=_planned, added=_added: planned() + added())
# Sui's real multi-gets on TideHunter, a job of its own after that fleet's rows.
store_trial_sui.add_job(CUSTOM_CASES, keys_of)


# The gain fleet (Main): what the next engine revision's candidates are worth,
# on one fill on the small client, in this order so that no measurement moves
# the data of an earlier one:
#   1. grouped reads of the first keys of the fill, which lie in the oldest WAL
#      file of each owner; the reopen's read-back of those keys warms them;
#   2. cleanup of just those files (a reclaim share of 1% is one file per owner,
#      a file being more than 1% of its data) beside one light writer of a junk
#      range (a pass acts only on writes newer than its cut), until they are
#      gone, or `GAIN_MOVE_SESSIONS` sessions;
#   3. the same grouped reads of the same keys, not measured if a file is left;
#   4. reads under 3 and 1024 mapped index files (#728);
#   5. the page-write window pick (#727), relocation off;
#   6. a read of every key;
#   7. the long overwrite with relocation, the index save of a step spread while
#      writers are busy (#732) off, on, off;
#   8. a read of every key, which checks the values after the spread saves.
GAIN_GROUPS = (16, 64)
# 30 minutes of cleanup at most.
GAIN_MOVE_SESSIONS = 6
GAIN_MOVE_SECONDS = 300
GAIN_JUNK_KEYS = 10_000
GAIN_READ_BACK_KEYS = 2_000_000

def _tidehunter_gain():
    return (("tidehunter-gain", "tidehunter", keys_of("tidehunter", 4096),
             [store_trial.RECENT_READ], {"gain": True}, ()),)


def _named(cells, queues, repeats=(1, 2)):
    return [{**found, "name": f"{found['name']}-{queues}-r{repeat}"}
            for repeat in repeats for found in cells]


def _moved_head(job, settings, groups):
    """Grouped reads of the first keys of the fill before and after cleanup moved
    exactly their files (steps 1 to 3 above), run with `settings`."""
    plain = {"archive_io_queues": None, "relocation": None, **settings}
    relocating = {"interval_seconds": RELOCATION_INTERVAL_SECONDS, "after_cells": 0}

    def grouped(queues):
        return {**plain, "queues": queues, "client_reads": True, "fill_head": True,
                "cells": _named([_grouped(size) for size in groups], queues)}

    first = (job["keys"] - GAIN_JUNK_KEYS) // store_trial.GROUP_KEYS * store_trial.GROUP_KEYS
    junk = {**store_trial._cell("write", 1, GAIN_MOVE_SECONDS), "key_range": [first, job["keys"]]}
    move = [{**plain, "unverified": True, "queues": f"move{number}", "relocation": relocating,
             "move": True, "options": {"relocation_max_reclaim_pct": 1},
             "cells": [{**junk, "name": f"{junk['name']}-move{number}"}]}
            for number in range(1, GAIN_MOVE_SESSIONS + 1)]
    return [grouped("before"), *move, {**grouped("after"), "needs_moved": True}]


def _gain_sessions(job):
    cell = store_trial._cell
    plain = {"archive_io_queues": None, "relocation": None}
    reads = [cell("read", 16, 30, batch=64), cell("read", 64, 30)]
    # Reads need a read-back first (the client refuses them unverified); a short
    # one of these keys.
    maps = [{**plain, "queues": arm, "index_maps": bound, "client_reads": True,
             "cells": [{**found, "read_back_keys": GAIN_READ_BACK_KEYS}
                       for found in _named(reads, arm)]}
            for arm, bound in INDEX_MAP_ARMS]
    readback = {**plain, "queues": "readback", "cells": [cell("read", 16, 30)]}
    job["rereads"] = [*_moved_head(job, {}, GAIN_GROUPS), *maps, *window_pick_sessions(), readback]
    floor = job["fill_floor_keys_per_second"]
    job["case_limit_seconds"] += sum(store_trial.case_seconds(job["keys"], floor, again["cells"])
                                     for again in job["rereads"])


CUSTOM_CASES["tidehunter-gain"] = (4096, _tidehunter_gain)
# Expected about 2 h; the launcher holds a fleet for its reservation at most.
CUSTOM_FLEET_FIELDS["tidehunter-gain"] = {"reservation_hours": 3}


# `(target_inflight, archive_io_queues)` from `tidehunter-window`, for the
# repeats labelled with them and for TideHunter's small sizes; `None` until it
# has shown more than 10% on writes or reads (Main).
TUNED = None
TUNED_REPEATS = ("tidehunter-main", "tidehunter-large")
# The TCP repeat depends on its own arms (`_qdisc_arms`), not on `TUNED`.
CUSTOM_CASES["tidehunter-tcp-tuned"] = CUSTOM_CASES["tidehunter-tcp"]
TUNED_SIZES = ("tidehunter-1k", "tidehunter-256")
if TUNED:
    CUSTOM_CASES.update({f"{name}-tuned": CUSTOM_CASES[name] for name in TUNED_REPEATS})
    CUSTOM_FLEET_FIELDS.update({f"{name}-tuned": CUSTOM_FLEET_FIELDS[name]
                                for name in TUNED_REPEATS if name in CUSTOM_FLEET_FIELDS})


# The queueing of the owners' data NICs, each arm set from a removed root: A1
# as the image sets it, at the start and the end; A2 one `fq`; A3 one `fq`
# capped at 3 Gbit/s; A4 `mq` with such an `fq` per queue; A5 is A3 with a
# larger receive ring on the client, only if A3 still stalls (RelocationTcp).
CAPPED = {"maxrate": "3gbit"}
QDISC_ARMS = (("A1", {"qdisc": "default"}), ("A2", {"qdisc": "fq"}),
              ("A3", {"qdisc": "fq", **CAPPED}), ("A4", {"qdisc": "mq+fq", **CAPPED}),
              ("A5", {"qdisc": "fq", **CAPPED}), ("A1b", {"qdisc": "default"}))
CLIENT_RING, CLIENT_RING_LARGE = 512, 8128


def _grouped(size, seconds=30):
    cell = store_trial._cell("read", 16, seconds, batch=size)
    return {**cell, "name": cell["name"].replace(f"-b{size}", f"-g{size}"),
            "group": store_trial.GROUP_KEYS}


def _qdisc_arms(job):
    """Before the matrix, short cells under each queueing; the matrix then runs
    with the arm `store_trial_case.link_choice` names, or not at all. The
    session of the matrix's reads with `fq` goes: the arms measure it."""
    cell = store_trial._cell
    cells = [cell("read", 16, 30, batch=16), cell("read", 16, 30, batch=64), _grouped(64),
             cell("read", 64, 30), cell("write", 64, 30)]
    matrix = [again for again in job["rereads"] if again["queues"] != "fq"]
    matrix[0] = {**matrix[0], "server_link": "best-link", "matrix": True}
    arms = [{"archive_io_queues": None, "queues": arm, "relocation": None, "link_arm": arm,
             "server_link": link,
             "cells": [{**found, "name": f"{found['name']}-{arm}-r{repeat}"}
                       for repeat in (1, 2) for found in cells]}
            for arm, link in QDISC_ARMS]
    larger = next(again for again in arms if again["queues"] == "A5")
    larger.update(only_if_stalled="A3", client_link={"rx": CLIENT_RING_LARGE},
                  client_link_after={"rx": CLIENT_RING})
    job["rereads"] = arms + matrix
    job["case_limit_seconds"] += sum(
        store_trial.case_seconds(job["keys"], job["fill_floor_keys_per_second"], again["cells"])
        for again in arms)


def _late_reads(job):
    """The matrix's point and batch reads once more after every write, with the
    matrix's settings: how much of the grouped lead is left when the keys were
    overwritten one by one."""
    cell = store_trial._cell
    reads = ([cell("read", 64, 30), cell("read", 16, 30, batch=16), cell("read", 16, 30, batch=64)]
             + [_grouped(size) for size in (4, 16, 32, 64)])
    matrix = next(again for again in job["rereads"] if again.get("matrix"))
    late = {key: value for key, value in matrix.items() if key != "relocation"}
    late.update(queues="late", relocation=None, matrix=False, after_matrix=True,
                cells=[{**found, "name": f"{found['name']}-late-r{repeat}"}
                       for repeat in (1, 2) for found in reads])
    job["rereads"].append(late)
    job["case_limit_seconds"] += store_trial.case_seconds(
        job["keys"], job["fill_floor_keys_per_second"], late["cells"])


def _tuned(job, settings):
    """Every session of `job` with the write window and archive queues of
    `settings`; the engine is the same."""
    window, queues = settings
    for again in job["rereads"]:
        again["archive_io_queues"] = queues
        again["remote_overrides"] = {"target_inflight": window,
                                     "live_nvme": {"max_inflight_bytes": WINDOW_PICK_BYTES}}


# TideHunter's small sizes keep every unflushed version of their keys in the
# client's memory, which batched writes grow past the machine: each batched-write
# cell runs in a session of its own. Such a session reads nothing back; the
# sessions that read or mix do, the last one of the case proves every write.
REOPEN_SCHEME = ("the database is reopened before each batched-write cell without a read-back; "
                 "every session that reads or mixes reads all keys back first, and the last one "
                 "proves the writes")


def _reopen_batches(job):
    """Split every session of `job` that writes batches as `REOPEN_SCHEME` says."""
    rereads = []
    for again in job["rereads"]:
        if not any(found["mix"]["put_batch"] for found in again["cells"]):
            rereads.append(again)
            continue
        groups = [[]]
        for found in again["cells"]:
            if found["mix"]["put_batch"]:
                groups += [[found], []]
            else:
                groups[-1].append(found)
        groups = [group for group in groups if group]
        relocation = again.get("relocation", job.get("relocation"))
        for number, cells in enumerate(groups):
            session = {**again, "queues": f"{again['queues']}s{number}", "cells": cells,
                       "unverified": all(found["mix"]["put_batch"] for found in cells)}
            if number and relocation:
                session["relocation"] = {**relocation, "after_cells": 0}
            rereads.append(session)
    if rereads[-1].get("unverified"):
        rereads.append({"archive_io_queues": None, "queues": "readback", "relocation": None,
                        "cells": [store_trial._cell("read", 16, 30)]})
    floor = job["fill_floor_keys_per_second"]
    job["case_limit_seconds"] += sum(store_trial.case_seconds(job["keys"], floor, again["cells"])
                                     for again in rereads[len(job["rereads"]):])
    job["rereads"] = rereads
    job["reopen_scheme"] = REOPEN_SCHEME


def _single_256_rest():
    """What single-node TideHunter at 256 B has not measured: the writes, over a
    fill of its own."""
    cells = [found for found in cells_of(256, "tidehunter-single")
             if found["mix"]["put"] or found["mix"]["put_batch"]
             or found["name"] == store_trial.RECENT_READ["name"]]
    return (("tidehunter-single-rest", "tidehunter-single", keys_of("tidehunter-single", 256),
             cells, {"relocation": {"interval_seconds": RELOCATION_INTERVAL_SECONDS,
                                    "after_cells": 0}}, ()),)


CUSTOM_CASES["single-256-rest"] = (256, _single_256_rest)
CUSTOM_FLEET_FIELDS["single-256-rest"] = CUSTOM_FLEET_FIELDS["single"]
REOPENED_BATCHES = ("tidehunter-256", "single-256-rest")
# The read queues per server that `tidehunter-tcp`'s sweep picked, for the
# other fleets that read over TCP (`mtidehunter-tcp-0439`: 4).
PICKED_TCP_ARCHIVE_IO_QUEUES = 4


# Sealed index files the client may keep mapped: the engine's 3, then 1024
# (a bound: only fragments that exist are mapped), then 3 again.
INDEX_MAP_ARMS = (("maps3a", 3), ("maps1024", 1024), ("maps3b", 3))


def _index_map_arms(job):
    """Before the matrix, two reads under each bound on the mapped index, as a
    measurement only: without random-access advice the mapping reads many times
    the bytes of a cold lookup, so the matrix keeps the engine's 3. The client's
    device reads per cell are recorded; an arm counts only if they are about 0."""
    cell = store_trial._cell
    reads = [cell("read", 16, 30, batch=64), cell("read", 64, 30)]
    matrix = job["rereads"]
    # The arms read with the matrix's window and queues.
    like = matrix[0]
    matrix[0] = {**like, "matrix": True}
    job["rereads"] = [
        {"archive_io_queues": like["archive_io_queues"], "queues": arm, "relocation": None,
         "index_maps": bound, "client_reads": True,
         "remote_overrides": like.get("remote_overrides", {}),
         "cells": [{**found, "name": f"{found['name']}-{arm}-r{repeat}"}
                   for repeat in (1, 2) for found in reads]}
        for arm, bound in INDEX_MAP_ARMS] + matrix
    job["case_limit_seconds"] += sum(
        store_trial.case_seconds(job["keys"], job["fill_floor_keys_per_second"], again["cells"])
        for again in job["rereads"][:len(INDEX_MAP_ARMS)])


# The window fleet's choice could not be told from noise: `tidehunter-final`
# picks it itself and carries the 4 KiB matrix (Main). Two cases, each on a fill
# of its own, so the matrix's writes meet a store that was only filled and read,
# as `mtidehunter-main-1512` did:
#   A: the default control's reads, the matrix's reads and the index-map arms,
#      the control's writes, then the window pick;
#   B: the matrix's writes with the picked window, its long overwrite, the reads
#      after the writes and two probes of the relocation passes, last so that an
#      overrun costs only them.
# The maximum test, restart and Sui are the fleet `max-tidehunter`'s, after the
# pick: the launcher holds a fleet for 6 hours at most.
FINAL_B_NEEDS_SECONDS = 9000


def _tidehunter_final(selection):
    main = custom_jobs(selection, "tidehunter-main")[0]
    matrix, reclaim = main["rereads"]
    settings = {"archive_io_queues": 16,
                "remote_overrides": {"live_nvme": {"max_inflight_bytes": WINDOW_PICK_BYTES}}}
    reads = [cell for cell in matrix["cells"]
             if not writes_of(cell) and cell["name"] != store_trial.RECENT_READ["name"]]
    writes = [cell for cell in matrix["cells"] if cell not in reads]
    job = {key: value for key, value in main.items() if key != "reclaim_last"}
    job.update(net_samples=True, case_id="C4096-tidehunter-final")
    matrix_reads = {**matrix, **settings, "queues": "matrix-reads", "relocation": None,
                    "matrix": True, "cells": reads}
    measured = {"rereads": [matrix_reads], "keys": job["keys"], "case_limit_seconds": 0,
                "fill_floor_keys_per_second": job["fill_floor_keys_per_second"]}
    _late_reads(measured)
    reads_once, late = measured["rereads"]
    # The control against `mtidehunter-main-1512` three times, not the other
    # fleets' two (Main).
    plain = {"archive_io_queues": None, "relocation": None}
    control = [{**plain, "queues": "pinned-reads",
                "cells": [cell for cell in _control_cells() if not writes_of(cell)]},
               {**plain, "queues": "pinned-writes",
                "relocation": {**main["relocation"], "after_cells": 0},
                "cells": [cell for cell in _control_cells() if writes_of(cell)]}]
    relocation = {**main["relocation"], "after_cells": 0}
    matrix_writes = {**matrix, **settings, "queues": "matrix-writes",
                     "relocation": relocation, "cells": writes}
    after = [matrix_writes, {**reclaim, **settings}, late]
    # The grouped reads of the fill's head, before and after cleanup copied
    # exactly its files (in log order), before anything overwrites them.
    moved = _moved_head(job, settings, (4, 16, 32, 64))
    sessions = {"a": [control[0], reads_once, *moved, control[1]], "b": after}
    # Every cell of the two cases is pinned, as the rows of the small machine
    # that they stand beside.
    sessions = {part: [{"client_cpus": NET_CLIENT_CPUS, **again} for again in found]
                for part, found in sessions.items()}

    def limit(found):
        return 3600 + sum(store_trial.case_seconds(
            job["keys"], job["fill_floor_keys_per_second"], again["cells"]) for again in found)

    first = {**job, "rereads": sessions["a"], "case_limit_seconds": limit(sessions["a"])}
    second = {**job, "case_id": f"{job['case_id']}-b", "rereads": sessions["b"],
              "needs_seconds": FINAL_B_NEEDS_SECONDS, "case_limit_seconds": limit(sessions["b"])}
    return [first, second]


CUSTOM_CASES["tidehunter-final"] = (
    4096, lambda: (("tidehunter-final", "tidehunter", keys_of("tidehunter", 4096), [], {}, ()),))
CUSTOM_FLEET_FIELDS["tidehunter-final"] = dict(NET_FIELDS)
# Last, so that no other fleet's window number moves. The model charges a store
# its whole matrix; this case runs two cells. The window holds the case's limit.
CUSTOM_CASES["garnet-ckpt"] = (4096, _garnet_checkpoint)
CUSTOM_FLEET_FIELDS["garnet-ckpt"] = {"job_hours": {"garnet": 1.2}, "reservation_hours": 2}


# The size rows of the big client with its cells as they are (`tidehunter-large`
# on the z4m-48, pinned); registered last, so that no window number moves.
CUSTOM_CASES["tidehunter-large-tuned"] = CUSTOM_CASES["tidehunter-large"]


def _tidehunter_1k_rest():
    """What `tidehunter-1k` did not reach (its client ran out of memory in
    `write-c16-b64-r1`), on a fill of its own: rounds 2 and 3 of the mixed
    cells and the recent read first, then those of the writes without batches
    of 64. The rows run without the earlier batched writes before them."""
    names = [f"mixed-c{callers}-r{repeat}" for repeat in (2, 3) for callers in (1, 16, 32, 64)]
    names.append(store_trial.RECENT_READ["name"])
    for repeat in (2, 3):
        names += [f"write-c{callers}-r{repeat}" for callers in (1, 16, 32, 64)]
        names += [f"write-c16-b{batch}-r{repeat}" for batch in (4, 16, 32)]
    cells = {found["name"]: found for found in cells_of(1024, "tidehunter")}
    return (("tidehunter-1k-rest", "tidehunter", keys_of("tidehunter", 1024),
             [cells[name] for name in names],
             {"value_size": 1024,
              "relocation": {"interval_seconds": RELOCATION_INTERVAL_SECONDS,
                             "after_cells": 0}}, ()),
            # Test C's put timeline (Main, 28 Dec), after the rows: 4 KiB single
            # puts on a fill of its own, at `tidehunter-memory`'s settings.
            ("tidehunter-timeline", "tidehunter", keys_of("tidehunter", 4096), [],
             {"value_size": 4096, "diagnostics_only": True, "put_stages": True}, ()),)


CUSTOM_CASES["tidehunter-1k-rest"] = (1024, _tidehunter_1k_rest)
# Expected 2.5 h of rows and 0.2 h of the timeline case, a quarter more and the
# export. Stated: the model would charge the whole matrix at both sizes.
CUSTOM_FLEET_FIELDS["tidehunter-1k-rest"] = {"reservation_hours": 4,
                                             "job_hours": {"tidehunter": 2.7}}


# Several owner processes per storage server (user, 28 Dec): each has one packed
# log, so a server's writes take as many streams as it runs owners. One and two
# per server, each case on a fill of its own. Not rows of the comparison.
# Registered last, so that no window number moves.
def _owner_streams_cases():
    cell = store_trial._cell
    reads = [cell("read", 1), cell("read", 64), cell("read", 16, batch=64)]
    writes = ([cell("write", callers) for callers in (1, 16, 32, 64)]
              + [cell("write", 16, batch=16), cell("write", 16, batch=64), cell("mixed", 64)])
    reads, writes = ([{**found, "name": f"{found['name']}-r{repeat}"}
                      for repeat in (1, 2) for found in part] for part in (reads, writes))
    keys = keys_of("tidehunter", 4096)
    return tuple((f"tidehunter-k{streams}", "tidehunter", keys, reads + writes,
                  {"owner_streams": streams, "restart_test": True, "put_stages": True}, ())
                 for streams in (1, 2))


CUSTOM_CASES["owner-streams"] = (4096, _owner_streams_cases)
# Expected 20 minutes around 50 for each case.
CUSTOM_FLEET_FIELDS["owner-streams"] = {"reservation_hours": 3, "job_hours": {"tidehunter": 2.0}}
# The TideHunter block's fleets: each holds before its first fill until Main has
# looked into its machines (`touch /run/th-release-fill` on the client), at most
# this long.
HOLD_BEFORE_FILL_SECONDS = 600
HELD_FLEETS = ("tidehunter-final", "tidehunter-tcp", "tidehunter-large-tuned",
               "tidehunter-large-net", "tidehunter-1k", "tidehunter-memory", "max-tidehunter",
               "max-tidehunter-tcp", "single-max", "tidehunter-4k", "tidehunter-tcp-arms",
               "tidehunter-1k-rest", "single-max-rest")


def _owner_streams(job):
    """`job` with `job["owner_streams"]` owner processes on each storage
    server, each with its share of the server's memory and NVMe-oF queues. Its
    cells that only write run in a session of their own, without a read-back,
    between two waits for idle data SSDs; a mixed cell reads, so it runs in the
    verified session before. The restart test proves acknowledged writes."""
    streams = job["owner_streams"]
    reread, = job["rereads"]
    if streams > 1:
        job.update(owner_count=streams * store_trial.STORAGE_HOSTS, owner_topology="spread",
                   owners_per_host=streams, live_io_queues=job["live_io_queues"] // streams,
                   archive_io_queues=store_trial.DEFAULT_ARCHIVE_IO_QUEUES // streams)
    # The client opens without a read-back only for cells that read nothing.
    reading = [any(found["mix"][kind] for kind in ("read", "get_many", "missing_read"))
               for found in reread["cells"]]
    reads = [found for found, reads_values in zip(reread["cells"], reading) if reads_values]
    written = [found for found, reads_values in zip(reread["cells"], reading) if not reads_values]
    writes = {"archive_io_queues": None, "queues": "writes", "cells": written,
              "unverified": True, "drain": True,
              "relocation": {"interval_seconds": RELOCATION_INTERVAL_SECONDS, "after_cells": 0}}
    job["rereads"] = ([{**reread, "queues": job.get("archive_io_queues", reread["queues"]),
                        "cells": reads}] if reads else []) + [writes]
    # A second reopen, and the two waits for idle SSDs.
    import store_trial_case
    job["case_limit_seconds"] += (
        store_trial.case_seconds(job["keys"], job["fill_floor_keys_per_second"], [])
        + 2 * store_trial_case.DRAIN_CAP_SECONDS)


def held(name, jobs):
    """`jobs` with the first one holding before its fill where the fleet does."""
    if name in HELD_FLEETS:
        jobs[0]["hold_before_fill_seconds"] = HOLD_BEFORE_FILL_SECONDS
        jobs[0]["case_limit_seconds"] += HOLD_BEFORE_FILL_SECONDS
    return jobs


def custom_jobs(selection, name):
    import store_trial_case
    if name == "tidehunter-final":
        return held(name, _tidehunter_final(selection))
    value_size, cases = CUSTOM_CASES[name]
    jobs = []
    for label, store, keys, cells, extra, more_queues in cases():
        size = extra.get("value_size", value_size)
        # A tuning case has no cells of its own: its sweep brings them.
        if name.endswith("-tuned"):
            label = f"{label}-tuned"
        if name == "kvrocks-1k":
            label = f"{label}-sub8"
        job = store_trial_case.make_job(selection, f"C{size}-{label}", store, size, keys,
                                        cells or [store_trial.RECENT_READ])
        # Equal memory (Main, 28 Dec): the client of every TideHunter job keeps
        # its normal limit in the write cells, the maxima and the restart test.
        if store.startswith("tidehunter"):
            job["normal_memory"] = True
        if name in ("tidehunter-1k", "tidehunter-1k-rest") and size == 1024:
            # 256 dirty keys a cell bound the index's unflushed versions.
            job["engine_override"] = {"max_dirty_keys": 256}
        if name == "tidehunter-1k-rest" and size == 1024:
            # An index flush of every cell at the client's limit stalls its lease
            # renewal for seconds: a 30 s lease rides it out (Main, 28 Dec). No
            # effect on a put; only a takeover may wait that long.
            job["remote_overrides"] = {"coordinator_lease_ms": 30_000}
        if (PICKED_TCP_ARCHIVE_IO_QUEUES and store == "tidehunter-tcp"
                and name in ("max-tidehunter-tcp", "tidehunter-large-net")):
            job["archive_io_queues"] = PICKED_TCP_ARCHIVE_IO_QUEUES
        if name.removesuffix("-tuned").removesuffix("-net") in SIZE_CASES:
            job["settings_override"] = {**SIZE_SETTINGS.get(store, {}), **job["settings_override"]}
            if store == "tikv":
                job["clients"] = 2
            if store == "valkey" and size == 1024:
                job["settings_override"]["maxmemory"] = str(VALKEY_1K_MEMORY_MIB * 1024**2)
        if extra.get("clients"):
            job["settings_override"] = {**job["settings_override"], **SIZE_SETTINGS.get(store, {})}
        if name in KVROCKS_COMPANION_FLEETS and store == "kvrocks":
            job["settings_override"] = {**job["settings_override"], **KVROCKS_COMPANIONS}
        if name == "kvrocks-1k":
            job["settings_override"] = {**job["settings_override"], **KVROCKS_SUBCOMPACTIONS}
        if name in NET_PINNED_FLEETS:
            job["client_cpus"] = NET_CLIENT_CPUS
            job["clients"] = 1
        job = store_trial_case.reopened({**job, **extra})
        if job.get("owner_streams"):
            _owner_streams(job)
        if job.get("max_throughput"):
            store_trial_max.finish_job(job)
        if name == "max-tidehunter" and TUNED:
            # Its loads, restart test and Sui run under the one final setting.
            settings = {"archive_io_queues": TUNED[1], "remote_overrides": {
                "target_inflight": TUNED[0],
                "live_nvme": {"max_inflight_bytes": WINDOW_PICK_BYTES}}}
            job["final_settings" if job.get("sui_trace") else "max_throughput"] = settings
        if job.get("restart_test"):
            import store_trial_restart
            job["case_limit_seconds"] += store_trial_restart.extra_seconds(job)
        if job.get("default_rewrite"):
            import store_trial_rewrite
            job["case_limit_seconds"] += store_trial_rewrite.EXTRA_SECONDS
        if name == "tikv-large" and not jobs:
            import tikv_two
            job = tikv_two.sweep(job, tikv_two.SIZE_VARIANTS)
        if job.get("loss_steps"):
            _loss_steps(job)
        if job.get("tune"):
            _tune(job)
        if job.get("worker_sweep"):
            _sweep(job)
        if job.get("thread_sweep"):
            _thread_sweep(job)
        if label in ("tidehunter-single", "tidehunter-single-max"):
            _split_single(job)
        if job.get("writes_from"):
            _rest_of_single(job)
        if job.get("reclaim_last"):
            _reclaim_last(job)
        if job.get("sui_trace"):
            job["case_limit_seconds"] = store_trial_sui.CASE_SECONDS
        if job.get("fq_reads"):
            _fq_session(job)
        if job.get("window_steps"):
            _window_steps(job)
        if job.get("gain"):
            _gain_sessions(job)
        if more_queues:
            job["rereads"].append({"archive_io_queues": MEMORY_QUEUES, "queues": MEMORY_QUEUES,
                                   "cells": list(more_queues)})
        if name in REOPENED_BATCHES:
            _reopen_batches(job)
        if name == "tidehunter-tcp-tuned":
            _qdisc_arms(job)
        if TUNED and (name.endswith("-tuned") or name in (*TUNED_SIZES, "tidehunter-large-net")):
            _tuned(job, TUNED)
        if name == "tidehunter-main-tuned":
            _index_map_arms(job)
        if name in ("tidehunter-main-tuned", "tidehunter-tcp-tuned"):
            _late_reads(job)
        if job.get("tcp_arms"):
            _tcp_arm_sessions(job)
        if job.get("queue_sweep"):
            _queue_sweep(job)
        if job.get("diagnostics_only"):
            # Its own fill, then only the diagnostic sessions: no rows.
            job["rereads"] = []
        if job.get("put_stages"):
            _put_stage_sessions(job)
        jobs.append(job)
    return held(name, jobs)


def case_hours(store, value_size):
    """Estimated hours of one store at one value size (see the assumptions)."""
    rate = ASSUMED_FILL.get(store, ASSUMED_FILL_OTHER)
    if value_size > 4096:
        rate = rate * 4096 // value_size
    cells = cells_of(value_size, store)
    # The reopened session reads every key back once before its cells.
    seconds = (keys_of(store, value_size) // rate
               + keys_of(store, value_size) // VERIFY_RATES.get(store, VERIFY_RATE)
               + CASE_OVERHEAD_SECONDS
               + sum(cell["seconds"] + CELL_GAP_SECONDS for cell in cells))
    return seconds / 3600


def fleets(value_sizes=(4096, 256, 1024, 16384, 65536)):
    """Cases in order, packed into fleets of at most `MAX_FLEET_HOURS`. The
    single-node line has one machine, so it has fleets of its own."""
    packed = []
    for vms in (1 + store_trial.STORAGE_HOSTS, FLEET_VMS["single"]):
        for value_size in value_sizes:
            open_fleet = None
            for store in stores_of(value_size):
                if (store == "tidehunter-single") != (vms == FLEET_VMS["single"]):
                    continue
                # Single-node at 4 KiB has a fleet of its own cases.
                if store == "tidehunter-single" and value_size == 4096:
                    continue
                hours = case_hours(store, value_size)
                # A third of spare time: the fill rates are assumed.
                limit = MAX_FLEET_HOURS / 1.3 - FLEET_OVERHEAD_SECONDS / 3600
                if open_fleet is None or open_fleet["case_hours"] + hours > limit:
                    open_fleet = {"value_size": value_size, "vms": vms, "cases": [], "case_hours": 0.0}
                    packed.append(open_fleet)
                open_fleet["cases"].append(store)
                open_fleet["case_hours"] += hours
    for fleet in packed:
        hours = fleet["case_hours"] + FLEET_OVERHEAD_SECONDS / 3600
        fleet["expected_hours"] = hours
        fleet["reservation_hours"] = min(MAX_FLEET_HOURS, int(hours * 1.3) + 1)
        fleet["expected_usd"] = fleet["vms"] * hours * VM_USD_PER_HOUR
        fleet["ceiling_usd"] = (fleet["vms"] * fleet["reservation_hours"] * VM_USD_PER_HOUR
                                * CEILING_FACTOR)
    return packed


def main():
    total = [0.0, 0.0]
    print(f"{'size':>6} {'VMs':>3} {'hours':>5} {'resv':>4} {'USD':>7} {'ceil':>7}  stores")
    for fleet in fleets():
        total[0] += fleet["expected_usd"]
        total[1] += fleet["ceiling_usd"]
        print(f"{fleet['value_size']:>6} {fleet['vms']:>3} {fleet['expected_hours']:>5.1f} "
              f"{fleet['reservation_hours']:>4} {fleet['expected_usd']:>7.0f} "
              f"{fleet['ceiling_usd']:>7.0f}  {' '.join(fleet['cases'])}")
    print(f"total expected USD {total[0]:.0f}, ceiling USD {total[1]:.0f}")
    for size in DATA_BYTES:
        print(f"{size}: {len(cells_of(size, 'tidehunter'))} cells ({len(cells_of(size, 'kvrocks'))} "
              f"without write batches), keys {keys_of('kvrocks', size)}, "
              f"valkey {valkey_keys(size)} ({valkey_keys(size) * size / 1e9:.0f} GB)")


if __name__ == "__main__":
    main()
