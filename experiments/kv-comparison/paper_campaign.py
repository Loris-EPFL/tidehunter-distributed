"""W4 paper replica: the paper's evaluation client on native and distributed
TideHunter, packaged and run by the cloud controller.

One harness case per (backend, value size): a fill, the paper's cooldown, then
the measured workloads with `--reuse`. The paper stress client
(`benchmarks/paper-benchmark`) is a vendored driver; this module builds the
reviewed job list and runs the binary sequence on the coordinator host. It
never re-derives the client's workload semantics.

Memory-scaled replica (plan section 2.2): the usable RAM and the data scale by
the same factor, so data:RAM and index:RAM equal the paper's at every value
size. The scale point is a single constant set so the parent can move it after
the rehearsal.

Labelled deviation from the paper client's defaults, equal on both backends:
each --reuse workload phase carries a 900 s open allowance
(PAPER_OPEN_ALLOWANCE_SECONDS) so a slow reopen is measured, not killed.
"""
import csv
from datetime import datetime, timezone
import hashlib
import json
import math
import os
import re
import signal
import statistics
import subprocess
import sys
import threading
import time
import urllib.request
from pathlib import Path

import cloud_campaign
import fabric_counters
import matched_settings

# The W4 paper scale: no memory cap on any host. Every host keeps its full RAM
# and the dataset exceeds the native host's RAM instead: PAPER_HOST_RAM_BYTES
# is the measured MemAvailable of an uncapped z4m-highmem-16 host (117.4 GiB),
# and 150 GB of keys and values is 1.19 x that. A distributed owner holds a
# fifth (30 GB) in its own 117 GiB, so distributed has 6 x the aggregate RAM
# (labelled in the report).
PAPER_HOST_RAM_BYTES = 117 * 1024**3
PAPER_DATA_BYTES = 150_000_000_000

PAPER_VALUE_SIZES = (64, 128, 1024)
# The paper's generator runs 36 client threads on a 48-thread host (§6.1;
# benchmarks/paper-benchmark/generator/src/main.rs). Scaled to the 16-vCPU
# z4m-highmem-16 hosts at the same ratio, 36 x 16 / 48 = 12. At 36 the client
# oversubscribed 16 vCPUs 2.25 x before TideHunter's own background threads.
PAPER_THREADS = 12
PAPER_KEY_BYTES = 32          # the paper's fixed key size
# Device-tier qualification follows the controller's cold-read ratio rule
# (`cloud_controller.qualify_media_evidence`): a read row is device-served
# only when the summed device read operations per successful read are at
# least this fraction.
DEVICE_READ_RATIO_MIN = cloud_campaign.COLD_DEVICE_READ_RATIO
DEVICE_READ_RATIO_REASON = "cold_read_ratio_below_threshold"
# A measured-phase after host snapshot starts at the RAW marker; if owner
# telemetry is still in flight behind an earlier snapshot and delays the actual
# request beyond this bound, the device bracket is flagged instead of claimed.
DEVICE_SNAPSHOT_AFTER_MAX_DELAY_SECONDS = 1.0
# Batch client frame contract (FRAME_CAP and RAW fields). The client checks a
# batch against the prepared owner limits before any phase and prints the same
# bounds; the planner admits its emitted k values against this formula.
BATCH_HEADER_BYTES = 96
BATCH_MEMBER_HEADER_BYTES = 8
BATCH_NATIVE_RECORD_HEADER_BYTES = 4
BATCH_GROUP_HEADER_BYTES = 16
BATCH_FRAME_HEADER_BYTES = 8
BATCH_CLI_MAX_OPERATIONS = 256
PAPER_COOLDOWN_SECONDS = 600  # the paper's 10-minute cooldown
PAPER_GAP_SECONDS = 30        # the gap between measured workloads
PAPER_FRAG_BYTES = 1024**3    # Tidehunter fragment size; the client default
PAPER_COORDINATOR_CACHE_BYTES = 1024**3  # "cache on": the reviewed W2 value
# The W4 measurement bound is 3 minutes per workload (a labelled deviation from
# the paper's 10 minutes); the rehearsal runs a few seconds.
PAPER_MEASUREMENT_SECONDS = 180
PAPER_REHEARSAL_MEASUREMENT_SECONDS = 10
PAPER_REHEARSAL_COOLDOWN_SECONDS = 10
PAPER_REHEARSAL_GAP_SECONDS = 2
# The lifecycle rehearsal fills at the conservative W1 distributed put rate
# (~84k/s at c8), so a 60 s fill is about 5 million keys.
PAPER_LIFECYCLE_FILL_SECONDS = 60
PAPER_CONSERVATIVE_FILL_RATE = 84_000
# The fill-rate rehearsal bounds each fill to three minutes through the client's
# time-bound mixed phase at read_percentage 0 (pure fresh-key inserts).
PAPER_FILLRATE_SECONDS = 180

# The client's 128 GiB periodic-snapshot default, equal on both backends. A
# 1 GiB cadence (an earlier labelled deviation) made a size-triggered snapshot
# of a larger-than-memory index run during measured workloads: in native
# 128 B (seal 280d550c) one insert blocked about 1.7 h in mix50-get-t2 and the
# close took about 73 min. A --reuse reopen now replays the WAL tail since the
# last snapshot; the open allowance below covers it.
PAPER_SNAPSHOT_WRITTEN_BYTES = 128 * 1024**3
# The paper generator's Large Table dirty-key bound per cell
# (benchmarks/paper-benchmark/generator/src/main.rs DEFAULT_MAX_DIRTY_KEYS).
# The client default 16384 x 131072 cells never flushes a cell during a
# 150 GB fill: native 64 B (seal 1aecc99a) reached 122 GB anonymous memory and
# the kernel OOM killer stopped it. The distributed coordinator holds the
# index (owners keep only value logs) and builds it from these same client
# db_parameters (kv-research open_with_native_index), so both clients take it.
PAPER_MAX_DIRTY_KEYS = 1024
# A slow reopen is measured, not killed: every --reuse workload phase carries
# this open allowance on top of its measurement time and the 120 s reserve.
PAPER_OPEN_ALLOWANCE_SECONDS = 900
# NVMe-oF RDMA I/O queue depth of the distributed paper client. Each controller
# registers one memory-region pool of queue_size entries per I/O queue, and the
# coordinator keeps one controller per owner export; every writing invocation
# adds one export per owner. At the default 4 x 128 the coordinator's RDMA
# device refused the 31st controller ("failed to initialize MR pool sized 128",
# ENOMEM) in the 12th invocation (rehearsals bccb3b65, 9a577802, uncapped
# 280d550c). The client keeps at most 32 requests in flight per lane
# (max_inflight_requests), so a 32-entry queue loses no depth and the same
# device budget holds 4 x as many controllers.
PAPER_LIVE_QUEUE_SIZE = 32

# Parallel-regime campaign (PARALLEL-PLAN sections 1-5): three windows over the
# same 360 GB dataset. Native -16 holds the dataset above its 112 GiB page
# cache; the -48 host holds it whole. The two native labels are separate rows
# and are never mixed.
PARALLEL_DATA_BYTES = 360_000_000_000
PARALLEL_VALUE_SIZES = (1024, 65536)
PARALLEL_FILL_THREADS = 12
PARALLEL_MEASUREMENT_SECONDS = 60
PARALLEL_GAP_SECONDS = 30
# Caller points of one window (PARALLEL-PLAN section 4.1). The c16/c64 pair
# brackets the campaign-B knee; c256 is the point most likely to be
# client-bound on 16 vCPU, and the derived in-flight check names it.
# The plan's drop ranks in one switch. Rank 1 drops the 64 KiB read c256 cell,
# rank 2 the 64 KiB mix50 c1 cell, rank 3 the 1 KiB read repetitions 2-3.
PARALLEL_DROPPED_RANKS = ()


def _parallel_caller_sets(dropped):
    """Caller tuples after the given drop ranks (the reviewed matrix builder)."""
    dropped = set(dropped)
    return (
        {1024: (1, 4, 16, 64, 256),
         65536: (1, 16, 64) + (() if 1 in dropped else (256,))},
        {1024: (1, 16, 64),
         65536: ((16,) if 2 in dropped else (1, 16))},
        {1024: (1, 16, 64), 65536: (1, 64)},
        (1,) if 3 in dropped else (1, 2, 3),
    )


PARALLEL_REPEAT_CALLERS = {1024: (16, 64)}
# The reopen bound that selects the 4 h or 4.5 h window 1 reservation.
PARALLEL_REOPEN_BOUND_SECONDS = 200
# Snapshot cadence: the client default 128 GiB, the W4-P proven value. A 1 GiB
# cadence on a 360 GB fill means about 360 snapshots of a 14.4 GB index, and the
# W4-P evidence is a 1.7 h insert stall at 1 GiB against no stall at 128 GiB.
# No forced snapshot at fill or cell end: neither the native engine nor the
# coordinator exposes a one-shot snapshot trigger to the client, so the WAL tail
# is measured per cell instead (H3 reopen_seconds, go/no-go 200 s).
PARALLEL_SNAPSHOT_WRITTEN_BYTES = 128 * 1024**3
# Per-host page-cache caps of the plan section 2.
PARALLEL_NATIVE_CACHE_BYTES = 112 * 1024**3
PARALLEL_COORDINATOR_CACHE_BYTES = 112 * 1024**3
PARALLEL_OWNER_CACHE_BYTES = 80 * 1024**3
PARALLEL_NATIVE48_CACHE_BYTES = 350 * 1024**3
# Measured fill rates (puts/s) of PARALLEL-PLAN section 5. Planning only; the
# fill-rate trace of a rehearsal replaces them per dataset.
PARALLEL_FILL_RATES = {
    ("dist", 1024): 118_855, ("dist", 65536): 38_143,
    ("native", 1024): 739_922, ("native", 65536): 19_135,
    ("native48", 1024): 739_922, ("native48", 65536): 19_135,
}

# Dry-run planning rates. The fill dominates a paper case. The distributed rate
# lies between the W4-K 64 B put rates at 8 callers (131k/s) and 36 callers
# (203k/s); the fill deadline is twice the planned time. The native rate is the
# single-host planning estimate. They never enter a measured row.
DRY_RUN_DIST_FILL_RATE = 150_000   # 12-caller distributed fill planning rate (64 B)
DRY_RUN_NATIVE_FILL_RATE = 200_000  # native single-host planning estimate

SELECTIONS = {
    "campaign_b_w4_paper_native": "native",
    "campaign_b_w4_paper_dist": "dist",
    "campaign_b_w4_paper_rehearsal": "rehearsal",
}
NATIVE = "campaign_b_w4_paper_native"
DIST = "campaign_b_w4_paper_dist"
REHEARSAL = "campaign_b_w4_paper_rehearsal"


def scale_factor():
    """s = host RAM / 256 GiB, the paper's machine size."""
    return PAPER_HOST_RAM_BYTES / (256 * 1024**3)


def paper_max_maps():
    """Tidehunter map cache: round(100 x s) 1 GiB fragments (plan section 2.2)."""
    return max(1, round(100 * scale_factor()))


def paper_entries(value_size):
    """The dataset entries at one value size: data / (key + value)."""
    return PAPER_DATA_BYTES // (PAPER_KEY_BYTES + value_size)


def parallel_entries(value_size, data_bytes=None):
    """The parallel dataset entries at one value size (360 GB of keys+values)."""
    return (PARALLEL_DATA_BYTES if data_bytes is None else data_bytes) // (
        PAPER_KEY_BYTES + value_size)


def _parallel_workload(kind, callers, repeat=1):
    """One measured workload of a parallel window, with its caller count."""
    workload = _workload(
        f"{kind}-c{callers}" + (f"-r{repeat}" if repeat != 1 else ""), "get",
        {"read": 100, "mix50": 50, "write": 0}[kind], 0.0)
    workload["kind"] = kind
    workload["callers"] = callers
    if kind != "read":
        # Puts overwrite existing keys: a put-new arm would grow the dataset
        # past the scale point (PARALLEL-PLAN section 4).
        workload["overwrite_ratio"] = 1.0
    return workload


def parallel_workloads(value_size):
    """The measured workloads of one (backend, value size) parallel case.

    Order: read curves with the three repetition cells adjacent, then mixes,
    then puts (PARALLEL-PLAN section 4). Repetitions 2 and 3 at the two
    pre-declared crossover shapes are adjacent processes over the same --reuse
    path, so their spread is reopen plus engine noise, never a refill.
    """
    workloads = []
    read_callers, mix_callers, put_callers, repeat_indices = _parallel_caller_sets(
        PARALLEL_DROPPED_RANKS)
    repeat_callers = PARALLEL_REPEAT_CALLERS.get(value_size, ())
    for callers in read_callers[value_size]:
        # The pre-declared crossover repetitions exist only at 1 KiB (the Sui
        # size); 64 KiB runs every read point once (PARALLEL-PLAN section 8).
        repeats = (repeat_indices if callers in repeat_callers else (1,))
        for repeat in repeats:
            workloads.append(_parallel_workload("read", callers, repeat))
    workloads.extend(_parallel_workload("mix50", callers)
                     for callers in mix_callers[value_size])
    workloads.extend(_parallel_workload("write", callers)
                     for callers in put_callers[value_size])
    return workloads


def parallel_pack_workloads():
    """The five measured shapes of one parallel-pack fill.

    Order follows the plan: read c1/c16/c64, then the overwrite put at c64,
    then mix50 at c16. Puts overwrite existing keys (overwrite_ratio 1.0), so
    the dataset never grows past the scale point.
    """
    return [_parallel_workload("read", 16), _parallel_workload("read", 64),
            _parallel_workload("write", 64), _parallel_workload("mix50", 16),
            _parallel_workload("read", 1)]


def parallel_pack_wide_workloads():
    """The eight measured shapes of one parallel-pack-wide fill.

    Order: read c16/c8/c4/c1, then mix50 c8/c16, then the overwrite puts at
    c8/c16. Puts overwrite existing keys (overwrite_ratio 1.0), so the dataset
    never grows past the scale point.
    """
    return [_parallel_workload("read", 16), _parallel_workload("read", 8),
            _parallel_workload("read", 4), _parallel_workload("read", 1),
            _parallel_workload("mix50", 8), _parallel_workload("mix50", 16),
            _parallel_workload("write", 8), _parallel_workload("write", 16)]


def _device_batch_workload(kind, callers, k):
    """One batched write or read row of the device-tier fills."""
    workload = _parallel_workload(kind, callers)
    field = "write_batch_size" if kind == "write" else "read_batch_size"
    workload[field] = k
    workload["name"] = f"{kind}-batch-k{k}-c{callers}"
    if kind == "read":
        workload["read_mode"] = "get"
    return workload


def parallel_device_batch_workloads():
    """The eight batched rows added to every device-tier fill on both arms."""
    return [
        _device_batch_workload("write", 16, 4),
        _device_batch_workload("write", 16, 16),
        _device_batch_workload("write", 16, 64),
        _device_batch_workload("write", 1, 16),
        _device_batch_workload("read", 16, 4),
        _device_batch_workload("read", 16, 16),
        _device_batch_workload("read", 16, 64),
        _device_batch_workload("read", 1, 16),
    ]


def parallel_device_window_workloads():
    """The two distributed write-c16 window controls of the first fill."""
    workloads = []
    for k in (1, 16):
        workload = _device_batch_workload("write", 16, k)
        workload["name"] = f"write-window-k{k}-c16"
        workload["leased_write_window"] = 1
        workloads.append(workload)
    return workloads


def parallel_readahead_workloads():
    """The four read/mix rows of one readahead A/B device-tier case.

    Order is read c1, read c4, read c16, then mix50 c16 (reads first). The
    caller count is capped at 16.
    """
    return [_parallel_workload("read", 1), _parallel_workload("read", 4),
            _parallel_workload("read", 16), _parallel_workload("mix50", 16)]


def parallel_readahead_window_workloads():
    """The four leading window controls of the 4 KiB default-readahead cluster case.

    They run immediately after the fill, before any read or mix row, so the
    200 s reopen bound can never skip them. Each pair is one write c16 k1 or
    write-batch c16 k16 with the default window and with leased_write_window=1.
    """
    workloads = []
    for name, k, window in (
            ("write-c16-k1", 1, None),
            ("write-c16-k1-window1", 1, 1),
            ("write-batch-c16-k16", 16, None),
            ("write-batch-c16-k16-window1", 16, 1)):
        workload = _device_batch_workload("write", 16, k)
        workload["name"] = name
        workload["window_control"] = True
        if window is not None:
            workload["leased_write_window"] = window
        workloads.append(workload)
    return workloads


def parallel_device_fresh_batched_read_workloads():
    """The four batched read rows for a fresh-fill case (no preceding writes)."""
    return [workload for workload in parallel_device_batch_workloads()
            if workload["kind"] == "read"]


def parallel_device_workloads(*, post_write_read=True,
                              fresh_batched_reads=False):
    """The device-tier fill rows: base shapes, batched rows and a post-read.

    Order by default: read c16/c8/c4/c1, then mix50 c8/c16, then the four
    batched writes, the plain read-c16-post row, then the four batched reads.
    `read-c16-post` measures a plain read after every write phase. With
    `fresh_batched_reads=True` the four batched read rows run first, directly
    on the fresh fill, so batched reads can be separated from post-write WAL
    history. No pure single-key write row: mix50 writes while the read rows
    measure the device reads, and every row still reports its device write
    bytes.
    """
    base = [_parallel_workload("read", 16), _parallel_workload("read", 8),
            _parallel_workload("read", 4), _parallel_workload("read", 1),
            _parallel_workload("mix50", 8), _parallel_workload("mix50", 16)]
    batch = parallel_device_batch_workloads()
    writes = [workload for workload in batch if workload["kind"] == "write"]
    reads = [workload for workload in batch if workload["kind"] == "read"]
    post = []
    if post_write_read:
        workload = _parallel_workload("read", 16)
        workload["name"] = "read-c16-post"
        post.append(workload)
    if fresh_batched_reads:
        return [*reads, *base, *writes, *post]
    return [*base, *writes, *post, *reads]


def batch_encoded_bytes(k, value_size, key_len=PAPER_KEY_BYTES):
    """Encoded bytes of one complete batch of k member records."""
    if type(k) is not int or k <= 0:
        raise ValueError("batch size must be a positive integer")
    per_member = (BATCH_MEMBER_HEADER_BYTES + BATCH_NATIVE_RECORD_HEADER_BYTES
                  + key_len + value_size)
    return BATCH_HEADER_BYTES + k * per_member


def batch_group_encoded_bytes(batch_bytes):
    """Group payload bytes of one batch, including the group header."""
    return BATCH_GROUP_HEADER_BYTES + (
        (batch_bytes + BATCH_FRAME_HEADER_BYTES + 7) // 8) * 8


def batch_frame_bytes(group_bytes):
    """Physical 4 KiB-aligned live frame bytes enclosing one group."""
    return ((group_bytes + BATCH_FRAME_HEADER_BYTES + 4095) // 4096) * 4096


def batch_k_bound(value_size, *, max_operations, max_encoded_bytes,
                  group_max_encoded_bytes, key_len=PAPER_KEY_BYTES):
    """Largest k the owner frame, batch bytes and operations caps admit."""
    for name, value in (("max_operations", max_operations),
                        ("max_encoded_bytes", max_encoded_bytes),
                        ("group_max_encoded_bytes", group_max_encoded_bytes)):
        if type(value) is not int or value <= 0:
            raise ValueError(name + " must be a positive integer")
    max_frame_bytes = ((group_max_encoded_bytes + BATCH_FRAME_HEADER_BYTES + 4095)
                       // 4096) * 4096
    for k in range(min(BATCH_CLI_MAX_OPERATIONS, max_operations), 0, -1):
        batch = batch_encoded_bytes(k, value_size, key_len)
        if batch > max_encoded_bytes:
            continue
        group = batch_group_encoded_bytes(batch)
        if group > group_max_encoded_bytes:
            continue
        if batch_frame_bytes(group) > max_frame_bytes:
            continue
        return k
    raise ValueError("no batch size fits the owner frame cap")


def parallel_pack_cache_off_workloads():
    """The 1 KiB coordinator-cache-off rows: read c16 and c64.

    The names carry `-cacheoff`: the runner writes every phase log under the
    workload name, and the report rows must be distinguishable from the
    cache-on rows without reading the document.
    """
    workloads = [_parallel_workload("read", 16), _parallel_workload("read", 64)]
    for workload in workloads:
        workload["name"] += "-cacheoff"
    return workloads


def _resolve_fill_rate(kind, value_size, fill_rate=None):
    """The planning fill rate of one (fleet, size), never a silent default."""
    resolved = (fill_rate if fill_rate is not None
                else PARALLEL_FILL_RATES.get((kind, value_size)))
    if resolved is None:
        raise ValueError(
            f"a fill rate is required for {kind} at {value_size} bytes")
    return resolved


def parallel_job(selection, kind, *, backend, value_size, client_backend, group,
                 label, workloads=None, cache_off_workloads=(),
                 frame_packing="off", fill_rate=None, data_bytes=None,
                 coordinator_cache_bytes=None, fair_question="parallel",
                 cache_off_after=None, device_read_evidence=False,
                 batch_limits=None):
    """One paper harness case of a parallel window: fill, reopen, workloads.

    `kind` is the fleet label (`dist`, `native`, `native48`); the backend is the
    fleet's controller backend, while the client backend names the paper
    client's engine side. `frame_packing` is a job-level arm: the prepared
    distributed document carries it, and the engine accepts `pack` only with
    the native durability tier (remote_db.rs). `cache_off_workloads` runs after
    the cache-on workloads against a second document with the coordinator
    read cache at zero.
    """
    entries = parallel_entries(value_size, data_bytes)
    paper = {
        "client_backend": client_backend,
        "cooldown_seconds": 0,
        "measurement_seconds": PARALLEL_MEASUREMENT_SECONDS,
        "gap_seconds": PARALLEL_GAP_SECONDS,
        "workloads": workloads or parallel_workloads(value_size),
        "write_threads": PARALLEL_FILL_THREADS,
        "fill_rate": _resolve_fill_rate(kind, value_size, fill_rate),
        "snapshot_written_bytes": PARALLEL_SNAPSHOT_WRITTEN_BYTES,
        "measure_open": True,
        "parallel": True,
    }
    if cache_off_workloads:
        paper["cache_off_workloads"] = list(cache_off_workloads)
    if cache_off_after is not None:
        paper["cache_off_after_workloads"] = cache_off_after
    if device_read_evidence:
        # Device-tier rows: record the raw device counters around each measured
        # phase so read qualification and device write bytes come from the
        # counters, never a cache assumption. Absent on older cells, whose
        # reviewed digests must not change.
        paper["device_read_evidence"] = True
        paper["pause_between_phases_seconds"] = DEVICE_MARKER_PAUSE_SECONDS
    job = _paper_job(selection, group, label, backend=backend,
                     value_size=value_size, mode="case", entries=entries,
                     writes_per_thread=entries // PARALLEL_FILL_THREADS,
                     batch_limits=batch_limits, **paper)
    job["frame_packing"] = frame_packing
    if coordinator_cache_bytes is not None:
        job["coordinator_cache_bytes"] = coordinator_cache_bytes
    job.update(fair_question=fair_question, fair_label=label,
               fair_role="source", fair_family=kind)
    return job

def _workload(name, read_mode, read_percentage, zipf):
    return {"name": name, "read_mode": read_mode,
            "read_percentage": read_percentage, "zipf": zipf}


# Each --reuse invocation restarts the write counter at parameters.writes (main.rs
# run_mixed_operations), so the mix50 and write workloads insert over the same
# key range; a later writing workload overwrites the earlier one's keys instead
# of adding fresh ones. Recorded in each writing workload's evidence.
_WRITE_OFFSET_REUSE = ("restarts at parameters.writes each invocation; overwrites "
                       "the prior writing workload's keys")


def paper_workloads():
    """The 13 measured workloads of one case, in execution order.

    Order: read-get/exists/lt at theta 0 then 2, mix50-get/exists/lt at theta 0
    then 2, then write once. The write workload is theta-independent in this
    client: with the default delete_ratio = overwrite_ratio = 0 every write
    branch is a fresh sequential insert, which never consults the Zipf draw
    (main.rs `run_mixed_operations`). The Lt workloads are also theta-
    independent here: Lt query keys are uniform-random, not Zipf-selected; both
    theta rows are kept because the plan names them. The reverse iterator is
    the `lt` mode (Lt(1)): the largest key strictly below the query key and
    its value, one pair, as the paper's read operation defines it. The E7
    digest queries a deeper Lt(4) set for a stronger equivalence check.

    Labelled deviation: each mix50 and write workload restarts the write counter
    at the same offset, so a later writing workload overwrites the earlier one's
    keys rather than inserting into a growing dataset. Each carries
    `write_offset_reuse` in its evidence.
    """
    workloads = []
    for mode, percentage, prefix in (
            ("get", 100, "read"), ("exists", 100, "read"), ("lt", 100, "read"),
            ("get", 50, "mix50"), ("exists", 50, "mix50"), ("lt", 50, "mix50")):
        op = mode.split(":")[0]
        for theta in (0.0, 2.0):
            tag = "t0" if theta == 0.0 else "t2"
            workload = _workload(f"{prefix}-{op}-{tag}", mode, percentage, theta)
            if percentage < 100:
                workload["write_offset_reuse"] = _WRITE_OFFSET_REUSE
            workloads.append(workload)
    # The write workload: read_percentage 0 makes every mixed operation a write.
    write = _workload("write", "get", 0, 0.0)
    write["write_offset_reuse"] = _WRITE_OFFSET_REUSE
    workloads.append(write)
    return workloads


def _cache_off_workloads():
    """The distributed extra rows: read-get at theta 0 and 2 with the
    coordinator read cache off (a second prepared document, same dataset)."""
    return [_workload("read-get-t0-cacheoff", "get", 100, 0.0),
            _workload("read-get-t2-cacheoff", "get", 100, 2.0)]


def _case_id(group, label, repeat, job):
    identity = hashlib.sha256(json.dumps(
        {key: value for key, value in job.items() if key != "case_id"},
        sort_keys=True, separators=(",", ":")).encode()).hexdigest()[:20]
    return f"{group}-{label}-r{repeat}-{identity}"


def _paper_job(selection, group, label, *, backend, value_size, mode,
               entries, writes_per_thread, repeat=0, owner_count=5,
               batch_limits=None, **paper):
    """One paper job. `backend` is the fleet backend that admits the case; the
    paper client backend lives in `paper["client_backend"]`."""
    job = {
        "case_kind": "paper_case",
        "selection": selection,
        "group": group,
        "backend": backend,
        "repeat": repeat,
        "profile": f"{group}-{label}-r{repeat}",
        "cohort": "primary_rf1",
        "value_size": value_size,
        "keys": entries,
        "paper": {"mode": mode, "value_size": value_size,
                  "entries": entries, "writes_per_thread": writes_per_thread,
                  "threads": PAPER_THREADS, "key_len": PAPER_KEY_BYTES,
                  "max_maps": paper_max_maps(), "frag_bytes": PAPER_FRAG_BYTES,
                  **paper},
    }
    if backend == "tidehunter_nvme_rdma":
        job.update(owner_count=owner_count,
                   coordinator_cache_bytes=PAPER_COORDINATOR_CACHE_BYTES,
                   nvmeof_route="live",
                   owner_wal_geometry="paper", history_persistence="wal_replay",
                   live_io_queue_size=PAPER_LIVE_QUEUE_SIZE,
                   remote_config_overrides=dict(cloud_campaign.CAMPAIGN_B_ARM_P_OVERRIDES))
    if batch_limits is not None:
        job["batch_limits"] = dict(batch_limits)
    job["case_id"] = _case_id(group, label, repeat, job)
    return job


def make_jobs(selection):
    """The reviewed W4 paper job list of one selection, in execution order."""
    if selection not in SELECTIONS:
        raise ValueError("unknown paper selection: " + str(selection))
    kind = SELECTIONS[selection]
    if kind == "rehearsal":
        return _rehearsal_jobs()
    backend = "native" if kind == "native" else "tidehunter_nvme_rdma"
    group = "CBPN" if kind == "native" else "CBPD"
    jobs = []
    for value_size in PAPER_VALUE_SIZES:
        entries = paper_entries(value_size)
        writes_per_thread = entries // PAPER_THREADS
        paper = {
            "client_backend": "thdb" if kind == "native" else "dist",
            "cooldown_seconds": PAPER_COOLDOWN_SECONDS,
            "measurement_seconds": PAPER_MEASUREMENT_SECONDS,
            "gap_seconds": PAPER_GAP_SECONDS,
            "workloads": paper_workloads(),
        }
        if kind == "dist":
            paper["cache_off_workloads"] = _cache_off_workloads()
        jobs.append(_paper_job(selection, group, f"paper-{kind}-{value_size}",
                               backend=backend, value_size=value_size, mode="case",
                               entries=entries, writes_per_thread=writes_per_thread,
                               **paper))
    ids = [job["case_id"] for job in jobs]
    if len(ids) != len(set(ids)):
        raise ValueError("duplicate paper case ID")
    return jobs


def parallel_rehearsal_jobs(selection, *, owner_count=1, group="PARREH",
                           frame_packing="off"):
    """The cheap distributed rehearsal: open/fill/reuse x3 plus the digest pair.

    Two hosts (coordinator plus one owner) prove the distributed paper path
    before window 1: three open/fill/close cycles, then the E7 digest of the
    native and distributed legs over one tiny dataset.
    """
    entries = PAPER_LIFECYCLE_FILL_SECONDS * PAPER_CONSERVATIVE_FILL_RATE
    jobs = [
        _paper_job(selection, group, "lifecycle",
                   backend="tidehunter_nvme_rdma", value_size=64,
                   mode="lifecycle", entries=entries,
                   writes_per_thread=entries // PAPER_THREADS, cycles=3,
                   client_backend="dist", measurement_seconds=0,
                   cooldown_seconds=0, gap_seconds=0,
                   owner_count=owner_count, fill_rate=PAPER_CONSERVATIVE_FILL_RATE),
    ]
    tiny = PAPER_THREADS * 1_000
    jobs.append(_paper_job(
        selection, group, "digest", backend="tidehunter_nvme_rdma",
        value_size=64, mode="digest", entries=tiny,
        writes_per_thread=tiny // PAPER_THREADS, client_backend="dist",
        measurement_seconds=0, cooldown_seconds=0, gap_seconds=0,
        owner_count=owner_count, digest_compare=True,
        fill_rate=PAPER_CONSERVATIVE_FILL_RATE))
    for job in jobs:
        job.update(fair_question="parallel", fair_role="source",
                   fair_family="rehearsal")
        job["frame_packing"] = frame_packing
    return jobs


def _rehearsal_jobs():
    """The W4 paper rehearsal: tiny datasets, error-prone cases first.

    (a) distributed open -> fill -> close, three cycles;
    (b) Get/Exists/Lt digests native vs distributed;
    (c) memory-cap proof per role with the owner anonymous memory recorded;
    (d) distributed paper-caller fill rate, three minutes each at 64 B and 1 KB;
    (e) one short case per backend running every workload once.
    """
    jobs = []
    tiny = PAPER_THREADS * 1_000
    lifecycle_entries = PAPER_LIFECYCLE_FILL_SECONDS * PAPER_CONSERVATIVE_FILL_RATE
    lifecycle_writes = lifecycle_entries // PAPER_THREADS
    # (a) lifecycle: three open/fill/close cycles on one prepared fleet.
    jobs.append(_paper_job(REHEARSAL, "CBPR", "lifecycle",
                           backend="tidehunter_nvme_rdma", value_size=64,
                           mode="lifecycle", entries=lifecycle_entries,
                           writes_per_thread=lifecycle_writes, cycles=3,
                           client_backend="dist", measurement_seconds=0,
                           cooldown_seconds=0, gap_seconds=0))
    # (b) digest: native and distributed over the same tiny dataset.
    jobs.append(_paper_job(REHEARSAL, "CBPR", "digest",
                           backend="tidehunter_nvme_rdma", value_size=64,
                           mode="digest", entries=tiny,
                           writes_per_thread=tiny // PAPER_THREADS,
                           client_backend="dist", measurement_seconds=0,
                           cooldown_seconds=0, gap_seconds=0,
                           digest_compare=True))
    # (c) memory cap: a distributed fill with the owner anonymous memory sampled.
    jobs.append(_paper_job(REHEARSAL, "CBPR", "memcap",
                           backend="tidehunter_nvme_rdma", value_size=64,
                           mode="memcap", entries=tiny * 4,
                           writes_per_thread=(tiny * 4) // PAPER_THREADS,
                           client_backend="dist", measurement_seconds=0,
                           cooldown_seconds=0, gap_seconds=0,
                           owner_anon_samples=3))
    # (d) fill rate: three minutes each at 64 B and 1 KB, one size per case.
    # A case prepares the fleet once: the guest keys the prepared owner state
    # (TLS material, cells) by case, so a second prepare inside one case
    # collides (rehearsal 7ac49045: FileExistsError on cells/<case>/tls).
    for size in (64, 1024):
        jobs.append(_paper_job(REHEARSAL, "CBPR", f"fillrate-{size}",
                               backend="tidehunter_nvme_rdma", value_size=size,
                               mode="fillrate", entries=tiny,
                               writes_per_thread=tiny // PAPER_THREADS,
                               client_backend="dist", measurement_seconds=0,
                               cooldown_seconds=0, gap_seconds=0,
                               fillrate_seconds=PAPER_FILLRATE_SECONDS))
    # (e) one short case per backend running every workload once.
    for kind, backend in (("native", "native"), ("dist", "tidehunter_nvme_rdma")):
        paper = {
            "client_backend": "thdb" if kind == "native" else "dist",
            "cooldown_seconds": PAPER_REHEARSAL_COOLDOWN_SECONDS,
            "measurement_seconds": PAPER_REHEARSAL_MEASUREMENT_SECONDS,
            "gap_seconds": PAPER_REHEARSAL_GAP_SECONDS,
            "workloads": paper_workloads(),
        }
        if kind == "dist":
            # The W4-P distributed case reprepares a cache-off document on the
            # same dataset; rehearse that path too.
            paper["cache_off_workloads"] = _cache_off_workloads()
        jobs.append(_paper_job(REHEARSAL, "CBPR", f"workloads-{kind}",
                               backend=backend, value_size=64, mode="case",
                               entries=tiny, writes_per_thread=tiny // PAPER_THREADS,
                               **paper))
    ids = [job["case_id"] for job in jobs]
    if len(ids) != len(set(ids)):
        raise ValueError("duplicate paper rehearsal case ID")
    return jobs


def dry_run_case_minutes(job):
    """The planned minutes of one paper case, from its own parameters.

    The fill dominates. The rate is the documented planning assumption for the
    client backend; the parent refines it with the rehearsal's measured rate.
    """
    paper = job["paper"]
    rate = (DRY_RUN_NATIVE_FILL_RATE if paper["client_backend"] == "thdb"
            else DRY_RUN_DIST_FILL_RATE)
    seconds = paper["entries"] / rate
    seconds += paper.get("cooldown_seconds", 0)
    seconds += len(paper.get("workloads", ())) * paper.get("measurement_seconds", 0)
    seconds += len(paper.get("cache_off_workloads", ())) * paper.get("measurement_seconds", 0)
    seconds += (len(paper.get("workloads", ())) + len(paper.get("cache_off_workloads", ()))) \
        * paper.get("gap_seconds", 0)
    if paper["mode"] == "lifecycle":
        seconds = paper["cycles"] * (paper["entries"] / rate + 60)
    elif paper["mode"] == "fillrate":
        seconds = paper["fillrate_seconds"] + 120
        seconds += 10 + PAPER_OPEN_ALLOWANCE_SECONDS  # the reopen probe after the rate phase
    elif paper["mode"] == "memcap":
        seconds = paper["entries"] / rate + 300
    elif paper["mode"] == "digest":
        seconds = 2 * (paper["entries"] / rate + 300)
    return round(seconds / 60, 1)


# --------------------------------------------------------------------------
# Runner
# --------------------------------------------------------------------------

SAMPLE_INTERVAL_SECONDS = 5
# Measured-phase device-counter bracket: poll the client log at 10 ms while a
# device-evidence row runs so the open-complete and RAW-phase markers are
# observed before the measured loop starts and before close begins.
MARKER_POLL_SECONDS = 0.01
OPEN_COMPLETE_MARKERS = ("Distributed effective configuration:",
                         "Native effective configuration:")
PHASE_END_MARKER = "RAW phase="
# Device-evidence rows pause after open and before the measured loop, so the
# open-complete device snapshot finishes before any measured call starts.
DEVICE_MARKER_PAUSE_SECONDS = 3
METRICS_URL = "http://127.0.0.1:9092/metrics"
# Live-engine counters bracketed at the same open-complete/RAW markers as the
# device counters.
READ_COUNTER_METRICS = {
    "grant_hits": "tidehunter_nvmeof_live_grant_hits_total",
    "grant_misses": "tidehunter_nvmeof_live_grant_misses_total",
    "grant_evictions": "tidehunter_nvmeof_live_grant_evictions_total",
    "lane_inflight_samples":
        "tidehunter_nvmeof_live_lane_inflight_samples_total",
    "lane_inflight_requests_sum":
        "tidehunter_nvmeof_live_lane_inflight_requests_sum_total",
    "lane_inflight_operations_sum":
        "tidehunter_nvmeof_live_lane_inflight_operations_sum_total",
    "submit_samples": "tidehunter_nvmeof_live_submit_samples_total",
    "submit_seconds": "tidehunter_nvmeof_live_submit_seconds_total",
    "read_enters": "tidehunter_nvmeof_live_read_enters_total",
    "read_io_samples": "tidehunter_nvmeof_live_read_io_samples_total",
    "read_io_seconds": "tidehunter_nvmeof_live_read_io_seconds_total",
    "read_io_inline_samples":
        "tidehunter_nvmeof_live_read_io_inline_samples_total",
    "read_io_inline_seconds":
        "tidehunter_nvmeof_live_read_io_inline_seconds_total",
    "copy_bytes_avoided": "tidehunter_nvmeof_live_copy_bytes_avoided_total",
    "read_eio_retries": "tidehunter_nvmeof_live_read_eio_retries_total",
    "read_eio_exhausted": "tidehunter_nvmeof_live_read_eio_exhausted_total",
    "leased_packed_page_deferrals":
        "tidehunter_nvmeof_live_leased_packed_page_deferrals_total",
    "leased_packed_page_deferral_seconds":
        "tidehunter_nvmeof_live_leased_packed_page_deferral_seconds_total",
    "leased_packed_page_overlap_waits":
        "tidehunter_nvmeof_live_leased_packed_page_overlap_waits_total",
    "leased_packed_page_overlap_wait_seconds":
        "tidehunter_nvmeof_live_leased_packed_page_overlap_wait_seconds_total",
}
# Bytes and requests the engine itself submits to storage, over the fabric to
# the owners (distributed) or to local files, bracketed like the read counters.
ENGINE_IO_METRICS = {
    "fabric_write_bytes": "tidehunter_nvmeof_live_completed_write_bytes_total",
    "fabric_write_requests": "tidehunter_nvmeof_live_completed_write_ops_total",
    "fabric_read_bytes": "tidehunter_nvmeof_live_completed_read_bytes_total",
    "fabric_read_requests": "tidehunter_nvmeof_live_completed_read_ops_total",
    "fabric_recovery_read_bytes": "tidehunter_nvmeof_live_recovery_read_bytes_total",
    "fabric_control_requests": "tidehunter_nvmeof_live_metadata_requests_total",
    "fabric_lease_exchanges": "tidehunter_nvmeof_live_lease_exchanges_total",
    "fabric_adoption_async_exchanges": "tidehunter_nvmeof_live_adoption_async_exchanges_total",
    "fabric_adoption_sync_exchanges": "tidehunter_nvmeof_live_adoption_sync_exchanges_total",
    "local_wal_write_bytes": "wal_written_bytes_type",
    "local_index_flush_bytes": "flushed_bytes",
    "local_read_bytes": "read_bytes",
    "local_index_lookup_bytes": "lookup_io_bytes",
}
# Vectors that export no series before their first use.
_LAZY_ENGINE_IO = ("local_index_flush_bytes", "local_read_bytes")
WRITE_STALL_RAW_KEYS = (
    "leased_packed_page_deferrals", "leased_packed_page_deferral_ns",
    "leased_packed_page_overlap_waits", "leased_packed_page_overlap_wait_ns",
    "leased_write_ns", "leased_write_samples",
)
# Keys of the paper client's `RAW` result line beyond the rate and latency.
RAW_LINE_KEYS = (
    "leased_write_window", "leased_window_bound", "leased_window_frames_mean",
    "leased_window_frames_max", "leased_window_samples", *WRITE_STALL_RAW_KEYS)
# Coordinator-host kernel counters bracketed at the same measured-phase
# markers as the engine and device counters.
COORDINATOR_KERNEL_FIELDS = (
    "softirq_net_rx", "softirq_block", "softirq_tasklet",
    "rdma_interrupts",
    "system_cpu_user_ns", "system_cpu_sys_ns", "system_cpu_softirq_ns")
COORDINATOR_SOFTIRQ_FIELDS = {
    "NET_RX": "softirq_net_rx",
    "BLOCK": "softirq_block",
    "TASKLET": "softirq_tasklet",
}
# The same RDMA completion-vector rule as gcp_runtime.CEQ_ACTION: irdma action
# names differ by kernel generation (`CEQ`, `irdma0-CEQ0`,
# `irdma-<BDF>-CEQ-<n>`, with an optional AEQ prefix for the combined vector),
# while the admin AEQ and the colocated LAN driver's lowercase ice-ceq do not
# match.
CEQ_ACTION = re.compile(r"(?:^|[-_])(?:AEQ)?CEQ(?:-?\d+)?$")
_REPORT_OPS = re.compile(r"(?:Write|Mixed) test done in .*?: ([\d.]+)([KMG])? ?(?:writes|ops)/s")
# The client prints each percentile as its histogram bucket, a Rust inclusive
# range `lo..=hi` (for example `p50: 131..=131`); a plain number is accepted too.
_LATENCY_VALUE = r"(\d+(?:\.\d+)?)(?:\.\.=(\d+(?:\.\d+)?))?"
_REPORT_LATENCY = re.compile(
    r"Latency\(mcs\): " + ", ".join(
        name + ": " + _LATENCY_VALUE
        for name in ("p50", "p90", "p99", r"p99\.9", r"p99\.99", r"p99\.999")))
_LATENCY_NAMES = ("p50", "p90", "p99", "p99.9", "p99.99", "p99.999")
_RAW_LINE = re.compile(r"RAW phase=(\w+) ops=(\d+) elapsed_ns=(\d+)")
# The exact mean latency of the measured phase (the client's own microsecond
# sum over operations); the histogram percentiles alone cannot derive it.
_MEAN_LATENCY = re.compile(r"Mean latency\(mcs\): ([0-9.]+)")
# `--measure-open` reports the total open time in milliseconds.
_RECOVERY_MS = re.compile(r"RECOVERY: total_ms=(\d+)")
_INDEX_SAVE_MS = re.compile(r"INDEX_SAVE: total_ms=(\d+)")
# The fill-rate series is flushed to disk at this cadence, so a killed window
# keeps every completed minute of its fill trace (H4).
RATE_CHECKPOINT_SECONDS = 60


def paper_binary(controller, api):
    """The sealed paper stress client beside the research binary."""
    binary = Path(controller.config["binary"]).with_name("paper-benchmark")
    if binary.is_symlink() or not binary.is_file() or not os.access(binary, os.X_OK):
        raise api.InfrastructureError(
            "sealed runtime/bin/paper-benchmark executable unavailable")
    return binary


def failure_evidence(exc):
    """Bounded chained diagnostics, as the F9 tools keep them."""
    import traceback
    causes = []
    current = exc
    while current is not None and len(causes) < 8:
        causes.append(type(current).__name__ + ": " + str(current))
        current = current.__cause__ or current.__context__
    text = "".join(traceback.format_exception(exc))
    return {"schema_version": 1, "causes": causes,
            "traceback": text[-16384:], "traceback_truncated": len(text) > 16384}


def safe_remaining(controller, reserve=120):
    """The campaign window less a cleanup reserve; never negative."""
    try:
        return max(reserve, controller.remaining() - reserve)
    except Exception:
        return 10**9


def _scrape_read_counters():
    """One snapshot of the live-engine read/write counters, or None."""
    try:
        with urllib.request.urlopen(METRICS_URL, timeout=2) as response:
            body = response.read().decode("utf-8", "ignore")
    except Exception:
        return None
    by_metric = {metric: name for name, metric in
                 (*READ_COUNTER_METRICS.items(), *ENGINE_IO_METRICS.items())}
    values = {}
    for line in body.splitlines():
        line = line.strip()
        if not line or line.startswith("#"):
            continue
        name, _, rest = line.rpartition(" ")
        base = name.split("{", 1)[0]
        field = by_metric.get(base)
        if field is None:
            continue
        try:
            value = float(rest)
        except ValueError:
            continue
        if field in values:
            values[field] += value
        else:
            values[field] = value
    return values or None


def _engine_io_deltas(before, after):
    """Engine byte and request deltas; a quantity the client lacks is absent.

    A lazy vector that was never used exports nothing; it is zero when the same
    scrape carries the engine's WAL byte vector, which exists from the start.
    """
    if before is None or after is None:
        return None
    output = {}
    for field in ENGINE_IO_METRICS:
        first, second = before.get(field), after.get(field)
        if field in _LAZY_ENGINE_IO and "local_wal_write_bytes" in after:
            first, second = first or 0.0, second or 0.0
        if first is None or second is None or second < first:
            continue
        output[field] = int(round(second - first))
    return output


def _read_counter_deltas(before, after):
    """Counter deltas from one bracket; seconds become integer nanoseconds."""
    if before is None or after is None:
        return None, {"reason": "read counter snapshots unavailable"}
    output = {}
    decreased = []
    for field in READ_COUNTER_METRICS:
        if field not in before or field not in after:
            continue
        if after[field] < before[field] - 1e-9:
            decreased.append(field)
            continue
        delta = after[field] - before[field]
        if field.endswith("_seconds"):
            output[field[:-len("_seconds")] + "_ns"] = int(round(delta * 1e9))
        elif field in ("grant_hits", "grant_misses", "grant_evictions",
                       "lane_inflight_samples", "lane_inflight_requests_sum",
                       "lane_inflight_operations_sum", "submit_samples",
                       "read_enters", "read_io_samples",
                       "read_io_inline_samples", "copy_bytes_avoided",
                       "read_eio_retries", "read_eio_exhausted",
                       "leased_packed_page_deferrals",
                       "leased_packed_page_overlap_waits"):
            output[field] = int(round(delta))
        else:
            output[field] = delta
    info = {"decreased": decreased,
            "reason": None if output else "read counter snapshots unavailable"}
    return output, info


def _thread_cpu_delta(before, after, clock):
    """Lane-thread CPU seconds and share from one bracketed thread snapshot."""
    if not isinstance(before, list) or not isinstance(after, list) or not clock:
        return None, None, None
    prior = {row["tid"]: row["utime"] + row["stime"] for row in before}
    total_ticks = lane_ticks = 0
    for row in after:
        ticks = row["utime"] + row["stime"] - prior.get(row["tid"], 0)
        if ticks < 0:
            ticks = 0
        total_ticks += ticks
        if str(row.get("name", "")).startswith("wal-live-read-"):
            lane_ticks += ticks
    total_seconds = total_ticks / clock
    lane_seconds = lane_ticks / clock
    share = (lane_ticks / total_ticks) if total_ticks > 0 else None
    return lane_seconds, share, total_seconds


def _parse_softirqs(text):
    """Sum the named per-CPU softirq counters of one /proc/softirqs text."""
    values = {}
    for line in text.splitlines():
        name, separator, rest = line.partition(":")
        if not separator:
            continue
        field = COORDINATOR_SOFTIRQ_FIELDS.get(name.strip())
        if field is None or field in values:
            continue
        try:
            values[field] = sum(int(token) for token in rest.split())
        except ValueError:
            continue
    return values or None


def _parse_rdma_interrupts(text):
    """Sum the per-CPU counts of RDMA completion vectors, else None.

    The vector-action match is identical to `gcp_runtime.CEQ_ACTION` so this
    delta and the IRQ-affinity evidence count the same interrupts.
    """
    matched = False
    total = 0
    for line in text.splitlines():
        label, separator, rest = line.partition(":")
        label = label.strip()
        if not separator or not label.isdigit():
            continue
        actions = [token for token in rest.replace(",", " ").split()
                   if not token.isdigit()]
        if not any(CEQ_ACTION.search(name) for name in actions):
            continue
        matched = True
        for token in rest.split():
            if not token.isdigit():
                break
            total += int(token)
    return total if matched else None


def _parse_proc_stat_cpu(text):
    """Coordinator-wide CPU ticks from the aggregate `cpu` /proc/stat line."""
    for line in text.splitlines():
        fields = line.split()
        if not fields or fields[0] != "cpu":
            continue
        try:
            ticks = [int(value) for value in fields[1:]]
        except ValueError:
            return None
        if len(ticks) < 7:
            return None
        return {"user": ticks[0], "nice": ticks[1], "system": ticks[2],
                "idle": ticks[3], "iowait": ticks[4], "irq": ticks[5],
                "softirq": ticks[6]}
    return None


def _read_proc_text(path):
    try:
        return Path(path).read_text()
    except OSError:
        return None


def _coordinator_kernel_snapshot():
    """Coordinator-host softirq, RDMA interrupt and system CPU counters."""
    softirqs_text = _read_proc_text("/proc/softirqs")
    interrupts_text = _read_proc_text("/proc/interrupts")
    stat_text = _read_proc_text("/proc/stat")
    snapshot = {}
    if softirqs_text is not None:
        snapshot["softirqs"] = _parse_softirqs(softirqs_text)
    if interrupts_text is not None:
        snapshot["rdma_interrupts"] = _parse_rdma_interrupts(interrupts_text)
    if stat_text is not None:
        snapshot["cpu_ticks"] = _parse_proc_stat_cpu(stat_text)
    return snapshot or None


def _bounded_counter_delta(before, after):
    if before is None or after is None or after < before:
        return None
    return after - before


def _device_snapshot_bracket(after_timing, max_delay=None):
    """(delay_seconds, valid) of the after host snapshot from its RAW marker."""
    if not isinstance(after_timing, dict):
        return None, None
    if after_timing.get("marker_observed") is False:
        return None, False
    requested = after_timing.get("requested")
    started = after_timing.get("started")
    if not isinstance(requested, (int, float)) or not isinstance(started, (int, float)):
        return None, None
    delay = max(0.0, float(started) - float(requested))
    limit = (DEVICE_SNAPSHOT_AFTER_MAX_DELAY_SECONDS
             if max_delay is None else max_delay)
    return delay, delay <= limit


def _coordinator_kernel_deltas(before, after, clock):
    """Row deltas of the coordinator-host kernel counters over one bracket."""
    result = {field: None for field in COORDINATOR_KERNEL_FIELDS}
    if not isinstance(before, dict) or not isinstance(after, dict):
        return result, {"reason": "coordinator kernel snapshots unavailable"}
    before_softirqs = before.get("softirqs") or {}
    after_softirqs = after.get("softirqs") or {}
    for field in ("softirq_net_rx", "softirq_block", "softirq_tasklet"):
        result[field] = _bounded_counter_delta(
            before_softirqs.get(field), after_softirqs.get(field))
    result["rdma_interrupts"] = _bounded_counter_delta(
        before.get("rdma_interrupts"), after.get("rdma_interrupts"))
    before_cpu = before.get("cpu_ticks") or {}
    after_cpu = after.get("cpu_ticks") or {}
    for source, field in (("user", "system_cpu_user_ns"),
                          ("system", "system_cpu_sys_ns"),
                          ("softirq", "system_cpu_softirq_ns")):
        delta = _bounded_counter_delta(before_cpu.get(source),
                                       after_cpu.get(source))
        if delta is not None and clock:
            result[field] = int(round(delta / clock * 1e9))
    if all(value is None for value in result.values()):
        return result, {"reason": "coordinator kernel counters unavailable"}
    return result, {"reason": None}


PAPER_MEMORY_GAUGES = frozenset({
    "index_flat_bytes",
    "index_blob_bytes",
    "index_flat_entries",
    "data_map_entries",
    "data_map_key_bytes",
    "data_map_bytes",
    "index_resident_bytes",
    "bloom_bytes",
    "value_cache_bytes",
    "index_loaded_cells",
    "index_loaded_clean_cells",
    "index_dirty_loaded_cells",
    "index_dirty_unloaded_cells",
    "index_dirty_cells",
    "index_empty_cells",
    "index_unloaded_cells",
    "index_loaded_bytes",
    "index_dirty_bytes",
    "entry_state",
    "entry_state_bytes",
    "flat_index_bytes",
    "loaded_key_bytes",
    "dirty_keys",
    "value_cache_size",
})
PAPER_ENTRY_STATE_GAUGES = ("entry_state", "entry_state_bytes")


def _scrape_memory_metrics(body):
    """Engine memory gauges and glibc allocator state from the client scrape."""
    engine_memory, process_allocator = {}, {}
    kind_pattern = re.compile(r'kind="([^"]+)"')
    state_pattern = re.compile(r'state="([^"]+)"')
    for line in body.splitlines():
        line = line.strip()
        if not line or line.startswith("#"):
            continue
        name, _, rest = line.rpartition(" ")
        if not name or not rest:
            continue
        base = name.split("{", 1)[0]
        if base not in PAPER_MEMORY_GAUGES and base != "process_allocator_bytes":
            continue
        try:
            value = float(rest)
        except ValueError:
            continue
        if not math.isfinite(value):
            continue
        if base == "process_allocator_bytes":
            match = kind_pattern.search(name)
            if match:
                process_allocator[f"allocator_{match.group(1)}_bytes"] = value
        elif base in PAPER_ENTRY_STATE_GAUGES:
            match = state_pattern.search(name)
            if match:
                key = f"{base}_{match.group(1)}"
                engine_memory[key] = engine_memory.get(key, 0.0) + value
        else:
            engine_memory[base] = engine_memory.get(base, 0.0) + value
    return engine_memory, process_allocator


def _memory_series_summary(series, field):
    """Last and peak values of one memory field over the sampled phase series."""
    rows = [point.get(field) for point in series
            if isinstance(point.get(field), dict)]
    if not rows:
        return None
    peak = {}
    for row in rows:
        for key, value in row.items():
            if isinstance(value, (int, float)) and math.isfinite(value):
                peak[key] = max(peak.get(key, value), value)
    return {"last": rows[-1], "peak": peak, "samples": len(rows)}


def _scrape_metrics(db_label):
    """One (writes, reads) counter sample from the client's Prometheus endpoint."""
    try:
        with urllib.request.urlopen(METRICS_URL, timeout=2) as response:
            body = response.read().decode("utf-8", "ignore")
    except Exception:
        return None
    writes = reads = 0
    for line in body.splitlines():
        if not line or line.startswith("#"):
            continue
        if db_label and f'db="{db_label}"' not in line:
            continue
        name, _, rest = line.rpartition(" ")
        # The client's histograms carry a db label, so a sample line reads
        # bench_writes_count{db="tidehunter"} 12. The metric name is the part
        # before the brace; the histogram _count is the observation total.
        base = name.split("{", 1)[0]
        try:
            value = int(float(rest))
        except ValueError:
            continue
        if base == "bench_writes_count":
            writes += value
        elif base == "bench_reads_count":
            reads += value
    point = {"writes": writes, "reads": reads}
    engine_memory, process_allocator = _scrape_memory_metrics(body)
    if engine_memory:
        point["engine_memory"] = engine_memory
    if process_allocator:
        point["process_allocator"] = process_allocator
    return point


# Exact kernel OOM-killer patterns. A bare "oom" substring also matches
# "headroom", so the token is bounded and the kernel's named forms are listed.
KERNEL_OOM_RE = re.compile(
    r"(?<![A-Za-z0-9])oom(?:[-_](?:killer|reaper))?(?![A-Za-z0-9])"
    r"|out of memory|killed process",
    re.IGNORECASE)


def _kernel_oom_lines(lines):
    """The last kernel OOM-killer lines, never a substring like headroom."""
    return [line for line in lines if KERNEL_OOM_RE.search(line)][-10:]


def _nvme_alloc_tail(lines):
    """The last nvme/alloc/OOM kernel lines, keeping rdma queue-failure text."""
    return [line for line in lines
            if re.search(r"nvme|alloc", line) or KERNEL_OOM_RE.search(line)][-20:]


def _owner_kernel_queues(owners):
    """Compact per-owner memory/queue evidence from one row's samples."""
    rows = []
    for owner_index, sample in enumerate(owners):
        if not isinstance(sample, dict) or "error" in sample:
            error = (sample.get("error") if isinstance(sample, dict)
                     else "owner sample unavailable")
            rows.append({"owner_index": owner_index, "error": error})
            continue
        resources = sample.get("rdma_resource_counts")
        qps_by_device = None
        qps = None
        if isinstance(resources, dict):
            qps_by_device = {
                device: counts.get("qp")
                for device, counts in resources.items()
                if isinstance(counts, dict) and type(counts.get("qp")) is int}
            qps = sum(qps_by_device.values()) if qps_by_device else None
        rows.append({
            "owner_index": owner_index,
            "min_free_kbytes": sample.get("min_free_kbytes"),
            "nr_hugepages": sample.get("nr_hugepages"),
            "controllers": sample.get("nvmet_subsystems"),
            "port_controllers": sample.get("nvmet_port_subsystems"),
            "qps": qps,
            "qps_by_device": qps_by_device,
        })
    return rows


FABRICS_RELEASE_SECONDS = 60


def _fabrics_controllers():
    """The NVMe-oF controllers on this host (every non-PCIe /sys/class/nvme entry)."""
    names = set()
    for entry in Path("/sys/class/nvme").glob("nvme*"):
        try:
            if (entry / "transport").read_text().strip() != "pcie":
                names.add(entry.name)
        except OSError:
            continue  # deleted during the scan
    return names


def _await_fabrics_release(before):
    """(seconds, leaked controller names) once the client's controllers are gone.

    Polls every 0.5 s for at most FABRICS_RELEASE_SECONDS.
    """
    started = time.monotonic()
    for _ in range(int(FABRICS_RELEASE_SECONDS / 0.5)):
        left = _fabrics_controllers() - before
        if not left:
            break
        time.sleep(0.5)
    return time.monotonic() - started, sorted(left)


def _meminfo_kib(names, path="/proc/meminfo"):
    """The named `Key: value kB` fields of `path` in KiB; {} once it is gone."""
    values = {}
    try:
        text = Path(path).read_text()
    except OSError:
        return values  # the process exited between polls
    for line in text.splitlines():
        key, _, rest = line.partition(":")
        if key in names:
            values[key] = int(rest.split()[0])
    return values


def _cpu_utilisation(cpu_seconds, vcpus, seconds):
    """Client CPU busy fraction: cores busy / vCPU, clamped to [0, 1]."""
    if cpu_seconds is None or not vcpus or not seconds or seconds <= 0:
        return None
    return min(1.0, max(0.0, cpu_seconds / seconds / vcpus))


def _process_cpu(pid):
    """(utime, stime) in clock ticks from /proc/<pid>/stat, or None."""
    try:
        fields = Path(f"/proc/{pid}/stat").read_text().rsplit(") ", 1)[1].split()
        return int(fields[11]), int(fields[12])
    except (OSError, IndexError, ValueError):
        return None


def _thread_cpu(pid):
    """A per-thread (name, utime, stime) snapshot, or None."""
    try:
        tasks = list(Path(f"/proc/{pid}/task").iterdir())
    except OSError:
        return None
    rows = []
    for task in tasks:
        try:
            stat = (task / "stat").read_text().rsplit(") ", 1)[1].split()
            name = (task / "comm").read_text().strip()
            rows.append({"tid": int(task.name), "name": name,
                         "utime": int(stat[11]), "stime": int(stat[12])})
        except (OSError, IndexError, ValueError):
            continue
    return rows or None


def _parse_report(text):
    """Throughput and latency rows from the client report, as plain numbers."""
    result = {}
    ops = _REPORT_OPS.search(text)
    if ops:
        scale = {"K": 1e3, "M": 1e6, "G": 1e9}.get(ops.group(2), 1.0)
        result["ops_per_second"] = float(ops.group(1)) * scale
    latency = _REPORT_LATENCY.search(text)
    if latency:
        # The bucket's upper bound is the conservative value; both bounds stay
        # in the evidence.
        groups = latency.groups()
        bounds = {name: (float(groups[2 * i]),
                         float(groups[2 * i + 1] if groups[2 * i + 1] is not None
                               else groups[2 * i]))
                  for i, name in enumerate(_LATENCY_NAMES)}
        result["latency_micros"] = {name: hi for name, (_, hi) in bounds.items()}
        result["latency_micros_bucket"] = {name: [lo, hi] for name, (lo, hi) in bounds.items()}
    mean = _MEAN_LATENCY.search(text)
    if mean:
        result["mean_latency_micros"] = float(mean.group(1))
    return result


_RAW_TOKEN = re.compile(r"(\w+)=([^\s]+)")


def _raw_token_value(text):
    if text == "none":
        return None
    try:
        return int(text)
    except ValueError:
        try:
            return float(text)
        except ValueError:
            return text


def _parse_raw(text):
    """The machine-readable phase line: exact calls, keys and latency fields.

    The client prints RAW phase=<name> ops=<calls> elapsed_ns=<u64> keys=<u64>
    write_batch_size=... read_batch_size=... calls_per_second=...
    keys_per_second=... mean_latency_micros=... p50_micros=... read_strategy=...
    (and distributed leased-window fields). ops is calls, not keys; the exact
    calls/second stays the primary rate source and keys/second is kept apart.
    """
    match = _RAW_LINE.search(text)
    if match is None:
        return None
    end = text.find("\n", match.start())
    line = text[match.start():] if end < 0 else text[match.start():end]
    tokens = dict(_RAW_TOKEN.findall(line))
    ops = int(tokens["ops"])
    elapsed_ns = int(tokens["elapsed_ns"])
    rate = ops / (elapsed_ns / 1e9) if elapsed_ns > 0 else None
    keys = int(tokens.get("keys", ops))
    result = {"phase": tokens["phase"], "ops": ops, "elapsed_ns": elapsed_ns,
              "ops_per_second": rate, "keys": keys}
    if "calls_per_second" in tokens:
        result["calls_per_second"] = float(tokens["calls_per_second"])
    if "keys_per_second" in tokens:
        result["keys_per_second"] = float(tokens["keys_per_second"])
    elif rate is not None:
        result["keys_per_second"] = keys / (elapsed_ns / 1e9)
    for name in ("write_batch_size", "read_batch_size"):
        if name in tokens:
            result[name] = int(tokens[name])
    for name in ("mean_latency_micros", "p50_micros", "p90_micros", "p99_micros",
                 "p999_micros", "p9999_micros", "p99999_micros"):
        if name in tokens:
            result[name] = float(tokens[name]) if "." in tokens[name] else int(tokens[name])
    if "read_strategy" in tokens:
        result["read_strategy"] = tokens["read_strategy"]
    for name in RAW_LINE_KEYS:
        if name in tokens:
            result[name] = _raw_token_value(tokens[name])
    return result


_REOPEN_LINE = re.compile(r"^\[(\d+)\] (BENCHMARK_START|Distributed effective configuration|Native effective configuration)")


def _reopen_seconds(output):
    """Seconds from client start to the post-open config line, or None.

    Both clients stamp every line and print the effective-configuration line
    only after the backend opens (native: `Native effective configuration`,
    distributed: `Distributed effective configuration`), so the gap to
    `BENCHMARK_START` is the reopen time (snapshot load plus WAL tail replay).
    None if either line is missing.
    """
    stamps = {}
    for line in output.splitlines():
        match = _REOPEN_LINE.match(line)
        if match is None:
            continue
        stamps.setdefault(match.group(2), int(match.group(1)))
    opened = stamps.get("Distributed effective configuration",
                        stamps.get("Native effective configuration"))
    if opened is None:
        return None
    return (opened - stamps["BENCHMARK_START"]) / 1000.0


def _argv_value(argv, name):
    """The value of one long option in a client argv, or None."""
    values = [str(item) for item in argv]
    option = "--" + name
    try:
        return values[values.index(option) + 1]
    except (ValueError, IndexError):
        return None


def _save_phase_settings_evidence(controller, job, argv, directory, is_dist,
                                  environment, api):
    """Copy the engine's resolved settings beside this phase's client log."""
    binary = Path(str(argv[0]))
    binary_sha256 = api.digest(binary)
    workload = matched_settings.paper_workload(argv)
    config = getattr(controller, "config", None) or {}
    fleet = config.get("fleet") or {}
    instance_type = fleet.get("instance_type")
    memory_limit_mib = fleet.get("client_memory_mib")
    if memory_limit_mib is None:
        memory_limit_mib = fleet.get("server_memory_mib")
    if is_dist:
        config_path = _argv_value(argv, "distributed-config")
        if not config_path:
            raise RuntimeError("distributed phase has no --distributed-config")
        options = json.loads(Path(config_path).read_text())
        root = options.get("path")
        if not isinstance(root, str):
            raise RuntimeError("prepared document has no coordinator path")
        source = Path(root) / "coordinator" / "effective-settings.json"
        document = matched_settings.distributed_phase_document(
            source, environment=environment, workload=workload,
            binary_sha256=binary_sha256, database=job.get("case_id"),
            instance_type=instance_type, memory_limit_mib=memory_limit_mib,
            binary=binary)
    else:
        database_dir = _argv_value(argv, "db-path") or _argv_value(argv, "reuse")
        if not database_dir:
            raise RuntimeError("native phase has no --db-path or --reuse")
        document = matched_settings.native_phase_document(
            database_dir, environment=environment, workload=workload,
            binary_sha256=binary_sha256, database=job.get("case_id"),
            instance_type=instance_type, memory_limit_mib=memory_limit_mib,
            binary=binary)
    return matched_settings.write_phase_evidence(
        Path(directory) / "effective-settings.json", document)


def _client_argv(binary, paper, phase, *, db_path, config_document=None,
                 digest_dir=None, mixed=None, measure_open=False):
    """One paper client invocation. `phase` is 'fill' or a workload dict."""
    argv = [str(binary), "--backend", paper["client_backend"],
            "--write-threads", str(paper.get("write_threads", paper["threads"])),
            "--writes", str(paper["writes_per_thread"]),
            "--write-size", str(paper["value_size"]),
            "--key-len", str(paper["key_len"]),
            "--max-maps", str(paper["max_maps"]),
            "--max-dirty-keys", str(PAPER_MAX_DIRTY_KEYS),
            "--snapshot-written-bytes", str(paper.get(
                "snapshot_written_bytes", PAPER_SNAPSHOT_WRITTEN_BYTES)),
            "--pause-between-phases-secs", str(paper.get(
                "pause_between_phases_seconds", 0))]
    if config_document is not None:
        argv += ["--distributed-config", str(config_document)]
    if paper.get("parameters_path") is not None:
        argv += ["--parameters-path", str(paper["parameters_path"])]
    if phase == "fill":
        argv += ["--db-path", str(db_path), "--mixed-duration-secs", "0"]
    else:
        argv += ["--reuse", str(db_path),
                 "--mixed-threads", str(mixed.get("callers", paper["threads"])),
                 "--mixed-duration-secs", str(mixed["duration"]),
                 "--read-mode", mixed["read_mode"],
                 "--read-percentage", str(mixed["read_percentage"]),
                 "--zipf-exponent", repr(mixed["zipf"])]
        if mixed.get("overwrite_ratio") is not None:
            argv += ["--overwrite-ratio", repr(mixed["overwrite_ratio"])]
        if mixed.get("write_batch_size") is not None:
            argv += ["--write-batch-size", str(mixed["write_batch_size"])]
        if mixed.get("read_batch_size") is not None:
            argv += ["--read-batch-size", str(mixed["read_batch_size"])]
    if measure_open:
        # H3: open-only evidence at the case's dataset. The client exits after
        # reporting the open, so the following workloads keep their --reuse.
        argv += ["--measure-open", "true", "--first-read-samples", "0"]
    if digest_dir is not None:
        argv += ["--digest-dir", str(digest_dir)]
    return argv


def _snapshot_device_lines(snapshot):
    """Owner-data device lines when the guest resolved them, else NVMe rows."""
    if not isinstance(snapshot, dict):
        return ()
    return snapshot.get("diskstats_data") or snapshot.get("diskstats_nvme") or ()


def _nvme_sectors_read(snapshot):
    """Sectors read by the owner data device(s) in one telemetry snapshot.

    The guest's `diskstats_data` row is the device backing the run root. Legacy
    and synthetic snapshots without it fall back to the non-boot NVMe rows.
    """
    total = 0
    for line in _snapshot_device_lines(snapshot):
        fields = line.split()
        if len(fields) < 6:
            continue
        try:
            total += int(fields[5])
        except (IndexError, ValueError):
            continue
    return total


def _nvme_sectors_written(snapshot):
    """Sectors written by the owner data device(s) in one telemetry snapshot."""
    total = 0
    for line in _snapshot_device_lines(snapshot):
        fields = line.split()
        if len(fields) < 10:
            continue
        try:
            total += int(fields[9])
        except (IndexError, ValueError):
            continue
    return total


def _host_snapshots(controller, job, indices):
    """One case_telemetry snapshot per named host; None where it cannot answer."""
    values = {}
    for index in indices:
        try:
            values[index] = controller.request(
                index, {"action": "case_telemetry", "case_id": job["case_id"],
                        "phase": "start"},
                case=job["case_id"], timeout=20)
        except Exception:
            values[index] = None
    return values


def _snapshot_read_bytes(snapshot):
    return None if snapshot is None else _nvme_sectors_read(snapshot) * 512


def _snapshot_write_bytes(snapshot):
    return None if snapshot is None else _nvme_sectors_written(snapshot) * 512


def _diskstats_row(line):
    """One parsed diskstats row and its device name, or None when malformed."""
    fields = line.split()
    if len(fields) < 10:
        return None
    try:
        return {
            "major": int(fields[0]), "minor": int(fields[1]),
            "device": fields[2],
            "read_ops": int(fields[3]), "read_sectors": int(fields[5]),
            "write_ops": int(fields[7]), "write_sectors": int(fields[9]),
        }
    except ValueError:
        return None


def _nvme_device_rows(snapshot):
    """Per-device diskstats counters of one snapshot, owner index attached later.

    `diskstats_data` names the block device that backs the owner's run root.
    When it is present, the corresponding rows are marked `data_device`; other
    whole NVMe devices (bootstrap or local NVMe-oF namespaces) stay in the
    snapshot as diagnostics but are not owner-data devices.
    """
    if not isinstance(snapshot, dict):
        return None
    lines = snapshot.get("diskstats_nvme")
    if not lines:
        # Local rehearsal hosts expose the data block device on a loop or a
        # partition; the guest names that backing device separately.
        lines = snapshot.get("diskstats_data")
    data_identities = set()
    for line in snapshot.get("diskstats_data") or ():
        row = _diskstats_row(line)
        if row is not None:
            data_identities.add((row["major"], row["minor"]))
    rows = []
    for line in lines or ():
        row = _diskstats_row(line)
        if row is None:
            continue
        if data_identities:
            row["data_device"] = (row["major"], row["minor"]) in data_identities
        rows.append(row)
    return rows or None


def _host_device_counters(snapshots, indices):
    """Owner/native device counter rows keyed by host index; None if any host failed."""
    if snapshots is None:
        return None
    result = {}
    for index in indices:
        rows = _nvme_device_rows(snapshots.get(index))
        if not rows:
            return None
        result[str(index)] = [{"owner_index": index, **row} for row in rows]
    return result


def _snapshot_read_ahead(snapshot):
    """Data-device read_ahead_kb of one case_telemetry snapshot, else None."""
    value = snapshot.get("read_ahead_kb") if isinstance(snapshot, dict) else None
    return value if type(value) is int else None


def _host_read_ahead(before, after, indices):
    """Read-wide evidence keyed by host index from the before/after snapshots."""
    if before is None and after is None:
        return None
    values = {}
    for index in indices:
        first = _snapshot_read_ahead((before or {}).get(index))
        last = _snapshot_read_ahead((after or {}).get(index))
        values[str(index)] = last if last is not None else first
    return values


def _uniform_read_ahead(values):
    """The shared read_ahead_kb across hosts, or None if missing/unequal."""
    if not isinstance(values, dict) or not values:
        return None
    observed = list(values.values())
    if any(value is None for value in observed) or len(set(observed)) != 1:
        return None
    return observed[0]


def _device_row_identity(row):
    return (row["owner_index"], row["major"], row["minor"])


def _device_change_entry(row):
    entry = {"owner_index": row["owner_index"],
             "major": row["major"], "minor": row["minor"]}
    if row.get("device") is not None:
        entry["device"] = row["device"]
    if row.get("data_device") is not None:
        entry["data_device"] = row["data_device"]
    return entry


def _owner_data_rows(rows):
    """Rows for the owner's data device, or all rows on legacy snapshots."""
    if any("data_device" in row for row in rows):
        return [row for row in rows if row.get("data_device") is True]
    return rows


def _device_counter_delta(before, after):
    """Totals plus appeared/vanished device diagnostics for one bracket.

    Totals sum the common owner-data device rows. When snapshots predate the
    `data_device` marker, the intersection of both device sets is the owner
    data selection. A device that appears or vanishes is recorded instead of
    collapsing the totals to None; totals are None only when no common owner
    device can be compared, and that reason is recorded too.
    """
    changes = {"appeared": [], "vanished": [], "reason": None}
    if not isinstance(before, dict) or not isinstance(after, dict):
        changes["reason"] = "counter snapshots unavailable"
        return None, changes
    if set(before) != set(after):
        changes["reason"] = (
            "host snapshots differ: before-only "
            + ",".join(sorted(set(before) - set(after)))
            + "; after-only "
            + ",".join(sorted(set(after) - set(before))))
        return None, changes
    totals = {"read_ops": 0, "read_sectors": 0,
              "write_ops": 0, "write_sectors": 0}
    try:
        for host in sorted(before):
            first_rows, last_rows = before[host], after[host]
            if not isinstance(first_rows, list) or not isinstance(last_rows, list):
                raise TypeError
            first = {_device_row_identity(row): row for row in first_rows}
            last = {_device_row_identity(row): row for row in last_rows}
            for identity in sorted(set(first) - set(last)):
                changes["vanished"].append(_device_change_entry(first[identity]))
            for identity in sorted(set(last) - set(first)):
                changes["appeared"].append(_device_change_entry(last[identity]))
            first_data = {
                identity: row for identity, row in
                ((_device_row_identity(row), row)
                 for row in _owner_data_rows(list(first.values())))}
            last_data = {
                identity: row for identity, row in
                ((_device_row_identity(row), row)
                 for row in _owner_data_rows(list(last.values())))}
            common = sorted(set(first_data) & set(last_data))
            if not common:
                changes["reason"] = (
                    f"no common owner data device on host {host}")
                return None, changes
            for identity in common:
                for key in ("read_ops", "read_sectors",
                            "write_ops", "write_sectors"):
                    delta = last_data[identity][key] - first_data[identity][key]
                    if delta < 0:
                        changes["reason"] = (
                            f"device counter decreased for {identity}")
                        return None, changes
                    totals[key] += delta
    except (KeyError, TypeError, ValueError):
        changes["reason"] = "invalid device counter rows"
        return None, changes
    return totals, changes


def _device_counter_totals(before, after):
    """Summed read/write ops and bytes from common owner-data device rows."""
    return _device_counter_delta(before, after)[0]


def _bracketed_counter_delta(before, after):
    if before is None or after is None:
        return None, {"appeared": [], "vanished": [],
                      "reason": "counter snapshots unavailable"}
    return _device_counter_delta(before, after)


def _host_read_bytes(controller, job, indices):
    """Bytes read by the named fleet hosts so far, from the guest telemetry RPC.

    Index -1 is the controller host (the native engine on a one-host window);
    0..n-1 are the owners of a distributed window. A host that cannot answer is
    recorded as None and never fails the phase.
    """
    values = {}
    for index in indices:
        try:
            snapshot = controller.request(
                index, {"action": "case_telemetry", "case_id": job["case_id"],
                        "phase": "start"},
                case=job["case_id"], timeout=20)
            values[index] = _nvme_sectors_read(snapshot) * 512
        except Exception:
            values[index] = None
    return values


def _host_write_bytes(controller, job, indices):
    """Bytes written by the named fleet hosts so far (same hosts as reads)."""
    values = {}
    for index in indices:
        try:
            snapshot = controller.request(
                index, {"action": "case_telemetry", "case_id": job["case_id"],
                        "phase": "start"},
                case=job["case_id"], timeout=20)
            values[index] = _nvme_sectors_written(snapshot) * 512
        except Exception:
            values[index] = None
    return values


def _owner_cache_bytes(snapshot):
    """Resident page-cache KiB of one owner host in one telemetry snapshot."""
    meminfo = (snapshot or {}).get("meminfo") or {}
    try:
        return int(meminfo["Cached"]) * 1024
    except (KeyError, TypeError, ValueError):
        return None


def _host_cache_bytes(controller, job, indices):
    """Owner page-cache residency bytes at one instant, per host."""
    values = {}
    for index in indices:
        try:
            snapshot = controller.request(
                index, {"action": "case_telemetry", "case_id": job["case_id"],
                        "phase": "start"},
                case=job["case_id"], timeout=20)
            values[index] = _owner_cache_bytes(snapshot)
        except Exception:
            values[index] = None
    return values


def _read_delta(before, after):
    """Per-host read-byte deltas; None where either sample is missing."""
    if before is None or after is None:
        return None
    return {str(index): (None if before.get(index) is None or after.get(index) is None
                         else max(0, after[index] - before[index]))
            for index in before}


def _between_phase_sample(controller, job, owner_count):
    """This host's network counters and each owner's CPU and network counters."""
    owners = []
    for owner in range(owner_count):
        try:
            sample = controller.request(
                owner, {"action": "owner_anon_sample", "case_id": job["case_id"]},
                case=job["case_id"], timeout=30)
            owners.append({"cpu_usage_nsec": sample.get("cpu_usage_nsec"),
                           "fabric": sample.get("fabric")})
        except Exception as exc:
            owners.append({"error": repr(exc)[:256]})
    coordinator = fabric_counters.sample()
    if coordinator["missing"]:
        # A warning only: the report prints what is missing as not measured.
        print("WARNING: network counters not available: " + "; ".join(coordinator["missing"][:4]),
              file=sys.stderr, flush=True)
    return {"coordinator_fabric": coordinator, "owners": owners}


def run_phase(controller, job, paper, argv, log_path, api, *, deadline,
              db_label=None, owner_anon_samples=0, owner_count=0,
              diskstats_hosts=None, read_fraction=None, cache_off=False):
    """Run one client invocation to a confirmed clean exit; collect evidence.

    The client's stdout goes to `log_path` (never a pipe that can block it).
    While it runs, this loop samples the client's Prometheus counters (the
    fill-rate series), its process and thread CPU, and, on request, the owner
    anonymous memory. A non-zero exit, a missing BENCHMARK_END, a missing
    distributed close, or a lifecycle-errors file fails the phase. A spent
    deadline kills the process group and fails the phase.
    """
    directory = Path(log_path).parent
    directory.mkdir(parents=True, exist_ok=True)
    is_dist = paper["client_backend"] == "dist"
    fabrics_before = None
    if is_dist:
        # Every distributed invocation connects one NVMe-oF controller set and
        # must delete it on close; the release check below makes a leaked
        # controller a clear phase failure.
        fabrics_before = _fabrics_controllers()
    memory_before = _meminfo_kib(("MemFree", "MemAvailable"))
    # Owner CPU and network counters are read only before and after a phase.
    between_before = _between_phase_sample(controller, job, owner_count if is_dist else 0)
    clock = os.sysconf("SC_CLK_TCK") or 100
    started = time.monotonic()
    timed_out = False
    want_counters = bool(paper.get("device_read_evidence"))
    phase_bracket = bool(diskstats_hosts)
    # Whole-process counters, retained as separate evidence fields.
    process_snapshots_before = (_host_snapshots(controller, job, diskstats_hosts)
                                if diskstats_hosts else None)
    process_counters_before = (
        _host_device_counters(process_snapshots_before, diskstats_hosts)
        if want_counters and diskstats_hosts else None)
    # Measured-phase bracket: counters at the open-complete marker and at the
    # RAW-phase marker (before close), never including open/WAL replay or close.
    phase_snapshots_before = None
    phase_counters_before = None
    phase_read_counters_before = None
    phase_threads_before = None
    phase_kernel_before = None
    phase_snapshots_after = None
    phase_counters_after = None
    phase_read_counters_after = None
    phase_threads_after = None
    phase_kernel_after = None
    phase_before_snapshot_seconds = None
    phase_after_snapshot_seconds = None
    phase_pending_host_before = None
    phase_pending_host_after = None
    rate_path = directory / "phase-rate.jsonl"
    with open(rate_path, "w") as rate_log, open(log_path, "wb") as log:
        last_flush = time.monotonic()
        # The client runs in its own transient scope, outside the guest worker
        # service. A kernel OOM kill of the client in the worker's cgroup made
        # systemd stop and restart the whole worker (OOMPolicy=stop,
        # Restart=on-failure), and the redelivered campaign request then failed
        # on its started marker (native 64 B, seals 280d550c and dba7eae4). In
        # its own scope an OOM kill fails only this phase. systemd-run --scope
        # execs the client in place, so proc.pid is the client.
        scope = f"paperclient-{os.getpid()}-{time.monotonic_ns()}"
        client_environment = api.environment(controller.config)
        proc = subprocess.Popen(["systemd-run", "--scope", "--quiet", "--collect",
                                 "--unit=" + scope, "--", *argv],
                                stdout=log, stderr=subprocess.STDOUT,
                                start_new_session=True,
                                env=client_environment)
        marker_offset = 0
        marker_tail = ""

        def read_marker_tail():
            nonlocal marker_offset, marker_tail
            try:
                with open(log_path, "rb") as stream:
                    stream.seek(marker_offset)
                    chunk = stream.read()
            except OSError:
                return marker_tail
            if chunk:
                marker_offset += len(chunk)
                marker_tail = (marker_tail + chunk.decode(
                    "utf-8", "ignore"))[-8192:]
            return marker_tail

        def sample_client_local():
            # Client-local evidence is taken at the marker instant: the
            # client's /proc entries disappear when it exits and the
            # coordinator /proc must bracket the same instant, so read them
            # before the blocking Prometheus HTTP scrape (2 s timeout).
            threads = _thread_cpu(proc.pid)
            kernel = _coordinator_kernel_snapshot()
            read_counters = _scrape_read_counters()
            return read_counters, threads, kernel

        def start_host_snapshot(wait_for=None, requested=None):
            if requested is None:
                requested = time.monotonic() - started
            holder = {}

            def collect():
                try:
                    if wait_for is not None:
                        # Preserve single-outstanding host RPC ordering while
                        # letting the marker loop continue without a join.
                        wait_for["thread"].join()
                    holder["started"] = time.monotonic() - started
                    snapshots = _host_snapshots(controller, job, diskstats_hosts)
                    counters = (_host_device_counters(snapshots, diskstats_hosts)
                                if want_counters else None)
                    holder["snapshots"] = snapshots
                    holder["counters"] = counters
                    holder["finished"] = time.monotonic() - started
                except BaseException as exc:  # preserve the phase's failure
                    holder["error"] = exc

            thread = threading.Thread(target=collect,
                                      name="paper-host-snapshot", daemon=True)
            thread.start()
            return {"thread": thread, "holder": holder,
                    "requested": requested}

        def finish_host_snapshot(pending):
            if pending is None:
                return None, None, None
            pending["thread"].join()
            holder = pending["holder"]
            if "error" in holder:
                raise holder["error"]
            return (holder.get("snapshots"), holder.get("counters"),
                    {"requested": pending["requested"],
                     "started": holder.get("started"),
                     "finished": holder.get("finished"),
                     "marker_observed": True})

        cpu_start = _process_cpu(proc.pid)
        cpu_last = cpu_start
        # CPU at the measured phase start: the client prints the marker after
        # its open, so the delta covers the measurement only (client-bound).
        cpu_at_mixed = None
        mixed_started_wall = None
        series, thread_cpu, anon_samples = [], None, []
        peak_rss_anon_kib = 0
        next_anon = started + SAMPLE_INTERVAL_SECONDS
        try:
            next_sample = started + SAMPLE_INTERVAL_SECONDS
            while proc.poll() is None:
                tick = (MARKER_POLL_SECONDS if phase_bracket
                        else SAMPLE_INTERVAL_SECONDS)
                time.sleep(min(tick, max(0.1, deadline - time.monotonic())))
                now = time.monotonic()
                if phase_bracket:
                    tail = read_marker_tail()
                    pause_seconds = paper.get(
                        "pause_between_phases_seconds", 0)
                    if (phase_snapshots_before is None
                            and phase_pending_host_before is None
                            and any(marker in tail
                                    for marker in OPEN_COMPLETE_MARKERS)
                            and (pause_seconds <= 0
                                 or "Pausing for " in tail)):
                        marker_requested = time.monotonic() - started
                        (phase_read_counters_before, phase_threads_before,
                         phase_kernel_before) = sample_client_local()
                        phase_pending_host_before = start_host_snapshot(
                            requested=marker_requested)
                        tail = read_marker_tail()
                    if (phase_snapshots_after is None
                            and phase_pending_host_after is None
                            and PHASE_END_MARKER in tail):
                        marker_requested = time.monotonic() - started
                        (phase_read_counters_after, phase_threads_after,
                         phase_kernel_after) = sample_client_local()
                        phase_pending_host_after = start_host_snapshot(
                            wait_for=phase_pending_host_before,
                            requested=marker_requested)
                        tail = read_marker_tail()
                    if (cpu_at_mixed is None
                            and "Starting mixed read/write test" in tail):
                        cpu_at_mixed = _process_cpu(proc.pid)
                        if cpu_at_mixed is not None:
                            cpu_last = cpu_at_mixed
                        mixed_started_wall = now
                if now >= next_sample:
                    next_sample = now + SAMPLE_INTERVAL_SECONDS
                    point = _scrape_metrics(db_label)
                    if point is not None:
                        point["elapsed_seconds"] = time.monotonic() - started
                        if is_dist:
                            point["fabrics_controllers"] = len(_fabrics_controllers())
                        series.append(point)
                        # Checkpoint the fill-rate trace as it forms: a window
                        # that dies keeps every completed minute (H4).
                        rate_log.write(json.dumps(point) + "\n")
                        if time.monotonic() - last_flush >= RATE_CHECKPOINT_SECONDS:
                            rate_log.flush()
                            os.fsync(rate_log.fileno())
                            last_flush = time.monotonic()
                    snapshot = _thread_cpu(proc.pid)
                    if snapshot is not None:
                        thread_cpu = snapshot
                    cpu_now = _process_cpu(proc.pid)
                    if cpu_now is not None:
                        cpu_last = cpu_now
                        if cpu_at_mixed is None:
                            try:
                                text = Path(log_path).read_text(errors="ignore")
                            except OSError:
                                text = ""
                            if "Starting mixed read/write test" in text:
                                cpu_at_mixed = cpu_now
                                mixed_started_wall = time.monotonic()
                    peak_rss_anon_kib = max(
                        peak_rss_anon_kib,
                        _meminfo_kib(("RssAnon",), f"/proc/{proc.pid}/status")
                        .get("RssAnon", 0))
                    if (owner_anon_samples
                            and len(anon_samples) < owner_anon_samples
                            and time.monotonic() >= next_anon):
                        for owner in range(owner_count):
                            try:
                                sample = controller.request(
                                    owner, {"action": "owner_anon_sample",
                                            "case_id": job["case_id"]},
                                    case=job["case_id"], timeout=30)
                                sample["elapsed_seconds"] = time.monotonic() - started
                                anon_samples.append(sample)
                            except Exception as exc:
                                anon_samples.append({"error": repr(exc)[:256]})
                        next_anon = time.monotonic() + SAMPLE_INTERVAL_SECONDS
                if time.monotonic() >= deadline:
                    timed_out = True
                    break
        finally:
            try:
                final_cpu = _process_cpu(proc.pid)
                if final_cpu is not None:
                    cpu_last = final_cpu
                if proc.poll() is None:
                    # A spent deadline stops the client: kill its process group so
                    # no child survives. The phase is not clean and fails below.
                    try:
                        os.killpg(proc.pid, signal.SIGKILL)
                    except (ProcessLookupError, PermissionError):
                        pass
                status = proc.wait(timeout=30)
            finally:
                # Join outstanding host telemetry threads on every exit path
                # (including proc.wait/kill/flush failures) so their RPCs cannot
                # overlap the caller's failure cleanup.
                for pending in (phase_pending_host_before,
                                phase_pending_host_after):
                    if pending is not None:
                        pending["thread"].join()
        rate_log.flush()
        os.fsync(rate_log.fileno())
    if phase_pending_host_before is not None:
        (phase_snapshots_before, phase_counters_before,
         phase_before_snapshot_seconds) = finish_host_snapshot(
             phase_pending_host_before)
        phase_pending_host_before = None
    if phase_pending_host_after is not None:
        (phase_snapshots_after, phase_counters_after,
         phase_after_snapshot_seconds) = finish_host_snapshot(
             phase_pending_host_after)
        phase_pending_host_after = None
    if cpu_last is None:
        cpu_last = cpu_start
    output = Path(log_path).read_text(errors="ignore")
    cpu_seconds = None
    if cpu_start and cpu_last:
        cpu_seconds = (sum(cpu_last) - sum(cpu_start)) / clock
    if timed_out:
        raise api.DeadlineError(
            "paper phase deadline reached; preserving cleanup reserve")
    clean = status == 0 and "BENCHMARK_END" in output
    fabrics_release_seconds, fabrics_leaked = None, []
    owner_queues = []
    if is_dist:
        clean = clean and "DISTRIBUTED_CLOSE_OK" in output
        if (directory / "lifecycle-errors.txt").exists():
            clean = False
        fabrics_release_seconds, fabrics_leaked = _await_fabrics_release(fabrics_before)
        clean = clean and not fabrics_leaked
        if owner_count:
            # Owner and coordinator kernel state after every invocation: the
            # export count per owner and the RDMA connect failures (see
            # PAPER_LIVE_QUEUE_SIZE). A failed phase keeps the file.
            owners = []
            for owner in range(owner_count):
                try:
                    owners.append(controller.request(
                        owner, {"action": "owner_anon_sample", "case_id": job["case_id"]},
                        case=job["case_id"], timeout=30))
                except Exception as exc:
                    owners.append({"error": repr(exc)[:256]})
            owner_queues = _owner_kernel_queues(owners)
            dmesg = subprocess.run(["dmesg"], capture_output=True, text=True,
                                   timeout=10).stdout.splitlines()
            coordinator = {
                "meminfo_kib": _meminfo_kib(("MemFree", "MemAvailable", "Cached", "Slab",
                                             "SUnreclaim", "PageTables", "Percpu")),
                "buddyinfo": Path("/proc/buddyinfo").read_text(),
                "dmesg_nvme_tail": _nvme_alloc_tail(dmesg)}
            (directory / "owners-after.json").write_text(
                json.dumps({"coordinator": coordinator, "owners": owners,
                            "owner_kernel_queues": owner_queues}))
    between_after = _between_phase_sample(controller, job, owner_count if is_dist else 0)
    parsed = _parse_report(output)
    raw = _parse_raw(output)
    if raw is not None:
        # The RAW phase line is the exact rate; the printed ops/s is rounded.
        parsed["raw_phase"] = {"phase": raw["phase"], "ops": raw["ops"],
                               "keys": raw["keys"],
                               "elapsed_ns": raw["elapsed_ns"]}
        if raw["ops_per_second"] is not None:
            parsed["ops_per_second"] = raw["ops_per_second"]
        for key in ("keys", "keys_per_second", "calls_per_second",
                    "write_batch_size", "read_batch_size", "read_strategy",
                    *RAW_LINE_KEYS):
            if key in raw:
                parsed[key] = raw[key]
        if "mean_latency_micros" in raw:
            parsed["mean_latency_micros"] = raw["mean_latency_micros"]
        raw_latency = {name: raw[key] for key, name in (
            ("p50_micros", "p50"), ("p90_micros", "p90"), ("p99_micros", "p99"),
            ("p999_micros", "p99.9"), ("p9999_micros", "p99.99"),
            ("p99999_micros", "p99.999")) if raw.get(key) is not None}
        if raw_latency:
            parsed.setdefault("latency_micros", {}).update(raw_latency)
    # Client-host CPU utilisation of the measured phase, cores busy / vCPU.
    # The client host is the coordinator; os.cpu_count() is its vCPU count.
    client_vcpus = os.cpu_count() or 1
    cpu_at_measure = None
    if cpu_at_mixed is not None and cpu_last is not None:
        cpu_at_measure = max(0.0, (sum(cpu_last) - sum(cpu_at_mixed)) / clock)
    cpu_basis = "measured_mix" if cpu_at_measure is not None else "process_average"
    measured_elapsed = None
    if raw is not None and raw.get("elapsed_ns"):
        measured_elapsed = raw["elapsed_ns"] / 1e9
    # One consistent window: the CPU delta runs from marker detection to the
    # final sample at exit, so it is divided by that same wall time. Dividing
    # by the RAW elapsed would drop the up-to-5 s sampler lag and read low.
    client_cpu_window = (time.monotonic() - mixed_started_wall
                         if mixed_started_wall is not None else None)
    client_cpu_utilisation = None
    if cpu_at_measure is not None and client_cpu_window:
        client_cpu_utilisation = _cpu_utilisation(cpu_at_measure, client_vcpus,
                                                  client_cpu_window)
    elif cpu_seconds is not None:
        lifetime = time.monotonic() - started
        if lifetime > 0:
            client_cpu_utilisation = _cpu_utilisation(
                cpu_seconds, client_vcpus, lifetime)
    # H3: the reopen span of every --reuse invocation. The distributed client
    # stamps both lines, so the gap is the snapshot load plus WAL tail replay;
    # --measure-open adds the native total.
    parsed["reopen_seconds"] = _reopen_seconds(output)
    recovery = _RECOVERY_MS.search(output)
    if recovery:
        parsed["reopen_seconds"] = int(recovery.group(1)) / 1000.0
    index_save = _INDEX_SAVE_MS.search(output)
    if index_save:
        parsed["phase_end_index_save_ms"] = int(index_save.group(1))
        parsed["phase_end_index_save"] = "force_rebuild_control_region"
    elif is_dist and clean:
        parsed["phase_end_index_save"] = "clean_close"
    try:
        parsed["effective_settings"] = _save_phase_settings_evidence(
            controller, job, argv, directory, is_dist, client_environment, api).name
    except Exception as error:
        parsed["effective_settings_error"] = type(error).__name__ + ": " + str(error)
    # Publish one final snapshot if the client exited before the loop observed
    # its RAW-phase line; the start marker cannot be reconstructed after exit.
    if (phase_bracket and phase_snapshots_after is None
            and PHASE_END_MARKER in output):
        snapshot_started = time.monotonic() - started
        phase_snapshots_after = _host_snapshots(controller, job, diskstats_hosts)
        if want_counters:
            phase_counters_after = _host_device_counters(
                phase_snapshots_after, diskstats_hosts)
        phase_after_snapshot_seconds = {
            "requested": None,
            "started": snapshot_started,
            "finished": time.monotonic() - started,
            "marker_observed": False}
    # H8: owner page-cache evidence. Expected value bytes are the reads the
    # caller asked the owners for; the SSD bytes are the misses.
    process_snapshots_after = (_host_snapshots(controller, job, diskstats_hosts)
                               if diskstats_hosts else None)
    process_counters_after = (
        _host_device_counters(process_snapshots_after, diskstats_hosts)
        if want_counters and diskstats_hosts else None)
    phase_ready = (phase_snapshots_before is not None
                   and phase_snapshots_after is not None)
    snapshots_before = phase_snapshots_before if phase_ready else None
    snapshots_after = phase_snapshots_after if phase_ready else None
    reads_before = ({index: _snapshot_read_bytes(snapshot)
                     for index, snapshot in snapshots_before.items()}
                    if snapshots_before is not None else None)
    reads_after = ({index: _snapshot_read_bytes(snapshot)
                    for index, snapshot in snapshots_after.items()}
                   if snapshots_after is not None else None)
    disk_read_bytes = _read_delta(reads_before, reads_after)
    process_reads_before = ({index: _snapshot_read_bytes(snapshot)
                             for index, snapshot in process_snapshots_before.items()}
                            if process_snapshots_before is not None else None)
    process_reads_after = ({index: _snapshot_read_bytes(snapshot)
                            for index, snapshot in process_snapshots_after.items()}
                           if process_snapshots_after is not None else None)
    process_disk_read_bytes = _read_delta(process_reads_before,
                                          process_reads_after)
    raw_keys = (raw.get("keys") if raw is not None else None)
    value_keys = (raw_keys if raw_keys is not None
                  else (raw.get("ops") if raw is not None else None))
    expected = None
    if (read_fraction is not None and value_keys and paper.get("value_size")):
        # Read keys are keys x read_fraction; ops are calls for get_many.
        expected = value_keys * read_fraction * paper["value_size"]
    owner_bytes = (sum(value for value in disk_read_bytes.values() if value is not None)
                   if disk_read_bytes else None)
    if disk_read_bytes is not None and None in disk_read_bytes.values():
        owner_bytes = None
    hit_ratio = None
    if expected and owner_bytes is not None:
        hit_ratio = max(0.0, min(1.0, 1.0 - owner_bytes / expected))
    # E8/parallel-pack: the realised owner footprint per value byte and the
    # value bytes resident on the owner page cache at the measured shape. The
    # footprint is the device bytes written per value byte the caller asked to
    # be written; a read-only shape has no denominator and records None.
    writes_before = ({index: _snapshot_write_bytes(snapshot)
                      for index, snapshot in snapshots_before.items()}
                     if snapshots_before is not None else None)
    writes_after = ({index: _snapshot_write_bytes(snapshot)
                     for index, snapshot in snapshots_after.items()}
                    if snapshots_after is not None else None)
    disk_write_bytes = _read_delta(writes_before, writes_after)
    process_writes_before = ({index: _snapshot_write_bytes(snapshot)
                              for index, snapshot in process_snapshots_before.items()}
                             if process_snapshots_before is not None else None)
    process_writes_after = ({index: _snapshot_write_bytes(snapshot)
                             for index, snapshot in process_snapshots_after.items()}
                            if process_snapshots_after is not None else None)
    process_disk_write_bytes = _read_delta(process_writes_before,
                                           process_writes_after)
    owner_write_bytes = (sum(value for value in disk_write_bytes.values()
                             if value is not None) if disk_write_bytes else None)
    if disk_write_bytes is not None and None in disk_write_bytes.values():
        owner_write_bytes = None
    written = None
    if (read_fraction is not None and value_keys and paper.get("value_size")):
        written = value_keys * (1.0 - read_fraction) * paper["value_size"]
    footprint = (owner_write_bytes / written
                 if written and owner_write_bytes is not None else None)
    served = (expected * hit_ratio
              if expected and hit_ratio is not None else None)
    caches_before = ({index: (None if snapshot is None else _owner_cache_bytes(snapshot))
                      for index, snapshot in snapshots_before.items()}
                     if snapshots_before is not None else None)
    caches_after = ({index: (None if snapshot is None else _owner_cache_bytes(snapshot))
                     for index, snapshot in snapshots_after.items()}
                    if snapshots_after is not None else None)
    counters_before = phase_counters_before if phase_ready else None
    counters_after = phase_counters_after if phase_ready else None
    counter_totals, counter_changes = _bracketed_counter_delta(
        counters_before, counters_after)
    process_counter_totals, process_counter_changes = _bracketed_counter_delta(
        process_counters_before, process_counters_after)
    recovery_totals, recovery_changes = _bracketed_counter_delta(
        process_counters_before, phase_counters_before)
    device_counter_changes = {"phase": counter_changes,
                              "process": process_counter_changes,
                              "recovery": recovery_changes}
    read_counter_deltas, read_counter_info = _read_counter_deltas(
        phase_read_counters_before, phase_read_counters_after)
    kernel_deltas, kernel_info = _coordinator_kernel_deltas(
        phase_kernel_before, phase_kernel_after, clock)
    after_snapshot_delay, snapshot_bracket_valid = _device_snapshot_bracket(
        phase_after_snapshot_seconds)
    lane_cpu_seconds, lane_cpu_share, thread_cpu_seconds = _thread_cpu_delta(
        phase_threads_before, phase_threads_after, clock)
    read_ahead_before = (phase_snapshots_before
                         if phase_snapshots_before is not None
                         else process_snapshots_before)
    read_ahead_after = (phase_snapshots_after
                        if phase_snapshots_after is not None
                        else process_snapshots_after)
    read_ahead_by_host = (_host_read_ahead(read_ahead_before, read_ahead_after,
                                           diskstats_hosts)
                          if paper.get("device_read_evidence") and diskstats_hosts else None)
    read_ahead_kb = _uniform_read_ahead(read_ahead_by_host)
    owner_caches = (sum(value for value in caches_after.values()
                        if value is not None) if caches_after else None)
    if caches_after is not None and None in caches_after.values():
        owner_caches = None
    kernel_oom = []
    if status != 0:
        dmesg = subprocess.run(["dmesg"], capture_output=True, text=True, timeout=10).stdout
        kernel_oom = _kernel_oom_lines(dmesg.splitlines())
    result = {"argv": argv, "exit_status": status, "clean_exit": clean,
              "between_phase": {"before": between_before, "after": between_after},
              "engine_io": _engine_io_deltas(phase_read_counters_before,
                                             phase_read_counters_after),
              "elapsed_seconds": time.monotonic() - started,
              "cpu_seconds": cpu_seconds, "thread_cpu": thread_cpu,
              "client_cpu_seconds": cpu_at_measure,
              "client_vcpus": client_vcpus,
              "client_cpu_utilisation": client_cpu_utilisation,
              "client_cpu_window_seconds": client_cpu_window,
              "cpu_utilisation_basis": cpu_basis,
              "rate_series_path": "phase-rate.jsonl",
              "owner_anon_samples": anon_samples,
              "owner_kernel_queues": owner_queues,
              "memory_before_kib": memory_before,
              "client_peak_rss_anon_kib": peak_rss_anon_kib,
              "engine_memory": _memory_series_summary(series, "engine_memory"),
              "process_allocator": _memory_series_summary(series, "process_allocator"),
              "kernel_oom": kernel_oom,
              "fabrics_release_seconds": fabrics_release_seconds,
              "fabrics_leaked": fabrics_leaked,
              "disk_read_bytes": disk_read_bytes,
              "owner_read_bytes": owner_bytes,
              "value_bytes_expected": expected,
              "value_bytes_written": written,
              "owner_hit_ratio": hit_ratio,
              "disk_write_bytes": disk_write_bytes,
              "owner_write_bytes": owner_write_bytes,
              "owner_footprint_bytes_per_value_byte": footprint,
              "owner_cache_served_bytes": served,
              "owner_cache_residency_bytes": owner_caches,
              "page_cache_residency_bytes": owner_caches,
              "owner_cache_bytes": caches_after,
              "device_counters": (None if counters_before is None or counters_after is None
                                  else {"before": counters_before,
                                        "after": counters_after}),
              "device_counter_changes": device_counter_changes,
              "device_read_ops": (counter_totals["read_ops"]
                                  if counter_totals is not None else None),
              "device_read_bytes": (counter_totals["read_sectors"] * 512
                                    if counter_totals is not None else None),
              "device_write_ops": (counter_totals["write_ops"]
                                   if counter_totals is not None else None),
              "device_write_bytes": (counter_totals["write_sectors"] * 512
                                     if counter_totals is not None else None),
              "device_process_counters": (
                  None if process_counters_before is None
                  or process_counters_after is None
                  else {"before": process_counters_before,
                        "after": process_counters_after}),
              "device_process_read_ops": (
                  process_counter_totals["read_ops"]
                  if process_counter_totals is not None else None),
              "device_process_read_bytes": (
                  process_counter_totals["read_sectors"] * 512
                  if process_counter_totals is not None else None),
              "device_process_write_ops": (
                  process_counter_totals["write_ops"]
                  if process_counter_totals is not None else None),
              "device_process_write_bytes": (
                  process_counter_totals["write_sectors"] * 512
                  if process_counter_totals is not None else None),
              "device_recovery_read_ops": (
                  recovery_totals["read_ops"]
                  if recovery_totals is not None else None),
              "device_recovery_read_bytes": (
                  recovery_totals["read_sectors"] * 512
                  if recovery_totals is not None else None),
              "process_disk_read_bytes": process_disk_read_bytes,
              "process_disk_write_bytes": process_disk_write_bytes,
              "device_before_snapshot_seconds": phase_before_snapshot_seconds,
              "device_after_snapshot_seconds": phase_after_snapshot_seconds,
              "device_snapshot_after_delay_seconds": after_snapshot_delay,
              "device_snapshot_bracket_valid": snapshot_bracket_valid,
              "read_counters": (
                  None if phase_read_counters_before is None
                  or phase_read_counters_after is None
                  else {"before": phase_read_counters_before,
                        "after": phase_read_counters_after}),
              "read_counter_deltas": read_counter_deltas,
              "read_counter_evidence": read_counter_info,
              "coordinator_kernel": {
                  "before": phase_kernel_before,
                  "after": phase_kernel_after,
                  "deltas": kernel_deltas,
                  "reason": kernel_info.get("reason")},
              "lane_cpu_seconds": lane_cpu_seconds,
              "lane_cpu_share": lane_cpu_share,
              "thread_cpu_seconds": thread_cpu_seconds,
              **(read_counter_deltas or {}),
              **kernel_deltas,
              "coordinator_cache_bytes":
                  0 if cache_off else job.get("coordinator_cache_bytes"),
              **parsed}
    if paper.get("device_read_evidence"):
        result["read_ahead_kb"] = read_ahead_kb
        result["read_ahead_kb_by_host"] = read_ahead_by_host
    if not clean:
        # A client that failed is a measurement failure of this case; the
        # window continues once cleanup is confirmed. The first failure line
        # names the cause; the tail is usually the configuration dump.
        first = next((line for line in output.splitlines()
                      if re.search(r"failed|error|panic", line, re.IGNORECASE)), "")
        raise RuntimeError(
            "paper client did not exit cleanly (status " + str(status)
            + ", leaked controllers " + (",".join(fabrics_leaked) or "none")
            + ", peak RssAnon " + str(peak_rss_anon_kib) + " KiB, kernel OOM "
            + (" | ".join(kernel_oom) or "none") + "): "
            + first[:1024] + " ... " + output[-1024:])
    return result


def _prepared_document(controller, job, directory, api):
    """The prepared-case document the distributed client reads.

    `prepare_tide` starts the owners and prepares the coordinator directory;
    its options are the document. The prepared remote.json carries the prepare
    process defaults, so the job's remote config overrides are applied to the
    in-memory remote config here, the way make_run_config does for kv-research.
    A case prepares once: the cache-off rows of a distributed case reuse these
    options with the coordinator cache at zero.
    """
    options = controller.prepare_tide(job, directory)
    remote = options.get("external_remote_config")
    overrides = job.get("remote_config_overrides") or {}
    if remote is not None and overrides:
        remote = dict(remote)
        for key, value in overrides.items():
            remote[key] = {**remote.get(key, {}), **value} if isinstance(value, dict) else value
        options["external_remote_config"] = remote
    document = directory / "paper-config.json"
    api.dump(document, options)
    return document, options


def _phase_deadline(controller, estimate_seconds, reserve=120):
    return time.monotonic() + min(estimate_seconds + reserve,
                                  safe_remaining(controller, reserve))


def _fill_estimate(paper):
    """The fill deadline budget: the fill at half its planning rate.

    A paper phase that reaches its deadline is fatal, and neither fill rate was
    measured at the parallel scale, so a slower fill than planned is measured,
    not killed. A parallel job states the measured rate of its own dataset.
    """
    rate = paper.get("fill_rate") or (
        DRY_RUN_NATIVE_FILL_RATE if paper["client_backend"] == "thdb"
        else DRY_RUN_DIST_FILL_RATE)
    return 2 * paper["entries"] / rate


def _mixed_arguments(paper, workload):
    """The client's mixed-phase arguments of one workload."""
    return {"duration": paper["measurement_seconds"],
            "read_mode": workload["read_mode"],
            "read_percentage": workload["read_percentage"],
            "zipf": workload["zipf"],
            "callers": workload.get("callers", paper["threads"]),
            "overwrite_ratio": workload.get("overwrite_ratio"),
            "write_batch_size": workload.get("write_batch_size"),
            "read_batch_size": workload.get("read_batch_size")}


def _measurement_columns(phase, workload, paper):
    """Engine share and the caller/fraction labels of one phase."""
    rate = phase.get("ops_per_second")
    mean_micros = phase.get("mean_latency_micros")
    callers = workload.get("callers", paper["threads"])
    # Engine share: the part of one caller's closed loop that the engine spent.
    phase["engine_share"] = (rate * mean_micros / 1e6 / callers
                             if rate is not None and mean_micros is not None
                             and callers else None)
    phase["callers"] = callers
    phase["read_fraction"] = workload["read_percentage"] / 100.0
    return phase


def _capture_failure_evidence(controller, job, directory, case_started_utc=None):
    """Write bounded owner and coordinator journals before tide teardown."""
    evidence = {}
    try:
        evidence["failure_owner_evidence"] = controller.failure_owner_evidence(directory)
    except Exception as exc:
        evidence["failure_owner_evidence"] = {"available": False, "reason": repr(exc)}
    try:
        evidence["failure_coordinator_evidence"] = controller.failure_coordinator_evidence(
            directory, job["case_id"], case_started_utc)
    except Exception as exc:
        evidence["failure_coordinator_evidence"] = {"available": False, "reason": repr(exc)}
    try:
        (directory / "failure-evidence.json").write_text(
            json.dumps(evidence, sort_keys=True))
    except (OSError, TypeError):
        pass
    return evidence


def _workload_config_document(directory, base_document, options, workload, api,
                              *, cache_off=False):
    """The distributed config document of one workload invocation.

    Base rows reuse the prepared document. A cache-off row flips the
    coordinator read cache; a window-control row also sets
    external_remote_config.live_nvme.leased_write_window on its own document so
    the client reads it on that workload's open without touching the others.
    """
    window = workload.get("leased_write_window")
    if window is not None and (type(window) is not int or window <= 0):
        raise api.SafetyError("leased_write_window must be a positive integer")
    poll = workload.get("live_poll_queues")
    if poll is not None and (type(poll) is not int or poll < 0 or poll > 4):
        raise api.SafetyError("live_poll_queues must be an integer from 0 to 4")
    polled_writes = workload.get("live_polled_writes")
    if polled_writes is not None and type(polled_writes) is not bool:
        raise api.SafetyError("live_polled_writes must be a boolean")
    if (not cache_off and window is None and poll is None
            and polled_writes is None):
        return base_document
    if options is None:
        raise api.SafetyError("a workload document requires the prepared distributed options")
    document = dict(options)
    if cache_off:
        document["coordinator_read_cache_bytes"] = 0
    if window is not None or poll is not None or polled_writes is not None:
        remote = document.get("external_remote_config")
        if not isinstance(remote, dict) or not isinstance(remote.get("live_nvme"), dict):
            raise api.SafetyError(
                "a workload live override requires a prepared external remote live NVMe config")
        remote = dict(remote)
        live = dict(remote["live_nvme"])
        if window is not None:
            live["leased_write_window"] = window
        if poll is not None or polled_writes is not None:
            geometry = dict(live.get("queue_geometry") or {})
            if poll is not None:
                geometry["poll_queues"] = poll
            live["queue_geometry"] = geometry
            if polled_writes is not None:
                live["polled_writes"] = polled_writes
        remote["live_nvme"] = live
        document["external_remote_config"] = remote
    if cache_off:
        name = "paper-config-cacheoff"
    else:
        name = "paper-config"
    if window is not None:
        name += "-window-" + workload["name"]
    if poll is not None or polled_writes is not None:
        name += "-row-" + workload["name"]
    path = directory / (name + ".json")
    api.dump(path, document)
    return path


def run_harness_case(controller, job, paper, binary, directory, api):
    """fill -> cooldown -> leading window rows -> reopen -> measured workloads."""
    result = {"schema_version": 1, "case_id": job["case_id"],
              "selection": job["selection"], "backend": job["backend"],
              "binary_sha256": api.digest(binary), "phases": []}
    is_dist = paper["client_backend"] == "dist"
    config_document = None
    options = None
    coordinator = directory / "database"
    if job.get("read_ahead_kb") is not None:
        # Per-case device readahead: applied before the owners/target export
        # or native fill open any case file. The default arm omits this key
        # and leaves the host default untouched (recorded in the row telemetry).
        result["read_ahead"] = controller.apply_case_read_ahead(job, directory)
    if is_dist:
        config_document, options = _prepared_document(controller, job, directory, api)
        coordinator = Path(options["path"])
        db_label = "tidehunter-distributed"
    else:
        db_label = "tidehunter"
    failed = True
    try:
        fill = run_phase(controller, job, paper,
                         _client_argv(binary, paper, "fill", db_path=coordinator,
                                      config_document=config_document),
                         directory / "fill" / "client.log", api,
                         deadline=_phase_deadline(controller, _fill_estimate(paper)),
                         db_label=db_label,
                         owner_anon_samples=paper.get("owner_anon_samples", 0),
                         owner_count=job.get("owner_count", 0))
        result["fill"] = fill
        (directory / "fill-rate.jsonl").write_text(
            (directory / "fill" / "phase-rate.jsonl").read_text())
        if paper["cooldown_seconds"]:
            time.sleep(min(paper["cooldown_seconds"],
                           max(0, safe_remaining(controller, 60))))
        # The owners hold the values; the native host is the controller itself.
        # Owner statistics come from the guest telemetry RPC (H8).
        diskstats_hosts = (list(range(job["owner_count"]))
                           if job.get("owner_count") else [-1])

        def run_workload(workload):
            if paper["gap_seconds"]:
                time.sleep(min(paper["gap_seconds"],
                               max(0, safe_remaining(controller, 60))))
            workload_document = _workload_config_document(
                directory, config_document, options, workload, api)
            phase = run_phase(controller, job, paper,
                              _client_argv(binary, paper, workload, db_path=coordinator,
                                           config_document=workload_document,
                                           mixed=_mixed_arguments(paper, workload)),
                              directory / "workloads" / workload["name"] / "client.log", api,
                              deadline=_phase_deadline(controller,
                                                      paper["measurement_seconds"]
                                                      + PAPER_OPEN_ALLOWANCE_SECONDS),
                              db_label=db_label, owner_count=job.get("owner_count", 0),
                              diskstats_hosts=diskstats_hosts,
                              read_fraction=workload["read_percentage"] / 100.0)
            _measurement_columns(phase, workload, paper)
            phase["workload"] = workload
            result["phases"].append(phase)
            return phase

        window_workloads = [workload for workload in paper["workloads"]
                            if workload.get("window_control")]
        if window_workloads:
            if (paper["workloads"][:len(window_workloads)] != window_workloads
                    or any(workload.get("window_control")
                           for workload in paper["workloads"][len(window_workloads):])):
                raise ValueError("window control workloads must lead the measured list")
            # Right after the fill, before the reopen probe and any read/mix
            # row: the 200 s reopen bound cannot skip these controls, and each
            # row records its own reopen_seconds.
            for workload in window_workloads:
                run_workload(workload)
        if paper.get("measure_open"):
            # H3: measure the reopen of the filled dataset before the first
            # workload, so a slow open is evidence, not an unknown cost.
            probe = run_phase(controller, job, paper,
                              _client_argv(binary, paper, "reopen",
                                           db_path=coordinator,
                                           config_document=config_document,
                                           mixed={"duration": 0, "read_mode": "get",
                                                  "read_percentage": 100, "zipf": 0.0},
                                           measure_open=True),
                              directory / "reopen" / "client.log", api,
                              deadline=_phase_deadline(
                                  controller, 60 + PAPER_OPEN_ALLOWANCE_SECONDS),
                              db_label=db_label,
                              owner_count=job.get("owner_count", 0))
            probe["workload"] = {"name": "reopen", "kind": "reopen", "callers": 0}
            result["reopen"] = probe
            result["reopen_seconds"] = probe.get("reopen_seconds")
        is_parallel = paper.get("parallel") is True
        reopen_stop = None
        if (is_parallel and result.get("reopen_seconds") is not None
                and result["reopen_seconds"] > PARALLEL_REOPEN_BOUND_SECONDS):
            reopen_stop = (f"{result['reopen_seconds']:.1f} s fill-tail reopen "
                           f"exceeds {PARALLEL_REOPEN_BOUND_SECONDS} s; write "
                           "cells of this group skipped")
        cache_off_workloads = tuple(paper.get("cache_off_workloads", ()))
        cache_off_after = paper.get("cache_off_after_workloads")
        cache_off_done = {"value": False}

        def run_cache_off():
            """The cache-off rows, at their priority position when one is set."""
            if cache_off_done["value"] or not cache_off_workloads:
                return
            for workload in cache_off_workloads:
                # The same prepared fleet and dataset with the coordinator read
                # cache off. A second prepare_tide would relaunch the owners.
                off_document = _workload_config_document(
                    directory, config_document, options, workload, api, cache_off=True)
                phase = run_phase(
                    controller, job, paper,
                    _client_argv(binary, paper, workload, db_path=coordinator,
                                 config_document=off_document,
                                 mixed=_mixed_arguments(paper, workload)),
                    directory / "workloads" / workload["name"] / "client.log", api,
                    deadline=_phase_deadline(controller,
                                             paper["measurement_seconds"]
                                             + PAPER_OPEN_ALLOWANCE_SECONDS),
                    db_label=db_label, owner_count=job.get("owner_count", 0),
                    diskstats_hosts=diskstats_hosts,
                    read_fraction=workload["read_percentage"] / 100.0,
                    cache_off=True)
                _measurement_columns(phase, workload, paper)
                phase["workload"] = workload
                result["phases"].append(phase)
            cache_off_done["value"] = True

        for index, workload in enumerate(paper["workloads"]):
            if workload.get("window_control"):
                continue
            if (is_parallel and reopen_stop is not None
                    and workload.get("kind") != "read"):
                # The 200 s bound stops the remaining write cells of this
                # (backend, size) group only; reads already ran first. A W4-P
                # case (no parallel flag, no kind) keeps its old behaviour.
                result.setdefault("skipped_workloads", []).append(
                    {**workload, "reason": reopen_stop})
                continue
            phase = run_workload(workload)
            if (is_parallel and reopen_stop is None
                    and phase.get("reopen_seconds") is not None
                    and phase["reopen_seconds"] > PARALLEL_REOPEN_BOUND_SECONDS):
                reopen_stop = (f"{phase['reopen_seconds']:.1f} s reopen exceeds "
                               f"{PARALLEL_REOPEN_BOUND_SECONDS} s; remaining "
                               "write cells of this group skipped")
            if cache_off_after is not None and index + 1 == cache_off_after:
                run_cache_off()
        if reopen_stop is not None:
            result["reopen_stop"] = reopen_stop
        run_cache_off()
        failed = False
    except BaseException as exc:
        try:
            Path(directory).mkdir(parents=True, exist_ok=True)
            (Path(directory) / "paper_result.partial.json").write_text(
                json.dumps(result, indent=2, sort_keys=True) + "\n")
        except (OSError, TypeError):
            pass
        try:
            exc.paper_result = result
        except Exception:
            pass
        raise
    finally:
        if failed:
            try:
                _capture_failure_evidence(controller, job, directory)
            except Exception:
                pass
        if is_dist:
            try:
                controller.stop_tide()
            except Exception:
                if not failed:
                    raise
            try:
                controller.shared_tide = None
            except Exception:
                if not failed:
                    raise
    reopens = [phase["reopen_seconds"] for phase in result["phases"]
               if phase.get("reopen_seconds") is not None]
    if result.get("reopen") and result["reopen"].get("reopen_seconds") is not None:
        reopens.append(result["reopen"]["reopen_seconds"])
    result["reopen_seconds_max"] = max(reopens) if reopens else None
    # The go/no-go of PARALLEL-PLAN section 11: a reopen above the bound makes
    # window 1 reserve 4.5 h; it never fails the case.
    result["reopen_within_bound"] = (
        None if result["reopen_seconds_max"] is None
        else result["reopen_seconds_max"] <= PARALLEL_REOPEN_BOUND_SECONDS)
    return result


def run_lifecycle(controller, job, paper, binary, directory, api):
    """(a) distributed open -> fill -> close, repeated `cycles` times."""
    result = {"schema_version": 1, "case_id": job["case_id"],
              "selection": job["selection"], "backend": job["backend"],
              "binary_sha256": api.digest(binary), "cycles": []}
    config_document, options = _prepared_document(controller, job, directory, api)
    coordinator = Path(options["path"])
    failed = True
    try:
        for cycle in range(paper["cycles"]):
            phase = run_phase(controller, job, paper,
                              _client_argv(binary, paper, "fill", db_path=coordinator,
                                           config_document=config_document),
                              directory / f"cycle-{cycle}" / "client.log", api,
                              deadline=_phase_deadline(controller, _fill_estimate(paper)),
                              db_label="tidehunter-distributed")
            phase["cycle"] = cycle
            result["cycles"].append(phase)
        failed = False
    finally:
        if failed:
            _capture_failure_evidence(controller, job, directory)
        controller.stop_tide()
        controller.shared_tide = None
    rates = [cycle["ops_per_second"] for cycle in result["cycles"]
             if cycle.get("ops_per_second") is not None]
    result["fill_ops_per_second"] = rates[0] if rates else None
    return result


def _host_setup_receipts(controller):
    """The per-host host-setup receipts the controller wrote before the cases."""
    directory = Path(controller.root) / "host-setup"
    receipts = {}
    if directory.is_dir():
        for path in sorted(directory.glob("host-*.json")):
            try:
                receipts[path.name] = json.loads(path.read_text())
            except (OSError, json.JSONDecodeError):
                receipts[path.name] = {"error": "unreadable receipt"}
    return receipts


def run_memcap(controller, job, paper, binary, directory, api):
    """(c) memory-cap proof per role with the owner anonymous memory recorded.

    The controller's host-setup receipts (written before the first case) are the
    per-role cap proof; this case runs a distributed fill while sampling the
    owner anonymous memory and records the derived owner cap.
    """
    result = {"schema_version": 1, "case_id": job["case_id"],
              "selection": job["selection"], "backend": job["backend"],
              "binary_sha256": api.digest(binary),
              "host_setup": _host_setup_receipts(controller)}
    config_document, options = _prepared_document(controller, job, directory, api)
    coordinator = Path(options["path"])
    failed = True
    try:
        fill = run_phase(controller, job, paper,
                         _client_argv(binary, paper, "fill", db_path=coordinator,
                                      config_document=config_document),
                         directory / "fill" / "client.log", api,
                         deadline=_phase_deadline(controller, _fill_estimate(paper)),
                         db_label="tidehunter-distributed",
                         owner_anon_samples=paper.get("owner_anon_samples", 3),
                         owner_count=job.get("owner_count", 0))
        result["fill"] = fill
        anon = [row["rss_anon_bytes"] for row in fill["owner_anon_samples"]
                if isinstance(row.get("rss_anon_bytes"), int)]
        result["owner_anon_bytes_max"] = max(anon) if anon else None
        failed = False
    finally:
        if failed:
            _capture_failure_evidence(controller, job, directory)
        controller.stop_tide()
        controller.shared_tide = None
    return result


def run_fillrate(controller, job, paper, binary, directory, api):
    """(d) distributed paper-caller fill rate of one value size.

    The case prepares a fresh fleet, runs a small fill, then the client's
    time-bound mixed phase at read_percentage 0 (pure fresh-key inserts) for
    `fillrate_seconds`. A reopen probe then reopens the coordinator with
    `--reuse` for 10 s and records how long the reopen took over the dataset
    the rate phase wrote; that is the snapshot-cadence payoff.
    """
    size = paper["value_size"]
    result = {"schema_version": 1, "case_id": job["case_id"],
              "selection": job["selection"], "backend": job["backend"],
              "binary_sha256": api.digest(binary), "fills": []}
    config_document, options = _prepared_document(controller, job, directory, api)
    coordinator = Path(options["path"])
    failed = True
    try:
        fill_phase = run_phase(controller, job, paper,
                               _client_argv(binary, paper, "fill", db_path=coordinator,
                                            config_document=config_document),
                               directory / f"fill-{size}" / "client.log", api,
                               deadline=_phase_deadline(controller, _fill_estimate(paper)),
                               db_label="tidehunter-distributed")
        rate_phase = run_phase(controller, job, paper,
                               _client_argv(binary, paper,
                                            _workload("fillrate", "get", 0, 0.0),
                                            db_path=coordinator,
                                            config_document=config_document,
                                            mixed={"duration": paper["fillrate_seconds"],
                                                   "read_mode": "get",
                                                   "read_percentage": 0, "zipf": 0.0}),
                               directory / f"fillrate-{size}" / "client.log", api,
                               deadline=_phase_deadline(
                                   controller,
                                   paper["fillrate_seconds"] + PAPER_OPEN_ALLOWANCE_SECONDS),
                               db_label="tidehunter-distributed")
        entry = {"value_size": size, "fill": fill_phase, "rate": rate_phase}
        probe_log = directory / f"reopen-{size}" / "client.log"
        entry["reopen_probe"] = run_phase(
            controller, job, paper,
            _client_argv(binary, paper,
                         _workload("reopen-probe", "get", 100, 0.0),
                         db_path=coordinator,
                         config_document=config_document,
                         mixed={"duration": 10, "read_mode": "get",
                                "read_percentage": 100, "zipf": 0.0}),
            probe_log, api,
            deadline=_phase_deadline(controller, 10 + PAPER_OPEN_ALLOWANCE_SECONDS),
            db_label="tidehunter-distributed")
        entry["reopen_seconds_after_rate"] = _reopen_seconds(
            probe_log.read_text(errors="ignore"))
        result["fills"].append(entry)
        failed = False
    finally:
        if failed:
            _capture_failure_evidence(controller, job, directory)
        controller.stop_tide()
        controller.shared_tide = None
    return result


def _read_digest(digest_dir):
    try:
        return (Path(digest_dir) / "digest.sha256").read_text().strip() or None
    except OSError:
        return None


def run_digest_case(controller, job, paper, binary, directory, api):
    """(b) Get/Exists/Lt digests native vs distributed; the digests must be equal."""
    result = {"schema_version": 1, "case_id": job["case_id"],
              "selection": job["selection"], "backend": job["backend"],
              "binary_sha256": api.digest(binary), "digest_compare": True}
    # Native: a private directory on the coordinator host, no fleet.
    native_dir = directory / "native-database"
    native_digest = directory / "native-digest"
    # The job's paper block names the distributed backend; the native leg runs
    # the same dataset through the single-host engine.
    native_paper = dict(paper, client_backend="thdb")
    native = run_phase(controller, job, native_paper,
                       _client_argv(binary, native_paper, "fill", db_path=native_dir,
                                    digest_dir=str(native_digest)),
                       directory / "native" / "client.log", api,
                       deadline=_phase_deadline(controller, _fill_estimate(paper)),
                       db_label="tidehunter")
    result["native"] = native
    native_sha = _read_digest(native_digest)
    # Distributed: the prepared fleet over the same tiny dataset.
    config_document, options = _prepared_document(controller, job, directory, api)
    coordinator = Path(options["path"])
    dist_digest = directory / "dist-digest"
    failed = True
    try:
        dist = run_phase(controller, job, paper,
                         _client_argv(binary, paper, "fill", db_path=coordinator,
                                      config_document=config_document,
                                      digest_dir=str(dist_digest)),
                         directory / "dist" / "client.log", api,
                         deadline=_phase_deadline(controller, _fill_estimate(paper)),
                         db_label="tidehunter-distributed")
        result["dist"] = dist
        dist_sha = _read_digest(dist_digest)
        result["native_sha256"], result["dist_sha256"] = native_sha, dist_sha
        if native_sha is None or native_sha != dist_sha:
            raise api.SafetyError(
                "paper digests differ: native " + str(native_sha) + " dist " + str(dist_sha))
        failed = False
    finally:
        if failed:
            _capture_failure_evidence(controller, job, directory)
        controller.stop_tide()
        controller.shared_tide = None
    return result


def run_paper_case(controller, job, api):
    """Dispatch one paper job to its runner mode."""
    paper = job["paper"]
    binary = paper_binary(controller, api)
    mode = paper["mode"]
    directory = Path(controller.root) / "cases" / job["case_id"]
    if mode == "case":
        return run_harness_case(controller, job, paper, binary, directory, api)
    if mode == "lifecycle":
        return run_lifecycle(controller, job, paper, binary, directory, api)
    if mode == "memcap":
        return run_memcap(controller, job, paper, binary, directory, api)
    if mode == "fillrate":
        return run_fillrate(controller, job, paper, binary, directory, api)
    if mode == "digest":
        return run_digest_case(controller, job, paper, binary, directory, api)
    raise api.SafetyError("unknown paper mode: " + str(mode))


# Planning price of one host-hour per machine type, in nanodollars. The -48 rate
# is linear in vCPU (3 x -16), the same rule that prices -32 at exactly 2 x.
PARALLEL_MACHINE_RATES = {"z4m-highmem-16": 3287109973,
                          "z4m-highmem-48": 9861329919}
# The footprint column counts every device write the owner made during the row,
# WAL, snapshot and index included, not only frame payload bytes. The residency
# column is the sum of the owners' /proc/meminfo Cached at the row end; the
# served column is expected value bytes times the owner hit ratio.
PARALLEL_REPORT_COLUMNS = (
    "source", "backend", "value_size", "workload", "callers", "ops_per_second",
    "mean_latency_micros", "engine_share", "client_cpu_utilisation", "verdict",
    "p50_micros", "p99_micros", "p999_micros",
    "reopen_seconds", "fill_ops_per_second", "hosts",
    "per_host_ops_per_second", "ops_per_usd", "owner_hit_ratio",
    "owner_footprint_bytes_per_value_byte", "owner_cache_served_bytes",
    "owner_cache_residency_bytes", "page_cache_residency_bytes",
    "coordinator_cache_bytes",
    "device_read_ops_per_call", "device_read_ops_per_key",
    "device_read_bytes", "device_read_bytes_per_call",
    "device_read_bytes_per_key", "device_recovery_read_bytes",
    "device_before_snapshot_seconds", "device_after_snapshot_seconds",
    "device_read_qualification",
    "device_read_qualification_reason",
    "device_snapshot_bracket_valid",
    "device_snapshot_after_delay_seconds", "device_write_bytes",
    "device_write_ops", "device_write_bytes_per_call",
    "device_write_bytes_per_key", "read_ahead_kb",
    "write_batch_size", "read_batch_size", "calls_per_second",
    "keys_per_second", "read_strategy", "leased_write_window",
    "leased_window_bound", "leased_window_frames_mean",
    "leased_window_frames_max", "leased_window_samples",
    "frame_packing",
    "grant_hits", "grant_misses", "grant_evictions",
    "lane_cpu_share", "lane_cpu_seconds", "submit_samples", "submit_ns",
    "read_enters", "read_io_samples", "read_io_ns",
    "read_io_inline_samples", "read_io_inline_ns", "copy_bytes_avoided",
    "read_eio_retries", "read_eio_exhausted",
    "lane_inflight_samples", "lane_inflight_requests_sum",
    "lane_inflight_operations_sum",
    "leased_packed_page_deferrals", "leased_packed_page_deferral_ns",
    "leased_packed_page_overlap_waits",
    "leased_packed_page_overlap_wait_ns",
    "leased_write_ns", "leased_write_samples",
    "softirq_net_rx", "softirq_block", "softirq_tasklet",
    "rdma_interrupts",
    "system_cpu_user_ns", "system_cpu_sys_ns", "system_cpu_softirq_ns")


def _verdict(engine_share, utilisation):
    """The row verdict of the parallel plan.

    A row is client_bound only when the client host was >= 95% busy. An
    engine_share below 0.5 means the client's own overhead (key/value
    derivation, asserts) dominates its loop; the same client runs on both
    backends, so the row is kept and labelled, never dropped.
    """
    if utilisation is not None and utilisation >= 0.95:
        return "client_bound"
    if engine_share is not None and engine_share < 0.5:
        return "client_overhead_dominates"
    return "engine_share_ok"


def _machine_rate(spec):
    machine = spec.get("machine_type", "z4m-highmem-16")
    return machine, PARALLEL_MACHINE_RATES.get(machine)


def _row_rate_columns(rate, hosts, host_rate):
    """Per-host and per-USD throughput of one row."""
    per_host = rate / hosts if rate is not None and hosts else None
    per_usd = (rate * 3600 / (hosts * host_rate / 1e9)
               if rate is not None and host_rate and hosts else None)
    return per_host, per_usd


def _phase_flow_counts(phase, read_fraction):
    """Read/write calls and keys of one measured phase.

    RAW `ops` counts calls and RAW `keys` counts value keys (calls times the
    uniform batch size; one key per mixed-row call). The read/write shares
    follow the phase's read fraction. Older evidence without raw keys falls
    back to the call count, preserving the pre-batch metrics.
    """
    raw = phase.get("raw_phase") or {}
    raw_ops = raw.get("ops")
    raw_keys = raw.get("keys")
    if raw_keys is None:
        raw_keys = phase.get("keys")
    if raw_keys is None:
        raw_keys = raw_ops
    def share(total, fraction):
        if total is None or fraction is None or fraction <= 0:
            return 0
        return int(round(total * fraction))
    read_fraction = 0.0 if read_fraction is None else read_fraction
    write_fraction = 1.0 - read_fraction
    return (share(raw_ops, read_fraction), share(raw_keys, read_fraction),
            share(raw_ops, write_fraction), share(raw_keys, write_fraction))


def _device_read_row(phase, read_fraction):
    """Device read metrics per call and per key, and the controller's verdict.

    Per-call denominators are the successful read calls (`raw_phase.ops` times
    the read fraction); per-key denominators are the read keys (`raw_phase.keys`
    times the read fraction). Numerators are the summed device read operations
    and bytes from the owner diskstats (or the native host data device
    counter). A row below the controller's cold ratio threshold is reported
    unqualified with its reason, never dropped.
    """
    read_calls, read_keys, _, _ = _phase_flow_counts(phase, read_fraction)
    if read_calls <= 0:
        return None, None, None, None, None, None, "not_applicable", \
            "no_read_operations"
    read_ops = phase.get("device_read_ops")
    read_bytes = phase.get("device_read_bytes")
    bytes_per_call = (read_bytes / read_calls
                      if read_bytes is not None and read_calls else None)
    bytes_per_key = (read_bytes / read_keys
                     if read_bytes is not None and read_keys else None)
    ops_per_key = (read_ops / read_keys
                   if read_ops is not None and read_keys else None)
    if read_ops is None:
        return (None, ops_per_key, bytes_per_call, bytes_per_key,
                read_calls, read_keys, "unqualified",
                "device_read_counters_unavailable")
    ratio = read_ops / read_calls
    if ratio < DEVICE_READ_RATIO_MIN:
        return (ratio, ops_per_key, bytes_per_call, bytes_per_key,
                read_calls, read_keys, "unqualified", DEVICE_READ_RATIO_REASON)
    return (ratio, ops_per_key, bytes_per_call, bytes_per_key,
            read_calls, read_keys, "qualified", None)


def _device_write_row(phase, read_fraction, write_bytes):
    """Device write bytes per successful write call (null without write calls)."""
    _, _, write_calls, _ = _phase_flow_counts(phase, read_fraction)
    if write_calls <= 0 or write_bytes is None:
        return None
    return write_bytes / write_calls


def _device_write_key_row(phase, read_fraction, write_bytes):
    """Device write bytes per written key (null without write keys)."""
    _, _, _, write_keys = _phase_flow_counts(phase, read_fraction)
    if write_keys <= 0 or write_bytes is None:
        return None
    return write_bytes / write_keys


def _rederived_device_counters(phase):
    """Counter totals and device changes from stored before/after snapshots."""
    counters = phase.get("device_counters")
    if not isinstance(counters, dict):
        return None, None
    return _device_counter_delta(counters.get("before"), counters.get("after"))


def _paper_phase_rows(result, spec, job):
    """One report row per measured workload of a paper case."""
    _, host_rate = _machine_rate(spec)
    hosts = int(spec.get("owner_hosts", 0)) + 1
    fill = result.get("fill") or {}
    rows = []
    for phase in result.get("phases", ()):
        workload = phase.get("workload") or {}
        if workload.get("kind") == "reopen":
            continue
        rate = phase.get("ops_per_second")
        per_host, per_usd = _row_rate_columns(rate, hosts, host_rate)
        latency = phase.get("latency_micros") or {}
        read_fraction = (phase.get("read_fraction")
                         if phase.get("read_fraction") is not None
                         else (workload.get("read_percentage", 100) / 100.0))
        # Reports re-derive measured device counters from the stored phase
        # snapshots, so an offline report can repair rows from an older
        # package that collapsed when a transient NVMe device appeared.
        phase_view = phase
        rederived_totals, rederived_changes = _rederived_device_counters(phase)
        counter_changes = phase.get("device_counter_changes")
        if rederived_changes is not None:
            if isinstance(counter_changes, dict):
                counter_changes = dict(counter_changes)
                counter_changes["phase"] = rederived_changes
            else:
                counter_changes = {"phase": rederived_changes}
        if rederived_totals is not None:
            phase_view = dict(phase)
            phase_view["device_read_ops"] = rederived_totals["read_ops"]
            phase_view["device_read_bytes"] = (
                rederived_totals["read_sectors"] * 512)
            phase_view["device_write_ops"] = rederived_totals["write_ops"]
            phase_view["device_write_bytes"] = (
                rederived_totals["write_sectors"] * 512)
        (read_ratio, read_ops_per_key, read_bytes_per_call,
         read_bytes_per_key, read_calls, read_keys,
         read_qualification, read_reason) = _device_read_row(
             phase_view, read_fraction)
        write_bytes = (phase_view.get("device_write_bytes")
                       if phase_view.get("device_write_bytes") is not None
                       else phase_view.get("owner_write_bytes"))
        rows.append({
            "case_id": job["case_id"], "source": "paper",
            "backend": job["backend"], "value_size": job.get("value_size"),
            "workload": workload.get("name"), "callers": phase.get("callers"),
            "ops_per_second": rate,
            "mean_latency_micros": phase.get("mean_latency_micros"),
            "p50_micros": latency.get("p50"), "p99_micros": latency.get("p99"),
            "p999_micros": latency.get("p99.9"),
            "engine_share": phase.get("engine_share"),
            "client_cpu_utilisation": phase.get("client_cpu_utilisation"),
            "verdict": _verdict(phase.get("engine_share"),
                                phase.get("client_cpu_utilisation")),
            "reopen_seconds": phase.get("reopen_seconds"),
            "fill_ops_per_second": fill.get("ops_per_second"),
            "hosts": hosts, "per_host_ops_per_second": per_host,
            "ops_per_usd": per_usd,
            "owner_hit_ratio": phase.get("owner_hit_ratio"),
            "owner_footprint_bytes_per_value_byte":
                phase.get("owner_footprint_bytes_per_value_byte"),
            "owner_cache_served_bytes": phase.get("owner_cache_served_bytes"),
            "owner_cache_residency_bytes":
                phase.get("owner_cache_residency_bytes"),
            "page_cache_residency_bytes": (
                phase.get("page_cache_residency_bytes")
                if phase.get("page_cache_residency_bytes") is not None
                else phase.get("owner_cache_residency_bytes")),
            "coordinator_cache_bytes": phase.get("coordinator_cache_bytes"),
            "device_read_ops_per_call": read_ratio,
            "device_read_ops_per_key": read_ops_per_key,
            "device_read_bytes": phase_view.get("device_read_bytes"),
            "device_read_bytes_per_call": read_bytes_per_call,
            "device_read_bytes_per_key": read_bytes_per_key,
            "device_recovery_read_bytes": phase.get("device_recovery_read_bytes"),
            "device_before_snapshot_seconds": phase.get(
                "device_before_snapshot_seconds"),
            "device_after_snapshot_seconds": phase.get(
                "device_after_snapshot_seconds"),
            "device_snapshot_bracket_valid": phase.get(
                "device_snapshot_bracket_valid"),
            "device_snapshot_after_delay_seconds": phase.get(
                "device_snapshot_after_delay_seconds"),
            "device_read_qualification": read_qualification,
            "device_read_qualification_reason": read_reason,
            "device_write_bytes": write_bytes,
            "device_write_ops": phase_view.get("device_write_ops"),
            "device_counter_changes": counter_changes,
            "device_write_bytes_per_call": _device_write_row(
                phase_view, read_fraction, write_bytes),
            "device_write_bytes_per_key": _device_write_key_row(
                phase_view, read_fraction, write_bytes),
            "read_ahead_kb": phase.get("read_ahead_kb"),
            "read_ahead_kb_by_host": phase.get("read_ahead_kb_by_host"),
            "owner_kernel_queues": phase.get("owner_kernel_queues"),
            "write_batch_size": phase.get("write_batch_size"),
            "read_batch_size": phase.get("read_batch_size"),
            "calls_per_second": (phase.get("calls_per_second")
                                 if phase.get("calls_per_second") is not None
                                 else rate),
            "keys_per_second": (phase.get("keys_per_second")
                                if phase.get("keys_per_second") is not None
                                else rate),
            "read_strategy": phase.get("read_strategy"),
            "leased_write_window": phase.get("leased_write_window"),
            "leased_window_bound": phase.get("leased_window_bound"),
            "leased_window_frames_mean": phase.get("leased_window_frames_mean"),
            "leased_window_frames_max": phase.get("leased_window_frames_max"),
            "leased_window_samples": phase.get("leased_window_samples"),
            "frame_packing": job.get("frame_packing", "off"),
            "grant_hits": phase.get("grant_hits"),
            "grant_misses": phase.get("grant_misses"),
            "grant_evictions": phase.get("grant_evictions"),
            "lane_cpu_share": phase.get("lane_cpu_share"),
            "lane_cpu_seconds": phase.get("lane_cpu_seconds"),
            "submit_samples": phase.get("submit_samples"),
            "submit_ns": phase.get("submit_ns"),
            "read_enters": phase.get("read_enters"),
            "read_io_samples": phase.get("read_io_samples"),
            "read_io_ns": phase.get("read_io_ns"),
            "read_io_inline_samples": phase.get("read_io_inline_samples"),
            "read_io_inline_ns": phase.get("read_io_inline_ns"),
            "copy_bytes_avoided": phase.get("copy_bytes_avoided"),
            "read_eio_retries": phase.get("read_eio_retries"),
            "read_eio_exhausted": phase.get("read_eio_exhausted"),
            "lane_inflight_samples": phase.get("lane_inflight_samples"),
            "lane_inflight_requests_sum":
                phase.get("lane_inflight_requests_sum"),
            "lane_inflight_operations_sum":
                phase.get("lane_inflight_operations_sum"),
            "leased_packed_page_deferrals":
                phase.get("leased_packed_page_deferrals"),
            "leased_packed_page_deferral_ns":
                phase.get("leased_packed_page_deferral_ns"),
            "leased_packed_page_overlap_waits":
                phase.get("leased_packed_page_overlap_waits"),
            "leased_packed_page_overlap_wait_ns":
                phase.get("leased_packed_page_overlap_wait_ns"),
            "leased_write_ns": phase.get("leased_write_ns"),
            "leased_write_samples": phase.get("leased_write_samples"),
            "softirq_net_rx": phase.get("softirq_net_rx"),
            "softirq_block": phase.get("softirq_block"),
            "softirq_tasklet": phase.get("softirq_tasklet"),
            "rdma_interrupts": phase.get("rdma_interrupts"),
            "system_cpu_user_ns": phase.get("system_cpu_user_ns"),
            "system_cpu_sys_ns": phase.get("system_cpu_sys_ns"),
            "system_cpu_softirq_ns": phase.get("system_cpu_softirq_ns"),
            "engine_memory": phase.get("engine_memory"),
            "process_allocator": phase.get("process_allocator"),
            "status": "completed",
        })
    for workload in result.get("skipped_workloads", ()):
        # The 200 s reopen stop of this (backend, size) group skipped the
        # remaining write cells; the row records the stop, never a value.
        rows.append({
            "case_id": job["case_id"], "source": "paper",
            "backend": job["backend"], "value_size": job.get("value_size"),
            "workload": workload.get("name"), "callers": workload.get("callers"),
            "status": "skipped", "reason": workload.get("reason"),
            "fill_ops_per_second": fill.get("ops_per_second"),
            "hosts": hosts,
            "frame_packing": job.get("frame_packing", "off"),
            "engine_memory": None,
            "process_allocator": None,
        })
    return rows


def _replay_row(directory, job, spec):
    """One report row of a replay cell: rate and mean latency from its samples."""
    _, host_rate = _machine_rate(spec)
    hosts = int(spec.get("owner_hosts", 0)) + 1
    summary_path = directory / "result" / "summary.json"
    summary = json.loads(summary_path.read_text())
    profile = (summary.get("phase_counts") or {}).get("profile") or {}
    elapsed = profile.get("measurement_elapsed_seconds")
    counts = (summary.get("phase_counts") or {}).get("counts") or {}
    calls = (counts.get("store_gets", 0) + counts.get("write_calls", 0)
             if counts else None)
    rate = (calls / elapsed if calls and elapsed else None)
    mean_micros = None
    samples_path = directory / "result" / "samples.csv"
    if samples_path.is_file():
        with samples_path.open(newline="") as stream:
            values = [int(row["api_ns"]) / 1000.0 for row in csv.DictReader(stream)
                      if row.get("api_ns")]
        if values:
            mean_micros = statistics.mean(values)
    per_host, per_usd = _row_rate_columns(rate, hosts, host_rate)
    return {
        "case_id": job["case_id"], "source": "replay",
        "backend": job["backend"], "value_size": None,
        "workload": f"replay-k{job.get('checkpoint_pipeline_depth', 1)}",
        "callers": job.get("concurrency"),
        "ops_per_second": rate, "mean_latency_micros": mean_micros,
        "p50_micros": None, "p99_micros": None, "p999_micros": None,
        "engine_share": (rate * mean_micros / 1e6 / job["concurrency"]
                         if rate is not None and mean_micros is not None
                         and job.get("concurrency") else None),
        "client_cpu_utilisation": None,
        "verdict": _verdict(
            (rate * mean_micros / 1e6 / job["concurrency"]
             if rate is not None and mean_micros is not None
             and job.get("concurrency") else None), None),
        "reopen_seconds": None, "fill_ops_per_second": None,
        "hosts": hosts, "per_host_ops_per_second": per_host,
        "ops_per_usd": per_usd, "owner_hit_ratio": None,
        "status": "completed",
    }


def report(root):
    """The parallel window report: the plan's H8 columns, one row per workload.

    Paper rows read each case's `paper_result.json`; replay rows read the
    replay summary and its raw samples. A failed case contributes a row with
    its status, never a measured value.
    """
    root = Path(root)
    matrix = json.loads((root / "matrix.json").read_text())
    spec = matrix.get("spec") or {}
    jobs = matrix.get("jobs") or []
    rows, failures = [], []
    for job in jobs:
        directory = root / "cases" / job["case_id"]
        try:
            receipt = json.loads((directory / "receipt.json").read_text())
        except (OSError, ValueError):
            failures.append({"case_id": job["case_id"], "error": "receipt unreadable"})
            continue
        if receipt.get("status") != "completed":
            failures.append({"case_id": job["case_id"], "error": receipt.get("error")})
            continue
        try:
            if job.get("case_kind") == "paper_case":
                result = json.loads((directory / "paper_result.json").read_text())
                rows.extend(_paper_phase_rows(result, spec, job))
            elif job.get("case_kind") == "mainnet_replay":
                rows.append(_replay_row(directory, job, spec))
        except (OSError, KeyError, TypeError, ValueError) as exc:
            failures.append({"case_id": job["case_id"],
                             "error": type(exc).__name__ + ": " + str(exc)[:256]})
    return {"schema_version": 1, "complete": not failures,
            "planned_cases": len(jobs), "completed_cases": len(jobs) - len(failures),
            "columns": list(PARALLEL_REPORT_COLUMNS), "rows": rows,
            "failures": failures,
            "interpretation": [
                "Throughput and percentiles come from the paper client's own report; "
                "engine_share is ops/s x mean DB-call latency / callers.",
                "reopen_seconds is the client's stamped open span (or --measure-open total).",
                "owner_hit_ratio is 1 - owner SSD read bytes / requested value bytes.",
                "fill_ops_per_second is the fill phase's exact RAW rate.",
                "device_read_ops_per_call is summed device read operations per "
                "successful read call; it qualifies at the controller's cold ratio "
                f"threshold ({DEVICE_READ_RATIO_MIN}) and unqualified rows carry a reason.",
                "device_read_ops_per_key and device_read_bytes_per_key divide the "
                "same device counters by the read keys (calls times the uniform "
                "read batch size; the read share of keys in a mixed row); "
                "device_write_bytes_per_key divides the write bytes by the written keys.",
                "device_read_ops_and_bytes cover only the measured client phase "
                "between the open-complete and RAW-phase log markers, excluding "
                "open/WAL replay and close; device_recovery_read_bytes is the "
                "diagnostic device read bytes between process start and the "
                "open-complete marker.",
                "device_counter_changes records any block device that appeared "
                "or vanished between the before/after snapshots; device totals "
                "use the common owner-data devices and are re-derived offline "
                "from the stored device_counters snapshots.",
                "device_after_snapshot_seconds records the RAW request time "
                "(`requested`), the actual start (`started`) and end (`finished`) "
                "of the after host telemetry; device_snapshot_bracket_valid is "
                "false when the after snapshot started more than "
                f"{DEVICE_SNAPSHOT_AFTER_MAX_DELAY_SECONDS} s after the RAW marker "
                "or was only an exit fallback, and "
                "device_snapshot_after_delay_seconds records that lag.",
                "page_cache_residency_bytes is the measured host Cached/page-cache "
                "residency at the end of the measured phase (native host or owner sum).",
                "device_write_bytes is the summed device write bytes (owner diskstats "
                "or native data device) during the measured phase.",
                "read_ahead_kb is the data-device queue read_ahead_kb reported by "
                "every storage host at the measured phase (uniform across hosts).",
                "frame_packing is the case's job-level frame layout: 'pack' "
                "(exact-length frames) or 'off' (4096-byte block-rounded frames).",
                "ops_per_second is calls/s (RAW ops); keys_per_second is keys/s, "
                "calls/s times the uniform batch size or the RAW keys count in a "
                "mixed row; latency columns are per timed call.",
                "leased_write_window, leased_window_bound and the frames-in-flight "
                "mean/max/samples are the distributed client's per-owner leased "
                "window occupancy during the row.",
                "softirq_net_rx, softirq_block and softirq_tasklet are the summed "
                "per-CPU /proc/softirqs deltas, and rdma_interrupts is the summed "
                "RDMA/irdma vector delta from /proc/interrupts, both on the "
                "coordinator host over the measured phase.",
                "system_cpu_user_ns, system_cpu_sys_ns and system_cpu_softirq_ns "
                "are the coordinator-wide /proc/stat user/system/softirq CPU time "
                "deltas over the measured phase."]}


def format_report(document):
    """Text table of the H8 columns."""
    lines = ["| " + " | ".join(PARALLEL_REPORT_COLUMNS) + " |",
             "|" + "---|" * len(PARALLEL_REPORT_COLUMNS)]
    for row in document["rows"]:
        cells = []
        for column in PARALLEL_REPORT_COLUMNS:
            value = row.get(column)
            if isinstance(value, float):
                cells.append(f"{value:.2f}")
            elif value is None:
                cells.append("")
            else:
                cells.append(str(value))
        lines.append("| " + " | ".join(cells) + " |")
    if document["failures"]:
        lines.append("")
        lines.extend(f"FAILED {item['case_id']}: {item['error']}"
                     for item in document["failures"])
    return "\n".join(lines)


def run_case(controller, job, api):
    """One paper harness case (mirrors the F9 tool case envelope)."""
    directory = api.guarded(controller.root / "cases" / job["case_id"], controller.root)
    directory.mkdir(parents=True, exist_ok=False)
    case_started_utc = datetime.now(timezone.utc).isoformat()
    receipt = {"job": job, "status": "failed",
               "binary_blake2b512": controller.config["binary_blake2b512"],
               "artifacts_sha256": {}, "measurement_evidence": {},
               "counter_evidence": {}, "raw_artifacts_validated": False}
    started, failure = time.monotonic(), None
    controller.select_monitoring(job, directory)
    try:
        api.cloud_campaign.validate_case_job(job)
        controller.guard()
        controller.stop_tide()
        controller.shared_tide = None
        if controller.active_tide is not None or controller.active_backend is not None:
            raise api.SafetyError("paper cases require a quiescent fleet")
        result = run_paper_case(controller, job, api)
        path = directory / "paper_result.json"
        api.dump(path, result)
        receipt["paper_result"] = {"path": path.name, "sha256": api.digest(path)}
        receipt["status"] = "completed"
    except Exception as exc:
        failure = exc
        receipt["error"] = type(exc).__name__ + ": " + str(exc)
        api.dump(directory / "failure.json", failure_evidence(exc))
    finally:
        # Capture exact owner and coordinator journals while the units still
        # exist, even when the later teardown fails or loses an owner host.
        if failure is not None:
            evidence = None
            evidence_path = directory / "failure-evidence.json"
            if evidence_path.is_file():
                try:
                    evidence = json.loads(evidence_path.read_text())
                except (OSError, ValueError, TypeError):
                    evidence = None
            if not isinstance(evidence, dict):
                evidence = _capture_failure_evidence(controller, job, directory, case_started_utc)
            receipt["failure_owner_evidence"] = evidence.get("failure_owner_evidence")
            receipt["failure_coordinator_evidence"] = evidence.get("failure_coordinator_evidence")
        # A paper case that started the tide must stop it even on failure.
        if controller.active_tide is not None:
            try:
                controller.stop_tide()
                controller.shared_tide = None
            except Exception as exc:
                receipt["tide_stop_error"] = repr(exc)[:256]
        api.dump(directory / "phase_timing.json", {
            "schema_version": 1, "case_id": job["case_id"], "spans": [
                {"operation": "paper_case", "host_index": 0,
                 "monotonic_start_ns": int(started * 1e9),
                 "monotonic_end_ns": time.monotonic_ns(),
                 "status": receipt["status"]}]})
        receipt["phase_timing"] = {"path": "phase_timing.json",
                                   "sha256": api.digest(directory / "phase_timing.json")}
        api.dump(directory / "receipt.json", receipt)
        controller.finish_monitoring(job, directory, receipt)
        api.dump(directory / "receipt.json", receipt)
    if isinstance(failure, (api.SafetyError, api.InfrastructureError, OSError,
                            subprocess.TimeoutExpired)):
        raise failure
    return receipt