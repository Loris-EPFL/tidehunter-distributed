"""Campaign B window W4-K: the kv-research decomposition and A/B cells.

Every cell runs distributed on the leased six-host fleet with the P-default
binary; the D arm is an explicit remote override set. Every closed-loop cell
carries the E4 share-nothing dispatch (`caller_dispatch` with one client shard
per caller), so latency rows exclude client queueing.

Dataset. Owners are capped through the spec `host_setup`: the owner page cache
is 8 GiB / 5 / 4 = 410 MiB per host, and the coordinator usable memory is
32 GiB. The 4:1 data-to-cache ratio therefore holds at the K3 cache cohort:
its dataset is 8 GiB at 1 KiB (8,388,608 keys), a 1-1.5 min fill. Every other
cell stays W1-sized, so its whole dataset stays page-cache-resident on the
window owner cache (5 x 410 MiB) with margin:

- K1 put-64 B cells: 16,777,216 keys (1 GiB); put1k-c36: 1,048,576 keys
  (1 GiB).
- K2 cells: the W1 shapes (262,144 keys at 4 KiB; 1,048,576 keys at 1 KiB).
- K4 cells: 8,388,608 keys at 64 B, 4,194,304 at 128 B (0.5 GiB each) and
  16,384 keys at 64 KiB (1 GiB).
- K5 owner-scaling cells: 204,800 keys (200 MiB). The 1-owner cells hold the
  whole dataset on one owner, so they size to that owner's page cache; all
  four K5 cells share one size to keep the owner-count A/B controlled.

Each live cell provisions its own owner capsules and refills its dataset, so
the per-cell fill time scales with keys x value_size; the rehearsal measures
the real preload rate before the window is scheduled.

Timed ceilings (E10): a ceiling is 3 x the expected peak rate x the measured
seconds. The rate is the W1 measured rate where the kind was measured, else
the campaign-B 500k calls/s assumption. A ceiling hit fails the case
(`analyze.MeasurementCeilingExceeded`); it never produces a row.

Order: error-prone kinds first (the get_many fabric path, then the write arms,
then the cache cells, the value sizes and the owner scaling).

Native twin. The twin windows re-run every W4-K measure that has a native
meaning on single TideHunter with the reviewed twin conversion: the same
datasets, callers and durations on one host. The publication arms, the lane
and queue A/B cells and the owner-count scaling have no native meaning and
stay out. The windows split by the memory rule: `campaign_b_w4_k_twin` runs
every twin cell except the K3 cache cohort on an uncapped host (those cells
are page-cache-resident on distributed too, like W1), and
`campaign_b_w4_k_twin_k3` runs the six K3 cache cells (8 GiB at 1 KiB) on
the host capped at 6 GiB of page cache. The coordinator cache maps to the
native value cache, and a cache-off row carries no value cache. The twin
ceilings use the native peaks: 5M reads/s and 2M puts/s.
"""
import copy

import cloud_campaign

SELECTION = "campaign_b_w4_k"
REHEARSAL_SELECTION = "campaign_b_w4_k_rehearsal"
GROUP = "CB4K"
REHEARSAL_GROUP = "CB4KR"

GIB = 1024**3
# The K3 cache cohort dataset: 8 GiB at 1 KiB. With the owner cap below this
# is the 4:1 data-to-cache ratio of the cache decomposition.
W4K_K3_KEYS = 8 * GIB // 1024
# The K5 owner-scaling dataset: 200 MiB at 1 KiB. The 1-owner cells hold the
# whole dataset on one owner, so they fit that owner's 410 MiB page cache.
W4K_K5_KEYS = 204_800
# The W1-sized 1 KiB dataset of the K1 put1k-c36 cell.
W4K_W1_1K_KEYS = 1_048_576
# Per-window memory caps (spec `host_setup`). A role's usable memory is its
# page-cache budget plus the 4 GiB the host setup leaves outside the hugepage
# reservation. The owner anonymous-memory figure is the rehearsal-measured
# parameter; 4 GiB keeps the owner file cache at 8 GiB / 5 / 4, the 4:1 data
# to cache ratio of the K3 cohort.
W4K_OWNER_ANON_BYTES = 4 * GIB
W4K_COORDINATOR_USABLE_BYTES = 32 * GIB
W4K_OWNER_PAGE_CACHE_BYTES = 8 * GIB // 5 // 4 + W4K_OWNER_ANON_BYTES - 4 * GIB

# E10: ceiling = margin x expected peak rate x measured seconds.
W4K_CEILING_MARGIN = 3
W4K_ASSUMED_CALLS_PER_SECOND = cloud_campaign.CAMPAIGN_B_TIMED_CALLS_PER_SECOND
# W1 measured peak rates, keyed by (kind, value_size, arm, concurrency).
W4K_MEASURED_CALLS_PER_SECOND = {
    ("put", 64, "D", 8): 84_000,
    ("put", 64, "P", 8): 104_000,
    ("read", 1024, "P", 8): 168_000,
    ("get_many", 4096, "P", 8): 7_400,
}
# Every call of every phase (preload, warm-up, measurement) is one
# samples.csv row of about 110 bytes; the controller refuses a retained
# evidence file over 4 GiB, and the analysis holds every row in memory. A cell
# whose 60 s window can offer more rows than W4K_RAW_SAMPLE_ROWS (a cache-hit
# read at 1.75M calls/s, a native twin) runs count-bound instead.
W4K_RAW_SAMPLE_ROWS = 24_000_000
W4K_CALLS_PER_CALLER = 1_500_000
# The K3 hot warm-up fills the caches: the coordinator cache (1M entries) and
# the five owner caches (about 2M entries) fill after about 3M uniform calls.
W4K_HOT_WARMUP_C8 = 4_000_000
W4K_HOT_WARMUP_C1 = 2_000_000

# The native single-host twin of W4-K: the uncapped window
# (`campaign_b_w4_k_twin`) and the capped K3 cache window
# (`campaign_b_w4_k_twin_k3`).
TWIN_SELECTION = "campaign_b_w4_k_twin"
TWIN_K3_SELECTION = "campaign_b_w4_k_twin_k3"
TWIN_GROUP = "CB4KT"
# E10 native ceiling of the disk-bound 64 KiB put, the one timed twin cell: a
# native put sustains at most 2M calls/s on this hardware class; the ceiling
# is 3 x the peak.
W4K_NATIVE_PUT_CALLS_PER_SECOND = 2_000_000
# The K3 twin window caps the host page cache at 6 GiB: usable memory is
# about 10 GiB (the 4 GiB process-anonymous allowance plus about the
# distributed owners' 2 GiB total value cache). The effective value cache is
# the case host meminfo `Cached` in the report, not the cap. Every other
# twin cell is page-cache-resident (like W1), so its window leaves the host
# uncapped (`twin_page_cache_bytes: None`).
W4K_TWIN_K3_PAGE_CACHE_BYTES = 6 * GIB
# The native value cache is counted in entries per keyspace and the backend
# caps it at 1,000,000 entries, while the distributed coordinator cache is
# 1 GiB of bytes. A cache-on twin row carries the largest legal entry count
# (97.7% of the distributed cache at 1 KiB values); a cache-off row carries
# no value cache.
W4K_NATIVE_VALUE_CACHE_ENTRIES = 1_000_000
# The K1 put-64 B twin names its 16,777,216-key scaling cohort so its label
# stays distinct from the K4 value-size put64-c8 cell (8,388,608 keys).
W4K_TWIN_LABELS = {"put64-c8-p": "put64-c8-16m"}


def host_setup():
    """The spec-level `host_setup` caps of the W4-K window."""
    return {"owner_page_cache_bytes": W4K_OWNER_PAGE_CACHE_BYTES,
            "coordinator_page_cache_bytes": W4K_COORDINATOR_USABLE_BYTES - 4 * GIB}


def _arm_overrides(arm):
    if arm == "P":
        return copy.deepcopy(cloud_campaign.CAMPAIGN_B_ARM_P_OVERRIDES)
    return copy.deepcopy(cloud_campaign.CAMPAIGN_B_ARM_D_OVERRIDES)


def ceiling_operations(shape, seconds):
    """The E10 operation ceiling of one timed cell."""
    rate = W4K_MEASURED_CALLS_PER_SECOND.get(shape, W4K_ASSUMED_CALLS_PER_SECOND)
    return W4K_CEILING_MARGIN * rate * seconds


def sample_bounded_calls(job):
    """The measurement calls of a count-bound cell within W4K_RAW_SAMPLE_ROWS."""
    calls = min(W4K_RAW_SAMPLE_ROWS - job["keys"] - job.get("warmup_operations", 0),
                W4K_CALLS_PER_CALLER * job["concurrency"])
    if calls <= 0:
        raise ValueError("cell preload and warm-up exceed the raw-sample budget")
    return calls


def _cell(jobs, source, selection, group, label, arm, kind, seconds, **overrides):
    """One W4-K cell: arm overrides, E4 dispatch, E10 ceiling.

    The overrides state `value_size` and `concurrency`; the ceiling follows
    them, and every caller thread owns one client shard (E4).
    """
    stated = {"arm": arm, "repeat": 0, "profile": f"{group}-{label}-r0",
              "caller_dispatch": True,
              "client_shards": overrides["concurrency"],
              "remote_config_overrides": _arm_overrides(arm)}
    if seconds is not None:
        stated["measurement_seconds"] = seconds
        stated["measurement_operations"] = ceiling_operations(
            (kind, overrides["value_size"], arm, overrides["concurrency"]), seconds)
    stated.update(copy.deepcopy(overrides))
    return cloud_campaign._clone_job(jobs, selection, source, group,
                                     case_label=label, **stated)


def _w4k_jobs():
    """The 26 W4-K cells in execution order."""
    source = cloud_campaign._campaign_b_source()
    jobs = []
    read = "live_read"
    # K2: the get_many fabric path, first because it is the error-prone kind.
    # No per-call read profile: a live job with diagnostics requests a cold
    # trace, which the admitted base image (recipe before the trace boot
    # argument) cannot run. The interval read-profile counters and the
    # owner-request histogram carry the stage decomposition.
    many_shape = {"case_kind": read, "mix": cloud_campaign.mix(get_many=100),
                  "value_size": 4096, "keys": 262_144, "batch_size": 64,
                  "concurrency": 8}
    _cell(jobs, source, SELECTION, GROUP, "many64-4k-base", "P", "get_many",
          60, **many_shape)
    _cell(jobs, source, SELECTION, GROUP, "many64-4k-lanes8", "P", "get_many",
          60, read_lanes=8, **many_shape)
    _cell(jobs, source, SELECTION, GROUP, "many64-4k-ioq4", "P", "get_many",
          60, live_io_queues=4, **many_shape)
    _cell(jobs, source, SELECTION, GROUP, "many8-1k", "P", "get_many", 60,
          case_kind=read, mix=cloud_campaign.mix(get_many=100),
          value_size=1024, keys=1_048_576, batch_size=8, concurrency=8)
    _cell(jobs, source, SELECTION, GROUP, "mixed-scalar-many", "P", "mixed",
          60, case_kind=read, mix=cloud_campaign.mix(read=50, get_many=50),
          value_size=1024, keys=1_048_576, batch_size=64, concurrency=8)
    # K1: the write scaling and the publication arms.
    for arm, label in (("D", "put64-c8-d"), ("P", "put64-c8-p")):
        _cell(jobs, source, SELECTION, GROUP, label, arm, "put", 60,
              value_size=64, keys=16_777_216, concurrency=8)
    for arm, label in (("D", "put64-c36-d"), ("P", "put64-c36-p")):
        _cell(jobs, source, SELECTION, GROUP, label, arm, "put", 60,
              value_size=64, keys=16_777_216, concurrency=36)
    _cell(jobs, source, SELECTION, GROUP, "put1k-c36-p", "P", "put", 60,
          value_size=1024, keys=W4K_W1_1K_KEYS, concurrency=36)
    # K3: the cache decomposition with the E8 owner sampler. A cache-off cell
    # runs 60 s; a cache-on cell is count-bound (W4K_RAW_SAMPLE_ROWS).
    for label, concurrency, warmup, cold, cache_on in (
            ("read1k-c8-cold-on", 8, 0, True, True),
            ("read1k-c8-cold-off", 8, 0, True, False),
            ("read1k-c8-hot-on", 8, W4K_HOT_WARMUP_C8, False, True),
            ("read1k-c8-hot-off", 8, W4K_HOT_WARMUP_C8, False, False),
            ("read1k-c1-hot-on", 1, W4K_HOT_WARMUP_C1, False, True),
            ("read1k-c1-hot-off", 1, W4K_HOT_WARMUP_C1, False, False)):
        shape = {"case_kind": read, "mix": cloud_campaign.mix(read=100),
                 "value_size": 1024, "keys": W4K_K3_KEYS,
                 "concurrency": concurrency, "warmup_operations": warmup,
                 "drop_os_caches": cold, "owner_sampler": True}
        if cache_on:
            shape["cache"] = "on"
            shape["coordinator_cache_bytes"] = cloud_campaign.COORDINATOR_READ_CACHE_BYTES
            shape["measurement_operations"] = sample_bounded_calls(shape)
        _cell(jobs, source, SELECTION, GROUP, label, "P", "read",
              None if cache_on else 60, **shape)
    # K4: the value sizes at c8.
    for label, kind, value_size, keys, shape_over in (
            ("read64-c8", "read", 64, 8_388_608, {}),
            ("put64-c8", "put", 64, 8_388_608, {}),
            ("read128-c8", "read", 128, 4_194_304, {}),
            ("put128-c8", "put", 128, 4_194_304, {}),
            ("read64k-c8", "read", 65_536, 16_384, {}),
            ("put64k-c8", "put", 65_536, 16_384,
             {"owner_wal_geometry": "research"})):
        cell_shape = {"value_size": value_size, "keys": keys, "concurrency": 8}
        if kind == "read":
            cell_shape["case_kind"] = read
            cell_shape["mix"] = cloud_campaign.mix(read=100)
        cell_shape.update(shape_over)
        _cell(jobs, source, SELECTION, GROUP, label, "P", kind, 60, **cell_shape)
    # K5: the owner scaling at c16.
    for label, operation, owners in (
            ("read1k-c16-o1", "read", 1), ("put1k-c16-o1", "put", 1),
            ("read1k-c16-o5", "read", 5), ("put1k-c16-o5", "put", 5)):
        shape = {"value_size": 1024, "keys": W4K_K5_KEYS,
                 "concurrency": 16, "owner_count": owners}
        if operation == "read":
            shape["case_kind"] = read
            shape["mix"] = cloud_campaign.mix(read=100)
        _cell(jobs, source, SELECTION, GROUP, label, "P", operation, 60, **shape)
    return jobs


# The W4-K rehearsal scale: the W3 rehearsal pattern. Keys stay at 4096, the
# warmup stays at 512, a timed cell keeps a 5 s bound with a ceiling that
# cannot be reached before the bound, and every cell is one representative of
# its kind. The E2a floor points run at full scale: the fio QD sweep, the
# multi-controller point and the perftest bandwidth pairs.
W4K_REHEARSAL_KEYS = 4096
W4K_REHEARSAL_WARMUP = 512
W4K_REHEARSAL_TIMED_SECONDS = 5
W4K_REHEARSAL_COUNT_OPERATIONS = 2048


def _rehearsal_scale(job):
    scaled = copy.deepcopy(job)
    scaled["keys"] = W4K_REHEARSAL_KEYS
    scaled["warmup_operations"] = min(scaled.get("warmup_operations", 0),
                                      W4K_REHEARSAL_WARMUP)
    if scaled.get("measurement_seconds") is not None:
        rate = max(cloud_campaign.CAMPAIGN_B_TIMED_CALLS_PER_SECOND,
                   job["measurement_operations"] // job["measurement_seconds"])
        scaled["measurement_seconds"] = W4K_REHEARSAL_TIMED_SECONDS
        scaled["measurement_operations"] = rate * W4K_REHEARSAL_TIMED_SECONDS
    else:
        scaled["measurement_operations"] = W4K_REHEARSAL_COUNT_OPERATIONS
    return scaled


def _w4k_floor_cells():
    """The rehearsal floors: the fio NVMe-oF QD points and the perftest bw."""
    entries = [
        {"suffix": "floor-fio-nvme-qd1",
         "fio": {"location": "nvmeof_namespace", "block_bytes": 4096,
                 "queue_depth": 1, "runtime_seconds": 10, "direct": True,
                 "pattern": "randread", "controllers": 1}},
        {"suffix": "floor-fio-nvme-qd4",
         "fio": {"location": "nvmeof_namespace", "block_bytes": 4096,
                 "queue_depth": 4, "runtime_seconds": 10, "direct": True,
                 "pattern": "randread", "controllers": 1}},
        {"suffix": "floor-fio-nvme-qd16",
         "fio": {"location": "nvmeof_namespace", "block_bytes": 4096,
                 "queue_depth": 16, "runtime_seconds": 10, "direct": True,
                 "pattern": "randread", "controllers": 1}},
        {"suffix": "floor-fio-nvme-qd32",
         "fio": {"location": "nvmeof_namespace", "block_bytes": 4096,
                 "queue_depth": 32, "runtime_seconds": 10, "direct": True,
                 "pattern": "randread", "controllers": 1}},
        {"suffix": "floor-fio-nvme-qd32-c4",
         "fio": {"location": "nvmeof_namespace", "block_bytes": 4096,
                 "queue_depth": 32, "runtime_seconds": 10, "direct": True,
                 "pattern": "randread", "controllers": 4}},
        {"suffix": "floor-readbw-q1",
         "net": {"tool": "ib_read_bw", "mode": "polled", "interface": "rdma0",
                 "provider": None, "endpoint": None, "sizes": [4096],
                 "iterations": 20000, "warmup": 0, "peer_index": 0, "qps": 1}},
        {"suffix": "floor-readbw-q4",
         "net": {"tool": "ib_read_bw", "mode": "polled", "interface": "rdma0",
                 "provider": None, "endpoint": None, "sizes": [4096],
                 "iterations": 20000, "warmup": 0, "peer_index": 0, "qps": 4}},
        {"suffix": "floor-sendbw-q1",
         "net": {"tool": "ib_send_bw", "mode": "polled", "interface": "rdma0",
                 "provider": None, "endpoint": None, "sizes": [4096],
                 "iterations": 20000, "warmup": 0, "peer_index": 0, "qps": 1}},
        {"suffix": "floor-sendbw-q4",
         "net": {"tool": "ib_send_bw", "mode": "polled", "interface": "rdma0",
                 "provider": None, "endpoint": None, "sizes": [4096],
                 "iterations": 20000, "warmup": 0, "peer_index": 0, "qps": 4}},
    ]
    return cloud_campaign.floor_cells(entries, prefix="cb4kr-",
                                      backend="tidehunter_nvme_rdma",
                                      owner_count=5)


def _w4k_rehearsal_jobs():
    """The W4-K rehearsal: one cell per kind plus the floors, KV first."""
    main = {job["profile"]: job for job in _w4k_jobs()}
    picks = (
        ("CB4K-many64-4k-base-r0", "many64-base"),
        ("CB4K-many64-4k-lanes8-r0", "many64-lanes8"),
        ("CB4K-many64-4k-ioq4-r0", "many64-ioq4"),
        ("CB4K-mixed-scalar-many-r0", "mixed-scalar-many"),
        ("CB4K-put64-c8-d-r0", "put64-d"),
        ("CB4K-put64-c8-p-r0", "put64-p"),
        ("CB4K-put128-c8-r0", "put128"),
        ("CB4K-read1k-c8-cold-on-r0", "read-cold-on"),
        ("CB4K-read1k-c8-hot-on-r0", "read-hot-on"),
        ("CB4K-read1k-c1-hot-off-r0", "read-c1-off"),
        ("CB4K-read1k-c16-o1-r0", "read-o1"),
        ("CB4K-put1k-c36-p-r0", "put1k-c36"),
    )
    jobs = []
    for profile, label in picks:
        source_job = main.get(profile)
        if source_job is None:
            raise ValueError("W4-K rehearsal pick is missing: " + profile)
        scaled = _rehearsal_scale(source_job)
        cloud_campaign._clone_job(jobs, REHEARSAL_SELECTION, scaled,
                                  REHEARSAL_GROUP, case_label=label,
                                  profile=f"{REHEARSAL_GROUP}-{label}-r0",
                                  repeat=0)
    return jobs + _w4k_floor_cells()


def _twin_job(job):
    """The native twin of one W4-K cell, or None without a native meaning."""
    # K5 owner scaling is the c16 cohort; the source template stamps
    # owner_count on every cell, so owner_count cannot separate it.
    if job.get("concurrency") == 16:
        return None
    if job.get("arm") == "D":  # the publication arms do not exist natively
        return None
    if job.get("read_lanes", 4) != 4 or job.get("live_io_queues", 1) != 1:
        return None  # the lane and queue A/B cells have no native meaning
    twin = cloud_campaign._campaign_b_native(job)
    for name in ("cache", "coordinator_cache_bytes", "owner_sampler"):
        twin.pop(name, None)
    if job.get("cache") == "on":
        # The coordinator read cache maps to the native value cache.
        twin["value_cache_size"] = min(
            W4K_NATIVE_VALUE_CACHE_ENTRIES,
            cloud_campaign.COORDINATOR_READ_CACHE_BYTES // job["value_size"])
    if twin["mix"]["put"] != 100 or twin["value_size"] < 65_536:
        # A native call is 10-50x faster than its distributed source.
        twin["measurement_seconds"] = None
        twin["measurement_operations"] = sample_bounded_calls(twin)
    else:
        twin["measurement_operations"] = (W4K_CEILING_MARGIN
                                          * W4K_NATIVE_PUT_CALLS_PER_SECOND
                                          * twin["measurement_seconds"])
    return twin


def _is_k3(job):
    """The K3 cache cohort: the 8 GiB dataset at 1 KiB."""
    return job["keys"] == W4K_K3_KEYS and job["value_size"] == 1024


def _w4k_twin_jobs(include_k3):
    """The native twins of the W4-K cells with a native meaning, in W4-K order.

    `include_k3` picks the window: the K3 cache cohort runs in the capped
    twin window, every other twin cell in the uncapped one.
    """
    jobs = []
    for job in _w4k_jobs():
        twin = _twin_job(job)
        if twin is None:
            continue
        if _is_k3(twin) != include_k3:
            continue
        source_label = job["profile"].removeprefix(f"{GROUP}-").removesuffix("-r0")
        label = W4K_TWIN_LABELS.get(source_label, source_label.removesuffix("-p"))
        cloud_campaign._clone_job(
            jobs, TWIN_K3_SELECTION if include_k3 else TWIN_SELECTION,
            twin, TWIN_GROUP, case_label=label,
            profile=f"{TWIN_GROUP}-{label}-r0", repeat=0)
    return jobs


def matrix(selection):
    """The exact W4-K job list of one selection, in execution order."""
    if selection == SELECTION:
        jobs = _w4k_jobs()
        expected = 26
    elif selection == REHEARSAL_SELECTION:
        jobs = _w4k_rehearsal_jobs()
        expected = 21
    elif selection == TWIN_SELECTION:
        jobs = _w4k_twin_jobs(False)
        expected = 12
    elif selection == TWIN_K3_SELECTION:
        jobs = _w4k_twin_jobs(True)
        expected = 6
    else:
        raise ValueError("unknown W4-K selection: " + str(selection))
    if len(jobs) != expected:
        raise ValueError(f"W4-K matrix has {len(jobs)} cells, expected {expected}")
    ids = [job["case_id"] for job in jobs]
    if len(ids) != len(set(ids)):
        raise ValueError("duplicate W4-K case ID")
    return jobs
