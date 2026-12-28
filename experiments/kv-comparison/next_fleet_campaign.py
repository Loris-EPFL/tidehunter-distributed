"""Approved next fleet: disk-bound validation, matching sweep, and Sui restore.

The six same-revision windows launch in order W2, W2N, W1-a, W1-b, W3-a, W3-b:
W2 is the single-case Sui mainnet epoch-1287 restore window and W2N is its
one-host native twin pinned to W2's image receipt.  W1-a is the six-host
cluster window with the 4 KiB validation/sweep case and the 16 KiB Part A
case; W1-b is the six-host cluster window with the 1 KiB validation/sweep
case.  W3-a is the one-host native matching arm with the 4 KiB case and the
native 16 KiB device-ra case; W3-b is the one-host native 1 KiB case.
W1-a mints the full image receipt for the paper windows; W1-b, W3-a and W3-b
pin it.
"""
import copy
import hashlib
import json
import math

import cloud_campaign
import device_tier_campaign as device_tier
import fair_campaign
import manual_campaign
import fleet_roles
import paper_campaign
import parallel_campaign
import read_allowance
import store_matrix

W2 = "fair_sui_restore"
W1A = "fair_nextfleet_w1a"
W1B = "fair_nextfleet_w1b"
W3A = "fair_nextfleet_w3a"
W3B = "fair_nextfleet_w3b"
W2N = "fair_sui_restore_native"
# The old store-comparison cases on both engines; launched alone, so it is in no pair.
STORE = "fair_store_rerun"
# The first trial of the new store comparison; its profile is the store one.
TRIAL = "fair_store_trial"
# Owner scaling: one fleet per owner count, each launched alone.
SCALING_OWNERS = (1, 3, 5)
SCALING = tuple(f"fair_scaling_o{owners}" for owners in SCALING_OWNERS)
PAPER_SELECTIONS = (W1A, W1B, W3A, W3B)
SELECTIONS = (W2, W1A, W1B, W3A, W3B, W2N)
PROFILE = "next-fleet"
SUI_PROFILE = "sui-restore"
STORE_PROFILE = "store-rerun"
SCALING_PROFILE = "owner-scaling"
# One hour less than the 30 percent margin asks: the owner limited the three
# fleets to USD 145 together, and the modeled time still has 20 percent to spare.
SCALING_RESERVATION_HOURS = 3
LAUNCH_ORDER = ("w2", "w2n", "w1a", "w1b", "w3a", "w3b")
PINNED_IMAGE_RECEIPT = {W1B: W1A, W3A: W1A, W3B: W1A}
RESTORE_PINNED_IMAGE_RECEIPT = {W2N: W2}

DIST_BASE = {
    "label": "next-w1", "hosts": 6, "owners": 5,
    "machine": "z4m-highmem-16", "local_ssds": 1, "native": False,
    "backend": "tidehunter_nvme_rdma", "client_backend": "dist",
    "mode": "standard-with-live-nvmeof", "group": "NXW1",
    "host_setup": dict(device_tier._DIST_HOST_SETUP),
}
NATIVE_BASE = {
    "label": "next-w3", "hosts": 1, "owners": 0,
    "machine": "z4m-highmem-16", "local_ssds": 1, "native": True,
    "backend": "native", "client_backend": "thdb",
    "mode": cloud_campaign.NATIVE_TWIN_MODE, "group": "NXW3",
    "host_setup": dict(device_tier._NATIVE_HOST_SETUP),
}
DIST_FLEET = {
    "key": "w1a", "selection": W1A, "window": 3,
    "fills": ((4096, True), (16384, False)), **DIST_BASE,
}
W1B_FLEET = {
    "key": "w1b", "selection": W1B, "window": 4,
    "fills": ((1024, True),), **DIST_BASE,
}
NATIVE_FLEET = {
    "key": "w3a", "selection": W3A, "window": 5,
    "fills": ((4096, True), (16384, False)), **NATIVE_BASE,
}
W3B_FLEET = {
    "key": "w3b", "selection": W3B, "window": 6,
    "fills": ((1024, True),), **NATIVE_BASE,
}
SUI_FLEET = {
    "key": "w2", "selection": W2, "label": "sui-restore", "hosts": 6, "owners": 5,
    "machine": "z4m-highmem-16", "local_ssds": 1, "native": False,
    "backend": "tidehunter_nvme_rdma", "client_backend": None,
    "mode": "standard-with-live-nvmeof", "group": "SUIR",
    "window": 1, "host_setup": dict(device_tier._DIST_HOST_SETUP),
    "fills": (),
}
SUI_NATIVE_FLEET = {
    "key": "w2n", "selection": W2N, "label": "sui-restore-native",
    "hosts": 1, "owners": 0, "machine": "z4m-highmem-16", "local_ssds": 1,
    "native": True, "backend": "native", "client_backend": None,
    "mode": cloud_campaign.NATIVE_TWIN_MODE, "group": "SUIRN",
    "window": 2, "host_setup": dict(device_tier._NATIVE_HOST_SETUP),
    "fills": (),
}
STORE_FLEET = {
    "key": "store", "selection": STORE, "label": "store-rerun", "hosts": 6, "owners": 5,
    "machine": "z4m-highmem-16", "local_ssds": 1, "native": False,
    "backend": "tidehunter_nvme_rdma",
    "client_backend": None, "mode": "standard-with-live-nvmeof", "group": "STORE",
    "window": 7,
    # No host setup and no memory settings: the old runs had none, and the data
    # is at most 256 MiB.
    "host_setup": None,
    "fills": (),
}
TRIAL_FLEET = {
    "key": "trial", "selection": TRIAL, "label": "store-trial", "hosts": 4, "owners": 3,
    "machine": "z4m-highmem-16", "local_ssds": 1, "native": False,
    "backend": "tidehunter_nvme_rdma",
    "client_backend": None, "mode": "standard-with-live-nvmeof", "group": "TRIAL",
    "window": 12,
    # Host settings stay as the image has them; only the memory limits are set.
    "host_setup": None,
    "fills": (),
}
SCALING_FLEETS = tuple(
    {**DIST_BASE, "key": f"s{owners}", "selection": selection,
     "label": f"scaling-o{owners}", "group": f"SCALE{owners}", "hosts": owners + 1,
     "owners": owners, "window": 7 + rank, "fills": ((4096, False), (16384, False))}
    for rank, (owners, selection) in enumerate(zip(SCALING_OWNERS, SCALING), start=1))
# One owner: does it read faster with more NVMe-oF I/O queues?
QUEUE_TEST = "fair_scaling_queues"
QUEUE_TEST_FLEET = {
    **DIST_BASE, "key": "queues", "selection": QUEUE_TEST, "label": "queue-test",
    "group": "QUEUE", "hosts": 2, "owners": 1, "window": 11, "fills": ((4096, False),),
}


def _matrix_fleets():
    """The full store comparison, one window per packed fleet of the matrix.
    None of them is approved: each budget entry has a watch stop of zero."""
    fleets = []
    for number, packed in enumerate(store_matrix.fleets(), start=1):
        alone = packed["vms"] == store_matrix.FLEET_VMS["single"]
        # A second application machine is one more host after the storage hosts.
        extra = packed.get("application_hosts", 1) - 1
        machine = packed.get("machine", "z4m-highmem-16")
        fleets.append({
            "key": f"m{number:02d}", "selection": f"fair_store_matrix_{number:02d}",
            "label": f"store-matrix-{number:02d}", "group": f"MATRIX{number:02d}",
            "hosts": packed["vms"] + extra,
            "owners": 1 if alone else TRIAL_FLEET["owners"] + extra,
            "machine": machine, "storage_machine": packed.get("storage_machine", machine),
            "application_hosts": extra + 1, "local_ssds": 1, "native": False,
            "backend": "native" if alone else "tidehunter_nvme_rdma", "client_backend": None,
            "mode": "standard-with-live-nvmeof",
            "window": 12 + number, "host_setup": None, "fills": (),
            "value_size": packed["value_size"], "stores": tuple(packed["cases"]),
            "reservation_hours": packed["reservation_hours"],
        })
    return tuple(fleets)


MATRIX_FLEETS = _matrix_fleets()
MATRIX = tuple(fleet["selection"] for fleet in MATRIX_FLEETS)
# The next number after the packed fleets: cells the matrix does not have.
def _custom_fleet(rank, name, value_size, cases):
    """A fleet of cells the packed matrix does not have, shaped like its first."""
    base = MATRIX_FLEETS[0]
    fields = store_matrix.CUSTOM_FLEET_FIELDS.get(name, {})
    extra = fields.get("application_hosts", 1) - base["application_hosts"]
    found = cases()
    return {**base, "key": name, "selection": f"fair_store_matrix_{name}",
            "label": f"store-{name}", "group": name.upper(), "window": 100 + rank,
            "value_size": value_size, "custom": name, **fields,
            "hosts": fields.get("hosts", base["hosts"] + extra),
            "owners": fields.get("owners", base["owners"] + extra),
            "stores": tuple(dict.fromkeys(case[1] for case in found)),
            "sizes": tuple(dict.fromkeys(case[4].get("value_size", value_size) for case in found)),
            "reservation_hours": fields.get("reservation_hours", store_matrix.MAX_FLEET_HOURS)}


CUSTOM_FLEETS = tuple(
    _custom_fleet(rank, name, value_size, cases)
    for rank, (name, (value_size, cases)) in enumerate(store_matrix.CUSTOM_CASES.items()))
CUSTOM = tuple(fleet["selection"] for fleet in CUSTOM_FLEETS)


def _compares_stores(fleet):
    """The fleets whose cases are store-comparison cases."""
    return fleet["key"] == "trial" or "stores" in fleet


# Launched by selection, outside the launch order of the six windows.
ALONE = ("store", "queues", "trial", *(fleet["key"] for fleet in SCALING_FLEETS),
         *(fleet["key"] for fleet in MATRIX_FLEETS), *(fleet["key"] for fleet in CUSTOM_FLEETS))
FLEETS = (SUI_FLEET, DIST_FLEET, W1B_FLEET, NATIVE_FLEET, W3B_FLEET,
          SUI_NATIVE_FLEET, STORE_FLEET, QUEUE_TEST_FLEET, *SCALING_FLEETS, TRIAL_FLEET,
          *MATRIX_FLEETS, *CUSTOM_FLEETS)
FLEET_BY_KEY = {fleet["key"]: fleet for fleet in FLEETS}
FLEET_BY_SELECTION = {fleet["selection"]: fleet for fleet in FLEETS}
FILL_RATES = device_tier.DEVICE_FILL_RATES
# Measured next-fleet duration model (out-next-w1w3-cec86c89, 2026-12-17):
# W1 4 KiB ran 32 rows (4948 s row elapsed, 951 s reopen, 987 s fill, 25 s
# fill-tail reopen probe, 30 s gap between rows); W3 4 KiB ran 23 rows before
# the 200 s reopen bound skipped the remaining write cells (6459 s row
# elapsed, 4943 s reopen, 330 s fill, 70 s probe); W3 1 KiB ran 18 rows
# (7031 s row elapsed, 5830 s reopen, 465 s fill, 80 s probe).  A row costs
# its 60 s measurement window plus the per-fleet slot/telemetry overhead
# (65 s distributed: two host snapshots and the owner RPCs; 6 s native), the
# 30 s inter-row gap, and its reopen: ~30 s per distributed row, while native
# reopen starts at the fill-tail replay and grows ~31 s (4/16 KiB) or ~24 s
# (1 KiB) per preceding write row.  These price the window and never enter a measured row.
PLAN_MEASUREMENT_SECONDS = paper_campaign.PARALLEL_MEASUREMENT_SECONDS
PLAN_ROW_GAP_SECONDS = paper_campaign.PARALLEL_GAP_SECONDS
PLAN_ROW_OVERHEAD_SECONDS = {"w1": 65.0, "w3": 6.0}
PLAN_DIST_REOPEN_SECONDS = 30.0
PLAN_FILL_SECONDS = {
    ("dist", 4096, "pack"): 986.98,
    ("native", 4096, "off"): 330.229,
    ("native", 1024, "off"): 465.368,
}
PLAN_CASE_REOPEN_PROBE_SECONDS = {
    ("w1", 4096): 24.916, ("w1", 1024): 25.0, ("w1", 16384): 25.0,
    ("w3", 4096): 70.034, ("w3", 1024): 80.035, ("w3", 16384): 70.0,
}
PLAN_NATIVE_REOPEN_SECONDS = {4096: 66.684, 1024: 75.748, 16384: 70.0}
PLAN_NATIVE_WRITE_REOPEN_SECONDS = {4096: 31.0, 1024: 24.15, 16384: 31.0}
PLAN_FLEET_SECONDS = device_tier.PLAN_FLEET_OVERHEAD_SECONDS
PLAN_MARGIN = device_tier.PLAN_RESERVATION_MARGIN
MIN_RESERVATION_HOURS = device_tier.PLAN_MIN_RESERVATION_HOURS
MAX_RESERVATION_HOURS = device_tier.PLAN_MAX_RESERVATION_HOURS
W2_MODELED_SECONDS = (45 + 65) * 60
# The store window is a fixed hour: the controller starts a repeat only
# while its measured estimate fits, so the whole reservation is priced.
STORE_RESERVATION_HOURS = 1
STORE_CASE_DEADLINE_SECONDS = 1800
TRIAL_RESERVATION_HOURS = 3
# The longest store: start, a fill at TiKV's floor, five cells, removal.
TRIAL_CASE_DEADLINE_SECONDS = 3000
# Wall seconds expected of one 38-case repeat, stamped on the first job of each
# repeat. Later repeats use the longest finished one when that is longer.
STORE_REPEAT_ESTIMATE_SECONDS = 720
W2_RESERVATION_HOURS = 4
W2_DEADLINE_SECONDS = 4 * 3600
W2_SUI_TOOL_SHA256 = "df4df0d577686005bfcfafc76ed0146975df8252a44e63ce0dc89e10cb640894"
W2N_SUI_TOOL_SHA256 = "678bcad6bf7b9bb96ab7aee9a600a1beea6e3384c8c595770cb4f94a94e2020d"
W2_JOB = {
    "case_kind": "sui_restore",
    "selection": W2,
    "backend": "tidehunter_nvme_rdma",
    "owner_count": 5,
    "owners_per_database": 5,
    "owner_hosts": 5,
    "owner_topology": "separate",
    "databases": ["live/store/perpetual", "live/checkpoints",
                  "live/store/epoch_1287", "live/store/epoch_1288"],
    "epoch": 1287,
    "protocol_version": 138,
    "fork_max_protocol_version": 137,
    "node_reopen": "skipped",
    "input_uri": "gs://mysten-research-bench-artifacts/sui-mainnet-1287",
    "input_sha256sums": "SHA256SUMS",
    "input_manifest_sha256": "2934f41e4eb1daa11e31ed7b4271d17d548d56dc7451183beb1e3a69ce88a144",
    "snapshot_relpath": "snapshot",
    "ingestion_relpath": "checkpoints",
    "genesis_relpath": "genesis.blob",
    "network": "mainnet",
    "verify": "strict",
    "num_parallel_downloads": 32,
    "num_parallel_chunks": 8,
    "num_verify_threads": 16,
    "num_parallel_ingest": 14,
    "sample_interval_seconds": 60,
    "memory_reserve_gib": 8,
    # sui-tool's cgroup limit in both arms. A z4m-highmem-16 has 119.4 GiB; 108 GiB
    # leaves the host 11.4 GiB, more than the 8 GiB the watchdog keeps free.
    "sui_tool_memory_max_mib": 108 * 1024,
    "expected_objects": 772600000,
    "sui_tool_sha256": W2_SUI_TOOL_SHA256,
}
W2N_JOB = copy.deepcopy(W2_JOB)
for _field in ("owner_count", "owners_per_database", "owner_hosts", "owner_topology",
               "memory_gauge_interval_secs"):
    W2N_JOB.pop(_field, None)
W2N_JOB.update({
    "selection": W2N,
    "backend": "native",
    "group": SUI_NATIVE_FLEET["group"],
    "sui_tool_sha256": W2N_SUI_TOOL_SHA256,
})


def _read_allowance(owners):
    """The allowance covering the direct ring pool for `owners` owners."""
    return read_allowance.coordinator_read_allowance_bytes(
        owners=owners, cache_bytes=0, max_pending_reads=256, pending_read_bytes=64 * 1024**2)


def _named(kind, callers, name):
    workload = paper_campaign._parallel_workload(kind, callers)
    workload["name"] = name
    return workload


def _case_workloads(fleet, value_size, wide):
    """One cell's rows, the same for both arms in the same order.

    Reads run first, on the filled state; `-again` reads repeat two of them in
    the same cell. `wide` (4 and 1 KiB) adds the high-concurrency rows, the
    ones that exercise the lock and serialization work.
    """
    workloads = [paper_campaign._parallel_workload("read", 1)]
    workloads.extend(paper_campaign._parallel_workload("read", callers)
                     for callers in (4, 8, 16))
    workloads.extend([_named("read", 1, "read-c1-again"),
                      _named("read", 16, "read-c16-again")])
    if wide:
        workloads.extend([_named("read", 64, "sweep-read-c64"),
                          _named("read", 256, "sweep-read-c256")])
    workloads.extend(paper_campaign._parallel_workload("write", callers)
                     for callers in (1, 8, 16))
    workloads.extend(paper_campaign._parallel_workload("mix50", callers)
                     for callers in (8, 16))
    if wide:
        # Before the last batched write, so both arms reach it under the 200 s
        # reopen bound.
        workloads.append(_named("write", 64, "sweep-write-c64"))
    workloads.extend([
        paper_campaign._device_batch_workload("write", 16, 16),
        _named("read", 16, "read-c16-post"),
        paper_campaign._device_batch_workload("read", 16, 16),
        paper_campaign._device_batch_workload("read", 1, 16),
    ])
    names = [workload["name"] for workload in workloads]
    if len(names) != len(set(names)):
        raise ValueError(f"duplicate workload name in {fleet['selection']} {value_size}")
    for workload in workloads:
        for field in ("write_batch_size", "read_batch_size"):
            k = workload.get(field)
            if k is None:
                continue
            bound = device_tier.batch_k_bound(value_size)
            if type(k) is not int or k <= 0 or k > bound:
                raise ValueError(
                    f"{workload['name']} batch size {k} exceeds {bound} at {value_size}")
    return workloads


def _scaling_workloads():
    """One control read, then three repeats of the reads and of the overwrites.

    All reads run before the first write, on the freshly filled state.
    """
    reads = [("read", 64), ("batch-read", 16)]
    writes = [("write", 64), ("batch-write", 16)]
    workloads = [paper_campaign._parallel_workload("read", 1)]
    for group in (reads, writes):
        for repeat in (1, 2, 3):
            for kind, callers in group:
                if kind.startswith("batch-"):
                    workload = paper_campaign._device_batch_workload(
                        kind.removeprefix("batch-"), callers, 16)
                else:
                    workload = paper_campaign._parallel_workload(kind, callers)
                workload["name"] += f"-r{repeat}"
                workloads.append(workload)
    return workloads


def _paper_cell(fleet, value_size, workloads, label, data_bytes=None):
    kind = "native" if fleet["native"] else "dist"
    packing = "pack" if not fleet["native"] else "off"
    job = paper_campaign.parallel_job(
        fleet["selection"], kind,
        backend=fleet["backend"], value_size=value_size,
        client_backend=fleet["client_backend"], group=fleet["group"],
        label=label, workloads=workloads, frame_packing=packing,
        fill_rate=FILL_RATES[(kind, value_size, packing)], data_bytes=data_bytes,
        coordinator_cache_bytes=(device_tier.COORDINATOR_READ_CACHE_BYTES
                                 if not fleet["native"] else None),
        fair_question="next-fleet", device_read_evidence=True,
        batch_limits=(dict(device_tier.DEVICE_BATCH_LIMITS)
                      if not fleet["native"] else None))
    if not fleet["native"]:
        job["coordinator_read_memory_allowance_bytes"] = _read_allowance(fleet["owners"])
        # The engine default; the controller's own default is off.
        job["owner_wal_prewrite"] = True
    if fleet["selection"] in (*SCALING, QUEUE_TEST):
        job["owner_count"] = fleet["owners"]
    return job


def _device_jobs(fleet):
    jobs = []
    for value_size, wide in fleet["fills"]:
        workloads = (_scaling_workloads() if fleet["selection"] in SCALING
                     else _case_workloads(fleet, value_size, wide))
        if fleet["selection"] == SCALING[-1]:
            # 64 callers cannot drive five owners: a lone caller's latency bounds
            # them below the fleet's rate. These rows follow all the others.
            workloads += [_named("read", 256, f"read-c256-r{repeat}")
                          for repeat in (1, 2, 3)]
        jobs.append(_paper_cell(fleet, value_size, workloads,
                                f"paper-{fleet['label']}-{value_size}"))
    return jobs


# Packed page writes in flight (engine default 2) against one, on the five-owner
# fleet after its planned cells. Each cell has its own small fill; the order
# cancels a drift of the fleet. They are extra: the window ends without them when
# its time does not reach them.
INFLIGHT_ORDER = (2, 1, 1, 2)
INFLIGHT_DATA_BYTES = 48 * 10**9


def _inflight_jobs(fleet):
    jobs = []
    for index, target in enumerate(INFLIGHT_ORDER):
        workloads = [paper_campaign._parallel_workload("write", callers)
                     for callers in (1, 16, 64)]
        workloads.append(paper_campaign._device_batch_workload("write", 16, 16))
        job = _paper_cell(fleet, 4096, workloads,
                          f"paper-inflight{target}-{index}", INFLIGHT_DATA_BYTES)
        job["remote_config_overrides"] = {**job["remote_config_overrides"],
                                          "target_inflight": target}
        job["extra"] = True
        jobs.append(job)
    return jobs


# Live I/O queues per owner, one cell each, the base count again third to
# show a drift of the fleet. The device may refuse the last count (it has fewer
# completion vectors); that is a result and the window ends with the others. Each cell fills anew: more than the owner's page
# cache, little enough to fill in minutes.
QUEUE_TEST_QUEUES = (4, 8, 4, 16)
QUEUE_TEST_DATA_BYTES = 48 * 10**9
QUEUE_TEST_GAP_SECONDS = 5


def _queue_jobs(fleet):
    jobs = []
    for index, queues in enumerate(QUEUE_TEST_QUEUES):
        workloads = [paper_campaign._parallel_workload("read", 64),
                     paper_campaign._device_batch_workload("read", 16, 16)]
        if index == 2:
            # Rows for a short kernel trace each; they are not measurements.
            batch = paper_campaign._device_batch_workload("read", 16, 16)
            batch["name"] += "-diagnostic"
            workloads += [_named("read", 64, "read-c64-diagnostic"), batch]
        job = _paper_cell(fleet, 4096, workloads, f"paper-queues{queues}-{index}",
                          QUEUE_TEST_DATA_BYTES)
        job["paper"]["gap_seconds"] = QUEUE_TEST_GAP_SECONDS
        # The archive read controller takes this count too.
        job["live_io_queues"] = queues
        jobs.append(job)
    jobs[0]["check_case"] = True
    return jobs


def _sui_jobs(fleet):
    native = fleet["key"] == "w2n"
    job = copy.deepcopy(W2N_JOB if native else W2_JOB)
    prefix = "SUIRN" if native else "SUIR"
    job["group"] = fleet["group"]
    job["repeat"] = 0
    job["profile"] = f"{prefix}-sui-restore{'-native' if native else ''}-r0"
    job["fair_question"] = "sui-restore"
    job["fair_label"] = "paper-sui-restore-1287" + ("-native" if native else "")
    job["fair_role"] = "source"
    job["fair_family"] = "sui"
    job["input_manifest_sha256"] = W2_JOB["input_manifest_sha256"]
    identity = hashlib.sha256(json.dumps(
        job, sort_keys=True, separators=(",", ":")).encode()).hexdigest()[:20]
    job["case_id"] = f"{prefix}-restore-r0-{identity}"
    return [job]


# The 512 B and 4 KiB cells of the store comparison first ran with other engine
# settings (contract cells). This window repeats them with exactly the settings
# of the 1 KiB cells, which run again beside them as the control.
STORE_SIZES = (1024, 512, 4096)
STORE_ROWS = (("read-concurrent", 1), ("write-concurrent", 16), ("read-concurrent", 16))


def _store_jobs(fleet):
    import store_comparison_rerun
    template = {job["profile"]: job for job in store_comparison_rerun.make_new_jobs(1)
                if job["backend"] == fleet["backend"] and job["value_size"] == 1024}
    jobs = []
    for repeat in range(2):
        for index, (size, (profile, shards)) in enumerate(
                (size, row) for size in STORE_SIZES for row in STORE_ROWS):
            job = copy.deepcopy(template[profile])
            job.update(value_size=size, client_shards=shards, repeat=repeat,
                       selection=fleet["selection"], owner_count=fleet["owners"],
                       value_cache_size=0,
                       case_id=f"R8-{repeat}-{index:02d}-{size}-{profile}-c{shards}")
            job.pop("repeat_estimate_seconds", None)
            if index == 0:
                job["repeat_estimate_seconds"] = STORE_REPEAT_ESTIMATE_SECONDS
            jobs.append(job)
    # The first two cells prove the fleet: a failure there ends the run.
    for job in jobs[:2]:
        job["check_case"] = True
    return jobs


_CACHE = {}


def fleet_cells(selection):
    fleet = FLEET_BY_SELECTION.get(selection)
    if fleet is None:
        raise ValueError("not a next-fleet selection: " + str(selection))
    if selection not in _CACHE:
        if fleet["key"] == "trial":
            import store_trial_case
            jobs = store_trial_case.trial_jobs(selection)
        elif "stores" in fleet:
            jobs = (store_matrix.custom_jobs(selection, fleet["custom"]) if "custom" in fleet
                    else store_matrix.jobs(selection, fleet["value_size"], fleet["stores"]))
            # Minutes into the window: the images the fleet needs are present.
            jobs[0].update(check_case=True, image_stores=list(fleet["stores"]))
        elif fleet["key"] == "queues":
            jobs = _queue_jobs(fleet)
        elif fleet["key"] == "store":
            jobs = _store_jobs(fleet)
        elif fleet["key"] in ("w2", "w2n"):
            jobs = _sui_jobs(fleet)
        else:
            jobs = _device_jobs(fleet)
        if selection == SCALING[-1]:
            jobs.extend(_inflight_jobs(fleet))
        if selection in (W1A, W1B):
            jobs.insert(0, _probe_job(jobs[0]))
        if selection in SCALING:
            # A window whose first case cannot run measures nothing: end it.
            jobs[0]["check_case"] = True
        ids = [job["case_id"] for job in jobs]
        if len(ids) != len(set(ids)):
            raise ValueError("duplicate next-fleet case ID")
        _CACHE[selection] = jobs
    return [copy.deepcopy(job) for job in _CACHE[selection]]


def restrict(job, names):
    """The reviewed cell with only `names`, in its order, under its own case ID."""
    wanted = set(names)
    workloads = [row for row in job["paper"]["workloads"] if row["name"] in wanted]
    if len(workloads) != len(wanted):
        missing = sorted(wanted - {row["name"] for row in workloads})
        raise ValueError(f"{job['case_id']} has no workloads {missing}")
    reduced = copy.deepcopy(job)
    reduced["paper"]["workloads"] = workloads
    del reduced["case_id"]
    identity = hashlib.sha256(json.dumps(
        reduced, sort_keys=True, separators=(",", ":")).encode()).hexdigest()[:20]
    reduced["case_id"] = f"{job['case_id'].rsplit('-', 1)[0]}-{identity}"
    return reduced


# Each distributed paper window first writes, reopens and reads a tiny dataset
# on its own fleet: RDMA owners that cannot attach stop the window in minutes,
# before the long fill. It is not a measurement.
PROBE_ENTRIES = 1_200_000
PROBE_ROWS = ("read-c1", "write-c1")
PLAN_PROBE_SECONDS = 300


def _probe_job(cell):
    job = restrict(cell, PROBE_ROWS)
    job["paper"].update(entries=PROBE_ENTRIES,
                        writes_per_thread=PROBE_ENTRIES // job["paper"]["write_threads"],
                        measurement_seconds=5, gap_seconds=0)
    job.update(keys=PROBE_ENTRIES, probe=True, fair_label="paper-probe",
               profile=f"{job['group']}-paper-probe-r0")
    del job["case_id"]
    identity = hashlib.sha256(json.dumps(
        job, sort_keys=True, separators=(",", ":")).encode()).hexdigest()[:20]
    job["case_id"] = f"{job['profile']}-{identity}"
    return job


def cells_for(selection, drops=()):
    """The cells of one window without the dropped `value_size:workload` rows.

    A repeat round drops every row it does not run again; a cell left without
    rows is not run. A restore window has one row and no drops.
    """
    cells = fleet_cells(selection)
    if not drops:
        return cells
    known = {f"{cell['value_size']}:{row['name']}"
             for cell in cells for row in cell.get("paper", {}).get("workloads", ())}
    if list(drops) != sorted(set(drops)) or not set(drops) <= known:
        raise ValueError(f"{selection}: drops are not sorted reviewed rows: {list(drops)}")
    reduced = []
    for cell in cells:
        if cell.get("probe"):
            reduced.append(cell)
            continue
        names = [row["name"] for row in cell["paper"]["workloads"]
                 if f"{cell['value_size']}:{row['name']}" not in drops]
        if len(names) == len(cell["paper"]["workloads"]):
            reduced.append(cell)
        elif names:
            reduced.append(restrict(cell, names))
    if all(cell.get("probe") for cell in reduced):
        raise ValueError(f"{selection}: the drops leave no cell")
    return reduced


def matrix(profile_name=None):
    jobs = []
    for fleet in FLEETS:
        fleet_profile = selection_profile(fleet["selection"])
        if profile_name is None or fleet_profile == profile_name:
            jobs.extend(fleet_cells(fleet["selection"]))
    return jobs


def _model_fleet_key(fleet):
    if fleet["selection"] in (*SCALING, QUEUE_TEST):
        return "w1"
    return fleet["key"][:2] if fleet["key"].startswith(("w1", "w3")) else fleet["key"]


def selection_profile(selection):
    if selection in (W2, W2N):
        return SUI_PROFILE
    if selection in (STORE, TRIAL, *MATRIX, *CUSTOM):
        return STORE_PROFILE
    if selection in (*SCALING, QUEUE_TEST):
        return SCALING_PROFILE
    if selection in PAPER_SELECTIONS:
        return PROFILE
    raise ValueError("not a next-fleet selection: " + str(selection))


def modeled_case_seconds(selection, value_size, workloads=None):
    """Modeled wall seconds of one next-fleet paper case.

    `workloads` defaults to the case's full ordered workload list; a reduced
    run may pass the ordered subset it will execute.  The model covers the
    fill, the fill-tail reopen probe, every executed row's measurement window,
    inter-row gap, slot/telemetry overhead and reopen, and the native reopen
    bound that skips the remaining write cells of a group.
    """
    fleet = FLEET_BY_SELECTION.get(selection)
    if fleet is None or fleet["key"] in ("w2", "w2n"):
        raise ValueError(f"not a next-fleet paper selection: {selection!r}")
    fills = dict(fleet["fills"])
    if value_size not in fills:
        raise ValueError(f"{selection} has no {value_size} B fill")
    if workloads is None:
        workloads = (_scaling_workloads() if selection in SCALING
                     else _case_workloads(fleet, value_size, fills[value_size]))
    else:
        workloads = list(workloads)
    kind = "native" if fleet["native"] else "dist"
    packing = "off" if fleet["native"] else "pack"
    model_key = _model_fleet_key(fleet)
    fill = PLAN_FILL_SECONDS.get((kind, value_size, packing))
    if fill is None:
        fill = (paper_campaign.parallel_entries(value_size)
                / FILL_RATES[(kind, value_size, packing)])
    total = fill + PLAN_CASE_REOPEN_PROBE_SECONDS[(model_key, value_size)]
    if fleet["native"]:
        reopen = PLAN_NATIVE_REOPEN_SECONDS[value_size]
        stopped = False
        for workload in workloads:
            if stopped and workload.get("kind") != "read":
                continue
            total += (PLAN_MEASUREMENT_SECONDS
                      + PLAN_ROW_OVERHEAD_SECONDS[model_key]
                      + PLAN_ROW_GAP_SECONDS + reopen)
            if (not stopped and reopen
                    > paper_campaign.PARALLEL_REOPEN_BOUND_SECONDS):
                stopped = True
            if workload.get("kind") != "read":
                reopen += PLAN_NATIVE_WRITE_REOPEN_SECONDS[value_size]
    else:
        row = (PLAN_MEASUREMENT_SECONDS
               + PLAN_ROW_OVERHEAD_SECONDS[model_key]
               + PLAN_ROW_GAP_SECONDS + PLAN_DIST_REOPEN_SECONDS)
        total += len(workloads) * row
    return total


def _modeled_seconds(fleet, cells):
    if fleet["key"] in ("w2", "w2n"):
        return W2_MODELED_SECONDS
    if fleet["key"] in ("store", "queues"):
        # A fixed hour, priced whole.
        return 3600
    if fleet["key"] == "trial":
        return TRIAL_RESERVATION_HOURS * 3600
    if "stores" in fleet:
        # TideHunter over TCP at sizes other than 4 KiB takes as long as over
        # RDMA: without it such a fleet's model is zero hours.
        # A store whose job runs a few cells only states its hours (`job_hours`):
        # the model below charges every store its whole matrix at every size.
        stated = fleet.get("job_hours", {})
        return int(3600 * (sum(stated.values()) + sum(
            store_matrix.case_hours(store, size)
            for size in fleet.get("sizes", (fleet["value_size"],))
            for store in ("tidehunter" if found == "tidehunter-tcp" and size != 4096 else found
                          for found in fleet["stores"] if found not in stated)
            if store in store_matrix.stores_of(size))))
    return sum(PLAN_PROBE_SECONDS if cell.get("probe") else
               modeled_case_seconds(fleet["selection"], cell["value_size"],
                                    cell["paper"]["workloads"])
               for cell in cells if not cell.get("extra"))


def _reservation_hours(fleet, cells):
    if fleet["key"] in ("w2", "w2n"):
        return W2_RESERVATION_HOURS
    if fleet["key"] == "store":
        return STORE_RESERVATION_HOURS
    if fleet["key"] == "trial":
        return TRIAL_RESERVATION_HOURS
    if "stores" in fleet:
        return fleet["reservation_hours"]
    if fleet["key"] == "queues":
        return 1
    if fleet["selection"] in SCALING:
        return SCALING_RESERVATION_HOURS
    modeled_hours = (_modeled_seconds(fleet, cells) + PLAN_FLEET_SECONDS) / 3600
    hours = max(MIN_RESERVATION_HOURS, math.ceil(modeled_hours * PLAN_MARGIN))
    if hours + 1e-9 < modeled_hours * PLAN_MARGIN:
        raise ValueError("next-fleet reservation lost its 30% margin")
    # Keep the spec constructible even when the corrected model exceeds the
    # route's 6 h maximum; dry_run reports fits_window=false and admission
    # refuses the window.
    return hours


def _case_deadline_seconds(selection, cells):
    fleet = FLEET_BY_SELECTION[selection]
    if fleet["key"] in ("w2", "w2n"):
        return W2_DEADLINE_SECONDS
    if fleet["key"] in ("store", "queues"):
        return STORE_CASE_DEADLINE_SECONDS
    if fleet["key"] == "trial":
        return TRIAL_CASE_DEADLINE_SECONDS
    if "stores" in fleet:
        return max(cell["case_limit_seconds"] for cell in cells)
    modeled = max(modeled_case_seconds(selection, cell["value_size"],
                                       cell["paper"]["workloads"])
                  for cell in cells if not cell.get("probe"))
    return max(7200, math.ceil(modeled * 1.05))


def _store_backends(fleet, cells):
    """The backends of a store-comparison fleet. A fleet with owner hosts is
    admitted only with a live NVMe proof between two hosts, and the guests make
    one for the TideHunter transports their spec lists: a fleet that runs only
    other stores lists one for that proof."""
    backends = {cell["backend"] for cell in cells}
    if fleet["owners"] and not any(name.startswith("tidehunter_nvme_") for name in backends):
        backends.add("tidehunter_nvme_rdma")
    return sorted(backends)


def cloud_spec(selection, drops=()):
    fleet = FLEET_BY_SELECTION.get(selection)
    if fleet is None:
        raise ValueError("not a next-fleet selection: " + str(selection))
    cells = cells_for(selection, drops)
    hours = _reservation_hours(fleet, cells)
    spec = {
        "schema_version": 1, "suite": "kv", "mode": fleet["mode"],
        "selection": selection, "matrix_sha256": fair_campaign._canonical(cells),
        "drops": list(drops), "job_count": len(cells), "max_cases": len(cells),
        "seed": 1775, "repeats": 1,
        "backends": ([fleet["backend"], "kvrocks", "tikv"] if fleet["key"] == "trial"
                     else _store_backends(fleet, cells) if "stores" in fleet
                     else [fleet["backend"]]),
        "keys": 4096, "direct_control_arm": True,
        "machine_type": fleet["machine"],
        "case_deadline_seconds": _case_deadline_seconds(selection, cells),
        "hard_deadline_seconds": int(hours * 3600),
        "export_reserve_seconds": fair_campaign.EXPORT_RESERVE_SECONDS,
        # The store and scaling windows have fixed money limits: never extended.
        "max_extension_seconds": (0 if fleet["key"] in ALONE
                                  else fair_campaign.MAX_EXTENSION_SECONDS),
        "reservation_hours": hours, "owner_hosts": fleet["owners"],
        # A failed case is retried once and then listed; the window stops only on an
        # infrastructure error, a failed check case or wrong data.
        "continue_on_case_failure": True, "max_failed_cases": len(cells),
    }
    # The old store runs took no per-case host snapshots.
    if fleet["key"] != "store" and not _compares_stores(fleet):
        spec["case_telemetry"] = True
    if fleet.get("storage_machine", fleet["machine"]) != fleet["machine"]:
        spec["storage_machine_type"] = fleet["storage_machine"]
    if fleet.get("application_hosts", 1) != 1:
        spec["application_hosts"] = fleet["application_hosts"]
    if _compares_stores(fleet) and fleet["owners"] and fleet["backend"] != "native":
        import store_trial
        memory = store_trial.memory_plan("tidehunter", fleet.get("value_size", 4096))
        spec["fleet_memory_mib"] = fleet.get("owner_memory_mib", memory["server_memory_mib"])
        spec["client_memory_mib"] = memory["coordinator_memory_mib"]
        if "owner_cpus" in fleet:
            spec["fleet_server_cpus"] = fleet["owner_cpus"]
    if fleet["host_setup"] is not None:
        spec["host_setup"] = {"apply": True,
                              "dirty_bytes": 2 * fair_campaign.GIB,
                              "dirty_background_bytes": 512 * 1024**2,
                              **fleet["host_setup"]}
        spec["fleet_memory_mib"] = (device_tier.NATIVE_FLEET_MEMORY_MIB if fleet["native"]
                                    else device_tier.DIST_FLEET_MEMORY_MIB)
        spec["client_memory_mib"] = device_tier.CLIENT_FLEET_MEMORY_MIB
    if fleet["native"]:
        spec["topology"] = cloud_campaign.NATIVE_TWIN_TOPOLOGY
        spec["native_twin"] = {"native_wal_geometry": cloud_campaign.NATIVE_TWIN_WAL_GEOMETRY}
    if selection in PINNED_IMAGE_RECEIPT:
        spec["image_receipt_from"] = PINNED_IMAGE_RECEIPT[selection]
    if selection in RESTORE_PINNED_IMAGE_RECEIPT:
        spec["image_receipt_from"] = RESTORE_PINNED_IMAGE_RECEIPT[selection]
    return spec


def admit_spec(spec):
    fleet = FLEET_BY_SELECTION.get(spec.get("selection") if isinstance(spec, dict) else None)
    if fleet is None:
        raise ValueError("next-fleet window specification required")
    drops = spec.get("drops") or []
    base = cloud_spec(fleet["selection"], drops)
    if json.dumps(spec, sort_keys=True, separators=(",", ":")) != json.dumps(
            base, sort_keys=True, separators=(",", ":")):
        raise ValueError("an exact reviewed next-fleet fleet specification is required")
    return cells_for(fleet["selection"], drops)


def _window(fleet, drops=()):
    cells = cells_for(fleet["selection"], drops)
    modeled = _modeled_seconds(fleet, cells)
    hours = _reservation_hours(fleet, cells)
    spec = cloud_spec(fleet["selection"], drops)
    overhead = (0 if fleet["key"] in ("w2", "w2n", "store", "queues") or _compares_stores(fleet)
                else PLAN_FLEET_SECONDS)
    window = {
        "fleet": fleet["selection"], "window": fleet["window"],
        "machine": fleet["machine"], "hosts": fleet["hosts"],
        "owners": fleet["owners"], "native": fleet["native"],
        "local_ssds": fleet["local_ssds"],
        "local_ssd_gib": (fleet_roles.shape(fleet_roles.machine_types(spec))["local_ssd_gib"]
                          if "storage_machine_type" in spec
                          else fleet["hosts"] * fleet["local_ssds"] * 14_000),
        "reservation_hours": hours,
        "cases": [cell["case_id"] for cell in cells],
        "skip_case_ids": [], "case_count": len(cells),
        "workloads": sum(len(cell.get("paper", {}).get("workloads", ())) for cell in cells)
                      if fleet["key"] not in ("w2", "w2n") else 1,
        "host_setup": spec.get("host_setup"), "modeled_seconds": modeled,
        "modeled_hours": modeled / 3600,
        "modeled_hours_with_overhead": (modeled + overhead) / 3600,
        "reservation_margin": hours / ((modeled + overhead) / 3600),
        "host_hours": fleet["hosts"] * hours, "spec": spec,
    }
    if modeled + overhead > hours * 3600:
        raise ValueError(
            f"{fleet['key']} next-fleet window does not fit its {hours} h reservation")
    return window


def _quote(window):
    if window["reservation_hours"] <= MAX_RESERVATION_HOURS:
        return parallel_campaign.quote(window)
    _, compute, ceiling = manual_campaign.reservation_quote(
        window["spec"], window["machine"],
        seconds=window["reservation_hours"] * 3600)
    return {"duration_seconds": window["reservation_hours"] * 3600,
            "compute_cents": compute, "ceiling_cents": ceiling}


def _estimated_cents(window, campaign):
    seconds = window["modeled_seconds"] + (
        0 if window["spec"].get("selection") in (W2, W2N, STORE, QUEUE_TEST, TRIAL, *MATRIX, *CUSTOM)
        else PLAN_FLEET_SECONDS)
    if "storage_machine_type" in window["spec"]:
        return sum(parallel_campaign._price_cents(seconds, 1, machine, campaign)
                   for machine in fleet_roles.machine_types(window["spec"]))
    return parallel_campaign._price_cents(
        seconds, window["hosts"], window["machine"], campaign)


def _admit_window(window, *, spent_cents=0, value=None):
    if window["reservation_hours"] > MAX_RESERVATION_HOURS:
        raise ValueError(
            f"next-fleet window requires {window['reservation_hours']} h; "
            f"the route admits at most {MAX_RESERVATION_HOURS} h")
    campaign = fair_campaign.fair_budget_document(
        value, selection=window["spec"].get("selection"))["campaign"]
    ceiling = _quote(window)["ceiling_cents"]
    estimate = _estimated_cents(window, campaign)
    cap = int(round(campaign["cap_usd"] * 100))
    stop = int(round(campaign["watch_stop_usd"] * 100))
    if spent_cents + estimate > stop:
        raise ValueError(
            f"next-fleet cap: ${spent_cents / 100:.2f} estimated + "
            f"${estimate / 100:.2f} window estimate exceeds the USD "
            f"{stop / 100:.2f} stop")
    if spent_cents + ceiling > stop:
        raise ValueError(
            f"next-fleet cap: ${spent_cents / 100:.2f} estimated + "
            f"${ceiling / 100:.2f} window ceiling exceeds the USD "
            f"{stop / 100:.2f} stop (cap ${cap / 100:.2f})")
    extension = fair_campaign.max_extension_seconds(window["spec"])
    _, _, extended_ceiling = manual_campaign.reservation_quote(
        window["spec"], window["machine"],
        seconds=window["reservation_hours"] * 3600 + extension)
    return {"spent_cents": spent_cents, "estimated_cents": estimate,
            "ceiling_cents": ceiling,
            "extended_ceiling_cents": extended_ceiling,
            "extended_host_hours": window["hosts"] * (
                window["reservation_hours"] + extension / 3600),
            "total_cents": spent_cents + estimate,
            "cap_cents": cap, "stop_cents": stop,
            "remaining_cents": stop - spent_cents - estimate}


def dry_run(spec):
    fleet = FLEET_BY_SELECTION.get(spec.get("selection") if isinstance(spec, dict) else None)
    if fleet is None:
        raise ValueError("a next-fleet window specification is required")
    cells = cells_for(fleet["selection"], spec.get("drops") or ())
    window = _window(fleet, spec.get("drops") or ())
    quote_row = _quote(window)
    minutes = window["modeled_hours_with_overhead"] * 60
    fits_window = (
        window["reservation_hours"] <= MAX_RESERVATION_HOURS
        and minutes <= window["reservation_hours"] * 60)
    try:
        campaign_decision = _admit_window(window, value=None)
    except ValueError as exc:
        campaign = fair_campaign.fair_budget_document(
            None, selection=fleet["selection"])["campaign"]
        estimate = _estimated_cents(window, campaign)
        cap = int(round(campaign["cap_usd"] * 100))
        stop = int(round(campaign["watch_stop_usd"] * 100))
        campaign_decision = {
            "error": str(exc), "ceiling_cents": quote_row["ceiling_cents"],
            "spent_cents": 0, "estimated_cents": estimate,
            "total_cents": estimate, "cap_cents": cap, "stop_cents": stop,
            "remaining_cents": stop - estimate}
    return {
        "cells": window["workloads"], "harness_cases": len(cells),
        "ids": [cell["case_id"] for cell in cells],
        "selection": fleet["selection"],
        "executed_keys": {cell["case_id"]: cell.get("keys") for cell in cells},
        "reservation_hours": window["reservation_hours"],
        "reservation_seconds": window["reservation_hours"] * 3600,
        "compute_cents": quote_row["compute_cents"],
        "ceiling_cents": quote_row["ceiling_cents"],
        "modeled_minutes": round(minutes, 1),
        "spare_minutes": round(window["reservation_hours"] * 60 - minutes, 1),
        "fits_window": fits_window,
        "campaign": campaign_decision,
    }


def plan(*, value=None, spent_cents=0, rows=None):
    """Price and admit the windows in launch order.

    `rows` limits the plan to `{selection: drops}`, the windows of a repeat.
    """
    campaign = fair_campaign.fair_budget_document(
        value, selection=FLEET_BY_KEY[LAUNCH_ORDER[0]]["selection"])["campaign"]
    planned, spent = [], spent_cents
    order = (list(LAUNCH_ORDER) if rows is None else
             [key for key in (*LAUNCH_ORDER, *ALONE)
              if FLEET_BY_KEY[key]["selection"] in rows])
    for rank, key in enumerate(order, start=1):
        fleet = FLEET_BY_KEY[key]
        window = _window(fleet, () if rows is None else rows[fleet["selection"]])
        try:
            decision = _admit_window(window, spent_cents=spent, value=value)
        except ValueError as exc:
            selection_campaign = fair_campaign.fair_budget_document(
                value, selection=fleet["selection"])["campaign"]
            estimate = _estimated_cents(window, selection_campaign)
            cap = int(round(selection_campaign["cap_usd"] * 100))
            stop = int(round(selection_campaign["watch_stop_usd"] * 100))
            decision = {
                "error": str(exc),
                "ceiling_cents": _quote(window)["ceiling_cents"],
                "spent_cents": spent, "estimated_cents": estimate,
                "total_cents": spent + estimate, "cap_cents": cap,
                "stop_cents": stop,
                "remaining_cents": stop - spent - estimate}
        window["launch_rank"] = rank
        window["launchable"] = "error" not in decision
        window["budget"] = decision
        if window["launchable"]:
            spent += decision["estimated_cents"]
        planned.append(window)
    launchable = [row for row in planned if row["launchable"]]
    total_ceiling = sum(row["budget"]["ceiling_cents"] for row in planned)
    estimated = sum(row["budget"]["estimated_cents"] for row in planned)
    first_refused = next((row for row in planned if not row["launchable"]), None)
    return {
        "profile": PROFILE,
        "launch_order": [FLEET_BY_KEY[key]["selection"] for key in order],
        "applied_drops": [], "drop_notes": {}, "rehearsal_cases": 0,
        "budget": {"cap_usd": campaign["cap_usd"],
                   "stop_usd": campaign["watch_stop_usd"],
                   "spent_before_usd": spent_cents / 100,
                   "spent_usd_document": campaign["spent_usd"],
                   "fits": all(row["launchable"] for row in planned)},
        "first_refused_window": first_refused,
        "image_receipt": {"minted_by": W1A,
                          "pinned_by": list(PINNED_IMAGE_RECEIPT)},
        "restore_image_receipt": {
            "minted_by": W2,
            "pinned_by": list(RESTORE_PINNED_IMAGE_RECEIPT)},
        "fill_rate_basis": "Measured next-fleet 4/1 KiB fill, row, gap, reopen and probe timings from out-next-w1w3-cec86c89 (unmeasured sizes keep the device-tier fill rates), 30% reservation margin and 45 min fleet overhead (W2 and W2N use their 110 min parallel restore model: 45 min ingest and 65 min verify).",
        "windows": planned,
        "cells": sum(row["workloads"] for row in planned),
        "harness_cases": sum(row["case_count"] for row in planned),
        "launchable_windows": len(launchable),
        "launchable_cells": sum(row["workloads"] for row in launchable),
        "fill_rates": [
            {"fleet": kind, "value_size": value_size, "packing": packing,
             "entries_per_second": rate}
            for (kind, value_size, packing), rate in sorted(FILL_RATES.items())
            if (kind, value_size, packing) in {
                ("dist", 4096, "pack"), ("dist", 1024, "pack"),
                ("dist", 16384, "pack"), ("native", 4096, "off"),
                ("native", 1024, "off")}],
        "total_host_hours": sum(row["host_hours"] for row in launchable),
        "total_ceiling_cents": total_ceiling,
        "total_ceiling_usd": total_ceiling / 100,
        "total_extended_ceiling_cents": sum(
            row["budget"].get("extended_ceiling_cents", 0) for row in launchable),
        "total_extended_ceiling_usd": sum(
            row["budget"].get("extended_ceiling_cents", 0) for row in launchable) / 100,
        "admitted_ceiling_cents": sum(row["budget"]["ceiling_cents"] for row in launchable),
        "admitted_ceiling_usd": sum(row["budget"]["ceiling_cents"] for row in launchable) / 100,
        "estimated_cents": estimated,
        "estimated_usd": estimated / 100,
    }


def format_plan(document):
    lines = [f"next fleet plan: {document.get('harness_cases', 0)} harness cases, "
             f"{document.get('total_ceiling_usd', 0):.2f} USD ceiling"]
    for row in document.get("windows", ()):
        if not row["launchable"]:
            lines.append(
                f"NOT LAUNCHABLE {row['fleet']}: "
                f"{row['budget'].get('error')}; {row['case_count']} cases, "
                f"{row['workloads']} rows, {row['host_hours']} host-hours, "
                f"ceiling {row['budget'].get('ceiling_cents', 0) / 100:.2f} USD, "
                f"estimated {row['budget'].get('estimated_cents', 0) / 100:.2f} USD")
            for case in row.get("cases", ()):
                lines.append("  " + case)
            continue
        lines.append(
            f"{row['fleet']}: {row['reservation_hours']} h reservation, "
            f"{row['host_hours']} host-hours, {row['case_count']} cases, "
            f"{row['workloads']} rows, ceiling {row['budget'].get('ceiling_cents', 0) / 100:.2f} USD, "
            f"estimated {row['budget'].get('estimated_cents', 0) / 100:.2f} USD")
    return "\n".join(lines)
