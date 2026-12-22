"""Device-tier fair windows: page-cache caps sized to force SSD reads.

The profile `device-tier` runs the same paper client and the same 360 GB
parallel dataset as the parallel-pack-wide set, but with equal aggregate
memory on the two arms and the coordinator read cache off:

  window 1  coordinator + five owners, six z4m-highmem-16 hosts, distributed,
            four fills: 4 KiB pack ON, 16 KiB pack ON, 1 KiB pack ON and
            1 KiB pack OFF; each owner's page cache capped at 16 GiB
            (5 x 16 = 80 GiB), coordinator read cache 0
  window 2  one z4m-highmem-16 host, native, three fills (4 KiB, 16 KiB,
            1 KiB); page cache capped at 80 GiB
  window 3  initiator + one owner, two hosts, 4 KiB randread kernel floors at
            QD 1/4/16: the owner's local SSD with O_DIRECT and the same SSD
            exported over the live NVMe-oF route with a direct kernel target
            (`buffered_io=0`, no page-cache preheat)

 Both workload windows fill over the 360 GB dataset at the page-cache tier
 (the existing acknowledgement contract) and measure the same six base shapes
 in the same order: read c16/c8/c4/c1, then mix50 c8/c16, with uniform keys
 (zipf 0.0). Every fill also runs the eight batched rows on both arms: write
 batches k=4/16/64 at c16 and k=16 at c1, then read (get_many; native
 sequential gets in one call) batches k=4/16/64 at c16 and k=16 at c1. The
 first distributed fill (4 KiB packed) adds two window controls: write c16
 k=1 and write c16 k=16 with leased_write_window=1. Every batch size is
 bounded by the prepared owner frame/batch limits that the client reports
 (1/4/16 KiB: 256/256/191). The mix rows write while the read rows measure
 the device reads; every row still reports its device write bytes from the
 owner diskstats (or native data device counter), and every read row reports
 device read operations per successful call with the controller's cold-read
 ratio qualification.

Reservation hours come from the plan model with at least 30% margin over the
modeled window including fleet overhead. The device read qualification and
the floor evidence are reported for every emitted row; an unqualified row is
never dropped.
"""
import hashlib
import json
import math

import cloud_campaign
import fair_campaign
import paper_campaign
import parallel_campaign

DIST = "fair_device_dist"
NATIVE = "fair_device_native"
FLOOR = "fair_device_floor"
SELECTIONS = (DIST, NATIVE, FLOOR)
PROFILE = "device-tier"

PACK = "pack"
OFF = "off"
DIST_FILLS = ((4096, PACK), (16384, PACK), (1024, PACK), (1024, OFF))
NATIVE_FILLS = ((4096, OFF), (16384, OFF), (1024, OFF))
# The batched rows use k up to 64; the prepared owner admits the CLI maximum
# (256) with the stock 3 MiB batch bytes, so the owner frame/batch bytes cap
# is the per-value-size bound (1/4/16 KiB: 256/256/191).
DEVICE_BATCH_LIMITS = {
    "max_operations": paper_campaign.BATCH_CLI_MAX_OPERATIONS,
    "max_encoded_bytes": cloud_campaign.ENGINE_BATCH_MAX_ENCODED_BYTES,
}
GIB = 1024 ** 3

# Equal aggregate page-cache memory: five owners x 16 GiB = 80 GiB, and the
# native host capped at 80 GiB. The coordinator's explicit read cache is 0.
OWNER_PAGE_CACHE_BYTES = 16 * GIB
NATIVE_PAGE_CACHE_BYTES = 80 * GIB
COORDINATOR_READ_CACHE_BYTES = 0
# gcp_runtime uses fleet_memory_mib for owner host server_memory_mib; the
# coordinator host uses client_memory_mib. Owners have no hugepage cap and hold
# the 360 GB dataset index slice plus page cache on their own 108 GiB budget.
# The distributed client host uses the same 101 GiB host limit as the native
# arm; CLIENT_FLEET_MEMORY_MIB is defined below with the native derivation.
DIST_FLEET_MEMORY_MIB = 108 * 1024
# Normal memory must hold the value page cache plus the measured process anon,
# a 4 GiB kernel reserve, and the owner kswapd free floor. Measured 2026-12-15
# wide windows:
# - native read-phase peak RssAnon in
#   /home/hybr1d/th/fc/out-pack-wide/02-fair_parallelpack_wide_native/results/
#   case-checkpoints/*.tar.gz paper_result.json: 1 KiB 16,820,888 KiB,
#   4 KiB 7,888,780 KiB, 16 KiB 811,460 KiB. Round the max (16.04 GiB) up to
#   17 GiB: normal memory = 80 GiB cache + 17 GiB + 4 GiB = 101 GiB.
# - owner peak rss_anon_bytes in out-pack-wide/01-.../results/cells/*/storage/
#   *-owner_anon_sample.json and owners-after.json: 177,889,280 bytes (owner 3,
#   1 KiB write-c16; max read/mix 88,535,040 bytes). Use the window maximum:
#   normal memory = 16 GiB cache + 177,889,280 bytes + 4 GiB + min_free.
# - RDMA target queue pairs are order-7 (512 KiB) kernel allocations. With the
#   4 x 32 queue geometry (one admin + four I/O queues) the observed 15
#   retained controllers per owner are 75 QPs = 37.5 MiB; 1 GiB is the kswapd
#   free floor (vm.min_free_kbytes) that keeps that headroom free of page cache
#   and gives compaction room for higher-order blocks. The coordinator and the
#   native twin run no RDMA target and keep no min_free floor.
NATIVE_PROCESS_RESERVE_BYTES = 17 * GIB
OWNER_PROCESS_RESERVE_BYTES = 177_889_280
OWNER_MIN_FREE_BYTES = 1 * GIB
NATIVE_FLEET_MEMORY_MIB = (NATIVE_PAGE_CACHE_BYTES + NATIVE_PROCESS_RESERVE_BYTES
                           + 4 * GIB) // (1024 ** 2)
CLIENT_FLEET_MEMORY_MIB = NATIVE_FLEET_MEMORY_MIB
OWNER_NORMAL_MEMORY_BYTES = (OWNER_PAGE_CACHE_BYTES + OWNER_PROCESS_RESERVE_BYTES
                             + 4 * GIB + OWNER_MIN_FREE_BYTES)
# Storage hosts leave the kernel readahead at the host default; every measured
# row records the data-device read_ahead_kb from the case telemetry. The
# coordinator and the floor fleet are not storage devices for the device-tier
# windows. Per-case read_ahead_kb remains available for an explicit arm.
# Fill planning rates (entries/s keyed by fleet, value size and packing),
# page-cache tier. The 4 KiB and 16 KiB distributed rates are the
# parallel-pack-wide planning bounds; the 1 KiB pack-ON rate is the measured
# trim2 fill and the 1 KiB pack-OFF rate is the reviewed measured parallel
# fill. The native rates are the measured pack-set-3 fills and the reviewed
# parallel 1 KiB rate. They price the window and never enter a measured row.
DEVICE_FILL_RATES = {
    ("dist", 4096, PACK): 100_000,
    ("dist", 16384, PACK): 60_000,
    ("dist", 1024, PACK): 116_299,
    ("dist", 1024, OFF): paper_campaign.PARALLEL_FILL_RATES[("dist", 1024)],
    ("native", 4096, OFF): 265_251,
    ("native", 16384, OFF): 74_411,
    ("native", 1024, OFF): paper_campaign.PARALLEL_FILL_RATES[("native", 1024)],
}
PLAN_CELL_OVERHEAD_SECONDS = 20
PLAN_GROUP_OVERHEAD_SECONDS = 190
PLAN_FLEET_OVERHEAD_SECONDS = 45 * 60
PLAN_FLOOR_CELL_OVERHEAD_SECONDS = 30
PLAN_RESERVATION_MARGIN = 1.3
PLAN_MIN_RESERVATION_HOURS = 2
PLAN_MAX_RESERVATION_HOURS = 6

FLOOR_BLOCK_BYTES = 4096
FLOOR_RUNTIME_SECONDS = 10
FLOOR_QUEUE_DEPTHS = (1, 4, 16)
FLOOR_LOCATIONS = ("local_file", "nvmeof_namespace")

_DIST_HOST_SETUP = {
    "owner_page_cache_bytes": OWNER_PAGE_CACHE_BYTES,
    "coordinator_page_cache_bytes": None,
    "twin_page_cache_bytes": None,
    "owner_process_reserve_bytes": OWNER_PROCESS_RESERVE_BYTES,
    "coordinator_process_reserve_bytes": None,
    "twin_process_reserve_bytes": None,
    "owner_min_free_bytes": OWNER_MIN_FREE_BYTES,
    "coordinator_min_free_bytes": None,
    "twin_min_free_bytes": None,
}
_NATIVE_HOST_SETUP = {
    "owner_page_cache_bytes": None,
    "coordinator_page_cache_bytes": None,
    "twin_page_cache_bytes": NATIVE_PAGE_CACHE_BYTES,
    "owner_process_reserve_bytes": None,
    "coordinator_process_reserve_bytes": None,
    "twin_process_reserve_bytes": NATIVE_PROCESS_RESERVE_BYTES,
}
_FLOOR_HOST_SETUP = {
    "owner_page_cache_bytes": None,
    "coordinator_page_cache_bytes": None,
    "twin_page_cache_bytes": None,
    "owner_process_reserve_bytes": None,
    "coordinator_process_reserve_bytes": None,
    "twin_process_reserve_bytes": None,
}

FLEETS = (
    {"key": "dist", "kind": "dist", "label": "device-dist",
     "selection": DIST, "hosts": 6, "owners": 5,
     "machine": "z4m-highmem-16", "local_ssds": 1, "native": False,
     "backend": "tidehunter_nvme_rdma", "client_backend": "dist",
     "mode": "standard-with-live-nvmeof", "group": "DVCD",
     "fills": DIST_FILLS, "window": 1,
     "host_setup": dict(_DIST_HOST_SETUP)},
    {"key": "native", "kind": "native", "label": "device-native",
     "selection": NATIVE, "hosts": 1, "owners": 0,
     "machine": "z4m-highmem-16", "local_ssds": 1, "native": True,
     "backend": "native", "client_backend": "thdb",
     "mode": cloud_campaign.NATIVE_TWIN_MODE, "group": "DVCN",
     "fills": NATIVE_FILLS, "window": 2,
     "host_setup": dict(_NATIVE_HOST_SETUP)},
    {"key": "floor", "kind": "floor", "label": "device-floor",
     "selection": FLOOR, "hosts": 2, "owners": 1,
     "machine": "z4m-highmem-16", "local_ssds": 1, "native": False,
     "backend": "tidehunter_nvme_rdma", "client_backend": None,
     "mode": "standard-with-live-nvmeof", "group": "DVCF",
     "fills": (), "window": 3,
     "host_setup": dict(_FLOOR_HOST_SETUP)},
)
FLEET_BY_KEY = {fleet["key"]: fleet for fleet in FLEETS}
FLEET_BY_SELECTION = {fleet["selection"]: fleet for fleet in FLEETS}
LAUNCH_ORDER = ("dist", "native", "floor")


def _floor_cells():
    """The six 4 KiB randread floor cells: local O_DIRECT vs remote direct."""
    jobs = []
    for location in FLOOR_LOCATIONS:
        for depth in FLOOR_QUEUE_DEPTHS:
            side = "local" if location == "local_file" else "nvmeof"
            entry = {
                "suffix": f"floor-fio-{side}-qd{depth}",
                "fio": {"location": location, "block_bytes": FLOOR_BLOCK_BYTES,
                        "queue_depth": depth, "runtime_seconds": FLOOR_RUNTIME_SECONDS,
                        "direct": True, "pattern": "randread", "controllers": 1},
            }
            cell = cloud_campaign.floor_cells(
                [entry], prefix="DVCF-", backend="tidehunter_nvme_rdma",
                owner_count=1)[0]
            cell["selection"] = FLOOR
            cell["device_counters"] = True
            if location == "nvmeof_namespace":
                # The remote floor target is the direct kernel target
                # (`buffered_io=0`, no page-cache preheat).
                cell["target_io"] = "direct"
            jobs.append(cell)
    ids = [job["case_id"] for job in jobs]
    if len(ids) != len(set(ids)):
        raise ValueError("duplicate device floor case ID")
    return jobs


def _fill_rate(fleet, value_size, packing):
    return DEVICE_FILL_RATES[(fleet["key"], value_size, packing)]


def batch_k_bound(value_size):
    """Largest batch k the prepared owner frame and batch limits admit."""
    return paper_campaign.batch_k_bound(
        value_size,
        max_operations=DEVICE_BATCH_LIMITS["max_operations"],
        max_encoded_bytes=DEVICE_BATCH_LIMITS["max_encoded_bytes"],
        group_max_encoded_bytes=cloud_campaign.LIVE_GROUP_MAX_ENCODED_BYTES)


def _fill_workloads(fleet, value_size, packing):
    """The exact workload list of one fill, validated against the frame cap."""
    workloads = paper_campaign.parallel_device_workloads()
    if fleet["key"] == "dist" and (value_size, packing) == DIST_FILLS[0]:
        workloads = workloads + paper_campaign.parallel_device_window_workloads()
    bound = batch_k_bound(value_size)
    for workload in workloads:
        for field in ("write_batch_size", "read_batch_size"):
            k = workload.get(field)
            if k is None:
                continue
            if type(k) is not int or k <= 0 or k > bound:
                raise ValueError(
                    f"{workload['name']} batch size {k} exceeds the owner "
                    f"frame bound {bound} at {value_size}")
    return workloads


def _device_jobs(fleet):
    jobs = []
    for value_size, packing in fleet["fills"]:
        jobs.append(paper_campaign.parallel_job(
            fleet["selection"], fleet["kind"],
            backend=fleet["backend"], value_size=value_size,
            client_backend=fleet["client_backend"], group=fleet["group"],
            label=f"paper-{fleet['label']}-{value_size}-{packing}",
            workloads=_fill_workloads(fleet, value_size, packing),
            frame_packing=packing,
            fill_rate=_fill_rate(fleet, value_size, packing),
            coordinator_cache_bytes=(COORDINATOR_READ_CACHE_BYTES
                                     if not fleet["native"] else None),
            fair_question="device-tier",
            device_read_evidence=True,
            batch_limits=(dict(DEVICE_BATCH_LIMITS)
                          if fleet["key"] == "dist" else None)))
    return jobs


_CACHE = {}


def fleet_cells(selection):
    """The exact ordered cases of one device-tier selection."""
    fleet = FLEET_BY_SELECTION.get(selection)
    if fleet is None:
        raise ValueError("not a device-tier selection: " + str(selection))
    if selection not in _CACHE:
        jobs = (_floor_cells() if fleet["key"] == "floor"
                else _device_jobs(fleet))
        ids = [job["case_id"] for job in jobs]
        if len(ids) != len(set(ids)):
            raise ValueError("duplicate device-tier case ID")
        _CACHE[selection] = jobs
    return [dict(job) for job in _CACHE[selection]]


def matrix():
    """Every device-tier case in the plan's window order."""
    jobs = []
    for fleet in FLEETS:
        jobs.extend(fleet_cells(fleet["selection"]))
    return jobs


def _matrix_digest(selection):
    return fair_campaign._canonical(fleet_cells(selection))


def _modeled_seconds(fleet):
    """Modeled phase seconds of one window (fill/fixture rows, no fleet overhead)."""
    if fleet["key"] == "floor":
        cells = fleet_cells(fleet["selection"])
        return len(cells) * (FLOOR_RUNTIME_SECONDS + PLAN_FLOOR_CELL_OVERHEAD_SECONDS)
    seconds = 0
    for value_size, packing in fleet["fills"]:
        workloads = _fill_workloads(fleet, value_size, packing)
        entries = paper_campaign.parallel_entries(value_size)
        seconds += entries / _fill_rate(fleet, value_size, packing)
        seconds += PLAN_GROUP_OVERHEAD_SECONDS
        seconds += len(workloads) * (
            paper_campaign.PARALLEL_MEASUREMENT_SECONDS + PLAN_CELL_OVERHEAD_SECONDS)
    return seconds


def _reservation_hours(fleet):
    """Reservation hours with at least 30% margin over the modeled window."""
    modeled_hours = ((_modeled_seconds(fleet) + PLAN_FLEET_OVERHEAD_SECONDS)
                     / 3600)
    hours = max(PLAN_MIN_RESERVATION_HOURS,
                math.ceil(modeled_hours * PLAN_RESERVATION_MARGIN))
    if hours > PLAN_MAX_RESERVATION_HOURS:
        raise ValueError(
            f"{fleet['key']} device-tier window does not fit its reservation "
            f"at the planning rates ({modeled_hours:.2f} modeled hours)")
    if hours + 1e-9 < modeled_hours * PLAN_RESERVATION_MARGIN:
        raise ValueError("device-tier reservation lost its 30% margin")
    return hours


def cloud_spec(selection):
    """The exact reviewed specification of one device-tier window."""
    fleet = FLEET_BY_SELECTION.get(selection)
    if fleet is None:
        raise ValueError("not a device-tier selection: " + str(selection))
    cells = fleet_cells(selection)
    hours = _reservation_hours(fleet)
    spec = {
        "schema_version": 1, "suite": "kv",
        "mode": fleet["mode"],
        "selection": selection,
        "matrix_sha256": _matrix_digest(selection),
        "drops": [],
        "job_count": len(cells), "max_cases": len(cells),
        "seed": 1775, "repeats": 1,
        "backends": [fleet["backend"]],
        "keys": 4096, "direct_control_arm": True,
        "machine_type": fleet["machine"],
        "case_deadline_seconds": 1200 if fleet["key"] == "floor" else 7200,
        "hard_deadline_seconds": hours * 3600,
        "export_reserve_seconds": fair_campaign.EXPORT_RESERVE_SECONDS,
        "max_extension_seconds": fair_campaign.MAX_EXTENSION_SECONDS,
        "reservation_hours": hours,
        "owner_hosts": fleet["owners"],
        "continue_on_case_failure": True, "max_failed_cases": 0,
        "case_telemetry": True,
        "host_setup": {"apply": True,
                       "dirty_bytes": 2 * fair_campaign.GIB,
                       "dirty_background_bytes": 512 * 1024**2,
                       **fleet["host_setup"]},
    }
    if fleet["key"] == "dist":
        # Owners keep their 108 GiB host budget; the client host uses the same
        # 101 GiB limit as the native arm.
        spec["fleet_memory_mib"] = DIST_FLEET_MEMORY_MIB
        spec["client_memory_mib"] = CLIENT_FLEET_MEMORY_MIB
    elif fleet["key"] == "native":
        # The one-host paper client/engine cgroup equals its normal memory:
        # 80 GiB value cache + 17 GiB process reserve + 4 GiB reserve.
        spec["fleet_memory_mib"] = NATIVE_FLEET_MEMORY_MIB
        spec["client_memory_mib"] = CLIENT_FLEET_MEMORY_MIB
    if fleet["native"]:
        spec["topology"] = cloud_campaign.NATIVE_TWIN_TOPOLOGY
        spec["native_twin"] = {
            "native_wal_geometry": cloud_campaign.NATIVE_TWIN_WAL_GEOMETRY}
    return spec


def admit_spec(spec):
    """Admit one exact reviewed device-tier window and return its cells."""
    if not isinstance(spec, dict) or spec.get("selection") not in FLEET_BY_SELECTION:
        raise ValueError("device-tier window specification required")
    selection = spec["selection"]
    base = cloud_spec(selection)
    if json.dumps(spec, sort_keys=True, separators=(",", ":")) != json.dumps(
            base, sort_keys=True, separators=(",", ":")):
        raise ValueError("an exact reviewed device-tier fleet specification is required")
    cells = fleet_cells(selection)
    if (len(cells) != spec["job_count"]
            or _matrix_digest(selection) != spec["matrix_sha256"]):
        raise ValueError("device-tier fleet matrix differs from the reviewed specification")
    return cells


def _workload_count(fleet):
    if fleet["key"] == "floor":
        return 0
    return sum(len(_fill_workloads(fleet, value_size, packing))
               for value_size, packing in fleet["fills"])


def _window(fleet):
    cells = fleet_cells(fleet["selection"])
    modeled = _modeled_seconds(fleet)
    hours = _reservation_hours(fleet)
    spec = cloud_spec(fleet["selection"])
    window = {
        "fleet": fleet["selection"], "window": fleet["window"],
        "machine": fleet["machine"], "hosts": fleet["hosts"],
        "owners": fleet["owners"], "native": fleet["native"],
        "local_ssds": fleet["local_ssds"],
        "local_ssd_gib": fleet["hosts"] * fleet["local_ssds"] * 14_000,
        "reservation_hours": hours,
        "cases": [cell["case_id"] for cell in cells],
        "skip_case_ids": [],
        "case_count": len(cells),
        "workloads": _workload_count(fleet),
        "host_setup": spec["host_setup"],
        "modeled_seconds": modeled,
        "modeled_hours": modeled / 3600,
        "modeled_hours_with_overhead":
            (modeled + PLAN_FLEET_OVERHEAD_SECONDS) / 3600,
        "reservation_margin": hours / ((modeled + PLAN_FLEET_OVERHEAD_SECONDS)
                                       / 3600),
        "host_hours": fleet["hosts"] * hours,
        "spec": spec,
    }
    if modeled + PLAN_FLEET_OVERHEAD_SECONDS > hours * 3600:
        raise ValueError(
            f"{fleet['key']} device-tier window does not fit its "
            f"{hours} h reservation at the planning fill rates")
    return window


def dry_run(spec):
    """Plan one device-tier window without a cloud client."""
    fleet = FLEET_BY_SELECTION.get(spec.get("selection") if isinstance(spec, dict) else None)
    if fleet is None:
        raise ValueError("a device-tier window specification is required")
    cells = fleet_cells(fleet["selection"])
    window = _window(fleet)
    quote_row = parallel_campaign.quote(window)
    minutes = window["modeled_hours_with_overhead"] * 60
    return {
        "cells": window["workloads"],
        "harness_cases": len(cells),
        "ids": [cell["case_id"] for cell in cells],
        "selection": fleet["selection"],
        "executed_keys": {cell["case_id"]: cell.get("keys") for cell in cells},
        "spec_sha256": hashlib.sha256(
            json.dumps(spec, sort_keys=True, separators=(",", ":")).encode()).hexdigest(),
        "matrix_sha256": fair_campaign._canonical(cells),
        "reservation_hours": window["reservation_hours"],
        "reservation_seconds": window["reservation_hours"] * 3600,
        "compute_cents": quote_row["compute_cents"],
        "ceiling_cents": quote_row["ceiling_cents"],
        "modeled_minutes": round(minutes, 1),
        "spare_minutes": round(window["reservation_hours"] * 60 - minutes, 1),
        "fits_window": minutes <= window["reservation_hours"] * 60,
        "campaign": parallel_campaign.admit_window(window, value=None),
    }


def plan(*, value=None, spent_cents=0):
    """The device-tier windows, priced and admitted in launch order."""
    campaign = fair_campaign.fair_budget_document(value)["campaign"]
    planned, spent = [], spent_cents
    for rank, key in enumerate(LAUNCH_ORDER, start=1):
        window = _window(FLEET_BY_KEY[key])
        try:
            decision = parallel_campaign.admit_window(
                window, spent_cents=spent, value=value)
        except ValueError as exc:
            decision = {"error": str(exc),
                        "ceiling_cents": parallel_campaign.quote(window)["ceiling_cents"],
                        "spent_cents": spent,
                        "estimated_cents": parallel_campaign.estimated_cents(
                            window, campaign)}
        window["launch_rank"] = rank
        window["launchable"] = "error" not in decision
        window["budget"] = decision
        spent += decision["estimated_cents"]
        planned.append(window)
    launchable = [row for row in planned if row["launchable"]]
    total_ceiling = sum(row["budget"]["ceiling_cents"] for row in planned)
    estimated = sum(row["budget"]["estimated_cents"] for row in planned)
    return {
        "profile": PROFILE,
        "fill_rate_basis": (
            "Device-tier planning rates (page-cache tier): dist 4 KiB 100,000/s "
            "and 16 KiB 60,000/s (parallel-pack-wide planning bounds), 1 KiB "
            "pack ON 116,299/s (measured 2026-12-15 pack-ON fill) and pack OFF 118,855/s "
            "(reviewed parallel fill); native 4 KiB 265,251/s and 16 KiB "
            "74,411/s (measured pack set 3) and 1 KiB 739,922/s (reviewed "
            "parallel fill). Reservation hours carry at least 30% margin over "
            "the modeled window including the 45 min fleet overhead."),
        "fill_rates": [
            {"fleet": key, "value_size": value_size, "packing": packing,
             "entries_per_second": rate}
            for (key, value_size, packing), rate in DEVICE_FILL_RATES.items()],
        "applied_drops": [],
        "drop_notes": {},
        "windows": planned,
        "cells": sum(row["workloads"] for row in planned),
        "harness_cases": sum(row["case_count"] for row in planned),
        "rehearsal_cases": 0,
        "launchable_windows": len(launchable),
        "launchable_cells": sum(row["workloads"] for row in launchable),
        "total_host_hours": sum(row["host_hours"] for row in launchable),
        "total_ceiling_cents": total_ceiling,
        "total_ceiling_usd": total_ceiling / 100,
        "admitted_ceiling_cents": sum(row["budget"]["ceiling_cents"]
                                      for row in launchable),
        "admitted_ceiling_usd": sum(row["budget"]["ceiling_cents"]
                                    for row in launchable) / 100,
        "estimated_cents": estimated,
        "estimated_usd": estimated / 100,
        "budget": {"cap_usd": campaign["cap_usd"],
                   "stop_usd": campaign["watch_stop_usd"],
                   "spent_before_usd": spent_cents / 100,
                   "spent_usd_document": campaign.get("spent_usd"),
                   "fits": (len(launchable) == len(planned)
                            and spent_cents + estimated <= int(round(
                                campaign["watch_stop_usd"] * 100)))},
        "launch_order": [row["fleet"] for row in planned],
        "image_receipt": {"minted_by": DIST,
                          "pinned_by": [NATIVE]},
        "first_refused_window": next(
            ({"window": row["window"], "fleet": row["fleet"],
              "error": row["budget"].get("error")}
             for row in planned if not row["launchable"]), None),
    }


def format_plan(document):
    """Text report: every fleet, window, workload count and ceiling."""
    profile = document.get("profile", PROFILE)
    lines = [f"{profile} campaign plan: {document['cells']} cells "
             f"({document['harness_cases']} harness cases), "
             f"{document['launchable_windows']} windows, "
             f"ceiling USD {document['total_ceiling_usd']:.2f}, "
             f"estimate USD {document['estimated_usd']:.2f}", ""]
    for row in document["windows"]:
        usd = row["budget"].get("ceiling_cents", 0) / 100
        estimate = row["budget"].get("estimated_cents", 0) / 100
        lines.append(
            f"window {row['window']} (launch {row['launch_rank']}) {row['fleet']}: "
            f"{row['hosts']} x {row['machine']} "
            f"({row['owners']} owners, {row['local_ssds']} SSD/host), "
            f"reserve {row['reservation_hours']} h, modeled "
            f"{row['modeled_hours_with_overhead']:.2f} h, "
            f"margin {row.get('reservation_margin', 0):.2f}x, "
            f"estimate ${estimate:.2f}, ceiling ${usd:.2f}, "
            f"{row['workloads']} cells in {row['case_count']} cases")
        for case in row["cases"]:
            lines.append("  " + case)
        if not row["launchable"]:
            lines.append("  REFUSED: " + str(row["budget"].get("error")))
    lines += ["",
              "fill rates: " + str(document.get("fill_rate_basis")),
              f"budget: cap USD {document['budget']['cap_usd']:.2f}, "
              f"stop USD {document['budget']['stop_usd']:.2f}, "
              f"spent before USD {document['budget']['spent_before_usd']:.2f}, "
              f"fits={document['budget']['fits']}",
              "launch order: " + ", ".join(document["launch_order"])]
    return "\n".join(lines)
