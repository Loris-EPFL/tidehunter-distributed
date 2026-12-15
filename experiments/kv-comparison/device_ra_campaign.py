"""Device-tier readahead follow-up: default vs off in per-case arms.

The `device-ra` profile reuses the device-tier page-cache caps, coordinator
read cache 0, uniform keys, callers <= 16 and packing (cluster packed, native
default layout). It compares two data-device readahead arms on both backends:

* `default` leaves queue/read_ahead_kb untouched (the host default is recorded
  per row from the case telemetry);
* `off` writes and verifies read_ahead_kb=0 before the case opens any file or
  target export, with the host process/owners restarting per case.

Each backend window has four cases: 4 KiB and 16 KiB on each arm, in default
arm order before the off arm so no default case runs after an off write. Every
case measures read c1, read c4, read c16 and mix50 c16 (reads first). The
4 KiB default cluster case adds four leading window controls right after its
fill and before any read/mix row: write c16 k1 and write-batch c16 k16, each
with the default window and with leased_write_window=1.
"""
import hashlib
import json
import math

import cloud_campaign
import device_tier_campaign as device_tier
import fair_campaign
import paper_campaign
import parallel_campaign

DIST = "fair_device_ra_dist"
NATIVE = "fair_device_ra_native"
SELECTIONS = (DIST, NATIVE)
PROFILE = "device-ra"

PACK = "pack"
OFF = "off"
DEFAULT_ARM = "default"
OFF_ARM = "off"
ARMS = (DEFAULT_ARM, OFF_ARM)
READ_AHEAD_OFF_KB = 0

# One-block value fit for a single-key, single-batch unpacked frame.
# Tidehunter's encoded layout (constants below are the client/planner mirror):
#   batch payload = CompleteBatch header (codec.rs:34-40: 8 magic + 2 format +
#     2 reserved + 32 identity + 16 version + 4 count + 32 digest = 96)
#     + member length/checksum header (codec.rs:41: 8)
#     + native record entry (db.rs:2568 record_len, 2643-2647 IntoBytesFixed:
#       1 tag + 1 keyspace + 2 key length + 32-byte paper key + value)
#     = 140 + V bytes.
#   group payload = GROUP_HEADER_LEN 16 (group.rs:37)
#     + align8(batch payload + inner CRC frame 8)
#       (group.rs:38, 497-521; encoded_member_len)
#     = 16 + align8(148 + V).
#   exact frame = group payload + outer CRC frame 8 (group.rs:38, 610-613)
#     = 24 + align8(148 + V); packed frames use this exact length, unpacked
#     (block) frames round it up to a 4096-byte block (group.rs:596-607).
# So both layouts occupy one 4096-byte block iff 24 + align8(148 + V) <= 4096:
#   align8(148 + V) <= 4072  ->  148 + V <= 4072  ->  V <= 3924.
VALUE_FIT_BLOCK_BYTES = 4096
VALUE_FIT_KEY_BYTES = 32
VALUE_FIT_OVERHEAD_BYTES = (
    paper_campaign.BATCH_FRAME_HEADER_BYTES   # outer group CRC frame
    + paper_campaign.BATCH_GROUP_HEADER_BYTES
    + paper_campaign.BATCH_FRAME_HEADER_BYTES  # inner member CRC frame
    + paper_campaign.BATCH_HEADER_BYTES
    + paper_campaign.BATCH_MEMBER_HEADER_BYTES
    + paper_campaign.BATCH_NATIVE_RECORD_HEADER_BYTES
    + VALUE_FIT_KEY_BYTES
)
VALUE_FIT_BYTES = VALUE_FIT_BLOCK_BYTES - VALUE_FIT_OVERHEAD_BYTES
DIST_FILLS = ((4096, PACK), (16384, PACK),
              (VALUE_FIT_BYTES, PACK), (VALUE_FIT_BYTES, OFF))
NATIVE_FILLS = ((4096, OFF), (16384, OFF), (VALUE_FIT_BYTES, OFF))

# Same caps, reservations and fill rates as the device-tier windows. The
# value-fit cells reuse the adjacent 4 KiB planning fill rate: dist 100,000/s
# and native 265,251/s. They price the window and never enter a measured row.
OWNER_PAGE_CACHE_BYTES = device_tier.OWNER_PAGE_CACHE_BYTES
NATIVE_PAGE_CACHE_BYTES = device_tier.NATIVE_PAGE_CACHE_BYTES
COORDINATOR_READ_CACHE_BYTES = device_tier.COORDINATOR_READ_CACHE_BYTES
DIST_FLEET_MEMORY_MIB = device_tier.DIST_FLEET_MEMORY_MIB
NATIVE_FLEET_MEMORY_MIB = device_tier.NATIVE_FLEET_MEMORY_MIB
OWNER_PROCESS_RESERVE_BYTES = device_tier.OWNER_PROCESS_RESERVE_BYTES
NATIVE_PROCESS_RESERVE_BYTES = device_tier.NATIVE_PROCESS_RESERVE_BYTES
DEVICE_BATCH_LIMITS = device_tier.DEVICE_BATCH_LIMITS
PLAN_CELL_OVERHEAD_SECONDS = device_tier.PLAN_CELL_OVERHEAD_SECONDS
PLAN_GROUP_OVERHEAD_SECONDS = device_tier.PLAN_GROUP_OVERHEAD_SECONDS
PLAN_FLEET_OVERHEAD_SECONDS = device_tier.PLAN_FLEET_OVERHEAD_SECONDS
PLAN_RESERVATION_MARGIN = device_tier.PLAN_RESERVATION_MARGIN
PLAN_MIN_RESERVATION_HOURS = device_tier.PLAN_MIN_RESERVATION_HOURS
PLAN_MAX_RESERVATION_HOURS = device_tier.PLAN_MAX_RESERVATION_HOURS

# No window-level read_ahead_kb: the default arm must not be written and the
# off arm is applied per case right before the case opens its files.
_DIST_HOST_SETUP = {
    key: value for key, value in device_tier._DIST_HOST_SETUP.items()
    if key != "read_ahead_kb"
}
_NATIVE_HOST_SETUP = {
    key: value for key, value in device_tier._NATIVE_HOST_SETUP.items()
    if key != "read_ahead_kb"
}

FLEETS = (
    {"key": "dist", "kind": "dist", "label": "device-ra-dist",
     "selection": DIST, "hosts": 6, "owners": 5,
     "machine": "z4m-highmem-16", "local_ssds": 1, "native": False,
     "backend": "tidehunter_nvme_rdma", "client_backend": "dist",
     "mode": "standard-with-live-nvmeof", "group": "DRAD",
     "fills": DIST_FILLS, "window": 1,
     "host_setup": dict(_DIST_HOST_SETUP)},
    {"key": "native", "kind": "native", "label": "device-ra-native",
     "selection": NATIVE, "hosts": 1, "owners": 0,
     "machine": "z4m-highmem-16", "local_ssds": 1, "native": True,
     "backend": "native", "client_backend": "thdb",
     "mode": cloud_campaign.NATIVE_TWIN_MODE, "group": "DRAN",
     "fills": NATIVE_FILLS, "window": 2,
     "host_setup": dict(_NATIVE_HOST_SETUP)},
)
FLEET_BY_KEY = {fleet["key"]: fleet for fleet in FLEETS}
FLEET_BY_SELECTION = {fleet["selection"]: fleet for fleet in FLEETS}
LAUNCH_ORDER = ("dist", "native")


DEVICE_RA_FILL_RATES = {
    ("dist", 4096, PACK): device_tier.DEVICE_FILL_RATES[("dist", 4096, PACK)],
    ("dist", 16384, PACK): device_tier.DEVICE_FILL_RATES[("dist", 16384, PACK)],
    ("dist", VALUE_FIT_BYTES, PACK):
        device_tier.DEVICE_FILL_RATES[("dist", 4096, PACK)],
    ("dist", VALUE_FIT_BYTES, OFF):
        device_tier.DEVICE_FILL_RATES[("dist", 4096, PACK)],
    ("native", 4096, OFF): device_tier.DEVICE_FILL_RATES[("native", 4096, OFF)],
    ("native", 16384, OFF):
        device_tier.DEVICE_FILL_RATES[("native", 16384, OFF)],
    ("native", VALUE_FIT_BYTES, OFF):
        device_tier.DEVICE_FILL_RATES[("native", 4096, OFF)],
}


def _fill_rate(fleet, value_size, packing):
    return DEVICE_RA_FILL_RATES[(fleet["key"], value_size, packing)]


def single_key_frame_bytes(value_size, packing):
    """Physical frame bytes of one single-key, single-batch group."""
    batch = paper_campaign.batch_encoded_bytes(
        1, value_size, key_len=VALUE_FIT_KEY_BYTES)
    group = paper_campaign.batch_group_encoded_bytes(batch)
    if packing == OFF:
        return paper_campaign.batch_frame_bytes(group)
    if packing == PACK:
        return group + paper_campaign.BATCH_FRAME_HEADER_BYTES
    raise ValueError("unknown frame packing: " + str(packing))


def _case_workloads(fleet, value_size, arm):
    """The exact ordered workloads of one (fleet, size, readahead arm) case."""
    workloads = []
    if (fleet["key"] == "dist" and value_size == 4096
            and arm == DEFAULT_ARM):
        workloads.extend(paper_campaign.parallel_readahead_window_workloads())
    workloads.extend(paper_campaign.parallel_readahead_workloads())
    bound = device_tier.batch_k_bound(value_size)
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
    # Default-arm cases run before the off arm so no default case ever sees a
    # queue previously written to zero by an off case.
    for arm in ARMS:
        for value_size, packing in fleet["fills"]:
            label = f"paper-{fleet['label']}-{value_size}-{arm}"
            if value_size == VALUE_FIT_BYTES:
                label = (f"paper-{fleet['label']}-{value_size}-{packing}-"
                         f"{arm}")
            job = paper_campaign.parallel_job(
                fleet["selection"], fleet["kind"],
                backend=fleet["backend"], value_size=value_size,
                client_backend=fleet["client_backend"], group=fleet["group"],
                label=label,
                workloads=_case_workloads(fleet, value_size, arm),
                frame_packing=packing,
                fill_rate=_fill_rate(fleet, value_size, packing),
                coordinator_cache_bytes=(COORDINATOR_READ_CACHE_BYTES
                                         if not fleet["native"] else None),
                fair_question="device-ra",
                device_read_evidence=True,
                batch_limits=(dict(DEVICE_BATCH_LIMITS)
                              if fleet["key"] == "dist" else None))
            job["read_ahead_arm"] = arm
            if arm == OFF_ARM:
                job["read_ahead_kb"] = READ_AHEAD_OFF_KB
            jobs.append(job)
    return jobs


_CACHE = {}


def fleet_cells(selection):
    """The exact ordered cases of one device-ra selection."""
    fleet = FLEET_BY_SELECTION.get(selection)
    if fleet is None:
        raise ValueError("not a device-ra selection: " + str(selection))
    if selection not in _CACHE:
        jobs = _device_jobs(fleet)
        ids = [job["case_id"] for job in jobs]
        if len(ids) != len(set(ids)):
            raise ValueError("duplicate device-ra case ID")
        _CACHE[selection] = jobs
    return [dict(job) for job in _CACHE[selection]]


def matrix():
    """Every device-ra case in the plan's window order."""
    jobs = []
    for fleet in FLEETS:
        jobs.extend(fleet_cells(fleet["selection"]))
    return jobs


def _matrix_digest(selection):
    return fair_campaign._canonical(fleet_cells(selection))


def _modeled_seconds(fleet):
    """Modeled phase seconds of one readahead window (every case fill + rows)."""
    seconds = 0
    for arm in ARMS:
        for value_size, packing in fleet["fills"]:
            workloads = _case_workloads(fleet, value_size, arm)
            entries = paper_campaign.parallel_entries(value_size)
            seconds += entries / _fill_rate(fleet, value_size, packing)
            seconds += PLAN_GROUP_OVERHEAD_SECONDS
            seconds += len(workloads) * (
                paper_campaign.PARALLEL_MEASUREMENT_SECONDS
                + PLAN_CELL_OVERHEAD_SECONDS)
    return seconds


def _reservation_hours(fleet):
    """Reservation hours with at least 30% margin over the modeled window."""
    modeled_hours = ((_modeled_seconds(fleet) + PLAN_FLEET_OVERHEAD_SECONDS)
                     / 3600)
    hours = max(PLAN_MIN_RESERVATION_HOURS,
                math.ceil(modeled_hours * PLAN_RESERVATION_MARGIN))
    if hours > PLAN_MAX_RESERVATION_HOURS:
        raise ValueError(
            f"{fleet['key']} device-ra window does not fit its reservation "
            f"at the planning rates ({modeled_hours:.2f} modeled hours)")
    if hours + 1e-9 < modeled_hours * PLAN_RESERVATION_MARGIN:
        raise ValueError("device-ra reservation lost its 30% margin")
    return hours


def cloud_spec(selection):
    """The exact reviewed specification of one device-ra window."""
    fleet = FLEET_BY_SELECTION.get(selection)
    if fleet is None:
        raise ValueError("not a device-ra selection: " + str(selection))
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
        "case_deadline_seconds": 7200,
        "hard_deadline_seconds": hours * 3600,
        "export_reserve_seconds": fair_campaign.EXPORT_RESERVE_SECONDS,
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
        spec["fleet_memory_mib"] = DIST_FLEET_MEMORY_MIB
    elif fleet["key"] == "native":
        spec["fleet_memory_mib"] = NATIVE_FLEET_MEMORY_MIB
    if fleet["native"]:
        spec["topology"] = cloud_campaign.NATIVE_TWIN_TOPOLOGY
        spec["native_twin"] = {
            "native_wal_geometry": cloud_campaign.NATIVE_TWIN_WAL_GEOMETRY}
    return spec


def admit_spec(spec):
    """Admit one exact reviewed device-ra window and return its cells."""
    if not isinstance(spec, dict) or spec.get("selection") not in FLEET_BY_SELECTION:
        raise ValueError("device-ra window specification required")
    selection = spec["selection"]
    base = cloud_spec(selection)
    if json.dumps(spec, sort_keys=True, separators=(",", ":")) != json.dumps(
            base, sort_keys=True, separators=(",", ":")):
        raise ValueError("an exact reviewed device-ra fleet specification is required")
    cells = fleet_cells(selection)
    if (len(cells) != spec["job_count"]
            or _matrix_digest(selection) != spec["matrix_sha256"]):
        raise ValueError("device-ra fleet matrix differs from the reviewed specification")
    return cells


def _workload_count(fleet):
    return sum(len(_case_workloads(fleet, value_size, arm))
               for arm in ARMS for value_size, _ in fleet["fills"])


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
            f"{fleet['key']} device-ra window does not fit its "
            f"{hours} h reservation at the planning fill rates")
    return window


def dry_run(spec):
    """Plan one device-ra window without a cloud client."""
    fleet = FLEET_BY_SELECTION.get(
        spec.get("selection") if isinstance(spec, dict) else None)
    if fleet is None:
        raise ValueError("a device-ra window specification is required")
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
    """The device-ra windows, priced and admitted in launch order."""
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
    rates = {}
    for fleet in FLEETS:
        for value_size, packing in fleet["fills"]:
            rates[(fleet["key"], value_size, packing)] = _fill_rate(
                fleet, value_size, packing)
    return {
        "profile": PROFILE,
        "fill_rate_basis": (
            "Device-tier planning rates reused for the readahead follow-up "
            "(page-cache tier): dist 4 KiB 100,000/s (packed) and 16 KiB "
            "60,000/s (packed); native 4 KiB 265,251/s and 16 KiB 74,411/s. "
            "The 3924-byte value-fit cells reuse the adjacent 4 KiB rates "
            "(dist 100,000/s packed and unpacked, native 265,251/s unpacked). "
            "Reservation hours carry at least 30% margin over the modeled "
            "window including the 45 min fleet overhead."),
        "value_fit_bytes": VALUE_FIT_BYTES,
        "fill_rates": [
            {"fleet": key, "value_size": value_size, "packing": packing,
             "entries_per_second": rate}
            for (key, value_size, packing), rate in sorted(rates.items())],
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
             f"value fit {document.get('value_fit_bytes', VALUE_FIT_BYTES)} B, "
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
