"""Parallel-pack fair windows: frame packing over the 360 GB dataset.

The profile `parallel-pack` reuses the parallel-regime harness and answers one
question: what does frame packing change at 1 KiB, 4 KiB and 16 KiB? Three
fleets, one per window, in launch order:

  window 0  coordinator + one owner, two hosts, the rehearsal
  window 1  coordinator + five owners, six z4m-highmem-16 hosts, distributed
  window 2  one z4m-highmem-16 host, native

Every fill is 360 GB of keys and values (the parallel dataset). The distributed
window fills pack ON at 1 KiB, 4 KiB and 16 KiB and pack OFF at 4 KiB; the 1 KiB
case also measures the coordinator read cache OFF. Each fill measures read
c1/c16/c64, one overwrite put at c64 and one mix50 at c16. The native window
mirrors the two larger sizes without a packing arm (a native host has no
leased frame path).

The engine now has only the packed layout, so a run of these windows cannot
measure packing OFF again; the cells and their labels stay for the sealed
evidence.

The window reservations are two hours on the priced fleets. The plan applies
the reviewed drop order (16 KiB native, then 4 KiB pack OFF, then the c1
reads) when the full set does not fit the remaining budget or a reservation,
and records every applied drop in the plan document.
"""
import hashlib
import json
import math

import cloud_campaign
import fair_campaign
import paper_campaign
import parallel_campaign

DIST = "fair_parallelpack_dist"
NATIVE = "fair_parallelpack_native"
REHEARSAL = "fair_parallelpack_rehearsal"
WIDE_DIST = "fair_parallelpack_wide_dist"
WIDE_NATIVE = "fair_parallelpack_wide_native"
SELECTIONS = (DIST, NATIVE, REHEARSAL, WIDE_DIST, WIDE_NATIVE)

RESERVATION_HOURS = 2.5
REHEARSAL_HOURS = 1
REHEARSAL_HOSTS = 2
PACK = "pack"
OFF = "off"
PACK_VALUE_SIZES = (1024, 4096, 16384)
# Planning fill rates, entries per second. The 1 KiB rate is the measured
# distributed parallel fill (118,855/s). The 4 KiB and 16 KiB rates are
# planning bounds: 100k/s is between the campaign-B 8- and 36-caller put
# rates, and 60k/s keeps the 16 KiB fill inside the two-hour reservation.
# They price and bound the window; they never enter a measured row.
PACK_FILL_RATES = {
    ("dist", 1024): paper_campaign.PARALLEL_FILL_RATES[("dist", 1024)],
    ("dist", 4096): 100_000,
    ("dist", 16384): 60_000,
    ("native", 4096): 200_000,
    ("native", 16384): 100_000,
}
# Planning fill rates of the parallel-pack-wide set. The distributed 1 KiB
# rate is the measured trim2 fill; its 4 KiB and 16 KiB rates are the planning
# bounds of the original pack plan. The native 1 KiB rate is the reviewed
# parallel fill rate; its 4 KiB and 16 KiB rates are the measured pack-set-3
# fills. These values price the plan only and never enter a measured row.
WIDE_FILL_RATES = {
    ("wide_dist", 1024): 117_330,
    ("wide_dist", 4096): 100_000,
    ("wide_dist", 16384): 60_000,
    ("wide_native", 1024):
        paper_campaign.PARALLEL_FILL_RATES[("native", 1024)],
    ("wide_native", 4096): 265_251,
    ("wide_native", 16384): 74_411,
}
WIDE_RESERVATION_HOURS = {"wide_dist": 3.5, "wide_native": 2}
WIDE_RESERVATION_MAX_HOURS = {"wide_dist": 4, "wide_native": 3}
PLAN_CELL_OVERHEAD_SECONDS = 20
PLAN_GROUP_OVERHEAD_SECONDS = 190
PLAN_FLEET_OVERHEAD_SECONDS = 45 * 60
# The reviewed drop order of the fit-73 plan.
DROPS = (
    ("native-16k", "drop the 16 KiB native fill"),
    ("dist-4k-off", "drop the 4 KiB pack-OFF distributed fill"),
    ("c1", "drop every c1 read row"),
)
# Operational drops outside the fit order: when the rehearsal measures a pack
# fill rate that projects the distributed window above its reservation, the
# 16 KiB distributed fill is dropped before launch. A window trimmed to the
# 1 KiB fill for the remaining budget also drops the 4 KiB fill and the mix50
# workload, which its two-hour reservation cannot carry.
EXTRA_DROPS = {"dist-16k": "drop the 16 KiB pack-ON distributed fill",
               "dist-4k": "drop the 4 KiB pack-ON distributed fill",
               "mix50": "drop the mix50 workload"}

FLEETS = (
    {"key": "dist", "selection": DIST, "hosts": 6, "owners": 5,
     "machine": "z4m-highmem-16", "local_ssds": 1, "native": False,
     "backend": "tidehunter_nvme_rdma", "client_backend": "dist",
     "mode": "standard-with-live-nvmeof", "group": "PPD",
     "fills": ((PACK, 1024), (PACK, 4096), (PACK, 16384), (OFF, 4096)),
     "window": 1,
     "host_setup": {"owner_page_cache_bytes": paper_campaign.PARALLEL_OWNER_CACHE_BYTES,
                    "coordinator_page_cache_bytes":
                        paper_campaign.PARALLEL_COORDINATOR_CACHE_BYTES,
                    "twin_page_cache_bytes": None}},
    {"key": "native", "selection": NATIVE, "hosts": 1, "owners": 0,
     "machine": "z4m-highmem-16", "local_ssds": 1, "native": True,
     "backend": "native", "client_backend": "thdb",
     "mode": cloud_campaign.NATIVE_TWIN_MODE, "group": "PPN",
     "fills": ((OFF, 4096), (OFF, 16384)),
     "window": 2,
     "host_setup": {"owner_page_cache_bytes": None,
                    "coordinator_page_cache_bytes": None,
                    "twin_page_cache_bytes": paper_campaign.PARALLEL_NATIVE_CACHE_BYTES}},
    {"key": "rehearsal", "selection": REHEARSAL, "hosts": REHEARSAL_HOSTS, "owners": 1,
     "machine": "z4m-highmem-16", "local_ssds": 1, "native": False,
     "backend": "tidehunter_nvme_rdma", "client_backend": "dist",
     "mode": "standard-with-live-nvmeof", "group": "PPREH",
     "fills": (), "window": 0,
     "host_setup": {"owner_page_cache_bytes": None,
                    "coordinator_page_cache_bytes": None,
                    "twin_page_cache_bytes": None}},
)
WIDE_FILLS = ((PACK, 1024), (PACK, 4096), (PACK, 16384))
WIDE_NATIVE_FILLS = ((OFF, 1024), (OFF, 4096), (OFF, 16384))
# The parallel-pack-wide set: three pack-ON fills distributed and the same
# three fills native (packing OFF, native layout). No pack-OFF distributed
# fill and no coordinator-cache-off rows.
WIDE_FLEETS = (
    {"key": "wide_dist", "kind": "dist", "label": "wide-dist",
     "selection": WIDE_DIST, "hosts": 6, "owners": 5,
     "machine": "z4m-highmem-16", "local_ssds": 1, "native": False,
     "backend": "tidehunter_nvme_rdma", "client_backend": "dist",
     "mode": "standard-with-live-nvmeof", "group": "PPWD",
     "fills": WIDE_FILLS, "window": 1, "wide": True,
     "host_setup": {"owner_page_cache_bytes": paper_campaign.PARALLEL_OWNER_CACHE_BYTES,
                    "coordinator_page_cache_bytes":
                        paper_campaign.PARALLEL_COORDINATOR_CACHE_BYTES,
                    "twin_page_cache_bytes": None}},
    {"key": "wide_native", "kind": "native", "label": "wide-native",
     "selection": WIDE_NATIVE, "hosts": 1, "owners": 0,
     "machine": "z4m-highmem-16", "local_ssds": 1, "native": True,
     "backend": "native", "client_backend": "thdb",
     "mode": cloud_campaign.NATIVE_TWIN_MODE, "group": "PPWN",
     "fills": WIDE_NATIVE_FILLS, "window": 2, "wide": True,
     "host_setup": {"owner_page_cache_bytes": None,
                    "coordinator_page_cache_bytes": None,
                    "twin_page_cache_bytes": paper_campaign.PARALLEL_NATIVE_CACHE_BYTES}},
)
FLEET_BY_KEY = {fleet["key"]: fleet for fleet in FLEETS + WIDE_FLEETS}
FLEET_BY_SELECTION = {fleet["selection"]: fleet for fleet in FLEETS + WIDE_FLEETS}
LAUNCH_ORDER = ("dist", "native")


def _drop_names(drops):
    """The drop names of a plan drop set (pairs or bare names)."""
    return tuple(item[0] if isinstance(item, tuple) else item for item in drops)


def _drops_key(drops):
    return _drop_names(drops)


def reviewed_drop_sets():
    """Every drop set the plan can emit, as reviewed names.

    The plan takes any subset of the operational drops and a prefix of the
    fit order; a guest cell may therefore be the trimmed cell of a window.
    """
    forced = tuple(EXTRA_DROPS)
    sets = []
    for mask in range(1 << len(forced)):
        chosen = tuple(name for index, name in enumerate(forced)
                       if mask >> index & 1)
        for count in range(len(DROPS) + 1):
            drops = chosen + tuple(name for name, _ in DROPS[:count]
                                   if name not in chosen)
            sets.append(drops)
    return tuple(dict.fromkeys(sets))


def _fills(fleet, drops):
    """The fills of one fleet after the drop order."""
    drops = _drop_names(drops)
    fills = list(fleet["fills"])
    if "native-16k" in drops and fleet["key"] == "native":
        fills = [fill for fill in fills if fill[1] != 16384]
    if "dist-4k-off" in drops and fleet["key"] == "dist":
        fills = [fill for fill in fills if not (fill[0] == OFF and fill[1] == 4096)]
    if "dist-16k" in drops and fleet["key"] == "dist":
        fills = [fill for fill in fills if not (fill[0] == PACK and fill[1] == 16384)]
    if "dist-4k" in drops and fleet["key"] == "dist":
        fills = [fill for fill in fills if not (fill[0] == PACK and fill[1] == 4096)]
    return fills


def _workloads(drops):
    drops = _drop_names(drops)
    workloads = paper_campaign.parallel_pack_workloads()
    if "c1" in drops:
        # The c1 row is the one-caller read; read-c16 and read-c64 share the
        # prefix and stay.
        workloads = [workload for workload in workloads
                     if workload["name"] != "read-c1"]
    if "mix50" in drops:
        workloads = [workload for workload in workloads
                     if not workload["name"].startswith("mix50")]
    return workloads


# The trimmed 1 KiB distributed window: one pack fill at the measured rate fits
# a two-hour reservation, so the review prices it at two hours, not 2.5.
TRIM_FILLS = ((PACK, 1024),)
TRIM_RESERVATION_HOURS = 2


def _fill_rate(fleet, value_size):
    if fleet.get("wide"):
        return WIDE_FILL_RATES[(fleet["key"], value_size)]
    return PACK_FILL_RATES[(fleet["key"], value_size)]


def _fleet_workloads(fleet, drops):
    if fleet.get("wide"):
        return paper_campaign.parallel_pack_wide_workloads()
    return _workloads(drops)


def _wide_reservation_hours(fleet):
    seconds = (_workload_seconds(fleet, ())
               + PLAN_FLEET_OVERHEAD_SECONDS)
    hours = WIDE_RESERVATION_HOURS[fleet["key"]]
    limit = WIDE_RESERVATION_MAX_HOURS[fleet["key"]]
    if hours > limit or seconds > hours * 3600:
        raise ValueError(
            f"{fleet['key']} parallel-pack-wide window does not fit its "
            f"{hours} h reservation at the planning fill rates")
    return hours


def _hours(fleet, drops):
    """The reservation of one window after its drop set."""
    if fleet.get("wide"):
        return _wide_reservation_hours(fleet)
    if fleet["key"] == "rehearsal":
        return REHEARSAL_HOURS
    if fleet["key"] == "dist" and tuple(_fills(fleet, drops)) == TRIM_FILLS:
        return TRIM_RESERVATION_HOURS
    return RESERVATION_HOURS


def _case_jobs(fleet, drops):
    drops = _drops_key(drops)
    if fleet.get("wide") and drops:
        raise ValueError("the parallel-pack-wide set has no drop order")
    jobs = []
    for packing, value_size in _fills(fleet, drops):
        label = f"paper-{fleet.get('label', fleet['key'])}-{value_size}-{packing}"
        cache_off = (not fleet.get("wide") and fleet["key"] == "dist"
                     and packing == PACK and value_size == 1024)
        jobs.append(paper_campaign.parallel_job(
            fleet["selection"], fleet.get("kind", fleet["key"]),
            backend=fleet["backend"],
            value_size=value_size, client_backend=fleet["client_backend"],
            group=fleet["group"], label=label,
            workloads=_fleet_workloads(fleet, drops),
            cache_off_workloads=(paper_campaign.parallel_pack_cache_off_workloads()
                                 if cache_off else ()),
            cache_off_after=2 if cache_off else None,
            frame_packing=packing,
            fill_rate=_fill_rate(fleet, value_size),
            fair_question="parallel-pack"))
    return jobs


_CACHE = {}


def fleet_cells(selection, drops=()):
    """The exact ordered cases of one parallel-pack selection."""
    fleet = FLEET_BY_SELECTION.get(selection)
    if fleet is None:
        raise ValueError("not a parallel-pack selection: " + str(selection))
    key = (selection, _drops_key(drops))
    if key not in _CACHE:
        if fleet["key"] == "rehearsal":
            jobs = paper_campaign.parallel_rehearsal_jobs(
                selection, frame_packing=PACK)
        else:
            jobs = _case_jobs(fleet, drops)
        ids = [job["case_id"] for job in jobs]
        if len(ids) != len(set(ids)):
            raise ValueError("duplicate parallel-pack case ID")
        _CACHE[key] = jobs
    return [dict(job) for job in _CACHE[key]]


def matrix(include_pack=True):
    """Every parallel-pack case, full set, in the plan's window order."""
    jobs = []
    for fleet in FLEETS:
        jobs.extend(fleet_cells(fleet["selection"]))
    return jobs


def wide_matrix(include_pack=True):
    """Every parallel-pack-wide case, full set, in launch order."""
    jobs = []
    for fleet in WIDE_FLEETS:
        jobs.extend(fleet_cells(fleet["selection"]))
    return jobs


def _matrix_digest(selection, drops=()):
    return fair_campaign._canonical(fleet_cells(selection, drops))


def cloud_spec(selection, drops=()):
    """The exact reviewed specification of one parallel-pack window."""
    fleet = FLEET_BY_SELECTION.get(selection)
    if fleet is None:
        raise ValueError("not a parallel-pack selection: " + str(selection))
    cells = fleet_cells(selection, drops)
    hours = _hours(fleet, drops)
    spec = {
        "schema_version": 1, "suite": "kv",
        "mode": fleet["mode"],
        "selection": selection,
        "matrix_sha256": _matrix_digest(selection, drops),
        "drops": list(_drop_names(drops)),
        "job_count": len(cells), "max_cases": len(cells),
        "seed": 1775, "repeats": 1,
        "backends": [fleet["backend"]],
        "keys": 4096, "direct_control_arm": True,
        "machine_type": fleet["machine"],
        "case_deadline_seconds": 1200 if fleet["key"] == "rehearsal" else 7200,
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
    caps = [value for key, value in fleet["host_setup"].items()
            if key.endswith("_page_cache_bytes") and value]
    if caps:
        spec["fleet_memory_mib"] = (max(caps) + 4 * fair_campaign.GIB) // (1024 ** 2)
    if fleet["native"]:
        spec["topology"] = cloud_campaign.NATIVE_TWIN_TOPOLOGY
        spec["native_twin"] = {
            "native_wal_geometry": cloud_campaign.NATIVE_TWIN_WAL_GEOMETRY}
    return spec


def admit_spec(spec, drops=None):
    """Admit one exact reviewed parallel-pack window and return its cases.

    The applied drop set is part of the spec, so a dropped window admits only
    its own cells.
    """
    if not isinstance(spec, dict) or spec.get("selection") not in FLEET_BY_SELECTION:
        raise ValueError("parallel-pack window specification required")
    selection = spec["selection"]
    if drops is None:
        drops = tuple((name, "") for name in spec.get("drops", ()))
    base = cloud_spec(selection, drops)
    expected = {**base, "hard_deadline_seconds": base["reservation_hours"] * 3600}
    if json.dumps(spec, sort_keys=True, separators=(",", ":")) != json.dumps(
            expected, sort_keys=True, separators=(",", ":")):
        raise ValueError("an exact reviewed parallel-pack fleet specification is required")
    cells = fleet_cells(selection, drops)
    if (len(cells) != spec["job_count"]
            or _matrix_digest(selection, drops) != spec["matrix_sha256"]):
        raise ValueError("parallel-pack fleet matrix differs from the reviewed specification")
    return cells


def _workload_seconds(fleet, drops):
    seconds = 0
    workloads = _fleet_workloads(fleet, drops)
    cache_off = paper_campaign.parallel_pack_cache_off_workloads()
    for packing, value_size in _fills(fleet, drops):
        entries = paper_campaign.parallel_entries(value_size)
        seconds += entries / _fill_rate(fleet, value_size)
        seconds += PLAN_GROUP_OVERHEAD_SECONDS
        seconds += len(workloads) * (
            paper_campaign.PARALLEL_MEASUREMENT_SECONDS + PLAN_CELL_OVERHEAD_SECONDS)
        if (not fleet.get("wide") and fleet["key"] == "dist"
                and packing == PACK and value_size == 1024):
            seconds += len(cache_off) * (
                paper_campaign.PARALLEL_MEASUREMENT_SECONDS + PLAN_CELL_OVERHEAD_SECONDS)
    return seconds


def _workload_count(fleet, drops):
    count = sum(len(_fleet_workloads(fleet, drops))
                for _ in _fills(fleet, drops))
    if not fleet.get("wide") and fleet["key"] == "dist" and any(
            packing == PACK and value_size == 1024
            for packing, value_size in _fills(fleet, drops)):
        count += len(paper_campaign.parallel_pack_cache_off_workloads())
    return count


def _window(fleet, drops):
    cells = fleet_cells(fleet["selection"], drops)
    rehearsal = fleet["key"] == "rehearsal"
    modeled = (parallel_campaign.PLAN_REHEARSAL_SECONDS if rehearsal
               else _workload_seconds(fleet, drops))
    hours = _hours(fleet, drops)
    spec = {**cloud_spec(fleet["selection"], drops),
            "reservation_hours": hours,
            "hard_deadline_seconds": hours * 3600}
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
        "workloads": 0 if rehearsal else _workload_count(fleet, drops),
        "host_setup": spec["host_setup"],
        "modeled_seconds": modeled,
        "modeled_hours": modeled / 3600,
        "modeled_hours_with_overhead":
            (modeled if rehearsal else modeled + PLAN_FLEET_OVERHEAD_SECONDS) / 3600,
        "host_hours": fleet["hosts"] * hours,
        "spec": spec,
    }
    if rehearsal:
        window["rehearsal"] = True
    elif modeled + PLAN_FLEET_OVERHEAD_SECONDS > hours * 3600:
        raise ValueError(
            f"{fleet['key']} parallel-pack window does not fit its "
            f"{hours} h reservation at the planning fill rates")
    return window


def dry_run(spec, drops=()):
    """Plan one parallel-pack window without a cloud client."""
    fleet = FLEET_BY_SELECTION.get(spec.get("selection") if isinstance(spec, dict) else None)
    if fleet is None:
        raise ValueError("a parallel-pack window specification is required")
    cells = fleet_cells(fleet["selection"], drops)
    window = _window(fleet, drops)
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


def _build(drops, *, value, spent_cents):
    campaign = fair_campaign.fair_budget_document(value)["campaign"]
    planned, spent = [], spent_cents
    rehearsal = _window(FLEET_BY_KEY["rehearsal"], drops)
    rehearsal["launch_rank"] = 0
    decision = parallel_campaign.admit_window(
        rehearsal, spent_cents=spent, value=value)
    rehearsal["launchable"] = "error" not in decision
    rehearsal["budget"] = decision
    spent += decision["estimated_cents"]
    planned.append(rehearsal)
    for rank, key in enumerate(LAUNCH_ORDER, start=1):
        window = _window(FLEET_BY_KEY[key], drops)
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
        "profile": "parallel-pack",
        "fill_rate_basis": (
            "1 KiB distributed is the measured parallel fill; the 4 KiB and "
            "16 KiB rates are planning bounds. The rehearsal records the real "
            "pack fill rate before window 1."),
        "unmeasured_fill_rates": [
            [kind, value] for (kind, value) in PACK_FILL_RATES
            if (kind, value) != ("dist", 1024)],
        "applied_drops": list(_drop_names(drops)),
        "drop_notes": {name: note for name, note in drops
                       if name in _drop_names(drops)},
        "windows": planned,
        "cells": sum(row["workloads"] for row in planned),
        "harness_cases": sum(row["case_count"] for row in planned),
        "rehearsal_cases": sum(row["case_count"] for row in planned
                               if row.get("rehearsal")),
        "launchable_windows": len(launchable),
        "launchable_cells": sum(row["workloads"] for row in launchable),
        "total_host_hours": sum(row["host_hours"] for row in launchable),
        "total_ceiling_cents": total_ceiling,
        "total_ceiling_usd": total_ceiling / 100,
        "admitted_ceiling_cents": sum(row["budget"]["ceiling_cents"] for row in launchable),
        "admitted_ceiling_usd": sum(row["budget"]["ceiling_cents"] for row in launchable) / 100,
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
        "image_receipt": {"minted_by": next(
            (row["fleet"] for row in launchable if row["rehearsal"]),
            next((row["fleet"] for row in launchable if not row["native"]), None)),
            "pinned_by": [row["fleet"] for row in launchable if row["native"]]},
        "first_refused_window": next(
            ({"window": row["window"], "fleet": row["fleet"],
              "error": row["budget"].get("error")}
             for row in planned if not row["launchable"]), None),
    }


def plan(*, value=None, spent_cents=0, forced_drops=()):
    """The parallel-pack windows, priced and admitted in launch order.

    The full set is priced first. When it does not fit the remaining budget or
    one window does not fit its reservation, the reviewed drop order is applied
    one rank at a time and the first fitting set is returned. Every drop lands
    in `applied_drops`, so a plan can never hide one.
    """
    # A forced name is an operational drop or a drop of the fit order (an
    # emitted spec records both); any other name is refused.
    reasons = {**dict(DROPS), **EXTRA_DROPS}
    unknown = [name for name in forced_drops if name not in reasons]
    if unknown:
        raise ValueError("unreviewed parallel-pack drop: " + ", ".join(unknown))
    forced = tuple((name, reasons[name]) for name in dict.fromkeys(forced_drops))
    errors = []
    for count in range(len(DROPS) + 1):
        drops = forced + tuple(drop for drop in DROPS[:count]
                               if drop[0] not in forced_drops)
        try:
            document = _build(drops, value=value, spent_cents=spent_cents)
        except ValueError as exc:
            errors.append({"drops": [name for name, _ in drops], "error": str(exc)})
            continue
        if document["budget"]["fits"] and document["launchable_windows"] == len(
                document["windows"]):
            document["dropped_for_fit"] = bool(count)
            document["fit_errors"] = errors
            return document
        errors.append({"drops": [name for name, _ in drops],
                       "error": document.get("first_refused_window", {}).get("error")
                       or "the set does not fit the budget"})
    raise ValueError("no parallel-pack drop set fits: " + json.dumps(errors))


def wide_plan(*, value=None, spent_cents=0):
    """The parallel-pack-wide windows, priced and admitted in launch order.

    The set has no drop order: the distributed window runs first, then the
    native window. Each window's reservation hours come from the plan model
    (fleet overhead, fills and measured rows), within its reviewed maximum.
    """
    campaign = fair_campaign.fair_budget_document(value)["campaign"]
    planned, spent = [], spent_cents
    for rank, fleet in enumerate(WIDE_FLEETS, start=1):
        window = _window(fleet, ())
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
        "profile": "parallel-pack-wide",
        "fill_rate_basis": (
            "Wide set planning rates: dist 1 KiB 117,330/s (measured, trim2); "
            "dist 4 KiB 100,000/s and 16 KiB 60,000/s planning bounds; native "
            "1 KiB 739,922/s (reviewed PARALLEL_FILL_RATES); native 4 KiB "
            "265,251/s and 16 KiB 74,411/s (measured, pack set 3). Planning "
            "values only; they never enter a measured row."),
        "fill_rates": [
            {"fleet": key, "value_size": value_size, "entries_per_second": rate}
            for (key, value_size), rate in WIDE_FILL_RATES.items()],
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
        "image_receipt": {"minted_by": WIDE_DIST,
                          "pinned_by": [WIDE_NATIVE]},
        "first_refused_window": next(
            ({"window": row["window"], "fleet": row["fleet"],
              "error": row["budget"].get("error")}
             for row in planned if not row["launchable"]), None),
    }


def format_plan(document):
    """Text report: every fleet, window, workload count and ceiling."""
    drops = document.get("applied_drops") or []
    profile = document.get("profile", "parallel-pack")
    lines = [f"{profile} campaign plan: {document['cells']} cells "
             f"({document['harness_cases']} harness cases), "
             f"{document['launchable_windows']} windows, "
             f"ceiling USD {document['total_ceiling_usd']:.2f}, "
             f"estimate USD {document['estimated_usd']:.2f}"
             + (", drops: " + ", ".join(drops) if drops else ""), ""]
    for row in document["windows"]:
        usd = row["budget"].get("ceiling_cents", 0) / 100
        estimate = row["budget"].get("estimated_cents", 0) / 100
        lines.append(
            f"window {row['window']} (launch {row['launch_rank']}) {row['fleet']}: "
            f"{row['hosts']} x {row['machine']} "
            f"({row['owners']} owners, {row['local_ssds']} SSD/host), "
            f"reserve {row['reservation_hours']} h, modeled "
            f"{row['modeled_hours_with_overhead']:.2f} h, "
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
