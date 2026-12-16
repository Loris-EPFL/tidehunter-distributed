"""Parallel-regime fair windows: three fleets over one 360 GB dataset.

The profile `parallel` (PARALLEL-PLAN sections 1-5) runs the same paper client,
the same callers and the same dataset on three fleets:

  window 1  coordinator + 5 owners, six z4m-highmem-16 hosts, distributed
  window 2  one z4m-highmem-16 host, native
  window 3  one z4m-highmem-48 host, native, dataset fully resident

One harness case per (backend, value size): a fill, an optional
`--measure-open` reopen probe, then the measured workloads with `--reuse`.
Window 2 adds the eight native Sui replay cells. The launcher keeps the
reviewed route: `fair_campaign.cloud_spec`/`admit_spec` delegate here, and
`cloud_campaign.make_focused_matrix` resolves the selections to these cells.

Cells are workloads for the plan (23 / 31 / 23, 77 total); harness cases are
the controller's case list (2 / 10 / 2, 14 total). Both counts are reported so
the plan row and the controller matrix cannot be confused.
"""
import hashlib
import json

import cloud_campaign
import replay_review
import fair_campaign
import paper_campaign

DIST = "fair_parallel_dist"
NATIVE = "fair_parallel_native"
NATIVE48 = "fair_parallel_native48"
REHEARSAL = "fair_parallel_rehearsal"
SELECTIONS = (DIST, NATIVE, NATIVE48, REHEARSAL)

RESERVATION_HOURS = 4
# The cheap distributed rehearsal before window 1: two hosts, one hour.
REHEARSAL_HOURS = 1
REHEARSAL_HOSTS = 2
# Modeled cases (open/fill/reuse x3 + digest pair) plus a 15 min setup.
PLAN_REHEARSAL_SECONDS = 1500
PLAN_CELL_OVERHEAD_SECONDS = 20      # slot gate per workload
PLAN_GROUP_OVERHEAD_SECONDS = 190    # reopen plus process start per (backend, size)
PLAN_REPLAY_SECONDS = 200            # native replay cell
PLAN_FLEET_OVERHEAD_SECONDS = 45 * 60
# Measured per-workload spans at a 180 s window, scaled to the 60 s measured
# window of this campaign (PARALLEL-PLAN section 4). They bound the plan; they
# never enter a measured row.
# Reviewed workload counts of the plan table (section 4.1), keyed by the drop
# ranks applied: 23 cells per paper window, 31 with the eight native replay
# cells; each dropped rank removes its cells from all three windows.
PLAN_WORKLOADS = {
    (): {"dist": 27, "native": 31, "native48": 23},
    (1,): {"dist": 26, "native": 30, "native48": 22},
    (1, 2): {"dist": 25, "native": 29, "native48": 21},
    (1, 2, 3): {"dist": 21, "native": 25, "native48": 17},
}
PLAN_WORKLOAD_SECONDS = {
    ("dist", "read"): 246, ("dist", "mix50"): 306, ("dist", "write"): 306,
    ("native", "read"): 279, ("native", "mix50"): 339, ("native", "write"): 339,
    ("native48", "read"): 279, ("native48", "mix50"): 339,
    ("native48", "write"): 339,
}

FLEETS = (
    {"key": "dist", "selection": DIST, "hosts": 6, "owners": 5,
     "machine": "z4m-highmem-16", "local_ssds": 1, "native": False,
     "backend": "tidehunter_nvme_rdma", "client_backend": "dist",
     "mode": "standard-with-live-nvmeof", "group": "PARD",
     "value_sizes": paper_campaign.PARALLEL_VALUE_SIZES,
     "replays": ((4, 8), (4, 64), (16, 8), (16, 64)), "window": 1,
     "host_setup": {"owner_page_cache_bytes": paper_campaign.PARALLEL_OWNER_CACHE_BYTES,
                    "coordinator_page_cache_bytes":
                        paper_campaign.PARALLEL_COORDINATOR_CACHE_BYTES,
                    "twin_page_cache_bytes": None}},
    {"key": "native", "selection": NATIVE, "hosts": 1, "owners": 0,
     "machine": "z4m-highmem-16", "local_ssds": 1, "native": True,
     "backend": "native", "client_backend": "thdb",
     "mode": cloud_campaign.NATIVE_TWIN_MODE, "group": "PARN",
     "value_sizes": paper_campaign.PARALLEL_VALUE_SIZES,
     "replays": ((4, 8), (4, 16), (4, 32), (4, 64),
                 (16, 8), (16, 16), (16, 32), (16, 64)),
     "window": 2,
     "host_setup": {"owner_page_cache_bytes": None,
                    "coordinator_page_cache_bytes": None,
                    "twin_page_cache_bytes": paper_campaign.PARALLEL_NATIVE_CACHE_BYTES}},
    {"key": "rehearsal", "selection": REHEARSAL, "hosts": 2, "owners": 1,
     "machine": "z4m-highmem-16", "local_ssds": 1, "native": False,
     "backend": "tidehunter_nvme_rdma", "client_backend": "dist",
     "mode": "standard-with-live-nvmeof", "group": "PARREH",
     "value_sizes": (), "replays": (), "window": 0,
     "host_setup": {"owner_page_cache_bytes": None,
                    "coordinator_page_cache_bytes": None,
                    "twin_page_cache_bytes": None}},
    {"key": "native48", "selection": NATIVE48, "hosts": 1, "owners": 0,
     "machine": "z4m-highmem-48", "local_ssds": 3, "native": True,
     "backend": "native", "client_backend": "thdb",
     "mode": cloud_campaign.NATIVE_TWIN_MODE, "group": "PARN48",
     "value_sizes": paper_campaign.PARALLEL_VALUE_SIZES,
     "replays": (), "window": 3,
     "host_setup": {"owner_page_cache_bytes": None,
                    "coordinator_page_cache_bytes": None,
                    "twin_page_cache_bytes":
                        paper_campaign.PARALLEL_NATIVE48_CACHE_BYTES}},
)
FLEET_BY_KEY = {fleet["key"]: fleet for fleet in FLEETS}
FLEET_BY_SELECTION = {fleet["selection"]: fleet for fleet in FLEETS}
# Launch order of PARALLEL-PLAN section 9: the distributed window mints the
# package receipt; window 3 starts before window 2 because its gate is the
# tightest. The plan numbers the windows 1, 2, 3.
LAUNCH_ORDER = ("dist", "native48", "native")


def _replay_job(fleet, depth, callers):
    """One Sui replay cell: 6,144 repetitions, native or distributed (H5)."""
    native = fleet["backend"] == "native"
    job = {
        "case_kind": "mainnet_replay",
        # The replay fixture is tiny; the small geometry keeps its WAL files
        # bounded on the guest local SSD.
        "native_wal_geometry": "small",
        "checkpoint_pipeline_depth": depth,
        "concurrency": callers,
        "caller_dispatch": True,
        "client_shards": 1,
        "measurement_operations": 1,
        "warmup_operations": 0,
        "measurement_seconds": 0,
        "warmup_seconds": 0,
        "repetitions": fair_campaign.CONCURRENT_REPLAY_REPETITIONS,
        "replay_node_db_id": 0,
        "measurement_sizing": {"case_deadline_seconds": 600},
        "cohort": "q6",
        "keys": 4096,
        "value_size": 1024,
        "distribution": "uniform",
        "mix": cloud_campaign.mix(read=100),
        "batch_size": 32,
        "offered_ops_per_second": None,
        "coordinator_cache_bytes": 0,
        "value_cache_size": 0,
        "drop_os_caches": False,
        "repeat": 0,
        "device_counters": True,
        "thread_cpu_sampling": True,
        "fair_question": "parallel",
        "fair_label": f"replay-k{depth}-c{callers}",
        "fair_role": "source",
        "fair_family": fleet["key"],
        "fair_replay_cell_seconds": PLAN_REPLAY_SECONDS,
    }
    if native:
        job.update(
            backend="native", native_durability="page_cache",
            minimum_measurement_seconds=
                fair_campaign.CONCURRENT_REPLAY_NATIVE_SECONDS,
            replay_source_minimum_seconds=
                fair_campaign.CONCURRENT_REPLAY_DISTRIBUTED_SECONDS)
        prefix = "PARRS"
    else:
        job.update(
            backend=fleet["backend"], owner_count=fleet["owners"],
            durability_tier=fair_campaign.DURABILITY_TIER,
            history_persistence="wal_replay",
            nvmeof_route="live", nvmeof_target="kernel",
            minimum_measurement_seconds=
                fair_campaign.CONCURRENT_REPLAY_DISTRIBUTED_SECONDS)
        prefix = "PARRD"
    return cloud_campaign._clone_job(
        [], fleet["selection"], job, prefix,
        case_label=f"replay-k{depth}-c{callers}",
        profile=f"{fleet['selection']}-replay-k{depth}-c{callers}-r0",
        repeat=0)


def _paper_jobs(fleet):
    """One paper harness case per value size, in plan order."""
    jobs = []
    for value_size in fleet["value_sizes"]:
        jobs.append(paper_campaign.parallel_job(
            fleet["selection"], fleet["key"], backend=fleet["backend"],
            value_size=value_size, client_backend=fleet["client_backend"],
            group=fleet["group"],
            label=f"paper-{fleet['key']}-{value_size}"))
    return jobs


_CACHE = {}


def fleet_cells(selection):
    """The exact ordered cases of one parallel selection."""
    fleet = FLEET_BY_SELECTION.get(selection)
    if fleet is None:
        raise ValueError("not a parallel selection: " + str(selection))
    ranks = tuple(sorted(paper_campaign.PARALLEL_DROPPED_RANKS))
    key = (selection, ranks)
    if key not in _CACHE:
        if fleet["key"] == "rehearsal":
            jobs = paper_campaign.parallel_rehearsal_jobs(selection)
        else:
            jobs = _paper_jobs(fleet)
            jobs.extend(_replay_job(fleet, depth, callers)
                        for depth, callers in fleet["replays"])
        ids = [job["case_id"] for job in jobs]
        if len(ids) != len(set(ids)):
            raise ValueError("duplicate parallel case ID")
        _CACHE[key] = jobs
    return [dict(job) for job in _CACHE[key]]


def matrix(include_pack=True):
    """Every parallel case, in the plan's window order (1, 2, 3)."""
    jobs = []
    for fleet in FLEETS:
        jobs.extend(fleet_cells(fleet["selection"]))
    return jobs


def _matrix_digest(selection):
    return fair_campaign._canonical(fleet_cells(selection))


def cloud_spec(selection):
    """The exact reviewed specification of one parallel window."""
    fleet = FLEET_BY_SELECTION.get(selection)
    if fleet is None:
        raise ValueError("not a parallel selection: " + str(selection))
    cells = fleet_cells(selection)
    hours = REHEARSAL_HOURS if fleet["key"] == "rehearsal" else RESERVATION_HOURS
    spec = {
        "schema_version": 1, "suite": "kv",
        "mode": fleet["mode"],
        "selection": selection,
        "matrix_sha256": _matrix_digest(selection),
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
        # The controller's MemoryMax must admit the page-cache reservation plus
        # the 4 GiB the plan keeps outside it for anonymous memory.
        spec["fleet_memory_mib"] = (max(caps) + 4 * fair_campaign.GIB) // (1024 ** 2)
    if fleet["native"]:
        spec["topology"] = cloud_campaign.NATIVE_TWIN_TOPOLOGY
        spec["native_twin"] = {
            "native_wal_geometry": cloud_campaign.NATIVE_TWIN_WAL_GEOMETRY}
    replay = replay_review.policy(cells)
    if replay:
        spec["replay_memory"] = replay
    return spec


def admit_spec(spec):
    """Admit one exact reviewed parallel window and return its cases."""
    if not isinstance(spec, dict) or spec.get("selection") not in FLEET_BY_SELECTION:
        raise ValueError("parallel window specification required")
    selection = spec["selection"]
    base = cloud_spec(selection)
    expected = {**base, "hard_deadline_seconds": base["reservation_hours"] * 3600}
    if json.dumps(spec, sort_keys=True, separators=(",", ":")) != json.dumps(
            expected, sort_keys=True, separators=(",", ":")):
        raise ValueError("an exact reviewed parallel fleet specification is required")
    cells = fleet_cells(selection)
    if (len(cells) != spec["job_count"]
            or _matrix_digest(selection) != spec["matrix_sha256"]):
        raise ValueError("parallel fleet matrix differs from the reviewed specification")
    return cells


def _model(fleet):
    """Modeled seconds of one window: fills, cases and replays."""
    seconds = 0
    for value_size in fleet["value_sizes"]:
        entries = paper_campaign.parallel_entries(value_size)
        rate = paper_campaign.PARALLEL_FILL_RATES[(fleet["key"], value_size)]
        seconds += entries / rate
        seconds += PLAN_GROUP_OVERHEAD_SECONDS
        for workload in paper_campaign.parallel_workloads(value_size):
            seconds += PLAN_WORKLOAD_SECONDS[(fleet["key"], workload["kind"])]
            seconds += PLAN_CELL_OVERHEAD_SECONDS
    seconds += len(fleet["replays"]) * (PLAN_REPLAY_SECONDS + PLAN_CELL_OVERHEAD_SECONDS)
    return seconds


def _workload_count(fleet):
    return (sum(len(paper_campaign.parallel_workloads(size))
                for size in fleet["value_sizes"]) + len(fleet["replays"]))


def _rate(campaign, machine):
    """The reviewed nanodollars/h of one machine: the base rate unless a per-machine entry exists."""
    rates = campaign.get("machine_nanodollars_per_host_hour") or {}
    return rates.get(machine, campaign["nanodollars_per_host_hour"])


def _price_cents(seconds, hosts, machine, campaign):
    """Modeled compute cents: host-hours at the machine's reviewed rate."""
    numerator = _rate(campaign, machine) * hosts * int(round(seconds)) * 100
    denominator = 3600 * 10 ** 9
    return -(-numerator // denominator)


def quote(window):
    """The route's own ceiling quote of one window."""
    import manual_campaign
    duration, compute, ceiling = manual_campaign.reservation_quote(
        window["spec"], window["machine"])
    return {"duration_seconds": duration, "compute_cents": compute,
            "ceiling_cents": ceiling}


def estimated_cents(window, campaign):
    """The modeled spend of one window at its machine's reviewed price."""
    seconds = window["modeled_seconds"]
    if not window.get("rehearsal"):
        seconds += PLAN_FLEET_OVERHEAD_SECONDS
    return _price_cents(seconds, window["hosts"], window["machine"], campaign)


def _modeled_total(window):
    return window["modeled_seconds"] + PLAN_FLEET_OVERHEAD_SECONDS


def _window(fleet):
    cells = fleet_cells(fleet["selection"])
    rehearsal = fleet["key"] == "rehearsal"
    modeled = PLAN_REHEARSAL_SECONDS if rehearsal else _model(fleet)
    hours = REHEARSAL_HOURS if rehearsal else RESERVATION_HOURS
    spec = {**cloud_spec(fleet["selection"]),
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
        # A parallel window runs every reviewed case; nothing is skipped.
        "skip_case_ids": [],
        "case_count": len(cells),
        "workloads": 0 if rehearsal else _workload_count(fleet),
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
    else:
        ranks = tuple(sorted(paper_campaign.PARALLEL_DROPPED_RANKS))
        if _workload_count(fleet) != PLAN_WORKLOADS[ranks][fleet["key"]]:
            raise ValueError("a parallel window differs from its reviewed workload count")
        if modeled + PLAN_FLEET_OVERHEAD_SECONDS > hours * 3600:
            raise ValueError("a parallel window does not fit its reservation")
    return window


def admit_window(window, *, spent_cents=0, value=None):
    """Refuse a window that would cross the reviewed stop and cap."""
    campaign = fair_campaign.fair_budget_document(value)["campaign"]
    ceiling = quote(window)["ceiling_cents"]
    estimate = estimated_cents(window, campaign)
    cap = int(round(campaign["cap_usd"] * 100))
    stop = int(round(campaign["watch_stop_usd"] * 100))
    if spent_cents + estimate > stop:
        raise ValueError(
            f"fair campaign cap: ${spent_cents / 100:.2f} estimated + "
            f"${estimate / 100:.2f} window estimate exceeds the USD "
            f"{stop / 100:.2f} stop")
    if spent_cents + ceiling > stop:
        raise ValueError(
            f"fair campaign cap: ${spent_cents / 100:.2f} estimated + "
            f"${ceiling / 100:.2f} window ceiling exceeds the USD "
            f"{stop / 100:.2f} stop (cap ${cap / 100:.2f})")
    return {"spent_cents": spent_cents, "estimated_cents": estimate,
            "ceiling_cents": ceiling, "total_cents": spent_cents + estimate,
            "cap_cents": cap, "stop_cents": stop,
            "remaining_cents": stop - spent_cents - estimate}


def dry_run(spec):
    """Plan one parallel window without a cloud client (the route's dry run)."""
    fleet = FLEET_BY_SELECTION.get(spec.get("selection") if isinstance(spec, dict) else None)
    if fleet is None:
        raise ValueError("a parallel window specification is required")
    cells = fleet_cells(fleet["selection"])
    window = _window(fleet)
    quote_row = quote(window)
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
        "spare_minutes": round(RESERVATION_HOURS * 60 - minutes, 1),
        "fits_window": minutes <= RESERVATION_HOURS * 60,
        "campaign": admit_window(window, value=None),
    }


def plan(*, value=None, spent_cents=0):
    """The three parallel windows, priced and admitted in launch order."""
    campaign = fair_campaign.fair_budget_document(value)["campaign"]
    planned, spent = [], spent_cents
    rehearsal = _window(FLEET_BY_KEY["rehearsal"])
    rehearsal["launch_rank"] = 0
    rehearsal_decision = admit_window(rehearsal, spent_cents=spent, value=value)
    rehearsal["launchable"] = "error" not in rehearsal_decision
    rehearsal["budget"] = rehearsal_decision
    spent += rehearsal_decision["estimated_cents"]
    planned.append(rehearsal)
    for rank, key in enumerate(LAUNCH_ORDER, start=1):
        window = _window(FLEET_BY_KEY[key])
        try:
            decision = admit_window(window, spent_cents=spent, value=value)
        except ValueError as exc:
            decision = {"error": str(exc), "ceiling_cents": quote(window)["ceiling_cents"],
                        "spent_cents": spent,
                        "estimated_cents": estimated_cents(window, campaign)}
        window["launch_rank"] = rank
        window["launchable"] = "error" not in decision
        window["budget"] = decision
        spent += decision["estimated_cents"]
        planned.append(window)
    launchable = [row for row in planned if row["launchable"]]
    total_ceiling = sum(row["budget"]["ceiling_cents"] for row in planned)
    estimated = sum(row["budget"]["estimated_cents"] for row in planned)
    return {
        "profile": "parallel",
        "dropped_ranks": list(paper_campaign.PARALLEL_DROPPED_RANKS),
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


def format_plan(document):
    """Text report: every fleet, window, workload count and ceiling."""
    lines = [f"parallel campaign plan: {document['cells']} cells "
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
            f"{row['modeled_hours_with_overhead']:.2f} h"
            f"{'' if row.get('rehearsal') else ' (with fleet overhead)'}, "
            f"estimate ${estimate:.2f}, "
            f"ceiling ${usd:.2f}, {row['workloads']} cells in "
            f"{row['case_count']} cases")
        for case in row["cases"]:
            lines.append("  " + case)
        if not row["launchable"]:
            lines.append("  REFUSED: " + str(row["budget"].get("error")))
    lines += ["",
              f"budget: cap USD {document['budget']['cap_usd']:.2f}, "
              f"stop USD {document['budget']['stop_usd']:.2f}, "
              f"spent before USD {document['budget']['spent_before_usd']:.2f}, "
              f"fits={document['budget']['fits']}",
              "launch order: " + ", ".join(document["launch_order"])]
    return "\n".join(lines)
