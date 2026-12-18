#!/usr/bin/env python3
"""Explicit multi-host comparison inputs and raw-sample reports; never allocates AWS."""
import argparse
import csv
import copy
import functools
import hashlib
import ipaddress
import json
import math
import os
from pathlib import Path
import random
import statistics
import re
import struct
import uuid
import sys

import ack_contract
import analyze
from cloud_layout import OWNER_HOST_COUNTS, LOGICAL_OWNER_COUNTS
import local
import replay_memory
import resource_accounting
import q0_campaign
from q0_campaign import SELECTION as Q0_SELECTION

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from read_allowance import (DEFAULT_MAX_INLINE_READS_PER_LANE,
                            LIVE_READ_CACHE_CAPACITY, MAX_AUTO_READ_LANES,
                            MAX_COORDINATOR_READ_ALLOWANCE_BYTES, READ_PENDING_BYTES,
                            coordinator_read_allowance_bytes, live_inflight_bytes,
                            resolved_read_lanes)
from portable_transport import runtime_backend, transport_for_case, validate_transport, protocol_key, select_backends
from nvmeof import spdk_measurement

BACKENDS = ("native", "tikv", "cassandra", "foundationdb", "valkey_tcp", "garnet", "kvrocks")
PORTABLE_BACKENDS = {"valkey_rdma"}
NVME_BACKENDS = {"tidehunter_nvme_tcp", "tidehunter_nvme_rdma"}
TCP_CONTROL = "tidehunter_tcp"
OFI_CONTROL = "tidehunter_verbs_native"
CONTROL_TRANSPORTS = {name: transport_for_case(name) for name in (TCP_CONTROL, OFI_CONTROL)}
TRANSPORTS = {name: CONTROL_TRANSPORTS[TCP_CONTROL] for name in NVME_BACKENDS}
MIX_FIELDS = ("read", "put", "delete", "missing_read", "get_many", "put_batch")
# Owner acknowledgement tier of every Tidehunter case. `native` (the default: the native Tidehunter
# contract) acks after the page-cache write and matches only native `page_cache`; `synchronous`
# (the stricter option) waits for the covering WAL barrier and matches native `value_wal_barrier`
# and Valkey `appendfsync always`. Tiers are never mixed in a comparison.
DURABILITY_TIERS = ("native", "synchronous")
# Tier of a job, or of a generated standard matrix, that does not name one. Historical reviewed
# specs that were generated with the earlier synchronous default name `durability_tier:
# "synchronous"` explicitly, so their matrices are unchanged.
DEFAULT_DURABILITY_TIER = "native"
# A cold/device-served read row must spend at least this many device read
# operations per successful read (controller media qualification ratio rule).
COLD_DEVICE_READ_RATIO = 0.9
# Coordinator live-visibility mode and recovery contract of every Tidehunter case. `native`
# (the default) is single-host Tidehunter's contract: a write is visible when its own batch is
# inserted, with no cross-owner prefix wait, and recovery replays every CRC-valid owner WAL
# frame. `global_prefix` and `committed_witness` are opt-in arms; modes are never mixed in a
# comparison, and both are recorded in the case config and the run manifest.
VISIBILITY_MODES = ("native", "global_prefix")
RECOVERY_CONTRACTS = ("native", "committed_witness")
DEFAULT_VISIBILITY = "native"
DEFAULT_RECOVERY = "native"
NVMEOF_PATH_SELECTIONS = ("nvmeof_path_compact", "nvmeof_path_core", "nvmeof_path_fix", "nvmeof_first_put", "nvmeof_contracts", "nvmeof_contracts_crossing", "nvmeof_contracts_crossing2", "nvmeof_parallel_writes", "nvmeof_single_caller", "nvmeof_f6", "nvmeof_f6b", "nvmeof_f8", "nvmeof_f7_highmem32", "nvmeof_reads_geometry", "nvmeof_reads_geometry_rest", "nvmeof_reads_geometry_rest2")
REDRAIN_AB_SELECTION = "nvmeof_p16_redrain_ab"
CAMPAIGN_B_SELECTIONS = ("campaign_b_w1", "campaign_b_w2", "campaign_b_twin",
                         "campaign_b_w3", "campaign_b_w3_rehearsal",
                         "campaign_b_w4_k", "campaign_b_w4_k_rehearsal",
                         "campaign_b_w4_k_twin", "campaign_b_w4_k_twin_k3")
CAMPAIGN_B_ARM_P_OVERRIDES = {"parallel_publication": True, "leased_seal_mode": "work_conserving",
                              "publication_defer_finalize": True}
# The D arm is now explicit: the engine defaults to the P arm values
# (parallel publication, work-conserving seal, deferred finalize), so a D cell
# must name the earlier single-writer behaviour in its executed document.
CAMPAIGN_B_ARM_D_OVERRIDES = {"parallel_publication": False, "leased_seal_mode": "adaptive",
                              "publication_defer_finalize": False}
CAMPAIGN_B_REHEARSAL_SELECTION = "campaign_b_twin_rehearsal"
PAPER_SELECTIONS = ("campaign_b_w4_paper_native", "campaign_b_w4_paper_dist",
                    "campaign_b_w4_paper_rehearsal")


def is_parallel_selection(selection):
    """True for a parallel or parallel-pack fair window."""
    if not isinstance(selection, str):
        return False
    if selection.startswith("fair_parallelpack_"):
        import parallel_pack_campaign
        return selection in parallel_pack_campaign.SELECTIONS
    if selection.startswith("fair_device_ra_"):
        import device_ra_campaign
        return selection in device_ra_campaign.SELECTIONS
    if selection.startswith("fair_device_"):
        import device_tier_campaign
        return selection in device_tier_campaign.SELECTIONS
    if selection.startswith("fair_nextfleet_"):
        import next_fleet_campaign
        return selection in next_fleet_campaign.PAPER_SELECTIONS
    if not selection.startswith("fair_parallel_"):
        return False
    import parallel_campaign
    return selection in parallel_campaign.SELECTIONS


def requires_paper_client(selection):
    """True when a window runs the paper stress client and needs its binary."""
    return selection in PAPER_SELECTIONS or is_parallel_selection(selection)


CAMPAIGN_B_REHEARSAL_KEYS = 81_920
# Engine limits of the 320 GiB larger-than-memory dataset: a 352 GiB byte
# bound, 6 million keys and a one-hour case deadline.
CAMPAIGN_B_CASE_LIMITS = {"max_keys": 6_000_000, "max_bytes": 377_957_122_048, "deadline_seconds": 3600}
WRITE_ENGINE_ARCHIVE_LIMIT_BYTES = {
    "nvmeof_p13_write_engine": 12_874_071_655,
    REDRAIN_AB_SELECTION: 4_177_736_500,
    Q0_SELECTION: q0_campaign.ARCHIVE_LIMIT_BYTES,
}
WRITE_ENGINE_SELECTIONS = ("nvmeof_p9_write_engine", "nvmeof_p13_write_engine")
M3_SELECTIONS = ("nvmeof_m3_t1", "nvmeof_m3_t2_2", "nvmeof_m3_t2_5", "nvmeof_p9_small_put",
                 *WRITE_ENGINE_SELECTIONS, REDRAIN_AB_SELECTION, Q0_SELECTION)
M3_OWNER_ADMISSION_TIMEOUT_SECONDS = 95
M3_OWNER_ADMISSION_MARGIN_SECONDS = 5
NVMEOF_PATH_SELECTIONS += M3_SELECTIONS
TOOL_SELECTIONS = ("nvmeof_f9_tools",)
# The engine caps one live-NVMe boundary snapshot at MAX_ROUTES = MAX_FENCES = 1024
# (tidehunter/src/distributed/nvmeof/live_metrics.rs), so start plus end hold at most
# 2048 route entries. That is the harness's worst live-read geometry too: the 16 logical
# owners of LOGICAL_OWNER_COUNTS times MAX_AUTO_READ_LANES 16 times
# LIVE_READ_CACHE_CAPACITY 8 grants = 2048 entries. The failed 441,461-byte cell held
# 213 route entries, 2,073 bytes of file per entry; 2048 entries need 4.05 MiB. A fixed
# 8 MiB limit gives a 1.97x margin and stays below the 16 MiB monitor and 32 MiB
# controller JSON read bounds.
MEASUREMENT_READ_EVIDENCE_LIMIT_BYTES = 8 * 1024 * 1024
# Relocation is a compiled engine default, not a spec field: no reviewed cell
# requests a post-measurement pass. The native and owner value WALs both take
# `Config::default`; only the coordinator index has its own hybrid default.
RELOCATION_EVIDENCE = {
    "request": "none",
    "strategy": "WalBased",
    "max_reclaim_pct": 5,
    "index_min_occupancy_pct": 15,
    "stripe_bytes": 64 * 1024**3,
    "batch_bytes": "2 x fragment_bytes",
    "native_source": "tidehunter/src/config.rs",
    "distributed_source": "tidehunter/src/config.rs per owner; tidehunter/src/distributed/hybrid/config.rs for the coordinator index",
}



def owner_control_backend(job):
    if (job["backend"] == "tidehunter_nvme_rdma" and job.get("selection") in
            ("valkey_rdma_reads", *NVMEOF_PATH_SELECTIONS)):
        return OFI_CONTROL
    return TCP_CONTROL


READ_TIER_INDEPENDENT = "read-path-tier-independent"


def durability_tier(job):
    """Planned tier of a Tidehunter case; other backends have no owner tier."""
    if job["backend"] not in TRANSPORTS:
        return None
    tier = job.get("durability_tier", DEFAULT_DURABILITY_TIER)
    if tier not in DURABILITY_TIERS:
        raise ValueError("invalid durability_tier")
    return tier


def visibility_mode(job):
    """Planned live-visibility mode of a Tidehunter case; absent means native."""
    if job.get("backend") not in TRANSPORTS:
        return None
    mode = job.get("visibility", DEFAULT_VISIBILITY)
    if mode not in VISIBILITY_MODES:
        raise ValueError("invalid visibility")
    return mode


def recovery_contract(job):
    """Planned recovery contract of a Tidehunter case; absent means native."""
    if job.get("backend") not in TRANSPORTS:
        return None
    contract = job.get("recovery", DEFAULT_RECOVERY)
    if contract not in RECOVERY_CONTRACTS:
        raise ValueError("invalid recovery")
    return contract


def reported_durability_tier(job):
    """The tier a report names. A pure-read cell never touches the durability path,
    so its rows are labelled read-path-tier-independent instead of one tier."""
    if job.get("read_tier_independent") is True:
        return READ_TIER_INDEPENDENT
    return durability_tier(job)

def active_owner_count(job):
    count = job.get("owner_count", 5)
    if type(count) is not int or count not in LOGICAL_OWNER_COUNTS:
        raise ValueError("unsupported logical owner_count")
    if os.environ.get("TH_LOCAL_UNREVIEWED_CELLS") == "1" and count in (1, 2, 5):
        # Local single-host rehearsal only: the operator states that this cell
        # is not a reviewed fleet case (the paid-fleet guard is unchanged).
        return count
    if isinstance(job.get("selection"), str) and job["selection"].startswith("fair_"):
        # The fair matrix is its own review: the cached index pins the owner
        # count and every workload field without rebuilding the fleet per case.
        import fair_campaign
        fair_campaign.admit_reviewed_case(job)
        return count
    if count not in (1, 5) or job.get("selection") in WRITE_ENGINE_SELECTIONS:
        expected = _m3_cases().get(job.get("case_id"))
        if expected is None or not _focused_exact(job, expected):
            raise ValueError("multiple owners require an exact reviewed M3 case")
    if count == 1:
        if job.get("selection") not in FOCUSED_SELECTIONS:
            raise ValueError("one owner requires a reviewed leased campaign selection")
        expected = next((item for item in make_focused_matrix(job["selection"])
                         if item["case_id"] == job.get("case_id")), None)
        if expected is None or not _focused_exact(job, expected):
            raise ValueError("one owner requires an exact reviewed leased campaign case")
    return count


def active_partitions(job):
    return {str(index) for index in range(active_owner_count(job))}


# Owner hosts serve databases provisioned later, so their receipt names no database.
OWNER_RECEIPT_FIELDS = frozenset((
    "partition", "address", "launch_nonce", "pid", "boot_id", "started_unix_ns", "durability"))
# Archive single-database owners (launch `node`) also named their database.
ARCHIVE_OWNER_RECEIPT_FIELDS = OWNER_RECEIPT_FIELDS | {"database"}


def owner_launch_partition(launch):
    """Partition an owner launch serves: owner host (`host`) or archive single-database (`node`)."""
    return launch["partition"] if "host" in launch else launch["node"]["partition"]["partition"]


def owner_launch_config(launch):
    """Owner process settings (root, read and prewrite settings) of either launch schema."""
    return launch["host"] if "host" in launch else launch["node"]


def owner_launch_live(launch):
    """Owner hosts serve leased live databases only; archive owners only with a `live_target`."""
    return "host" in launch or launch["node"].get("live_target") is not None


def owner_receipt_path(launch):
    """The receipt an owner process publishes next to its ready marker, before the marker."""
    ready = Path(launch["ready_file"])
    if ready.suffix:
        raise ValueError("owner ready marker must have no extension")
    return ready.with_name(ready.name + ".durability.json")


def validate_owner_receipt(receipt, launch):
    """The receipt must name this exact owner and launch and carry an explicit tier."""
    if not isinstance(receipt, dict):
        raise ValueError("owner receipt must be an object")
    durability = receipt.get("durability")
    launched = (launch.get("durability") or {}).get("tier", "native")
    partition = owner_launch_partition(launch)
    owner_host = "host" in launch
    fields = OWNER_RECEIPT_FIELDS if owner_host else ARCHIVE_OWNER_RECEIPT_FIELDS
    allowed = (fields,) if owner_host else (fields, fields | {"history_persistence"})
    if (set(receipt) not in allowed
            or not owner_host and receipt.get("history_persistence", "on_disk") != launch.get("history_persistence", "on_disk")
            or not isinstance(durability, dict)
            or durability.get("tier") not in DURABILITY_TIERS or durability["tier"] != launched
            or type(receipt["partition"]) is not int or receipt["partition"] != partition
            or ("host" not in launch
                and receipt["database"] != launch["node"]["partition"]["inventory"]["database"])
            or receipt["address"] != launch["listen"]
            or not launch.get("launch_nonce") or receipt["launch_nonce"] != launch["launch_nonce"]
            or type(receipt["pid"]) is not int or receipt["pid"] <= 0
            or not isinstance(receipt["boot_id"], str) or not receipt["boot_id"]
            or type(receipt["started_unix_ns"]) is not int or receipt["started_unix_ns"] <= 0):
        raise ValueError("owner receipt does not match its owner, launch or tier")
    return receipt


def read_owner_receipt(launch):
    path = owner_receipt_path(launch)
    if not path.is_file():
        raise FileNotFoundError("owner did not publish its receipt")
    return validate_owner_receipt(json.loads(path.read_text()), launch)


def owner_receipt_is_fresh(previous, receipt):
    """Same owner and launch, but a later start by a different process incarnation."""
    identity = ("partition", "database", "address", "launch_nonce")
    process = ("pid", "boot_id", "started_unix_ns")
    fields = set(previous) - {"history_persistence"}
    return (isinstance(receipt, dict)
            and fields in (OWNER_RECEIPT_FIELDS, ARCHIVE_OWNER_RECEIPT_FIELDS)
            and set(receipt) - {"history_persistence"} == fields
            and receipt.get("history_persistence", "on_disk") == previous.get("history_persistence", "on_disk")
            and all(receipt.get(name) == previous.get(name) for name in identity)
            and receipt["durability"] == previous["durability"]
            and [receipt[name] for name in process] != [previous[name] for name in process]
            and receipt["started_unix_ns"] > previous["started_unix_ns"])


def runtime_options(config):
    options = config["backend"]["options"]
    if config.get("workload", {}).get("kind") == "sui_mainnet_replay":
        if config["backend"].get("kind") == "native":
            # A native replay opens the three node DBs in process and carries
            # the native adapter's flat options. The workload still runs only
            # the perpetual node DB, so the scope check stays meaningful.
            if config["workload"].get("node_databases") != [0]:
                raise ValueError(
                    "native replay requires exactly the perpetual node database")
            return options
        databases = options.get("databases")
        if not isinstance(databases, list) or len(databases) != 1 or databases[0].get("db_id") != 0:
            raise ValueError("cloud replay requires exactly the perpetual node database")
        return databases[0]["options"]
    return options


# Exact per-repetition population of the perpetual-database mainnet replay (manifest v1).
PERPETUAL_REPLAY_PER_REPETITION = {"checkpoints": 1, "store_gets": 507, "overlay_demands": 116,
                                   "put_members": 654, "write_calls": 3, "transactions": 45}


def admit_replay_summary(config, summary):
    if config.get("workload", {}).get("kind") != "sui_mainnet_replay":
        return
    phase = summary["phase_counts"]
    if phase.get("scope") != "archive-derivable node KV subset, node databases: perpetual":
        raise ValueError("replay scope differs from the perpetual case")
    if summary["status"] != "completed":
        return
    repetitions = config["workload"]["repetitions"]
    expected = {name: count * repetitions for name, count in PERPETUAL_REPLAY_PER_REPETITION.items()}
    if (phase.get("counts") != expected or phase.get("unknown_outcomes") != 0
            or phase.get("unresolved_workers") != 0
            or phase.get("profile", {}).get("functional_qualification") is not True):
        raise ValueError("replay did not complete its exact filtered population")
    depth = config["workload"].get("checkpoint_pipeline_depth", 1)
    if depth > 1:
        profile = phase["profile"]
        if (profile.get("case_identity", {}).get("K") != depth
                or profile.get("pipeline", {}).get("checkpoint_pipeline_depth") != depth):
            raise ValueError("replay pipeline depth differs from the planned case")


def planned_measurement_calls(config):
    """Raw sample rows a completed case must contain: one per store get and per write call for
    the perpetual replay, which has no `phases`; the planned measurement operations otherwise."""
    if config.get("workload", {}).get("kind") == "sui_mainnet_replay":
        per = PERPETUAL_REPLAY_PER_REPETITION
        return (per["store_gets"] + per["write_calls"]) * config["workload"]["repetitions"]
    return config["phases"]["measurement_operations"]


# The observed raw span starts at the first dispatch, so it can trail the phase's
# wall-clock bound by the client start-up gap. A timed cell must stay inside this
# fraction of its bound; a shorter span is not a ten-second exposure.
# The duration-bound rule lives in analyze, the lowest module that the local
# runner, the controller and this admission all import without a cycle. The
# cloud plan supplies its own count for the phase-less perpetual replay.
TIMED_EXPOSURE_TOLERANCE = analyze.TIMED_EXPOSURE_TOLERANCE


def measurement_row_accounting(config, manifest, sample_count, elapsed_seconds):
    """Admit one completed case's raw rows and return its row-completeness evidence."""
    return analyze.measurement_row_accounting(
        config, manifest, sample_count, elapsed_seconds,
        planned=planned_measurement_calls(config))


CAPACITY_STEP_REASONS = frozenset((
    "completed_fraction_below_99_percent", "rejected_arrivals",
    "timeouts_or_unknown_outcomes", "error_or_wrong_value_outcomes"))
CAPACITY_STEP_VERDICT_FIELDS = frozenset((
    "operation", "offered_operations", "completed_terminal_operations", "succeeded_operations",
    "rejected_arrivals", "timeouts_or_unknown_mutations", "errors_or_wrong_values",
    "completed_fraction", "sustained", "reasons", "rule", "series_criterion"))


def admit_capacity_step(job, manifest, *, completed):
    """Admit the recorded verdict of an explicit capacity-ladder step, or None.

    A capacity ladder finds its highest sustained step, so an unsustained step's
    timeouts and rejections are the step's result, not a workload failure. Only
    error/wrong-value outcomes, a missing verdict for a planned completed step,
    or a malformed verdict fail the cell.
    """
    planned = job.get("capacity_step")
    run = (manifest.get("run") or {}).get("capacity_step")
    if planned is None:
        if run is not None:
            raise ValueError("capacity step evidence without a planned step")
        return None
    if (not isinstance(planned, dict) or set(planned) != {"operation"}
            or planned["operation"] not in ("read", "write")):
        raise ValueError("invalid planned capacity step")
    if run is None:
        if completed:
            raise ValueError("completed capacity step lacks its recorded verdict")
        return None
    if (not isinstance(run, dict) or set(run) != CAPACITY_STEP_VERDICT_FIELDS
            or run["operation"] != planned["operation"]):
        raise ValueError("capacity step verdict differs from the planned step")
    for name in ("offered_operations", "completed_terminal_operations", "succeeded_operations",
                 "rejected_arrivals", "timeouts_or_unknown_mutations", "errors_or_wrong_values"):
        if type(run[name]) is not int or run[name] < 0:
            raise ValueError("invalid capacity step count")
    fraction = run["completed_fraction"]
    if (type(fraction) not in (int, float) or isinstance(fraction, bool)
            or not 0.0 <= fraction <= 1.0):
        raise ValueError("invalid capacity step completed fraction")
    observed = (run["completed_terminal_operations"] / run["offered_operations"]
                if run["offered_operations"] else 0.0)
    if abs(fraction - observed) > 1e-9:
        raise ValueError("capacity step fraction differs from its counts")
    if run["succeeded_operations"] > run["completed_terminal_operations"]:
        raise ValueError("capacity step successes exceed its completed calls")
    reasons = run["reasons"]
    if (not isinstance(reasons, list) or len(set(reasons)) != len(reasons)
            or set(reasons) - CAPACITY_STEP_REASONS
            or type(run["sustained"]) is not bool
            or run["sustained"] == bool(reasons)):
        raise ValueError("capacity step verdict and reasons disagree")
    if run["timeouts_or_unknown_mutations"] > 0 and "timeouts_or_unknown_outcomes" not in reasons:
        raise ValueError("capacity step timeouts lack their reason")
    if run["errors_or_wrong_values"] > 0 and "error_or_wrong_value_outcomes" not in reasons:
        raise ValueError("capacity step errors lack their reason")
    if completed and run["errors_or_wrong_values"] > 0:
        raise ValueError("capacity step recorded error/wrong-value outcomes")
    return {**run, "scope": "measured window only; an unsustained step is the ladder's result",
            "series_criterion": "api_p99_at_most_4x_c1 is applied when the series is analysed"}


def admit_durability_tier(job, options, manifest_path):
    """The executed tier must be the planned one, with explicit evidence for planned tiers.

    A missing executed option is the pre-tier engine default, native; it never inherits the plan,
    so a synchronous case cannot be admitted without evidence that it executed. A job record with
    no tier predates tiers and needs no receipt confirmation.
    """
    if job["backend"] not in TRANSPORTS:
        return
    manifest_loaded = []
    def manifest():
        if not manifest_loaded:
            path = Path(manifest_path)
            manifest_loaded.append(json.loads(path.read_text()) if path.is_file() else {})
        return manifest_loaded[0]
    planned = durability_tier(job)
    if options.get("durability_tier", "native") != planned:
        raise ValueError("Tidehunter durability_tier differs from the planned case")
    if "durability_tier" in job:
        executed = manifest().get("durability") or {}
        if executed.get("confirmed_by_backend_receipt") != planned:
            raise ValueError("owner receipts did not confirm the planned durability_tier")
    planned_visibility = visibility_mode(job)
    planned_recovery = recovery_contract(job)
    if options.get("visibility", DEFAULT_VISIBILITY) != planned_visibility:
        raise ValueError("Tidehunter visibility differs from the planned case")
    if options.get("recovery", DEFAULT_RECOVERY) != planned_recovery:
        raise ValueError("Tidehunter recovery differs from the planned case")
    # `remote_config_overrides` can rewrite the prepared document after planning;
    # the executed document must still name the planned arm.
    remote = options.get("external_remote_config")
    if isinstance(remote, dict):
        if remote.get("visibility", DEFAULT_VISIBILITY) != planned_visibility:
            raise ValueError("executed remote visibility differs from the planned case")
        if remote.get("recovery", DEFAULT_RECOVERY) != planned_recovery:
            raise ValueError("executed remote recovery differs from the planned case")
    # A planned non-default arm must have its backend receipt; a historical job
    # (or a native job) carries no mode key and needs none.
    run = manifest().get("run") or {}
    for key, planned in (("visibility", planned_visibility), ("recovery", planned_recovery)):
        if key not in job and planned == (DEFAULT_VISIBILITY if key == "visibility" else DEFAULT_RECOVERY):
            continue
        receipt = run.get(key)
        if not isinstance(receipt, dict) or (
                receipt.get("mode", receipt.get("contract")) != planned
                or receipt.get("confirmed_by_backend_receipt") != planned):
            raise ValueError(f"backend receipt did not confirm the planned {key}")


def mix(**values):
    return {name: values.get(name, 0) for name in MIX_FIELDS}


# Cell selectors of a reviewed matrix. The cache dimension is explicit: a
# cache-on cell keeps 1000 value-cache entries per keyspace and enables the
# coordinator read cache at 1 GiB, while a cache-off cell keeps both at zero.
CACHE_CELL_PROFILES = ("point-mixed", "read-concurrent", "read-many32", "zipf-read")
CACHE_ON_SUFFIX = "-cache-on"
COORDINATOR_READ_CACHE_BYTES = 1024**3
VALUE_CACHE_ENTRIES = 1000
MATRIX_COHORTS = frozenset((
    "primary_rf1", "cold_os_cache", "native_pagecache", "native_async_write",
    "coordinator_cache_configured", "write_stage_diagnostics", "read_stage_diagnostics",
    "write_timeline_diagnostics", "valkey_client_diagnostics", "sealed_read"))


def _cell_dimensions(spec, backends):
    """Read the optional cell selectors, or None, without changing an old matrix."""
    tiers = spec.get("tiers")
    if tiers is not None:
        if (not isinstance(tiers, list) or not tiers or len(tiers) != len(set(tiers))
                or any(tier not in DURABILITY_TIERS for tier in tiers)):
            raise ValueError("tiers must name reviewed durability tiers without duplicates")
        if "durability_tier" in spec:
            raise ValueError("tiers replaces the single spec durability_tier")
        if spec.get("native_durability_cohort"):
            raise ValueError("tiers replaces the native durability twin block")
    cohorts = spec.get("cohorts")
    if cohorts is not None and (not isinstance(cohorts, list) or not cohorts
                                or len(cohorts) != len(set(cohorts))
                                or any(not isinstance(name, str) for name in cohorts)
                                or set(cohorts) - MATRIX_COHORTS):
        raise ValueError("cohorts must name distinct reviewed cohorts")
    cache = spec.get("cache")
    modes = cache if cache is not None else ["off"]
    if (not isinstance(modes, list) or not modes or len(modes) != len(set(modes))
            or set(modes) - {"off", "on"}):
        raise ValueError("cache selects distinct off and on cells")
    cache_tiers = spec.get("cache_on_tiers", ["native"])
    if "on" in modes and (not isinstance(cache_tiers, list) or not cache_tiers
                          or len(cache_tiers) != len(set(cache_tiers))
                          or any(tier not in DURABILITY_TIERS for tier in cache_tiers)
                          or (tiers is not None and not set(cache_tiers) <= set(tiers))):
        raise ValueError("cache_on_tiers must name durability tiers of this matrix")
    shards = spec.get("client_shards")
    if shards is not None and (type(shards) is not int or shards < 1):
        raise ValueError("client_shards must be a positive integer")
    presence = spec.get("oracle_presence", "strict")
    if presence not in ("strict", "legacy"):
        raise ValueError("oracle_presence must be strict or legacy")
    legacy = spec.get("legacy_case_ids")
    if legacy is not None:
        numbers = legacy.get("numbers") if isinstance(legacy, dict) else None
        if (not isinstance(legacy, dict) or set(legacy) != {"prefix", "numbers"}
                or not isinstance(legacy["prefix"], str)
                or not re.fullmatch(r"[A-Za-z0-9_-]+", legacy["prefix"])
                or not isinstance(numbers, dict) or not numbers
                or len(set(numbers.values())) != len(numbers)
                or any(not isinstance(base, str) or type(number) is not int
                       or not 0 <= number <= 9999 for base, number in numbers.items())):
            raise ValueError("legacy_case_ids requires a prefix and one number per base cell")
    selectors = (tiers is not None or "cache" in spec or legacy is not None or presence != "strict")
    if selectors and not set(backends) <= NVME_BACKENDS:
        raise ValueError("cell selectors require live NVMe-oF transports only")
    return tiers, cohorts, cache, cache_tiers, shards, presence, legacy


def _cell_base(job):
    return (f"{job['backend']}-{job['value_size']}-{job['profile']}-"
            f"{job['cohort']}-r{job['repeat']}")


def _expand_cells(jobs, tiers, cache_spec, cache_tiers, shards, presence):
    """Expand every base cell over its durability tiers and the cache dimension."""
    cache = cache_spec or ["off"]

    def finish(job):
        if shards is not None:
            job["client_shards"] = shards
        if presence == "legacy" and job["mix"]["delete"]:
            job["oracle_presence"] = "legacy"
        return job

    cells = []
    if "off" in cache:
        for tier in tiers if tiers is not None else (None,):
            for job in jobs:
                cell = dict(job) if tier is None else {**job, "durability_tier": tier}
                if cache_spec is not None:
                    cell["cache"] = "off"
                cells.append(finish(cell))
    if "on" in cache:
        for tier in cache_tiers:
            for job in jobs:
                if job["cohort"] != "primary_rf1" or job["profile"] not in CACHE_CELL_PROFILES:
                    continue
                cells.append(finish({
                    **job, "durability_tier": tier, "cache": "on",
                    "coordinator_cache_bytes": COORDINATOR_READ_CACHE_BYTES,
                    "value_cache_size": VALUE_CACHE_ENTRIES}))
    return cells


def _assign_case_ids(jobs, legacy, tiers):
    """Name every cell; without a legacy map and tiers the historical ids stay byte for byte."""
    numbers = legacy["numbers"] if legacy is not None else None
    if numbers is not None and set(numbers) != {_cell_base(job) for job in jobs}:
        raise ValueError("legacy_case_ids does not name the exact base cells")
    for index, job in enumerate(jobs):
        number = f"{index:04d}" if numbers is None else f"{legacy['prefix']}{numbers[_cell_base(job)]:04d}"
        fields = [number, job["backend"], str(job["value_size"]), job["profile"], job["cohort"]]
        if tiers is not None and job["backend"] in TRANSPORTS:
            fields.append(job["durability_tier"])
        fields.append(f"r{job['repeat']}")
        case_id = "-".join(fields)
        if numbers is None and job.get("nvmeof_route") == "live":
            case_id += "-live-nvmeof"
        if job.get("cache") == "on":
            case_id += CACHE_ON_SUFFIX
        if job.get("read_lanes") is not None:
            case_id += f"-lanes{job['read_lanes']}"
        if job.get("oracle_presence") == "legacy":
            case_id += "-legacy-presence"
        job["case_id"] = case_id
    return jobs


# Performance-plan cell set (checkpoint-work/research/PERF-PLAN-2026-11-29.md,
# items 1, 2, 3 and 5). One base read cell, then one-variable controls around
# it. The set is explicit so a reviewed digest binds its exact order, ids and
# knob values. `perf_diagnostics` adds the guest transport decomposition.
PERF_VARIANT = "perf-v1"
PERF_BASE = {
    "profile": "point-read", "value_size": 8192, "keys": 65536, "concurrency": 16,
    "warmup_operations": 65536, "measurement_operations": 131072,
    "read_cache_bytes": 0, "value_cache_size": 0, "read_lanes": 2,
    "pin_read_lanes": False, "io_queues": 4, "poll_queues": 0, "queue_capacity": 128,
}
PERF_PROFILE_MIX = {
    "point-read": mix(read=100), "point-write": mix(put=100),
    "read-many": mix(get_many=100), "write-batch": mix(put_batch=100),
}
GIB = 1024**3
MIB = 1024**2

DEFAULT_LIVE_MAX_INFLIGHT_REQUESTS = 32
PERF_OWNER_COUNT = 5
# Engine bounds the campaign must respect before a fleet starts. `remote_db.rs`
# validates `live.max_inflight_bytes >= max(write_bytes, recovery_bytes)`; these
# mirror `kv-research`'s live owner limits (RESEARCH_BATCH_BYTES 3 MiB,
# RESEARCH_FRAGMENT_BYTES - 8 as the group byte bound) and
# `read_allowance.live_inflight_bytes`.
LIVE_INFLIGHT_REQUEST_BYTES = 512 * 1024
LIVE_GROUP_MAX_ENCODED_BYTES = 4 * MIB - 8
ENGINE_BATCH_MAX_ENCODED_BYTES = 3 * MIB


def live_inflight_requirement(batch_limits=None):
    """Bytes one live namespace must admit for a cell's batch limits.

    Mirrors `tidehunter/src/distributed/remote_db.rs:483-508` exactly:
    `write_frame = (group_max + 8 + 4095) & !4095`, `write_bytes = write_frame
    + 4095`, `recovery_bytes = 2 * (batch_max + 8) + 3 * 4095`, and the bound is
    their maximum.
    """
    batch_max = ENGINE_BATCH_MAX_ENCODED_BYTES
    if batch_limits is not None:
        if not isinstance(batch_limits, dict):
            raise ValueError("batch limits must be an object")
        batch_max = batch_limits.get("max_encoded_bytes", batch_max)
        if type(batch_max) is not int or batch_max <= 0:
            raise ValueError("batch max_encoded_bytes must be a positive integer")
    write_frame = (LIVE_GROUP_MAX_ENCODED_BYTES + 8 + 4095) & ~4095
    write_bytes = write_frame + 4095
    recovery_bytes = 2 * (batch_max + 8) + 3 * 4095
    return max(write_bytes, recovery_bytes)


GROUP_HEADER_LEN = 16


def admitted_group_batch_bytes(group_max_encoded_bytes=LIVE_GROUP_MAX_ENCODED_BYTES):
    """Largest batch byte bound the prepared group admits.

    Mirrors `tidehunter/src/distributed/storage.rs:154-157`: the group must hold
    `GROUP_HEADER_LEN + CompleteGroup::encoded_member_len(batch_max)`, and
    `encoded_member_len` is `align(batch + 8)` with 8-byte alignment
    (`group.rs:397-403`). `kv-research`'s live prep fixes the group bound at
    `RESEARCH_FRAGMENT_BYTES - 8 = 4 MiB - 8` (`backends/tidehunter.rs:388-391`).
    """
    if type(group_max_encoded_bytes) is not int or group_max_encoded_bytes <= GROUP_HEADER_LEN:
        raise ValueError("invalid group encoded byte bound")
    available = group_max_encoded_bytes - GROUP_HEADER_LEN
    batch = available - 8
    if ((batch + 8 + 7) & ~7) > available:
        batch -= 8
    if batch <= 0:
        raise ValueError("group encoded byte bound admits no batch")
    return batch


def required_live_inflight_requests(batch_limits=None):
    """The smallest request count whose live_inflight_bytes covers the bound."""
    required = live_inflight_requirement(batch_limits)
    requests = (required + LIVE_INFLIGHT_REQUEST_BYTES - 1) // LIVE_INFLIGHT_REQUEST_BYTES
    requests = max(1, requests)
    while live_inflight_bytes(requests) < required:
        requests += 1
    if requests > 1024:
        raise ValueError("live inflight requirement exceeds the engine request bound")
    return requests


def admit_live_inflight(jobs):
    """Reject a matrix whose live cells cannot admit their write/recovery bytes.

    The engine refuses such a database at prepare time; catching it here makes an
    impossible cell fail at plan time instead of on a paid fleet.
    """
    for job in jobs:
        if job.get("backend") not in NVME_BACKENDS or job.get("nvmeof_route") != "live":
            continue
        limits = job.get("batch_limits")
        batch_max = (limits or {}).get("max_encoded_bytes", ENGINE_BATCH_MAX_ENCODED_BYTES)
        if ((batch_max + 8 + 7) & ~7) + GROUP_HEADER_LEN > LIVE_GROUP_MAX_ENCODED_BYTES:
            raise ValueError(
                f"live NVMe cell {job.get('case_id')} sets batch max_encoded_bytes "
                f"{batch_max}, which does not fit the prepared group bound "
                f"{LIVE_GROUP_MAX_ENCODED_BYTES} (storage.rs:154-157, "
                f"tidehunter.rs:388-391); the largest admitted batch is "
                f"{admitted_group_batch_bytes()}")
        required = live_inflight_requirement(job.get("batch_limits"))
        requests = job.get("live_max_inflight_requests", DEFAULT_LIVE_MAX_INFLIGHT_REQUESTS)
        if live_inflight_bytes(requests) < required:
            raise ValueError(
                f"live NVMe cell {job.get('case_id')} admits "
                f"{live_inflight_bytes(requests)} bytes with {requests} requests, "
                f"below the engine recovery/write requirement {required} "
                f"(remote_db.rs:483-508)")
    return jobs
# The admitted GCP machine types and their vCPU counts. A planner resolves
# automatic read lanes from the coordinator host of the reviewed layout, never
# from the machine that prepares the plan.
MACHINE_VCPUS = {'z4m-highmem-16': 16, 'z4m-highmem-32': 32, 'h4d-highmem-192-lssd': 192}
PERF_COORDINATOR_MACHINE = 'z4m-highmem-16'
PERF_COORDINATOR_VCPUS = MACHINE_VCPUS[PERF_COORDINATOR_MACHINE]


def _perf_cell(cell_id, family, **changes):
    cell = {**PERF_BASE, "offered_ops_per_second": None, **changes}
    return {"id": cell_id, "family": family, **cell}


# A fixed rate over the reviewed eight-second window; the runner stops at the
# planned call count, so a shortfall shows as rejected or overdue arrivals.
PERF_OFFERED_SECONDS = 8


# Item 2: batched calls against the point base at the same caller count.
# Item 3: open-loop read and write offered rates up to the knee.
# Item 5: lane, pin and queue geometry, one variable at a time.
# Every cell keeps the coordinator read cache and the value LRU disabled: the
# owner decision is zero for both, so no cell varies them.
PERF_CELLS_V1 = (
    _perf_cell("base-read-8k-c16", "base"),
    _perf_cell("get-many-2", "batching", profile="read-many", batch_size=2,
               warmup_operations=2048, measurement_operations=131072),
    _perf_cell("get-many-8", "batching", profile="read-many", batch_size=8,
               warmup_operations=2048, measurement_operations=32768),
    _perf_cell("get-many-26", "batching", profile="read-many", batch_size=26,
               warmup_operations=2048, measurement_operations=10082),
    _perf_cell("get-many-64", "batching", profile="read-many", batch_size=64,
               warmup_operations=2048, measurement_operations=4096),
    _perf_cell("get-many-128", "batching", profile="read-many", batch_size=128,
               warmup_operations=2048, measurement_operations=2048),
    _perf_cell("point-write-8k-c16", "batching", profile="point-write",
               warmup_operations=1024, measurement_operations=8192),
    _perf_cell("put-batch-2", "batching", profile="write-batch", batch_size=2,
               warmup_operations=1024, measurement_operations=32768),
    _perf_cell("put-batch-26", "batching", profile="write-batch", batch_size=26,
               warmup_operations=1024, measurement_operations=2521),
    _perf_cell("put-batch-64", "batching", profile="write-batch", batch_size=64,
               warmup_operations=1024, measurement_operations=1024),
    _perf_cell("offered-read-50k", "offered", offered_ops_per_second=50_000, measurement_operations=50_000 * PERF_OFFERED_SECONDS,
               concurrency=128, queue_capacity=512),
    _perf_cell("offered-read-100k", "offered", offered_ops_per_second=100_000, measurement_operations=100_000 * PERF_OFFERED_SECONDS,
               concurrency=128, queue_capacity=512),
    _perf_cell("offered-read-200k", "offered", offered_ops_per_second=200_000, measurement_operations=200_000 * PERF_OFFERED_SECONDS,
               concurrency=128, queue_capacity=512),
    _perf_cell("offered-read-400k", "offered", offered_ops_per_second=400_000, measurement_operations=400_000 * PERF_OFFERED_SECONDS,
               concurrency=128, queue_capacity=512),
    _perf_cell("offered-read-800k", "offered", offered_ops_per_second=800_000, measurement_operations=800_000 * PERF_OFFERED_SECONDS,
               concurrency=128, queue_capacity=512),
    _perf_cell("offered-read-400k-lanes4", "offered", offered_ops_per_second=400_000, measurement_operations=400_000 * PERF_OFFERED_SECONDS,
               concurrency=128, queue_capacity=512, read_lanes=4),
    _perf_cell("offered-read-400k-lanes8", "offered", offered_ops_per_second=400_000, measurement_operations=400_000 * PERF_OFFERED_SECONDS,
               concurrency=128, queue_capacity=512, read_lanes=8),
    # The harness owner WAL is 1 GiB, so the write sweep uses 1 KiB values over
    # two seconds: 200k calls/s x 2 s x 1 KiB fits with the dataset. The point
    # write base stays at 8 KiB.
    _perf_cell("offered-write-50k", "offered", profile="point-write", value_size=1024,
               warmup_operations=1024, measurement_operations=50_000 * 2,
               offered_ops_per_second=50_000, concurrency=128, queue_capacity=512),
    _perf_cell("offered-write-100k", "offered", profile="point-write", value_size=1024,
               warmup_operations=1024, measurement_operations=100_000 * 2,
               offered_ops_per_second=100_000, concurrency=128, queue_capacity=512),
    _perf_cell("offered-write-200k", "offered", profile="point-write", value_size=1024,
               warmup_operations=1024, measurement_operations=200_000 * 2,
               offered_ops_per_second=200_000, concurrency=128, queue_capacity=512),
    _perf_cell("closed-read-c32", "offered", concurrency=32),
    _perf_cell("lanes4", "io", read_lanes=4),
    _perf_cell("lanes8", "io", read_lanes=8),
    # The auto arm leaves the cell's `read_lanes` unset. The planner resolves
    # the reviewed coordinator's automatic count (16 vCPU / 2 = 8 per owner)
    # so the allowance, the prepared document and the case evidence agree.
    _perf_cell("lanesauto", "io", read_lanes=None),
    _perf_cell("lanes16", "io", read_lanes=16),
    # A pin requires read_lanes <= io_queues; the automatic count is 8 here, so
    # the pin arms state the count they pin.
    _perf_cell("pin-lanes2", "io", read_lanes=2, pin_read_lanes=True),
    _perf_cell("pin-lanes4", "io", read_lanes=4, pin_read_lanes=True),
    _perf_cell("io-queues-8", "io", io_queues=8),
    _perf_cell("io-queues-16", "io", io_queues=16),
    _perf_cell("poll-1", "io", poll_queues=1),
    _perf_cell("poll-2", "io", poll_queues=2),
    _perf_cell("poll-2-pin", "io", poll_queues=2, read_lanes=2, pin_read_lanes=True),
    _perf_cell("poll-2-lanes4", "io", poll_queues=2, read_lanes=4),
)
PERF_CELL_COUNT = len(PERF_CELLS_V1)

_PERF_REQUIRED_KEYS = frozenset((*PERF_BASE, "id", "family", "offered_ops_per_second"))
_PERF_OPTIONAL_KEYS = frozenset(("batch_size",))


def _perf_knobs(cell):
    """Admit one selectable perf cell and return the planned engine knobs."""
    return {
        "read_cache_bytes": cell["read_cache_bytes"],
        "value_cache_size": cell["value_cache_size"],
        "read_lanes": cell["read_lanes"],
        "pin_read_lanes": cell["pin_read_lanes"],
        "queue_geometry": {"io_queues": cell["io_queues"], "queue_size": 128,
                           "poll_queues": cell["poll_queues"]},
        "read_memory_allowance_bytes": coordinator_read_allowance_bytes(
            owners=PERF_OWNER_COUNT, read_lanes=cell["read_lanes"],
            coordinator_cpus=PERF_COORDINATOR_VCPUS,
            requests=DEFAULT_LIVE_MAX_INFLIGHT_REQUESTS, poll_queues=cell["poll_queues"],
            cache_bytes=cell["read_cache_bytes"]),
    }


def _validate_perf_variant(spec, cells):
    if spec.get("perf_variant") != PERF_VARIANT:
        raise ValueError("unknown perf variant")
    if spec.get("mode") != "standard-with-live-nvmeof":
        raise ValueError("perf cells require the live NVMe-oF mode")
    rehearsal = spec.get("rehearsal", False)
    if rehearsal is not False and rehearsal is not True:
        raise ValueError("perf rehearsal must be the literal true")
    expected = ["tidehunter_nvme_tcp"] if rehearsal else ["tidehunter_nvme_rdma"]
    if spec.get("backends") != expected:
        raise ValueError("perf cells require the reviewed live transport"
                         + (" (TCP only for a local rehearsal)" if rehearsal else ""))
    if spec.get("repeats") != 1 or spec.get("oracle_presence", "strict") != "strict":
        raise ValueError("perf cells require one strict-rule repeat")
    ids = [cell["id"] for cell in cells]
    if len(ids) != len(set(ids)) or any(not isinstance(name, str) or not re.fullmatch(r"[a-z0-9-]+", name)
                                        for name in ids):
        raise ValueError("perf cell ids must be distinct lowercase words")
    for cell in cells:
        if not _PERF_REQUIRED_KEYS <= set(cell) or set(cell) - _PERF_REQUIRED_KEYS - _PERF_OPTIONAL_KEYS:
            raise ValueError("perf cell carries an unknown field: " + cell["id"])
        profile = cell["profile"]
        if profile not in PERF_PROFILE_MIX:
            raise ValueError("unknown perf profile in " + cell["id"])
        if profile in ("read-many", "write-batch"):
            if type(cell.get("batch_size")) is not int or not 2 <= cell["batch_size"] <= 256:
                raise ValueError("batched perf cells require batch_size in 2..256")
        elif "batch_size" in cell:
            raise ValueError("point perf cells carry no batch_size")
        if cell["value_size"] not in (1024, 8192):
            raise ValueError("perf cells use 1 KiB or 8 KiB values only")
        if cell["keys"] != 65536:
            raise ValueError("perf cells share the 65,536-key dataset")
        if profile in ("point-read", "read-many") and cell["concurrency"] not in (4, 16, 32, 128):
            raise ValueError("perf read cells use 4, 16, 32 or 128 callers")
        lanes = cell["read_lanes"]
        # Absent lanes are the engine's automatic count; the explicit arms stay
        # inside the reviewed set. A zero cache and value LRU are fixed.
        if (cell["read_cache_bytes"] != 0 or cell["value_cache_size"] != 0
                or (lanes is not None and lanes not in (2, 4, 8, 16))
                or cell["io_queues"] not in (4, 8, 16) or cell["poll_queues"] not in (0, 1, 2)):
            raise ValueError("perf cell geometry outside the reviewed bounds")
        # The engine admits a coordinator only when the read cache plus the
        # 64 MiB in-flight window fits the allowance. A wider lane arm keeps
        # that same window, so every arm is checked against its allowance.
        allowance = _perf_knobs(cell)["read_memory_allowance_bytes"]
        if cell["read_cache_bytes"] + 64 * MIB > allowance:
            raise ValueError("perf read allowance does not cover the cache and in-flight window")
        if (cell["pin_read_lanes"] and lanes is not None and lanes > cell["io_queues"]):
            raise ValueError("pinned perf lanes must not exceed the I/O queue count")
        if cell["offered_ops_per_second"] is not None and (
                cell["offered_ops_per_second"] not in (50_000, 100_000, 200_000, 400_000, 800_000)
                or cell["queue_capacity"] < cell["concurrency"]):
            raise ValueError("offered perf cells use the reviewed rates and admission bounds")
        if (not 0 < cell["measurement_operations"] <= 10_000_000
                or cell["warmup_operations"] < 0
                or (cell["offered_ops_per_second"] is not None
                    and cell["measurement_operations"] > cell["offered_ops_per_second"] * 8)):
            raise ValueError("perf cell call counts outside the reviewed window")
    if max(_perf_knobs(cell)["read_memory_allowance_bytes"] for cell in cells) > 12 * GIB:
        raise ValueError("a perf read allowance exceeds the 16 GiB coordinator cap")


def perf_matrix(spec):
    """Build the reviewed perf cells; every knob is explicit per cell."""
    cells = PERF_CELLS_V1
    if spec.get("max_cases") != len(cells):
        raise ValueError("perf spec must declare the reviewed cell count")
    _validate_perf_variant(spec, cells)
    jobs = []
    backend = spec["backends"][0]
    for index, cell in enumerate(cells):
        knobs = _perf_knobs(cell)
        job = {
            "backend": backend, "repeat": 0, "profile": cell["profile"],
            "cohort": "primary_rf1", "owner_count": PERF_OWNER_COUNT,
            "value_size": cell["value_size"], "keys": cell["keys"],
            "mix": dict(PERF_PROFILE_MIX[cell["profile"]]),
            "concurrency": cell["concurrency"],
            "measurement_operations": cell["measurement_operations"],
            "warmup_operations": cell["warmup_operations"],
            "offered_ops_per_second": cell["offered_ops_per_second"],
            "distribution": "uniform", "coordinator_cache_bytes": cell["read_cache_bytes"],
            "coordinator_read_memory_allowance_bytes": knobs["read_memory_allowance_bytes"],
            "drop_os_caches": False,
            "nvmeof_route": "live", "durability_tier": "native",
            "read_lanes": cell["read_lanes"],
            "live_pin_read_lanes": cell["pin_read_lanes"],
            "live_io_queues": cell["io_queues"], "live_io_queue_size": 128,
            "live_poll_queues": cell["poll_queues"],
            "value_cache_size": cell["value_cache_size"],
            "execution": {"queue_capacity": cell["queue_capacity"]},
            "perf_family": cell["family"], "perf_cell": cell["id"],
            "case_id": f"pf-{index:02d}-{cell['id']}",
        }
        if "batch_size" in cell:
            job["batch_size"] = cell["batch_size"]
        if cell["profile"] == "write-batch":
            # The owner's complete-batch admission bound defaults to 32
            # operations, so a wider put_batch must raise it in the prepared
            # owner and coordinator documents. The byte bound keeps the engine
            # default (RESEARCH_BATCH_BYTES) unless the cell needs more.
            encoded = (cell["value_size"] + 32 + 32) * cell["batch_size"] + 96
            job["batch_limits"] = {
                "max_operations": cell["batch_size"],
                "max_encoded_bytes": max(3 * 1024**2, encoded + 4096)}
        jobs.append(job)
    if len(jobs) > spec["max_cases"]:
        raise ValueError(f"perf matrix contains {len(jobs)} cells, exceeding explicit max_cases")
    return jobs


def perf_planned_knobs(job):
    """The knob rows a perf job must carry into the generated RunConfig.

    `read_lanes` stays as the cell states it, so an automatic arm keeps
    resolving on the coordinator. `read_lanes_resolved` is the count the
    reviewed layout yields, and it sizes the allowance and the evidence.
    """
    return {
        "read_cache_bytes": job["coordinator_cache_bytes"],
        "value_cache_size": job["value_cache_size"],
        "read_lanes": job["read_lanes"],
        "read_lanes_resolved": resolved_read_lanes(
            job["read_lanes"], PERF_COORDINATOR_VCPUS, job.get("owner_count", PERF_OWNER_COUNT)),
        # Engine default; the prepared document pins it only if a cell sets it.
        "max_inline_reads_per_lane": DEFAULT_MAX_INLINE_READS_PER_LANE,
        "pin_read_lanes": job["live_pin_read_lanes"],
        "queue_geometry": {"io_queues": job["live_io_queues"], "queue_size": job["live_io_queue_size"],
                           "poll_queues": job["live_poll_queues"]},
        "read_memory_allowance_bytes": job["coordinator_read_memory_allowance_bytes"],
    }


# Lower-bound (floor) cells of the five-owner launch matrix. Each floor owns its
# own cell, runs with no benchmark cell active (the controller stops the owners
# before it and the next KV cell starts them again), and is bounded by one
# reviewed timeout. They are lower bounds, not capacity: the network figures are
# perftest polled round trips (the event-mode ib_write_lat arm failed before and
# is not used), and nvmeof namespace rows are fio QD1 randread at the coordinator
# over owner 0's kernel namespace, while owner-0 SSD rows are the same fio on the
# owner's local SSD. `net_floor` 64 B / 8192 B mirror the two sizes the suite
# quotes; owner 1 is the spread peer. The native twin has no owners, so it keeps
# only the local-SSD floor.
FLOOR_NET_ITERATIONS = 20000
FLOOR_SIZES = [64, 8192]
FLOOR_CELLS_V1 = [
    *[{'suffix': 'floor-' + tool.replace('ib_', '') + '-o' + str(peer),
       'net': {'tool': tool, 'mode': 'polled', 'interface': 'rdma0', 'provider': None,
               'endpoint': None, 'sizes': list(FLOOR_SIZES),
               'iterations': FLOOR_NET_ITERATIONS, 'warmup': 0, 'peer_index': peer}}
      for peer in (0, 1) for tool in ('ib_send_lat', 'ib_read_lat')],
    {'suffix': 'floor-tcp-o0',
     'net': {'tool': 'tcp_rtt', 'mode': 'polled', 'interface': 'tcp', 'provider': None,
             'endpoint': None, 'sizes': list(FLOOR_SIZES),
             'iterations': FLOOR_NET_ITERATIONS, 'warmup': 0, 'peer_index': 0}},
    *[{'suffix': 'floor-fio-ssd-' + str(size),
       'ssd': {'block_bytes': size, 'region_bytes': 64 * 1024**2, 'state': 'aged',
               'age_seconds': 0, 'runtime_seconds': 10, 'host': 'owner0'}}
      for size in (4096, 8192)],
]
FLOOR_TWIN_CELLS_V1 = [
    {'suffix': 'floor-fio-ssd-' + str(size),
     'ssd': {'block_bytes': size, 'region_bytes': 64 * 1024**2, 'state': 'aged',
             'age_seconds': 0, 'runtime_seconds': 10, 'host': 'client'}}
    for size in (4096, 8192)]


def floor_cells(entries, *, prefix, backend, owner_count=None):
    """One reviewed floor cell per entry: no workload phase, bounded runtime."""
    cells = []
    for entry in entries:
        kind = ('net_floor' if 'net' in entry else 'fio_floor' if 'fio' in entry
                else 'ssd_floor')
        cell = {'case_id': prefix + entry['suffix'], 'case_kind': kind,
                'backend': backend, 'profile': 'floor', 'cohort': 'floors',
                'value_size': entry.get('net', {}).get('sizes', [4096])[0]
                if 'net' in entry else entry.get('fio', entry.get('ssd'))['block_bytes'],
                'repeat': 0, 'keys': 4096,
                'concurrency': 1, 'read_lanes': 0, 'measurement_operations': 0,
                'warmup_operations': 0, 'offered_ops_per_second': None,
                'distribution': 'uniform', 'coordinator_cache_bytes': 0,
                'drop_os_caches': False, 'durability_tier': 'native',
                'native_durability': 'page_cache', 'nvmeof_route': 'live',
                'execution': {'queue_capacity': 128},
                'mix': dict(read=100, put=0, delete=0, missing_read=0,
                            get_many=0, put_batch=0)}
        if owner_count is not None:
            cell['owner_count'] = owner_count
        if backend not in NVME_BACKENDS:
            # A native floor has no NVMe-oF path; admitting a route would be
            # rejected by the controller's real route validator.
            cell.pop('nvmeof_route', None)
        cell.update({key: entry[key] for key in ('net', 'fio', 'ssd') if key in entry})
        cells.append(cell)
    return cells


def make_matrix(spec, *, _allow_live_nvme=False):
    """Build the reviewed matrix and refuse live cells the engine cannot admit.

    A non-default contract mode is a spec-level arm: every Tidehunter job of
    the matrix carries it. The native defaults are never written into a job,
    because the focused, M3, perf, q0 and native-twin matrices are exact
    reviewed case sets (`_focused_exact` compares their full key set) and the
    accessors already resolve an absent key to native.
    """
    if spec.get("visibility", DEFAULT_VISIBILITY) not in VISIBILITY_MODES:
        raise ValueError("invalid spec visibility")
    if spec.get("recovery", DEFAULT_RECOVERY) not in RECOVERY_CONTRACTS:
        raise ValueError("invalid spec recovery")
    visibility = spec.get("visibility", DEFAULT_VISIBILITY)
    recovery = spec.get("recovery", DEFAULT_RECOVERY)
    reviewed = (spec.get("mode") == NATIVE_TWIN_MODE or spec.get("mode") == "focused"
                or bool(spec.get("perf_variant")))
    if reviewed and (visibility != DEFAULT_VISIBILITY or recovery != DEFAULT_RECOVERY):
        raise ValueError("reviewed focused, M3, perf, q0 and native-twin matrices have no contract-mode arm")
    jobs = _make_matrix_dispatch(spec, _allow_live_nvme=_allow_live_nvme)
    suffix = ""
    if visibility != DEFAULT_VISIBILITY:
        suffix += "-vis-" + visibility
    if recovery != DEFAULT_RECOVERY:
        suffix += "-rec-" + recovery
    for job in jobs:
        if job.get("backend") in TRANSPORTS:
            if visibility != DEFAULT_VISIBILITY:
                job.setdefault("visibility", visibility)
            if recovery != DEFAULT_RECOVERY:
                job.setdefault("recovery", recovery)
            visibility_mode(job)
            recovery_contract(job)
            # One explicit arm must not share a case id (bucket, ledger or
            # archive key) with its native twin. The combined suffix is also
            # idempotent across the nested standard-with-live-nvmeof builder.
            if suffix and not job["case_id"].endswith(suffix):
                job["case_id"] += suffix
            if len(job["case_id"]) > 160:
                raise ValueError("contract-mode case id exceeds 160 characters")
    return admit_live_inflight(jobs)


def _make_matrix_dispatch(spec, *, _allow_live_nvme=False):
    """Every Tidehunter job carries its tier: its own, else the spec's `durability_tier`, else native."""
    if (isinstance(spec.get("selection"), str)
            and spec["selection"].startswith("fair_")):
        # Fair windows are standard-with-live-nvmeof (distributed) or
        # native-twin; both resolve to the fair fleet's exact cells, after the
        # drop set the spec records.
        import fair_campaign
        return fair_campaign.fleet_cells(spec["selection"],
                                         tuple(spec.get("drops") or ()))
    if spec.get("selection") in (*CAMPAIGN_B_SELECTIONS, CAMPAIGN_B_REHEARSAL_SELECTION,
                                 *PAPER_SELECTIONS):
        # The campaign-B cells are focused matrix selections that run on the
        # seal's standard-qualified package: the five-owner and native-twin
        # patterns composed, never a focused-profile package.
        return make_focused_matrix(spec.get("selection"))
    if spec.get("mode") == NATIVE_TWIN_MODE:
        jobs = native_twin_matrix(
            {key: value for key, value in spec.items() if key not in ("suite", "reservation_hours")})
        # The twin has no owners, so it keeps only the local-SSD floor.
        return jobs + floor_cells(FLOOR_TWIN_CELLS_V1, prefix="5n-", backend="native")
    if spec.get("perf_variant"):
        return perf_matrix(spec)
    if spec.get("mode") == "focused":
        if spec.get("direct_control_arm") is not True:
            raise ValueError("focused campaign requires the reviewed direct control arm")
        if spec.get("selection") == Q0_SELECTION:
            return q0_matrix(spec)
        return make_focused_matrix(spec.get("selection"),
                                   tuple(spec.get("drops") or ()))
    jobs = _make_matrix(spec, _allow_live_nvme=_allow_live_nvme)
    spec_tier = spec.get("durability_tier", DEFAULT_DURABILITY_TIER)
    for job in jobs:
        if job["backend"] in TRANSPORTS:
            job["durability_tier"] = job.get("durability_tier", spec_tier)
            durability_tier(job)
    if spec.get("mode") == "standard-with-live-nvmeof" and spec.get("cell_series") is not None:
        # The reviewed five-owner launch appends its standalone floor cells here,
        # in the one builder the planner and the controller both call.
        jobs.extend(floor_cells(FLOOR_CELLS_V1, prefix="5o-",
                                backend="tidehunter_nvme_rdma", owner_count=5))
    return jobs


def _make_matrix(spec, *, _allow_live_nvme=False):
    """Block by backend to amortize server deployment; shuffle within each repeat."""
    required = {"schema_version", "seed", "repeats", "value_sizes", "backends",
                "keys", "max_cases", "offered_rates", "offered_seconds",
                "case_deadline_seconds", "hard_deadline_seconds", "export_reserve_seconds"}
    optional = {"diagnostics", "mode", "valkey_reproduction_profiles", "native_durability_cohort",
                "shapes", "arms", "durability_tier", "visibility", "recovery", "tiers",
                "cohorts", "cache", "cache_on_tiers", "client_shards", "oracle_presence",
                "legacy_case_ids", "headline_repeats", "queue_cells", "cell_series",
                "owner_wal_geometry", "drop_synchronous_reads", "capture_block_sizes",
                "host_setup", "continue_on_case_failure", "max_failed_cases",
                "case_telemetry"}
    if not required <= set(spec) or set(spec) - required - optional:
        raise ValueError("cloud matrix requires its explicit schema")
    if spec["schema_version"] != 1 or isinstance(spec["seed"], bool) or not isinstance(spec["seed"], int):
        raise ValueError("invalid cloud schema/seed")
    # The larger-than-memory windows (W2 and its native twin) reserve a full
    # hour per case; every other spec keeps the historical ten-minute cap.
    case_deadline_upper = 3600 if spec.get("selection") in ("campaign_b_w2", "campaign_b_twin") else 600
    for name, lower, upper in (("repeats", 1, 10), ("keys", 1024, 65536), ("max_cases", 1, 2000),
                              ("offered_seconds", 2, 60), ("case_deadline_seconds", 60, case_deadline_upper),
                              ("hard_deadline_seconds", 3600, 21600), ("export_reserve_seconds", 300, 1800)):
        value = spec[name]
        if isinstance(value, bool) or not isinstance(value, int) or not lower <= value <= upper:
            raise ValueError(f"invalid {name}")
    if "capture_block_sizes" in spec and type(spec["capture_block_sizes"]) is not bool:
        raise ValueError("capture_block_sizes must be a boolean")
    if spec["export_reserve_seconds"] >= spec["hard_deadline_seconds"] // 3:
        raise ValueError("export reserve consumes the campaign")
    sizes, backends, rates = spec["value_sizes"], spec["backends"], spec["offered_rates"]
    mid_contract = spec.get("shapes") == "contract_core" and sizes == [512, 4096]
    if not mid_contract and (set(sizes) != {64, 256, 1024, 8192, 65536} or len(sizes) != 5):
        raise ValueError("full campaign requires all five value sizes without duplicates; contract_core also accepts [512, 4096]")
    if type(spec.get("native_durability_cohort", False)) is not bool:
        raise ValueError("native_durability_cohort must be a boolean")
    if spec.get("durability_tier", DEFAULT_DURABILITY_TIER) not in DURABILITY_TIERS:
        raise ValueError("invalid spec durability_tier")
    if spec.get("visibility", DEFAULT_VISIBILITY) not in VISIBILITY_MODES:
        raise ValueError("invalid spec visibility")
    if spec.get("recovery", DEFAULT_RECOVERY) not in RECOVERY_CONTRACTS:
        raise ValueError("invalid spec recovery")
    if spec.get("native_durability_cohort") and spec.get("mode") != "standard-with-live-nvmeof":
        raise ValueError("native durability cohort requires the live NVMe-oF campaign")
    profiles = spec.get("valkey_reproduction_profiles", [])
    if (not isinstance(profiles, list) or any(not isinstance(name, str) for name in profiles)
            or len(profiles) != len(set(profiles))
            or set(profiles) - {"published-as-written", "matched-ram"}
            or profiles and not {"valkey_tcp", "valkey_rdma"} <= set(backends)):
        raise ValueError("native Valkey profiles require both TCP and RDMA")
    live = _allow_live_nvme or spec.get("mode") == "standard-with-live-nvmeof"
    supported = set(BACKENDS) | PORTABLE_BACKENDS | (NVME_BACKENDS if live else set())
    backends = select_backends(None, backends, supported)
    tiers, cohorts, cache_spec, cache_tiers, shards, presence, legacy = _cell_dimensions(spec, backends)
    if spec.get("shapes") == "contract_core" and any(
            value is not None for value in (tiers, cohorts, cache_spec, shards, legacy)):
        raise ValueError("cell selectors require the standard matrix")
    if "shapes" in spec and spec["shapes"] != "contract_core":
        raise ValueError("shapes must be contract_core")
    if "arms" in spec:
        allowed = {
            "tidehunter_nvme_tcp": ("synchronous", "native"),
            "tidehunter_nvme_rdma": ("synchronous", "native"),
            "native": ("value_wal_barrier", "page_cache"),
            "valkey_rdma": ("synced", "os_buffered", "periodic_sync"),
            "valkey_tcp": ("synced",), "kvrocks": ("synced", "page_cache")}
        arms = spec["arms"]
        if "shapes" not in spec:
            raise ValueError("arms requires shapes")
        if not isinstance(arms, dict) or set(arms) != set(backends):
            raise ValueError("arms must name every selected backend exactly once")
        for backend, names in arms.items():
            if (backend not in allowed or not isinstance(names, list) or not names
                    or any(not isinstance(name, str) or name not in allowed[backend] for name in names)
                    or len(names) != len(set(names))):
                raise ValueError("invalid arms for " + backend)
            if backend not in TRANSPORTS and backend != "native":
                for name in names:
                    ack_contract.selected(backend, name)
    rates = spec["offered_rates"]
    if set(rates) != {1000, 10000, 50000} or len(rates) != 3 or any(type(rate) is not int for rate in rates):
        raise ValueError("full campaign requires all three offered rates without duplicates")
    diagnostics = spec.get("diagnostics", {})
    if (not isinstance(diagnostics, dict)
            or set(diagnostics) - {"write_profile_limit", "read_profile_limit", "write_timeline_limit", "write_timeline_sample_every", "valkey_profile_limit"}
            or ("diagnostics" in spec and not diagnostics)
            or any(type(value) is not int or not 0 <= value <= 65536
                   for key, value in diagnostics.items() if key != "write_timeline_sample_every")):
        raise ValueError("diagnostics limits must be integers between 0 and 65536")
    stride = diagnostics.get("write_timeline_sample_every", 1)
    if type(stride) is not int or not 1 <= stride <= 1_000_000:
        raise ValueError("write_timeline_sample_every must be an integer between 1 and 1000000")
    stride_option = ({"write_timeline_sample_every": stride}
                     if "write_timeline_sample_every" in diagnostics else {})
    diagnostics = {"write_profile_limit": diagnostics.get("write_profile_limit", 0),
                   "read_profile_limit": diagnostics.get("read_profile_limit", 0),
                   "write_timeline_limit": diagnostics.get("write_timeline_limit", 0),
                   "valkey_profile_limit": diagnostics.get("valkey_profile_limit", 0)}
    diagnostics.update(stride_option)
    if spec.get("shapes") == "contract_core":
        if spec.get("mode", "standard") not in ("standard", "standard-with-live-nvmeof"):
            raise ValueError("contract_core requires a standard campaign")
        base = {key: value for key, value in spec.items() if key not in ("shapes", "arms")}
        base.update(mode="standard", max_cases=2000, native_durability_cohort=False)
        if mid_contract:
            base["value_sizes"] = [64, 256, 1024, 8192, 65536]
        sources = make_matrix(base, _allow_live_nvme=_allow_live_nvme or spec.get("mode") == "standard-with-live-nvmeof")
        return _contract_core_matrix(spec, sources)
    if spec.get("mode") == "standard-with-live-nvmeof":
        jobs = make_matrix({**spec, "mode": "standard", "native_durability_cohort": False},
                           _allow_live_nvme=True)
        if spec.get("native_durability_cohort"):
            jobs += [job | {"durability_tier": "native", "case_id": job["case_id"] + "-durability-native"}
                     for job in jobs if job["backend"] in NVME_BACKENDS and job["cohort"] == "primary_rf1"
                     and job["durability_tier"] == "synchronous" and job["profile"] in
                     ("point-mixed", "read-many32", "write-concurrent")]
        if len(jobs) > spec["max_cases"]:
            raise ValueError(f"matrix contains {len(jobs)} cases, exceeding explicit max_cases")
        return jobs
    if spec.get("mode", "standard") != "standard":
        raise ValueError("unknown cloud campaign mode")
    profiles = [
        ("point-mixed", mix(read=45, put=45, delete=5, missing_read=5), 1, 8192),
        ("read-concurrent", mix(read=100), 16, 8192),
        ("write-concurrent", mix(put=100), 16, 4096),
        ("read-many32", mix(get_many=100), 16, 2048),
    ]
    jobs, read_jobs, fast_read_jobs, async_write_jobs = [], [], [], []
    for repeat in range(spec["repeats"]):
        order = list(backends)
        random.Random(spec["seed"] + repeat).shuffle(order)
        for backend in order:
            block = []
            def add(label, size, operation_mix, concurrency, count, *, cohort="primary_rf1",
                    rate=None, distribution="uniform", keys=None, cache=0, warmup=512):
                job = {"backend": backend, "repeat": repeat, "profile": label,
                    "cohort": cohort, "value_size": size, "keys": keys or spec["keys"],
                    "mix": operation_mix, "concurrency": concurrency, "measurement_operations": count,
                    "warmup_operations": warmup, "offered_ops_per_second": rate,
                    "distribution": distribution, "coordinator_cache_bytes": cache,
                    "drop_os_caches": cohort == "cold_os_cache",
                    "native_durability": "page_cache" if cohort == "native_pagecache" else "value_wal_barrier"}
                if backend == "native":
                    job["native_wal_geometry"] = "native_default"
                if backend in NVME_BACKENDS:
                    job["nvmeof_route"] = "live"
                if backend in TRANSPORTS:
                    job["owner_read_resident_first"] = cohort != "cold_os_cache"
                block.append(job)
            for size in sizes:
                for label, operation_mix, concurrency, count in profiles:
                    add(label, size, operation_mix, concurrency, count)
                # External comparators lacking atomic batches cannot join this cohort.
                if _allow_live_nvme and (backend == "native" or backend in TRANSPORTS):
                    add("write-batch32", size, mix(put_batch=100), 16, 2048)
            for rate in rates:
                add(f"offered-{rate}", 1024, mix(read=70, put=30), 32,
                    rate * spec["offered_seconds"], rate=rate)
            add("zipf-read", 1024, mix(read=100), 16, 8192, distribution={"zipf": {"exponent": 0.99}})
            # A large finite dataset plus a quiescent OS-cache drop is not called
            # an all-NVMe population: engine block caches still exist and I/O is observed.
            add("cold-os-large", 65536, mix(read=100), 16, 4096,
                cohort="cold_os_cache", keys=131072, warmup=0)
            if backend in TRANSPORTS:
                for size in (256, 8192):
                    add("coordinator-cache", size, mix(read=100), 1, 8192,
                        cohort="coordinator_cache_configured", cache=128 * 1024**2, warmup=1024)
            if backend == "native":
                for size in sizes:
                    for label, operation_mix, concurrency, count in (profiles[0], profiles[3]):
                        add(label, size, operation_mix, concurrency, count, cohort="native_pagecache")
                for job in block:
                    if job["cohort"] == "primary_rf1" and job["profile"] == "write-concurrent":
                        async_write_jobs.append(job | {"cohort": "native_async_write",
                                                       "native_durability": "page_cache"})
            primary = [job for job in block if job["cohort"] == "primary_rf1"]
            extra = [job for job in block if job["cohort"] not in ("primary_rf1", "cold_os_cache")]
            cold = [job for job in block if job["cohort"] == "cold_os_cache"]
            # Match the common workload/overwrite history exactly across stores.
            random.Random(spec["seed"] ^ (repeat << 8)).shuffle(primary)
            random.Random(spec["seed"] ^ (repeat << 8)).shuffle(extra)
            diagnostic_jobs = []
            if diagnostics["write_profile_limit"] and backend in ("native", *TRANSPORTS):
                diagnostic_jobs = [job | {"cohort": "write_stage_diagnostics",
                    "diagnostics": {"write_profile_limit": diagnostics["write_profile_limit"]}}
                    for job in primary if job["value_size"] == 1024 and job["profile"] == "write-concurrent"]
            if diagnostics["read_profile_limit"] and backend in TRANSPORTS:
                sources = [job for job in primary
                           if (job["value_size"], job["profile"]) in
                           ((1024, "read-concurrent"), (8192, "read-many32"))]
                sources += [job for job in extra if job["value_size"] == 8192
                            and job["cohort"] == "coordinator_cache_configured"]
                read_jobs += [job | {"cohort": "read_stage_diagnostics",
                    "diagnostic_source_cohort": job["cohort"],
                    "diagnostics": {"read_profile_limit": diagnostics["read_profile_limit"]}}
                    for job in sources]
            jobs.extend(primary + extra + diagnostic_jobs + cold)
    # Keep every pre-existing case ID and its derived namespace stable.
    jobs.extend(read_jobs)
    jobs.extend(fast_read_jobs)
    jobs.extend(async_write_jobs)
    if diagnostics["write_timeline_limit"]:
        jobs.extend(job | {"cohort": "write_timeline_diagnostics",
                           "diagnostics": {"write_profile_limit": 0,
                                           "write_timeline_limit": diagnostics["write_timeline_limit"],
                                           **({"write_timeline_sample_every": diagnostics["write_timeline_sample_every"]}
                                              if "write_timeline_sample_every" in diagnostics else {})}}
                    for job in list(jobs) if job["backend"] in TRANSPORTS
                    and job["cohort"] == "primary_rf1"
                    and job["value_size"] == 1024 and job["profile"] == "write-concurrent")
    if diagnostics["valkey_profile_limit"]:
        jobs.extend(job | {"cohort": "valkey_client_diagnostics",
                           "diagnostic_source_cohort": job["cohort"],
                           "diagnostics": {"valkey_profile_limit": diagnostics["valkey_profile_limit"]}}
                    for job in list(jobs) if job["backend"] in ("valkey_tcp", "valkey_rdma")
                    and job["cohort"] == "primary_rf1"
                    and job["value_size"] in (1024, 8192)
                    and job["profile"] in ("read-concurrent", "write-concurrent", "read-many32"))
    if cohorts is not None:
        absent = set(cohorts) - {job["cohort"] for job in jobs}
        if absent:
            raise ValueError("cohorts select no cells: " + ", ".join(sorted(absent)))
        jobs = [job for job in jobs if job["cohort"] in cohorts]
    # W1 parity: the distributed owner WAL uses the native geometry unless the
    # reviewed spec names another prepared geometry. The controller validates the
    # prepared fragment and file bytes against this name.
    if spec.get("owner_wal_geometry") is not None:
        geometry = spec["owner_wal_geometry"]
        if geometry not in ("native_default", "research", "sui_harness", "paper"):
            raise ValueError("owner_wal_geometry must name a prepared geometry")
        for job in jobs:
            if job["backend"] in TRANSPORTS:
                job["owner_wal_geometry"] = geometry
    jobs = _expand_cells(jobs, tiers, cache_spec, cache_tiers, shards, presence)
    if presence == "legacy" and not any(job["mix"]["delete"] for job in jobs):
        raise ValueError("oracle_presence=legacy requires a delete in the mix")
    jobs = _assign_case_ids(jobs, legacy, tiers)
    if spec.get("headline_repeats") is not None:
        jobs.extend(_headline_repeats(jobs, spec["headline_repeats"]))
    if spec.get("queue_cells") is not None:
        jobs.extend(_queue_cells(jobs, spec["queue_cells"]))
    if spec.get("cell_series") is not None:
        jobs.extend(_cell_series(list(jobs), spec["cell_series"]))
    if spec.get("drop_synchronous_reads"):
        if spec["drop_synchronous_reads"] is not True:
            raise ValueError("drop_synchronous_reads must be true when present")
        # Reads never touch the durability path, so a pure-read cell is the same
        # work at both tiers. One native-tier copy stays and its rows are labelled
        # read-path-tier-independent; the synchronous copy is dropped. Cells keep
        # their assigned ids, so surviving rows stay comparable.
        jobs = [job for job in jobs
                if (job.get("durability_tier") != "synchronous" or not _pure_read(job)
                    or job.get("keep_synchronous_tier") is True)]
        for job in jobs:
            if _pure_read(job):
                job["read_tier_independent"] = True
    if len(jobs) > spec["max_cases"]:
        raise ValueError(f"matrix contains {len(jobs)} cases, exceeding explicit max_cases")
    return jobs


HEADLINE_REPEAT_KEYS = frozenset(("profiles", "value_size", "concurrency", "repeats"))


def _headline_repeats(jobs, selector):
    """Append extra repeats of named r0 cells without touching the r0 cells.

    Every clone keeps the reviewed workload and the r0 legacy case number; only
    the repeat index and the repeat field of the case id change.
    """
    if not isinstance(selector, dict) or set(selector) != HEADLINE_REPEAT_KEYS:
        raise ValueError("headline_repeats requires its exact schema")
    profiles = selector["profiles"]
    size, concurrency, repeats = selector["value_size"], selector["concurrency"], selector["repeats"]
    if (not isinstance(profiles, list) or not profiles or len(set(profiles)) != len(profiles)
            or any(not isinstance(name, str) for name in profiles)
            or type(size) is not int or type(concurrency) is not int
            or not isinstance(repeats, list) or not repeats or len(set(repeats)) != len(repeats)
            or any(type(index) is not int or not 1 <= index <= 9 for index in repeats)):
        raise ValueError("headline_repeats requires named profiles, a size, a concurrency and repeat indices")
    selected = [job for job in jobs if job["profile"] in profiles
                and job["value_size"] == size and job["concurrency"] == concurrency]
    if ({job["profile"] for job in selected} != set(profiles)
            or any(job["repeat"] != 0 for job in selected)
            or len({(job["profile"], job.get("durability_tier"), job["cohort"]) for job in selected})
            != len(selected)):
        raise ValueError("headline_repeats must name distinct r0 cells")
    clones = []
    for index in repeats:
        for job in selected:
            fields = job["case_id"].split("-")
            positions = [position for position, field in enumerate(fields)
                         if field == f"r{job['repeat']}"]
            if len(positions) != 1:
                raise ValueError("headline r0 cell carries no unique repeat index")
            fields[positions[0]] = f"r{index}"
            clones.append({**copy.deepcopy(job), "repeat": index,
                           "case_id": "-".join(fields)})
    return clones


QUEUE_CELL_KEYS = frozenset(("profiles", "value_size", "concurrency", "tier", "io_queues"))


def _queue_cells(jobs, selector):
    """Append queue-width probes cloned from their r0 cells.

    Each clone keeps every field of the matching r0 cell and changes only the
    live NVMe-oF queue count and the case id suffix. The native twin has no
    NVMe-oF queues, so it never mirrors these cells.
    """
    if not isinstance(selector, dict) or set(selector) != QUEUE_CELL_KEYS:
        raise ValueError("queue_cells requires its exact schema")
    profiles = selector["profiles"]
    size, concurrency = selector["value_size"], selector["concurrency"]
    tier, queues = selector["tier"], selector["io_queues"]
    if (not isinstance(profiles, list) or not profiles or len(set(profiles)) != len(profiles)
            or any(not isinstance(name, str) for name in profiles)
            or type(size) is not int or type(concurrency) is not int
            or tier not in DURABILITY_TIERS
            or not isinstance(queues, list) or not queues or len(set(queues)) != len(queues)
            or any(type(count) is not int or not 1 <= count <= 16 for count in queues)):
        raise ValueError("queue_cells requires named profiles, a size, a concurrency, a tier and queue counts")
    selected = [job for job in jobs if job["profile"] in profiles
                and job["value_size"] == size and job["concurrency"] == concurrency
                and job["repeat"] == 0 and job.get("durability_tier") == tier]
    if ({job["profile"] for job in selected} != set(profiles)
            or any(job["repeat"] != 0 for job in selected)
            or any(job.get("live_io_queues") is not None for job in selected)
            or len({(job["profile"], job["cohort"]) for job in selected}) != len(selected)):
        raise ValueError("queue_cells must name distinct r0 cells at the selected tier")
    by_profile = {job["profile"]: job for job in selected}
    clones = []
    for profile in profiles:
        source = by_profile[profile]
        for count in queues:
            clones.append({**copy.deepcopy(source), "live_io_queues": count,
                           "case_id": source["case_id"] + f"-q{count}"})
    return clones


CELL_SERIES_KEYS = frozenset(("profiles", "cohort", "value_size", "repeat", "suffix", "overrides"))


READ_OPERATIONS = ("read", "get_many", "missing_read")
MUTATION_OPERATIONS = ("put", "delete", "put_batch")


def _pure_read(job):
    """A cell whose workload never mutates: its result cannot depend on the tier.

    Every read kind counts, not only scalar reads: `read-many32` is a get_many-only
    batch cell, and a mutation-free batch read never reaches the durability path
    either.
    """
    mix = job.get("mix") or {}
    return (any(mix.get(kind, 0) for kind in READ_OPERATIONS)
            and not any(mix.get(kind, 0) for kind in MUTATION_OPERATIONS))


def drop_synchronous_reads_spec():
    """The spec key value of a matrix that keeps one tier-independent read copy."""
    return True
# Optional durability-tier filter: a series that must run on one tier only names it.
CELL_SERIES_OPTIONAL_KEYS = frozenset(("tiers",))


def _cell_series(jobs, series):
    """Append reviewed one-variable probes cloned from named r0 cells.

    Each clone keeps every field of its source cell and changes only the fields in
    `overrides`. Clones are appended after case-id assignment, so no existing
    cell moves and its id, derived namespace and bytes stay identical. The
    `series_suffix` field names the probe for the case id and for the native
    twin, which re-derives the id from the source cell.
    """
    if not isinstance(series, list) or not series:
        raise ValueError("cell_series requires a reviewed list")
    appended = []
    for entry in series:
        if (not isinstance(entry, dict) or not CELL_SERIES_KEYS <= set(entry)
                or set(entry) - CELL_SERIES_KEYS - CELL_SERIES_OPTIONAL_KEYS):
            raise ValueError("cell_series entries require profiles, cohort, value_size, repeat, suffix and overrides")
        tiers = entry.get("tiers")
        if tiers is not None and (not isinstance(tiers, list) or not tiers
                                  or len(set(tiers)) != len(tiers)
                                  or set(tiers) - set(DURABILITY_TIERS)):
            raise ValueError("cell_series tiers must name reviewed durability tiers")
        profiles, cohort = entry["profiles"], entry["cohort"]
        size, repeat = entry["value_size"], entry["repeat"]
        suffix, overrides = entry["suffix"], entry["overrides"]
        if (not isinstance(profiles, list) or not profiles or len(set(profiles)) != len(profiles)
                or any(not isinstance(name, str) for name in profiles)
                or not isinstance(cohort, str) or cohort not in MATRIX_COHORTS
                or type(size) is not int or type(repeat) is not int or repeat < 0
                or not isinstance(suffix, str) or re.fullmatch(r"[a-z0-9][a-z0-9-]*", suffix) is None
                or not isinstance(overrides, dict) or not overrides
                or set(overrides) & {"case_id", "profile", "cohort", "value_size", "repeat", "series_suffix"}):
            raise ValueError("invalid cell_series entry")
        selected = [job for job in jobs if job["profile"] in profiles and job["cohort"] == cohort
                    and job["value_size"] == size and job["repeat"] == repeat
                    and (tiers is None or job.get("durability_tier") in tiers)
                    and job.get("live_io_queues") is None
                    and job.get("live_poll_queues") is None
                    and job.get("cpu_dma_latency") is None
                    and "series_suffix" not in job and "diagnostics" not in job]
        if {job["profile"] for job in selected} != set(profiles):
            raise ValueError("cell_series names a cell the matrix does not contain")
        present = {job.get("durability_tier") for job in selected}
        missing = (set(tiers) - present) if tiers is not None else set()
        if missing:
            # A pure-read source keeps only its tier-independent native copy, so
            # an explicit two-tier series synthesizes the missing tier from the
            # same source cell; only the tier field and its case-id label change.
            if len(missing) != 1 or not present:
                raise ValueError("cell_series can synthesize one missing tier")
            tier = next(iter(missing))
            base = [job for job in selected if job.get("durability_tier") in present]
            for job in base:
                fields = job["case_id"].split("-")
                positions = [index for index, field in enumerate(fields)
                             if field == job.get("durability_tier")]
                if len(positions) != 1:
                    raise ValueError("cell_series source case id carries no unique tier")
                fields[positions[0]] = tier
                selected.append({**copy.deepcopy(job), "durability_tier": tier,
                                 "case_id": "-".join(fields)})
        pairs = {(job["profile"], job.get("durability_tier")) for job in selected}
        if len(pairs) != len(selected):
            raise ValueError("cell_series names a repeated cell")
        present = {tier for _, tier in pairs}
        if any({tier for profile, tier in pairs if profile == name} != present for name in profiles):
            raise ValueError("cell_series sources differ in their durability tiers")
        for job in selected:
            clone = {**copy.deepcopy(job), **copy.deepcopy(overrides),
                     "series_suffix": suffix,
                     "case_id": job["case_id"] + "-" + suffix}
            # A one-variable probe must measure the engine, never the per-flight
            # read profile: that profile costs about 56 us on each of its first
            # 4096 traced calls and would distort the probe's own p99. The knob
            # stays a job field so the native twin still mirrors the probe.
            clone.setdefault("read_profile", "off")
            if tiers is not None and "synchronous" in tiers:
                # A pure-read cell keeps only its native copy by default; a series
                # that names both tiers asks for the synchronous copy explicitly.
                clone["keep_synchronous_tier"] = True
            appended.append(clone)
    return appended


# Native single-host twin of the five-owner two-tier matrix. Every reviewed
# distributed cell becomes one native cell on one host with the same workload
# fields. The durability mapping keeps the comparison fair: the distributed
# `native` tier acknowledges before its sync, so its native twin uses
# `page_cache`; the distributed `synchronous` tier persists once per covering
# group, so its twin uses `value_wal_group_barrier` (one covering persist shared
# by concurrent callers), never the per-call `value_wal_barrier`.
NATIVE_TWIN_MODE = "native-twin"
NATIVE_TWIN_TOPOLOGY = "one-host-in-process-client"
NATIVE_TWIN_CELLS = 96
NATIVE_TWIN_MACHINE = "z4m-highmem-16"
NATIVE_TWIN_CASE_PREFIX = "5n-"
NATIVE_TWIN_DURABILITY = {"synchronous": "value_wal_group_barrier", "native": "page_cache"}
NATIVE_TWIN_CASE_LABELS = {"value_wal_group_barrier": "group_barrier", "page_cache": "page_cache"}
NATIVE_TWIN_WAL_GEOMETRY = "native_default"
NATIVE_TWIN_SPEC_KEYS = frozenset((
    "schema_version", "mode", "seed", "repeats", "value_sizes", "backends", "keys",
    "max_cases", "offered_rates", "offered_seconds", "case_deadline_seconds",
    "hard_deadline_seconds", "export_reserve_seconds", "owner_hosts", "machine_type",
    "topology", "capture_block_sizes", "native_twin"))
NATIVE_TWIN_BLOCK_KEYS = frozenset((
    "source_spec", "source_matrix_sha256", "matrix_sha256", "case_prefix",
    "durability", "case_labels", "native_wal_geometry"))


def matrix_digest(jobs):
    return hashlib.sha256(json.dumps(jobs, sort_keys=True, separators=(",", ":")).encode()).hexdigest()


def native_twin_jobs(source_jobs, twin):
    """Map each reviewed distributed cell to its native cell, workload unchanged."""
    durability, labels = twin["durability"], twin["case_labels"]
    source_prefix = twin["source_spec"]["legacy_case_ids"]["prefix"]
    pattern = re.compile(re.escape(source_prefix) + r"(\d{4})-[A-Za-z0-9_-]+$")
    jobs = []
    for job in source_jobs:
        if (job.get("live_io_queues") is not None
                or job.get("live_poll_queues")
                or job.get("cpu_dma_latency")
                or ("diagnostics" in job
                    and not job["diagnostics"].get("write_profile_limit"))
                or job.get("read_profile") not in (None, "off")
                or job.get("case_kind") in FLOOR_CASE_KINDS):
            # Initiator probes (queue width, polled queues), the PM QoS arm and the
            # read-profile cells need the distributed fleet; the one-host native
            # twin has no initiator, no owner, and no remote profile, so it never
            # mirrors them.
            continue
        if job["backend"] not in NVME_BACKENDS:
            raise ValueError("native twin derives from live NVMe-oF cells only")
        tier = job.get("durability_tier")
        if tier not in durability:
            raise ValueError("distributed cell carries no reviewed durability tier")
        match = pattern.fullmatch(str(job.get("case_id")))
        if match is None:
            raise ValueError("distributed cell does not carry its legacy case number")
        native = {**job, "backend": "native",
                  "native_durability": durability[tier],
                  "native_wal_geometry": twin["native_wal_geometry"]}
        if job.get("offered_ops_per_second") is None:
            # The twin is one in-process client: a closed-loop cell keeps its
            # calls in flight on the caller instead of one worker hop per call
            # (~concurrency in flight, not 0.3-0.9). Open-loop cells pace by
            # arrival time and keep the source settings.
            native["caller_dispatch"] = True
            native["client_shards"] = job["concurrency"]
        for name in ("durability_tier", "nvmeof_route", "owner_read_resident_first",
                     "owner_wal_geometry", "live_max_inflight_requests"):
            native.pop(name, None)
        suffix = native.get("series_suffix")
        native["case_id"] = "-".join((
            twin["case_prefix"] + match.group(1), "native", str(native["value_size"]),
            native["profile"], native["cohort"], labels[durability[tier]],
            "r" + str(native["repeat"]))) + (f"-{suffix}" if suffix else "")
        jobs.append(native)
    return jobs


def native_twin_matrix(spec):
    """Build the native twin from the embedded reviewed distributed matrix.

    The spec carries the distributed source so the generator never keeps a
    second copy of the reviewed matrix. Both digests bind the derivation: the
    source digest names the five-owner cells, and the matrix digest names the
    native cells in this exact order.
    """
    if not isinstance(spec, dict) or set(spec) != NATIVE_TWIN_SPEC_KEYS:
        raise ValueError("native twin spec requires its exact schema")
    twin = spec["native_twin"]
    if not isinstance(twin, dict) or set(twin) != NATIVE_TWIN_BLOCK_KEYS:
        raise ValueError("native twin block requires its exact schema")
    if (spec["schema_version"] != 1 or spec["mode"] != NATIVE_TWIN_MODE
            or spec["backends"] != ["native"] or spec["owner_hosts"] != 0
            or spec["machine_type"] != NATIVE_TWIN_MACHINE
            or spec["topology"] != NATIVE_TWIN_TOPOLOGY
            or spec["max_cases"] != NATIVE_TWIN_CELLS):
        raise ValueError("native twin requires its reviewed one-host layout")
    if (twin["case_prefix"] != NATIVE_TWIN_CASE_PREFIX
            or twin["durability"] != NATIVE_TWIN_DURABILITY
            or twin["case_labels"] != NATIVE_TWIN_CASE_LABELS
            or twin["native_wal_geometry"] != NATIVE_TWIN_WAL_GEOMETRY):
        raise ValueError("native twin mapping differs from the reviewed mapping")
    source_spec = dict(twin["source_spec"])
    if "suite" in source_spec or "native_twin" in source_spec:
        raise ValueError("native twin source must be the plain distributed matrix")
    source = make_matrix(source_spec)
    if matrix_digest(source) != twin["source_matrix_sha256"]:
        raise ValueError("native twin source differs from the reviewed distributed matrix")
    jobs = native_twin_jobs(source, twin)
    if len(jobs) != NATIVE_TWIN_CELLS or matrix_digest(jobs) != twin["matrix_sha256"]:
        raise ValueError("native twin differs from the reviewed matrix")
    return jobs


def _contract_core_matrix(spec, sources):
    live_settings = {}
    if "tidehunter_nvme_rdma" in spec["backends"]:
        live = _clone_source(make_focused_matrix("nvmeof_path_compact"), "G18W",
                             "tidehunter_nvme_rdma", durability_tier="native",
                             diagnostics=None, measurement_operations=4096)
        live_settings = {key: live[key] for key in (*NVMEOF_PATH_LIVE_SETTING_KEYS, *NVMEOF_PATH_OPTIONAL_LIVE_SETTING_KEYS) if key in live}
        live_settings.update(owner_count=5, history_persistence="wal_replay",
                             live_lease_ahead=True, live_polled_writes=False)
    jobs = []
    selected_sizes = spec["value_sizes"] if spec["value_sizes"] == [512, 4096] else [1024, 65536]
    for source in sources:
        if (source["cohort"] != "primary_rf1" or source["value_size"] not in (1024, 65536)
                or source["profile"] not in ("write-concurrent", "read-concurrent")):
            continue
        writing = source["profile"] == "write-concurrent"
        shapes = [copy.deepcopy(source), {**copy.deepcopy(source),
                  "profile": "write-c1" if writing else "read-c1", "concurrency": 1}]
        for shape in shapes:
            shape["value_size"] = selected_sizes[(1024, 65536).index(source["value_size"])]
        if writing and source["value_size"] == 1024 and source["repeat"] == 0:
            shapes.append({**copy.deepcopy(source), "profile": "write-sustained",
                           "measurement_operations": 200000})
            shapes[-1]["value_size"] = selected_sizes[0]
        backend = source["backend"]
        # A Tidehunter source already carries the spec's tier (make_matrix stamped it).
        default = source["durability_tier"] if backend in TRANSPORTS else (
            "value_wal_barrier" if backend == "native" else "synced")
        arms = spec.get("arms", {}).get(backend, [default])
        for shape in shapes:
            for arm in arms if writing else arms[:1]:
                job = copy.deepcopy(shape)
                if backend in TRANSPORTS:
                    job["durability_tier"] = arm
                    job["history_persistence"] = "wal_replay"
                    # No cell here names read lanes, so the engine resolves the
                    # automatic count instead of a pinned 2.
                    job.pop("read_lanes", None)
                elif backend == "native":
                    job["native_durability"] = arm
                elif arm != "synced":
                    job["ack_contract"] = ack_contract.selected(backend, arm)
                if backend == "tidehunter_nvme_rdma":
                    job.update(live_settings)
                route = "-live-nvmeof" if job.get("nvmeof_route") == "live" else ""
                lanes = job.get("read_lanes")
                lane_field = ("" if backend not in TRANSPORTS else
                              "-lanesauto" if lanes is None else f"-lanes{lanes}")
                job["case_id"] = (f"{len(jobs):04d}-{backend}-{job['value_size']}-{job['profile']}-"
                                  f"{job['cohort']}-r{job['repeat']}-{arm}{route}{lane_field}")
                jobs.append(job)
    if len(jobs) > spec["max_cases"]:
        raise ValueError(f"matrix contains {len(jobs)} cases, exceeding explicit max_cases")
    return jobs


FOCUSED_SELECTIONS = ("valkey_rdma_reads", *NVMEOF_PATH_SELECTIONS, *TOOL_SELECTIONS,
                      "campaign_b_w1", "campaign_b_w2", "campaign_b_w4_k",
                      "campaign_b_w4_k_rehearsal")
FOCUSED_COUNTS = {"nvmeof_path_compact": 123, "nvmeof_path_core": 53, "nvmeof_path_fix": 29,
                  "nvmeof_first_put": 12, "nvmeof_contracts": 30, "nvmeof_contracts_crossing": 31,
                  "nvmeof_contracts_crossing2": 32, "nvmeof_parallel_writes": 44, "nvmeof_single_caller": 20, "valkey_rdma_reads": 22,
                  "nvmeof_reads_geometry": 74, "nvmeof_reads_geometry_rest": 20, "nvmeof_reads_geometry_rest2": 18}
FOCUSED_COUNTS["nvmeof_f6"] = 42
FOCUSED_COUNTS["nvmeof_f6b"] = 58
FOCUSED_COUNTS["nvmeof_f8"] = 36
FOCUSED_COUNTS.update(nvmeof_m3_t1=8, nvmeof_m3_t2_2=8, nvmeof_m3_t2_5=8)
FOCUSED_COUNTS["nvmeof_p9_small_put"] = 7
FOCUSED_COUNTS["nvmeof_p9_write_engine"] = 18
FOCUSED_COUNTS["nvmeof_p13_write_engine"] = 50
FOCUSED_COUNTS[REDRAIN_AB_SELECTION] = 20
FOCUSED_COUNTS[Q0_SELECTION] = 60
FOCUSED_COUNTS["campaign_b_w1"] = 37
FOCUSED_COUNTS["campaign_b_w2"] = 6
FOCUSED_COUNTS["campaign_b_twin"] = 4
FOCUSED_COUNTS["campaign_b_w3"] = 103
FOCUSED_COUNTS["campaign_b_w3_rehearsal"] = 33
FOCUSED_COUNTS["campaign_b_w4_k"] = 26
FOCUSED_COUNTS["campaign_b_w4_k_rehearsal"] = 21
FOCUSED_COUNTS["campaign_b_w4_k_twin"] = 12
FOCUSED_COUNTS["campaign_b_w4_k_twin_k3"] = 6
FOCUSED_COUNTS["nvmeof_f7_highmem32"] = 8
FOCUSED_COUNTS["nvmeof_f9_tools"] = 34
NVMEOF_PATH_NATIVE_SETTING_KEYS = ("native_shards", "native_wal_geometry")
NVMEOF_PATH_REMOTE_SETTING_KEYS = ("owner_count", "owner_polling", "owner_wal_geometry", "history_persistence")
NVMEOF_PATH_LIVE_SETTING_KEYS = (*NVMEOF_PATH_REMOTE_SETTING_KEYS, "nvmeof_route", "nvmeof_target",
                                "target_io", "live_write_mode", "live_export_mode", "live_inline_reads",
                                "live_io_queues", "live_io_queue_size", "live_poll_queues",
                                "live_lease_ahead", "live_polled_writes")
NVMEOF_PATH_OPTIONAL_LIVE_SETTING_KEYS = ("live_leased_write_window", "live_max_inflight_requests",
                                        "coordinator_read_memory_allowance_bytes", "live_leased_sync",
                                        "live_pin_read_lanes",
                                        "live_leased_flush_min_frame_bytes")
NVMEOF_PATH_SETTING_KEYS = {
    "native": NVMEOF_PATH_NATIVE_SETTING_KEYS,
    # Compact/core documents predate the two fix-selection settings.
    "tidehunter_nvme_rdma": NVMEOF_PATH_LIVE_SETTING_KEYS[:-2],
}
_FOCUSED_GROUP_COUNTS = {
    "nvmeof_path_compact": {"G18N": 32, "G18W": 19, "G18R": 24, "G18M": 18, "G18B": 22, "G18X": 8},
    "nvmeof_path_core": {"G18N": 17, "G18W": 11, "G18R": 12, "G18M": 7, "G18B": 4, "G18X": 2},
    "nvmeof_path_fix": {"G19W": 15, "G19R": 5, "G19N": 8, "G19X": 1},
    "nvmeof_first_put": {"G20W": 9, "G20R": 1, "G20N": 2},
    "nvmeof_contracts": {"G21W": 12, "G21R": 8, "G21N": 10},
    "nvmeof_contracts_crossing": {"G21W": 12, "G21R": 8, "G21N": 10, "G22W": 1},
    "nvmeof_contracts_crossing2": {"G21W": 12, "G21R": 8, "G21N": 10, "G22W": 2},
    "nvmeof_parallel_writes": {"G23W": 32, "G23X": 6, "G23N": 6},
    "nvmeof_single_caller": {"G28W": 8, "G28C": 8, "G28N": 4},
    "nvmeof_f6": {"G29W": 20, "G29X": 6, "G29R": 8, "G29G": 4, "G24M": 4},
    "nvmeof_f6b": {"G31W": 24, "G31H": 8, "G31S": 2, "G31X": 6, "G31G": 18},
    "nvmeof_f8": {"G32W": 16, "G32H": 8, "G32S": 4, "G32N": 8},
    "nvmeof_m3_t1": {"G33W": 3, "G33R": 4, "G33M": 1},
    "nvmeof_m3_t2_2": {"G33W": 3, "G33R": 4, "G33M": 1},
    "nvmeof_m3_t2_5": {"G33W": 3, "G33R": 4, "G33M": 1},
    "nvmeof_p9_small_put": {"G34W": 7},
    "nvmeof_p9_write_engine": {"G35W": 12, "G35R": 2, "G35S": 4},
    "nvmeof_p13_write_engine": {"G35W": 16, "G35R": 2, "G35S": 32},
    REDRAIN_AB_SELECTION: {"G36W": 16, "G36T": 4},
    Q0_SELECTION: {"G37W": 48, "G37S": 12},
    "nvmeof_f7_highmem32": {"G30R": 4, "G30S": 2, "G30W": 2},
    "nvmeof_reads_geometry": {"G24R": 24, "G24Q": 24, "G24L": 2, "G24P": 2,
                              "G24S": 2, "G24M": 2, "G24C": 6, "G24W": 8, "G24N": 4},
    "nvmeof_reads_geometry_rest": {"G24M": 2, "G24C": 6, "G24W": 8, "G24N": 4},
    "nvmeof_reads_geometry_rest2": {"G24C": 6, "G24W": 8, "G24N": 4},
    "valkey_rdma_reads": {"G25R": 12, "G25M": 2, "G25A": 8},
    "nvmeof_f9_tools": {"G33F": 8, "G33A": 26},
    "campaign_b_w1": {"CB1": 30},
    "campaign_b_w2": {"CB2": 6},
    "campaign_b_twin": {"CBT": 4},
}


def selection_owner_hosts(selection):
    """Return the reviewed layout's owner host count."""
    if selection in M3_SELECTIONS:
        return dict(zip(M3_SELECTIONS, (1, 2, 5, 5, 2, 2, 2, 2)))[selection]
    if selection in ("campaign_b_w1", "campaign_b_w2", "campaign_b_w3",
                     "campaign_b_w3_rehearsal", "campaign_b_w4_k",
                     "campaign_b_w4_k_rehearsal"):
        return 5
    if selection == "campaign_b_w4_paper_native":
        return 0
    if selection in ("campaign_b_w4_paper_dist", "campaign_b_w4_paper_rehearsal"):
        return 5
    if selection in ("campaign_b_twin", "campaign_b_w4_k_twin",
                     "campaign_b_w4_k_twin_k3", CAMPAIGN_B_REHEARSAL_SELECTION):
        return 0
    if selection == "fair_sui_restore":
        return 5
    if selection == "fair_sui_restore_native":
        return 0
    if selection in ("fair_nextfleet_w1a", "fair_nextfleet_w1b"):
        return 5
    if selection in ("fair_nextfleet_w3a", "fair_nextfleet_w3b"):
        return 0
    return 1


def job_owner_hosts(job):
    """Return the owner hosts required by this job."""
    # Native and these floors need at most owner 0 regardless of the fleet layout.
    if (job.get("backend") == "native" or job.get("case_kind") == "ssd_write_floor"
            or job.get("group") in ("G11N", "G11S", "G15F")):
        return 1
    count = job.get("owner_count", 5)
    if type(count) is not int or count not in LOGICAL_OWNER_COUNTS:
        raise ValueError("unsupported logical owner_count")
    if count not in (1, 5) or job.get("selection") in WRITE_ENGINE_SELECTIONS:
        active_owner_count(job)
    return 1 if job.get("owner_topology") == "colocated" else count


def focused_group_counts(selection):
    if selection not in FOCUSED_SELECTIONS:
        raise ValueError("unknown focused selection")
    groups = dict(_FOCUSED_GROUP_COUNTS[selection])
    jobs = make_focused_matrix(selection)
    for kind in {job["case_kind"] for job in jobs}:
        groups[kind] = sum(job["case_kind"] == kind for job in jobs)
    return groups


def _focused_jobs():
    """Build the frozen matrix without consulting mutable external specifications."""
    jobs = []
    def add(group, kind, repeat, backend, *, size=1024, concurrency=1,
            operation="read", tier="repeat_read", media=None, extra=None):
        profile = f"{group}-{operation}-c{concurrency}-{tier}"
        job = {"case_kind": kind,
               "selection": "nvmeof_path_compact",
               "group": group, "backend": backend, "repeat": repeat,
               "profile": profile, "cohort": "primary_rf1",
               "value_size": size, "keys": 4096, "mix": mix(**{operation: 100}),
               "concurrency": concurrency, "read_lanes": 0 if backend == "native" else (4 if concurrency >= 16 else 1),
               "measurement_operations": 4096 if tier == "first_touch" or operation == "put" else 8192,
               "warmup_operations": 0 if operation == "read" else 512,
               "offered_ops_per_second": None, "distribution": "uniform",
               "coordinator_cache_bytes": 0, "drop_os_caches": tier == "first_touch",
               "native_durability": "value_wal_barrier",
               "durability_tier": "value_wal_barrier" if backend == "native" else "synchronous",
               "target_io": "not_applicable",
               "execution": {"queue_capacity": max(128, concurrency)}}
        if backend == "native":
            job["native_wal_geometry"] = "native_default"
        if media is not None:
            job["media"] = media
            if media["history"] == "prewarm":
                job["drop_os_caches"] = False
                job["evict_mapped_wal_before_measurement"] = True
            elif media["wal_eviction"] == "selective":
                # Device-only owner arms: evict the mapped WAL, then drop the page cache at the gate.
                job["evict_mapped_wal_before_measurement"] = True
            if media["expected"] == "memory" or media["history"] == "prewarm":
                job["warmup_operations"] = job["keys"]
                job["warmup_key_sweep"] = True
        if extra:
            job.update(extra)
        # Every physical source is a single contiguous block, isolated by repeat,
        # transport, target, tier and complete case dimensions.
        identity = hashlib.sha256(json.dumps(job, sort_keys=True, separators=(",", ":")).encode()).hexdigest()[:20]
        job["case_id"] = f"{group}-r{repeat}-{identity}"
        if operation == "read" and backend == "native":
            job["sealed_dataset"] = {
                "source_id": f"focused-r{repeat}-{backend}-s{size}-seed1775-{tier}-{identity}",
                "data_id": f"focused-r{repeat}-s{size}-seed1775",
                "seed": 1775, "tier": tier, "profiled": False, "instrumentation": "none",
                "page_cache_policy": ("evict_mapped_wal_then_drop_at_measurement_gate"
                                      if job.get("evict_mapped_wal_before_measurement") and job["drop_os_caches"]
                                      else "selective_wal_eviction" if job.get("evict_mapped_wal_before_measurement")
                                      else "drop_at_measurement_gate" if tier == "first_touch" else "not_dropped"),
                "mapped_wal_eviction": ("before_measurement_gate" if job.get("evict_mapped_wal_before_measurement")
                                        else "not_requested"),
                "directness": "buffered_WAL_pagecache_or_device",
                "cold_claim": "first touch does not establish per-call device reads",
                "target_cache": "not_applicable"}
            job["measurement_key_sweep"] = tier == "first_touch" and job.get("key_order") != "random_with_replacement"
        jobs.append(job)

    def write_case(group, kind, repeat, backend, operation, size, concurrency, durability, *, extra):
        fields = {"measurement_operations": 1024 if operation == "put_batch" else 4096,
                  "durability_tier": durability}
        if backend == "native":
            fields["native_durability"] = durability
        fields.update(extra)
        add(group, kind, repeat, backend, size=size, concurrency=concurrency,
            operation=operation, extra=fields)

    def diagnostic_copy(source, field, limit, group, extra):
        job = copy.deepcopy(source)
        job["group"] = group
        job["diagnostics"] = {field: limit}
        job.update(extra)
        job.pop("case_id")
        identity = hashlib.sha256(json.dumps(job, sort_keys=True, separators=(",", ":")).encode()).hexdigest()[:20]
        job["case_id"] = f"{group}-r0-{identity}"
        jobs.append(job)

    native_settings = {"native_shards": 1, "native_wal_geometry": "native_default"}
    remote_settings = {"owner_count": 1, "owner_polling": "adaptive",
                       "owner_wal_geometry": "native_default", "history_persistence": "wal_replay"}
    live_settings = {**remote_settings, "nvmeof_route": "live", "nvmeof_target": "kernel",
                     "target_io": "buffered", "live_write_mode": "leased", "live_export_mode": "per_owner",
                     "live_inline_reads": True, "live_io_queues": 1, "live_io_queue_size": 32, "live_poll_queues": 0}
    def settings(backend):
        return dict(native_settings if backend == "native" else
                    live_settings if backend == "tidehunter_nvme_rdma" else remote_settings)
    def put(group, backend, repeat, size, concurrency, tier, operation="put", **extra):
        write_case(group, "native_op" if backend == "native" else "remote_put", repeat,
                   backend, operation, size, concurrency, tier,
                   extra={**settings(backend), "device_counters": True, "batch_size": 32, **extra})
    def read(group, backend, repeat, size, concurrency, cold=False, operation="read", **extra):
        fields = {**settings(backend), "cohort": "primary_rf1", "keys": 65536,
                  "warmup_operations": 0 if cold else 65536,
                  "warmup_key_sweep": not cold, "batch_size": 32,
                  "measurement_operations": (2048 if size == 1024 else 4096) if cold else 8192,
                  "evict_mapped_wal_before_measurement": cold}
        if cold:
            fields["key_order"] = "random_with_replacement"
        fields.update(extra)
        add(group, ("native_media_read" if cold else "native_op") if backend == "native" else "live_read",
            repeat, backend, size=size, concurrency=concurrency, operation=operation,
            tier="first_touch" if cold else "repeat_read",
            media={"expected": "cold" if cold else "memory", "history": "normal",
                   "wal_eviction": "selective" if cold else "none"}, extra=fields)
    for repeat in (0, 1):
        for size in (1024, 65536):
            for concurrency in (1, 16):
                for tier in ("page_cache", "value_wal_barrier"):
                    put("G18N", "native", repeat, size, concurrency, tier)
                for cold in (False, True):
                    read("G18N", "native", repeat, size, concurrency, cold)
                for tier in ("native", "synchronous"):
                    put("G18W", "tidehunter_nvme_rdma", repeat, size, concurrency, tier)
            for inline, polls in ((True, 0), (False, 0), (True, 1)):
                flags = {"require_media_qualified": True} if repeat == 0 and size == 65536 and inline and polls == 0 else {}
                read("G18R", "tidehunter_nvme_rdma", repeat, size, 1, True,
                     live_inline_reads=inline, live_poll_queues=polls, **flags)
            for lanes, queues, depth in ((4, 1, 32), (4, 4, 128), (8, 4, 128)):
                read("G18R", "tidehunter_nvme_rdma", repeat, size, 16, True,
                     read_lanes=lanes, live_io_queues=queues, live_io_queue_size=depth)
            for polls in (0, 1):
                read("G18M", "tidehunter_nvme_rdma", repeat, size, 1, live_poll_queues=polls)
            for queues, depth in ((1, 32), (4, 128)):
                read("G18M", "tidehunter_nvme_rdma", repeat, size, 16,
                     read_lanes=4, live_io_queues=queues, live_io_queue_size=depth)
        read("G18M", "tidehunter_nvme_rdma", repeat, 1024, 1, keys=65536,
             warmup_operations=65536, coordinator_cache_bytes=8388608,
             distribution={"zipf": {"exponent": 0.99}})
        for concurrency in (1, 16):
            for queues, depth in ((1, 32), (4, 128)):
                read("G18X", "tidehunter_nvme_rdma", repeat, 65536, concurrency, True,
                     owner_wal_geometry="sui_harness", read_lanes=1 if concurrency == 1 else 4,
                     live_io_queues=queues, live_io_queue_size=depth)
    source = next(j for j in jobs if j["group"] == "G18W" and j["repeat"] == 0
                  and j["backend"] == "tidehunter_nvme_rdma" and j["value_size"] == 1024
                  and j["concurrency"] == 1 and j["durability_tier"] == "native")
    for field in ("write_profile_limit", "write_timeline_limit"):
        diagnostic_copy(source, field, 4096, "G18W", {"owner_history_diagnostics": True})
    put("G18W", "tidehunter_nvme_rdma", 0, 1024, 16, "native", measurement_operations=200000)
    for size in (1024, 8192):
        for concurrency in (1, 16):
            for native_tier, remote_tier in (("page_cache", "native"), ("value_wal_barrier", "synchronous")):
                for backend in ("native", "tidehunter_nvme_rdma"):
                    put("G18B", backend, 0, size, concurrency,
                        native_tier if backend == "native" else remote_tier, "put_batch")
        for backend in ("native", "tidehunter_nvme_rdma"):
            read("G18B", backend, 0, size, 1, operation="get_many")
    for backend in ("native", "tidehunter_nvme_rdma"):
        read("G18B", backend, 0, 8192, 1, True, "get_many", measurement_operations=256)
    path = jobs.copy()
    def pick(group, backend, operation="read", size=1024, concurrency=1, **fields):
        return next(j for j in path if j["group"] == group and j["backend"] == backend
                    and j["repeat"] == 0 and j["value_size"] == size and j["concurrency"] == concurrency
                    and j["mix"][operation] == 100 and not j.get("diagnostics")
                    and all(j.get(k) == v for k, v in fields.items()))
    canaries = [pick("G18N", "native", "put", durability_tier="page_cache"),
                pick("G18W", "tidehunter_nvme_rdma", "put", durability_tier="native"),
                pick("G18N", "native", drop_os_caches=False),
                pick("G18M", "tidehunter_nvme_rdma", live_poll_queues=0, coordinator_cache_bytes=0),
                pick("G18R", "tidehunter_nvme_rdma", live_inline_reads=True, live_poll_queues=0),
                pick("G18R", "tidehunter_nvme_rdma", size=65536, require_media_qualified=True),
                pick("G18R", "tidehunter_nvme_rdma", live_poll_queues=1),
                pick("G18R", "tidehunter_nvme_rdma", concurrency=16, read_lanes=4, live_io_queues=4),
                pick("G18B", "tidehunter_nvme_rdma", "put_batch", durability_tier="native"),
                pick("G18X", "tidehunter_nvme_rdma", size=65536, live_io_queues=1)]
    chosen = {j["case_id"] for j in canaries}
    order = ("G18N", "G18W", "G18M", "G18R", "G18B", "G18X")
    jobs[:] = canaries + sorted((j for j in path if j["case_id"] not in chosen),
                                         key=lambda j: order.index(j["group"]))
    return jobs


def _clone_source(pool, group, backend, size=1024, concurrency=1, repeat=0, operation="put", **fields):
    matches = [job for job in pool if job["group"] == group and job["backend"] == backend
               and job["value_size"] == size and job["concurrency"] == concurrency
               and job["repeat"] == repeat and job["mix"][operation] == 100
               and all(job.get(key) == value for key, value in fields.items())]
    if len(matches) != 1:
        raise ValueError("NVMe-oF source cell is not unique: " + str(
            (group, backend, size, concurrency, repeat, operation, fields)))
    return matches[0]


def _clone_job(result, selection, item, group, *, case_label=None, **overrides):
    job = copy.deepcopy(item)
    job.update(selection=selection, group=group)
    if job["backend"] != "native":
        job["history_persistence"] = "wal_replay"
    if job.get("nvmeof_route") == "live":
        job.update(live_lease_ahead=True, live_polled_writes=False)
    job.update(overrides)
    identity = hashlib.sha256(json.dumps(
        {key: value for key, value in job.items() if key != "case_id"},
        sort_keys=True, separators=(",", ":")).encode()).hexdigest()[:20]
    prefix = f"{group}-{case_label}" if case_label is not None else group
    job["case_id"] = f"{prefix}-r{job['repeat']}-{identity}"
    result.append(job)
    return job


def _nvmeof_path_fix(path):
    """Clone reviewed cells without changing their dataset identities."""
    result = []
    def put(backend="tidehunter_nvme_rdma", size=1024, concurrency=1, repeat=0, tier="native"):
        return _clone_source(path, "G18W", backend, size, concurrency, repeat,
                      durability_tier=tier, diagnostics=None, measurement_operations=4096)
    leased64 = [_clone_job(result, "nvmeof_path_fix", put(size=65536, concurrency=16, repeat=r), "G19W") for r in (0, 1)]
    for r in (0, 1):
        _clone_job(result, "nvmeof_path_fix", put(size=65536, concurrency=16, repeat=r), "G19W", live_lease_ahead=False)
    for concurrency in (1, 16):
        for r in (0, 1):
            _clone_job(result, "nvmeof_path_fix", put(concurrency=concurrency, repeat=r), "G19W")
    _clone_job(result, "nvmeof_path_fix", put(tier="synchronous"), "G19W")
    _clone_job(result, "nvmeof_path_fix", put(size=65536), "G19W")
    sustained = _clone_source(path, "G18W", "tidehunter_nvme_rdma", concurrency=16,
                       measurement_operations=200000)
    sustained_job = _clone_job(result, "nvmeof_path_fix", sustained, "G19W")
    timeline = next(job for job in path if job["group"] == "G18W"
                    and "write_timeline_limit" in job.get("diagnostics", {}))
    _clone_job(result, "nvmeof_path_fix", timeline, "G19W")
    _clone_job(result, "nvmeof_path_fix", put(size=65536, concurrency=16), "G19W",
          diagnostics=copy.deepcopy(timeline["diagnostics"]),
          owner_history_diagnostics=timeline["owner_history_diagnostics"])
    polled = _clone_job(result, "nvmeof_path_fix", put(), "G19W", live_poll_queues=1, live_polled_writes=True)
    _clone_job(result, "nvmeof_path_fix", put(size=65536, concurrency=16), "G19W", live_poll_queues=1, live_polled_writes=True)
    cold = []
    for size, concurrency in ((1024, 1), (65536, 1), (1024, 16)):
        cold.append(_clone_job(result, "nvmeof_path_fix", _clone_source(path, "G18R", "tidehunter_nvme_rdma", size, concurrency,
                                 operation="read", live_inline_reads=True, live_poll_queues=0,
                                 live_io_queues=1, live_io_queue_size=32,
                                 read_lanes=4 if concurrency == 16 else 1), "G19R"))
    warm = []
    for polls in (0, 1):
        warm.append(_clone_job(result, "nvmeof_path_fix", _clone_source(path, "G18M", "tidehunter_nvme_rdma", operation="read",
                                 live_poll_queues=polls, coordinator_cache_bytes=0), "G19R"))
    native = []
    for size, concurrency, repeats in ((1024, 1, (0, 1)), (1024, 16, (0,)),
                                       (65536, 16, (0, 1)), (65536, 1, (0,))):
        for r in repeats:
            native.append(_clone_job(result, "nvmeof_path_fix", _clone_source(path, "G18N", "native", size, concurrency, r,
                                       native_durability="page_cache"), "G19N"))
    for expected in ("memory", "cold"):
        _clone_job(result, "nvmeof_path_fix", _clone_source(path, "G18N", "native", operation="read",
                     media={"expected": expected, "history": "normal",
                            "wal_eviction": "selective" if expected == "cold" else "none"}), "G19N")
    _clone_job(result, "nvmeof_path_fix", _clone_source(path, "G18X", "tidehunter_nvme_rdma", 65536, operation="read",
                 live_io_queues=1, live_io_queue_size=32), "G19X")
    priority = [native[0], leased64[0], cold[1], warm[0], polled, sustained_job]
    ids = {job["case_id"] for job in priority}
    result = priority + [job for job in result if job["case_id"] not in ids]
    if (len(result) != FOCUSED_COUNTS["nvmeof_path_fix"] or len({job["case_id"] for job in result}) != len(result)
            or {group: sum(job["group"] == group for job in result)
                for group in _FOCUSED_GROUP_COUNTS["nvmeof_path_fix"]}
            != _FOCUSED_GROUP_COUNTS["nvmeof_path_fix"]):
        raise ValueError("NVMe-oF fix matrix differs from its reviewed counts")
    return result


def _nvmeof_contracts(path):
    """Compare the device-synced and page-cache contracts on one fleet."""
    result = []
    leased = {}
    for tier in ("synchronous", "native"):
        leased[tier] = []
        for size in (1024, 65536):
            for concurrency in (1, 16):
                item = _clone_source(path, "G18W", "tidehunter_nvme_rdma", size, concurrency,
                                     durability_tier=tier, diagnostics=None, measurement_operations=4096)
                leased[tier].append(_clone_job(result, "nvmeof_contracts", item, "G21W"))
    sustained = _clone_source(path, "G18W", "tidehunter_nvme_rdma", 1024, 16,
                              measurement_operations=200000)
    for tier in ("synchronous", "native"):
        _clone_job(result, "nvmeof_contracts", sustained, "G21W", durability_tier=tier)
    timeline = _clone_source(path, "G18W", "tidehunter_nvme_rdma",
                             diagnostics={"write_timeline_limit": 4096})
    for tier in ("synchronous", "native"):
        _clone_job(result, "nvmeof_contracts", leased[tier][-1], "G21W",
                   diagnostics=copy.deepcopy(timeline["diagnostics"]),
                   owner_history_diagnostics=timeline["owner_history_diagnostics"])
    cold = []
    for group in ("G18M", "G18R"):
        for size in (1024, 65536):
            for concurrency in (1, 16):
                item = _clone_source(path, group, "tidehunter_nvme_rdma", size, concurrency,
                                     operation="read", live_poll_queues=0, coordinator_cache_bytes=0,
                                     read_lanes=4 if concurrency == 16 else 1, live_inline_reads=True,
                                     live_io_queues=1, live_io_queue_size=32)
                job = _clone_job(result, "nvmeof_contracts", item, "G21R")
                if group == "G18R":
                    cold.append(job)
    native = {}
    for tier in ("value_wal_barrier", "page_cache"):
        native[tier] = []
        for size in (1024, 65536):
            for concurrency in (1, 16):
                item = _clone_source(path, "G18N", "native", size, concurrency,
                                     native_durability=tier)
                native[tier].append(_clone_job(result, "nvmeof_contracts", item, "G21N"))
    for concurrency in (1, 16):
        item = _clone_source(path, "G18N", "native", 1024, concurrency, operation="read",
                             media={"expected": "memory", "history": "normal", "wal_eviction": "none"})
        _clone_job(result, "nvmeof_contracts", item, "G21N")
    priority = [native["page_cache"][0], leased["synchronous"][0], cold[2]]
    ids = {job["case_id"] for job in priority}
    result = priority + [job for job in result if job["case_id"] not in ids]
    if (len(result) != FOCUSED_COUNTS["nvmeof_contracts"]
            or len({job["case_id"] for job in result}) != len(result)
            or {group: sum(job["group"] == group for job in result)
                for group in _FOCUSED_GROUP_COUNTS["nvmeof_contracts"]}
            != _FOCUSED_GROUP_COUNTS["nvmeof_contracts"]):
        raise ValueError("NVMe-oF contracts matrix differs from its reviewed counts")
    return result


def _nvmeof_contracts_crossing(path):
    """Retain the contracts matrix and append one instrumented file crossing."""
    result = _nvmeof_contracts(path)
    source = _clone_source(result, "G21W", "tidehunter_nvme_rdma", 65536, 16,
                           durability_tier="synchronous", diagnostics=None)
    _clone_job(result, "nvmeof_contracts_crossing", source, "G22W",
               owner_wal_file_bytes=268435456, measurement_operations=16384,
               diagnostics={"write_timeline_limit": 16384}, owner_history_diagnostics=True)
    return result


def _nvmeof_contracts_crossing2(path):
    """Retain the synced crossing and append its page-cache contract pair."""
    result = _nvmeof_contracts_crossing(path)
    _clone_job(result, "nvmeof_contracts_crossing2", result[-1], "G22W",
               durability_tier="native")
    return result


def _nvmeof_reads_geometry(path):
    """Vary bounded read resources without changing dataset identities."""
    sources = _nvmeof_contracts(path)
    result = []
    selection = "nvmeof_reads_geometry"
    def read(group, size=1024, cold=False, concurrency=16, lanes=None, **extra):
        source = _clone_source(sources, "G21R", "tidehunter_nvme_rdma", size,
                               1 if concurrency == 1 else 16, operation="read",
                               drop_os_caches=cold)
        return _clone_job(result, selection, source, group, concurrency=concurrency,
                          read_lanes=lanes if lanes is not None else (1 if concurrency == 1 else 4),
                          live_max_inflight_requests=128, **extra)
    for size in (1024, 65536):
        for cold in (False, True):
            for concurrency in (1, 16, 64):
                for repeat in (0, 1):
                    read("G24R", size, cold, concurrency, repeat=repeat)
    for queues in (1, 4, 16):
        for size in (1024, 65536):
            for cold in (False, True):
                for concurrency in (16, 64):
                    read("G24Q", size, cold, concurrency,
                         live_io_queues=queues, live_io_queue_size=128)
    for lanes in (1, 8):
        read("G24L", concurrency=64, lanes=lanes, live_io_queues=4, live_io_queue_size=128)
    for concurrency in (16, 64):
        read("G24P", concurrency=concurrency, live_io_queues=4,
             live_io_queue_size=128, live_poll_queues=1)
    for queues, depth in ((1, 32), (4, 128)):
        read("G24S", live_io_queues=queues, live_io_queue_size=depth,
             diagnostics={"read_profile_limit": 4096})
    for size in (1024, 65536):
        read("G24M", size, live_io_queues=4, live_io_queue_size=128,
             mix={"read": 50, "put": 50, "delete": 0, "missing_read": 0, "put_batch": 0, "get_many": 0},
             durability_tier="synchronous", live_leased_write_window=1, warmup_key_sweep=False)
        for cache, distribution in ((8 * 1024**2, "uniform"),
                                    (8 * 1024**2, {"zipf": {"exponent": 0.99}}),
                                    (128 * 1024**2 if size == 1024 else 6 * 1024**3, "uniform")):
            read("G24C", size, coordinator_cache_bytes=cache, distribution=distribution)
    for concurrency in (16, 64):
        source = _clone_source(sources, "G21W", "tidehunter_nvme_rdma", 65536, 16,
                               durability_tier="synchronous", diagnostics=None)
        for queues, depth in ((1, 32), (4, 128)):
            for window in (1, None):
                _clone_job(result, selection, source, "G24W", concurrency=concurrency,
                           read_lanes=4, live_io_queues=queues, live_io_queue_size=depth,
                           live_max_inflight_requests=128,
                           **({"live_leased_write_window": window} if window is not None else {}))
        for size in (1024, 65536):
            source = _clone_source(path, "G18N", "native", size, 16, operation="read",
                                   drop_os_caches=False)
            _clone_job(result, selection, source, "G24N", concurrency=concurrency,
                       live_max_inflight_requests=128)
    return result


def _nvmeof_reads_geometry_rest(path):
    """Rerun only the cells that did not complete in the original read fleet."""
    result = []
    for source in _nvmeof_reads_geometry(path):
        if source["group"] in ("G24C", "G24M", "G24W", "G24N"):
            _clone_job(result, "nvmeof_reads_geometry_rest", source, source["group"])
    return result


def _nvmeof_reads_geometry_rest2(path):
    """Retain the unfinished read/cache and write controls without mixed reads."""
    result = []
    for source in _nvmeof_reads_geometry_rest(path):
        if source["group"] in ("G24C", "G24W", "G24N"):
            _clone_job(result, "nvmeof_reads_geometry_rest2", source, source["group"])
    return result


def _nvmeof_parallel_writes(path):
    """Clone reviewed contract cells for the bounded leased-write window sweep."""
    sources = _nvmeof_contracts_crossing2(path)
    result = []
    selection = "nvmeof_parallel_writes"
    for tier in ("synchronous", "native"):
        for size in (65536, 1024):
            source = _clone_source(sources, "G21W", "tidehunter_nvme_rdma", size, 16,
                                   durability_tier=tier, diagnostics=None,
                                   measurement_operations=4096)
            for window in (1, 4, None):
                for repeat in (0, 1):
                    _clone_job(result, selection, source, "G23W", repeat=repeat,
                               **({"live_leased_write_window": window} if window is not None else {}),
                               **({"diagnostics": {"write_timeline_limit": 4096}}
                                  if size == 65536 and repeat == 0 else {}))
        for concurrency in (1, 64):
            source = _clone_source(sources, "G21W", "tidehunter_nvme_rdma", 65536, 1,
                                   durability_tier=tier, diagnostics=None)
            for window in (1, None):
                _clone_job(result, selection, source, "G23W", concurrency=concurrency,
                           read_lanes=4 if concurrency == 64 else 1,
                           **({"live_leased_write_window": window} if window is not None else {}))
        source = _clone_source(sources, "G22W", "tidehunter_nvme_rdma", 65536, 16,
                               durability_tier=tier)
        for file_bytes, windows in ((268435456, (1, None)), (10737418240, (None,))):
            for window in windows:
                _clone_job(result, selection, source, "G23X",
                           owner_wal_file_bytes=file_bytes,
                           **({"live_leased_write_window": window} if window is not None else {}),
                           diagnostics={"write_timeline_limit": 16384},
                           owner_history_diagnostics=True, owner_trace=True)
    for tier in ("value_wal_barrier", "page_cache"):
        for size, concurrency in ((65536, 16), (1024, 16), (65536, 64)):
            source = _clone_source(sources, "G21N", "native", size, 16,
                                   native_durability=tier)
            _clone_job(result, selection, source, "G23N", concurrency=concurrency)
    return result


def _nvmeof_single_caller(path):
    """Measure single-caller completion wakeups with matched c16 controls."""
    sources = _nvmeof_contracts_crossing2(path)
    result = []
    selection = "nvmeof_single_caller"
    for tier in ("synchronous", "native"):
        for size in (65536, 1024):
            source = _clone_source(sources, "G21W", "tidehunter_nvme_rdma", size, 16,
                                   durability_tier=tier, diagnostics=None,
                                   measurement_operations=4096)
            for repeat in (0, 1):
                _clone_job(result, selection, source, "G28W", repeat=repeat,
                           concurrency=1, read_lanes=1,
                           diagnostics={"write_timeline_limit": 4096})
    for tier in ("synchronous", "native"):
        for size in (65536, 1024):
            source = _clone_source(sources, "G21W", "tidehunter_nvme_rdma", size, 16,
                                   durability_tier=tier, diagnostics=None,
                                   measurement_operations=4096)
            for window in (1, None):
                _clone_job(result, selection, source, "G28C",
                           **({"live_leased_write_window": window} if window is not None else {}),
                           **({"diagnostics": {"write_timeline_limit": 4096}} if size == 65536 else {}))
    for tier in ("value_wal_barrier", "page_cache"):
        for size in (65536, 1024):
            source = _clone_source(sources, "G21N", "native", size, 16,
                                   native_durability=tier)
            _clone_job(result, selection, source, "G28N", concurrency=1)
    return result


# Kept separate until the write-lane experiment authorizes an arm.
NVMEOF_F6_WRITE_LANES = []


def _nvmeof_f6(path):
    """Compare opt-in sync and CPU placement on the reviewed -16 fleet."""
    sources = _nvmeof_contracts_crossing2(path)
    result = []
    selection = "nvmeof_f6"
    for concurrency in (1, 16, 64):
        for size in (1024, 65536):
            source = _clone_source(sources, "G21W", "tidehunter_nvme_rdma", size, 16,
                                   durability_tier="synchronous", diagnostics=None,
                                   measurement_operations=4096)
            for sync in ("per_frame_fua", "group_flush"):
                for repeat in range(1 if concurrency == 1 else 2):
                    _clone_job(result, selection, source, "G29W", concurrency=concurrency,
                               read_lanes=1 if concurrency == 1 else 4, repeat=repeat,
                               live_leased_sync=sync, live_polled_writes=False,
                               **({"diagnostics": {"write_timeline_limit": 4096}}
                                  if size == 65536 and repeat == 0 else {}))
    for source in _nvmeof_parallel_writes(path):
        if source["group"] == "G23X" and source["durability_tier"] == "synchronous":
            for sync in ("per_frame_fua", "group_flush"):
                _clone_job(result, selection, source, "G29X", live_leased_sync=sync,
                           live_polled_writes=False)
    reads = _nvmeof_contracts(path)
    source = _clone_source(reads, "G21R", "tidehunter_nvme_rdma", 1024, 16,
                           operation="read", drop_os_caches=False)
    for concurrency in (16, 64):
        for pinned in (False, True):
            for repeat in (0, 1):
                _clone_job(result, selection, source, "G29R", concurrency=concurrency,
                           repeat=repeat, read_lanes=4, live_io_queues=4, live_io_queue_size=128,
                           live_pin_read_lanes=pinned, live_max_inflight_requests=128,
                           durability_tier="synchronous", live_polled_writes=False, owner_trace=True)
    for size in (1024, 65536):
        source = _clone_source(reads, "G21R", "tidehunter_nvme_rdma", size, 16,
                               operation="read", drop_os_caches=False)
        for queues, depth in ((1, 32), (4, 128)):
            _clone_job(result, selection, source, "G29G", read_lanes=4,
                       live_io_queues=queues, live_io_queue_size=depth,
                       live_max_inflight_requests=128, durability_tier="synchronous",
                       live_polled_writes=False)
    for source in _nvmeof_reads_geometry(path):
        if source["group"] == "G24M":
            for repeat in (0, 1):
                _clone_job(result, selection, source, "G24M", repeat=repeat,
                           warmup_key_sweep=False, live_polled_writes=False)
    return result


def _nvmeof_f6b(path):
    """Measure size-gated group flush and matched explicit read geometries."""
    sources = _nvmeof_f6(path)
    result = []
    selection = "nvmeof_f6b"
    arms = (("per_frame_fua", None), ("group_flush", None), ("group_flush", 32768))
    for group, concurrency, sizes, selected, repeats in (
            ("G31W", 16, (1024, 4096, 16384, 65536), arms, 2),
            ("G31H", 64, (1024, 65536), (arms[0], arms[2]), 2),
            ("G31S", 1, (65536,), (arms[0], arms[2]), 1)):
        for size in sizes:
            for sync, minimum in selected:
                source = _clone_source(sources, "G29W", "tidehunter_nvme_rdma",
                                       65536 if size == 65536 else 1024, concurrency,
                                       live_leased_sync=sync)
                for repeat in range(repeats):
                    item = {key: value for key, value in source.items() if key != "diagnostics"}
                    _clone_job(result, selection, item, group, value_size=size, repeat=repeat,
                               **({"live_leased_flush_min_frame_bytes": minimum}
                                  if minimum is not None else {}),
                               **({"diagnostics": {"write_timeline_limit": 4096}}
                                  if size == 65536 and repeat == 0 else {}))
    for window, selected, repeats in ((None, (arms[0], arms[2]), 2),
                                      (1, arms[:2], 1)):
        for sync, minimum in selected:
            source = _clone_source(sources, "G29X", "tidehunter_nvme_rdma", 65536, 16,
                                   live_leased_sync=sync, live_leased_write_window=window,
                                   owner_wal_file_bytes=268435456)
            for repeat in range(repeats):
                _clone_job(result, selection, source, "G31X", repeat=repeat,
                           **({"live_leased_flush_min_frame_bytes": minimum}
                              if minimum is not None else {}))
    for size in (1024, 65536):
        source = _clone_source(sources, "G29G", "tidehunter_nvme_rdma", size, 16,
                               operation="read", live_io_queues=1, live_io_queue_size=32)
        for queues, depth in ((1, 32), (4, 32), (4, 128)):
            for concurrency in (16, 64):
                for repeat in range(2 if concurrency == 16 else 1):
                    _clone_job(result, selection, source, "G31G", concurrency=concurrency,
                               repeat=repeat, live_io_queues=queues, live_io_queue_size=depth)
    return result


def _nvmeof_f8(path):
    """Compare engine-default size-gated flush against explicit per-frame FUA."""
    sources = _nvmeof_f6b(path)
    result = []
    for group, source_group, concurrency, sizes, repeats in (
            ("G32W", "G31W", 16, (1024, 4096, 16384, 65536), 2),
            ("G32H", "G31H", 64, (1024, 65536), 2),
            ("G32S", "G31S", 1, (1024, 65536), 1)):
        for size in sizes:
            source = _clone_source(sources, source_group, "tidehunter_nvme_rdma",
                                   65536 if source_group == "G31S" else size, concurrency,
                                   live_leased_sync="per_frame_fua")
            item = {key: value for key, value in source.items()
                    if key not in ("live_leased_sync", "live_leased_flush_min_frame_bytes", "diagnostics")}
            for explicit_fua in (False, True):
                for repeat in range(repeats):
                    _clone_job(result, "nvmeof_f8", item, group, value_size=size, repeat=repeat,
                               thread_cpu_sampling=True,
                               **({"live_leased_sync": "per_frame_fua"} if explicit_fua else {}),
                               **({"diagnostics": {"write_timeline_limit": 4096}}
                                  if size == 65536 and repeat == 0 else {}))
    native = _nvmeof_single_caller(path)
    for tier in ("page_cache", "value_wal_barrier"):
        for size in (1024, 65536):
            source = _clone_source(native, "G28N", "native", size, 1, native_durability=tier)
            for concurrency in (1, 16):
                _clone_job(result, "nvmeof_f8", source, "G32N", concurrency=concurrency,
                           thread_cpu_sampling=True, native_wal_sampling=True)
    return result


def _m3_measurement_sizing(operation, size, concurrency, seconds=None, *, read_window_rate=None):
    """Separate read-window sizing assumptions from slower-path deadline rates."""
    f8 = "checkpoint-work/f8-launch-20261116-w1/analysis/report-root/cases/"
    f6b = "checkpoint-work/f6b-launch-20261116-u1/analysis/output/reads.csv"
    f6 = "checkpoint-work/f6-launch-20261116-t1/analysis/output/puts.csv"
    rates = {
        ("put", 1024, 16): (90951.43976950737, f8 + "G32W-r0-e95f3c61d30b1f960942/result/samples.csv"),
        ("put", 65536, 16): (15439.243305798911, f8 + "G32W-r0-94d8b7c7e811cd073f2b/result/samples.csv"),
        ("put", 1024, 64): (115911.11213740741, f8 + "G32H-r0-29b51040abe86d6ee183/result/samples.csv"),
        ("put", 65536, 64): (24685.549283755958, f8 + "G32H-r0-5634232bed98479251ca/result/samples.csv"),
        ("read", 1024, 16): (154781.55299106718, f6b + "#G31G-r0-1bb643d98361da2db85d,G31G-r1-d13a0678775d5f4a5d34"),
        ("read", 1024, 64): (143199.73694040513, f6b + "#G31G-r0-fd453fff2f8f5f113640"),
        ("read", 65536, 16): (57103.35257522893, f6b + "#G31G-r0-9dac8d64ae325deb8058,G31G-r1-9bdaec256dee12413f1c"),
        ("read", 65536, 64): (57109.86719146396, f6b + "#G31G-r0-c88eddbe2ccac9b7d26d"),
        # Total calls/s: measured put rate plus matching get population, not puts/s.
        ("mixed", 1024, 16): (83273.91080464034, f6 + "#G24M-r0-d8908dad8a786dd6667f,G24M-r1-88593fb23cd2a92f2380"),
    }
    source_concurrency = 16 if operation == "mixed" or concurrency == 16 else 64
    rate, source = rates[operation, size, source_concurrency]
    seconds = (5 if rate >= 90000 else 10) if seconds is None else seconds
    window_rate = rate if read_window_rate is None else read_window_rate
    if read_window_rate is not None and operation != "read":
        raise ValueError("read-window sizing requires a pure read workload")
    measurement = max(4096, math.ceil(window_rate * seconds))
    if read_window_rate is None:
        measurement = min(2_000_000, measurement)
    warmup = max(4096, math.ceil(window_rate * 2))
    if operation != "read" and 4096 + measurement + warmup > 1_000_000:
        seconds = 5
        measurement = min(2_000_000, max(4096, int(-(-rate * seconds // 1))))
    # F8 median case-start overhead is rounded to 28s; include preload and
    # actual rounded warmup/window operation counts at the planning rate.
    expected_case_seconds = (4096 + warmup + measurement) / rate + 28
    sizing = {"source": source, "source_concurrency": source_concurrency,
            "rate_calls_per_second": rate, "measurement_seconds": seconds, "warmup_seconds": 2,
            "rate_scope": ("c64 planning upper bound; c256 unmeasured" if concurrency == 256
                           and source_concurrency == 64 else "closest measured same-operation cell"),
            "measurement_operations": measurement, "warmup_operations": warmup,
            "expected_case_seconds": expected_case_seconds,
            "case_deadline_seconds": max(180, math.ceil(6 * expected_case_seconds)),
            "expected_archive_bytes": (4096 + measurement + warmup) * 256 + 8 * 1024**2,
            "archive_model": "256 bytes per sample row (F8 observed max180) plus8MiB non-sample allowance"}
    if read_window_rate is not None:
        sizing.update(window_planning_rate_calls_per_second=read_window_rate,
                      window_planning_assumption="500k/s, over twice F2-rest2 cache239.1k/s and native c64 224k/s; not a hardware bound",
                      window_planning_source="checkpoint-work/research/OVERNIGHT-ANALYSIS-2026-11-15.md#remaining-f2-groups",
                      minimum_phase_seconds={"warmup": 2, "measurement": 5})
    return sizing


def qualify_m3_phase_windows(job, windows):
    minimums = job.get("measurement_sizing", {}).get("minimum_phase_seconds")
    if minimums is None:
        return None
    reasons = []
    for phase, seconds in minimums.items():
        window = windows.get(phase, {})
        if window.get("rows") != job[phase + "_operations"]:
            reasons.append(phase + " timing population incomplete")
        if window.get("unsuccessful_rows") != 0:
            reasons.append(phase + " unsuccessful or unavailable timing rows")
        if window.get("elapsed_ns", 0) < seconds * 1_000_000_000:
            reasons.append(f"{phase} window shorter than {seconds}s")
    return {"qualified": not reasons, "reasons": reasons, "minimum_phase_seconds": minimums,
            "observed": windows,
            "scope": "max completed_ns minus min scheduled_ns per complete phase; includes API queueing; no row exclusion"}


@functools.cache
def _m3_source():
    return next(job for job in make_focused_matrix("nvmeof_f8")
                if job["backend"] == "tidehunter_nvme_rdma"
                and job["value_size"] == 1024 and job["concurrency"] == 64
                and "live_leased_sync" not in job and job["repeat"] == 0)

def _nvmeof_p9_small_put():
    """Seven matched small-put cells; 6100s including the 720s cleanup margin."""
    source, result = _m3_source(), []
    cells = [(size, concurrency, 0) for concurrency in (16, 64, 256)
             for size in (512, 1024)] + [(1024, 256, 1)]
    for size, concurrency, repeat in cells:
        measurement = 262144 if concurrency == 256 else 524288
        warmup = 131072 if concurrency == 16 else 65536
        # C3 measured78.1k/s and C8 measured17.3k/s. The c64 and512B
        # floor is a conservative planning assumption, not a measured rate.
        rate = 65536 if concurrency == 16 else 16384
        expected = (4096 + warmup + measurement) / rate + 28
        sizing = {
            "source": "checkpoint-work/research/T25-ANALYSIS-2026-11-16.md#2-cpu-queues-device-traffic-and-write-stages",
            "source_concurrency": 16 if concurrency == 16 else 256,
            "rate_calls_per_second": rate,
            "rate_scope": "conservative C3/C8 planning floor;512B and c64 unmeasured",
            "measurement_seconds": measurement / rate,
            "warmup_seconds": warmup / rate,
            "measurement_operations": measurement,
            "warmup_operations": warmup,
            "expected_case_seconds": expected,
            "case_deadline_seconds": max(180, math.ceil(6 * expected)),
            "expected_archive_bytes": (4096 + measurement + warmup) * 256 + 8 * 1024**2,
            "archive_model": "256B per row plus8MiB bounded timeline and non-sample evidence",
        }
        _clone_job(result, "nvmeof_p9_small_put", source, "G34W",
                   profile=f"G34W-put-c{concurrency}-separate-o5",
                   case_kind="remote_put", owner_count=5, owner_topology="separate",
                   value_size=size, concurrency=concurrency, repeat=repeat,
                   durability_tier="synchronous", coordinator_cache_bytes=0, mix=mix(put=100),
                   measurement_operations=measurement, warmup_operations=warmup,
                   measurement_sizing=sizing, thread_cpu_sampling=True,
                   execution={"queue_capacity": max(128, concurrency)},
                   diagnostics={"write_timeline_limit": 2048,
                                "write_timeline_sample_every": measurement // 2048})
    return result


def _nvmeof_p9_write_engine():
    return _write_engine_matrix("nvmeof_p9_write_engine")


def _clone_write_engine_replay(result, selection, source, common, concurrency, profile, **settings):
    deadline, expected = {4: (1000, 480), 8: (800, 240)}.get(concurrency, (600, 120))
    for tier in ("synchronous", "native"):
        _clone_job(result, selection, source, "G35S", profile=profile,
                   case_kind="mainnet_replay", concurrency=concurrency, durability_tier=tier,
                   replay_node_db_id=0, repetitions=4096, minimum_measurement_seconds=15,
                   mix=mix(read=50, put=50),
                   measurement_operations=4096 * (507 + 3), warmup_operations=0,
                   measurement_sizing={"case_deadline_seconds": deadline,
                                       "expected_case_seconds": expected,
                                       "expected_archive_bytes": 600 * 1024**2},
                   **common, **settings)


def _write_engine_matrix(selection):
    """One fleet per backing arm with matched put, read and replay cases."""
    result = []
    puts = [job for job in _nvmeof_p9_small_put() if job["repeat"] == 0 and job["value_size"] == 512]
    replay_source = {key: value for key, value in puts[0].items() if key != "diagnostics"}
    if selection == "nvmeof_p13_write_engine":
        c16, c64, _ = puts
        puts = [dict(c16, concurrency=8), c16, dict(c64, concurrency=32), c64]
    reads = [job for job in _nvmeof_m3_owners()
             if job["selection"] == "nvmeof_m3_t2_5" and job["case_kind"] == "live_read"
             and job["value_size"] == 1024 and job["concurrency"] == 16]
    for arm, prewrite in (("file", False), ("prewritten", True)):
        common = dict(arm=arm, owner_wal_prewrite=prewrite,
                      owner_count=2, owner_topology="separate", coordinator_cache_bytes=0,
                      thread_cpu_sampling=True)
        for source in puts:
            for tier in ("synchronous", "native"):
                clean = {key: value for key, value in source.items() if key != "diagnostics"}
                if clean["concurrency"] == 256:
                    # Owner-approved reduction: only c256 puts halve their measured calls.
                    measurement = clean["measurement_operations"] // 2
                    sizing = dict(clean["measurement_sizing"])
                    rate = sizing["rate_calls_per_second"]
                    expected = (4096 + clean["warmup_operations"] + measurement) / rate + 28
                    sizing.update(measurement_operations=measurement, measurement_seconds=measurement / rate,
                                  expected_case_seconds=expected,
                                  case_deadline_seconds=max(180, math.ceil(6 * expected)),
                                  expected_archive_bytes=(4096 + clean["warmup_operations"] + measurement) * 256 + 8 * 1024**2)
                    clean.update(measurement_operations=measurement, measurement_sizing=sizing)
                _clone_job(result, selection, clean, "G35W",
                           profile=f"G35W-put-c{clean['concurrency']}-separate-o2",
                           durability_tier=tier, **common)
        for source in reads:
            clean = {key: value for key, value in source.items() if key != "diagnostics"}
            _clone_job(result, selection, clean, "G35R",
                       profile="G35R-read-c16-separate-o2", **common)
        _clone_write_engine_replay(result, selection, replay_source, common,
                                   16, "G35S-mainnet-perpetual-separate-o2")
        if selection == "nvmeof_p13_write_engine":
            for concurrency in (4, 8, 32, 64):
                _clone_write_engine_replay(result, selection, replay_source, common, concurrency,
                                           f"G35S-mainnet-perpetual-c{concurrency}-separate-o2")
            # Append these after every non-pipelined case in the selected arm.
            for depth in (2, 4, 8):
                _clone_write_engine_replay(result, selection, replay_source, common, 16,
                                           f"G35S-mainnet-perpetual-c16-k{depth}-separate-o2",
                                           checkpoint_pipeline_depth=depth)
        limit = WRITE_ENGINE_ARCHIVE_LIMIT_BYTES.get(selection, 3_000_000_000)
        if sum(job["measurement_sizing"]["expected_archive_bytes"]
               for job in result if job["arm"] == arm) > limit:
            bound = "3GB" if limit == 3_000_000_000 else f"{limit} bytes"
            raise ValueError(f"M3 sample archive exceeds{bound}; drop cells, not measurement seconds")
    return result


def _nvmeof_p16_redrain_ab(jobs):
    """Same-fleet 512 B leased puts, followed by separate attribution runs."""
    sources = {(j["durability_tier"], j["concurrency"]): j
               for j in jobs if j["selection"] == "nvmeof_p13_write_engine"
               and j["group"] == "G35W" and j["arm"] == "prewritten"
               and j["concurrency"] in (16, 64)}
    first = [(tier, concurrency, arm) for concurrency in (16, 64)
             for tier in ("native", "synchronous") for arm in ("B", "C")]
    overrides = {"B": {}, "C": {"remote_config_overrides": {"leased_submit_redrain": False}}}
    result = []

    def add(group, tier, concurrency, arm, repeat, **extra):
        _clone_job(result, REDRAIN_AB_SELECTION, sources[tier, concurrency], group, case_label=arm,
                   arm=arm, repeat=repeat, profile=f"{group}-{arm}-{tier}-put-c{concurrency}-r{repeat}",
                   **overrides[arm], **extra)

    for repeat, order in enumerate((first, reversed(first))):
        for tier, concurrency, arm in order:
            add("G36W", tier, concurrency, arm, repeat)
    donor = next(j for j in jobs if j["selection"] == "nvmeof_p9_small_put"
                 and j["value_size"] == 512 and j["concurrency"] == 64 and j["repeat"] == 0)
    for tier in ("native", "synchronous"):
        sizing = dict(sources[tier, 64]["measurement_sizing"])
        # The retained G34W coordinator timeline was at most 31,410,191 bytes.
        # Raw live block traces stay in separate guest operation receipts.
        sizing["expected_archive_bytes"] += 32 * 1024**2
        sizing["archive_model"] = "256B per row + 8MiB ordinary evidence + 32MiB write timeline"
        for arm in ("B", "C"):
            add("G36T", tier, 64, arm, 0, measurement_sizing=sizing,
                diagnostics=donor["diagnostics"], thread_cpu_sampling=donor["thread_cpu_sampling"])
    estimate = sum(job["measurement_sizing"]["expected_archive_bytes"] for job in result)
    if estimate > WRITE_ENGINE_ARCHIVE_LIMIT_BYTES[REDRAIN_AB_SELECTION]:
        raise ValueError("P16 sample archive exceeds its reviewed byte limit")
    return result


def admit_redrain_arm(job, backend_info):
    """Verify that the running binary, not just the config, selected the arm."""
    if job.get("selection") == REDRAIN_AB_SELECTION:
        actual = backend_info["configuration"]["client"].get("leased_submit_redrain")
        if actual is not (job["arm"] != "C"):
            raise ValueError("executed leased_submit_redrain differs from the reviewed arm")


def admit_publication_arm(job, executed_remote):
    """Verify the executed remote document, not just the plan, selected the arm."""
    fair_selection = (isinstance(job.get("selection"), str)
                      and job["selection"].startswith("fair_"))
    if job.get("selection") not in CAMPAIGN_B_SELECTIONS and not fair_selection:
        return
    mismatch = ValueError("executed remote config does not match the planned publication arm")
    overrides = job.get("remote_config_overrides") or {}
    if not isinstance(overrides, dict):
        raise mismatch
    if overrides:
        if not isinstance(executed_remote, dict):
            raise mismatch
        for key, value in overrides.items():
            actual = executed_remote.get(key)
            if type(actual) is not type(value) or actual != value:
                raise mismatch
    elif isinstance(executed_remote, dict):
        # Arm D keeps the single-writer publication: the executed document must
        # not turn it on. A native case carries no remote document at all.
        parallel = executed_remote.get("parallel_publication")
        if parallel is not None and (type(parallel) is not bool or parallel):
            raise mismatch



@functools.cache
def _m3_cases():
    jobs = _nvmeof_m3_owners() + _nvmeof_p9_small_put()
    for selection in WRITE_ENGINE_SELECTIONS:
        jobs.extend(_write_engine_matrix(selection))
    jobs.extend(_nvmeof_p16_redrain_ab(jobs))
    jobs.extend(q0_campaign.jobs(jobs, _clone_job))
    return {job["case_id"]: job for job in jobs}


def _nvmeof_m3_owners():
    """One bounded selection per fleet; repeat only the historical c16 cells."""
    source, result = _m3_source(), []
    for selection, topology, counts in (
            ("nvmeof_m3_t1", "colocated", (4, 16)),
            ("nvmeof_m3_t2_2", "separate", (2,)),
            ("nvmeof_m3_t2_5", "separate", (5,))):
        for owners in counts:
            for concurrency in ((16, 64, 256) if owners == 5 else (64, 256)):
                read_sizes = (1024, 65536) if concurrency == 16 else (1024,)
                for operation, sizes in (("put", (1024, 65536)), ("read", read_sizes), ("mixed", (1024,))):
                    for size in sizes:
                        for repeat in range(2 if concurrency == 16 and operation != "mixed" else 1):
                            # F7's owner_trace samples owners only. Keep the separate
                            # all-host thread sampler enabled for reads as well as puts.
                            group = {"put": "G33W", "read": "G33R", "mixed": "G33M"}[operation]
                            item = {key: value for key, value in source.items()
                                    if key not in ("diagnostics", "sealed_dataset")}
                            _clone_job(result, selection, item, group,
                                       owner_count=owners, owner_topology=topology,
                                       repeat=repeat, concurrency=concurrency, value_size=size,
                                       durability_tier="synchronous" if concurrency == 16 else item["durability_tier"],
                                       profile=f"{group}-{operation}-c{concurrency}-{topology}-o{owners}",
                                       case_kind="live_read" if operation == "read" else "remote_put",
                                       mix=mix(read=100) if operation == "read" else
                                           mix(read=50, put=50) if operation == "mixed" else mix(put=100),
                                       measurement_operations=200000, warmup_operations=4096,
                                       warmup_key_sweep=operation == "read", thread_cpu_sampling=True,
                                       execution={"queue_capacity": max(128, concurrency)})
    # Remove redundant c256 cells/repetitions to fit admission and clients
    # inside two hours, retaining the protected o16 and historical c16 cells.
    def retained(job):
        operation = "mixed" if job["mix"]["read"] == 50 else "read" if job["mix"]["read"] else "put"
        if job["selection"] == "nvmeof_m3_t1" and job["concurrency"] == 256:
            return (operation == "put" and job["value_size"] == 1024
                    or operation == "read" and job["owner_count"] == 16)
        if job["selection"] == "nvmeof_m3_t2_5":
            if job["concurrency"] == 256:
                return operation == "put" and job["value_size"] == 1024
            if job["concurrency"] == 16 and job["repeat"] == 1:
                return False
        return True
    retained_jobs = [job for job in result if retained(job)]
    # Include the 720s campaign/cleanup margin. Keep all o16 cells, the write
    # ceiling probes and diagnostic/cache pairs; drop redundant read controls.
    result = []
    for job in retained_jobs:
        selection = job["selection"]
        if selection == "nvmeof_m3_t1" and job["owner_count"] == 4:
            continue
        if (selection == "nvmeof_m3_t2_2" and job["concurrency"] == 256
                and (job["value_size"] == 65536 or job["mix"]["read"] == 50)):
            continue
        if selection == "nvmeof_m3_t2_5":
            if job["concurrency"] == 64 and (job["mix"]["read"] == 50
                    or job["mix"]["put"] == 100 and job["value_size"] == 1024):
                continue
            if (job["concurrency"] == 64 and job["mix"]["put"] == 100
                    and job["value_size"] == 65536):
                continue
        # Size only retained cells; the superseded full grid must not shorten
        # the surviving low-rate reads to five-second windows.
        operation = "mixed" if job["mix"]["read"] == 50 else "read" if job["mix"]["read"] else "put"
        sizing = _m3_measurement_sizing(operation, job["value_size"], job["concurrency"])
        job = _clone_job([], selection, job, job["group"], measurement_sizing=sizing,
                         measurement_operations=sizing["measurement_operations"],
                         warmup_operations=sizing["warmup_operations"])
        diagnostics = {}
        if (job["mix"]["read"] == 100 and job["repeat"] == 0
                and job["concurrency"] in (16, 64)):
            diagnostics = {"read_profile_limit": 1024}
        if (job["mix"]["put"] == 100 and job["value_size"] == 1024
                and job["concurrency"] == (16 if selection == "nvmeof_m3_t2_5" else 64)
                and job["owner_count"] in (2, 5, 16)):
            diagnostics = {"write_timeline_limit": 1024}
        if diagnostics:
            job = _clone_job([], selection, job, job["group"], diagnostics=diagnostics)
        result.append(job)
    for selection, owners in (("nvmeof_m3_t1", 16), ("nvmeof_m3_t2_2", 2), ("nvmeof_m3_t2_5", 5)):
        source = next(job for job in result if job["selection"] == selection
                      and job["owner_count"] == owners and job["concurrency"] == 64
                      and job["mix"]["read"] == 100 and job["value_size"] == 1024)
        # Identical counts cover a conservative cache-hit planning rate; retain
        # the slower remote rate for both deadlines and qualify actual windows.
        index = result.index(source)
        sizing = _m3_measurement_sizing("read", 1024, 64, read_window_rate=500_000)
        source = _clone_job([], selection, source, "G33R", measurement_sizing=sizing,
                            measurement_operations=sizing["measurement_operations"],
                            warmup_operations=sizing["warmup_operations"])
        result[index] = source
        # 4096 keys * 1KiB = 4MiB; 8MiB also covers cache entry overhead.
        _clone_job(result, selection, source, "G33R", coordinator_cache_bytes=8 * 1024**2)
        if selection != "nvmeof_m3_t2_5":
            sizing = _m3_measurement_sizing("read", 65536, 64)
            _clone_job(result, selection, source, "G33R", value_size=65536,
                       diagnostics={"read_profile_limit": 1024}, measurement_sizing=sizing,
                       measurement_operations=sizing["measurement_operations"],
                       warmup_operations=sizing["warmup_operations"])
    # Match the four historical Valkey c16 workloads before diagnostic probes.
    matched = sorted((job for job in result if job["selection"] == "nvmeof_m3_t2_5"),
        key=lambda job: (0 if job["concurrency"] == 16 and job["mix"]["read"] == 100 else
                         1 if job["concurrency"] == 16 and job["mix"]["put"] == 100 else
                         2 if job["concurrency"] == 16 else 3,
                         job["concurrency"], job["value_size"], job["coordinator_cache_bytes"]))
    result = [job for job in result if job["selection"] != "nvmeof_m3_t2_5"] + matched
    for selection in M3_SELECTIONS:
        if sum(job["measurement_sizing"]["expected_archive_bytes"]
               for job in result if job["selection"] == selection) > 3_000_000_000:
            raise ValueError("M3 sample archive exceeds3GB; drop cells, not measurement seconds")
    return result


def _nvmeof_f7_highmem32(path):
    """Keep -16 workload controls with roughly ten-second measurement windows."""
    result = []
    selection = "nvmeof_f7_highmem32"
    reads = _nvmeof_reads_geometry(path)
    for group, size, concurrencies, operations in (("G30R", 65536, (16, 64), 600000),
                                                   ("G30S", 1024, (64,), 1500000)):
        for concurrency in concurrencies:
            source = _clone_source(reads, "G24Q", "tidehunter_nvme_rdma",
                                   size, concurrency, operation="read", drop_os_caches=False,
                                   live_io_queues=4, live_io_queue_size=128)
            for repeat in (0, 1):
                _clone_job(result, selection, source, group, repeat=repeat,
                           owner_trace=True, measurement_operations=operations,
                           warmup_operations=operations // 5)
    source = _clone_source(_nvmeof_parallel_writes(path), "G23W",
                           "tidehunter_nvme_rdma", 65536, 64,
                           durability_tier="native", live_leased_write_window=None)
    for repeat in (0, 1):
        _clone_job(result, selection, source, "G30W", repeat=repeat,
                   measurement_operations=350000, warmup_operations=70000)
    return result


def _nvmeof_first_put(sources):
    """Keep the reviewed first-put checks in their canary-first order."""
    result = []
    def pick(group, backend, size=1024, concurrency=1, repeat=0, **overrides):
        fields = dict(group=group, backend=backend, value_size=size, concurrency=concurrency,
                      repeat=repeat, diagnostics=None, measurement_operations=4096)
        if backend == "native":
            fields["native_durability"] = "page_cache"
        else:
            fields.update(history_persistence="wal_replay", live_write_mode="leased",
                          durability_tier="native", live_lease_ahead=True,
                          live_polled_writes=False, live_poll_queues=0)
        fields.update(overrides)
        matches = [source for source in sources
                   if all(source.get(key) == value for key, value in fields.items())]
        if len(matches) != 1:
            raise ValueError("NVMe-oF first-put source cell is not unique: " + str(fields))
        job = copy.deepcopy(matches[0])
        job.update(selection="nvmeof_first_put", group=group.replace("G19", "G20", 1))
        identity = hashlib.sha256(json.dumps(
            {key: value for key, value in job.items() if key != "case_id"},
            sort_keys=True, separators=(",", ":")).encode()).hexdigest()[:20]
        job["case_id"] = f"{job['group']}-r{repeat}-{identity}"
        result.append(job)
    pick("G19N", "native")
    pick("G19W", "tidehunter_nvme_rdma")
    pick("G19R", "tidehunter_nvme_rdma", size=65536, require_media_qualified=True,
         durability_tier="synchronous")
    pick("G19W", "tidehunter_nvme_rdma", repeat=1)
    for repeat in (0, 1):
        pick("G19W", "tidehunter_nvme_rdma", concurrency=16, repeat=repeat)
    for repeat in (0, 1):
        pick("G19W", "tidehunter_nvme_rdma", size=65536, concurrency=16, repeat=repeat)
    for size, concurrency in ((1024, 1), (65536, 16)):
        pick("G19W", "tidehunter_nvme_rdma", size=size, concurrency=concurrency,
             diagnostics={"write_timeline_limit": 4096})
    pick("G19W", "tidehunter_nvme_rdma", concurrency=16, measurement_operations=200000)
    pick("G19N", "native", size=65536, concurrency=16)
    return result


VALKEY_ANCHOR_GEOMETRY = (4, 128)


def _valkey_rdma_reads():
    """One standalone RAM-read primary and matched live TideHunter anchors."""
    result = []
    sources = make_focused_matrix("nvmeof_contracts")
    for size in (1024, 65536):
        source = _clone_source(sources, "G21R", "tidehunter_nvme_rdma", size, 16,
                               operation="read", drop_os_caches=False)
        for concurrency in (1, 16, 64):
            for repeat in (0, 1):
                job = copy.deepcopy(source)
                for key in tuple(job):
                    if key.startswith("live_") or key.startswith("nvmeof_") or key in (
                            "sealed_dataset", "history_persistence", "owner_polling",
                            "owner_wal_geometry", "media", "durability_tier"):
                        job.pop(key)
                job.update(backend="valkey_rdma", owner_count=1, repeat=repeat,
                           concurrency=concurrency, read_lanes=1, target_io="not_applicable",
                           case_kind="standard", profile="read-concurrent",
                           cohort="primary_rf1", warmup_operations=65536,
                           warmup_key_sweep=True)
                job = {key: value for key, value in job.items() if value is not None or key == "offered_ops_per_second"}
                _clone_job(result, "valkey_rdma_reads", job, "G25R")
        mixed = copy.deepcopy(result[-1])
        mixed.update(concurrency=16, repeat=0, profile="point-mixed",
                     mix=mix(read=50, put=50), warmup_key_sweep=False)
        _clone_job(result, "valkey_rdma_reads", mixed, "G25M")
        for concurrency in (16, 64):
            for queues, depth in ((1, 32), VALKEY_ANCHOR_GEOMETRY):
                clean = {key: value for key, value in source.items()
                         if value is not None or key == "offered_ops_per_second"}
                _clone_job(result, "valkey_rdma_reads", clean, "G25A",
                           concurrency=concurrency, read_lanes=4,
                           live_io_queues=queues, live_io_queue_size=depth,
                           live_max_inflight_requests=128)
    return result


def q0_matrix(spec):
    """Verify and return the actual ordered Q0 cases, not the unbound template."""
    jobs, attribution = q0_campaign.select_cases(make_focused_matrix(Q0_SELECTION), spec.get("case_binaries"))
    digest = hashlib.sha256(json.dumps(jobs, sort_keys=True, separators=(",", ":")).encode()).hexdigest()
    if (spec.get("bisect_revisions") != attribution or spec.get("job_count") != len(jobs)
            or spec.get("matrix_sha256") != digest):
        raise ValueError("Q0 selected cases or revision attribution differ from the bound matrix")
    return jobs


CAMPAIGN_B_NATIVE_POP = ("arm", "durability_tier", "nvmeof_route", "nvmeof_target", "target_io",
                         "owner_count", "owner_topology", "owner_polling", "owner_wal_geometry",
                         "owner_wal_prewrite", "owner_read_resident_first", "live_max_inflight_requests",
                         "remote_config_overrides", "measurement_sizing", "thread_cpu_sampling",
                         "device_counters", "history_persistence", "read_lanes",
                         "live_write_mode", "live_export_mode", "live_inline_reads",
                         "live_io_queues", "live_io_queue_size", "live_poll_queues",
                         "live_lease_ahead", "live_polled_writes")


def _campaign_b_source():
    """The first planned redrain job: the reviewed six-host TideHunter cell."""
    source = copy.deepcopy(make_focused_matrix(REDRAIN_AB_SELECTION)[0])
    source["owner_count"] = 5
    # Write-engine planning metadata is not a campaign-B bound.
    source.pop("measurement_sizing", None)
    # Guests resolve owner topology only for M3 selections (case_owner_job);
    # campaign B is not one, so a "separate" topology would prepare owners on
    # 9400 + index while every guest check expects the default 9400 endpoint.
    # Five owners on the first five nodes is the default one-owner-per-host path.
    source.pop("owner_topology", None)
    return source


# A duration-bound cell fails terminal admission when it reaches its operation
# ceiling before its wall-clock bound (analyze.py). The redrain source carries a
# 524,288-call ceiling, which a 20 s cell exceeds at 26,215 calls/s; the
# 2026-11-30 RDMA campaign measured up to about 200,000 calls/s. The ceiling is
# a bound, not a planned count: the runner streams its rows.
CAMPAIGN_B_TIMED_CALLS_PER_SECOND = 500_000


def _campaign_b_cell(result, source, selection, group, label, arm, repeat=0, **overrides):
    """One campaign-B cell; its arm binds the remote overrides into the job."""
    stated = {"arm": arm, "repeat": repeat, "profile": f"{group}-{label}-r{repeat}",
              "remote_config_overrides": copy.deepcopy(CAMPAIGN_B_ARM_P_OVERRIDES) if arm == "P" else {}}
    if "measurement_seconds" in overrides:
        stated["measurement_operations"] = (CAMPAIGN_B_TIMED_CALLS_PER_SECOND
                                            * overrides["measurement_seconds"])
    stated.update(copy.deepcopy(overrides))
    return _clone_job(result, selection, source, group, case_label=label, **stated)


def _campaign_b_w1():
    """Floors, the arm-P smoke, the synchronous tier, the D-P-P-D publication
    A/B cells, the read cells and the arm-P 64 KiB stall, in execution order.

    The stall cell runs last: a write-core fail-stop is a workload failure that
    aborts the window, so it must not cost the cells after it."""
    source = _campaign_b_source()
    jobs = floor_cells(FLOOR_CELLS_V1, prefix="cb1-", backend="tidehunter_nvme_rdma", owner_count=5)
    _campaign_b_cell(jobs, source, "campaign_b_w1", "CB1", "smoke-p", "P",
                     value_size=64, concurrency=1, keys=262_144, measurement_seconds=10)
    for concurrency in (1, 4):
        _campaign_b_cell(jobs, source, "campaign_b_w1", "CB1", f"sync-c{concurrency}", "D",
                         value_size=64, concurrency=concurrency, keys=262_144,
                         durability_tier="synchronous", measurement_seconds=20)
    for label, shape in (
            ("ab-put64-c1", {"value_size": 64, "concurrency": 1, "keys": 262_144}),
            ("ab-put64-c4", {"value_size": 64, "concurrency": 4, "keys": 262_144}),
            ("ab-put64-c8", {"value_size": 64, "concurrency": 8, "keys": 262_144}),
            ("ab-put64k-c4", {"value_size": 65_536, "concurrency": 4, "keys": 16_384,
                              "owner_wal_geometry": "research"}),
            ("ab-mixed1k-c8", {"value_size": 1024, "concurrency": 8, "keys": 1_048_576,
                               "mix": mix(read=45, put=45, delete=5, missing_read=5)})):
        for arm, repeat in (("D", 0), ("P", 1), ("P", 2), ("D", 3)):
            _campaign_b_cell(jobs, source, "campaign_b_w1", "CB1", f"{label}-{arm}", arm,
                             repeat=repeat, measurement_seconds=20, **shape)
    for label, shape in (
            ("read-1k-c1", {"mix": mix(read=100), "value_size": 1024, "concurrency": 1,
                            "keys": 1_048_576}),
            ("read-1k-c4", {"mix": mix(read=100), "value_size": 1024, "concurrency": 4,
                            "keys": 1_048_576}),
            ("read-1k-c8", {"mix": mix(read=100), "value_size": 1024, "concurrency": 8,
                            "keys": 1_048_576}),
            ("read-64k-c8", {"mix": mix(read=100), "value_size": 65_536, "concurrency": 8,
                             "keys": 16_384}),
            ("read-many64-4k-c8", {"mix": mix(get_many=100), "value_size": 4096, "concurrency": 8,
                                   "keys": 262_144, "batch_size": 64}),
            ("read-1k-c8-poll2", {"mix": mix(read=100), "value_size": 1024, "concurrency": 8,
                                  "keys": 1_048_576, "live_poll_queues": 2})):
        _campaign_b_cell(jobs, source, "campaign_b_w1", "CB1", label, "D",
                         measurement_seconds=20, case_kind="live_read", **shape)
    _campaign_b_cell(jobs, source, "campaign_b_w1", "CB1", "stall-64k", "P",
                     value_size=65_536, concurrency=8, keys=16_384,
                     owner_wal_geometry="research", owner_wal_prewrite=True,
                     measurement_operations=98_304)
    return jobs


def _campaign_b_w2():
    """The 320 GiB larger-than-memory cells; every case gets a fresh fill."""
    source = _campaign_b_source()
    jobs = []
    base = {"keys": 5_242_880, "value_size": 65_536, "measurement_seconds": 60,
            "owner_wal_geometry": "native_default", "case_limits": dict(CAMPAIGN_B_CASE_LIMITS)}
    for label, arm, shape in (
            ("L1", "D", {"mix": mix(read=100), "concurrency": 8, "case_kind": "live_read"}),
            ("L2", "D", {"mix": mix(read=100), "concurrency": 1, "case_kind": "live_read"}),
            ("L3", "D", {"mix": mix(read=100), "concurrency": 8, "case_kind": "live_read",
                         "distribution": {"zipf": {"exponent": 2}}}),
            ("L4", "D", {"mix": mix(read=50, put=50), "concurrency": 8}),
            ("L5", "P", {"mix": mix(read=50, put=50), "concurrency": 8}),
            ("L6", "D", {"mix": mix(get_many=100), "concurrency": 8, "case_kind": "live_read",
                         "batch_size": 8})):
        _campaign_b_cell(jobs, source, "campaign_b_w2", "CB2", label, arm, **base, **shape)
    return jobs


def _campaign_b_native(job):
    """The native-twin conversion of one campaign-B cell (reviewed twin recipe)."""
    native = {**job, "backend": "native", "native_durability": "page_cache",
              "native_wal_geometry": "native_default"}
    for name in CAMPAIGN_B_NATIVE_POP:
        native.pop(name, None)
    if job.get("offered_ops_per_second") is None:
        # One in-process client: a closed-loop cell keeps its calls in flight
        # on the caller instead of one worker hop per call, as the reviewed
        # native twin recipe does.
        native["caller_dispatch"] = True
        native["client_shards"] = job["concurrency"]
    return native


def _campaign_b_twin():
    """T1-T4: the native twins of W2's L1-L4 on the same 320 GiB dataset."""
    w2 = _campaign_b_w2()
    jobs = []
    for index, label in enumerate(("T1", "T2", "T3", "T4")):
        _clone_job(jobs, "campaign_b_twin", _campaign_b_native(w2[index]), "CBT",
                   case_label=label, profile=f"CBT-{label}-r0", repeat=0)
    return jobs


def _campaign_b_twin_rehearsal():
    """The scaled rehearsal twin; its second case fails on a 1 s preload deadline."""
    jobs = []
    for index, job in enumerate(_campaign_b_twin()):
        scaled = {**job, "keys": CAMPAIGN_B_REHEARSAL_KEYS, "measurement_seconds": 5,
                }
        _clone_job(jobs, CAMPAIGN_B_REHEARSAL_SELECTION, scaled, "CBTR",
                   case_label=f"T{index + 1}", profile=f"CBTR-T{index + 1}-r0", repeat=0)
        if index == 0:
            failed = {**scaled, "case_limits": {**scaled["case_limits"], "deadline_seconds": 1}}
            _clone_job(jobs, CAMPAIGN_B_REHEARSAL_SELECTION, failed, "CBTR",
                       case_label="T0-fail", profile="CBTR-T0-fail-r0", repeat=0)
    return jobs



# The W3 rehearsal scale: keys at or below 8192, a 5 s bound for timed cells
# with an operation ceiling that cannot be reached before the bound, and a
# 2048-operation ceiling for count cells.
CAMPAIGN_B_W3_REHEARSAL_TIMED_SECONDS = 5
CAMPAIGN_B_W3_REHEARSAL_COUNT_OPERATIONS = 2048
CAMPAIGN_B_W3_REHEARSAL_KEYS = 4096
CAMPAIGN_B_W3_REHEARSAL_WARMUP = 512
# The W3 rehearsal series families, in rehearsal order. A family runs one
# representative: the synchronous tier when the family has one, else native;
# the lowest concurrency; the first in source order on a tie. Merges and cuts:
# sui-read-8k merges into sui-read (same profile, tier and size class), the
# -poll1 probes merge into sui-read (W1 rehearsed the live poll queues on
# fi15), sui-checkpoint-batch256-catchup merges into sui-checkpoint-batch256
# (one batch-limit family), and dispatch-write is cut (dispatch-read carries
# the caller_dispatch mechanism; the write side runs in the plane cells and
# sui-put).
CAMPAIGN_B_W3_REHEARSAL_FAMILIES = ("sui-read", "sui-getmany8", "sui-exists-proxy",
                                    "sui-checkpoint-batch256", "sui-checkpoint-64k",
                                    "sui-put", "write-diag", "dispatch-read", "sui-diag")
_CAMPAIGN_B_W3_REPEAT_TOKEN = re.compile(r"-r[0-9]+(?=-|$)")
_CAMPAIGN_B_W3_CONCURRENCY_TOKEN = re.compile(r"-c[0-9]+(?:-poll1)?$")


def _campaign_b_w3_source_jobs():
    """The sealed five-owner KV cells in source order, digest-bound.

    W3 re-runs the reviewed five-owner launch matrix minus its seven
    FLOOR_CELLS_V1 cells. The source spec is frozen in campaign_b_w3_source.py
    and its matrix digest is the reviewed five-owner launch digest, so a drift
    in the builder or in the frozen spec refuses the window before any fleet.
    """
    from campaign_b_w3_source import (CAMPAIGN_B_W3_SOURCE,
                                      CAMPAIGN_B_W3_SOURCE_MATRIX_SHA256)
    jobs = make_matrix(copy.deepcopy(CAMPAIGN_B_W3_SOURCE))
    if matrix_digest(jobs) != CAMPAIGN_B_W3_SOURCE_MATRIX_SHA256:
        raise ValueError("campaign-B W3 source differs from the reviewed five-owner matrix")
    return [job for job in jobs if job.get("case_kind") not in FLOOR_CASE_KINDS]


def _campaign_b_w3_label(case_id):
    """The traceable W3 case label of one five-owner case ID."""
    if not case_id.startswith("5o-"):
        raise ValueError("campaign-B W3 source cell lacks its five-owner case ID")
    return _CAMPAIGN_B_W3_REPEAT_TOKEN.sub("", case_id[3:])


def _campaign_b_w3_canary(job):
    """The canary rank of one five-owner cell, or None for the grouped rest.

    The reviewer-listed failure-prone kinds run first on the fi15 harness.
    Each rank is a distinct (profile, tier, value-size, offered-rate/series-
    kind) combination; lower sorts first.
    """
    profile = job["profile"]
    synchronous = 0 if job["durability_tier"] == "synchronous" else 1
    size = job["value_size"]
    series = job.get("series_suffix", "")
    base = not series and job["repeat"] == 0 and "live_io_queues" not in job
    if profile == "write-batch32" and size == 65_536:
        return (0, synchronous)
    if profile.startswith("offered-"):
        return (1, -int(profile.split("-")[1]), synchronous)
    if profile == "point-mixed":
        return (2, -size, synchronous)
    if profile == "read-many32" and size == 65_536:
        return (3,)
    if profile == "zipf-read":
        return (4,)
    if profile == "write-concurrent" and job["durability_tier"] == "synchronous" and base:
        return (5, -size)
    if series.endswith(("-c1", "-c2")):
        return (6,)
    return None


def _campaign_b_w3():
    """W3: the sealed five-owner matrix under the campaign-B source fixes.

    Execution order is error-susceptible first:

    1. the canaries of `_campaign_b_w3_canary`, in rank order: write-batch32
       at 65,536 B (synchronous, then native); the offered-rate cells (rate
       50000, 10000 and 1000, synchronous then native at each rate); the
       point-mixed cells (65,536 B down to 64 B, synchronous then native at
       each size); read-many32 at 65,536 B native; zipf-read at 1024 B
       native; the synchronous write-concurrent base cells (65,536 B down to
       64 B); and the series probes whose suffix ends -c1 or -c2, in source
       order;
    2. the remaining cells grouped by profile (alphabetical), source order
       inside each group.

    Every cell keeps its five-owner shape and parameters; the only changes
    are the campaign-B source fixes `_clone_job` applies (owner_count 5, WAL
    replay persistence, the live-route lease flags) plus arm D with empty
    remote overrides and the CB3 case identity. The seven FLOOR_CELLS_V1
    cells stay excluded: W1 measured them, and the NVMe-oF fio floor branch
    of run_fio_case is unreachable for any admissible job, so no floor cell
    runs in this window.
    """
    source = _campaign_b_w3_source_jobs()

    def rank(pair):
        index, job = pair
        canary = _campaign_b_w3_canary(job)
        if canary is None:
            return (1, job["profile"], index)
        return (0, *canary, index)

    jobs = []
    for _, job in sorted(enumerate(source), key=rank):
        _clone_job(jobs, "campaign_b_w3", job, "CB3",
                   case_label=_campaign_b_w3_label(job["case_id"]),
                   arm="D", owner_count=5, remote_config_overrides={})
    return jobs


def _campaign_b_w3_rehearsal_family(suffix):
    """The rehearsal family of one series suffix, or None when cut."""
    if suffix.startswith("sui-cap-read"):
        return None  # the capacity ladder rehears as its own group
    family = _CAMPAIGN_B_W3_CONCURRENCY_TOKEN.sub("", suffix)
    if family.startswith("sui-read-8k"):
        family = "sui-read"
    elif family.startswith("sui-checkpoint-batch256-catchup"):
        family = "sui-checkpoint-batch256"
    elif family.startswith("dispatch-write"):
        return None  # dispatch-read carries the caller_dispatch mechanism
    elif family.startswith("write-diag"):
        family = "write-diag"
    elif family.startswith("dispatch-"):
        family = family.rsplit("-", 1)[0]
    return family


def _campaign_b_w3_rehearsal_scale(job):
    """The rehearsal scale of one W3 cell.

    Keys stay at or below 8192 (4096 everywhere: a small preload); the
    warmup stays small (512 operations, the five-owner base-cell value); a
    timed cell keeps a 5 s bound with an operation ceiling that cannot be
    reached before the bound (the cell's own ceiling rate, at least the
    campaign-B peak assumption, times the bound: an exists-only cell ran at
    800k calls/s, above the 500k/s assumption); a count cell stops
    at 2048 operations.
    """
    scaled = copy.deepcopy(job)
    scaled["keys"] = CAMPAIGN_B_W3_REHEARSAL_KEYS
    scaled["warmup_operations"] = min(scaled.get("warmup_operations", 0),
                                      CAMPAIGN_B_W3_REHEARSAL_WARMUP)
    if scaled.get("measurement_seconds") is not None:
        rate = max(CAMPAIGN_B_TIMED_CALLS_PER_SECOND,
                   job["measurement_operations"] // job["measurement_seconds"])
        scaled["measurement_seconds"] = CAMPAIGN_B_W3_REHEARSAL_TIMED_SECONDS
        scaled["measurement_operations"] = rate * CAMPAIGN_B_W3_REHEARSAL_TIMED_SECONDS
    else:
        scaled["measurement_operations"] = CAMPAIGN_B_W3_REHEARSAL_COUNT_OPERATIONS
    return scaled


def _campaign_b_w3_rehearsal():
    """The scaled GCP rehearsal of every W3 kind, one cell per kind: 33 cells.

    Order: the plane cells (one per (profile, tier, size class) W3 contains
    among its base cells, size class <= 8 KiB or 64 KiB; the representative is
    the largest base cell of its class), the series families (one
    representative each, see CAMPAIGN_B_W3_REHEARSAL_FAMILIES), one
    offered-rate cell per tier (the highest rate), one capacity-ladder cell
    (the gentlest rate), and the four unrehearsed W2 shapes L2, L3, L5 and
    L6. (read-concurrent, synchronous) has no base cell in W3 - its two
    synchronous copies are dispatch-read series probes, which the series
    group rehearses - so those combos are skipped. read-many32 has no
    synchronous cell at all: drop_synchronous_reads dropped the pure-read
    synchronous copies and none carries a keep flag. Every cell keeps its W3
    shape and the campaign-B fixes; the scale is
    `_campaign_b_w3_rehearsal_scale`.
    """
    source = _campaign_b_w3_source_jobs()

    def base(job):
        return (not job.get("series_suffix") and job["repeat"] == 0
                and "live_io_queues" not in job)

    def tier_rank(tier):
        return 0 if tier == "synchronous" else 1

    def size_class(job):
        return ("le8k", 0) if job["value_size"] <= 8192 else ("64k", 1)

    picks = []
    planes = {}
    for index, job in enumerate(source):
        if not base(job) or job["profile"].startswith("offered-"):
            continue
        key = (job["profile"], job["durability_tier"]) + size_class(job)
        candidate = (job["value_size"], -index)
        if key not in planes or candidate > planes[key][0]:
            planes[key] = (candidate, job)
    for key in sorted(planes, key=lambda item: (item[0], tier_rank(item[1]), item[3])):
        picks.append((planes[key][1], f"plane-{key[0]}-{key[1]}-{key[2]}"))

    families = {}
    for index, job in enumerate(source):
        suffix = job.get("series_suffix")
        if suffix is None:
            continue
        family = _campaign_b_w3_rehearsal_family(suffix)
        if family is None:
            continue
        candidate = (tier_rank(job["durability_tier"]), job["concurrency"], index)
        if family not in families or candidate < families[family][0]:
            families[family] = (candidate, job)
    if set(families) != set(CAMPAIGN_B_W3_REHEARSAL_FAMILIES):
        raise ValueError("campaign-B W3 rehearsal families differ from the reviewed set")
    for family in CAMPAIGN_B_W3_REHEARSAL_FAMILIES:
        picks.append((families[family][1], f"series-{family}"))

    offered = {}
    for index, job in enumerate(source):
        if not job["profile"].startswith("offered-"):
            continue
        tier = job["durability_tier"]
        rate = int(job["profile"].split("-")[1])
        if tier not in offered or (rate, -index) > offered[tier][0]:
            offered[tier] = ((rate, -index), job)
    for tier in ("synchronous", "native"):
        rate = offered[tier][0][0]
        picks.append((offered[tier][1], f"offered-{rate}-{tier}"))

    capacity = [(job["offered_ops_per_second"], index, job)
                for index, job in enumerate(source) if "capacity_step" in job]
    if not capacity:
        raise ValueError("campaign-B W3 source has no capacity-ladder cell")
    rate, _, cap_job = min(capacity, key=lambda row: (row[0], row[1]))
    picks.append((cap_job, f"cap-{rate}"))

    w2 = _campaign_b_w2()
    for index, label in ((1, "w2-L2"), (2, "w2-L3"), (4, "w2-L5"), (5, "w2-L6")):
        picks.append((w2[index], label))

    jobs = []
    for job, label in picks:
        scaled = _campaign_b_w3_rehearsal_scale(job)
        # A W2 shape already carries its campaign-B arm and fixes; a
        # five-owner cell takes the campaign-B arm-D conversion.
        stated = ({"profile": f"CB3R-{label}-r{scaled['repeat']}"} if "arm" in job
                  else {"arm": "D", "owner_count": 5, "remote_config_overrides": {},
                        "profile": f"CB3R-{label}-r{scaled['repeat']}"})
        _clone_job(jobs, "campaign_b_w3_rehearsal", scaled, "CB3R",
                   case_label=label, **stated)
    return jobs


def _campaign_b_cases(selection):
    """The campaign-B cell set of one reviewed selection."""
    if selection == "campaign_b_w1":
        jobs = _campaign_b_w1()
    elif selection == "campaign_b_w2":
        jobs = _campaign_b_w2()
    elif selection == "campaign_b_twin":
        jobs = _campaign_b_twin()
    elif selection == CAMPAIGN_B_REHEARSAL_SELECTION:
        jobs = _campaign_b_twin_rehearsal()
    elif selection == "campaign_b_w3":
        jobs = _campaign_b_w3()
    elif selection == "campaign_b_w3_rehearsal":
        jobs = _campaign_b_w3_rehearsal()
    elif selection in ("campaign_b_w4_k", "campaign_b_w4_k_rehearsal",
                       "campaign_b_w4_k_twin", "campaign_b_w4_k_twin_k3"):
        import w4_campaign
        jobs = w4_campaign.matrix(selection)
    else:
        raise ValueError("unknown campaign-B selection")
    ids = [job["case_id"] for job in jobs]
    if len(ids) != len(set(ids)):
        raise ValueError("duplicate campaign-B case ID")
    return jobs


def make_focused_matrix(selection, drops=()):
    if isinstance(selection, str) and selection.startswith("fair_"):
        # The fair campaign owns its cell list in fair_campaign; this dispatch
        # keeps the one reviewed route, no second launcher.
        import fair_campaign
        return fair_campaign.fleet_cells(selection, tuple(drops))
    if selection in CAMPAIGN_B_SELECTIONS or selection == CAMPAIGN_B_REHEARSAL_SELECTION:
        return _campaign_b_cases(selection)
    if selection in PAPER_SELECTIONS:
        import paper_campaign
        return paper_campaign.make_jobs(selection)
    if selection not in FOCUSED_SELECTIONS:
        raise ValueError("unknown focused selection")
    if selection in M3_SELECTIONS:
        return copy.deepcopy([job for job in _m3_cases().values() if job["selection"] == selection])
    if selection == "valkey_rdma_reads":
        return _valkey_rdma_reads()
    if selection in TOOL_SELECTIONS:
        import fleet_tools
        return fleet_tools.make_jobs()
    jobs = _focused_jobs()
    ids = [job["case_id"] for job in jobs]
    if len(ids) != len(set(ids)):
        raise ValueError("duplicate focused case ID")
    if len(jobs) != FOCUSED_COUNTS["nvmeof_path_compact"]:
        raise ValueError("focused matrix size differs from its reviewed count")
    if selection in NVMEOF_PATH_SELECTIONS:
        path = jobs
        if selection == NVMEOF_PATH_SELECTIONS[0]:
            return path
        if selection == "nvmeof_path_fix":
            return _nvmeof_path_fix(path)
        if selection == "nvmeof_first_put":
            return _nvmeof_first_put(make_focused_matrix("nvmeof_path_fix"))
        if selection == "nvmeof_reads_geometry_rest2":
            return _nvmeof_reads_geometry_rest2(path)
        if selection == "nvmeof_reads_geometry_rest":
            return _nvmeof_reads_geometry_rest(path)
        if selection == "nvmeof_reads_geometry":
            return _nvmeof_reads_geometry(path)
        if selection == "nvmeof_parallel_writes":
            return _nvmeof_parallel_writes(path)
        if selection == "nvmeof_single_caller":
            return _nvmeof_single_caller(path)
        if selection == "nvmeof_f6":
            return _nvmeof_f6(path)
        if selection == "nvmeof_f6b":
            return _nvmeof_f6b(path)
        if selection == "nvmeof_f8":
            return _nvmeof_f8(path)
        if selection == "nvmeof_f7_highmem32":
            return _nvmeof_f7_highmem32(path)
        if selection == "nvmeof_contracts_crossing2":
            return _nvmeof_contracts_crossing2(path)
        if selection == "nvmeof_contracts_crossing":
            return _nvmeof_contracts_crossing(path)
        if selection == "nvmeof_contracts":
            return _nvmeof_contracts(path)
        result = []
        for source in path:
            group = source["group"]
            c1 = source["concurrency"] == 1
            r0 = source["repeat"] == 0
            small = source["value_size"] == 1024
            tier = source["native_durability"] if source["backend"] == "native" else source["durability_tier"]
            page = tier in ("page_cache", "native")
            cold = source.get("media", {}).get("expected") == "cold"
            if group == "G18N":
                keep = ((page or c1) and (r0 or (page and c1)) if source["mix"]["put"]
                        else (r0 or c1) if cold else r0 and (c1 or small))
            elif group == "G18W":
                keep = (source.get("owner_history_diagnostics", False)
                        or source["measurement_operations"] == 200000
                        or (page or c1) and (r0 or (page and c1)))
            elif group == "G18R":
                keep = ((source["live_inline_reads"] and source["live_poll_queues"] == 0)
                        or (small and r0)) if c1 else r0
            elif group == "G18M":
                keep = r0 and (source["coordinator_cache_bytes"] or c1 or small)
            elif group == "G18B":
                keep = small and c1 and page if source["mix"]["put_batch"] else cold
            else:
                keep = r0 and ((c1 and source["live_io_queues"] == 1)
                               or (source["concurrency"] == 16 and source["live_io_queues"] == 4))
            if keep:
                job = copy.deepcopy(source)
                job["selection"] = selection
                # Dataset identities remain those of the reviewed compact source.
                identity_fields = {key: value for key, value in job.items() if key != "case_id"}
                identity = hashlib.sha256(json.dumps(identity_fields, sort_keys=True,
                                                     separators=(",", ":")).encode()).hexdigest()[:20]
                job["case_id"] = f"{group}-r{job['repeat']}-{identity}"
                result.append(job)
        counts = {group: sum(job["group"] == group for job in result)
                  for group in _FOCUSED_GROUP_COUNTS[selection]}
        if len(result) != FOCUSED_COUNTS[selection] or counts != _FOCUSED_GROUP_COUNTS[selection]:
            raise ValueError("NVMe-oF core matrix differs from its reviewed counts")
        priority = []
        for matches_case in (
                lambda job: (job["group"] == "G18N" and job["backend"] == "native"
                             and job["mix"]["put"] == 100 and job["value_size"] == 1024
                             and job["concurrency"] == 1 and job["native_durability"] == "page_cache"
                             and job["repeat"] == 0),
                lambda job: job.get("require_media_qualified", False),
                lambda job: (job["group"] == "G18B" and job["backend"] == "native"
                             and job["mix"]["get_many"] == 100
                             and job.get("media", {}).get("expected") == "cold")):
            matches = [job for job in result if matches_case(job)]
            if len(matches) != 1:
                raise ValueError("NVMe-oF core priority case is not unique")
            priority.append(matches[0])
        priority_ids = {job["case_id"] for job in priority}
        result = priority + [job for job in result if job["case_id"] not in priority_ids]
        return result
def _focused_exact(actual, expected):
    if type(actual) is not type(expected):
        return False
    if isinstance(expected, dict):
        return actual.keys() == expected.keys() and all(_focused_exact(actual[k], v) for k, v in expected.items())
    if isinstance(expected, list):
        return len(actual) == len(expected) and all(_focused_exact(a, b) for a, b in zip(actual, expected))
    return actual == expected


# The nvmeof kinds run a fabric floor or a stage trace on a prepared namespace;
# their schema is owned by experiments/gcp-rdma/nvmeof_path_probe.py.
FLOOR_CASE_KINDS = ("net_floor", "ssd_floor", "fio_floor", "ssd_write_floor",
                    "nvmeof_floor", "nvmeof_stage_trace")
NET_FLOOR_TOOLS = ("ib_send_lat", "ib_read_lat", "ib_write_lat", "fi_pingpong", "tcp_rtt",
                   "ib_read_bw", "ib_send_bw")
FLOOR_BLOCK_BYTES = (4096, 8192, 65536)


def _floor_uint(value, *, maximum=2**63 - 1, minimum=0):
    return type(value) is int and minimum <= value <= maximum


def validate_floor_job(job):
    """Schema admission for a standalone floor cell in any admitted campaign mode.

    A floor owns its own cell and runs with no benchmark cell active; it shares
    no workload phase with the KV cells, so this validates only the fields the
    floor runner and its evidence schema consume.
    """
    if not isinstance(job, dict) or job.get("case_kind") not in FLOOR_CASE_KINDS:
        raise ValueError("floor job requires a floor case_kind")
    if not isinstance(job.get("case_id"), str) or not job["case_id"]:
        raise ValueError("floor case_id is required")
    for name in ("profile", "cohort", "backend"):
        if not isinstance(job.get(name), str) or not job[name]:
            raise ValueError("floor job requires its " + name)
    for name in ("repeat", "value_size"):
        if not _floor_uint(job.get(name), minimum=0 if name == "repeat" else 1):
            raise ValueError("floor job requires a valid " + name)
    owner_count = job.get("owner_count", 5)
    if not _floor_uint(owner_count, minimum=1, maximum=5):
        raise ValueError("floor job requires a valid owner_count")
    kind = job["case_kind"]
    if kind in ("nvmeof_floor", "nvmeof_stage_trace"):
        # The path probe owns the exact floor/trace schema; it ships with the
        # package when these cells are emitted.
        import sys
        from pathlib import Path
        root = Path(__file__).resolve().parent.parent / "gcp-rdma"
        if str(root) not in sys.path:
            sys.path.insert(0, str(root))
        import nvmeof_path_probe
        return (nvmeof_path_probe.validate_floor_job(job) if kind == "nvmeof_floor"
                else nvmeof_path_probe.validate_trace_job(job))
    if kind == "net_floor":
        net = job.get("net")
        # The bandwidth tools add one dimension: the queue (QP) count.
        bandwidth = isinstance(net, dict) and isinstance(net.get("tool"), str) \
            and net["tool"].endswith("_bw")
        keys = {"tool", "mode", "interface", "provider", "endpoint", "sizes",
                "iterations", "warmup", "peer_index"}
        if bandwidth:
            keys.add("qps")
        if not isinstance(net, dict) or set(net) != keys:
            raise ValueError("net floor requires its exact schema")
        if (net["tool"] not in NET_FLOOR_TOOLS or net["mode"] not in ("polled", "event")
                or net["interface"] not in ("rdma0", "tcp")
                or net["provider"] is not None or net["endpoint"] is not None):
            raise ValueError("invalid net floor tool, mode or interface")
        if bandwidth and not _floor_uint(net.get("qps"), minimum=1, maximum=16):
            raise ValueError("invalid net floor queue count")
        sizes = net["sizes"]
        if (not isinstance(sizes, list) or not 1 <= len(sizes) <= 8
                or any(not _floor_uint(size, minimum=1) for size in sizes)
                or len(set(sizes)) != len(sizes)
                or not _floor_uint(net["iterations"], minimum=1, maximum=10**7)
                or not _floor_uint(net["warmup"], maximum=10**7)
                or not _floor_uint(net["peer_index"], maximum=owner_count - 1)):
            raise ValueError("invalid net floor sizes, iterations or peer")
        return job
    if kind == "ssd_floor":
        ssd = job.get("ssd")
        if (not isinstance(ssd, dict) or ssd.get("block_bytes") not in FLOOR_BLOCK_BYTES
                or not _floor_uint(ssd.get("region_bytes"), minimum=ssd["block_bytes"])
                or not _floor_uint(ssd.get("age_seconds"), maximum=600)
                or not _floor_uint(ssd.get("runtime_seconds"), minimum=1, maximum=60)
                or ssd.get("state") not in ("fresh", "aged")
                or ssd.get("host", "owner0") not in ("client", "owner0")):
            raise ValueError("invalid SSD floor dimensions")
        return job
    if kind == "fio_floor":
        fio = job.get("fio")
        if (not isinstance(fio, dict) or fio.get("location") not in ("local_file", "nvmeof_namespace")
                or fio.get("block_bytes") not in FLOOR_BLOCK_BYTES
                or fio.get("queue_depth") not in (1, 4, 16, 32)
                or not _floor_uint(fio.get("runtime_seconds"), minimum=1, maximum=60)
                or fio.get("direct") is not True or fio.get("pattern") != "randread"
                or not _floor_uint(fio.get("controllers", 1), minimum=1, maximum=4)
                or fio.get("location") == "local_file" and fio.get("controllers", 1) != 1):
            raise ValueError("invalid fio floor dimensions")
        if "target_io" in job:
            if job["target_io"] not in ("direct", "buffered"):
                raise ValueError("invalid fio floor target mode")
            if (job["target_io"] == "direct"
                    and (fio.get("location") != "nvmeof_namespace"
                         or fio.get("direct") is not True)):
                raise ValueError("direct fio floor target requires a direct remote namespace")
        return job
    if not isinstance(job.get("ssd_write"), dict):
        raise ValueError("SSD write floor requires its dimensions")
    return job


def validate_case_job(job):
    """Admit a case by kind: floor cells use their own schema, everything else the focused review."""
    if isinstance(job, dict) and job.get("case_kind") in FLOOR_CASE_KINDS:
        return validate_floor_job(job)
    return validate_focused_job(job)


def validate_focused_job(job):
    """Validate an exact case; selection is its minimum included campaign selection.

    Recommended cases also belong to full; only the appended cases require full.
    """
    if not isinstance(job, dict):
        raise ValueError("focused job must be an object")
    active_owner_count(job)
    case_id = job.get("case_id")
    if not isinstance(case_id, str):
        raise ValueError("focused case_id is required")
    if os.environ.get("TH_LOCAL_UNREVIEWED_CELLS") == "1":
        # Local single-host rehearsal only: the operator states that this cell
        # is not a reviewed fleet case (the guard protects paid-fleet
        # admission). The owner count still passed the check above.
        return job
    if isinstance(job.get("selection"), str) and job["selection"].startswith("fair_"):
        import fair_campaign
        fair_campaign.admit_reviewed_case(job)
        return job
    candidates = (make_focused_matrix(job["selection"])
                  if job.get("selection") in ("valkey_rdma_reads", *NVMEOF_PATH_SELECTIONS, *TOOL_SELECTIONS,
                                              *CAMPAIGN_B_SELECTIONS, CAMPAIGN_B_REHEARSAL_SELECTION,
                                              *PAPER_SELECTIONS)
                  else _focused_jobs())
    expected = next((item for item in candidates if item["case_id"] == case_id), None)
    if expected is None or not _focused_exact(job, expected):
        raise ValueError("focused job differs from the exact reviewed case")
    return job


def validate_media_sample_count(media, samples, config):
    successful_reads = analyze.successful_read_keys(samples, config["workload"]["batch_size"])
    if media["successful_reads"] != successful_reads:
        raise ValueError("media successful reads differ from raw samples")


def make_owner_admission_config(config, owner_count):
    """Keep prepared owner authority, but never inherit a measured workload."""
    keys = 16 * owner_count
    backend = copy.deepcopy(config["backend"])
    options = backend["options"]
    options["coordinator_read_cache_bytes"] = 0
    options["external_remote_config"].update(read_cache_bytes=0, read_lanes=1,
                                              pin_read_lanes=False)
    return {"schema_version": 1, "backend": backend, "seed": 1775,
        "namespace": "owner-admission",
        "dataset": {"keys": keys, "value_size": 1024, "entropy": 1.0},
        "workload": {"kind": "synthetic", "distribution": "uniform", "mix": mix(read=100),
                     "batch_size": 32, "put_key_policy": "overwrite"},
        "execution": {"mode": "closed_loop", "concurrency": owner_count,
            "queue_capacity": owner_count, "request_timeout_ms": 10000,
            "offered_ops_per_second": None},
        "phases": {"preload": True, "verify_existing_dataset": False,
            "evict_mapped_wal_before_measurement": False, "warmup_operations": 0,
            "warmup_key_sweep": False, "measurement_key_sweep": True,
            "aging_operations": 0, "measurement_operations": keys},
        "qualification_only": False, "source_revision": config["source_revision"],
        "limits": {"max_keys": keys, "max_bytes": keys * 1024,
            "max_operations": 2 * keys, "deadline_seconds": M3_OWNER_ADMISSION_TIMEOUT_SECONDS,
            "shutdown_grace_seconds": 20}}


def requested_read_profile_limit(job):
    """The read-profile sample limit a job plans, from either stated form.

    A probe series states it as `read_profile` ("off" or a sample count); the
    focused and standard specs state it under `diagnostics`. One resolver serves
    the run config and every admission that compares the executed limit.
    """
    stated = job.get("read_profile")
    if stated is not None and stated != "off":
        if type(stated) is not int or not 1 <= stated <= 65536:
            raise ValueError("read_profile must be off or a bounded sample limit")
        return stated
    if stated == "off":
        return 0
    value = job.get("diagnostics", {}).get("read_profile_limit", 0)
    if type(value) is not int or not 0 <= value <= 65536:
        raise ValueError("diagnostics.read_profile_limit must be an integer in 0..65536")
    return value


REPLAY_FIXTURE = "sui-mainnet/fixture/manifest.json"
# A replay cell admits the trace cost of its own repetitions plus a tenth. The
# fixture is pinned by digest and the repetitions are fixed, so the cost is
# exact: a ceiling below it is a defect, and every replay cell is checked
# against the packaged binary's configuration admission before it is emitted.
REPLAY_LIMIT_TENTHS = 11


def replay_trace_rows(path, preload):
    """Record kind, table and key/value lengths of one replay trace file.

    Mirrors `mainnet_trace::decode`: a 64-byte header, then length-prefixed
    records whose kind sits at offset 4 and whose row body starts at offset 8.
    """
    raw = Path(path).read_bytes()
    if raw[:8] != (b"THMNPRE1" if preload else b"THMNTRC1"):
        raise ValueError("replay trace has the wrong record magic")
    rows = []
    offset = 64
    while offset < len(raw):
        length = struct.unpack_from("<I", raw, offset)[0]
        if length < 8 or offset + length > len(raw):
            raise ValueError("replay trace has an invalid record length")
        end = offset + length
        kind = raw[offset + 4]
        body = raw[offset + 8:end]
        if kind in (3, 4):
            read = kind == 4
            start = 16 if read else 12
            table = struct.unpack_from("<H", body, 4 if read else 0)[0]
            key_bytes = struct.unpack_from("<I", body, 8 if read else 4)[0]
            value_bytes = struct.unpack_from("<I", body, 12 if read else 8)[0]
            if start + key_bytes + value_bytes != len(body):
                raise ValueError("replay trace row length mismatch")
            # A read of the overlay has a producer inside the window, so
            # `validate` does not count it as an operation.
            rows.append((kind, table, key_bytes, value_bytes,
                         1 if read and body[6] == 1 else 0))
        elif kind not in (1, 2, 5):
            raise ValueError("replay trace has an unknown record kind")
        offset = end
    return rows


@functools.lru_cache(maxsize=None)
def replay_trace_cost(fixture, selected=(0,)):
    """Keys, operations and bytes of one repetition of a replay trace.

    `ReplayConfig::validate` (benchmarks/kv-research/src/mainnet_replay.rs)
    counts one key per preload row and batch member, one operation per store
    read on top of those keys, and the key plus value bytes of every preload
    row and batch member, all after the node-database selection.
    """
    fixture = Path(fixture)
    manifest = json.loads(fixture.read_text())
    tables = {table["id"]: table["db_id"] for table in manifest["tables"]}
    chosen = frozenset(table for table, db in tables.items() if db in selected)
    preload = [row for row in replay_trace_rows(fixture.parent / "preload.bin", True)
               if row[0] == 3 and row[1] in chosen]
    trace = [row for row in replay_trace_rows(fixture.parent / "trace.bin", False)
             if row[1] in chosen]
    puts = [row for row in trace if row[0] == 3]
    store_reads = sum(1 for row in trace if row[0] == 4 and row[4] == 0)
    keys = len(preload) + len(puts)
    return {"keys": keys, "operations": store_reads + keys,
            "bytes": sum(row[2] + row[3] for row in preload + puts)}


def replay_limits(repetitions, fixture, selected=(0,)):
    """Limits that cover one replay cell's repetitions with a tenth of headroom."""
    cost = replay_trace_cost(str(fixture), tuple(selected))
    return {f"max_{name}": (cost[name] * repetitions * REPLAY_LIMIT_TENTHS + 9) // 10
            for name in ("keys", "operations", "bytes")}
CASE_LIMIT_KEYS = frozenset({"max_keys", "max_bytes", "max_operations",
                            "deadline_seconds", "shutdown_grace_seconds"})


def apply_case_limits(limits, job):
    """Apply a cell's stated engine limits after the shape validation."""
    stated = job.get("case_limits")
    if stated is None:
        return limits
    if (not isinstance(stated, dict) or not stated or set(stated) - CASE_LIMIT_KEYS
            or any(type(value) is not int or value <= 0 for value in stated.values())):
        raise ValueError("case_limits must state positive integer limits")
    limits.update(stated)
    return limits


def make_run_config(job, case_root, options, source_revision, deadline_seconds=180):
    active_owner_count(job)
    if "case_kind" in job:
        validate_case_job(job)
    case_root = Path(case_root)
    if not case_root.is_absolute():
        raise ValueError("absolute case root required")
    if job.get("case_kind") == "mainnet_replay":
        fixture = Path(__file__).resolve().parents[1] / REPLAY_FIXTURE
        # The population and the minimum window are the cell's, so a profile
        # can state them (the fair profile does). A cell that states neither
        # keeps the reviewed campaign-B values.
        repetitions = job.get("repetitions", 4096)
        minimum_seconds = job.get("minimum_measurement_seconds", 15)
        if (type(repetitions) is not int or repetitions <= 0
                or type(minimum_seconds) is not int or minimum_seconds <= 0):
            raise ValueError("replay repetitions and minimum window must be positive integers")
        node_options = copy.deepcopy(options)
        if job["backend"] == "native":
            # A native replay opens the in-process backend, so its typed options
            # are the native adapter's own: the controller supplies path, key
            # count and measured durability, and the cell supplies the WAL
            # geometry and value cache the desktop twin also states. It never
            # carries a leased node-database document (`databases`,
            # `durability_tier`, `transport`), whose typed admission rejects the
            # native adapter's `durability` key.
            if job.get("durability_tier") is not None:
                raise ValueError("a native replay has no durability_tier")
            for option, value in (
                    ("durability", job["native_durability"]),
                    ("native_wal_geometry", job.get("native_wal_geometry", "native_default")),
                    ("value_cache_size", job.get("value_cache_size", 0))):
                if node_options.get(option, value) != value:
                    raise ValueError(f"native replay {option} differs from the planned case")
                node_options[option] = value
            backend = {"kind": "native", "options": node_options}
        else:
            tier = durability_tier(job)
            if node_options.get("durability_tier", tier) != tier:
                raise ValueError("replay durability_tier differs from the planned case")
            node_options["durability_tier"] = tier
            # Only an opt-in arm writes the keys: a native document must stay
            # parseable by an archive binary that predates them.
            visibility = visibility_mode(job) or DEFAULT_VISIBILITY
            if visibility != DEFAULT_VISIBILITY:
                node_options["visibility"] = visibility
            recovery = recovery_contract(job) or DEFAULT_RECOVERY
            if recovery != DEFAULT_RECOVERY:
                node_options["recovery"] = recovery
            node_options["transport"] = CONTROL_TRANSPORTS[owner_control_backend(job)]
            backend = {"kind": "tidehunter_tcp", "options": {
                "databases": [{"db_id": 0, "options": node_options}]}}
        return {
            "schema_version": 1, "case_id": job["case_id"], "source_revision": source_revision,
            "backend": backend,
            "workload": {"kind": "sui_mainnet_replay", "manifest_path": str(fixture),
                         "manifest_sha256": hashlib.sha256(fixture.read_bytes()).hexdigest(),
                         "node_databases": [0], "repetitions": repetitions,
                         "minimum_measurement_seconds": minimum_seconds,
                         **({"checkpoint_pipeline_depth": job["checkpoint_pipeline_depth"]}
                            if "checkpoint_pipeline_depth" in job else {})},
            "execution": {"mode": "closed_loop", "concurrency": job["concurrency"], "client_shards": 1,
                          "queue_capacity": 128, "request_timeout_ms": 10000,
                          "offered_ops_per_second": None},
            "measurement_gate": {"ready_file": str(case_root / "measurement.ready"),
                                 "release_file": str(case_root / "measurement.release"), "timeout_seconds": 240},
            "measurement_completion_gate": {"ready_file": str(case_root / "measurement.complete"),
                                            "release_file": str(case_root / "measurement.observed"), "timeout_seconds": 240},
            "limits": {**replay_limits(repetitions, fixture),
                       "deadline_seconds": max(600, deadline_seconds),
                       "shutdown_grace_seconds": 20},
        }
    if job.get("measurement_seconds") is not None and (
            type(job["measurement_seconds"]) is not int or job["measurement_seconds"] <= 0
            or job["measurement_operations"] <= 0):
        # A duration-bound cell stops at its wall-clock bound, and the planned
        # operation count stays the hard ceiling above that bound.
        raise ValueError("measurement_seconds requires a positive bound and operation ceiling")
    maximum = job["keys"] + job["warmup_operations"] + job["measurement_operations"] + 4096
    options = dict(options)
    contract = ack_contract.selected(job["backend"], job.get("ack_contract", "synced"))
    if "ack_contract" in options and ack_contract.selected(job["backend"], options["ack_contract"]) != contract:
        raise ValueError("backend options ack_contract differs from the planned case")
    if contract != "synced":
        options["ack_contract"] = contract
    if job.get("diagnostics", {}).get("valkey_profile_limit"):
        if job["backend"] not in ("valkey_tcp", "valkey_rdma"):
            raise ValueError("Valkey client diagnostics require a Valkey backend")
        if job["backend"] == "valkey_tcp":
            if options.get("client", "libvalkey") != "libvalkey":
                raise ValueError("Valkey client diagnostics require libvalkey")
            options["client"] = "libvalkey"
    if job["backend"] == "native":
        for option, value in (("durability", job["native_durability"]),
                              ("native_wal_geometry", job.get("native_wal_geometry", "native_default"))):
            if option in options and options[option] != value:
                raise ValueError(f"native {option} differs from the planned case")
            options[option] = value
        if "native_shards" in job:
            shards = job["native_shards"]
            if "native_shards" in options and (type(options["native_shards"]) is not int
                                                or options["native_shards"] != shards):
                raise ValueError("native_shards differs from the planned case")
            options["native_shards"] = shards
    if job["backend"] in TRANSPORTS:
        tier = durability_tier(job)
        if options.get("durability_tier", tier) != tier:
            raise ValueError("durability_tier differs from the planned case")
        options["durability_tier"] = tier
        # Only an opt-in arm writes the keys. A native case keeps the config
        # that an archive binary (`deny_unknown_fields`) already parses, and its
        # modes still reach manifest.json through the run receipts.
        visibility = visibility_mode(job)
        stated = options.get("visibility")
        if stated is not None and stated != visibility:
            raise ValueError("visibility differs from the planned case")
        if visibility != DEFAULT_VISIBILITY:
            options["visibility"] = visibility
        recovery = recovery_contract(job)
        stated = options.get("recovery")
        if stated is not None and stated != recovery:
            raise ValueError("recovery differs from the planned case")
        if recovery != DEFAULT_RECOVERY:
            options["recovery"] = recovery
        expected = CONTROL_TRANSPORTS[owner_control_backend(job)]
        selected = validate_transport(options.get("transport", expected))
        if protocol_key(selected) != protocol_key(expected):
            raise ValueError("runtime transport differs from research case provider/security")
        options["transport"] = selected
    fair_selection = (isinstance(job.get("selection"), str)
                      and job["selection"].startswith("fair_"))
    if (fair_selection
            or job.get("selection") in (REDRAIN_AB_SELECTION, *CAMPAIGN_B_SELECTIONS)) \
            and "remote_config_overrides" in job:
        # The exact reviewed job binds the override. The prepared document
        # carries the prepare-process defaults (the single-writer publication),
        # so an engine arm states its switches here and the engine opens them.
        remote = dict(options["external_remote_config"])
        for key, value in job["remote_config_overrides"].items():
            remote[key] = {**remote.get(key, {}), **value} if isinstance(value, dict) else value
        options["external_remote_config"] = remote
    if job.get("value_cache_size"):
        if options.get("value_cache_size", job["value_cache_size"]) != job["value_cache_size"]:
            raise ValueError("value_cache_size differs from the planned case")
        options["value_cache_size"] = job["value_cache_size"]
    if job.get("cache") == "on":
        if (job.get("coordinator_cache_bytes") != COORDINATOR_READ_CACHE_BYTES
                or options.get("coordinator_read_cache_bytes") != job["coordinator_cache_bytes"]):
            raise ValueError("coordinator read cache differs from the planned cache-on case")
    if job.get("perf_family"):
        # One authoritative write of every per-cell knob. The prepared document
        # is rebuilt here so a drift between the plan and the prepare input can
        # not reach the engine as a silent second value.
        if job.get("selection") is not None or job.get("cache") == "on":
            raise ValueError("perf cells carry their own selectors")
        remote = options.get("external_remote_config")
        if not isinstance(remote, dict) or not isinstance(remote.get("live_nvme"), dict):
            raise ValueError("perf cells require a prepared external remote configuration")
        planned = perf_planned_knobs(job)
        options = copy.deepcopy(options)
        remote = options["external_remote_config"]
        options["coordinator_read_cache_bytes"] = planned["read_cache_bytes"]
        options["value_cache_size"] = planned["value_cache_size"]
        remote["read_cache_bytes"] = planned["read_cache_bytes"]
        remote["read_memory_allowance_bytes"] = planned["read_memory_allowance_bytes"]
        remote["read_lanes"] = planned["read_lanes"]
        remote["pin_read_lanes"] = planned["pin_read_lanes"]
        remote["live_nvme"]["queue_geometry"] = dict(planned["queue_geometry"])
        if job.get("batch_limits") is not None:
            limits = remote.get("storage", {}).get("batch_limits")
            planned_limits = job["batch_limits"]
            if (not isinstance(limits, dict)
                    or limits.get("max_operations") != planned_limits["max_operations"]
                    or limits.get("max_encoded_bytes", 0) < planned_limits["max_encoded_bytes"]):
                raise ValueError("prepared owner batch limits differ from the planned case")
    config = {"schema_version": 1, "backend": {"kind": "tidehunter" if job["backend"] in NVME_BACKENDS else runtime_backend(job["backend"]), "options": options},
        "seed": job.get("sealed_dataset", {}).get("seed", 1775 + job["repeat"]),
        "namespace": "cloud-" + hashlib.blake2b(job.get("sealed_dataset", job.get("read_tier", {})).get("data_id", job["case_id"]).encode(), digest_size=12).hexdigest(),
        "dataset": {"keys": job["keys"], "value_size": job["value_size"], "entropy": 1.0},
        "workload": {"kind": "synthetic", "distribution": job["distribution"], "mix": job["mix"], "batch_size": job.get("batch_size", 32)},
        "execution": {"mode": "open_loop" if job["offered_ops_per_second"] else "closed_loop",
            "concurrency": job["concurrency"], "queue_capacity": job.get("execution", {}).get("queue_capacity", 128),
            "request_timeout_ms": 10000, "offered_ops_per_second": job["offered_ops_per_second"]},
        "phases": {"preload": True, "warmup_operations": job["warmup_operations"],
            "aging_operations": 0, "measurement_operations": job["measurement_operations"]},
        "qualification_only": False, "source_revision": source_revision,
        "measurement_gate": {"ready_file": str(case_root / "measurement.ready"),
            "release_file": str(case_root / "measurement.release"), "timeout_seconds": 240},
        "measurement_completion_gate": {"ready_file": str(case_root / "measurement.complete"),
            "release_file": str(case_root / "measurement.observed"), "timeout_seconds": 240},
        "limits": {"max_keys": max(job["keys"], 1000000), "max_bytes": 16 * 1024**3,
            "max_operations": maximum, "deadline_seconds": max(deadline_seconds, 600 if job["keys"] > 65536 else deadline_seconds),
            "shutdown_grace_seconds": 20}}
    # A cell may state the engine limits its own dataset needs: the
    # larger-than-memory cells exceed the default 16 GiB byte bound, and a
    # rehearsed failure cell shortens the deadline below the built value.
    apply_case_limits(config["limits"], job)
    if job.get("client_shards"):
        config["execution"]["client_shards"] = job["client_shards"]
    if job.get("caller_dispatch"):
        # Absent means false: every old cell keeps the worker hop.
        config["execution"]["caller_dispatch"] = True
    if job.get("oracle_presence"):
        config["workload"]["oracle_presence"] = job["oracle_presence"]
    if "put_key_policy" in job:
        config["workload"]["put_key_policy"] = job["put_key_policy"]
    if "case_kind" in job:
        config["case_id"] = job["case_id"]
    if job.get("case_kind") == "interference":
        config["execution"]["mode"] = "interference"
        config["interference"] = dict(job["interference"])
    if "sealed_dataset" in job:
        config["phases"]["preload"] = False
        config["phases"]["verify_existing_dataset"] = True
        config["phases"]["evict_mapped_wal_before_measurement"] = job.get("evict_mapped_wal_before_measurement", False)
    elif job.get("evict_mapped_wal_before_measurement"):
        config["phases"]["evict_mapped_wal_before_measurement"] = True
    if job.get("case_kind") == "hybrid_put":
        config["phases"]["preload"] = True
        config["phases"]["verify_existing_dataset"] = False
    if job.get("capacity_step"):
        config["workload"]["capacity_step"] = dict(job["capacity_step"])
    if job.get("measurement_seconds"):
        config["phases"]["measurement_seconds"] = job["measurement_seconds"]
    if "diagnostics" in job:
        config["diagnostics"] = job["diagnostics"]
    elif job.get("write_profile_limit") is not None:
        config["diagnostics"] = {**config.get("diagnostics", {}),
                                 "write_profile_limit": job["write_profile_limit"]}
    if job.get("read_profile") is not None or job.get("diagnostics", {}).get("read_profile_limit"):
        config["diagnostics"] = {**config.get("diagnostics", {}),
                                 "read_profile_limit": requested_read_profile_limit(job)}
    if job.get("warmup_key_sweep"):
        config["phases"]["warmup_key_sweep"] = True
    if job.get("measurement_key_sweep"):
        config["phases"]["measurement_key_sweep"] = True
    return config


def write_space_evidence(job, evidence, directory):
    """Write amplification, frame shape and on-disk space of one cell.

    The live counters come from the end-gate `measurement-read-evidence.json`
    (`live_nvmeof.counters` is the measurement-window delta). The native side
    reports its registered Value-WAL file bytes in `end.file_bytes`, and its
    logical WAL bytes in `native-wal-evidence.json` when the cell sampled them.
    The owner on-disk bytes have no probe in the end-gate snapshot yet; that
    absence is stated, never filled with the logical leased bytes.
    """
    mix = job.get("mix") or {}
    share = ((mix.get("put", 0) or 0) + (mix.get("put_batch", 0) or 0)) / 100
    members = job.get("batch_size", 32) if mix.get("put_batch") else 1
    # Only the write share of the calls writes a value: a 50/50 cell writes
    # half of its measured calls, and a put_batch call writes its members.
    payload = (job.get("measurement_operations", 0) * share * members
               * job.get("value_size", 0))
    result = {"payload_bytes": payload, "payload_source": "planned"}
    if share <= 0 or payload <= 0:
        return result
    if job["backend"] == "native":
        end = evidence.get("end") if isinstance(evidence, dict) else None
        file_bytes = end.get("file_bytes") if isinstance(end, dict) else None
        if type(file_bytes) is not int and isinstance(end, dict):
            shards = end.get("shards")
            if isinstance(shards, list) and all(
                    isinstance(shard, dict) and type(shard.get("file_bytes")) is int
                    for shard in shards):
                file_bytes = sum(shard["file_bytes"] for shard in shards)
        if type(file_bytes) is int and file_bytes >= 0:
            result["value_wal_file_bytes"] = file_bytes
            result["space_amplification"] = file_bytes / payload
        else:
            result["space_amplification_gap"] = "native end-gate Value-WAL file bytes unavailable"
        native_wal = Path(directory) / "native-wal-evidence.json"
        if native_wal.is_file():
            logical = json.loads(native_wal.read_text()).get("logical_wal_bytes")
            if type(logical) is int and logical >= 0:
                result["logical_wal_bytes"] = logical
                result["write_amplification"] = logical / payload
        return result
    live = (evidence.get("live_nvmeof") or {}).get("counters") or {}
    leased = live.get("leased_bytes")
    encoded = live.get("leased_frame_encoded_bytes")
    members_bytes = live.get("leased_payload_bytes")
    frames = live.get("leased_frames")
    batches = live.get("leased_frame_batches")
    if type(leased) is int and leased >= 0:
        result["leased_bytes"] = leased
        result["leased_amplification"] = leased / payload
        if type(encoded) is int and 0 <= encoded <= leased:
            # Written bytes are the frame-encoded bytes; the leased footprint
            # is the reservation and carries block padding when packing is off.
            result["frame_encoded_bytes"] = encoded
            result["block_padding_share"] = (leased - encoded) / leased
            result["write_amplification"] = encoded / payload
        else:
            result["write_amplification"] = leased / payload
        if type(members_bytes) is int and members_bytes > 0:
            result["leased_payload_bytes"] = members_bytes
            result["total_amplification"] = leased / members_bytes
    if type(frames) is int and frames > 0:
        result["leased_frames"] = frames
        if type(batches) is int and batches >= 0:
            result["frame_batches_per_frame"] = batches / frames
        overlapped = live.get("leased_packed_overlapped_writes")
        if type(overlapped) is int and overlapped >= 0:
            result["leased_packed_overlapped_writes"] = overlapped
            result["packed_overlap_share"] = overlapped / frames
        members_total = live.get("leased_seal_members")
        member_samples = live.get("leased_seal_samples")
        if type(members_total) is int and type(member_samples) is int and member_samples > 0:
            result["frame_members_mean"] = members_total / member_samples
        slots = live.get("leased_slots_in_flight")
        slot_samples = live.get("leased_slots_in_flight_samples")
        if type(slots) is int and type(slot_samples) is int and slot_samples > 0:
            result["frame_inflight_mean"] = slots / slot_samples
    # Frame-shape histograms travel in the boundary key, not in `counters`.
    histograms = (evidence.get("live_nvmeof_histograms") or {}).get("buckets") or {}
    for name in ("leased_frame_member_buckets", "leased_frame_batch_buckets",
                 "leased_frame_last_block_buckets"):
        values = histograms.get(name)
        if (not isinstance(values, list)
                and isinstance(evidence.get("start"), dict)
                and isinstance(evidence.get("end"), dict)):
            before = (evidence["start"].get("live_nvmeof") or {}).get(name)
            after = (evidence["end"].get("live_nvmeof") or {}).get(name)
            if (isinstance(before, list) and isinstance(after, list)
                    and len(before) == len(after)
                    and all(type(value) is int and value >= 0 for value in before + after)
                    and all(new >= old for old, new in zip(before, after))):
                values = [new - old for old, new in zip(before, after)]
        if isinstance(values, list) and all(type(value) is int and value >= 0
                                            for value in values):
            result[name] = values
    result["space_amplification_gap"] = (
        "owner Value-WAL on-disk bytes are not in the end-gate snapshot")
    return result


def admit_wal_eviction_evidence(directory, job, *, completed):
    if not job.get("evict_mapped_wal_before_measurement"):
        return None
    path = Path(directory) / "result/pre-measurement-wal-eviction.json"
    if not path.is_file():
        if completed:
            raise ValueError("requested mapped WAL eviction evidence missing")
        return None
    if path.stat().st_size > 1024 * 1024:
        raise ValueError("mapped WAL eviction evidence exceeds bound")
    data = json.loads(path.read_text())
    if not isinstance(data, dict) or data.get("requested") is not True or type(data.get("available")) is not bool:
        raise ValueError("invalid mapped WAL eviction evidence")
    if completed and (data["available"] is not True or not isinstance(data.get("evidence"), dict)):
        raise ValueError("requested mapped WAL eviction did not succeed")
    return {"path": "result/pre-measurement-wal-eviction.json",
            "sha256": hashlib.sha256(path.read_bytes()).hexdigest(), "observed": data}


def admit_measurement_read_evidence(directory):
    result = Path(directory) / "result"
    path = result / "measurement-read-evidence.json"
    manifest_path = result / "manifest.json"
    marker = None
    if manifest_path.is_file():
        marker = json.loads(manifest_path.read_text()).get("run", {}).get("measurement_read_evidence_schema_version")
    if marker is not None and (type(marker) is not int or marker != 1):
        raise ValueError("unsupported measurement read evidence capability")
    if not path.is_file():
        if marker == 1:
            raise ValueError("advertised measurement read evidence artifact is missing")
        return None  # Older source revisions did not advertise this artifact.
    if path.stat().st_size > MEASUREMENT_READ_EVIDENCE_LIMIT_BYTES:
        raise ValueError("measurement read evidence exceeds bounded artifact size")
    data = json.loads(path.read_text())
    if (not isinstance(data, dict) or type(data.get("schema_version")) is not int
            or data["schema_version"] != 1 or data.get("scope") != "measurement_boundary"
            or type(data.get("measurement_attempted")) is not bool
            or type(data.get("measurement_drained")) is not bool
            or not isinstance(data.get("deltas"), dict)
            or not all(isinstance(data.get(k), (dict, type(None))) for k in ("start", "end"))):
        raise ValueError("invalid measurement read evidence schema")
    observer_path = str(Path(__file__).resolve().parent / "observability")
    if observer_path not in sys.path:
        sys.path.insert(0, observer_path)
    import campaign_exporter
    campaign_exporter.measurement_read_metrics(data, {})
    return {"path": "result/measurement-read-evidence.json",
            "sha256": hashlib.sha256(path.read_bytes()).hexdigest(), "observed": data}


LIVE_NVME_COUNTERS = ("completed_read_ops", "completed_read_bytes", "completed_write_ops",
                      "completed_write_bytes", "recovery_read_ops", "recovery_read_bytes",
                      "metadata_requests", "namespace_connects",
                      "unknown_writes", "errors", "queue_ns", "queue_samples",
                      "submit_ns", "submit_samples", "cq_ns", "cq_samples",
                      "control_ns", "control_samples", "validation_ns", "validation_samples",
                      "publication_ns", "publication_samples",
                      "namespace_setup_ns", "namespace_setup_samples", "read_io_ns", "read_io_samples",
                      "route_evidence_dropped", "fence_evidence_dropped")

def requested_leased_sync(job):
    return job.get("live_leased_sync", "group_flush")


def requested_leased_flush_min_frame_bytes(job):
    return job.get("live_leased_flush_min_frame_bytes", 65536)


def executed_leased_settings(backend_info):
    """Resolve execution from the binary export, not from requested job keys."""
    if backend_info is not None and not isinstance(backend_info, dict):
        raise ValueError("invalid executed backend information")
    configuration = (backend_info or {}).get("configuration", {})
    if not isinstance(configuration, dict):
        raise ValueError("invalid executed leased sync configuration")
    if "live_leased_sync" not in configuration:
        return "per_frame_fua", 0
    mode = configuration["live_leased_sync"]
    minimum = configuration.get("live_leased_flush_min_frame_bytes", 0)
    if mode not in ("per_frame_fua", "group_flush") or type(minimum) is not int or minimum < 0:
        raise ValueError("invalid executed leased sync configuration")
    return mode, minimum


# Each exchange increments metadata_requests at the same submission site.
WRITE_METADATA_EXCHANGES = ("adoption_async_exchanges", "adoption_sync_exchanges",
                            "lease_exchanges")


def qualify_live_nvme_measurement(evidence, job, backend_info=None):
    """Validate deltas against raw boundaries; a requested route alone is not proof."""
    reasons = []
    data = evidence if isinstance(evidence, dict) else {}
    f8_default = (job.get("selection") == "nvmeof_f8" and job.get("backend") in NVME_BACKENDS
                  and "live_leased_sync" not in job and "live_leased_flush_min_frame_bytes" not in job)
    try:
        executed_sync, executed_minimum = executed_leased_settings(backend_info)
        executed_configuration = (backend_info or {}).get("configuration", {})
        executed_polled = executed_configuration.get("live_polled_writes", False)
        if type(executed_polled) is not bool:
            raise ValueError("invalid executed leased polled configuration")
    except ValueError as exc:
        return {"qualified": False, "reasons": [str(exc)] + (
            ["F8 default arm did not run the engine default"] if f8_default else [])}
    start = data.get("start") or {}
    end = data.get("end") or {}
    start = start.get("live_nvmeof") if isinstance(start, dict) else None
    end = end.get("live_nvmeof") if isinstance(end, dict) else None
    delta = data.get("live_nvmeof")
    counters = delta.get("counters") if isinstance(delta, dict) else None
    if (data.get("measurement_attempted") is not True or data.get("measurement_drained") is not True
            or not isinstance(delta, dict) or delta.get("available") is not True
            or not isinstance(start, dict) or not isinstance(end, dict) or not isinstance(counters, dict)):
        return {"qualified": False, "reasons": ["live NVMe boundary counters unavailable"]}
    archive = job.get("selection") == Q0_SELECTION
    names = LIVE_NVME_COUNTERS + (("payload_rpc_requests",) if archive else ())
    for name in names:
        a, b, value = start.get(name), end.get(name), counters.get(name)
        if (type(a) is not int or type(b) is not int or type(value) is not int
                or a < 0 or b < a or b >= 2**64 - 1 or value != b - a):
            reasons.append(f"invalid live NVMe counter {name}")
    if archive and counters.get("payload_rpc_requests"):
        reasons.append("payload RPC observed on archived live NVMe route")
    if reasons:
        return {"qualified": False, "reasons": reasons}
    if job.get("selection") in ("valkey_rdma_reads", *NVMEOF_PATH_SELECTIONS):
        profile_names = ("lease_reserve_ns", "lease_namespace_sync_ns", "lease_publish_ns",
                         "lease_profile_samples", "adopt_owner_ns", "adopt_close_scan_ns",
                         "adopt_close_scan_bytes", "adopt_profile_samples",
                         "extent_preleases", "extent_switch_waits")
        names = ("grant_misses", "controller_connect_ns", "controller_connect_samples")
        for name in names + tuple(name for name in profile_names
                                  if any(name in record for record in (start, end, counters))):
            a, b, value = start.get(name), end.get(name), counters.get(name)
            if (type(a) is not int or type(b) is not int or type(value) is not int
                    or a < 0 or b < a or b >= 2**64 - 1 or value != b - a):
                reasons.append(f"invalid live NVMe counter {name}")
    if job.get("selection") in ("valkey_rdma_reads", *NVMEOF_PATH_SELECTIONS):
        names = ("leased_frames", "leased_skip_markers", "fua_writes")
        if (executed_sync == "group_flush"
                and job.get("durability_tier") == "synchronous"
                and any(job["mix"].get(name, 0) for name in ("put", "put_batch"))):
            names += ("leased_flushes", "leased_flush_covered_frames")
        if job.get("group") == "G29R" and job.get("live_pin_read_lanes"):
            names += ("read_lane_pin_failures",)
        for name in names:
            a, b, value = start.get(name), end.get(name), counters.get(name)
            if (type(a) is not int or type(b) is not int or type(value) is not int
                    or a < 0 or b < a or b >= 2**64 - 1 or value != b - a):
                reasons.append(f"invalid live NVMe counter {name}")
        if not reasons and job["group"] in ("G17W", "G18W", "G18B", "G19W", "G20W", "G21W", "G22W", "G23W", "G23X", "G28W", "G28C", "G29W", "G29X", "G31W", "G31H", "G31S", "G31X", "G32W", "G32H", "G32S", "G30W", "G24W", "G24M") and any(
                job["mix"].get(name, 0) for name in ("put", "put_batch")):
            if counters["leased_frames"] <= 0:
                reasons.append("no completed leased frames")
            if executed_polled and any(
                    counters.get(name, 0) != 0 for name in ("leased_flushes", "leased_flush_covered_frames")):
                reasons.append("polled leased writes observed shared flushes")
            if (executed_sync == "group_flush" and not executed_polled
                    and job["durability_tier"] == "synchronous"):
                if counters["fua_writes"] > counters["leased_frames"] + counters["leased_skip_markers"]:
                    reasons.append("group flush FUA count exceeds frames and skip markers")
                if (job["value_size"] == 65536 and job["concurrency"] in (16, 64)
                        and executed_minimum <= job["value_size"] * job["concurrency"]
                        and job.get("live_leased_write_window") != 1) and (
                        counters["leased_flushes"] <= 0
                        or counters["leased_flush_covered_frames"] <= counters["leased_flushes"]):
                    reasons.append("group flush did not cover shared frames")
            else:
                expected_fua = (counters["leased_frames"] + counters["leased_skip_markers"]
                                if job["durability_tier"] == "synchronous" else 0)
                if counters["fua_writes"] != expected_fua:
                    reasons.append("leased FUA count differs from frames and skip markers")
        if (job.get("group") == "G29R" and job.get("live_pin_read_lanes")
                and counters.get("read_lane_pin_failures") != 0):
            reasons.append("read lane pin failures observed")
        if (job["group"] in ("G17R", "G18R", "G18M", "G18X", "G19R", "G19X", "G20R", "G21R", "G24R", "G24Q", "G24L", "G24P", "G24S", "G24C", "G24M", "G25A", "G29R", "G29G", "G31G", "G30R", "G30S")
                and job["backend"] == "tidehunter_nvme_rdma" and job["mix"]["read"] > 0):
            coordinator = (data.get("deltas") or {}).get("coordinator") or {}
            value = (coordinator.get("counters") or {}).get("read_profile_live_inline")
            first = (data.get("start") or {}).get("coordinator") or {}
            last = (data.get("end") or {}).get("coordinator") or {}
            a, b = first.get("read_profile_live_inline"), last.get("read_profile_live_inline")
            if (coordinator.get("available") is not True or type(a) is not int or type(b) is not int
                    or type(value) is not int or a < 0 or b < a or value != b - a
                    or (not job["live_inline_reads"] and value != 0)
                    or (job["live_inline_reads"] and job["concurrency"] == 1 and value <= 0)):
                reasons.append("live inline admission evidence differs")
    if counters["errors"] or counters["unknown_writes"]:
        reasons.append("live NVMe errors or unknown writes observed")
    if counters["route_evidence_dropped"] or counters["fence_evidence_dropped"]:
        reasons.append("live NVMe route or fence evidence was dropped")
    if job.get("live_export_mode") in ("per_owner", "per_file"):
        if counters["namespace_connects"] > job.get("owner_count", 1):
            reasons.append("permanent export made more than one controller connect")
        if any(job.get("mix", {}).get(name, 0) for name in ("read", "get_many")):
            mixed_puts = any(job.get("mix", {}).get(name, 0) for name in ("put", "put_batch"))
            # Each read lane opens one grant per owner. A cell without warmup
            # (a cold-cache row) opens them inside the measurement: 4 lanes x 5
            # owners = 20 exchanges in the W4-K cold cell. A payload read over
            # owner RPC would add one request per read, far above this bound.
            metadata_bound = job["read_lanes"] * job.get("owner_count", 5) + 1
            read_metadata = counters["metadata_requests"]
            if mixed_puts:
                valid = True
                for name in ("extents_leased", *WRITE_METADATA_EXCHANGES):
                    a, b, value = start.get(name), end.get(name), counters.get(name)
                    if (type(a) is not int or type(b) is not int or type(value) is not int
                            or a < 0 or b < a or b >= 2**64 - 1 or value != b - a):
                        reasons.append("invalid live NVMe counter " + name)
                        valid = False
                if valid:
                    metadata_bound += job["read_lanes"] * counters["extents_leased"]
                    read_metadata -= sum(counters[name] for name in WRITE_METADATA_EXCHANGES)
                # `read_rpc_count` keeps its schema name but, since owner-RPC
                # payload reads were removed (2d49a9cc, 7955e78d), it counts live
                # NVMe-oF read submissions, inline and lane alike. Owner requests
                # for reads are bounded by `metadata_requests` below; this check
                # only requires a consistent, monotonic boundary delta.
                coordinator = (data.get("deltas") or {}).get("coordinator") or {}
                a = ((data.get("start") or {}).get("coordinator") or {}).get("read_rpc_count")
                b = ((data.get("end") or {}).get("coordinator") or {}).get("read_rpc_count")
                value = (coordinator.get("counters") or {}).get("read_rpc_count")
                if (coordinator.get("available") is not True or type(a) is not int
                        or type(b) is not int or type(value) is not int
                        or a < 0 or b < a or value != b - a):
                    reasons.append("mixed workload coordinator read RPC evidence differs")
            if read_metadata < 0 or read_metadata > metadata_bound:
                reasons.append("permanent export sent owner requests for reads")
    mix = job.get("mix", {})
    # A cell that declares either cache may serve every measured read from the
    # coordinator. The live route is still proven by the write, owner and route
    # checks; zero measured live reads are recorded, not rejected. Cache-off
    # cells keep the strict rule.
    cache_declared = (int(job.get("value_cache_size") or 0) > 0
                      or int(job.get("coordinator_cache_bytes") or 0) > 0)
    cache_served_all_reads = False
    if any(mix.get(name, 0) for name in ("put", "put_batch", "delete")):
        if counters["completed_write_ops"] <= 0 or counters["completed_write_bytes"] <= 0:
            reasons.append("no completed live NVMe writes observed")
    if any(mix.get(name, 0) for name in ("read", "get_many")):
        read_ops = counters["completed_read_ops"]
        read_bytes = counters["completed_read_bytes"]
        if (read_ops <= 0) != (read_bytes <= 0):
            reasons.append("incomplete completed live NVMe read counters")
        elif read_ops <= 0:
            if not cache_declared:
                reasons.append("no completed live NVMe reads observed")
            else:
                cache_served_all_reads = True
                # The runner takes its start boundary after preload, so a
                # positive cumulative total proves the live write route carried
                # the dataset even when no measurement read reached an owner.
                if (start.get("completed_write_ops", 0) <= 0
                        or start.get("completed_write_bytes", 0) <= 0):
                    reasons.append("no completed live NVMe writes during preload")
                if job.get("coordinator_cache_bytes"):
                    first = (data.get("start") or {}).get("coordinator") or {}
                    last = (data.get("end") or {}).get("coordinator") or {}
                    hits = (data.get("deltas") or {}).get("coordinator") or {}
                    values = hits.get("counters") if isinstance(hits, dict) else None
                    values = values if isinstance(values, dict) else {}
                    a = first.get("hits") if isinstance(first, dict) else None
                    b = last.get("hits") if isinstance(last, dict) else None
                    count = values.get("hits")
                    ceiling = int(job.get("measurement_operations") or 0)
                    # A duration-bound cell's measurement_operations is only its
                    # safety ceiling, so its hits must cover a measured read and
                    # cannot exceed the ceiling; a count-bound cell must cover
                    # every planned call.
                    hits_cover_reads = (0 < count <= ceiling if job.get("measurement_seconds")
                                        else count >= ceiling)
                    if (not isinstance(hits, dict) or hits.get("available") is not True
                            or type(a) is not int or type(b) is not int or type(count) is not int
                            or a < 0 or b < a or count != b - a
                            or not hits_cover_reads):
                        reasons.append("cache hits do not account for the measured read calls")
    read_sources = {
        "completed_read_ops": counters["completed_read_ops"],
        "completed_read_bytes": counters["completed_read_bytes"],
        "value_cache_size": job.get("value_cache_size", 0),
        "coordinator_cache_bytes": job.get("coordinator_cache_bytes", 0),
    }
    if f8_default and (executed_sync != "group_flush" or executed_minimum != 65536
                       or executed_configuration.get("live_polled_writes") is not False):
        reasons.append("F8 default arm did not run the engine default")
    if (job.get("selection") == "nvmeof_f8" and job.get("backend") in NVME_BACKENDS
            and job.get("live_leased_sync") == "per_frame_fua"
            and executed_configuration.get("live_leased_sync") != "per_frame_fua"):
        reasons.append("F8 explicit FUA arm did not export per_frame_fua")
    return {"qualified": not reasons, "reasons": reasons,
            "cache_served_all_reads": cache_served_all_reads, "read_sources": read_sources}


def admit_live_write_contract(job, backend_info):
    if "live_leased_sync" in job and job["live_leased_sync"] not in ("per_frame_fua", "group_flush"):
        raise ValueError("invalid live_leased_sync")
    if "live_leased_flush_min_frame_bytes" in job and (
            type(job["live_leased_flush_min_frame_bytes"]) is not int
            or job["live_leased_flush_min_frame_bytes"] < 0
            or requested_leased_sync(job) != "group_flush"):
        raise ValueError("invalid live_leased_flush_min_frame_bytes")
    if "live_pin_read_lanes" in job and type(job["live_pin_read_lanes"]) is not bool:
        raise ValueError("invalid live_pin_read_lanes")
    configuration = backend_info.get("configuration", {})
    for key in ("live_leased_sync", "live_leased_flush_min_frame_bytes"):
        if key in job and configuration.get(key) != job[key]:
            raise ValueError(key + " differs")
    if ("live_pin_read_lanes" in job
            and configuration.get("client", {}).get("pin_read_lanes") != job["live_pin_read_lanes"]):
        raise ValueError("live_pin_read_lanes differs")
    if job.get("selection") not in ("valkey_rdma_reads", *NVMEOF_PATH_SELECTIONS) or job.get("nvmeof_route") != "live":
        return
    if job.get("selection") in ("valkey_rdma_reads", *NVMEOF_PATH_SELECTIONS):
        configuration = backend_info.get("configuration", {})
        geometry = {"io_queues": job["live_io_queues"], "queue_size": job["live_io_queue_size"],
                    "poll_queues": job["live_poll_queues"]}
        if (configuration.get("live_export_mode", "per_owner") != "per_owner"
                or configuration.get("live_queue_geometry") != geometry
                or any(configuration.get(key, None if key in job else default) != job.get(key, default)
                       for key, default in (("live_lease_ahead", True), ("live_polled_writes", False)))):
            raise ValueError("live export mode or queue geometry differs")
    if job.get("selection") in ("nvmeof_parallel_writes", "nvmeof_single_caller", "nvmeof_f6", "nvmeof_f6b", "nvmeof_f8", "nvmeof_f7_highmem32", "nvmeof_reads_geometry", "nvmeof_reads_geometry_rest", "nvmeof_reads_geometry_rest2", "valkey_rdma_reads") and job["live_write_mode"] == "leased":
        configuration = backend_info.get("configuration", {})
        window = configuration.get("live_leased_write_window")
        expected_window = job.get("live_leased_write_window")
        bound = configuration.get("live_leased_write_window_bound")
        if ("live_leased_write_window" not in configuration
                or (window is not None and type(window) is not int)
                or window != expected_window
                or type(bound) is not int or bound <= 0
                or bound > job.get("live_max_inflight_requests", 32)):
            raise ValueError("leased write window or resource bound differs")
    elif "live_leased_write_window" in job:
        configuration = backend_info.get("configuration", {})
        if (type(configuration.get("live_leased_write_window")) is not int
                or configuration["live_leased_write_window"] != job["live_leased_write_window"]):
            raise ValueError("leased write window differs")
    evidence = backend_info.get("configuration", {}).get("live_write", {})
    expected = {
        "native": "leased extent: page-cache write",
        "synchronous": "synchronous leased: written and covered by a FUA write or a later namespace flush before acknowledgement; owner frontier root asynchronous",
    }[job["durability_tier"]]
    if evidence.get("acknowledgement_contract") != expected:
        raise ValueError("leased write acknowledgement contract differs")


LIVE_HOST_SCOPE = re.compile(r"(nqn\.2026-01\.local\.tidehunter:db-([0-9a-f]{32})-p([0-9a-f]{8})-)host")
UUID_TEXT = r"[0-9a-f]{8}-(?:[0-9a-f]{4}-){3}[0-9a-f]{12}"
# Archive shard subsystems are per-epoch and read-only: sub-arch-<epoch:016x>-s<shard:04x>.
ARCHIVE_SUBSYSTEM_TEXT = r"sub-arch-[0-9a-f]{16}-s[0-9a-f]{4}"


def live_identity_bytes(value):
    return (isinstance(value, list) and len(value) == 16
            and all(type(byte) is int and 0 <= byte <= 255 for byte in value) and any(value))


def live_database_id(value):
    return isinstance(value, str) and bool(re.fullmatch(r"[0-9a-f]{32}", value)) and value != "0" * 32


def scoped_live_subsystem(nqn, scope):
    """Current-generation (``sub-<uuid>``) or archive-shard subsystem of ``scope``."""
    return isinstance(nqn, str) and bool(re.fullmatch(
        re.escape(scope) + r"(?:sub-" + UUID_TEXT + r"|" + ARCHIVE_SUBSYSTEM_TEXT + r")", nqn))


def scoped_live_subsystem_current(nqn, scope):
    """Only the writer's current-generation subsystem of ``scope``."""
    return isinstance(nqn, str) and bool(re.fullmatch(re.escape(scope) + r"sub-" + UUID_TEXT, nqn))


def effective_live_owner(configured, database, partition):
    """Mirror distributed::tcp::host::identity for one admitted owner seed."""
    if (not live_database_id(database) or type(partition) is not int or not 0 <= partition <= 0xffffffff
            or not isinstance(configured, dict) or not live_identity_bytes(configured.get("host_id"))):
        raise ValueError("invalid database-scoped live owner identity")
    scope = f"nqn.2026-01.local.tidehunter:db-{database}-p{partition:08x}-"
    identity = hashlib.blake2b(
        b"tidehunter-db-initiator-v1\0" + bytes(configured["host_id"])
        + bytes.fromhex(database) + partition.to_bytes(4, "big"), digest_size=32).digest()
    return {**configured, "host_nqn": scope + "host", "host_id": list(identity[:16]), "subsystem_scope": scope}


def live_route_matches_owner(route, owner):
    ns = route.get("namespace_identity") if isinstance(route, dict) else None
    scope = owner.get("subsystem_scope")
    nqn = ns.get("nqn") if isinstance(ns, dict) else None
    return (isinstance(scope, str) and isinstance(ns, dict) and live_identity_bytes(route.get("host_id"))
            and all(route.get(key) == owner.get(key) for key in ("host_nqn", "host_id", "address", "service"))
            and scoped_live_subsystem(nqn, scope)
            and (route.get("writer") is None
                 or scoped_live_subsystem_current(nqn, scope)))


def backend_live_database(backend_info):
    config = backend_info.get("configuration") if isinstance(backend_info, dict) else None
    return config.get("database") if isinstance(config, dict) else None


def poll_unsupported_grants(evidence):
    """The lane grants that could not use IOPOLL, from the live evidence.

    KernelPath's #319 emits `lane_poll_unsupported_grants` in the live
    receipts and the qualification `live_nvmeof` samples. The value is
    searched in the end evidence and the qualification block; a missing value
    is distinct from zero, because poll qualification must never be inferred
    from the queue count alone.
    """
    name = "lane_poll_unsupported_grants"
    found = []

    def visit(node, depth=0):
        if depth > 5:
            return
        if isinstance(node, dict):
            for key in (name, name + "_total"):
                value = node.get(key)
                if type(value) is int:
                    found.append(value)
            for value in node.values():
                visit(value, depth + 1)
        elif isinstance(node, list):
            for item in node:
                visit(item, depth + 1)
        elif isinstance(node, str):
            for match in re.finditer(re.escape(name) + r"(?:_total)?\s+(\d+)", node):
                found.append(int(match.group(1)))

    visit(evidence)
    # Deterministic and conservative: if any copy of the counter reports an
    # unsupported grant, the cell is not poll-qualified.
    return max(found) if found else None


def qualify_live_nvme_route(evidence, job, expected, backend_info=None):
    """Bind verified initiator namespaces and target implementations to the fleet."""
    result = qualify_live_nvme_measurement(evidence, job, backend_info)
    reasons = result["reasons"]
    if int(job.get("live_poll_queues") or 0) > 0:
        grants = poll_unsupported_grants(evidence)
        if grants is None:
            reasons.append("poll qualification counter lane_poll_unsupported_grants is missing")
        elif grants != 0:
            reasons.append(f"lane grants could not use IOPOLL: {grants}")
    transport = "rdma" if job["backend"] == "tidehunter_nvme_rdma" else "tcp"
    if not isinstance(expected, dict) or expected.get("transport") != transport:
        reasons.append("live NVMe expected transport unavailable or mismatched")
        return {"qualified": False, "reasons": reasons}
    addresses = expected.get("addresses")
    host_id = expected.get("host_id")
    host_nqn = expected.get("host_nqn")
    service = expected.get("service")
    owners = expected.get("owners")
    scoped = expected.get("identity_scope") == "database"
    database = backend_live_database(backend_info)
    if ((scoped and (owners is None or not live_database_id(database)))
            or (database is not None and not scoped)):
        return {"qualified": False, "reasons": reasons + ["missing or mismatched live database identity"]}
    if owners is not None:
        if (not isinstance(owners, dict)
                or set(owners) != {str(i) for i in range(active_owner_count(job))}):
            return {"qualified": False, "reasons": reasons + ["incomplete live owner identities"]}
        for index, owner in owners.items():
            try:
                owner_uuid = uuid.UUID(bytes=bytes(owner["host_id"]))
                if (owner["host_nqn"] != "nqn.2014-08.org.nvmexpress:uuid:" + str(owner_uuid)
                        or owner["address"] != addresses[int(index)]
                        or owner["service"] != service + 2 * int(index)):
                    raise ValueError("owner identity mismatch")
            except (ValueError, KeyError, TypeError, IndexError):
                return {"qualified": False, "reasons": reasons + ["invalid live owner identity"]}
        if len({owner["host_nqn"] for owner in owners.values()}) != len(owners):
            return {"qualified": False, "reasons": reasons + ["duplicate live owner identity"]}
    if scoped:
        try:
            owners = {index: effective_live_owner(owner, database, int(index)) for index, owner in owners.items()}
        except ValueError:
            return {"qualified": False, "reasons": reasons + ["invalid database-scoped live owner identity"]}
    try:
        if (not isinstance(addresses, list) or not addresses
                or (owners is None and len(set(addresses)) != len(addresses))
                or any(ipaddress.ip_address(address).is_loopback for address in addresses)
                or type(service) is not int or not 1 <= service <= 65535
                or not isinstance(host_id, list) or len(host_id) != 16
                or any(type(value) is not int or not 0 <= value <= 255 for value in host_id)
                or not any(host_id)):
            raise ValueError("invalid fleet identity")
        identity = uuid.UUID(bytes=bytes(host_id))
        if host_nqn != "nqn.2014-08.org.nvmexpress:uuid:" + str(identity):
            raise ValueError("host identity mismatch")
    except (ValueError, TypeError):
        reasons.append("invalid admitted live NVMe fleet identity")
        return {"qualified": False, "reasons": reasons}
    end = evidence.get("end") if isinstance(evidence, dict) else None
    stats = end.get("live_nvmeof") if isinstance(end, dict) else None
    routes = stats.get("routes") if isinstance(stats, dict) else None
    if not isinstance(routes, list) or not routes:
        reasons.append("no verified kernel live NVMe namespace route")
    else:
        for route in routes:
            if owners is not None and isinstance(route, dict):
                admitted = next((owner for owner in owners.values()
                                 if owner["host_nqn"] == route.get("host_nqn")), {})
                addresses = [admitted.get("address")]
                service, host_nqn, host_id = (admitted.get(key) for key in ("service", "host_nqn", "host_id"))
            ns = route.get("namespace_identity") if isinstance(route, dict) else None
            if (not isinstance(route, dict) or route.get("transport") != transport
                    or route.get("address") not in addresses or route.get("service") != service
                    or route.get("host_nqn") != host_nqn or route.get("host_id") != host_id
                    or scoped and not live_route_matches_owner(route, admitted)
                    or not isinstance(ns, dict)
                    or not isinstance(ns.get("namespace_path"), str)
                    or not re.fullmatch(r"/dev/nvme[0-9]+n[0-9]+", ns["namespace_path"])
                    or type(ns.get("controller_instance")) is not int or ns["controller_instance"] < 0
                    or not isinstance(ns.get("nqn"), str) or not ns["nqn"].startswith("nqn.")
                    or not isinstance(ns.get("uuid"), list) or len(ns["uuid"]) != 16
                    or any(type(value) is not int or not 0 <= value <= 255 for value in ns["uuid"])
                    or not any(ns["uuid"])
                    or type(ns.get("nsid")) is not int or ns["nsid"] <= 0
                    or type(ns.get("bytes")) is not int or ns["bytes"] <= 0
                    or type(ns.get("block_size")) is not int or ns["block_size"] <= 0
                    or ns["bytes"] % ns["block_size"]):
                reasons.append("observed live NVMe route differs from admitted kernel namespace")
                break
            target = job.get("nvmeof_target", "kernel")
            if (target not in ("kernel", "spdk")
                    or route.get("target_implementation", "kernel") != target
                    or ns.get("target_implementation", "kernel") != target):
                reasons.append("live NVMe target implementation differs from the selected target")
                break
            if target == "spdk":
                binding = route.get("spdk")
                writer = route.get("writer")
                file = writer.get("file_identity") if isinstance(writer, dict) else None
                if (not isinstance(binding, dict)
                        or not all(isinstance(binding.get(key), str) and Path(binding[key]).is_absolute()
                                   for key in ("rpc_socket", "image_path"))
                        or not isinstance(binding.get("bdev_name"), str) or not binding["bdev_name"]
                        or any(type(binding.get(key)) is not int or binding[key] <= 0
                               for key in ("pid", "process_start_ticks"))
                        or writer is not None and (not isinstance(file, dict)
                            or file.get("path") != binding["image_path"]
                            or type(file.get("device")) is not int or file["device"] < 0
                            or type(file.get("inode")) is not int or file["inode"] <= 0
                            or file.get("bytes") != ns["bytes"]
                            or file.get("block_size") != ns["block_size"])):
                    reasons.append("live SPDK route lacks a valid authenticated owner binding")
                    break
        if owners is not None:
            observed = {route.get("host_nqn") for route in routes if isinstance(route, dict)}
            if observed != {owner["host_nqn"] for owner in owners.values()}:
                reasons.append("verified namespace route missing for an owner")
    return {"qualified": not reasons, "reasons": reasons,
            "cache_served_all_reads": result.get("cache_served_all_reads", False),
            "read_sources": result.get("read_sources")}


def comparison_backend(job):
    """Keep target implementations distinct without inventing an engine backend."""
    target = job.get("nvmeof_target", "kernel")
    if target not in ("kernel", "spdk") or ("nvmeof_target" in job and job["backend"] not in NVME_BACKENDS):
        raise ValueError("invalid NVMe target implementation")
    if target == "spdk":
        if job["backend"] != "tidehunter_nvme_rdma" or job.get("nvmeof_route") not in ("sealed_read", "live"):
            raise ValueError("SPDK requires a sealed or live RDMA route")
        return "tidehunter_spdk_live_rdma" if job["nvmeof_route"] == "live" else "tidehunter_spdk_rdma"
    return job["backend"]


def diagnostic_backend(job):
    """Runtime evidence uses a distinct identity for the immutable reader."""
    backend = job["backend"]
    if backend in NVME_BACKENDS and job.get("nvmeof_route") == "live":
        return "tidehunter_live_nvmeof"
    if backend in NVME_BACKENDS and job.get("nvmeof_route") == "sealed_read":
        return backend + "_sealed_read"
    return backend


def admit_write_timeline(directory, job, config, *, completed):
    requested = job.get("diagnostics", {}).get("write_timeline_limit", 0)
    configured = config.get("diagnostics", {}).get("write_timeline_limit", 0)
    if type(requested) is not int or requested != configured:
        raise ValueError("write timeline job and executed configuration limits differ")
    return analyze.admit_write_timeline(directory, config, completed=completed,
                                        expected_backend=diagnostic_backend(job))


def _write_diagnostic_exporter():
    observer_path = str(Path(__file__).resolve().parent / "observability")
    if observer_path not in sys.path:
        sys.path.insert(0, observer_path)
    import campaign_exporter
    return campaign_exporter


def admit_write_diagnostics(directory, job, *, completed):
    path = Path(directory) / "result/write-diagnostics.json"
    requested = job.get("diagnostics", {}).get("write_profile_limit",
                                               job.get("write_profile_limit", 0))
    if not path.is_file():
        if completed and requested:
            raise ValueError("requested write-stage diagnostics artifact is missing")
        return None
    if path.stat().st_size > 64 * 1024:
        raise ValueError("write-stage diagnostics exceed the bounded artifact size")
    data = json.loads(path.read_text())
    if not isinstance(data, dict) or not isinstance(data.get("selection"), dict):
        raise ValueError("write-stage diagnostics require object and selection evidence")
    selection = data.get("selection", {})
    if (type(data.get("schema_version")) is not int or data["schema_version"] != 1
            or data.get("backend") != diagnostic_backend(job) or data.get("phase") != "measurement"
            or type(requested) is not int or type(selection.get("requested_limit")) is not int
            or selection["requested_limit"] != requested
            or type(data.get("phase_attempted")) is not bool or type(data.get("runtime_enabled")) is not bool
            or type(selection.get("observed_samples")) is not int or selection["observed_samples"] < 0):
        raise ValueError("write-stage diagnostics schema, backend, phase or requested limit differs")
    if completed and requested and (not data["phase_attempted"] or not data["runtime_enabled"]
            or data.get("measurement_drained") is False or selection["observed_samples"] == 0
            or not isinstance(data.get("profile"), dict) or data.get("error")):
        raise ValueError("requested write-stage diagnostics did not observe real measurement samples")
    if completed and requested and data["backend"] == "tidehunter_live_nvmeof":
        if data.get("runtime_observation_mode") != "live_nvmeof_phase_counters":
            raise ValueError("requested live NVMe write diagnostics have an unrecognized observation mode")
        if data.get("measurement_drained") is not True:
            raise ValueError("live NVMe write diagnostics require a drained measurement")
    _write_diagnostic_exporter().write_diagnostic_metrics(data, {})
    return {"path": "result/write-diagnostics.json", "sha256": hashlib.sha256(path.read_bytes()).hexdigest(),
            "observed": data}

def _diagnostic_raw_rows(directory):
    path = Path(directory) / "result/samples.csv"
    if not path.is_file():
        return None
    rows = {}
    for row in analyze.read_samples(path):
        sample_id = row["caller_sample_id"]
        if sample_id is not None:
            if sample_id in rows:
                raise ValueError("duplicate diagnostic caller identity")
            rows[sample_id] = row
    return rows


def _uint(value):
    return type(value) is int and 0 <= value <= 2**64 - 1


def admit_valkey_diagnostics(directory, job, config=None, *, completed):
    """Bind client pipeline records to measurement API calls, not to API success."""
    requested = job.get("diagnostics", {}).get("valkey_profile_limit", 0)
    if type(requested) is not int or not 0 <= requested <= 65536:
        raise ValueError("invalid Valkey profile limit")
    if config is not None and config.get("diagnostics", {}).get("valkey_profile_limit", 0) != requested:
        raise ValueError("Valkey job and executed configuration limits differ")
    path = Path(directory) / "result/valkey-timings.json"
    if not path.is_file():
        if completed and requested:
            raise ValueError("requested Valkey diagnostics artifact is missing")
        return None
    if not requested or job.get("backend") not in ("valkey_tcp", "valkey_rdma"):
        raise ValueError("unexpected Valkey diagnostics")
    if config is not None:
        backend = config.get("backend", {})
        if backend.get("kind") != job["backend"] or (job["backend"] == "valkey_tcp"
                and backend.get("options", {}).get("client") != "libvalkey"):
            raise ValueError("Valkey diagnostics require the configured libvalkey backend")
    if path.stat().st_size > 64 * 1024 * 1024:
        raise ValueError("Valkey diagnostics exceed bounded artifact size")
    raw = path.read_bytes()
    data = json.loads(raw)
    if (not isinstance(data, dict) or type(data.get("schema_version")) is not int
            or data["schema_version"] != 1 or data.get("requested_limit") != requested
            or type(data.get("requested_limit")) is not int
            or any(type(data.get(name)) is not bool for name in
                   ("measurement_attempted", "measurement_drained", "available"))
            or not isinstance(data.get("error"), (str, type(None)))):
        raise ValueError("invalid Valkey diagnostics wrapper")
    profile = data.get("profile")
    if data["available"]:
        if not isinstance(profile, dict) or profile.get("available") is not True:
            raise ValueError("available Valkey diagnostics lack a profile")
        if profile.get("source_commit") != "fe8d406c0b5a64ec897f6455e4de684629883764":
            raise ValueError("Valkey profile source commit differs")
        for name in ("rdma_source_sha256", "rdma_archive_sha256", "client_archive_sha256"):
            if not isinstance(profile.get(name), str) or not re.fullmatch(r"[0-9a-f]{64}", profile[name]):
                raise ValueError("invalid Valkey artifact provenance digest")
        for name in ("snapshot", "clock", "poll_wait_scope", "wake_to_cq_scope", "transport_scope"):
            if not isinstance(profile.get(name), str) or not profile[name]:
                raise ValueError("Valkey profile lacks clock or population scope")
        cq_available = profile.get("cq_available")
        reason = profile.get("cq_unavailable_reason")
        if (type(cq_available) is not bool or (cq_available and reason is not None)
                or (not cq_available and (not isinstance(reason, str) or not reason))
                or (job["backend"] == "valkey_tcp" and cq_available)):
            raise ValueError("invalid Valkey CQ availability")
        records = profile.get("records")
        if not isinstance(records, list) or len(records) > requested:
            raise ValueError("invalid bounded Valkey pipeline population")
        rows = _diagnostic_raw_rows(directory)
        seen = set()
        for record in records:
            if not isinstance(record, dict):
                raise ValueError("invalid Valkey pipeline record")
            ident, operation = record.get("caller_sample_id"), record.get("operation")
            owner, connection = record.get("owner"), record.get("connection")
            if (not all(_uint(value) for value in (ident, owner, connection))
                    or operation not in ("get", "get_many", "put", "delete")
                    or type(record.get("worker_finished")) is not bool
                    or "pipeline_outcome" not in record or "cq" not in record
                    or record.get("pipeline_outcome") not in (None, "ok", "error", "cancelled")):
                raise ValueError("invalid Valkey pipeline identity or outcome")
            key = (ident, owner, connection)
            if key in seen:
                raise ValueError("duplicate Valkey caller/owner/connection pipeline")
            seen.add(key)
            for name in ("mutex_wait_ns", "blocking_enqueue_to_start_ns", "blocking_return_to_wake_ns",
                         "command_encode_ns", "transport_and_parser_ns", "reply_decode_ns"):
                if name not in record or (record[name] is not None and not _uint(record[name])):
                    raise ValueError("invalid nullable Valkey duration")
            cq = record.get("cq")
            if cq is not None:
                if not cq_available or not isinstance(cq, dict) or any(not _uint(cq.get(name)) for name in
                        ("poll_wait_ns", "poll_calls", "cq_poll_ns", "cq_poll_calls", "wake_to_cq_ns",
                         "wake_to_cq_samples", "completions", "clock_failures")):
                    raise ValueError("invalid Valkey CQ observations")
            if rows is None:
                if completed:
                    raise ValueError("Valkey diagnostics lack raw measurement samples")
            elif ident not in rows:
                raise ValueError("Valkey pipeline references a foreign caller")
            else:
                row = rows[ident]
                expected = {"get": ("read", "missing_read"), "get_many": ("get_many",),
                            "put": ("put",), "delete": ("delete",)}[operation]
                if row["operation"] not in expected or row["dispatch_observed"] != "true":
                    raise ValueError("Valkey pipeline does not match raw API operation")
        # Multiple owner pipelines can represent one MGET; their outcomes do not
        # prove that the enclosing API succeeded or that every owner was sampled.
    elif profile is not None and (not isinstance(profile, dict) or profile.get("available") is not False):
        raise ValueError("unavailable Valkey profile has inconsistent availability")
    if completed and (not data["measurement_attempted"] or not data["measurement_drained"]
                      or not data["available"] or data["error"]):
        raise ValueError("requested Valkey diagnostics did not complete")
    coverage = None
    if data["available"]:
        unfinished = sum(not record["worker_finished"] for record in records)
        missing_cq = sum(record["cq"] is None for record in records) if cq_available else 0
        clock_failures = sum(record["cq"]["clock_failures"] for record in records if record["cq"] is not None)
        failed_clocks = sum(record["cq"] is not None and record["cq"]["clock_failures"] > 0 for record in records)
        coverage = {"pipeline_records": len(records), "unfinished_workers": unfinished,
                    "cq_available": cq_available, "cq_unavailable_reason": reason,
                    "cq_missing_records": missing_cq, "cq_clock_failure_records": failed_clocks,
                    "cq_clock_failures": clock_failures,
                    "partial": bool(unfinished or missing_cq or clock_failures)}
    return {"path": "result/valkey-timings.json", "sha256": hashlib.sha256(raw).hexdigest(),
            "coverage": coverage, "observed": data}


def _validate_read_correlation(directory, correlation, requested, completed):
    if not isinstance(correlation, dict) or type(correlation.get("available")) is not bool:
        raise ValueError("invalid read correlation availability")
    for name in ("clock_scope", "granularity", "limitations"):
        if not isinstance(correlation.get(name), str) or not correlation[name]:
            raise ValueError("read correlation requires clock and granularity scopes")
    trace = correlation.get("trace")
    if not correlation["available"]:
        if trace is not None:
            raise ValueError("unavailable read correlation contains a trace")
        return
    if not isinstance(trace, dict) or trace.get("limit") != requested or type(trace.get("limit")) is not int:
        raise ValueError("invalid read trace limit")
    calls = trace.get("calls")
    if not isinstance(calls, list) or len(calls) > requested:
        raise ValueError("invalid read trace population")
    if any(not _uint(trace.get(name)) for name in ("dropped_calls", "contention_drops", "budget_drops")):
        raise ValueError("invalid read trace drop counts")
    rows = _diagnostic_raw_rows(directory)
    ids = set()
    budget = 512 * len(calls)
    for call in calls:
        if not isinstance(call, dict):
            raise ValueError("invalid read trace call")
        ident, members = call.get("caller_id"), call.get("members")
        if (not _uint(ident) or ident in ids or not _uint(members) or not members
                or call.get("status") not in ("complete", "error", "cancelled_or_incomplete", "incomplete")
                or any(not _uint(call.get(name)) for name in ("dropped_children", "dropped_events"))):
            raise ValueError("invalid read trace identity or status")
        ids.add(ident)
        if rows is None:
            if completed:
                raise ValueError("read trace lacks raw measurement samples")
        elif ident not in rows:
            raise ValueError("read trace references foreign caller")
        else:
            row = rows[ident]
            if (row["operation"] not in ("read", "missing_read", "get_many")
                    or row["dispatch_observed"] != "true" or row["logical_keys"] != members):
                raise ValueError("read trace does not match raw API identity")
        groups = call.get("groups")
        if not isinstance(groups, list) or len(groups) > 256:
            raise ValueError("invalid read trace group population")
        def events(items):
            if not isinstance(items, list) or len(items) > 512:
                raise ValueError("invalid read trace event population")
            for event in items:
                if (not isinstance(event, dict) or not isinstance(event.get("name"), str)
                        or not event["name"] or not _uint(event.get("elapsed_ns"))):
                    raise ValueError("invalid read trace event")
                queue, token = event.get("io_queue_id"), event.get("io_token")
                if (queue is None) != (token is None) or (queue is not None and
                        (not _uint(queue) or not _uint(token))):
                    raise ValueError("invalid read IO identity")
        events(call.get("events"))
        budget += 256 * len(call["events"])
        for group in groups:
            if (not isinstance(group, dict) or not _uint(group.get("owner"))
                    or type(group.get("membership_classified")) is not bool
                    or not _uint(group.get("dropped_events"))):
                raise ValueError("invalid read trace group")
            indices = group.get("members")
            coalesced = group.get("coalesced_members")
            if (not isinstance(indices, list) or not indices or len(indices) > members
                    or any(not _uint(index) or index >= members for index in indices)
                    or len(set(indices)) != len(indices)
                    or not isinstance(coalesced, list)
                    or any(not _uint(index) or index not in indices for index in coalesced)
                    or len(set(coalesced)) != len(coalesced)):
                raise ValueError("invalid read trace member identities")
            if any(group.get(name) is not None and not _uint(group[name])
                   for name in ("lane", "flight_slot")):
                raise ValueError("invalid read trace lane or flight")
            events(group.get("events"))
            budget += 512 + 64 * len(indices) + 256 * len(group["events"])
    if budget > 4 * 1024 * 1024:
        raise ValueError("read trace exceeds producer budget")


def admit_read_diagnostics(directory, job, *, completed):
    path = Path(directory) / "result/read-diagnostics.json"
    requested = requested_read_profile_limit(job)
    if not path.is_file():
        if completed and requested:
            raise ValueError("requested read-stage diagnostics artifact is missing")
        return None
    if path.stat().st_size > 32 * 1024 * 1024:
        raise ValueError("read-stage diagnostics exceed the bounded artifact size")
    data = json.loads(path.read_text())
    if not isinstance(data, dict) or not isinstance(data.get("selection"), dict):
        raise ValueError("read-stage diagnostics require object and selection evidence")
    selection = data["selection"]
    if (type(data.get("schema_version")) is not int or data["schema_version"] != 1
            or data.get("backend") != diagnostic_backend(job) or data.get("phase") != "measurement"
            or type(selection.get("requested_limit")) is not int or selection["requested_limit"] != requested
            or type(data.get("phase_attempted")) is not bool or type(data.get("runtime_enabled")) is not bool):
        raise ValueError("read-stage diagnostics schema, backend, phase or requested limit differs")
    if completed and requested and (not data["phase_attempted"] or not data["runtime_enabled"]
                                    or not isinstance(data.get("profile"), dict) or data.get("error")):
        raise ValueError("requested read-stage diagnostics failed to run")
    observer_path = str(Path(__file__).resolve().parent / "observability")
    if observer_path not in sys.path:
        sys.path.insert(0, observer_path)
    import campaign_exporter
    correlation = (data.get("profile") or {}).get("caller_correlation")
    export_data = data
    if correlation is not None:
        _validate_read_correlation(directory, correlation, requested, completed)
        # The independent aggregate validator does not consume the bounded trace.
        export_data = dict(data)
        export_data["profile"] = dict(data["profile"])
        export_data["profile"].pop("caller_correlation")
    campaign_exporter.read_diagnostic_metrics(export_data, {})
    return {"path": "result/read-diagnostics.json", "sha256": hashlib.sha256(path.read_bytes()).hexdigest(),
            "observed": data}


def qualify_nvme_measurement(evidence, expected_readers, expected_transport, targets, expected_target="kernel"):
    """Require actual interval activity, not startup verification or lifetime counters."""
    reasons = []
    if expected_transport not in ("tcp", "rdma"):
        reasons.append("expected NVMe transport is invalid")
    cache_policy = {"kernel": "buffered_file_page_cache", "kernel_direct": "direct_file_no_OS_pagecache",
                    "spdk": "direct_file_bdev_no_OS_pagecache"}.get(expected_target)
    if cache_policy is None or expected_target == "spdk" and expected_transport != "rdma":
        reasons.append("expected NVMe target implementation is invalid")
    exports = []
    if isinstance(targets, list):
        for owner in targets:
            target = owner.get("target") if isinstance(owner, dict) else None
            entries = target.get("exports") if isinstance(target, dict) else None
            if not isinstance(entries, list) or not entries:
                reasons.append("target export receipts unavailable")
                continue
            exports.extend(entries)
    if len(exports) != expected_readers:
        reasons.append("target export receipt count differs from reader count")
    target_policies = []
    for entry in exports:
        policy = entry.get("target_receipt") if isinstance(entry, dict) else None
        target_policies.append({key: policy.get(key) if isinstance(policy, dict) else None
                                for key in ("target_implementation", "target_cache", "target_cache_verified",
                                            "selected_transport", "direct_io_verified", "read_only_verified")})
        if (not isinstance(policy, dict)
                or policy.get("target_cache") != cache_policy
                or policy.get("target_cache_verified") is not True
                or policy.get("selected_transport") != expected_transport):
            reasons.append("target cache/open-mode or selected transport is unverified")
            continue
        if expected_target == "spdk" and (
                policy.get("target_implementation") != "spdk"
                or policy.get("direct_io_verified") is not True
                or policy.get("read_only_verified") is not True):
            reasons.append("SPDK direct-I/O/read-only target identity is unverified")
        if expected_target == "kernel_direct" and policy.get("target_implementation") != "kernel_direct":
            reasons.append("direct kernel target identity is unverified")
    nvme = evidence.get("nvmeof") if isinstance(evidence, dict) else None
    readers = nvme.get("readers") if isinstance(nvme, dict) else None
    if not isinstance(readers, dict) or not readers or len(readers) != expected_readers or nvme.get("available") is not True:
        reasons.append("measurement-boundary NVMe reader evidence unavailable or incomplete")
        readers = {}
    fields = ("eligible_hits", "ineligible_fallbacks", "io_submissions", "io_completions", "io_errors", "io_timeouts")
    totals = dict.fromkeys(fields, 0)
    reader_transports = {}
    for key, reader in readers.items():
        identity = reader.get("identity") if isinstance(reader, dict) else None
        reader_transports[key] = identity.get("transport") if isinstance(identity, dict) else None
        if reader_transports[key] != expected_transport:
            reasons.append("measurement reader transport is unavailable or differs from target")
    for reader in readers.values():
        counter = reader.get("counters") if isinstance(reader, dict) else None
        values = counter.get("counters") if isinstance(counter, dict) else None
        if (not isinstance(values, dict) or counter.get("available") is not True
                or any(type(values.get(field)) is not int or values[field] < 0 for field in fields)):
            reasons.append("measurement reader counters unavailable")
            totals = None
            break
        for field in fields:
            totals[field] += values[field]
    if not readers:
        totals = None
    if totals is not None and (totals["eligible_hits"] <= 0 or totals["io_submissions"] <= 0
            or totals["io_submissions"] != totals["io_completions"]
            or any(totals[name] != 0 for name in ("ineligible_fallbacks", "io_errors", "io_timeouts"))):
        reasons.append("NVMe measurement lacks successful eligible I/O or observed a fallback/error")
    coordinator = (evidence.get("deltas", {}).get("coordinator") if isinstance(evidence, dict) else None)
    values = coordinator.get("counters") if isinstance(coordinator, dict) else None
    if (not isinstance(values, dict) or coordinator.get("available") is not True
            or type(values.get("read_rpc_count")) is not int or type(values.get("hits")) is not int
            or values["read_rpc_count"] < 0 or values["hits"] < 0):
        reasons.append("measurement coordinator RPC/cache counters unavailable")
        values = None
    elif values["read_rpc_count"] != 0 or values["hits"] != 0:
        reasons.append("measurement used owner record RPC or coordinator cache")
    return {"qualified": not reasons, "reasons": reasons, "nvmeof_totals": totals,
            "expected_transport": expected_transport, "reader_transports": reader_transports,
            "expected_target": expected_target,
            "target_policies": target_policies,
            "coordinator_read_rpc_count": values.get("read_rpc_count") if values is not None else None,
            "coordinator_cache_hits": values.get("hits") if values is not None else None,
            "scope": "drained measurement interval; excludes full-key dataset verification; not NAND or wire timing"}


def admit_spdk_target_measurement(directory, job, receipt, *, completed):
    if job.get("nvmeof_target") != "spdk":
        if "spdk_target_measurement" in receipt or "spdk_target_io" in receipt:
            raise ValueError("SPDK evidence is attached to another target")
        return None
    binding = receipt.get("spdk_target_measurement")
    if not completed and (not isinstance(binding, dict) or "end" not in binding):
        return None
    if job.get("nvmeof_route") == "live":
        observed = spdk_measurement.admit_live(directory, binding)
    else:
        observed = spdk_measurement.admit(directory, binding,
            allow_zero_reads=job.get("case_kind") == "hybrid_put",
            owner_count=active_owner_count(job))
    recorded = receipt.get("spdk_target_io")
    if recorded is not None and recorded != observed:
        # Python 3.12 changed float sum to compensated summation. Accept the
        # older left-to-right result only for the two derived live means.
        normalized = dict(recorded) if isinstance(recorded, dict) else {}
        if job.get("nvmeof_route") == "live" and observed.get("available"):
            for direction in ("read", "write"):
                key = "mean_" + direction + "_completion_us"
                ops = observed[direction + "_ops"]
                total = 0.0
                for owner in observed["owners"]:
                    total += (owner[key] or 0) * owner[direction + "_ops"]
                legacy = total / ops if ops else None
                if key in normalized and normalized[key] == legacy:
                    normalized[key] = observed[key]
        if normalized != observed:
            raise ValueError("SPDK interval accounting differs from its bound raw evidence")
    return observed


def qualify_fullset_read_path(job, evidence):
    """Qualify observed paths, not a configured cache or a transport latency floor."""
    if job.get("cohort") != "registered_ram_fullset_control":
        return None
    deltas = evidence.get("deltas", {}) if isinstance(evidence, dict) else {}

    def total(component, field):
        group = deltas.get(component, {})
        rows = group.get("partitions")
        if (group.get("available") is not True or not isinstance(rows, dict)
                or set(rows) != active_partitions(job)):
            return None
        values = []
        for row in rows.values():
            value = row.get("counters", {}).get(field)
            if row.get("available") is not True or type(value) is not int or value < 0:
                return None
            values.append(value)
        return sum(values)

    counters = ("message_read_requests", "grant_acquisitions", "grant_candidates",
                "rma_posts", "rma_completions", "rma_errors", "fallback_missing",
                "fallback_oversize", "fallback_capacity", "fallback_unsupported",
                "fallback_stale")
    observed = {name: total("client_resident", name) for name in counters}
    for name in ("wal_reads", "async_read_submissions", "cache_hits"):
        observed["owner_" + name] = total("owner_executor", name)
    coordinator = deltas.get("coordinator", {})
    hits = coordinator.get("counters", {}).get("hits")
    observed["coordinator_cache_hits"] = (hits if coordinator.get("available") is True
        and type(hits) is int and hits >= 0 else None)
    reasons = []
    if not job.get("warmup_key_sweep"):
        reasons.append("full working-set warm-up was not requested")
    if job.get("resident_reads", {}).get("require_device_read") is not True:
        reasons.append("hardware FI_READ was not required")
    if not isinstance(evidence, dict) or evidence.get("measurement_drained") is not True:
        reasons.append("measurement did not drain")
    for name, value in observed.items():
        if value is None:
            reasons.append(name + " is unavailable")
        elif name not in ("rma_posts", "rma_completions") and value != 0:
            reasons.append(name + " was nonzero")
    if observed["rma_posts"] is not None and observed["rma_posts"] == 0:
        reasons.append("no measured FI_READ was posted")
    if observed["rma_posts"] != observed["rma_completions"]:
        reasons.append("posted and completed FI_READ counts differ")
    return {"qualified": not reasons, "scope": "measurement_boundary",
        "hardware_read_required": job.get("resident_reads", {}).get("require_device_read"),
        "observed": observed, "reasons": reasons,
        "claim_boundary": "No observed message, grant-acquisition, owner-WAL or explicit-cache fallback; "
            "not a hardware-only RTT or physical NVMe measurement"}


def qualify_read_tier(job, evidence, receipt, *, local_mode=False):
    """Use complete boundary counters; unknown never means zero."""
    tier = job.get("read_tier", {}).get("name")
    if tier is None:
        return None
    deltas = evidence.get("deltas", {}) if isinstance(evidence, dict) else {}
    def counter(component, field):
        group = deltas.get(component, {})
        if group.get("available") is not True:
            return None
        if component == "coordinator":
            values = [group.get("counters", {}).get(field)]
        else:
            rows = group.get("partitions")
            if not isinstance(rows, dict) or set(rows) != active_partitions(job):
                return None
            if any(row.get("available") is not True for row in rows.values()):
                return None
            values = [row.get("counters", {}).get(field) for row in rows.values()]
        return sum(values) if all(type(v) is int and v >= 0 for v in values) else None
    fields = {"coord_hits": ("coordinator", "hits"), "coord_misses": ("coordinator", "misses"),
        "rpc": ("coordinator", "read_rpc_count"), "owner_hits": ("owner_executor", "cache_hits"),
        "owner_misses": ("owner_executor", "cache_misses"), "wal_reads": ("owner_executor", "wal_reads"),
        "async": ("owner_executor", "async_read_submissions"), "resident_success": ("owner_executor", "resident_read_successes"),
        "resident_fallback": ("owner_executor", "resident_read_fallbacks"),
        "grants": ("client_resident", "grant_acquisitions"), "posts": ("client_resident", "rma_posts"),
        "completions": ("client_resident", "rma_completions"), "rma_errors": ("client_resident", "rma_errors")}
    observed_owner_grants = {name: counter("owner_grants", name) for name in ("issued", "reused")}
    observed = {name: counter(*field) for name, field in fields.items()}
    for name in ("fallback_missing", "fallback_oversize", "fallback_capacity", "fallback_unsupported", "fallback_stale"):
        observed[name] = counter("client_resident", name)
    observed["message_reads"] = counter("client_resident", "message_read_requests")
    # Authority counters are cumulative in raw boundary snapshots, not in
    # owner_executor deltas. Never interpret a missing/reset counter as zero.
    authority_loads = []
    for partition in sorted(active_partitions(job)):
        try:
            if any(evidence[side]["owner_executor"].get("available") is not True
                   or set(evidence[side]["owner_executor"]["partitions"]) != active_partitions(job)
                   for side in ("start", "end")):
                raise ValueError("authority boundary unavailable")
            start = evidence["start"]["owner_executor"]["partitions"][partition]["authority"]["history_loads"]
            end = evidence["end"]["owner_executor"]["partitions"][partition]["authority"]["history_loads"]
            if type(start) is not int or type(end) is not int or start < 0 or end < start:
                raise ValueError("invalid authority boundary")
            authority_loads.append(end - start)
        except (TypeError, KeyError, ValueError):
            authority_loads = []
            break
    observed["authority_history_loads"] = (sum(authority_loads)
                                             if len(authority_loads) == active_owner_count(job) else None)
    observed["owner_grants"] = observed_owner_grants
    reasons = []
    if receipt.get("status") != "completed" or not isinstance(evidence, dict) or evidence.get("measurement_drained") is not True:
        reasons.append("measurement incomplete or undrained")
    if not isinstance(receipt.get("read_tier_effective"), dict):
        reasons.append("effective cache configuration unavailable")
    else:
        requested = job["read_tier"]["requested"]
        effective = receipt["read_tier_effective"]
        for name in ("coordinator_cache_bytes",
                     "coordinator_read_memory_allowance_bytes", "owner_read_memory_allowance_bytes",
                     "page_cache_policy", "warmup_operations", "warmup_key_sweep",
                     "measurement_key_sweep", "read_lanes", "concurrency"):
            if (local_mode and name == "page_cache_policy"
                    and requested.get(name) == "drop_at_measurement_gate"
                    and effective.get(name) == "scoped_file_eviction"):
                evictions = receipt.get("measurement_evidence", {}).get("scoped_file_eviction")
                if (isinstance(evictions, list) and len(evictions) == 6
                        and all(isinstance(row, dict) and row.get("method") == "scoped_file_eviction"
                                for row in evictions)
                        and any(row.get("files") for row in evictions)):
                    continue
            if effective.get(name) != requested.get(name):
                reasons.append(name + " effective configuration differs or is unavailable")
    def expect(name, predicate, description):
        value = observed[name]
        if value is None or not predicate(value):
            reasons.append(description + (" unavailable" if value is None else f" (observed {value})"))
    zero = lambda value: value == 0
    positive = lambda value: value > 0
    if tier == "coordinator_hit":
        for name in ("coord_misses", "rpc", "wal_reads"):
            expect(name, zero, name + " must be zero")
        expect("coord_hits", positive, "coordinator hits required")
    elif tier == "owner_hit":
        for name in ("coord_hits", "owner_misses", "wal_reads", "posts"):
            expect(name, zero, name + " must be zero")
        for name in ("rpc", "owner_hits"):
            expect(name, positive, name + " required")
    elif tier == "wal_warm":
        expect("coord_hits", zero, "coordinator hits must be zero")
        expect("wal_reads", positive, "owner WAL reads required")
        reasons.append("warm-up does not establish that every WAL read hit the Linux page cache")
    elif tier in ("registered_steady", "registered_reuse", "registered_steady_handle_headroom",
                   "registered_reuse_handle_headroom",
                   "registered_steady_c16_mixed_acquisition_reuse", "registered_reuse_c16_mixed_acquisition_reuse"):
        full = qualify_fullset_read_path(job | {"cohort": "registered_ram_fullset_control"}, evidence)
        reasons.extend(full["reasons"])
    elif tier == "registered_acquire":
        start = (evidence.get("start") or {}).get("client_resident_lanes", {}) if isinstance(evidence, dict) else {}
        partitions = start.get("partitions", {}) if isinstance(start, dict) else {}
        if start.get("available") is not True or set(partitions) != active_partitions(job):
            reasons.append("premeasurement read-lane sessions unavailable")
        else:
            for row in partitions.values():
                lanes = row.get("lanes", {})
                if set(lanes) != {"0"} or lanes["0"].get("session_present") is not True:
                    reasons.append("premeasurement read lane lacks a present session")
                    break
        expect("grants", lambda value: value == job["measurement_operations"], "one fresh grant per measured read required")
        expect("message_reads", lambda value: value == job["measurement_operations"], "one first-touch message per read required")
        if (not job.get("measurement_key_sweep") or job.get("warmup_operations") != 0
                or receipt.get("raw_artifacts_validated") is not True):
            reasons.append("validated first-touch unique-key sweep or zero warmup missing")
        for field, expected in (("issued", job["measurement_operations"]), ("reused", 0)):
            value = observed_owner_grants[field]
            if value != expected:
                reasons.append("owner grant " + field + " unavailable or differs from first-touch population")
        for name in ("coord_hits", "owner_hits", "rma_errors", "posts", "completions",
                     "fallback_oversize", "fallback_capacity", "fallback_unsupported", "fallback_stale"):
            expect(name, zero, name + " must be zero")
    elif tier == "cold_device":
        reasons.append("device events cover a collector window wider than measurement; activity cannot establish measurement-scoped device I/O")
        for name in ("coord_hits",):
            expect(name, zero, name + " must be zero")
        expect("wal_reads", positive, "owner WAL reads required")
        hosts = receipt.get("cold_device_evidence")
        if not isinstance(hosts, list) or len(hosts) != 6:
            reasons.append("owned-device traces unavailable")
        else:
            owners = hosts[1:1 + active_owner_count(job)]
            if not all(isinstance(x, dict) and x.get("available") is True for x in owners):
                reasons.append("one or more owner traces unavailable")
            if not any(isinstance(x, dict) and x.get("available") is True
                       and type(x.get("read_issues")) is int and x["read_issues"] > 0
                       and type(x.get("read_completions")) is int and x["read_completions"] > 0
                       for x in owners):
                reasons.append("no owned device had both read issue and completion events")
            for row in owners:
                if not isinstance(row, dict) or any(row.get(k) not in (0, False) for k in
                    ("malformed_events", "lost", "truncated", "requeues", "completion_errors")):
                    reasons.append("trace loss, malformed events, requeues, errors or truncation")
                    break
    else:
        reasons.append("configured comparison, not a pure-path claim")
    return {"qualified": not reasons,
        "scope": "measurement_counters_and_wider_collector_window" if tier == "cold_device" else "measurement_boundary",
        "observed": observed, "reasons": reasons,
        "claim_boundary": "Device-wide collector-window events include gate overlap, background and metadata I/O; they do not establish measurement-scoped or per-API device time, NAND latency, or pure wire latency."}


def summarize_case(directory, *, local_mode=False):
    directory = Path(directory)
    receipt = json.loads((directory / "receipt.json").read_text())
    job = receipt["job"]
    value = {"case_id": job["case_id"], "job": job, "status": receipt.get("status"),
             "ack_contract": ack_contract.selected(job["backend"], job.get("ack_contract", "synced")),
             "error": receipt.get("error"), "measurement_evidence": receipt.get("measurement_evidence"),
             "counter_evidence": receipt.get("counter_evidence")}
    if job.get("oracle_presence") == "legacy":
        value["presence_rule"] = "legacy_any_absent"
    if job.get("selection") == Q0_SELECTION:
        value["case_binary"] = receipt.get("case_binary")
        if receipt.get("q0_overhead", {}).get("available") is False:
            value["q0_overhead"] = receipt["q0_overhead"]
    if "case_kind" in job:
        validate_case_job(job)
        focused = analyze.admit_focused_artifacts(
            directory, job, receipt, completed=receipt.get("status") == "completed")
        value["focused_evidence"] = focused
    standalone = job.get("case_kind") in ("fio_floor", "block_trace", "net_floor", "ssd_floor", "ssd_write_floor",
                                          "nvmeof_floor", "nvmeof_stage_trace",
                                          "nvmeof_write_ceiling", "admission_options", "sui_restore")
    owner_layout = job["backend"] in TRANSPORTS and "owner_count" in job
    owner_bindings = receipt.get("owner_durability_receipts")
    if (owner_layout and not standalone and receipt.get("status") == "completed"
            and owner_bindings is None):
        raise ValueError("completed case lacks owner durability receipts")
    if owner_bindings is not None:
        if (not isinstance(owner_bindings, list) or len(owner_bindings) > active_owner_count(job)
                or (owner_layout and receipt.get("status") == "completed"
                    and len(owner_bindings) != active_owner_count(job))):
            raise ValueError("invalid owner durability receipt bindings")
        owners = []
        for index, binding in enumerate(owner_bindings):
            expected = f"owner-durability/node-{index}.durability.json"
            if not isinstance(binding, dict) or binding.get("path") != expected:
                raise ValueError("invalid owner durability receipt path")
            path = directory / expected
            data = path.read_bytes()
            if hashlib.sha256(data).hexdigest() != binding.get("sha256"):
                raise ValueError("owner durability receipt differs from its integrity binding")
            owner = json.loads(data)
            if owner_layout and (type(owner.get("partition")) is not int
                                           or owner["partition"] != index):
                raise ValueError("owner durability receipt partition differs from its binding")
            owners.append(owner)
        value["owner_durability_receipts"] = owners
    facts = receipt.get("owner_provider_facts")
    if isinstance(facts, dict) and facts.get("path") == "owner-provider-facts.json":
        data = (directory / facts["path"]).read_bytes()
        if hashlib.sha256(data).hexdigest() != facts.get("sha256"):
            raise ValueError("owner provider facts differ from their integrity binding")
        value["owner_provider_facts"] = json.loads(data)
    elif facts is not None:
        value["owner_provider_facts"] = facts
    if standalone:
        return {**value, "metrics_unavailable": "standalone evidence; no KV samples"}
    if "sealed_dataset" in job:
        value["nvmeof_trace_evidence"] = receipt.get("nvmeof_trace_evidence")
        value["nvmeof_trace_raw_location"] = receipt.get("nvmeof_trace_raw_location")
        value["nvmeof_trace_upload_complete"] = receipt.get("nvmeof_trace_upload_complete")
        value["cold_device_evidence"] = receipt.get("cold_device_evidence")
        value["cold_device_raw_location"] = receipt.get("cold_device_raw_location")
        value["nvmeof_measurement_qualification"] = receipt.get("nvmeof_measurement_qualification")
        value["dataset_source"] = receipt.get("dataset_source")
    binding = receipt.get("measurement_counter_deltas")
    if binding is not None:
        # Device and scheduler deltas over the measured interval; already bounded
        # to admitted fields at capture, so the summary row carries them directly.
        if not isinstance(binding, dict) or not isinstance(binding.get("observed"), dict):
            raise ValueError("invalid measurement counter delta binding")
        path = directory / binding["path"]
        if hashlib.sha256(path.read_bytes()).hexdigest() != binding.get("sha256"):
            raise ValueError("measurement counter deltas differ from their integrity binding")
        value["measurement_counter_deltas"] = binding["observed"]
    if job.get("nvmeof_target") == "spdk":
        value["spdk_target_measurement"] = receipt.get("spdk_target_measurement")
        if receipt.get("status") == "completed" or receipt.get("raw_artifacts_validated"):
            observed_spdk = admit_spdk_target_measurement(
                directory, job, receipt, completed=receipt.get("status") == "completed")
            if observed_spdk is not None:
                value["spdk_target_io"] = observed_spdk
    if receipt.get("status") != "completed" and not receipt.get("raw_artifacts_validated"):
        binding = receipt.get("write_timeline")
        path = directory / "result/write-timeline.json"
        if binding is not None or path.exists():
            normalized = json.loads((directory / "normalized-config.json").read_text())
            timeline = admit_write_timeline(directory, job, normalized, completed=False)
            if timeline != binding:
                raise ValueError("partial write timeline differs from its receipt integrity binding")
            value["write_timeline"] = timeline
        for key, filename, admit in (
                ("read_diagnostics", "read-diagnostics.json", admit_read_diagnostics),
                ("valkey_diagnostics", "valkey-timings.json", admit_valkey_diagnostics)):
            binding = receipt.get(key)
            if binding is not None or (directory / "result" / filename).exists():
                observed = admit(directory, job, completed=False)
                if observed != binding:
                    raise ValueError(f"partial {key} differs from its receipt integrity binding")
                value[key] = observed
        return {**value, "metrics_unavailable": "failed before trustworthy raw artifact admission"}
    read_interval = admit_measurement_read_evidence(directory)
    if read_interval is not None:
        if read_interval != receipt.get("measurement_read_evidence"):
            raise ValueError("measurement read evidence differs from its receipt integrity binding")
        value["measurement_read_evidence"] = read_interval
        qualification = qualify_fullset_read_path(job, read_interval["observed"])
        if qualification is not None:
            value["read_path_qualification"] = qualification
    elif receipt.get("measurement_read_evidence") is not None:
        raise ValueError("measurement read evidence artifact missing")
    if "read_tier" in job:
        value["read_tier_effective"] = receipt.get("read_tier_effective")
        boundaries = (read_interval["observed"] if read_interval else {})
        starts = (boundaries.get("start") or {}).get("client_resident_lanes")
        ends = (boundaries.get("end") or {}).get("client_resident_lanes")
        sessions_available = (isinstance(starts, dict) and starts.get("available") is True
                              and isinstance(ends, dict) and ends.get("available") is True)
        value["read_tier_sessions"] = {
            "available": sessions_available, "start": starts, "end": ends,
            "measurement_deltas": (boundaries.get("deltas") or {}).get("client_resident_lanes"),
            "reason": None if sessions_available else ("not applicable to native" if job["backend"] == "native"
                                                       else "lane/session boundary snapshots unavailable"),
            "scope": "local lane session presence; not peer health or stable session identifier"}
        value["cold_device_start"] = receipt.get("cold_device_start")
        value["cold_device_evidence"] = receipt.get("cold_device_evidence")
        value["cold_device_raw_location"] = receipt.get("cold_device_raw_location")
        value["read_tier_qualification"] = qualify_read_tier(
            job, read_interval["observed"] if read_interval else None, receipt, local_mode=local_mode)
    eviction = admit_wal_eviction_evidence(directory, job, completed=receipt.get("status") == "completed")
    if eviction is not None:
        if eviction != receipt.get("wal_eviction_evidence"):
            raise ValueError("mapped WAL eviction evidence differs from its receipt")
        value["wal_eviction_evidence"] = eviction
    elif receipt.get("wal_eviction_evidence") is not None:
        raise ValueError("mapped WAL eviction artifact missing")
    cpu_binding = receipt.get("host_cpu_evidence")
    if cpu_binding is not None:
        if cpu_binding.get("path") != "host-cpu-interval.json":
            raise ValueError("host CPU evidence path differs from the owned interval artifact")
        path = directory / "host-cpu-interval.json"
        if hashlib.sha256(path.read_bytes()).hexdigest() != cpu_binding.get("sha256") or json.loads(path.read_text()) != cpu_binding.get("observed"):
            raise ValueError("host CPU interval differs from its integrity binding")
        value["host_cpu_evidence"] = cpu_binding
    resource_binding = receipt.get("resource_evidence")
    if resource_binding is not None:
        if resource_binding.get("path") != "resource-interval.json":
            raise ValueError("resource evidence path differs from the owned interval artifact")
        artifact = directory / "resource-interval.json"
        resources = json.loads(artifact.read_text())
        if (hashlib.sha256(artifact.read_bytes()).hexdigest() != resource_binding.get("sha256")
                or resources != resource_binding.get("observed")):
            raise ValueError("resource interval evidence differs from its integrity binding")
        frames = []
        for field, filename in (("before", "measurement-before.json"), ("end", "measurement-end.json")):
            path = directory / filename
            boundary = receipt.get("measurement_evidence", {})
            if (boundary.get(field) != filename
                    or hashlib.sha256(path.read_bytes()).hexdigest() != boundary.get(field + "_sha256")):
                raise ValueError("resource boundary evidence differs from its integrity binding")
            frames.append([host["resource_accounting"] for host in json.loads(path.read_text())["hosts"]])
        if resource_accounting.interval(*frames) != resources:
            raise ValueError("resource interval cannot be reproduced from owned boundary counters")
        if "core_complete" in resource_binding or "io_complete" in resource_binding:
            coverage = resource_accounting.coverage(resources)
            if any(type(resource_binding.get(key)) is not bool or resource_binding[key] != value
                   for key, value in coverage.items()):
                raise ValueError("resource coverage differs from reproduced boundary counters")
        value["resource_evidence"] = resource_binding
    diagnostics = admit_write_diagnostics(directory, job, completed=receipt.get("status") == "completed")
    if diagnostics is not None:
        if diagnostics != receipt.get("write_diagnostics"):
            raise ValueError("write-stage diagnostics differ from their receipt integrity binding")
        value["write_diagnostics"] = diagnostics
    read_diagnostics = admit_read_diagnostics(directory, job, completed=receipt.get("status") == "completed")
    if read_diagnostics is not None:
        if read_diagnostics != receipt.get("read_diagnostics"):
            raise ValueError("read-stage diagnostics differ from their receipt integrity binding")
        value["read_diagnostics"] = read_diagnostics
    elif receipt.get("read_diagnostics") is not None:
        raise ValueError("read-stage diagnostics artifact missing")
    names = ("manifest.json", "summary.json", "samples.csv", "metrics.prom",
             "read-diagnostics.json", "thread-cpu.json", "block-sizes.json")
    required_raw = ("manifest.json", "summary.json", "samples.csv", "metrics.prom")
    if any(name not in receipt.get("artifacts_sha256", {}) for name in required_raw):
        raise ValueError("admitted raw artifacts lack their complete integrity binding")
    for optional in ("read-diagnostics.json", "thread-cpu.json", "block-sizes.json"):
        bound = optional in receipt.get("artifacts_sha256", {})
        if bound != (directory / "result" / optional).is_file():
            raise ValueError(f"{optional} binding differs from the artifact presence")
    result = directory / "result"
    config = json.loads((directory / "config.json").read_text())
    normalized = json.loads((directory / "normalized-config.json").read_text())
    analyze.verify_normalization(config, normalized)
    valkey = admit_valkey_diagnostics(directory, job, normalized, completed=receipt.get("status") == "completed")
    if valkey != receipt.get("valkey_diagnostics"):
        raise ValueError("Valkey diagnostics differ from their receipt integrity binding")
    if valkey is not None:
        value["valkey_diagnostics"] = valkey
    timeline = admit_write_timeline(directory, job, normalized, completed=receipt.get("status") == "completed")
    if timeline != receipt.get("write_timeline"):
        raise ValueError("write timeline differs from its receipt integrity binding")
    if timeline is not None:
        value["write_timeline"] = timeline
    if job["backend"] == "native":
        options = normalized["backend"]["options"]
        for planned, option in (("native_durability", "durability"),
                                ("native_wal_geometry", "native_wal_geometry"),
                                ("native_shards", "native_shards")):
            if planned in job and options.get(option) != job[planned]:
                raise ValueError(f"native {option} differs from the planned case")
    admit_durability_tier(job, runtime_options(normalized), result / "manifest.json")
    if job.get("case_kind") == "mainnet_replay":
        admit_replay_summary(normalized, json.loads((result / "summary.json").read_text()))
        if receipt["status"] == "completed" and not local_mode:
            if receipt.get("replay_memory") is None:
                value["status"] = "memory_unqualified"
                value["classification"] = {"source": "replay_memory",
                                           "status": "memory_unqualified",
                                           "reasons": ["replay memory receipt missing"]}
            else:
                binding = receipt["cgroup_memory_evidence"]
                if binding["path"] != "cgroup-memory.json":
                    raise ValueError("invalid replay cgroup memory artifact path")
                artifact = replay_memory.read_artifact(directory / binding["path"], binding["sha256"])
                admission = artifact["admission"]
                manifest = config["workload"]["manifest_sha256"]
                workload = replay_memory.workload_sha256(job, manifest)
                memory = replay_memory.assess(artifact, admission)
                if memory != receipt["replay_memory"] or admission["workload_sha256"] != workload:
                    raise ValueError("replay memory qualification differs from receipt or workload")
                shape = admission.get("memory_workload_sha256")
                if shape is None:
                    shape = replay_memory.optional_memory_workload_sha256(job, manifest)
                if shape is not None and admission.get("memory_workload_sha256") not in (None, shape):
                    raise ValueError("replay memory shape differs from the planned case")
                value["replay_memory"] = memory
                if memory["status"] != "qualified":
                    value["status"] = memory["status"]
                    value["classification"] = {"source": "replay_memory",
                                               "status": memory["status"],
                                               "reasons": list(memory["reasons"])}
    if job["backend"] in NVME_BACKENDS and job.get("nvmeof_route") == "live":
        manifest_path = result / "manifest.json"
        backend_info = json.loads(manifest_path.read_text()).get("backend_info", {}) if manifest_path.is_file() else {}
        if receipt.get("status") == "completed":
            admit_live_write_contract(job, backend_info)
        binding = receipt.get("live_nvme_expected")
        admitted = receipt.get("live_nvme_measurement_qualification")
        expected = None
        if binding is not None:
            if not isinstance(binding, dict) or binding.get("path") != "live-nvme-expected.json":
                raise ValueError("invalid live NVMe expectation binding")
            artifact = directory / binding["path"]
            if hashlib.sha256(artifact.read_bytes()).hexdigest() != binding.get("sha256"):
                raise ValueError("live NVMe expectation differs from its integrity binding")
            expected = json.loads(artifact.read_text())
            live = runtime_options(config).get("external_remote_config", {}).get("live_nvme")
            if not isinstance(live, dict) or any(expected.get(k) != live.get(k) for k in ("host_id", "host_nqn")):
                raise ValueError("live NVMe identity differs from executed configuration")
            if expected.get("identity_scope") == "database":
                owners, seeds = expected.get("owners"), live.get("owner_identities")
                if (not isinstance(owners, dict) or not isinstance(seeds, dict) or owners.keys() != seeds.keys()
                        or any(not isinstance(owners[index], dict) or not isinstance(seed, dict)
                               or any(owners[index].get(key) != seed.get(key) for key in ("host_id", "host_nqn"))
                               for index, seed in seeds.items())):
                    raise ValueError("live NVMe owner identities differ from executed configuration")
        qualification = qualify_live_nvme_route(read_interval["observed"] if read_interval else None, job, expected, backend_info)
        value["live_nvme_measurement_qualification"] = qualification
        if admitted is not None and qualification != admitted:
            raise ValueError("live NVMe qualification differs from measurement evidence")
        if receipt.get("status") == "completed" and (binding is None or admitted is None or not qualification["qualified"]):
            raise ValueError("completed live NVMe result lacks qualified physical route evidence")
    if (job["backend"] in NVME_BACKENDS and job.get("nvmeof_route") != "live"
            and job.get("case_kind") != "hybrid_put"):
        expected = len(config["backend"]["options"]["nvmeof_readers"])
        transport = "rdma" if job["backend"] == "tidehunter_nvme_rdma" else "tcp"
        binding = receipt.get("nvmeof_target_evidence")
        admitted_qualification = receipt.get("nvmeof_measurement_qualification")
        if receipt.get("status") == "completed" and (binding is None or admitted_qualification is None):
            raise ValueError("completed NVMe result lacks bound target evidence or measurement qualification")
        targets = None
        if binding is not None:
            if not isinstance(binding, dict) or binding.get("path") != "nvme-targets.json":
                raise ValueError("invalid NVMe target evidence binding")
            artifact = directory / binding["path"]
            if hashlib.sha256(artifact.read_bytes()).hexdigest() != binding.get("sha256"):
                raise ValueError("NVMe target evidence differs from its integrity binding")
            targets = json.loads(artifact.read_text())
        qualification = qualify_nvme_measurement(
            read_interval["observed"] if read_interval else None, expected, transport, targets,
            expected_target=("kernel_direct" if job.get("target_io") == "direct"
                             else job.get("nvmeof_target", "kernel")))
        if admitted_qualification is None:
            qualification["qualified"] = False
            qualification["reasons"].append("measurement qualification receipt unavailable")
        value["nvmeof_measurement_qualification"] = qualification
        if binding is not None and admitted_qualification is not None:
            if qualification != admitted_qualification:
                raise ValueError("NVMe path qualification differs from measurement evidence")
        if job.get("case_kind") and job.get("nvmeof_target") == "kernel":
            target_io = analyze.qualify_target_buffered_io(job, targets, expected)
            value["target_io_qualification"] = target_io
        if receipt.get("status") == "completed" and not qualification["qualified"]:
            target_io = value.get("target_io_qualification") or {}
            policies = qualification.get("target_policies") or []
            expected_cache = ("direct_file_no_OS_pagecache" if job.get("target_io") == "direct"
                              else "buffered_file_page_cache")
            only_readback = (target_io.get("qualified") is False and policies
                             and set(qualification["reasons"]) == {"target cache/open-mode or selected transport is unverified"}
                             and all(p.get("target_cache") == expected_cache
                                     and p.get("selected_transport") == transport
                                     and (job.get("target_io") != "direct"
                                          or p.get("target_implementation") == "kernel_direct") for p in policies))
            if not only_readback:
                raise ValueError("completed NVMe result lacks qualified measurement path")
    manifest = json.loads((result / "manifest.json").read_text())
    summary = json.loads((result / "summary.json").read_text())
    if manifest.get("status") not in ("completed", "failed") or summary.get("status") != manifest.get("status"):
        raise ValueError("manifest and summary disagree about the actual core status")
    if receipt.get("status") == "completed" and manifest.get("status") != "completed":
        raise ValueError("completed receipt contradicts failed core result")
    if manifest["run"]["config"] != normalized:
        raise ValueError("executed configuration differs from admission")
    if manifest["run"]["binary"]["blake2b512"] != receipt["binary_blake2b512"]:
        raise ValueError("actual executable differs from admitted release binary")
    if manifest.get("backend_info") != summary.get("backend"):
        raise ValueError("manifest and summary disagree about the executed backend")
    value["capacity_step"] = admit_capacity_step(
        job, manifest, completed=receipt.get("status") == "completed")
    value["ack_contract"] = analyze.admit_ack_contract(
        job["backend"], summary.get("backend", {}), job.get("ack_contract", "synced"))
    if ack_contract.selected(job["backend"], normalized["backend"].get("options", {}).get(
            "ack_contract", "synced")) != value["ack_contract"]:
        raise ValueError("executable ack_contract differs from the reported backend contract")
    if receipt.get("status") == "completed" and job.get("case_kind") in ("interference", "write_wait_diagnostic"):
        marker_name = ("interference" if job["case_kind"] == "interference"
                       else "write_wait_metrics" if job["write_wait_diagnostics"]["enabled"] else None)
        if marker_name is not None:
            marker = manifest["run"].get(marker_name)
            artifact_name = "interference_result.json" if marker_name == "interference" else "write_wait_metrics.json"
            if (not isinstance(marker, dict) or type(marker.get("schema_version")) is not int
                    or marker["schema_version"] != 1 or marker.get("path") != artifact_name):
                raise ValueError("focused benchmark artifact manifest marker unavailable")
    for name in names:
        expected = receipt["artifacts_sha256"].get(name)
        if expected is None:
            # Optional result-internal artifacts are bound iff they exist, and the
            # presence check above already refused a mismatch.
            continue
        with (result / name).open("rb") as artifact:
            # samples.csv reaches several gigabytes in a long cell; hash it in
            # chunks so admission never allocates the whole file.
            if hashlib.file_digest(artifact, "sha256").hexdigest() != expected:
                raise ValueError("raw result checksum differs from its original admission")
    block_sizes = result / "block-sizes.json"
    if block_sizes.is_file():
        value["block_sizes"] = json.loads(block_sizes.read_text())
    read_evidence = result / "measurement-read-evidence.json"
    if read_evidence.is_file():
        if read_evidence.stat().st_size > MEASUREMENT_READ_EVIDENCE_LIMIT_BYTES:
            raise ValueError("measurement read evidence exceeds the bounded artifact size")
        value["write_space_evidence"] = write_space_evidence(
            job, json.loads(read_evidence.read_text()), directory)
    if "durability" in manifest and "durability" in summary and manifest["durability"] != summary["durability"]:
        raise ValueError("manifest and summary disagree about durability")
    value["harness_evidence"] = {
        "manifest": {key: manifest[key] for key in
                     ("durability", "sample_writer_admission", "worker_release") if key in manifest},
        "summary": {key: summary[key] for key in ("durability", "distributions") if key in summary},
    }
    # Focused kinds consume individual rows (media witnesses, interference streams,
    # hybrid targets); every launch cell streams once into an exact accumulator so
    # a 16M-row cell never materialises a list of dicts.
    focused_samples = (job.get("case_kind") in
                       ("hybrid_put", "interference", "media_read", "native_media_read",
                        "sealed_knee")
                       or (job.get("case_kind") == "live_read"
                           and isinstance(job.get("media"), dict)))
    samples = list(analyze.read_samples(result / "samples.csv")) if focused_samples else None
    stream = analyze.SampleStream()
    if samples is not None:
        for row in samples:
            stream.add(row)
    else:
        for row in analyze.read_samples(result / "samples.csv"):
            stream.add(row)
    if job.get("case_kind") == "hybrid_put":
        binding = receipt.get("nvmeof_target_evidence")
        targets = None
        if binding is not None:
            if not isinstance(binding, dict) or binding.get("path") != "nvme-targets.json":
                raise ValueError("invalid NVMe target evidence binding")
            artifact = directory / binding["path"]
            if hashlib.sha256(artifact.read_bytes()).hexdigest() != binding.get("sha256"):
                raise ValueError("NVMe target evidence differs from its integrity binding")
            targets = json.loads(artifact.read_text())
        qualification = analyze.qualify_hybrid_put(
            job, summary["backend"], read_interval["observed"] if read_interval else None,
            targets, config["backend"]["options"].get("nvmeof_readers"), samples,
            receipt.get("status") == "completed"
            and receipt.get("measurement_evidence", {}).get("completion_gate_observed") is True,
            normalized, value.get("spdk_target_io"))
        value["hybrid_put_qualification"] = qualification
        if receipt.get("hybrid_put_qualification") is not None and qualification != receipt["hybrid_put_qualification"]:
            raise ValueError("hybrid put qualification differs from measurement evidence")
        if receipt.get("status") == "completed" and receipt.get("hybrid_put_qualification") is None:
            raise ValueError("completed hybrid put lacks measurement qualification")
    if stream.offered == 0:
        if focused_samples and receipt.get("status") == "completed":
            raise ValueError("completed focused case lacks measurement samples")
        return {**value, "backend": summary["backend"],
                "metrics_unavailable": "validated execution has no observed measurement calls"}
    if (job.get("case_kind") in ("media_read", "native_media_read")
            or (job.get("case_kind") == "live_read" and isinstance(job.get("media"), dict))):
        media = value["focused_evidence"].get("media_evidence")
        if media is None:
            raise ValueError("media evidence unavailable")
        validate_media_sample_count(media, samples, config)
    totals = stream.aggregate()
    span_ns = stream.end - stream.start if stream.start is not None else 0
    window_ns = analyze.measurement_window_ns(manifest, span_ns)
    if window_ns > 0:
        concurrency = job.get("concurrency")
        mean_inflight = stream.api_sum / window_ns
        totals["mean_inflight_calls"] = mean_inflight
        totals["generator_bound"] = (
            type(concurrency) is int and concurrency > 0
            and mean_inflight < 0.5 * concurrency)
    else:
        totals["mean_inflight_calls"] = None
        totals["generator_bound"] = None
    totals["mean_dispatch_gap_us"] = (
        stream.dispatch_gap_sum / stream.dispatch_gap_count / 1000
        if stream.dispatch_gap_count else None)
    if (job.get("case_kind") in ("media_read", "sealed_knee")
            and job.get("backend") in NVME_BACKENDS):
        successful_reads = stream.success_reads
        value["sealed_read_accounting"] = analyze.qualify_sealed_read_accounting(
            value.get("nvmeof_measurement_qualification"), successful_reads)
    if job.get("case_kind") == "interference":
        interference = value["focused_evidence"].get("interference_result")
        if interference is None:
            raise ValueError("interference stream evidence unavailable")
        totals["populations"] = analyze.reconcile_interference_samples(samples, interference)
        route = analyze.qualify_interference_route(
            job, summary["backend"], manifest,
            read_interval["observed"] if read_interval else None,
            value.get("nvmeof_measurement_qualification"), interference)
        value["interference_route_qualification"] = route
        interference["qualification"]["qualified"] &= route["qualified"]
        interference["qualification"]["reasons"].extend(route["reasons"])
        interference["qualification"]["notes"] = route["notes"]
    elapsed_ns = stream.end - stream.start
    elapsed = elapsed_ns / 1e9
    if elapsed <= 0:
        raise ValueError("measurement exposure must be positive")
    if job.get("selection") == Q0_SELECTION and job.get("arm") in q0_campaign.AB_ROLES and receipt.get("status") == "completed":
        overhead = q0_campaign.overhead_counts(read_interval["observed"], elapsed_ns, job["durability_tier"])
        if overhead != receipt.get("q0_overhead"):
            raise ValueError("Q0 overhead differs from admitted counter boundaries")
        value["q0_overhead"] = {**overhead, "events_per_second": {
            field: count / elapsed for field, count in overhead["counts"].items()}}
    planned, rows_complete, bound = measurement_row_accounting(
        config, manifest, stream.offered, elapsed)
    totals.update({"elapsed_seconds": elapsed, "exposure": "observed raw measurement span",
        "planned_measurement_calls": planned,
        "measurement_rows_complete": rows_complete,
        **bound,
        "success_calls_per_second": stream.success / elapsed,
        "success_logical_keys_per_second": stream.success_logical_keys / elapsed,
        "success_value_mib_per_second": stream.success_bytes / elapsed / 1024**2})
    if job.get("case_kind") == "interference":
        totals["planned_measurement_calls"] = None
        totals["measurement_rows_complete"] = interference["measurement_drained"]
        totals["measurement_operation_ceiling"] = config["phases"]["measurement_operations"]
    totals["measurement_timeline"] = stream.timeline()
    traces = value.get("nvmeof_trace_evidence")
    if isinstance(traces, list):
        ratios = []
        for host in traces:
            if not isinstance(host, dict):
                continue
            for trace in host.get("traces", []):
                observed = trace.get("summary") or {}
                for kind in ("nvmet", "block"):
                    stage = (observed.get("stages") or {}).get(kind) or {}
                    count = stage.get("count")
                    complete = (host.get("complete") is True and observed.get("available") is True
                                and observed.get("overrun_or_dropped") == 0
                                and all(stage.get(field) == 0 for field in
                                        ("unmatched_start", "unmatched_completion", "ambiguous")))
                    ratios.append({"owner_index": host.get("index"), "export_uuid": trace.get("export_uuid"),
                        "event": kind, "paired_events": count if type(count) is int else None,
                        "measurement_api_calls": stream.offered,
                        "events_per_api_call": count / stream.offered if complete and type(count) is int else None,
                        "complete": complete,
                        "scope": "collector-window pairs divided by measured API calls; populations differ, "
                                 "block events are device-wide and can be duplicated across export collectors; "
                                 "not per-call attribution or NAND latency"})
        value["trace_event_ratios"] = ratios
    device = value.get("cold_device_evidence")
    device_rows = list(enumerate(device, start=-1)) if isinstance(device, list) else [(-1, device)] if isinstance(device, dict) else []
    if device_rows:
        ratios = value.setdefault("trace_event_ratios", [])
        for index, observed in device_rows:
            if not isinstance(observed, dict):
                continue
            count = observed.get("read_issues")
            complete = (observed.get("available") is True and observed.get("lost") == 0
                        and observed.get("truncated") is False)
            ratios.append({"owner_index": index, "event": "block_read_issue",
                "observed_events": count if type(count) is int else None,
                "measurement_api_calls": stream.offered,
                "events_per_api_call": count / stream.offered if complete and type(count) is int else None,
                "complete": complete,
                "scope": "device-wide collector window versus API calls; overlapping gates and background I/O prevent per-call attribution"})
    for population in totals["populations"]:
        if samples is not None:
            selected = [row for row in samples if row["operation"] == population["operation"]
                        and row["outcome"] == population["outcome"]
                        and ("stream" not in population or row.get("stream") == population["stream"])]
            columns = {kind: [row[kind + "_ns"] for row in selected if row[kind + "_ns"] is not None]
                       for kind in ("api", "response", "scheduling")}
        else:
            columns = stream.population_columns(population["operation"], population["outcome"],
                                                population.get("stream"))
        for kind in ("api", "response", "scheduling"):
            values = columns[kind]
            population[kind + "_mean_ns"] = statistics.mean(values) if values else None
            population[kind + "_min_ns"] = min(values) if values else None
            population[kind + "_stddev_ns"] = statistics.pstdev(values) if values else None
        population["tail_warning"] = "p99 descriptive below 10000 calls; p999 descriptive below 100000 calls"
    if (job.get("case_kind") in ("media_read", "native_media_read")
            or (job.get("case_kind") == "live_read" and isinstance(job.get("media"), dict))):
        media = value["focused_evidence"]["media_evidence"]
        value["media_qualification"] = analyze.qualify_media_target(media, value.get("target_io_qualification"))
    return {**value, "backend": summary["backend"], "metrics": totals}



def qualify_history_prewarm(row, baseline, root):
    """Compare one admitted prewarm case with its matched cold baseline."""
    media = row.get("focused_evidence", {}).get("media_evidence")
    base_media = baseline.get("focused_evidence", {}).get("media_evidence") if baseline else None
    reasons = []
    def add(reason):
        if reason not in reasons:
            reasons.append(reason)
    def delta(evidence):
        if not isinstance(evidence, dict):
            return None
        before, after = evidence.get("history_loads_before"), evidence.get("history_loads_after")
        if type(before) is not int or type(after) is not int or not 0 <= before <= after < 2**64:
            return None
        return after - before
    if baseline is None or baseline.get("status") != "completed" or not isinstance(base_media, dict):
        add("history_baseline_missing")
    elif base_media.get("status") != "qualified" or base_media.get("measurement_drained") is not True:
        add("history_baseline_unqualified")
    warm_delta, baseline_delta = delta(media), delta(base_media)
    if warm_delta is None or (isinstance(base_media, dict) and baseline_delta is None):
        add("history_counter_unavailable")
    ratio = warm_delta / baseline_delta if warm_delta is not None and baseline_delta else None
    if baseline_delta == 0:
        add("history_baseline_zero")
    elif ratio is not None and warm_delta * 10 > baseline_delta:
        add("history_delta_above_threshold")
    if row.get("status") != "completed" or not isinstance(media, dict):
        add("cold_evidence_unavailable")
    else:
        for reason in media.get("reason_codes", []):
            if reason not in ("history_baseline_compared_in_report", "history_counter_unavailable",
                              "cold_read_ratio_below_threshold"):
                add(reason)
        cold = media.get("read_ops_per_success")
        if type(cold) not in (int, float) or not cold >= 0.9:
            add("cold_ratio_below_threshold")
        gate = row.get("measurement_evidence") or {}
        if (media.get("measurement_drained") is not True
                or gate.get("gate_released") is not True
                or gate.get("completion_gate_observed") is not True):
            add("cold_evidence_unavailable")
        devices = media.get("owner_devices")
        if not isinstance(devices, list) or not devices:
            add("cold_evidence_unavailable")
        try:
            analyze._verify_media_snapshots(
                Path(root).resolve() / "cases" / row["case_id"],
                {"measurement_evidence": gate}, media)
        except (OSError, ValueError, KeyError, TypeError):
            add("cold_evidence_unavailable")
    return {"status": "qualified" if not reasons else "unqualified", "reason_codes": reasons,
            "baseline_case_id": baseline.get("case_id") if baseline else None,
            "prewarm_history_load_delta": warm_delta, "baseline_history_load_delta": baseline_delta,
            "history_delta_ratio": ratio, "history_ratio_max": 0.10}


def apply_write_space_columns(row, space):
    """Write the write-space columns of one CSV row; list cells are JSON text."""
    space = space or {}
    row.update({key: space.get(key) for key in (
        "payload_bytes", "payload_source", "write_amplification", "leased_bytes",
        "leased_frames", "frame_encoded_bytes", "block_padding_share",
        "leased_payload_bytes", "total_amplification", "frame_members_mean",
        "frame_batches_per_frame", "frame_inflight_mean",
        "leased_packed_overlapped_writes", "packed_overlap_share",
        "space_amplification", "space_amplification_gap")})
    for name in ("leased_frame_member_buckets", "leased_frame_batch_buckets",
                 "leased_frame_last_block_buckets"):
        row[name] = analyze.canonical(space.get(name)) if space.get(name) else None
    row["native_logical_wal_bytes"] = space.get("logical_wal_bytes")
    row["native_wal_file_bytes"] = space.get("value_wal_file_bytes")
    return row


def replay_gate_columns(job):
    """Comparison.csv columns of a replay cell's duration gate.

    A native replay twin runs the identical repetitions but finishes the
    measurement window sooner, so its wall-clock minimum is lower. The row
    states both gates instead of hiding the difference.
    """
    if job.get("case_kind") != "mainnet_replay":
        return {"replay_minimum_seconds": None, "replay_gate_deviation": None}
    minimum = job.get("minimum_measurement_seconds")
    if job.get("backend") != "native":
        return {"replay_minimum_seconds": minimum,
                "replay_gate_deviation": job.get("replay_gate_deviation")}
    source = job.get("replay_source_minimum_seconds")
    return {"replay_minimum_seconds": minimum,
            "replay_gate_deviation": (
                "gate_only:minimum_measurement_seconds"
                f" native={minimum} distributed={source}"
                f"; repetitions={job.get('repetitions')} unchanged")}


def repeat_spread(results):
    """Per-cell min/max of the case rate and API p99 across repetitions.

    A cell is one fair label on one evaluated backend; its repetitions are the
    `repeat` rows. Rows are per population, so the spread repeats on every
    population row of the cell. The ratio is stated only when at least two
    repetitions carry a rate.
    """
    cells = {}
    for result in results:
        job, metrics = result["job"], result.get("metrics") or {}
        label = job.get("fair_label")
        if not label:
            continue
        entry = cells.setdefault((label, comparison_backend(job)),
                                 {"repeats": set(), "rates": [], "p99": []})
        entry["repeats"].add(job["repeat"])
        rate = metrics.get("success_calls_per_second")
        if isinstance(rate, (int, float)):
            entry["rates"].append(float(rate))
        p99 = [population["api_ns"]["p99"]
               for population in metrics.get("populations") or []
               if isinstance(population.get("api_ns"), dict)
               and population["api_ns"].get("p99") is not None]
        if p99:
            entry["p99"].append(max(p99) / 1000)
    spread = {}
    for key, entry in cells.items():
        rates, p99 = entry["rates"], entry["p99"]
        spread[key] = {
            "repeat_count": len(entry["repeats"]),
            "repeat_calls_per_second_min": min(rates) if rates else None,
            "repeat_calls_per_second_max": max(rates) if rates else None,
            "repeat_calls_per_second_spread_ratio": (
                max(rates) / min(rates)
                if len(rates) >= 2 and min(rates) > 0 else None),
            "repeat_api_p99_us_min": min(p99) if p99 else None,
            "repeat_api_p99_us_max": max(p99) if p99 else None,
        }
    return spread


def write_csv_report(root, results):
    planned_repeats = sorted({row["job"]["repeat"] for row in results})
    repetition_mode = "single" if len(planned_repeats) == 1 else "multiple"
    spread = repeat_spread(results)
    fields = ["case_id", "status", "backend", "ack_contract", "durability_tier", "native_durability", "nvmeof_target", "requested_target_cache", "cohort", "profile", "repeat",
              "planned_independent_repetitions", "repetition_mode", "timing_stddev_scope",
              "repeat_count", "repeat_calls_per_second_min", "repeat_calls_per_second_max",
              "repeat_calls_per_second_spread_ratio",
              "repeat_api_p99_us_min", "repeat_api_p99_us_max",
              "value_bytes", "keys",
              "concurrency", "offered_ops_per_second", "coordinator_cache_bytes",
              "value_cache_size", "observed_calls", "planned_calls",
              "measurement_rows_complete", "measurement_seconds", "measurement_end",
              "replay_minimum_seconds", "replay_gate_deviation",
              "measurement_operation_ceiling", "successful_calls", "unsuccessful_calls", "elapsed_seconds",
              "generator_bound", "mean_inflight_calls", "mean_dispatch_gap_us",
              "case_success_calls_per_second", "case_success_logical_keys_per_second", "case_success_value_mib_per_second",
              "operation", "outcome", "population_calls", "population_logical_keys",
              "acknowledgement", "consistency", "replication_factor", "measurement_boundary",
               "get_many_strategy", "batch_atomicity", "observed_topology", "effective_configuration",
               "resource_evidence", "read_path_qualification",
               "payload_bytes", "payload_source", "write_amplification",
               "leased_bytes", "leased_frames",
               "frame_encoded_bytes", "block_padding_share", "leased_payload_bytes",
               "total_amplification", "frame_members_mean", "frame_batches_per_frame",
               "frame_inflight_mean", "leased_packed_overlapped_writes",
               "packed_overlap_share", "leased_frame_member_buckets",
               "leased_frame_batch_buckets", "leased_frame_last_block_buckets",
               "native_logical_wal_bytes", "native_wal_file_bytes", "space_amplification",
               "space_amplification_gap", "relocation"]
    fields += ["case_kind", "stream", "media_status", "media_read_ops_per_success", "media_reason_codes",
               "focused_evidence", "interference_route_qualification", "history_baseline_case_id",
               "prewarm_history_load_delta", "baseline_history_load_delta", "history_delta_ratio", "history_ratio_max",
               "target_io", "target_io_qualification", "nvme_completions", "successful_reads",
               "accounting_gap", "read_rpc_count", "sealed_accounting_notes"]
    fields += [f"{kind}_{stat}_us" for kind in ("api", "response", "scheduling")
               for stat in ("mean", "min", "stddev")]
    fields += [f"{kind}_{stat}_us" for kind in ("api", "response", "scheduling")
               for stat in ("p50", "p95", "p99", "p999", "max")]
    fields += ["placement_max_distance", "placement_policy_name", "placement_policy_id",
               "placement_instances"]
    fields += ["error", "metrics_unavailable"]
    placement = None
    placement_file = root / "placement.json"
    if placement_file.is_file():
        placement = json.loads(placement_file.read_text())
    with (root / "comparison.csv").open("w", newline="") as stream:
        writer = csv.DictWriter(stream, fieldnames=fields)
        writer.writeheader()
        for result in results:
            job, metrics = result["job"], result.get("metrics", {})
            row = {key: job.get(key) for key in ("backend", "cohort", "profile", "repeat", "keys", "concurrency", "offered_ops_per_second", "coordinator_cache_bytes", "value_cache_size")}
            if placement is not None:
                policy = placement.get("policy") or {}
                row["placement_max_distance"] = placement.get("max_distance")
                row["placement_policy_name"] = policy.get("name")
                row["placement_policy_id"] = policy.get("id")
                row["placement_instances"] = json.dumps(placement.get("instances"), sort_keys=True)
            row.update(spread.get((job.get("fair_label"), comparison_backend(job)), {}))
            row["ack_contract"] = ack_contract.selected(job["backend"], job.get("ack_contract", "synced"))
            row["durability_tier"] = reported_durability_tier(job)
            row["native_durability"] = job.get("native_durability") if job["backend"] == "native" else None
            row["backend"] = comparison_backend(job)
            row["nvmeof_target"] = job.get("nvmeof_target", "kernel" if job["backend"] in NVME_BACKENDS else None)
            row["requested_target_cache"] = (
                "direct_kernel_buffered_io_0_no_target_pagecache" if job.get("target_io") == "direct" else
                "direct_file_bdev_no_OS_pagecache" if row["nvmeof_target"] == "spdk" else
                "buffered_file_page_cache" if row["nvmeof_target"] == "kernel" else None)
            row.update(case_id=result["case_id"], status=result["status"], value_bytes=job.get("value_size"),
                       generator_bound=metrics.get("generator_bound"),
                       mean_inflight_calls=metrics.get("mean_inflight_calls"),
                       mean_dispatch_gap_us=metrics.get("mean_dispatch_gap_us"),
                       error=result.get("error"), metrics_unavailable=result.get("metrics_unavailable"))
            evidence = result.get("focused_evidence", {})
            media = evidence.get("media_evidence", {})
            row.update(case_kind=job.get("case_kind"), media_status=media.get("status"),
                       media_read_ops_per_success=media.get("read_ops_per_success"),
                       media_reason_codes=analyze.canonical(media.get("reason_codes")))
            verdict = result.get("media_qualification")
            if verdict is not None:
                row.update(media_status=verdict["status"], media_reason_codes=analyze.canonical(verdict["reason_codes"]))
            row["target_io"] = job.get("target_io")
            row["target_io_qualification"] = analyze.canonical(result.get("target_io_qualification"))
            history = result.get("history_prewarm_qualification")
            if history is not None:
                row.update(media_status=history["status"], media_reason_codes=analyze.canonical(history["reason_codes"]),
                           history_baseline_case_id=history["baseline_case_id"],
                           prewarm_history_load_delta=history["prewarm_history_load_delta"],
                           baseline_history_load_delta=history["baseline_history_load_delta"],
                           history_delta_ratio=history["history_delta_ratio"], history_ratio_max=history["history_ratio_max"])
            row["focused_evidence"] = analyze.canonical(evidence) if evidence else None
            row["interference_route_qualification"] = analyze.canonical(result.get("interference_route_qualification"))
            accounting = result.get("sealed_read_accounting") or result.get("interference_route_qualification") or {}
            for key in ("nvme_completions", "successful_reads", "accounting_gap", "read_rpc_count"):
                row[key] = accounting.get(key)
            row["sealed_accounting_notes"] = analyze.canonical(accounting.get("notes")) if accounting else None
            row.update(planned_independent_repetitions=len(planned_repeats), repetition_mode=repetition_mode,
                       timing_stddev_scope="within_case_population")
            if "read_path_qualification" in result:
                row["read_path_qualification"] = json.dumps(result["read_path_qualification"], sort_keys=True)
            backend = result.get("backend", {})
            if backend:
                row["ack_contract"] = analyze.admit_ack_contract(
                    job["backend"], backend, job.get("ack_contract", "synced"))
            row.update({key: backend.get(key) for key in ("acknowledgement", "consistency",
                       "replication_factor", "measurement_boundary", "get_many_strategy", "batch_atomicity")})
            row.update(observed_topology=analyze.canonical(backend.get("topology")),
                       effective_configuration=analyze.canonical(backend.get("configuration")))
            row["resource_evidence"] = analyze.canonical(result.get("resource_evidence"))
            apply_write_space_columns(row, result.get("write_space_evidence"))
            row["relocation"] = analyze.canonical(RELOCATION_EVIDENCE)
            row.update(replay_gate_columns(job))
            row.update({target: metrics.get(source) for target, source in (
                ("observed_calls", "offered_calls"), ("planned_calls", "planned_measurement_calls"),
                ("measurement_rows_complete", "measurement_rows_complete"),
                ("measurement_seconds", "measurement_seconds"),
                ("measurement_end", "measurement_end"),
                ("measurement_operation_ceiling", "measurement_operation_ceiling"),
                ("successful_calls", "success_calls"),
                ("unsuccessful_calls", "unsuccessful_calls"), ("elapsed_seconds", "elapsed_seconds"),
                ("case_success_calls_per_second", "success_calls_per_second"),
                ("case_success_logical_keys_per_second", "success_logical_keys_per_second"),
                ("case_success_value_mib_per_second", "success_value_mib_per_second"))})
            for population in metrics.get("populations", [None]):
                flat = dict(row)
                if population is not None:
                    flat.update(operation=population["operation"], outcome=population["outcome"],
                                stream=population.get("stream"),
                                population_calls=population["count"], population_logical_keys=population["logical_keys"])
                    for kind in ("api", "response", "scheduling"):
                        for stat in ("mean", "min", "stddev"):
                            number = population[kind + "_" + stat + "_ns"]
                            flat[f"{kind}_{stat}_us"] = number / 1000 if number is not None else None
                    for kind in ("api", "response", "scheduling"):
                        for stat in ("p50", "p95", "p99", "p999", "max"):
                            number = population[kind + "_ns"][stat]
                            flat[f"{kind}_{stat}_us"] = number / 1000 if number is not None else None
                writer.writerow(flat)


CASE_SUMMARY_FILE = "case-summary.json"


def case_summary(directory):
    """The report row of one case, computed once and reused by every report.

    The controller writes `case-summary.json` when the case ends and binds it in
    the case receipt. A report over a completed window then reads one small row
    per case instead of re-parsing a multi-gigabyte samples.csv.
    """
    directory = Path(directory)
    binding = json.loads((directory / "receipt.json").read_text()).get("case_summary")
    if binding is None:
        return summarize_case(directory)
    if not isinstance(binding, dict) or binding.get("path") != CASE_SUMMARY_FILE:
        raise ValueError("case summary binding differs from the owned artifact")
    data = (directory / CASE_SUMMARY_FILE).read_bytes()
    if hashlib.sha256(data).hexdigest() != binding.get("sha256"):
        raise ValueError("case summary differs from its integrity binding")
    return json.loads(data)


def persist_case_summary(directory, *, local_mode=False):
    """Compute one case's report row once and bind it to the case receipt.

    A bound row is returned unchanged, so a retry never re-reads the samples.
    """
    directory = Path(directory)
    receipt_path = directory / "receipt.json"
    receipt = json.loads(receipt_path.read_text())
    if isinstance(receipt.get("case_summary"), dict):
        return case_summary(directory)
    row = summarize_case(directory, local_mode=local_mode)
    artifact = directory / CASE_SUMMARY_FILE
    local.dump(artifact, row)
    receipt["case_summary"] = {"path": CASE_SUMMARY_FILE,
                               "sha256": hashlib.sha256(artifact.read_bytes()).hexdigest()}
    local.dump(receipt_path, receipt)
    # Every caller sees the reloaded row, never the in-memory one.
    return case_summary(directory)


def merge_attempts(attempts, output, expected_case_ids):
    """Union one window's per-case results across attempts into one tree.

    A case may appear in more than one attempt only with identical evidence
    (same job document, binary and status); a differing duplicate or a missing
    expected case is refused. `comparison.csv` is regenerated from the union.
    """
    import hashlib
    import shutil
    output = Path(output)
    if output.exists():
        raise ValueError("merge output must not exist")
    expected = set(expected_case_ids)
    chosen, identities, placements = {}, {}, {}
    for attempt in attempts:
        root = Path(attempt)
        cases = root / "cases"
        if not cases.is_dir():
            raise ValueError("attempt lacks a cases directory: " + str(root))
        for directory in sorted(cases.iterdir()):
            if not directory.is_dir():
                continue
            receipt_path = directory / "receipt.json"
            if not receipt_path.is_file():
                continue
            receipt = json.loads(receipt_path.read_text())
            identity = hashlib.sha256(json.dumps(
                {"job": receipt.get("job"), "binary_blake2b512": receipt.get("binary_blake2b512"),
                 "status": receipt.get("status")}, sort_keys=True,
                separators=(",", ":")).encode()).hexdigest()
            case_id = directory.name
            if case_id in identities and identities[case_id] != identity:
                raise ValueError("case has differing evidence across attempts: " + case_id)
            identities[case_id] = identity
            chosen.setdefault(case_id, directory)
        placement = root / "placement.json"
        if placement.is_file():
            value = json.loads(placement.read_text())
            if placements and placements != value:
                raise ValueError("attempts disagree on fleet placement")
            placements = value
    missing = expected - set(chosen)
    if missing:
        raise ValueError("merge lacks expected cases: " + ", ".join(sorted(missing)))
    (output / "cases").mkdir(parents=True, exist_ok=False)
    for case_id in sorted(chosen):
        shutil.copytree(chosen[case_id], output / "cases" / case_id)
    if placements:
        (output / "placement.json").write_text(json.dumps(placements, indent=2, sort_keys=True) + "\n")
    results = [case_summary(output / "cases" / case_id) for case_id in sorted(chosen)]
    write_csv_report(output, results)
    return {"cases": sorted(chosen), "merged": len(chosen) - len(expected & set(chosen)),
            "output": str(output)}


def read_diagnostic_report(rows):
    """Render independent sampled-prefix stage populations without pooling clocks."""
    lines = ["", "## Read-stage diagnostics", "",
             "Only observed measurement-phase samples are shown. Means are each stage's own sum/count; "
             "nested scopes overlap and must not be added or compared as wire or physical-I/O fractions. "
             "Stage quantiles are unavailable. Aggregate and individual partitions are separate views of "
             "the same globally selected requests, not independent per-owner budgets.", "",
             "| Case | Source cohort | Clock domain | Partition | Stage | Count | Sum ns | Mean ns | Max ns |",
             "|---|---|---|---|---|---:|---:|---:|---:|"]
    for row in rows:
        binding = row.get("read_diagnostics")
        if binding is None:
            continue
        evidence = binding["observed"]
        profile = evidence.get("profile") or {}
        eligible = evidence["phase_attempted"] and evidence["runtime_enabled"] and not evidence["error"]
        source = row["job"].get("diagnostic_source_cohort", row["job"]["cohort"])
        groups = [("aggregate", profile.get("stages") or {})]
        groups.extend((partition, owner.get("stages") or {})
                      for partition, owner in sorted((profile.get("owners") or {}).items()))
        for partition, stages in groups:
            if not stages:
                lines.append(f"| {row['case_id']} | {source} | — | {partition} | No stage data | — | — | — | — |")
            for stage, values in sorted(stages.items()):
                domain = "owner" if partition != "aggregate" or stage.startswith("server_") else "coordinator"
                if eligible and values["available"]:
                    count = values["count"]
                    maximum = values["max_ns"] if values["max_ns"] is not None else "—"
                    lines.append(f"| {row['case_id']} | {source} | {domain} | {partition} | {stage} | {count} | "
                                 f"{values['sum_ns']} | {values['sum_ns'] / count:.3f} | {maximum} |")
                else:
                    lines.append(f"| {row['case_id']} | {source} | {domain} | {partition} | {stage} | — | — | — | — |")
    return lines


def write_diagnostic_summary(row):
    """Keep each observed sum with its own denominator; never infer tail/wire time."""
    evidence = (row.get("write_diagnostics") or {}).get("observed") or {}
    profile = evidence.get("profile") or {}
    observed = (evidence.get("selection") or {}).get("observed_samples")
    boundary_eligible = (evidence.get("phase_attempted") is True
                         and evidence.get("measurement_drained") is not False)
    eligible = (boundary_eligible
                and evidence.get("runtime_enabled") is True and evidence.get("error") is None
                and type(observed) is int and observed > 0)
    pairs = (
        ("client_exchange", "client_requests", "mixed_connection"),
        ("connection_control_queue", "connection_control_queue_samples", "mixed_connection"),
        ("connection_control_execution", "connection_control_execution_samples", "mixed_connection"),
        ("storage_append_wal", "storage_append_calls", "sampled_append_invocations"),
        ("storage_persist_wal_file", "storage_file_persist_calls", "sampled_file_syncs"),
    )
    clocks = []
    def observe(stage, values, clock, denominator, scope, available):
        if clock not in values and denominator not in values:
            return
        total, count = values.get(clock), values.get(denominator)
        available = (available and type(total) is int and total >= 0
                     and type(count) is int and count > 0)
        clocks.append({"stage": stage, "scope": scope, "available": available,
                       "sum_ns": total, "count": count,
                       "mean_ns": total / count if available else None})
    stages = profile.get("stages") or {}
    for stage, count, scope in pairs:
        observe(stage, stages, "write_profile_" + stage + "_ns",
                "write_profile_" + count, scope, eligible)
    if (evidence.get("backend") == "tidehunter_live_nvmeof"
            and evidence.get("runtime_observation_mode") == "live_nvmeof_phase_counters"
            and profile.get("scope") == "measurement_nvme_io_cumulative_delta"):
        nvme = stages.get("live_nvmeof") or {}
        samples_field = _write_diagnostic_exporter().live_nvmeof_write_samples_field
        for field in sorted(nvme):
            if field.endswith("_ns"):
                observe(field[:-3], nvme, field, samples_field(field),
                        "measurement_nvme_io_cumulative_delta",
                        eligible and evidence.get("measurement_drained") is True)
    pre = evidence.get("pre_completion_gate") or {}
    if pre.get("available") is True:
        coordinator = pre.get("stages") or {}
        interval_scope = "coordinator_arm_through_pre_completion_gate"
    else:
        coordinator = (profile.get("coordinator_interval") or {}).get("stages") or {}
        interval_scope = "coordinator_arm_through_post_gate"
    wait = coordinator.get("write_storage_wait_ns")
    if wait is not None:
        valid_wait = boundary_eligible and type(wait) is int and wait >= 0
        clocks.append({"stage": "write_completion_wait", "scope": interval_scope,
                       "available": valid_wait, "sum_ns": wait, "count": None, "mean_ns": None})
    return clocks


def write_diagnostic_report(rows):
    lines = ["", "## Write-stage diagnostics", "",
             "Independent diagnostic runs, not the primary API populations. Each mean uses its own "
             "observed sum/count. Mixed connection requests include checkpoint controls, not only appends; "
             "pre-gate snapshots exclude completion-gate background progress; post-gate "
             "snapshots and sampled checkpoint controls can include it. Completion-charged "
             "counters may straddle measurement boundaries; consult measurement_drained for failures. "
             "Scopes overlap; do not add rows, subtract them from API p99, or infer network RTT. "
             "Missing or unavailable clocks are not zero. Stage p99 is unavailable.", "",
             "These sampled runs are perturbative: reaching an append sample cap can block later "
             "appends while in-flight appends drain and any pending checkpoint control finishes "
             "before synchronous profile stop. Limit-zero primary runs do not use this gate; "
             "profiled API latencies are not primary comparison latencies.", "",
             "Live NVMe phase-window clocks cover completed client-side I/O events, not a first-N "
             "append sample: requested_limit enables the window and does not cap its population. "
             "Their clocks overlap and do not isolate wire, device or CPU time.", "",
             "The selected prefix may exclude later slow calls; there is no API-to-owner request join. "
             "cq_poll_gap_max_ns includes idle gaps; cq_max_poll_gap_ns covers pending TX only, "
             "not the whole outstanding RPC or receive wait.", "",
             "| Case | Scope | Stage | Count | Sum ns | Mean µs |",
             "|---|---|---|---:|---:|---:|"]
    for row in rows:
        for clock in write_diagnostic_summary(row):
            count = clock["count"] if clock["count"] is not None else "—"
            total = clock["sum_ns"] if clock["available"] else "—"
            mean = f"{clock['mean_ns'] / 1000:.3f}" if clock["mean_ns"] is not None else "—"
            lines.append(f"| {row['case_id']} | {clock['scope']} | {clock['stage']} | {count} | {total} | {mean} |")
    return lines


def aborted_report(root):
    """A bounded report for a campaign that stops on a failed case.

    The full report re-summarizes every completed case (samples, oracle and
    artifact hashes); with multi-gigabyte duration cells that is not a bounded
    export. An aborted campaign only needs each case's recorded status, so this
    reads receipts and never opens samples.csv.
    """
    root = Path(root)
    planned = json.loads((root / "matrix.json").read_text())
    cases = []
    completed = 0
    for job in planned.get("jobs", []):
        directory = root / "cases" / job["case_id"]
        receipt_path = directory / "receipt.json"
        if not receipt_path.exists():
            cases.append({"case_id": job["case_id"], "job": job, "status": "not_run"})
            continue
        try:
            receipt = json.loads(receipt_path.read_text())
            status = receipt.get("status")
            if status not in ("completed", "failed", "not_started", "unknown"):
                raise ValueError("unexpected receipt status")
            row = {"case_id": job["case_id"], "job": job, "status": status}
            if status == "completed":
                completed += 1
            if receipt.get("error") is not None:
                row["error"] = str(receipt["error"])[:2048]
        except (OSError, ValueError, TypeError, AttributeError) as exc:
            row = {"case_id": job["case_id"], "job": job, "status": "failed",
                   "error": "unreadable case receipt: " + type(exc).__name__ + ": " + str(exc)[:1024]}
        cases.append(row)
    return {"schema_version": 1, "complete": False, "aborted": True,
            "planned_cases": len(cases), "completed_cases": completed,
            "cases": cases,
            "interpretation": ["The campaign stopped on a failed case; this bounded report records receipts only and does not re-analyze measurements."]}


def report(root):
    root = Path(root)
    planned = json.loads((root / "matrix.json").read_text())
    q0_spec = planned.get("spec", {})
    if requires_paper_client(q0_spec.get("selection")):
        # A paper case holds the paper client's phases (paper_result.json),
        # not kv-research samples; summarize_case cannot read it. The paper
        # report states throughput, per-host and per-USD rates, the derived
        # in-flight, reopen spans, fill rate and the owner hit ratio.
        import paper_campaign
        return paper_campaign.report(root)
    q0_seals = None
    if q0_spec.get("selection") == Q0_SELECTION:
        q0_seals = q0_spec["case_binaries"]
        if planned["jobs"] != q0_matrix(q0_spec):
            raise ValueError("Q0 result matrix differs from the reviewed workload")
    results = []
    receipts = {}
    focused_ids = set()
    for job in planned["jobs"]:
        if "case_kind" in job:
            validate_case_job(job)
            if job["case_id"] in focused_ids:
                raise ValueError("duplicate focused case ID")
            focused_ids.add(job["case_id"])
    for job in planned["jobs"]:
        directory = root / "cases" / job["case_id"]
        if (directory / "receipt.json").exists():
            receipts[job["case_id"]] = json.loads(
                (directory / "receipt.json").read_text()).get("status")
            try:
                row = case_summary(directory)
                if "case_kind" in job and row["job"] != job:
                    raise ValueError("focused receipt job differs from planned job")
                if q0_seals is not None and row.get("case_binary") != q0_seals[job["binary_role"]]:
                    raise ValueError("Q0 case receipt binary differs from the fleet matrix")
                if (memory := row.get("replay_memory")) is not None:
                    policy = planned["spec"].get("replay_memory", {})
                    shape = memory.get("memory_workload_sha256")
                    if shape is None:
                        # A row written before the memory-shape digest existed
                        # still binds its planned shape through the fixture.
                        fixture = Path(__file__).resolve().parents[1] / REPLAY_FIXTURE
                        try:
                            shape = replay_memory.memory_workload_sha256(
                                job, hashlib.sha256(fixture.read_bytes()).hexdigest())
                        except ValueError:
                            shape = memory.get("workload_sha256")
                    reviewed = policy.get("workloads", {}).get(shape, {})
                    if (memory["qualified_peak_bytes"] != reviewed.get("qualified_peak_bytes")
                            or ("cap_mib" in policy and memory["cap_bytes"] != policy["cap_mib"] * 1024**2)):
                        raise ValueError("replay memory receipt differs from the planned admission")
                results.append(row)
            except (OSError, RuntimeError, ValueError, KeyError, TypeError, AttributeError) as exc:
                receipt = json.loads((directory / "receipt.json").read_text())
                if receipt.get("status") == "completed":
                    raise
                results.append({"case_id": job["case_id"], "job": job, "status": "failed",
                                "error": str(receipt.get("error") or "case failed") +
                                         "; report admission: " + type(exc).__name__ + ": " + str(exc)})
        else:
            results.append({"case_id": job["case_id"], "job": job, "status": "not_run"})
    if q0_seals is not None:
        for row in results:
            role = row["job"]["binary_role"]
            if role not in q0_campaign.AB_ROLES:
                row["bisect_revisions"] = q0_spec["bisect_revisions"][role]
    baselines = {}
    for row in results:
        job = row["job"]
        media = job.get("media", {})
        if (job.get("group") == "G1" and job.get("case_kind") == "media_read" and job.get("backend") == "tidehunter_verbs_native"
                and media.get("expected") == "cold" and media.get("history") == "normal"):
            key = (job["repeat"], job["value_size"])
            if key in baselines:
                raise ValueError("duplicate history comparison baseline")
            baselines[key] = row
    for row in results:
        job = row["job"]
        if job.get("case_kind") == "media_read" and job.get("media", {}).get("history") == "prewarm":
            row["history_prewarm_qualification"] = qualify_history_prewarm(
                row, baselines.get((job["repeat"], job["value_size"])), root)
    planned_repeats = sorted({job["repeat"] for job in planned["jobs"]})
    repetition_mode = "single" if len(planned_repeats) == 1 else "multiple"
    repetition_note = ("One planned independent repetition; no run-to-run variability estimate or confidence/significance claim."
                       if repetition_mode == "single" else
                       f"{len(planned_repeats)} planned independent repetitions; results below remain per-case sample statistics, not pooled run quantiles.")
    # Completion is execution, not analysis qualification: a case whose receipt
    # is completed ran and its evidence was admitted, even when the analysis
    # classifies the row as exploratory or memory-unqualified.
    executed = sum(1 for status in receipts.values() if status == "completed")
    # An executed case whose row is classified is a qualification, not a failure.
    # A bound row written before the classification field is classified from the
    # replay memory evidence it already carries.
    classifications = []
    for row in results:
        if row["status"] == "completed" or receipts.get(row["case_id"]) != "completed":
            continue
        classification = row.get("classification") or {}
        memory = row.get("replay_memory") or {}
        reasons = (classification["reasons"] if "reasons" in classification
                   else memory.get("reasons", []))
        if not reasons and memory.get("qualified_peak_bytes") is None:
            # replay_memory.assess marks a workload exploratory when its planned
            # admission carries no reviewed peak, and that rule has no reason list.
            reasons = ["no reviewed qualified peak in the planned replay memory admission"]
        classifications.append({
            "case_id": row["case_id"], "status": row["status"],
            "source": classification.get("source") or ("replay_memory" if memory else None),
            "reasons": reasons})
    value = {"schema_version": 1, "complete": executed == len(results),
        "planned_cases": len(results), "completed_cases": executed,
        "analysis_classifications": classifications,
        "cases": results,
        "planned_repeats": planned_repeats, "planned_independent_repetitions": len(planned_repeats),
        "repetition_mode": repetition_mode,
        "planned_backends": sorted({comparison_backend(job) for job in planned["jobs"]}),
        "current_backend_coverage": set(BACKENDS) <= {job["backend"] for job in planned["jobs"]},
        "interpretation": ["Common RF1 API experiment, not equivalent HA/transaction/security guarantees.",
            "API-call latency for get_many is the complete ordered group, not latency per key.",
            "OS-cache eviction does not evict engine caches; qualified device intervals, when available, are retained separately.",
            "Censored, exploratory and memory-unqualified replay rows are not parity evidence.",
            "Live SPDK target direct-file I/O bypasses the target OS page cache; device and controller caches may remain.",
            "TideHunter native owner acknowledgement is a page-cache write with background fsync; compare only to a matching page-cache acknowledgement contract.",
            "Valkey GET is memory-resident even after OS-cache eviction; AOF is write acknowledgment, not a value-WAL-backed read. Synced uses appendfsync always; periodic_sync uses everysec; os_buffered uses no. Neither relaxed mode proves a per-case page-cache write; Valkey page_cache is unsupported.",
            "No Sui checkpoint/application or sustainable infinite-aging claim."]}
    if q0_seals is not None:
        value["bisect_revisions"] = q0_spec["bisect_revisions"]
        value["interpretation"].append(
            "Q0 runs each distinct historical executable once per repeat. "
            "Every revision listed for a bisect row shares that measurement, not an independent sample.")
    if focused_ids:
        value["focused_coverage"] = {
            field: {name: sum(job.get(field) == name for job in planned["jobs"])
                    for name in sorted({job[field] for job in planned["jobs"] if field in job})}
            for field in ("group", "case_kind")}
    if planned.get("spec", {}).get("mode") in ("read-tier", "read-tier-focused"):
        capability = root / "trace-capability.json"
        value["trace_capability"] = (json.loads(capability.read_text()) if capability.is_file() else
            {"identity_backend_available": False, "gaps": ["fleet capability probe not completed"]})
    local.dump(root / "comparison.json", value)
    write_csv_report(root, results)
    lines = ["# Cloud distributed-KV comparison", "", f"Executed {value['completed_cases']}/{len(results)} planned cases.", "",
             "Raw per-operation API, response and scheduling latency are preserved; failed/rejected arrivals remain in denominators.", "",
             repetition_note, "Timing standard deviations describe within-case populations, not run-to-run variability.", ""]
    if value["analysis_classifications"]:
        lines.append("%d executed cases carry an analysis classification (%s); a classification is not an execution failure." % (
            len(value["analysis_classifications"]),
            ", ".join(sorted({item["status"] for item in value["analysis_classifications"]}))))
        lines.append("")
    lines += ["| Case/status | Backend | Value B | Cohort | Operation/outcome | N | Case calls/s | API mean µs | API p50 µs | API p95 µs | API p99 µs | Response p99 µs |", "|---|---|---:|---|---|---:|---:|---:|---:|---:|---:|---:|"]
    if q0_seals is not None:
        shared = [revisions for revisions in value["bisect_revisions"].values() if len(revisions) > 1]
        lines[2:2] = [value["interpretation"][-1], *(
            "Shared executable: " + ", ".join(f"`{revision}`" for revision in revisions)
            for revisions in shared), ""]
    if "trace_capability" in value:
        capability = value["trace_capability"]
        lines[2:2] = [f"Request-identity tracing attached and stopped on all hosts: {capability.get('identity_backend_available')}.",
                      "Capability is not evidence of block I/O or qualified device latency; consult trace-capability.json for host gaps.", ""]
    for row in results:
        if "metrics" not in row:
            lines.append(f"| {row['case_id']} | {comparison_backend(row['job'])} | {row['job'].get('value_size', '—')} | {row['job'].get('cohort', '—')} | {row['status']} | — | — | — | — | — | — | — |")
            continue
        for population in row["metrics"]["populations"]:
            def us(value):
                return f"{value / 1000:.3f}" if value is not None else "—"
            lines.append(f"| {row['case_id']} ({row['status']}) | {comparison_backend(row['job'])} | {row['job']['value_size']} | {row['job']['cohort']} | {population['operation']}/{population['outcome']} | {population['count']} | {row['metrics']['success_calls_per_second']:.2f} | {us(population['api_mean_ns'])} | {us(population['api_ns']['p50'])} | {us(population['api_ns']['p95'])} | {us(population['api_ns']['p99'])} | {us(population['response_ns']['p99'])} |")
    if any(row["job"].get("case_kind") for row in results):
        lines.extend(["", "## Focused evidence",
                      "Media verdicts and reason codes are retained per case in comparison.csv and comparison.json.",
                      "NVMe-oF fio measures the buffered target path, not the SSD floor.",
                      "Interference write routing is configured-route evidence, not an independent append counter.",
                      "Each stream and repetition remains a separate population.", ""])
        lines.extend(["| Media case | Repeat | Value bytes | Target I/O | Verdict |",
                      "|---|---:|---:|---|---|"])
        for row in results:
            if row["job"].get("case_kind") == "media_read":
                verdict = row.get("history_prewarm_qualification") or row.get("media_qualification") or {}
                lines.append(f"| {row['case_id']} | {row['job']['repeat']} | {row['job']['value_size']} | "
                             f"{row['job']['target_io']} | {verdict.get('status', 'unavailable')} |")
        lines.append("")
        lines.extend(["### Warm-history comparison", "",
                      "The reviewed maximum history-load delta ratio is 0.10; this is not a measurement.", "",
                      "| Case | Repeat | Value bytes | Baseline | Prewarm delta | Baseline delta | Ratio | Verdict | Reasons |",
                      "|---|---:|---:|---|---:|---:|---:|---|---|"])
        for row in results:
            comparison = row.get("history_prewarm_qualification")
            if comparison is None:
                continue
            def shown(value):
                return "—" if value is None else str(value)
            lines.append(f"| {row['case_id']} | {row['job']['repeat']} | {row['job']['value_size']} | "
                         f"{shown(comparison['baseline_case_id'])} | {shown(comparison['prewarm_history_load_delta'])} | "
                         f"{shown(comparison['baseline_history_load_delta'])} | {shown(comparison['history_delta_ratio'])} | "
                         f"{comparison['status']} | {'; '.join(comparison['reason_codes']) or '—'} |")
        lines.append("")
    lines.extend(["", "Quantiles are exact nearest-rank raw-sample quantiles, not histogram bucket bounds. Tail precision depends on population size. Compare only matching size/workload/cohort/acknowledgement; consult comparison.json for full configuration, per-repeat logical-key throughput, bandwidth, errors and additional quantiles.", ""])
    lines.extend(["", "## Observed write transport and acknowledgement", "",
                  "Compare transport timings only after checking security and acknowledgement; missing metadata is unknown, not matched.", "",
                  "| Case | Transport | Security | Acknowledgement |", "|---|---|---|---|"])
    for row in results:
        if row["job"].get("cohort") != "write_stage_diagnostics":
            continue
        backend = row.get("backend") or {}
        configuration = backend.get("configuration") or {}
        def shown(value):
            return str(value).replace("|", "\\|").replace("\n", " ") if value is not None else "—"
        lines.append(f"| {row['case_id']} | {shown(configuration.get('transport'))} | "
                     f"{shown(configuration.get('transport_security'))} | {shown(backend.get('acknowledgement'))} |")
    lines.extend(read_diagnostic_report(results))
    lines.extend(write_diagnostic_report(results))
    controls = [row for row in results if "read_path_qualification" in row]
    if controls:
        lines.extend(["", "## Full-working-set registered-read controls", "",
            "A configured control is not called pure RMA unless every observed fallback/cache count is zero, "
            "FI_READ posts are nonzero, and completions match. Unavailable observations remain unknown. "
            "Hardware capability is separately enforced by the runtime require_device_read policy.", "",
            "| Case | Qualified | FI_READ posts | FI_READ completions | Reasons |",
            "|---|---|---:|---:|---|"])
        for row in controls:
            proof = row["read_path_qualification"]
            observed = proof["observed"]
            shown = lambda value: "—" if value is None else str(value)
            lines.append(f"| {row['case_id']} | {proof['qualified']} | {shown(observed['rma_posts'])} | "
                f"{shown(observed['rma_completions'])} | {'; '.join(proof['reasons']) or 'No observed fallback'} |")
    tier_rows = [row for row in results if "read_tier_qualification" in row]
    if tier_rows:
        lines.extend(["", "## Read-tier qualification", "",
            "Each baseline and sampled case remains a separate population. Native references request device tracing even when "
            "read profiling is off; do not infer observer-free overhead against untraced distributed controls. "
            "Device traces are device-wide, not attributed to individual calls or NAND service.", "",
            "| Case | Tier | Qualified | Reasons |", "|---|---|---|---|"])
        for row in tier_rows:
            proof = row["read_tier_qualification"]
            lines.append(f"| {row['case_id']} | {row['job']['read_tier']['name']} | {proof['qualified']} | "
                         f"{'; '.join(proof['reasons']) or 'Observed path conditions met'} |")
        lines.extend(["", "### Contended read-lane populations", "",
            "Measurement-boundary deltas are shown independently for each partition and lane; "
            "missing/reset lanes are unavailable, not zero.", "",
            "| Case | Partition | Lane | Message reads | Grant acquisitions | FI_READ posts | FI_READ completions |",
            "|---|---:|---:|---:|---:|---:|---:|"])
        for row in tier_rows:
            if "-c16-" not in row["job"]["profile"]:
                continue
            delta = (row.get("read_tier_sessions") or {}).get("measurement_deltas") or {}
            partitions = delta.get("partitions", {}) if delta.get("available") is True else {}
            if not partitions:
                lines.append(f"| {row['case_id']} | — | — | unavailable | unavailable | unavailable | unavailable |")
                continue
            for partition, group in sorted(partitions.items()):
                lanes = group.get("lanes", {}) if isinstance(group, dict) else {}
                if not lanes:
                    lines.append(f"| {row['case_id']} | {partition} | — | unavailable | unavailable | unavailable | unavailable |")
                for lane, item in sorted(lanes.items()):
                    counters = item.get("counters", {}) if item.get("available") is True else {}
                    values = [counters.get(name) for name in ("message_read_requests", "grant_acquisitions", "rma_posts", "rma_completions")]
                    shown = ["—" if value is None else str(value) for value in values]
                    lines.append(f"| {row['case_id']} | {partition} | {lane} | {' | '.join(shown)} |")
    (root / "comparison.md").write_text("\n".join(lines))
    return value


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="action", required=True)
    plan = commands.add_parser("plan")
    plan.add_argument("--spec", type=Path, default=Path(__file__).with_name("cloud-campaign.json"))
    plan.add_argument("--output", type=Path, required=True)
    plan.add_argument("--backends", help="comma-separated nonempty subset of tracked backend IDs")
    plan.add_argument("--mode", choices=("standard", "standard-with-live-nvmeof", "focused"))
    plan.add_argument("--selection", choices=FOCUSED_SELECTIONS, default="recommended")
    plan.add_argument("--write-profile-limit", type=int,
                      help="diagnostic-only 1KiB write cohort for native/Tidehunter; leaves normal plans unprofiled")
    plan.add_argument("--read-profile-limit", type=int,
                      help="diagnostic-only representative read cohorts for distributed Tidehunter")
    plan.add_argument("--write-timeline-limit", type=int,
                      help="independent Tidehunter write timeline cohorts; legacy profiler disabled")
    plan.add_argument("--valkey-profile-limit", type=int,
                      help="independent libvalkey scalar and batch diagnostic cohorts")
    summary = commands.add_parser("report")
    summary.add_argument("--root", type=Path, required=True)
    merge = commands.add_parser("merge-attempts")
    merge.add_argument("--attempt", type=Path, action="append", required=True)
    merge.add_argument("--expected", type=Path, required=True,
                       help="JSON list of the window's case IDs")
    merge.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    if args.action == "merge-attempts":
        expected = json.loads(args.expected.read_text())
        print(json.dumps(merge_attempts(args.attempt, args.output, expected), sort_keys=True))
        return 0
    if args.action == "plan":
        if args.mode == "focused":
            if args.backends is not None or any(value is not None for value in
                    (args.write_profile_limit, args.read_profile_limit, args.write_timeline_limit, args.valkey_profile_limit)):
                parser.error("focused mode does not admit backend or diagnostic overrides")
            jobs = make_focused_matrix(args.selection)
            value = {"schema_version": 1, "spec": {"mode": "focused", "selection": args.selection,
                                                     "direct_control_arm": True}, "jobs": jobs}
            local.dump(args.output, value)
            print(json.dumps({"planned_cases": len(jobs), "groups": focused_group_counts(args.selection),
                              "job_selection_semantics": "minimum campaign selection containing the job"}))
            return 0
        spec = json.loads(args.spec.read_text())
        mode = spec["mode"] = args.mode or spec.get("mode", "standard")
        if any(value is not None for value in (args.write_profile_limit, args.read_profile_limit,
                                                args.write_timeline_limit, args.valkey_profile_limit)):
            diagnostics = dict(spec.get("diagnostics", {}))
            if args.write_profile_limit is not None:
                diagnostics["write_profile_limit"] = args.write_profile_limit
            if args.read_profile_limit is not None:
                diagnostics["read_profile_limit"] = args.read_profile_limit
            if args.write_timeline_limit is not None:
                diagnostics["write_timeline_limit"] = args.write_timeline_limit
            if args.valkey_profile_limit is not None:
                diagnostics["valkey_profile_limit"] = args.valkey_profile_limit
            spec["diagnostics"] = diagnostics
        supported = set(BACKENDS) | PORTABLE_BACKENDS | (NVME_BACKENDS if mode == "standard-with-live-nvmeof" else set())
        configured = select_backends(None, spec.get("backends"), supported)
        if mode == "standard-with-live-nvmeof" and args.backends is not None:
            configured += sorted(NVME_BACKENDS - set(configured))
        spec["backends"] = select_backends(args.backends, configured, supported)
        value = {"schema_version": 1, "spec": spec, "jobs": make_matrix(spec)}
        local.dump(args.output, value)
        print(json.dumps({"planned_cases": len(value["jobs"]),
                          "hard_deadline_seconds": spec["hard_deadline_seconds"]}))
    else:
        value = report(args.root)
        print(json.dumps({key: value[key] for key in ("complete", "planned_cases", "completed_cases")}))
    return 0


if __name__ == "__main__":
    sys.exit(main())
