#!/usr/bin/env python3
"""Build and admit the fair-benchmark matrix (plan: FAIR-BENCHMARK-PLAN.md).

This module only builds the Q1-Q6 cell list and validates it. It does not run
anything: there is no launcher selection, no GO file and no fleet request. The
cloud profile is deliberately not launchable until the plan is approved and the
desktop rehearsal has passed.

Every distributed cell has one native twin built by the existing twin
conversion (`cloud_campaign._campaign_b_native`) from the same job, so the
matched fields stay identical by construction; only the documented backend
fields and the case identity differ.

Run: python3 fair_campaign.py --profile desktop --emit-configs DIR
     python3 fair_campaign.py --profile cloud --json OUT
"""
import argparse
import copy
import hashlib
import json
from pathlib import Path

import cloud_campaign

GIB = 1024 ** 3

# Matched contract: the native acknowledgement tier on both backends.
DURABILITY_TIER = "native"
GROUP = "FB"

# Value sizes of the plan: Sui index rows, objects, transactions, checkpoints.
VALUE_SIZES = (64, 512, 1024, 8192)
CONCURRENCY = (1, 4, 8, 16)
# Raw-sample row bound: every call is one samples.csv row of about 110 B and the
# analysis holds every row. The matrix states it so validation can refuse a
# cell whose hard ceiling alone would exceed it.
RAW_SAMPLE_ROWS = 24_000_000
# Cloud host of the plan: z4m-highmem-16, 128 GiB.
CLOUD_HOST_RAM_BYTES = 128 * GIB
# Cloud in-memory dataset: 4 GiB on both backends, with a key cap that keeps
# preload evidence inside the raw-sample budget.
CLOUD_IN_MEMORY_BYTES = 4 * GIB
CLOUD_IN_MEMORY_KEYS_MAX = 4_194_304
# Desktop rehearsal: the same shapes at small scale.
DESKTOP_IN_MEMORY_BYTES = 4 * GIB
DESKTOP_IN_MEMORY_KEYS_MAX = 262_144
# Q3 large datasets: 0.5x, 2x and 4x one cloud host's usable RAM.
LARGE_DATASET_FRACTIONS = (0.5, 2, 4)
# Q4 equal-resources variant (K3 style): 2 GiB aggregate page cache, a dataset
# of twice that RAM. The owner aggregate is split over the five owners.
Q4_TOTAL_CACHE_BYTES = 2 * GIB
Q4_OWNERS = 5
Q4_DATASET_BYTES = 2 * Q4_TOTAL_CACHE_BYTES
Q4_VALUE_SIZE = 1024
Q4_OWNER_PAGE_CACHE_BYTES = Q4_TOTAL_CACHE_BYTES // Q4_OWNERS
# Q2 offered-rate ladder. Every step offers a fixed rate for a fixed window; the
# ladder stops where rejection or the raw-sample budget is reached.
CLOUD_LADDER_RATES = (10_000, 20_000, 50_000, 100_000)
DESKTOP_LADDER_RATES = (1_000, 5_000, 20_000)
# Expected peak calls per second per (kind, value_size) class, used only to
# size the hard operation ceiling. A closed-loop cell states its call budget
# directly instead, so a fast backend cannot stretch its window.
CEILING_MARGIN = 3
LADDER_CEILING_MARGIN = 2
ASSUMED_PEAK_CALLS = {
    ("read", 64): 300_000,
    ("read", 512): 200_000,
    ("read", 1024): 168_000,
    ("read", 8192): 30_000,
    ("put", 64): 104_000,
    ("put", 512): 80_000,
    ("put", 1024): 60_000,
    ("put", 8192): 8_000,
    ("mixed", 64): 100_000,
    ("mixed", 512): 90_000,
    ("mixed", 1024): 80_000,
    ("mixed", 8192): 20_000,
    ("get_many", 64): 40_000,
    ("get_many", 512): 20_000,
    ("get_many", 1024): 7_400,
    ("get_many", 8192): 1_000,
    ("put_batch32", 1024): 5_000,
    ("put_batch256", 1024): 800,
}
CLOSED_LOOP_CALLS = 4_000_000
DESKTOP_CLOSED_LOOP_CALLS = 200_000
CLOSED_LOOP_WARMUP_OPERATIONS = 262_144
DESKTOP_CLOSED_LOOP_WARMUP_OPERATIONS = 32_768
REPLAY_REPETITIONS = 4_096
# The measured native replay ran 512 repetitions in 3.2 s (111k calls/s). The
# campaign's replay builder states 4096 repetitions and a 15 s minimum, so the
# desktop uses the same values and its native twin matches field for field.
DESKTOP_REPLAY_REPETITIONS = 4096
REPLAY_DIRECTORY = "sui-mainnet/fixture/manifest.json"

# Documented native-twin conversion (existing mechanism). `TWIN_DROPPED` fields
# have no native meaning; `TWIN_REPLACED` fields name the native backend itself.
TWIN_DROPPED = frozenset(cloud_campaign.CAMPAIGN_B_NATIVE_POP)
TWIN_REPLACED = {
    "backend": "native",
    "native_durability": "page_cache",
}
# The native WAL geometry is a matched field when the cell states one (the
# replay fixture needs the small geometry); otherwise the twin default applies.
TWIN_OPTIONAL = frozenset({"native_wal_geometry"})
# Identity and matrix markers are expected to differ between a cell and its twin.
TWIN_IDENTITY = frozenset({"case_id", "profile", "fair_role", "fair_twin_source"})

PROFILES = {
    "cloud": {
        "name": "cloud",
        "launchable": False,
        "repetitions": 3,
        "sealed_repetitions": 2,
        "owners": (1, 2, 5),
        "measurement_seconds": 0,
        "warmup_seconds": 0,
        "ladder_measurement_seconds": 60,
        "ladder_warmup_seconds": 30,
        "replay_depths": (1, 2, 4, 8),
        "replay_repetitions": REPLAY_REPETITIONS,
        "replay_seconds": 60,
        "in_memory_bytes": CLOUD_IN_MEMORY_BYTES,
        "in_memory_keys_max": CLOUD_IN_MEMORY_KEYS_MAX,
        "closed_loop_calls": CLOSED_LOOP_CALLS,
        "closed_loop_warmup": CLOSED_LOOP_WARMUP_OPERATIONS,
        "ladder_rates": CLOUD_LADDER_RATES,
        "windows": {
            "default": None,
            "q4_memory_matched": {
                "apply": True,
                "dirty_bytes": 256 * 1024 * 1024,
                "dirty_background_bytes": 64 * 1024 * 1024,
                "owner_page_cache_bytes": Q4_OWNER_PAGE_CACHE_BYTES,
                "coordinator_page_cache_bytes": None,
                "twin_page_cache_bytes": Q4_TOTAL_CACHE_BYTES,
            },
        },
    },
    "desktop": {
        "name": "desktop",
        "launchable": False,
        "repetitions": 1,
        "sealed_repetitions": 1,
        "owners": (1, 2),
        "measurement_seconds": 0,
        "warmup_seconds": 0,
        "ladder_measurement_seconds": 10,
        "ladder_warmup_seconds": 2,
        "replay_depths": (1, 4),
        "replay_repetitions": DESKTOP_REPLAY_REPETITIONS,
        "replay_seconds": 15,
        "in_memory_bytes": DESKTOP_IN_MEMORY_BYTES,
        "in_memory_keys_max": DESKTOP_IN_MEMORY_KEYS_MAX,
        "closed_loop_calls": DESKTOP_CLOSED_LOOP_CALLS,
        "closed_loop_warmup": DESKTOP_CLOSED_LOOP_WARMUP_OPERATIONS,
        "ladder_rates": DESKTOP_LADDER_RATES,
        "windows": {"default": None},
        # A distributed replay config carries the live NVMe-oF external remote
        # configuration the campaign controller prepares; it cannot be emitted
        # as a standalone file (`--emit-configs` records it as not emitted).
        "desktop_replay_scope": "distributed and native: the rehearsal route "
                                "prepares the live NVMe-oF remote configuration",
    },
}

# Q1 operation set: the plan's read distributions, put-new, 50/50 and get_many.
Q1_MIXES = (
    ("read-uniform", {"distribution": "uniform",
                      "mix": cloud_campaign.mix(read=100)}),
    ("read-zipf99", {"distribution": {"zipf": {"exponent": 0.99}},
                     "mix": cloud_campaign.mix(read=100)}),
    ("put-new", {"distribution": "uniform",
                 "mix": cloud_campaign.mix(put=100), "put_key_policy": "new"}),
    ("mixed-50-50", {"distribution": "uniform",
                     "mix": cloud_campaign.mix(read=50, put=50)}),
    ("get-many-32", {"distribution": "uniform",
                     "mix": cloud_campaign.mix(get_many=100), "batch_size": 32}),
)
BATCH_SIZES = (32, 256)


def profile_for(name):
    if name not in PROFILES:
        raise ValueError("unknown fair profile: " + str(name))
    return PROFILES[name]


def in_memory_keys(profile, value_size):
    """Matched in-memory dataset keys: 4 GiB, capped by value size and rows."""
    keys = min(profile["in_memory_bytes"] // value_size,
               profile["in_memory_keys_max"])
    if keys <= 0:
        raise ValueError("in-memory dataset bound leaves no keys")
    return keys


def assumed_peak(kind, value_size):
    return ASSUMED_PEAK_CALLS.get((kind, value_size), 100_000)


def closed_loop_calls(profile):
    return profile["closed_loop_calls"]


def closed_loop_warmup(profile):
    return profile["closed_loop_warmup"]


def _base(backend, owners):
    """One minimal job, cloned from the reviewed campaign-B source shape."""
    return {
        "backend": backend,
        "owner_count": owners,
        "durability_tier": DURABILITY_TIER,
        "history_persistence": "wal_replay",
        "concurrency": 1,
        "keys": 4096,
        "value_size": 1024,
        "distribution": "uniform",
        "mix": cloud_campaign.mix(read=100),
        "batch_size": 32,
        "offered_ops_per_second": None,
        "warmup_operations": 0,
        "measurement_operations": 1,
        "repeat": 0,
        "device_counters": True,
        "thread_cpu_sampling": True,
    }


def _cell(jobs, profile, question, label, *, owners, backend, shape, repeat=0,
          seconds=0, warmup_seconds=0, sealed=None, members=1):
    job = _base(backend, owners)
    job.update(copy.deepcopy(shape))
    job["offered_ops_per_second"] = shape.get("offered_ops_per_second")
    if job["offered_ops_per_second"] is None:
        job["caller_dispatch"] = True
        job["client_shards"] = job["concurrency"]
    else:
        job["client_shards"] = 1
    if sealed is not None:
        # A sealed image has no in-process preload; its measured call budget
        # stays the same bound so a cell cannot outgrow the evidence.
        job["dataset_kind"] = "sealed_image"
        job["prepared_image"] = sealed
        job["warmup_operations"] = 0
        job["measurement_operations"] = closed_loop_calls(profile)
    else:
        job["dataset_kind"] = "in_memory"
        # `members` is the member operations one call carries: a put_batch call
        # carries its batch, so the call budget divides by it and the total
        # written work stays matched across widths.
        job["warmup_operations"] = max(1, closed_loop_warmup(profile) // members)
        job["measurement_operations"] = max(1, closed_loop_calls(profile) // members)
    # A count-bound cell states no wall-clock window: the campaign builder
    # refuses an explicit zero, and a stray zero would also defeat the
    # time-bound warm-up admission.
    job["measurement_seconds"] = seconds or None
    job["warmup_seconds"] = warmup_seconds or None
    job["fair_question"] = question
    job["fair_label"] = label
    job["fair_role"] = "source"
    return cloud_campaign._clone_job(
        jobs, "fair_benchmark", job, GROUP,
        case_label=f"{question}-{label}",
        profile=f"{GROUP}-{question}-{label}-{backend}-r{repeat}",
        repeat=repeat)


def _twin(jobs, source):
    """Native twin of one cell, through the existing twin mechanism."""
    twin = cloud_campaign._campaign_b_native(source)
    twin["native_wal_geometry"] = source.get("native_wal_geometry", "native_default")
    twin["fair_role"] = "native_twin"
    twin["fair_twin_source"] = source["case_id"]
    return cloud_campaign._clone_job(
        jobs, "fair_benchmark", twin, GROUP,
        case_label=f"{source['fair_question']}-{source['fair_label']}-native",
        profile=f"{GROUP}-{source['fair_question']}-{source['fair_label']}-native-r{source['repeat']}",
        repeat=source["repeat"])


def _paired(jobs, sources):
    """Append the native twin of every source cell."""
    for source in sources:
        _twin(jobs, source)


def q1_jobs(profile):
    """Q1 service cost: closed-loop points from c1 to c16, in-memory dataset."""
    jobs = []
    for value_size in VALUE_SIZES:
        keys = in_memory_keys(profile, value_size)
        for mix_name, mix in Q1_MIXES:
            for concurrency in CONCURRENCY:
                label = f"{mix_name}-s{value_size}-c{concurrency}"
                shape = {
                    "keys": keys,
                    "value_size": value_size,
                    "concurrency": concurrency,
                    **copy.deepcopy(mix),
                }
                for repeat in range(profile["repetitions"]):
                    sources = []
                    for owners in (profile["owners"] if concurrency in (1, 8)
                                   else (profile["owners"][0],)):
                        source = _cell(
                            jobs, profile, "q1", f"{label}-o{owners}",
                            owners=owners, backend=distributed_backend(profile),
                            shape=shape, repeat=repeat)
                        sources.append(source)
                    _paired(jobs, sources)
    return jobs


def distributed_backend(profile):
    """Distributed route of one profile: the leased live NVMe-oF fleet or the
    local trusted-TCP fixture."""
    return "tidehunter" if profile["name"] == "desktop" else "tidehunter_nvme_rdma"


def q2_jobs(profile):
    """Q2 capacity: a time-bound open-loop offered-rate ladder per system."""
    jobs = []
    seconds = profile["ladder_measurement_seconds"]
    warmup_seconds = profile["ladder_warmup_seconds"]
    shapes = (
        ("read-1k", "read", 1024,
         {"distribution": "uniform", "mix": cloud_campaign.mix(read=100)}),
        ("put-new-64", "put", 64,
         {"distribution": "uniform", "mix": cloud_campaign.mix(put=100),
          "put_key_policy": "new"}),
    )
    for name, kind, value_size, mix in shapes:
        keys = in_memory_keys(profile, value_size)
        for rate in profile["ladder_rates"]:
            for owners in (profile["owners"] if name == "read-1k" else (1,)):
                label = f"{name}-{int(rate)}-o{owners}"
                shape = {
                    "keys": keys,
                    "value_size": value_size,
                    "concurrency": 8,
                    "offered_ops_per_second": float(rate),
                    **copy.deepcopy(mix),
                }
                source = _cell(
                    jobs, profile, "q2", label, owners=owners,
                    backend=distributed_backend(profile), shape=shape,
                    seconds=seconds, warmup_seconds=warmup_seconds)
                source["measurement_operations"] = ladder_ceiling(rate, seconds)
                source["warmup_operations"] = ladder_ceiling(rate, warmup_seconds)
                _twin(jobs, source)
    return jobs


def ladder_ceiling(rate, seconds):
    """Hard ceiling above one ladder step's offered calls (H1 admits it)."""
    if seconds <= 0:
        return 0
    return int(rate * seconds * LADDER_CEILING_MARGIN)


def q3_jobs(profile):
    """Q3 scale-out: datasets larger than one host, distributed owners 1/2/5."""
    if profile["name"] == "desktop":
        return []  # sealed large-dataset images are a cloud-only cell family
    jobs = []
    value_size = 1024
    for fraction in LARGE_DATASET_FRACTIONS:
        dataset_bytes = int(CLOUD_HOST_RAM_BYTES * fraction)
        keys = dataset_bytes // value_size
        label = f"read-1k-{str(fraction).replace('.', '_')}xram"
        shape = {
            "keys": keys,
            "value_size": value_size,
            "concurrency": 8,
            "distribution": "uniform",
            "mix": cloud_campaign.mix(read=100),
        }
        for owners in profile["owners"]:
            for concurrency in (1, 8):
                closed = copy.deepcopy(shape)
                closed["concurrency"] = concurrency
                sealed = {"source": f"fair-q3-{label}-o{owners}-c{concurrency}",
                          "reuse": "one reopen; open time and memory recorded separately"}
                source = _cell(
                    jobs, profile, "q3",
                    f"{label}-c{concurrency}-o{owners}", owners=owners,
                    backend=distributed_backend(profile), shape=closed,
                    sealed=sealed)
                _twin(jobs, source)
        # One representative open-loop step per large dataset.
        rate = profile["ladder_rates"][-1]
        shape_open = copy.deepcopy(shape)
        shape_open["offered_ops_per_second"] = float(rate)
        source = _cell(
            jobs, profile, "q3", f"{label}-{int(rate)}-o5", owners=5,
            backend=distributed_backend(profile), shape=shape_open,
            seconds=profile["ladder_measurement_seconds"],
            warmup_seconds=profile["ladder_warmup_seconds"],
            sealed={"source": f"fair-q3-{label}-open"})
        source["measurement_operations"] = ladder_ceiling(
            rate, profile["ladder_measurement_seconds"])
        source["warmup_operations"] = ladder_ceiling(
            rate, profile["ladder_warmup_seconds"])
        _twin(jobs, source)
    return jobs


def q4_jobs(profile):
    """Q4 equal resources: the same total page cache, twice that dataset."""
    if profile["name"] == "desktop":
        return []  # the desktop cannot apply the host page-cache caps
    jobs = []
    keys = Q4_DATASET_BYTES // Q4_VALUE_SIZE
    for concurrency in (1, 8):
        shape = {
            "keys": keys,
            "value_size": Q4_VALUE_SIZE,
            "concurrency": concurrency,
            "distribution": "uniform",
            "mix": cloud_campaign.mix(read=100),
        }
        source = _cell(
            jobs, profile, "q4", f"read-1k-c{concurrency}-o{Q4_OWNERS}",
            owners=Q4_OWNERS, backend=distributed_backend(profile),
            shape=shape)
        source["window"] = "q4_memory_matched"
        _twin(jobs, source)
    return jobs


def q5_jobs(profile):
    """Q5 write shape: one checkpoint output as a complete batch."""
    jobs = []
    keys = in_memory_keys(profile, 1024)
    for batch_size in BATCH_SIZES:
        for concurrency in CONCURRENCY:
            label = f"put-batch{batch_size}-c{concurrency}"
            shape = {
                "keys": keys,
                "value_size": 1024,
                "concurrency": concurrency,
                "batch_size": batch_size,
                "distribution": "uniform",
                "mix": cloud_campaign.mix(put_batch=100),
                # The owner's complete-batch admission defaults to 32
                # operations; a wider put_batch must raise the prepared owner
                # and coordinator limit or the case is refused at admission.
                "batch_limits": {
                    "max_operations": batch_size,
                    "max_encoded_bytes": max(3 * 1024**2,
                                             (1024 + 64) * batch_size + 4096)},
            }
            source = _cell(
                jobs, profile, "q5", label, owners=profile["owners"][0],
                backend=distributed_backend(profile), shape=shape,
                members=batch_size)
            _twin(jobs, source)
    return jobs


def q6_jobs(profile):
    """Q6 application: the hash-pinned Sui mainnet checkpoint replay."""
    jobs = []
    for depth in profile["replay_depths"]:
        owners_list = (1,) if profile["name"] == "desktop" else profile["owners"]
        for owners in owners_list:
            label = f"replay-k{depth}-o{owners}"
            backend = distributed_backend(profile)
            job = _base(backend, owners)
            job["case_kind"] = "mainnet_replay"
            # The replay fixture is tiny; the small native geometry keeps its
            # WAL files bounded on a laptop and in the cloud twin.
            job["native_wal_geometry"] = "small"
            job["checkpoint_pipeline_depth"] = depth
            # One caller keeps the twin conversion's client_shards at 1,
            # which is the replay's only admitted caller shape.
            job["concurrency"] = 1
            job["caller_dispatch"] = True
            job["client_shards"] = 1
            job["measurement_operations"] = 1
            job["warmup_operations"] = 0
            job["measurement_seconds"] = 0
            job["warmup_seconds"] = 0
            # The campaign's replay job schema (cloud `_clone_write_engine_replay`)
            # names the population and the minimum window on the job itself.
            job["repetitions"] = profile["replay_repetitions"]
            job["minimum_measurement_seconds"] = profile["replay_seconds"]
            job["replay_node_db_id"] = 0
            # The controller sizes the owner lifetime from this bound on a
            # replay cell (cloud `_clone_write_engine_replay` states it).
            job["measurement_sizing"] = {"case_deadline_seconds": 600}
            job["fair_question"] = "q6"
            job["fair_label"] = label
            job["fair_role"] = "source"
            cloned = cloud_campaign._clone_job(
                jobs, "fair_benchmark", job, GROUP,
                case_label=f"q6-{label}",
                profile=f"{GROUP}-q6-{label}-{backend}",
                repeat=0)
            if backend != "native":
                _twin(jobs, cloned)
    return jobs


def matrix(profile_name):
    """The exact cell list of one profile, sources and native twins."""
    profile = profile_for(profile_name)
    jobs = []
    for builder in (q1_jobs, q2_jobs, q3_jobs, q4_jobs, q5_jobs, q6_jobs):
        jobs.extend(builder(profile))
    return jobs


def validate_matrix(profile_name, jobs=None):
    """Admit the matrix shape; refuse a cell the plan or the harness cannot run."""
    profile = profile_for(profile_name)
    jobs = matrix(profile_name) if jobs is None else jobs
    if not jobs:
        raise ValueError("fair matrix is empty")
    ids = [job["case_id"] for job in jobs]
    if len(ids) != len(set(ids)):
        raise ValueError("duplicate fair case ID")
    for job in jobs:
        _validate_cell(profile, job)
    _validate_twins(jobs)
    _validate_profile(profile, jobs)
    return {"profile": profile_name, "launchable": False, "cells": len(jobs)}


def cell_rows(job):
    """Rows one cell can write: a sealed image has no preload rows."""
    preload = 0 if job.get("dataset_kind") == "sealed_image" else job.get("keys", 0)
    return (preload + job.get("warmup_operations", 0)
            + job.get("measurement_operations", 0))


def _validate_cell(profile, job):
    if job.get("fair_question") not in ("q1", "q2", "q3", "q4", "q5", "q6"):
        raise ValueError("fair cell lacks a plan question")
    if job.get("backend") not in ("tidehunter_nvme_rdma", "tidehunter", "native"):
        raise ValueError("fair cell backend is outside the plan")
    if job["value_size"] not in VALUE_SIZES:
        raise ValueError("fair cell value size is outside the plan")
    if type(job["concurrency"]) is not int or job["concurrency"] < 1:
        raise ValueError("fair cell concurrency must be positive")
    mix = job.get("mix") or {}
    if sum(mix.values()) <= 0:
        raise ValueError("fair cell mix is empty")
    if job.get("case_kind") == "mainnet_replay":
        if job.get("checkpoint_pipeline_depth") not in profile["replay_depths"]:
            raise ValueError("replay depth is outside the profile")
        if job.get("owner_count", profile["owners"][0]) not in profile["owners"]:
            raise ValueError("replay owner count is outside the profile")
        return
    seconds = job.get("measurement_seconds", 0)
    warmup_seconds = job.get("warmup_seconds", 0)
    rate = job.get("offered_ops_per_second")
    if seconds and seconds not in (profile["ladder_measurement_seconds"],):
        raise ValueError("timed fair cell differs from the profile window")
    if warmup_seconds and warmup_seconds not in (profile["ladder_warmup_seconds"],):
        raise ValueError("timed fair cell warm-up differs from the profile")
    if seconds and not rate:
        raise ValueError("a time-bound cell must offer an open-loop rate")
    if rate and not seconds:
        raise ValueError("an open-loop rate requires a time-bound window")
    if warmup_seconds and job["warmup_operations"] <= 0:
        raise ValueError("a warm-up window needs an operation ceiling")
    if rate and seconds and job["measurement_operations"] <= rate * seconds:
        raise ValueError("open-loop ceiling does not cover the window")
    if rate and warmup_seconds and job["warmup_operations"] <= rate * warmup_seconds:
        raise ValueError("open-loop warm-up ceiling does not cover the window")
    if job["measurement_operations"] <= 0:
        raise ValueError("fair cell needs a positive measurement ceiling")
    dataset_bytes = job["keys"] * job["value_size"]
    if profile["name"] == "desktop":
        if job.get("dataset_kind") != "in_memory":
            raise ValueError("the desktop profile rehearses in-memory datasets only")
        if dataset_bytes > profile["in_memory_bytes"]:
            raise ValueError("desktop dataset exceeds its 4 GiB bound")
        if job.get("owner_count", profile["owners"][0]) not in profile["owners"]:
            raise ValueError("desktop owner count is outside the profile")
        if job["repeat"] != 0:
            raise ValueError("the desktop profile has one repetition")
    else:
        if job.get("owner_count", profile["owners"][0]) not in profile["owners"]:
            raise ValueError("cloud owner count is outside the plan")
        if job.get("dataset_kind") == "sealed_image" and "prepared_image" not in job:
            raise ValueError("a sealed dataset needs an image identity")
        if job.get("dataset_kind") not in ("in_memory", "sealed_image"):
            raise ValueError("cloud cell dataset kind is outside the plan")
    if job.get("caller_dispatch") and not job.get("client_shards"):
        raise ValueError("caller dispatch needs explicit client shards")
    if job.get("put_key_policy") == "new" and mix.get("put", 0) + mix.get("put_batch", 0) == 0:
        raise ValueError("put_key_policy=new without puts")
    if mix.get("put_batch"):
        limits = job.get("batch_limits")
        if (not isinstance(limits, dict)
                or limits.get("max_operations", 0) < job.get("batch_size", 32)
                or limits.get("max_encoded_bytes", 0) <= 0):
            raise ValueError("a put_batch cell must admit its batch in the owner limits")


def _validate_twins(jobs):
    by_id = {job["case_id"]: job for job in jobs}
    sources = [job for job in jobs if job.get("fair_role") == "source"]
    twins = [job for job in jobs if job.get("fair_role") == "native_twin"]
    twin_sources = {job["fair_twin_source"] for job in twins}
    if len(twins) != len(twin_sources):
        raise ValueError("duplicate native twin")
    # A distributed cell has exactly one native twin; a native cell is itself
    # the single-host comparison and needs none.
    expected = {job["case_id"] for job in sources if job["backend"] != "native"}
    if twin_sources != expected:
        raise ValueError("every distributed fair cell needs exactly one native twin")
    for twin in twins:
        source = by_id.get(twin["fair_twin_source"])
        if source is None:
            raise ValueError("native twin names an unknown source cell")
        _admit_twin_equality(source, twin)


def _admit_twin_equality(source, twin):
    """Twins differ only in the documented backend and identity fields."""
    for field, value in TWIN_REPLACED.items():
        if twin.get(field) != value:
            raise ValueError("native twin does not name the native backend")
    for field in TWIN_DROPPED:
        if field in twin:
            raise ValueError(f"native twin kept a distributed-only field: {field}")
    for field in source:
        if field in TWIN_DROPPED or field in TWIN_REPLACED or field in TWIN_IDENTITY:
            continue
        if twin.get(field) != source[field]:
            raise ValueError(f"native twin differs in a matched field: {field}")
    extra = set(twin) - set(source) - set(TWIN_REPLACED) - TWIN_IDENTITY - TWIN_OPTIONAL
    if extra:
        raise ValueError("native twin added fields: " + ", ".join(sorted(extra)))
    if (twin["fair_question"] != source["fair_question"]
            or twin["fair_label"] != source["fair_label"]):
        raise ValueError("native twin changes its plan identity")


def _validate_profile(profile, jobs):
    if profile["launchable"] is not False:
        raise ValueError("the cloud fair profile is not launchable yet")
    questions = {job["fair_question"] for job in jobs}
    expected = {"q1", "q2", "q5", "q6"}
    if profile["name"] == "cloud":
        expected |= {"q3", "q4"}
    if not expected <= questions:
        raise ValueError("fair matrix is missing a plan question")
    if profile["name"] == "desktop":
        if any(job["keys"] * job["value_size"] > DESKTOP_IN_MEMORY_BYTES
               for job in jobs if job.get("case_kind") != "mainnet_replay"):
            raise ValueError("desktop matrix exceeds its dataset bound")
        owners = {job["owner_count"] for job in jobs if "owner_count" in job}
        if owners - set(profile["owners"]):
            raise ValueError("desktop matrix owner count is outside the profile")

    rows = {job["case_id"]: cell_rows(job) for job in jobs}
    if max(rows.values()) > RAW_SAMPLE_ROWS:
        raise ValueError("fair cell exceeds the raw-sample row budget")


def replay_fixture():
    fixture = Path(__file__).resolve().parents[1] / REPLAY_DIRECTORY
    if not fixture.is_file():
        raise ValueError("Sui mainnet replay fixture is missing")
    return fixture


def backend_options(job, case_root):
    """Backend options of a desktop cell; the cloud fleet prepares its own."""
    case_root = Path(case_root)
    if job["backend"] == "native":
        return {"path": str(case_root / "database"),
                "key_count": job["keys"],
                "durability": "page_cache",
                "native_wal_geometry": job.get("native_wal_geometry", "native_default"),
                "value_cache_size": 0}
    if job["backend"] == "tidehunter":
        return {"transport": {"kind": "tcp-trusted"},
                "path": str(case_root / "database"),
                "owners": job["owner_count"],
                "key_count": job["keys"],
                "durability_tier": DURABILITY_TIER,
                "max_batches_per_partition": 300,
                "local_geometry": {"fragment_bytes": 4 * 1024 * 1024,
                                   "wal_file_bytes": 128 * 1024 * 1024},
                "batch_limits": {"max_operations": 300,
                                 "max_encoded_bytes": 4 * 1024 * 1024}}
    raise ValueError("desktop config emission admits native and local tidehunter only")


def synthetic_run_config(job, case_root):
    """kv-research RunConfig of one synthetic fair cell."""
    case_root = Path(case_root)
    seconds = job.get("measurement_seconds") or 0
    warmup_seconds = job.get("warmup_seconds") or 0
    offered = job.get("offered_ops_per_second")
    keys = job["keys"]
    warmup = job["warmup_operations"]
    measurement = job["measurement_operations"]
    maximum = keys + warmup + measurement + 4096
    config = {
        "schema_version": 1,
        "case_id": job["case_id"],
        "seed": 1775 + job["repeat"],
        "namespace": "fair-" + hashlib.blake2b(
            job["case_id"].encode(), digest_size=12).hexdigest(),
        "backend": {"kind": job["backend"], "options": backend_options(job, case_root)},
        "dataset": {"keys": keys, "value_size": job["value_size"], "entropy": 1.0},
        "workload": {"kind": "synthetic",
                     "distribution": job["distribution"],
                     "mix": job["mix"],
                     "batch_size": job.get("batch_size", 32)},
        "execution": {"mode": "open_loop" if offered else "closed_loop",
                      "concurrency": job["concurrency"],
                      "client_shards": job.get("client_shards", 1),
                      "queue_capacity": max(128, job["concurrency"]),
                      "request_timeout_ms": 10_000,
                      "offered_ops_per_second": offered},
        "phases": {"preload": True,
                   "warmup_operations": warmup,
                   "aging_operations": 0,
                   "measurement_operations": measurement},
        "measurement_gate": {"ready_file": str(case_root / "measurement.ready"),
                             "release_file": str(case_root / "measurement.release"),
                             "timeout_seconds": 240},
        "measurement_completion_gate": {
            "ready_file": str(case_root / "measurement.complete"),
            "release_file": str(case_root / "measurement.observed"),
            "timeout_seconds": 240},
        "limits": {"max_keys": maximum,
                   "max_bytes": max(16 * GIB, keys * job["value_size"] * 2),
                   "max_operations": maximum,
                   "deadline_seconds": 1800,
                   "shutdown_grace_seconds": 20},
    }
    if seconds:
        config["phases"]["measurement_seconds"] = seconds
    if warmup_seconds:
        config["phases"]["warmup_seconds"] = warmup_seconds
    if job.get("caller_dispatch"):
        config["execution"]["caller_dispatch"] = True
    if job.get("put_key_policy"):
        config["workload"]["put_key_policy"] = job["put_key_policy"]
    if job.get("batch_size") and job["mix"].get("put_batch"):
        config["workload"]["batch_size"] = job["batch_size"]
    return config


def replay_run_config(job, case_root, source_revision=None):
    """kv-research ReplayConfig of one native Sui replay cell.

    The limits and the repetitions match `cloud_campaign.make_run_config`'s
    replay branch, so a distributed replay cell and this native twin differ
    only in the documented backend fields.
    """
    if job["backend"] != "native":
        raise ValueError("a distributed replay is prepared by the campaign controller")
    case_root = Path(case_root)
    fixture = replay_fixture()
    config = {
        "schema_version": 1,
        "case_id": job["case_id"],
        "workload": {"kind": "sui_mainnet_replay",
                     "manifest_path": str(fixture),
                     "manifest_sha256": hashlib.sha256(fixture.read_bytes()).hexdigest(),
                     "node_databases": [0],
                     "repetitions": job["repetitions"],
                     "minimum_measurement_seconds": job["minimum_measurement_seconds"],
                     "checkpoint_pipeline_depth": job["checkpoint_pipeline_depth"]},
        "execution": {"mode": "closed_loop",
                      "concurrency": job["concurrency"],
                      "client_shards": 1,
                      "queue_capacity": 128,
                      "request_timeout_ms": 10_000,
                      "offered_ops_per_second": None},
        "limits": {"max_keys": 8_000_000,
                   "max_bytes": 16 * GIB,
                   "max_operations": 8_000_000,
                   "deadline_seconds": max(600, 300),
                   "shutdown_grace_seconds": 20},
    }
    config["backend"] = {"kind": "native",
                         "options": backend_options(job, case_root)}
    if source_revision is not None:
        config["source_revision"] = source_revision
    return config


def emit_desktop_configs(directory):
    """Write one config.json per desktop cell into a fresh directory.

    The caller validates them with `kv-research --validate-config`; this module
    never starts a run.
    """
    directory = Path(directory).resolve()
    directory.mkdir(parents=True, exist_ok=False)
    cells = []
    for job in matrix("desktop"):
        case_root = directory / job["case_id"]
        case_root.mkdir(parents=True, exist_ok=False)
        if job.get("case_kind") == "mainnet_replay" and job["backend"] != "native":
            # The controller prepares the live owner targets; there is no
            # standalone config file to validate here.
            cells.append({"case_id": job["case_id"],
                          "question": job["fair_question"],
                          "backend": job["backend"],
                          "dataset_bytes": job["keys"] * job["value_size"],
                          "config": None,
                          "reason": "prepared by the campaign controller"})
            case_root.rmdir()
            continue
        config = (replay_run_config(job, case_root)
                  if job.get("case_kind") == "mainnet_replay"
                  else synthetic_run_config(job, case_root))
        path = case_root / "config.json"
        path.write_text(json.dumps(config, indent=1, sort_keys=True) + "\n")
        cells.append({"case_id": job["case_id"],
                      "question": job["fair_question"],
                      "backend": config["backend"]["kind"],
                      "dataset_bytes": job["keys"] * job["value_size"],
                      "config": str(path)})
    (directory / "matrix.json").write_text(json.dumps(
        {"profile": "desktop", "launchable": False, "cells": cells},
        indent=1, sort_keys=True) + "\n")
    return cells


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--profile", choices=sorted(PROFILES), default="desktop")
    parser.add_argument("--json", type=Path, help="write the admitted matrix here")
    parser.add_argument("--emit-configs", type=Path, metavar="FRESH_DIR",
                        help="write one config.json per desktop cell")
    args = parser.parse_args(argv)
    summary = validate_matrix(args.profile)
    jobs = matrix(args.profile)
    if args.json is not None:
        args.json.write_text(json.dumps(
            {"summary": summary, "jobs": jobs}, indent=1, sort_keys=True) + "\n")
    if args.emit_configs is not None:
        if args.profile != "desktop":
            parser.error("--emit-configs admits the desktop profile only")
        cells = emit_desktop_configs(args.emit_configs)
        summary["config_cells"] = len(cells)
    print(json.dumps(summary, sort_keys=True))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
