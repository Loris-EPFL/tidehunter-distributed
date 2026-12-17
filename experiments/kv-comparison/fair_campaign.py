#!/usr/bin/env python3
"""Build and admit the fair-benchmark matrix (plan: FAIR-BENCHMARK-PLAN.md).

This module builds the Q1-Q6 cell list, validates it, and prices the cloud
fleets through the one existing campaign route (a dry run only; it never
allocates). The cloud profile is launchable only as a set of fleet windows
that `manual_campaign.run` admits; `plan` prints them with their order, cells
and money.

Every distributed cell has one native twin built by the existing twin
conversion (`cloud_campaign._campaign_b_native`) from the same job, so the
matched fields stay identical by construction; only the documented backend
fields and the case identity differ.

Run: python3 fair_campaign.py --profile desktop --emit-configs DIR
     python3 fair_campaign.py --profile cloud --json OUT
"""
import argparse
import copy
import functools
import hashlib
import json
import math
import os
import shutil
from pathlib import Path
import subprocess
import sys
import tempfile

import cloud_campaign
import replay_review

# The cloud plan quotes through the route's own budget and price code.
sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "gcp-rdma"))

GIB = 1024 ** 3

# Matched contract: the native acknowledgement tier on both backends.
DURABILITY_TIER = "native"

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
# Next window (profile `next`): the capacity ladder must reach above both
# engines' measured ceiling, so the generator must not be the limit. Eight
# client shards of two callers each offer up to 800k calls/s. The run config
# splits the total admission bound by shard, so 1024 keeps 128 per shard, the
# same bound the earlier one-shard ladder used.
NEXT_LADDER_READ_RATES = (400_000, 800_000)
NEXT_LADDER_PUT_RATES = (400_000, 800_000)
NEXT_LADDER_CONCURRENCY = 16
NEXT_LADDER_CLIENT_SHARDS = 8
NEXT_LADDER_QUEUE_CAPACITY = NEXT_LADDER_CLIENT_SHARDS * 128
NEXT_LADDER_CEILING_MARGIN = 1.25
# A 10 s window and a 3 s warm-up keep the 800k rung inside the 24M
# raw-sample bound with the 4 GiB dataset: 4.19M preload rows + 3.75M warm-up
# ceiling + 10M window = 17.9M. The rung still offers 8M calls.
NEXT_LADDER_SECONDS = 10
NEXT_LADDER_WARMUP_SECONDS = 3
NEXT_IN_MEMORY_KEYS_MAX = 4_194_304
NEXT_SCALING_CONCURRENCY = (8, 36)
NEXT_PUBLICATION_CONCURRENCY = (36,)
NEXT_POLL_CONCURRENCY = (1,)
NEXT_POLL_QUEUES = 2
# The get_many lane arm: one I/O queue and four lanes, polled against
# interrupt-driven, so the lane ring's IOPOLL effect is isolated.
NEXT_GET_MANY_POLL_QUEUES = 4
# The small overnight diagnostic window `diag1`: one repetition, every fix
# measured once. It runs on one 2-host distributed fleet and one 1-host native
# fleet, with a USD 35 ceiling including requalification.
DIAG_KERNEL_CASE_KINDS = ("nvmeof_floor", "nvmeof_stage_trace")
DIAG_POLL_QUEUES = 4
DIAG_POLL_MIXES = ("read-uniform", "put-new", "get-many-32")
DIAG_POLL_CONCURRENCY = (1, 16)
DIAG_FLOOR_POLL = (0, 4)
# The poll-0 controls that receive the hand-off spin arm (PR #318).
DIAG_SPIN_TARGETS = {("put-new", 1), ("put-new", 16), ("read-uniform", 1)}
DIAG_TRACE_POLL = (0, 4)
# The whole next window runs with a 24 GiB process cap on both sides. The
# 16 GiB default produced the measured artifacts (1-owner reads at the lease
# bound, native 8 KiB put peak 15.26 GiB); every process of every fleet takes
# the same cap, so the comparison stays equal.
NEXT_MEMORY_MIB = 24 * 1024
NEXT_MEMORY_SIZES = (64, 512, 1024, 8192)
NEXT_MEMORY_PACK_SIZES = (64, 1024)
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
# desktop uses the same values and its native twin matches field for field. The
# cloud profile states its own 60 s window; the cell carries both values into
# the controller's replay builder.
DESKTOP_REPLAY_REPETITIONS = 4096
# Cloud launch route. Every fleet is one `manual_campaign.run` window on the
# reviewed z4m-highmem-16 SKU (one local SSD); the dry run prices each window
# from `budget.json`. The route admits at most six hours per window, so a fleet
# whose cells need more is split into consecutive windows of the same layout.
CLOUD_MACHINE = "z4m-highmem-16"
CLOUD_LOCAL_SSDS = 1
CLOUD_LOCAL_SSD_GIB = 14_000
WINDOW_MAX_SECONDS = 5 * 3600
WINDOW_TARGET_SECONDS = 4 * 3600
WINDOW_MIN_HOURS = 2
WINDOW_MAX_HOURS = 6
EXPORT_RESERVE_SECONDS = 900
# A running fair window may be extended by an operator up to this configured
# allowance. The fleet lifetime covers reservation + allowance up front; the
# controller's real deadline is a local deadline file that `op-window.sh
# extend` advances after re-running the budget gate at the measured spend.
MAX_EXTENSION_SECONDS = 1800
# Modeled export time of one window. Each case row is bound at case end, the
# archive keeps only what the per-cell checkpoints do not already hold, so an
# export is proportional to the case count and the remaining upload is small.
EXPORT_BASE_SECONDS = 300
EXPORT_CELL_SECONDS = 2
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
TWIN_OPTIONAL = frozenset({"native_wal_geometry", "native_wal_sampling"})
# A native replay does the same 4096 repetitions as its leased twin but
# finishes the measurement window in less wall-clock time, so its minimum
# duration gate is lower. Measured k1-o1 native: 19.417 s for 4096 checkpoints
# (out13/05 controller archive, result/summary.json
# phase_counts.profile.measurement_elapsed_seconds). The gate is 5 s: at most
# half the measured duration (9.708 s), at the reviewed floor, and depth 1 is
# the fastest pipeline. This is the one documented twin deviation: the
# repetitions, trace, depth and every workload field stay identical.
NATIVE_REPLAY_MINIMUM_SECONDS = 5
# Concurrent-get replay cells finish the 4,096 checkpoints well inside the
# campaign's 60 s window (36.5 s measured on q6-replay-k1-c8-o1). The gate
# must stay at most half the measured duration, so the distributed replay
# declares 15 s; the native twin keeps its 5 s gate and comparison.csv states
# the pair. Repetitions are unchanged on both sides.
DISTRIBUTED_REPLAY_MINIMUM_SECONDS = 15
# The depth-4 concurrent cell ran 14.531 s at those 4,096 repetitions
# (q6-replay-k4-c8-o1-r0, window 2 of the reduced campaign: 143,755 calls/s,
# measurement_elapsed_seconds), below its own 15 s gate and far from half of it.
# Same work on both backends, so the count moves on both: 6,144 is 1.5x of
# 4,096. With node database 0 selected the packaged trace costs 1,030 keys,
# 1,537 operations and 730,412 bytes per repetition, so 6,144 needs 6,328,320
# keys, 9,443,328 operations and 4,487,651,328 bytes. Both builders size the
# three limits per cell from that cost (`cloud_campaign.replay_limits`); the
# fixed 8,000,000 operation ceiling they used to ship was 1.18x below the
# count and failed the first depth-4 cell of the remainder window. The gates
# then sit at half the duration at most: 21.8 s predicted distributed against a
# 10 s gate, and 6.7 s to 16.9 s predicted native against a 2 s gate (the
# native depth-1 case measured 11.259 s at 4,096). The count is equal on both
# backends because `_twin` copies it.
CONCURRENT_REPLAY_REPETITIONS = 6_144
CONCURRENT_REPLAY_DISTRIBUTED_SECONDS = 10
CONCURRENT_REPLAY_NATIVE_SECONDS = 2
# Measured client lifetime of the serial depth-4 case at 4,096 repetitions
# (q6-replay-k4-c1-o1-r0: 264.5 s from unit start to stop, 72.157 s of it the
# measured window and 4.37 s the preload). Preload, the measured window and the
# final verification of every row repeat with the count, so its planning bound
# scales with it; a concurrent case stays inside the profile bound.
REPLAY_SERIAL_CASE_SECONDS = 264.5
TWIN_GATE_ONLY = frozenset({"minimum_measurement_seconds",
                            "replay_source_minimum_seconds"})


def replay_native_gate(profile):
    """The reviewed native replay gate of one profile."""
    return profile.get("replay_native_seconds", NATIVE_REPLAY_MINIMUM_SECONDS)


# Identity and matrix markers are expected to differ between a cell and its twin.
TWIN_IDENTITY = frozenset({"case_id", "profile", "selection", "group",
                           "fair_role", "fair_twin_source"})

PROFILES = {
    # The parallel-regime campaign (PARALLEL-PLAN): three windows over one
    # dataset, owned by `parallel_campaign`. The entry exists so the fair
    # selection prefix and the owner-count lookup resolve; the plan and matrix
    # of this profile delegate to that module.
    "parallel": {
        "name": "parallel",
        "launchable": True,
        "repeats": 1,
        "owners": (5,),
        "builder": "parallel",
        "replay_repetitions": CONCURRENT_REPLAY_REPETITIONS,
        "windows": {"default": None},
    },
    "parallel-pack": {
        "name": "parallel-pack",
        "launchable": True,
        "repeats": 1,
        "owners": (5,),
        "builder": "parallel-pack",
        "windows": {"default": None},
    },
    "parallel-pack-wide": {
        "name": "parallel-pack-wide",
        "launchable": True,
        "repeats": 1,
        "owners": (5,),
        "builder": "parallel-pack-wide",
        "selection_prefix": "fair_parallelpack_wide_",
        "windows": {"default": None},
    },
    # Device-tier windows: page-cache caps sized to force SSD reads, equal
    # aggregate memory, and the 4 KiB randread kernel floors. The plan and
    # cell lists are owned by `device_tier_campaign`.
    "device-tier": {
        "name": "device-tier",
        "launchable": True,
        "repeats": 1,
        "owners": (1, 5),
        "builder": "device-tier",
        "selection_prefix": "fair_device_",
        "windows": {"default": None},
    },
    # Device-tier follow-up at the host default readahead on both backends.
    "device-ra": {
        "name": "device-ra",
        "launchable": True,
        "repeats": 1,
        "owners": (1, 5),
        "builder": "device-ra",
        "selection_prefix": "fair_device_ra_",
        "windows": {"default": None},
    },
    # Approved next fleet: W1 cluster validation/sweep and W3 native sweep.
    "next-fleet": {
        "name": "next-fleet",
        "launchable": True,
        "repeats": 1,
        "owners": (0, 5),
        "builder": "next-fleet",
        "selection_prefix": "fair_nextfleet_",
        "windows": {"default": None},
    },
    # W2 Sui mainnet restore window.
    "sui-restore": {
        "name": "sui-restore",
        "launchable": True,
        "repeats": 1,
        "owners": (0, 5),
        "builder": "sui-restore",
        "selection_prefix": "fair_sui_restore",
        "windows": {"default": None},
    },
    "cloud": {
        "name": "cloud",
        "launchable": True,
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
    # The approved plan does not fit the reviewed fair cap; this profile
    # states the cut explicitly instead of trimming the plan silently. It removes the
    # sealed large-dataset family (Q3, which the controller cannot run without
    # a new sealed-dataset route) and keeps one fewer closed-loop fan-out point.
    # Every difference is reported by `plan`, never applied to `cloud`.
    "cloud-fit": {
        "name": "cloud-fit",
        "launchable": True,
        "repetitions": 1,
        "sealed_repetitions": 1,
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
        # The measured model needs the full matrix cut: 1,000,000 measured
        # member operations per cell (the warm-up stays 262,144), a 3-step
        # capacity ladder and no Q4 equal-resource variant.
        "closed_loop_calls": 1_000_000,
        "closed_loop_warmup": CLOSED_LOOP_WARMUP_OPERATIONS,
        "ladder_rates": (10_000, 50_000, 100_000),
        "omit_questions": ("q3", "q4"),
        "q1_concurrencies": (1,),
        "windows": {"default": None},
    },
    # The next fair window: capacity above both engines, caller scaling to c36,
    # the publication and polled-queue arms, the frame-size sweep, concurrent
    # replay reads, and the 24 GiB reruns of the cap-limited cells. Every cell
    # repeats three times. Q3 and Q4 stay omitted.
    "next": {
        "name": "next",
        "launchable": True,
        "repetitions": 3,
        "sealed_repetitions": 3,
        "owners": (1, 5),
        "measurement_seconds": 0,
        "warmup_seconds": 0,
        "ladder_measurement_seconds": NEXT_LADDER_SECONDS,
        "ladder_warmup_seconds": NEXT_LADDER_WARMUP_SECONDS,
        "ladder_rates": NEXT_LADDER_READ_RATES,
        "ladder_put_rates": NEXT_LADDER_PUT_RATES,
        "ladder_concurrency": NEXT_LADDER_CONCURRENCY,
        "ladder_client_shards": NEXT_LADDER_CLIENT_SHARDS,
        "ladder_queue_capacity": NEXT_LADDER_QUEUE_CAPACITY,
        "ladder_ceiling_margin": NEXT_LADDER_CEILING_MARGIN,
        "scaling_concurrency": NEXT_SCALING_CONCURRENCY,
        "publication_concurrency": NEXT_PUBLICATION_CONCURRENCY,
        "publication_owners": (5,),
        "poll_concurrency": NEXT_POLL_CONCURRENCY,
        "scaling_mixes": ("read-uniform", "put-new"),
        "poll_mixes": ("read-uniform",),
        "get_many_poll": True,
        # SPIN-AB.md: the inbox-only spin at put-new c16 against its poll-0
        # control; the arm is part of the reviewed next-window matrix.
        "spin_ab": True,
        # batch 32 at c1 is the 37 KiB frame and at c16 the 173 KiB frame;
        # batch 256 at c16 is the 1.23 MB frame of the measured worst case.
        "q5_cells": ((32, 1), (32, 16), (256, 16)),
        "q6_cells": ((4, 1, 1), (4, 8, 1)),
        "ladder_put_owners": (5,),
        "memory_mib": NEXT_MEMORY_MIB,
        "memory_sizes": NEXT_MEMORY_SIZES,
        "memory_pack_sizes": NEXT_MEMORY_PACK_SIZES,
        "replay_depths": (1, 4),
        "replay_repetitions": CONCURRENT_REPLAY_REPETITIONS,
        "replay_seconds": 60,
        "replay_distributed_seconds": CONCURRENT_REPLAY_DISTRIBUTED_SECONDS,
        "replay_native_seconds": CONCURRENT_REPLAY_NATIVE_SECONDS,
        # Measured campaign-D replay cases spanned about 150 s each; 240 s is
        # the planning bound of one concurrent replay case on this window.
        "replay_cell_seconds": 240,
        "in_memory_bytes": CLOUD_IN_MEMORY_BYTES,
        "in_memory_keys_max": NEXT_IN_MEMORY_KEYS_MAX,
        "closed_loop_calls": 1_000_000,
        "closed_loop_warmup": CLOSED_LOOP_WARMUP_OPERATIONS,
        "omit_questions": ("q3", "q4"),
        "builder": "next",
        # The six-host window carries the largest reservation ceiling; the
        # route gate reads cumulated spend plus that ceiling, so it runs first.
        "fleet_order": (("mem", 5), ("mem", 1), ("mem", 0)),
        "windows": {"default": None},
    },
    # The overnight diagnostic window: one repetition, one 2-host distributed
    # fleet and one 1-host native fleet. It measures each fix once.
    "diag1": {
        "name": "diag1",
        "launchable": True,
        "repetitions": 1,
        "sealed_repetitions": 1,
        "owners": (1,),
        "measurement_seconds": 0,
        "warmup_seconds": 0,
        "ladder_measurement_seconds": 10,
        "ladder_warmup_seconds": 3,
        "ladder_rates": (800_000,),
        "ladder_put_rates": (800_000,),
        "ladder_concurrency": 16,
        "ladder_client_shards": 8,
        "ladder_queue_capacity": 1024,
        "ladder_ceiling_margin": 1.25,
        "ladder_put_owners": (1,),
        "scaling_mixes": (),
        "scaling_concurrency": (),
        "publication_concurrency": (16,),
        "publication_owners": (1,),
        "publication_value_size": 64,
        # diag1 measures the batch publication arm; the scalar put-new arm is
        # redundant with it and with the Q2 put rung.
        "publication_scalar": False,
        "publication_batch": True,
        # The hand-off spin cells are built only when the profile sets this
        # flag, i.e. after PR #318 merges.
        "spin_arm": False,
        "poll_mixes": (),
        "poll_concurrency": (),
        "diag_poll": True,
        "get_many_poll": False,
        "q5_cells": (),
        "q6_cells": ((1, 8, 1),),
        "replay_depths": (1,),
        "replay_repetitions": REPLAY_REPETITIONS,
        "replay_seconds": 60,
        "replay_cell_seconds": 240,
        "memory_mib": NEXT_MEMORY_MIB,
        "memory_sizes": (64,),
        "memory_pack_sizes": (),
        "memory_put": True,
        "kernel_cells": True,
        "in_memory_bytes": CLOUD_IN_MEMORY_BYTES,
        "in_memory_keys_max": NEXT_IN_MEMORY_KEYS_MAX,
        "closed_loop_calls": 200_000,
        "closed_loop_warmup": 32_768,
        "omit_questions": ("q3", "q4"),
        "builder": "diag",
        "fleet_order": (("mem", 1), ("mem", 0)),
        "windows": {"default": None},
    },
    # The next-window rehearsal: the same cells and arms at desktop budgets.
    # It is not launchable; the fleet rehearsal runs the prepared TCP route.
    "next-desktop": {
        "name": "next-desktop",
        "launchable": False,
        "repetitions": 3,
        "sealed_repetitions": 3,
        "owners": (1, 5),
        "measurement_seconds": 0,
        "warmup_seconds": 0,
        "ladder_measurement_seconds": 2,
        "ladder_warmup_seconds": 1,
        # The desktop cannot serve the cloud rungs; the arm shape (8 shards,
        # 1024 total admission) and the rejection path are what it exercises.
        "ladder_rates": (5_000, 20_000),
        "ladder_put_rates": (5_000, 20_000),
        "ladder_concurrency": NEXT_LADDER_CONCURRENCY,
        "ladder_client_shards": NEXT_LADDER_CLIENT_SHARDS,
        "ladder_queue_capacity": NEXT_LADDER_QUEUE_CAPACITY,
        "ladder_ceiling_margin": NEXT_LADDER_CEILING_MARGIN,
        "scaling_concurrency": NEXT_SCALING_CONCURRENCY,
        "publication_concurrency": NEXT_PUBLICATION_CONCURRENCY,
        "publication_owners": (5,),
        "poll_concurrency": NEXT_POLL_CONCURRENCY,
        "scaling_mixes": ("read-uniform", "put-new"),
        "poll_mixes": ("read-uniform",),
        "q5_cells": ((32, 1), (32, 16), (256, 16)),
        "q6_cells": ((4, 1, 1), (4, 8, 1)),
        "ladder_put_owners": (5,),
        "memory_mib": NEXT_MEMORY_MIB,
        "memory_sizes": NEXT_MEMORY_SIZES,
        "memory_pack_sizes": NEXT_MEMORY_PACK_SIZES,
        "replay_depths": (1, 4),
        # Measured: 4,096 checkpoints took about 6 min per distributed q6 k4
        # c8 cell (tag n3c), so at most three such cells fit a 30-min chunk.
        # This is the count the green 168-cell rehearsal used (4,096); a lower
        # desktop count is a separate change that needs its own rehearsal.
        "replay_repetitions": DESKTOP_REPLAY_REPETITIONS,
        "replay_seconds": 5,
        "replay_cell_seconds": 240,
        "in_memory_bytes": CLOUD_IN_MEMORY_BYTES,
        "in_memory_keys_max": NEXT_IN_MEMORY_KEYS_MAX,
        "closed_loop_calls": 20_000,
        "closed_loop_warmup": 4_096,
        "omit_questions": ("q3", "q4"),
        "builder": "next",
        "windows": {"default": None},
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
    # The final pre-launch desktop rehearsal: every family at both owner
    # counts, the frame-packing arm at 1 and 2 owners, and a five-owner
    # subset that exercises the scale-out route. It runs on the cloud
    # package's binary; it is not a launchable cloud profile.
    "desktop-final": {
        "name": "desktop-final",
        "launchable": False,
        "repetitions": 1,
        "sealed_repetitions": 1,
        "owners": (1, 2),
        "all_owners": True,
        "pack_owners": (1, 2),
        "subset_owners": (5,),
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
        "desktop_replay_scope": "distributed and native: the rehearsal route "
                                "prepares the live NVMe-oF remote configuration",
    },
}

# The reduced next window the user chose: only the cells whose result the
# post-campaign fixes change and that diag1 measures once, all at three
# repetitions. It keeps the polled arms with their poll-0 controls, the
# publication P arm with its serial control, the concurrent-get Q6 replay, the
# spin arm with its control, the Q2 8-shard capacity points, the Q5 batch-32
# cells, and the six kernel cells in their own reviewed window.
PROFILES["next-reduced"] = {
    **PROFILES["next"],
    "name": "next-reduced",
    "builder": "reduced",
    "scaling_mixes": (),
    "memory_sizes": (),
    "memory_pack_sizes": (),
    "q5_cells": ((32, 1), (32, 16)),
    "fleet_order": (("mem", 5), ("mem", 1), ("kernel", 1), ("mem", 0)),
}
DESKTOP_PROFILES = ("desktop", "desktop-final")


def is_desktop(profile):
    return profile["name"] in DESKTOP_PROFILES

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
# Frame-packing arm: a distributed-only A/B of the block layout (off) against
# packed exact-length frames. Native has no such setting, so the native twin of
# the Off cell is the comparison and the pack cell gets no twin of its own.
PACK_ARM = "pack"
PACK_SIZES = (64, 1024)
PACK_OWNERS = (1, 5)
PACK_IDENTITY = frozenset({"case_id", "selection", "group", "profile",
                           "fair_role", "fair_arm", "fair_label",
                           "fair_twin_source", "fair_control_case",
                           "frame_packing", "remote_config_overrides"})
# Engine arms of the next window. Each arm copies its control document and
# changes one switch, so every workload and dataset field is identical by
# construction. A control is a source cell with its native twin; an arm gets no
# twin of its own, and its control's twin is the comparison.
PUBLICATION_ARM = "parallel_publication"
# The full P arm the campaign measured (2.07x over D at c36): parallel
# publication with a work-conserving seal and deferred finalize.
PUBLICATION_ARM_OVERRIDES = dict(cloud_campaign.CAMPAIGN_B_ARM_P_OVERRIDES)
# The exact W1 control document, and the P-only arm that flips only the
# publication switch so seal mode and finalization cannot enter the
# comparison (the Q5 batch cell of diag1).
PUBLICATION_CONTROL_OVERRIDES = {"parallel_publication": False,
                                 "publication_defer_finalize": False,
                                 "leased_seal_mode": "work_conserving"}
PUBLICATION_ONLY_ARM = "parallel_publication_only"
PUBLICATION_ONLY_OVERRIDES = {"parallel_publication": True,
                              "publication_defer_finalize": False,
                              "leased_seal_mode": "work_conserving"}
# The opt-in bounded spin on the two write hand-off waits (PR #318), 20 us,
# against the poll-0 control.
SPIN_ARM = "handoff_spin"
SPIN_ARM_OVERRIDES = {"inbox_spin_us": 20, "ack_spin_us": 20}
# The next-window arm of SPIN-AB.md: inbox only, one arm alternating with its
# poll-0 control, three repetitions.
INBOX_SPIN_ARM = "inbox_spin"
INBOX_SPIN_OVERRIDES = {"inbox_spin_us": 20, "ack_spin_us": 0}
POLL_ARM = "poll_queues"
ARM_IDENTITY = frozenset({"case_id", "selection", "group", "profile",
                          "fair_role", "fair_arm", "fair_label",
                          "fair_twin_source", "fair_control_case",
                          "remote_config_overrides", "live_poll_queues",
                          "live_polled_writes"})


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


def family_for(question):
    """The plan family of a question: Q4 and Q3 have their own host caps."""
    if question == "q4":
        return "q4"
    if question == "q3":
        return "q3"
    return "mem"


def cell_selection(profile, question, owners, backend, family=None):
    """The launch selection of one cell: its fleet and the plan family.

    `make_focused_matrix` resolves a fair selection back to this cell list, so
    the selection must name the profile, the family (Q4 has its own host
    caps, Q3 is sealed, `mem` is the default plan family) and the role (owner
    count or the native twin).
    """
    if profile["name"] == "desktop":
        return "fair_desktop"
    if profile["name"] == "desktop-final":
        return "fair_desktopfinal"
    tag = profile["name"].replace("-", "")
    family = family or family_for(question)
    role = "native" if backend == "native" else str(owners)
    return f"fair_{tag}_{family}_{role}"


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
        "coordinator_cache_bytes": 0,
        "value_cache_size": 0,
        "drop_os_caches": False,
        "warmup_operations": 0,
        "measurement_operations": 1,
        "repeat": 0,
        "device_counters": True,
        "thread_cpu_sampling": True,
    }


def _cell(jobs, profile, question, label, *, owners, backend, shape, repeat=0,
          seconds=0, warmup_seconds=0, sealed=None, members=1, family=None):
    job = _base(backend, owners)
    job.update(copy.deepcopy(shape))
    family = family or family_for(question)
    if members == 1 and job.get("mix", {}).get("get_many"):
        # A get_many call carries its batch; divide the call budget by the
        # width so every Q1 cell does the same logical member work.
        members = max(1, job.get("batch_size", 1))
    job["offered_ops_per_second"] = shape.get("offered_ops_per_second")
    if job["offered_ops_per_second"] is None:
        job["caller_dispatch"] = True
        job["client_shards"] = job["concurrency"]
    else:
        # An open-loop cell keeps the profile's shard count and its total
        # admission bound; the run config divides the bound by shard, so the
        # per-shard queue matches the earlier one-shard ladder.
        job["client_shards"] = profile.get("ladder_client_shards", 1)
        if profile.get("ladder_queue_capacity"):
            job["execution"] = {"queue_capacity": profile["ladder_queue_capacity"]}
    if sealed is not None:
        # A sealed dataset has no in-process preload; the controller prepares
        # it once per `source_id` and every cell of the group reopens it. The
        # measured call budget stays the same bound so a cell cannot outgrow
        # the evidence.
        job["dataset_kind"] = "sealed"
        job["sealed_dataset"] = {
            "source_id": sealed["source"],
            "data_id": sealed["source"],
            "seed": 1775,
            "tier": "repeat_read",
            "profiled": False,
            "instrumentation": "none",
            "page_cache_policy": "not_dropped",
            "mapped_wal_eviction": "not_requested",
            "directness": "buffered_WAL_pagecache_or_device",
            "cold_claim": "a reopened prepared dataset, not a first-touch claim",
            "target_cache": "not_applicable",
        }
        if backend in ("tidehunter_nvme_rdma", "tidehunter_nvme_tcp"):
            # The live route cannot own a sealed dataset (cloud_controller
            # refuses it); a read-only cell takes the sealed route.
            job["nvmeof_route"] = "sealed_read"
            job["nvmeof_target"] = "kernel"
            job["target_io"] = "buffered"
        job["warmup_operations"] = 0
        job["measurement_operations"] = closed_loop_calls(profile)
    else:
        job["dataset_kind"] = "in_memory"
        if backend in ("tidehunter_nvme_rdma", "tidehunter_nvme_tcp"):
            # The coordinator requires the leased live route for these backends.
            job["nvmeof_route"] = "live"
            job["nvmeof_target"] = "kernel"
        # `members` is the member operations one call carries: a put_batch call
        # carries its batch, so the call budget divides by it and the total
        # written work stays matched across widths.
        job["warmup_operations"] = max(1, closed_loop_warmup(profile) // members)
        job["measurement_operations"] = max(1, closed_loop_calls(profile) // members)
    # Observer cohort: the question groups live cells; the exporter requires the
    # sealed population's own cohort for a sealed route. Twins inherit it.
    job["cohort"] = "sealed_read" if job.get("nvmeof_route") == "sealed_read" else question
    # A count-bound cell states no wall-clock window: the campaign builder
    # refuses an explicit zero, and a stray zero would also defeat the
    # time-bound warm-up admission.
    job["measurement_seconds"] = seconds or None
    job["warmup_seconds"] = warmup_seconds or None
    job["fair_question"] = question
    job["fair_label"] = label
    job["fair_role"] = "source"
    job["fair_family"] = family
    selection = cell_selection(profile, question, owners, backend, family)
    return cloud_campaign._clone_job(
        jobs, selection, job, selection,
        case_label=f"{question}-{label}",
        profile=f"{selection}-{question}-{label}-{backend}-r{repeat}",
        repeat=repeat)


def _twin(jobs, source, profile):
    """Native twin of one cell, through the existing twin mechanism."""
    twin = cloud_campaign._campaign_b_native(source)
    twin["native_wal_geometry"] = source.get("native_wal_geometry", "native_default")
    twin["fair_role"] = "native_twin"
    twin["fair_twin_source"] = source["case_id"]
    if source.get("case_kind") == "mainnet_replay":
        # The native replay completes the same repetitions sooner; only its
        # wall-clock sanity gate moves. The leased value is kept beside it so
        # comparison.csv can state the pair.
        twin["minimum_measurement_seconds"] = replay_native_gate(profile)
        twin["replay_source_minimum_seconds"] = source[
            "minimum_measurement_seconds"]
        # The replay driver requires one client shard; its read concurrency is
        # the scheduler's caller count, so the generic closed-loop twin rule
        # (client_shards = concurrency) must not rewrite it.
        twin["client_shards"] = source["client_shards"]
    mix = source.get("mix") or {}
    if (mix.get("put", 0) or 0) + (mix.get("put_batch", 0) or 0) > 0:
        # The native logical-WAL counter interval gives WAL bytes / payload for
        # write cells, the native side of the space evidence.
        twin["native_wal_sampling"] = True
    owners = source.get("owner_count", profile["owners"][0])
    selection = cell_selection(profile, source["fair_question"], owners, "native",
                               source.get("fair_family"))
    return cloud_campaign._clone_job(
        jobs, selection, twin, selection,
        case_label=f"{source['fair_question']}-{source['fair_label']}-native",
        profile=f"{selection}-{source['fair_question']}-{source['fair_label']}-native-r{source['repeat']}",
        repeat=source["repeat"])


def _paired(jobs, sources, profile):
    """Append the native twin of every source cell."""
    for source in sources:
        _twin(jobs, source, profile)


def _publication_arm(jobs, control, question, *,
                     arm_switch=PUBLICATION_ARM,
                     overrides=PUBLICATION_ARM_OVERRIDES):
    """One publication cell that differs from its D control only in the arm."""
    if control.get("fair_role") != "source" or control["backend"] == "native":
        raise ValueError("a publication arm needs a distributed source control")
    arm = {key: copy.deepcopy(value) for key, value in control.items()
           if key not in ARM_IDENTITY}
    arm.update(fair_role="publication_arm", fair_arm=arm_switch,
               fair_label=control["fair_label"] + "-par",
               fair_control_case=control["case_id"],
               remote_config_overrides=copy.deepcopy(overrides))
    return cloud_campaign._clone_job(
        jobs, control["selection"], arm, control["group"],
        case_label=f"{question}-{arm['fair_label']}",
        profile=(f"{control['selection']}-{question}-{arm['fair_label']}-"
                 f"{control['backend']}-r{control['repeat']}"),
        repeat=control["repeat"])


def _poll_arm(jobs, control, question, queues=NEXT_POLL_QUEUES,
              polled_writes=False):
    """One polled-queue cell that differs from its interrupt control only in the arm."""
    if control.get("fair_role") != "source" or control["backend"] == "native":
        raise ValueError("a poll arm needs a distributed source control")
    arm = {key: copy.deepcopy(value) for key, value in control.items()
           if key not in ARM_IDENTITY}
    arm.update(fair_role="poll_arm", fair_arm=POLL_ARM,
               fair_label=control["fair_label"] + "-poll" + str(queues),
               fair_control_case=control["case_id"],
               live_poll_queues=queues)
    # _clone_job resets the live write flags of a live-route clone, so the
    # polled-write arm must state its switch in the overrides as well.
    overrides = {"live_polled_writes": True} if polled_writes else {}
    return cloud_campaign._clone_job(
        jobs, control["selection"], arm, control["group"],
        case_label=f"{question}-{arm['fair_label']}",
        profile=(f"{control['selection']}-{question}-{arm['fair_label']}-"
                 f"{control['backend']}-r{control['repeat']}"),
        repeat=control["repeat"], **overrides)


def _spin_arm(jobs, control, question, *,
              arm_switch=SPIN_ARM, overrides=SPIN_ARM_OVERRIDES,
              suffix="-spin20"):
    """One hand-off-spin cell that differs from its poll-0 control only in the
    opt-in spin budgets."""
    if control.get("fair_role") != "source" or control["backend"] == "native":
        raise ValueError("a spin arm needs a distributed source control")
    arm = {key: copy.deepcopy(value) for key, value in control.items()
           if key not in ARM_IDENTITY}
    arm.update(fair_role="spin_arm", fair_arm=arm_switch,
               fair_label=control["fair_label"] + suffix,
               fair_control_case=control["case_id"],
               remote_config_overrides=copy.deepcopy(overrides))
    return cloud_campaign._clone_job(
        jobs, control["selection"], arm, control["group"],
        case_label=f"{question}-{arm['fair_label']}",
        profile=(f"{control['selection']}-{question}-{arm['fair_label']}-"
                 f"{control['backend']}-r{control['repeat']}"),
        repeat=control["repeat"])


def _arm_cell(jobs, control, question):
    """One frame-packing cell that differs from its Off control only in the arm.

    The whole control document is copied, so every workload, dataset and limit
    field is identical by construction; only the arm switch and the identity
    change. The control's native twin is the comparison.
    """
    if control.get("fair_role") != "source" or control["backend"] == "native":
        raise ValueError("a frame-packing arm needs a distributed source control")
    pack = {key: copy.deepcopy(value) for key, value in control.items()
            if key not in PACK_IDENTITY}
    pack.update(fair_role="pack_arm", fair_arm=PACK_ARM,
                fair_label=control["fair_label"] + "-" + PACK_ARM,
                fair_control_case=control["case_id"],
                frame_packing=PACK_ARM)
    return cloud_campaign._clone_job(
        jobs, control["selection"], pack, control["group"],
        case_label=f"{question}-{pack['fair_label']}",
        profile=(f"{control['selection']}-{question}-{pack['fair_label']}-"
                 f"{control['backend']}-r{control['repeat']}"),
        repeat=control["repeat"])


def q1_jobs(profile):
    """Q1 service cost: closed-loop points from c1 to c16, in-memory dataset."""
    jobs = []
    for value_size in VALUE_SIZES:
        keys = in_memory_keys(profile, value_size)
        for mix_name, mix in Q1_MIXES:
            for concurrency in profile.get("q1_concurrencies", CONCURRENCY):
                label = f"{mix_name}-s{value_size}-c{concurrency}"
                shape = {
                    "keys": keys,
                    "value_size": value_size,
                    "concurrency": concurrency,
                    **copy.deepcopy(mix),
                }
                for repeat in range(profile["repetitions"]):
                    sources = []
                    for owners in (profile["owners"] if profile.get("all_owners")
                                   or concurrency in (1, 8)
                                   else (profile["owners"][0],)):
                        source = _cell(
                            jobs, profile, "q1", f"{label}-o{owners}",
                            owners=owners, backend=distributed_backend(profile),
                            shape=shape, repeat=repeat)
                        sources.append(source)
                    _paired(jobs, sources, profile)
                    if mix_name == "put-new" and value_size in PACK_SIZES:
                        for control in sources:
                            if control.get("owner_count") in profile.get(
                                    "pack_owners", PACK_OWNERS):
                                _arm_cell(jobs, control, "q1")
    return jobs


def distributed_backend(profile):
    """Distributed route of one profile: the leased live NVMe-oF fleet or the
    local trusted-TCP fixture."""
    return "tidehunter" if is_desktop(profile) else "tidehunter_nvme_rdma"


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
            for owners in (profile["owners"]
                           if name == "read-1k" or profile.get("all_owners")
                           else (1,)):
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
                _twin(jobs, source, profile)
                if name == "put-new-64" and owners in profile.get(
                        "pack_owners", PACK_OWNERS):
                    _arm_cell(jobs, source, "q2")
    return jobs


def ladder_ceiling(rate, seconds, margin=None):
    """Hard ceiling above one ladder step's offered calls (H1 admits it)."""
    if seconds <= 0:
        return 0
    margin = LADDER_CEILING_MARGIN if margin is None else margin
    return int(rate * seconds * margin)


def q3_jobs(profile):
    """Q3 scale-out: datasets larger than one host, distributed owners 1/2/5."""
    if is_desktop(profile):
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
        # One source per dataset and transport: the controller prepares it once
        # and every cell of the group reopens it (the plan's reopen rule).
        limits = {"max_keys": keys,
                  "max_bytes": keys * value_size * 2 + 16 * GIB}
        for owners in profile["owners"]:
            for concurrency in (1, 8):
                closed = copy.deepcopy(shape)
                closed["concurrency"] = concurrency
                sealed = {"source": f"fair-q3-{label}",
                          "reuse": "one reopen; open time and memory recorded separately"}
                source = _cell(
                    jobs, profile, "q3",
                    f"{label}-c{concurrency}-o{owners}", owners=owners,
                    backend=distributed_backend(profile), shape=closed,
                    sealed=sealed)
                source["case_limits"] = dict(limits)
                _twin(jobs, source, profile)
        # One representative open-loop step per large dataset.
        rate = profile["ladder_rates"][-1]
        shape_open = copy.deepcopy(shape)
        shape_open["offered_ops_per_second"] = float(rate)
        source = _cell(
            jobs, profile, "q3", f"{label}-{int(rate)}-o5", owners=5,
            backend=distributed_backend(profile), shape=shape_open,
            seconds=profile["ladder_measurement_seconds"],
            warmup_seconds=profile["ladder_warmup_seconds"],
            sealed={"source": f"fair-q3-{label}"})
        source["measurement_operations"] = ladder_ceiling(
            rate, profile["ladder_measurement_seconds"])
        source["warmup_operations"] = ladder_ceiling(
            rate, profile["ladder_warmup_seconds"])
        source["case_limits"] = dict(limits)
        _twin(jobs, source, profile)
    return jobs


def q4_jobs(profile):
    """Q4 equal resources: the same total page cache, twice that dataset."""
    if is_desktop(profile):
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
        _twin(jobs, source, profile)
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
            for owners in (profile["owners"] if profile.get("all_owners")
                           else (profile["owners"][0],)):
                source = _cell(
                    jobs, profile, "q5", f"{label}-o{owners}", owners=owners,
                    backend=distributed_backend(profile), shape=shape,
                    members=batch_size)
                _twin(jobs, source, profile)
    return jobs


def q6_jobs(profile):
    """Q6 application: the hash-pinned Sui mainnet checkpoint replay."""
    jobs = []
    for depth in profile["replay_depths"]:
        owners_list = (profile["owners"] if profile.get("all_owners")
                       else (1,) if is_desktop(profile) else profile["owners"])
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
            job["cohort"] = "q6"
            if backend in ("tidehunter_nvme_rdma", "tidehunter_nvme_tcp"):
                job["nvmeof_route"] = "live"
                job["nvmeof_target"] = "kernel"
            job["fair_question"] = "q6"
            job["fair_label"] = label
            job["fair_role"] = "source"
            selection = cell_selection(profile, "q6", owners, backend)
            cloned = cloud_campaign._clone_job(
                jobs, selection, job, selection,
                case_label=f"q6-{label}",
                profile=f"{selection}-q6-{label}-{backend}",
                repeat=0)
            if backend != "native":
                _twin(jobs, cloned, profile)
    return jobs


def five_owner_jobs(profile):
    """The five-owner scale-out subset of the final rehearsal.

    Two write points and two read points of Q1, one complete-batch cell and one
    replay at depth 4, all on five logical owners. They exist only for a
    profile that states `subset_owners`.
    """
    if 5 not in profile.get("subset_owners", ()):
        return []
    jobs = []
    owners = 5
    keys_1k = in_memory_keys(profile, 1024)
    for mix_name, mix in (("put-new", cloud_campaign.mix(put=100)),
                          ("read-uniform", cloud_campaign.mix(read=100))):
        for concurrency in (1, 16):
            shape = {"keys": keys_1k, "value_size": 1024,
                     "concurrency": concurrency, "distribution": "uniform",
                     "mix": copy.deepcopy(mix)}
            if mix_name == "put-new":
                shape["put_key_policy"] = "new"
            source = _cell(jobs, profile, "q1",
                           f"subset-{mix_name}-s1024-c{concurrency}-o5",
                           owners=owners, backend=distributed_backend(profile),
                           shape=shape)
            source["fair_subset"] = True
            _twin(jobs, source, profile)
    shape = {"keys": keys_1k, "value_size": 1024, "concurrency": 1,
             "batch_size": 32, "distribution": "uniform",
             "mix": cloud_campaign.mix(put_batch=100),
             "batch_limits": {"max_operations": 32,
                              "max_encoded_bytes": max(3 * 1024**2,
                                                       (1024 + 64) * 32 + 4096)}}
    source = _cell(jobs, profile, "q5", "subset-put-batch32-c1-o5",
                   owners=owners, backend=distributed_backend(profile),
                   shape=shape, members=32)
    source["fair_subset"] = True
    _twin(jobs, source, profile)
    job = _base(distributed_backend(profile), owners)
    job["case_kind"] = "mainnet_replay"
    job["native_wal_geometry"] = "small"
    job["checkpoint_pipeline_depth"] = 4
    job["concurrency"] = 1
    job["caller_dispatch"] = True
    job["client_shards"] = 1
    job["measurement_operations"] = 1
    job["warmup_operations"] = 0
    job["measurement_seconds"] = 0
    job["warmup_seconds"] = 0
    job["repetitions"] = profile["replay_repetitions"]
    job["minimum_measurement_seconds"] = profile["replay_seconds"]
    job["replay_node_db_id"] = 0
    job["measurement_sizing"] = {"case_deadline_seconds": 600}
    job["cohort"] = "q6"
    if distributed_backend(profile) in ("tidehunter_nvme_rdma", "tidehunter_nvme_tcp"):
        job["nvmeof_route"] = "live"
        job["nvmeof_target"] = "kernel"
    job["fair_question"] = "q6"
    job["fair_label"] = "subset-replay-k4-o5"
    job["fair_role"] = "source"
    job["fair_subset"] = True
    selection = cell_selection(profile, "q6", owners, distributed_backend(profile))
    cloned = cloud_campaign._clone_job(
        jobs, selection, job, selection, case_label="q6-subset-replay-k4-o5",
        profile=f"{selection}-q6-subset-replay-k4-o5-{job['backend']}", repeat=0)
    _twin(jobs, cloned, profile)
    return jobs


# ---------------------------------------------------------------------------
# Next-window cells
# ---------------------------------------------------------------------------

def _repeat_range(profile):
    return range(profile.get("repetitions", 1))


def _scaling_shape(keys, mix, concurrency):
    return {"keys": keys, "value_size": 1024, "concurrency": concurrency,
            **copy.deepcopy(mix)}


NEXT_MIXES = {
    "read-uniform": {"distribution": "uniform",
                     "mix": cloud_campaign.mix(read=100)},
    "put-new": {"distribution": "uniform",
                "mix": cloud_campaign.mix(put=100),
                "put_key_policy": "new"},
    "get-many-32": {"distribution": "uniform",
                    "mix": cloud_campaign.mix(get_many=100),
                    "batch_size": 32},
}


def next_q1_jobs(profile):
    """Q1 caller scaling: reads, puts and get_many at the profile's callers."""
    jobs = []
    keys = in_memory_keys(profile, 1024)
    for name in profile["scaling_mixes"]:
        mix = NEXT_MIXES[name]
        for concurrency in profile["scaling_concurrency"]:
            label = f"{name}-s1024-c{concurrency}"
            shape = _scaling_shape(keys, mix, concurrency)
            for repeat in _repeat_range(profile):
                sources = [
                    _cell(jobs, profile, "q1", f"{label}-o{owners}",
                          owners=owners, backend=distributed_backend(profile),
                          shape=shape, repeat=repeat)
                    for owners in profile["owners"]]
                _paired(jobs, sources, profile)
    return jobs


def next_publication_jobs(profile):
    """The P publication arm against the explicit D control at c16/c36 puts."""
    if profile.get("publication_scalar") is False:
        return []
    jobs = []
    value_size = profile.get("publication_value_size", 1024)
    keys = in_memory_keys(profile, value_size)
    for concurrency in profile["publication_concurrency"]:
        for owners in profile.get("publication_owners", profile["owners"]):
            label = f"pub-put-new-s{value_size}-c{concurrency}-o{owners}"
            shape = _scaling_shape(
                keys, {"distribution": "uniform",
                       "mix": cloud_campaign.mix(put=100),
                       "put_key_policy": "new"}, concurrency)
            shape["value_size"] = value_size
            shape["remote_config_overrides"] = copy.deepcopy(
                PUBLICATION_CONTROL_OVERRIDES)
            for repeat in _repeat_range(profile):
                control = _cell(jobs, profile, "q1", label, owners=owners,
                                backend=distributed_backend(profile),
                                shape=shape, repeat=repeat)
                _paired(jobs, [control], profile)
                _publication_arm(jobs, control, "q1")
    return jobs


def next_poll_jobs(profile):
    """The polled completion-queue arm at the profile's callers."""
    jobs = []
    keys = in_memory_keys(profile, 1024)
    for name in profile["poll_mixes"]:
        mix = NEXT_MIXES[name]
        for concurrency in profile["poll_concurrency"]:
            label = f"poll-{name}-s1024-c{concurrency}-o1"
            shape = _scaling_shape(keys, mix, concurrency)
            shape.update(live_io_queues=4, live_inline_reads=True)
            for repeat in _repeat_range(profile):
                control = _cell(jobs, profile, "q1", label, owners=1,
                                backend=distributed_backend(profile),
                                shape=shape, repeat=repeat)
                _paired(jobs, [control], profile)
                _poll_arm(jobs, control, "q1")
    return jobs


def reduced_kernel_jobs(profile):
    """The six kernel cells in their own fleet, for the reduced window.

    The cells keep their diag1 case identities and the diag1 25-cell spec; the
    window's reviewed skip set covers the 19 mem cells it does not run. The
    fleet family is renamed so the reduced profile lists it as a separate
    two-host window after the next mem windows.
    """
    cells = diag_kernel_jobs(PROFILES["diag1"])
    jobs = []
    for cell in cells:
        for repeat in (1, 2):
            job = {key: copy.deepcopy(value) for key, value in cell.items()
                   if key != "case_id"}
            job["fair_family"] = "kernel"
            selection = "fair_nextreduced_kernel"
            cloud_campaign._clone_job(
                jobs, selection, job, selection,
                case_label=job["fair_label"],
                profile=f"{selection}-{job['fair_label']}-{job['backend']}-r{repeat}",
                repeat=repeat)
    return jobs


def next_spin_ab_jobs(profile):
    """SPIN-AB.md: the inbox-only spin at put-new c16 against its poll-0 control.

    One control, its native twin, and one inbox-only arm per repetition, so the
    arm alternates with its control inside the invocation.
    """
    if not profile.get("spin_ab"):
        return []
    jobs = []
    keys = in_memory_keys(profile, 1024)
    shape = {"keys": keys, "value_size": 1024, "concurrency": 16,
             "distribution": "uniform", "mix": cloud_campaign.mix(put=100),
             "put_key_policy": "new",
             "live_io_queues": 4, "live_inline_reads": True,
             "live_poll_queues": 0, "live_polled_writes": False}
    for repeat in _repeat_range(profile):
        control = _cell(jobs, profile, "q1", "spin-put-new-s1024-c16-o1",
                        owners=1, backend=distributed_backend(profile),
                        shape=shape, repeat=repeat)
        _paired(jobs, [control], profile)
        _spin_arm(jobs, control, "q1", arm_switch=INBOX_SPIN_ARM,
                  overrides=INBOX_SPIN_OVERRIDES, suffix="-inbox20")
    return jobs


def next_get_many_poll_jobs(profile):
    """The get_many poll A/B: 64 B values at c1, one owner.

    The control uses the finished campaign's live geometry (io_queues 4, queue
    size 128, inline reads, automatic read lanes); the arm copies it and polls
    four completion queues. Both carry 32 keys per call, with no puts.
    """
    if not profile.get("get_many_poll"):
        return []
    jobs = []
    keys = in_memory_keys(profile, 64)
    shape = {"keys": keys, "value_size": 64, "concurrency": 1,
             "batch_size": 32, "distribution": "uniform",
             "mix": cloud_campaign.mix(get_many=100)}
    for repeat in _repeat_range(profile):
        control = _cell(jobs, profile, "q1",
                        "get-many-32-s64-c1-o1-poll", owners=1,
                        backend=distributed_backend(profile),
                        shape={**copy.deepcopy(shape),
                               "live_io_queues": 4,
                               "live_inline_reads": True,
                               "live_poll_queues": 0,
                               "live_polled_writes": False},
                        repeat=repeat)
        _paired(jobs, [control], profile)
        _poll_arm(jobs, control, "q1",
                  queues=NEXT_GET_MANY_POLL_QUEUES)
    return jobs


def next_q2_jobs(profile):
    """Q2 capacity: an open-loop ladder above both engines' measured ceiling."""
    jobs = []
    seconds = profile["ladder_measurement_seconds"]
    warmup_seconds = profile["ladder_warmup_seconds"]
    margin = profile["ladder_ceiling_margin"]
    shapes = (
        ("read-1k", "read", 1024, profile["ladder_rates"],
         {"distribution": "uniform", "mix": cloud_campaign.mix(read=100)}),
        ("put-new-64", "put", 64,
         profile.get("ladder_put_rates", profile["ladder_rates"]),
         {"distribution": "uniform", "mix": cloud_campaign.mix(put=100),
          "put_key_policy": "new"}),
    )
    for name, kind, value_size, rates, mix in shapes:
        keys = in_memory_keys(profile, value_size)
        ladder_owners = (profile["owners"] if kind == "read"
                         else profile.get("ladder_put_owners", profile["owners"]))
        for rate in rates:
            for owners in ladder_owners:
                label = f"{name}-{int(rate)}-o{owners}"
                shape = {"keys": keys, "value_size": value_size,
                         "concurrency": profile["ladder_concurrency"],
                         "offered_ops_per_second": float(rate),
                         **copy.deepcopy(mix)}
                for repeat in _repeat_range(profile):
                    source = _cell(
                        jobs, profile, "q2", label, owners=owners,
                        backend=distributed_backend(profile), shape=shape,
                        seconds=seconds, warmup_seconds=warmup_seconds,
                        repeat=repeat)
                    source["measurement_operations"] = ladder_ceiling(
                        rate, seconds, margin)
                    source["warmup_operations"] = ladder_ceiling(
                        rate, warmup_seconds, margin)
                    _paired(jobs, [source], profile)
    return jobs


def next_q5_jobs(profile):
    """Q5 frame-size sweep: the profile's batches at c1 and c16, one owner."""
    jobs = []
    keys = in_memory_keys(profile, 1024)
    for batch_size, concurrency in profile["q5_cells"]:
            label = f"put-batch{batch_size}-c{concurrency}-o1"
            shape = {
                "keys": keys, "value_size": 1024, "concurrency": concurrency,
                "batch_size": batch_size, "distribution": "uniform",
                "mix": cloud_campaign.mix(put_batch=100),
                "batch_limits": {
                    "max_operations": batch_size,
                    "max_encoded_bytes": max(3 * 1024**2,
                                             (1024 + 64) * batch_size + 4096)},
            }
            for repeat in _repeat_range(profile):
                source = _cell(jobs, profile, "q5", label, owners=1,
                               backend=distributed_backend(profile),
                               shape=shape, members=batch_size,
                               repeat=repeat)
                _paired(jobs, [source], profile)
    return jobs


def replay_case_bound(job, profile):
    """Planning bound of one replay case at the profile's repetitions.

    The serial depth-4 case is the measured worst shape, and the whole client
    lifetime scales with the count: preload, the measured window and the final
    verification of every row all repeat. A concurrent case stays inside the
    profile's planning bound.
    """
    bound = profile["replay_cell_seconds"]
    if job["concurrency"] == 1:
        bound = max(bound, math.ceil(REPLAY_SERIAL_CASE_SECONDS
                                     * profile["replay_repetitions"]
                                     / REPLAY_REPETITIONS))
    return bound


def next_q6_jobs(profile):
    """Q6 Sui replay: concurrent read callers against the serial control.

    A replay cell opens one node database on owner 0, so the owner count only
    repeats campaign D's flat result; the cells stay at one owner where the
    parallel read scheduler is exercised. Depth 4 runs the serial and the
    eight-caller arm under identical conditions, and depth 1 states the eight
    caller arm alone.
    """
    jobs = []
    for depth, concurrency, owners in profile["q6_cells"]:
            label = f"replay-k{depth}-c{concurrency}-o{owners}"
            for repeat in _repeat_range(profile):
                job = _base(distributed_backend(profile), owners)
                job["case_kind"] = "mainnet_replay"
                job["native_wal_geometry"] = "small"
                job["checkpoint_pipeline_depth"] = depth
                # `concurrency` is the replay scheduler's read-caller count;
                # the scheduler alone owns the DAG and the commit caller.
                job["concurrency"] = concurrency
                job["caller_dispatch"] = True
                job["client_shards"] = 1
                job["measurement_operations"] = 1
                job["warmup_operations"] = 0
                job["measurement_seconds"] = 0
                job["warmup_seconds"] = 0
                job["repetitions"] = profile["replay_repetitions"]
                if is_desktop(profile):
                    job["minimum_measurement_seconds"] = profile["replay_seconds"]
                else:
                    # The gate is at most half the measured duration of the same
                    # shape: 36.5 s measured for depth 1 with 8 callers and
                    # 14.531 s for depth 4, both at 4,096 repetitions, so a
                    # raised count moves the gate with the measurement.
                    gate = profile.get("replay_distributed_seconds",
                                       DISTRIBUTED_REPLAY_MINIMUM_SECONDS)
                    native_gate = replay_native_gate(profile)
                    job["minimum_measurement_seconds"] = gate
                    job["replay_gate_deviation"] = (
                        f"declared:minimum_measurement_seconds={gate} (gate at "
                        "most half the measured duration of this shape: 36.5 s "
                        "for depth 1 and 14.531 s for depth 4, both with 8 "
                        "callers at 4,096 repetitions); "
                        f"repetitions={profile['replay_repetitions']} equal on "
                        f"both backends; native twin stays {native_gate} s")
                job["fair_replay_cell_seconds"] = replay_case_bound(job, profile)
                job["replay_node_db_id"] = 0
                job["measurement_sizing"] = {"case_deadline_seconds": 600}
                job["cohort"] = "q6"
                if job["backend"] in ("tidehunter_nvme_rdma",
                                      "tidehunter_nvme_tcp"):
                    job["nvmeof_route"] = "live"
                    job["nvmeof_target"] = "kernel"
                job["fair_question"] = "q6"
                job["fair_label"] = label
                job["fair_role"] = "source"
                job["fair_family"] = family_for("q6")
                selection = cell_selection(profile, "q6", owners,
                                           distributed_backend(profile))
                cloned = cloud_campaign._clone_job(
                    jobs, selection, job, selection,
                    case_label=f"q6-{label}",
                    profile=(f"{selection}-q6-{label}-{job['backend']}"
                             f"-r{repeat}"),
                    repeat=repeat)
                _twin(jobs, cloned, profile)
    return jobs


def next_memory_jobs(profile):
    """The fixed cells under the window's 24 GiB cap: 1-owner reads and put."""
    jobs = []
    for value_size in profile["memory_sizes"]:
        keys = in_memory_keys(profile, value_size)
        shape = {"keys": keys, "value_size": value_size, "concurrency": 1,
                 "distribution": "uniform",
                 "mix": cloud_campaign.mix(read=100)}
        for repeat in _repeat_range(profile):
            source = _cell(jobs, profile, "q1",
                           f"read-uniform-s{value_size}-c1-o1", owners=1,
                           backend=distributed_backend(profile), shape=shape,
                           repeat=repeat)
            _paired(jobs, [source], profile)
            if value_size in profile["memory_pack_sizes"]:
                _arm_cell(jobs, source, "q1")
    if not profile.get("memory_put", True):
        return jobs
    keys = in_memory_keys(profile, 8192)
    shape = {"keys": keys, "value_size": 8192, "concurrency": 1,
             "distribution": "uniform", "mix": cloud_campaign.mix(put=100),
             "put_key_policy": "new"}
    for repeat in _repeat_range(profile):
        source = _cell(jobs, profile, "q1", "put-new-s8192-c1-o1", owners=1,
                       backend=distributed_backend(profile), shape=shape,
                       repeat=repeat)
        _paired(jobs, [source], profile)
    return jobs


def diag_poll_jobs(profile):
    """Polling A/B at c1 and c16: read, put and get_many on one owner."""
    if not profile.get("diag_poll"):
        return []
    jobs = []
    keys = in_memory_keys(profile, 1024)
    for name in DIAG_POLL_MIXES:
        mix = NEXT_MIXES[name]
        for concurrency in DIAG_POLL_CONCURRENCY:
            label = f"diag-poll-{name}-s1024-c{concurrency}-o1"
            shape = _scaling_shape(keys, mix, concurrency)
            shape.update(live_io_queues=4, live_inline_reads=True,
                         live_poll_queues=0, live_polled_writes=False)
            control = _cell(jobs, profile, "q1", label, owners=1,
                            backend=distributed_backend(profile), shape=shape)
            _paired(jobs, [control], profile)
            _poll_arm(jobs, control, "q1", queues=DIAG_POLL_QUEUES,
                      polled_writes=True)
            if (profile.get("spin_arm")
                    and (name, concurrency) in DIAG_SPIN_TARGETS):
                _spin_arm(jobs, control, "q1")
    return jobs


def diag_kernel_jobs(profile):
    """The NVMe-oF floor and stage-trace cells (KernelPath's schema)."""
    if not profile.get("kernel_cells"):
        return []
    jobs = []

    def add(case_kind, label, **fields):
        job = _base(distributed_backend(profile), 1)
        job.update(case_kind=case_kind, transport="rdma", owner_index=0,
               nvmeof_route="live", nvmeof_target="kernel",
                   measurement_operations=0, warmup_operations=0,
                   measurement_seconds=0, warmup_seconds=0,
                   fair_question="q1", fair_label=label, fair_role="source",
                   fair_family="mem", cohort="q1", **fields)
        selection = cell_selection(profile, "q1", 1,
                                   distributed_backend(profile))
        return cloud_campaign._clone_job(
            jobs, selection, job, selection,
            case_label=f"q1-{label}",
            profile=f"{selection}-q1-{label}-{job['backend']}-r0", repeat=0)

    for rw in ("read", "write"):
        for poll in DIAG_FLOOR_POLL:
            add("nvmeof_floor", f"kernel-floor-{rw}-poll{poll}",
                io_mode="interrupt" if poll == 0 else "polled",
                queue_geometry={"io_queues": 4, "queue_size": 128,
                                "poll_queues": poll},
                workload={"rw": rw, "bs": 4096, "iodepth": [1, 4, 16],
                          "numjobs": 1, "direct": True, "runtime_s": 30,
                          "ramp_s": 5},
                warm={"namespace_bytes": 67108864}, timeout_s=180)
    for rw in ("read",):
        for poll in DIAG_TRACE_POLL:
            add("nvmeof_stage_trace", f"kernel-trace-{rw}-poll{poll}",
                roles=["coordinator", "owner"],
                io_mode="interrupt" if poll == 0 else "polled",
                queue_geometry={"io_queues": 4, "queue_size": 128,
                                "poll_queues": poll},
                workload={"rw": rw, "bs": 4096, "iodepth": 1,
                          "numjobs": 1, "operations": 20000},
                trace={"buffer_kb": 16384, "clock": "mono", "window_s": 10,
                       "events": ["nvme_setup_cmd", "nvme_complete_rq",
                                  "nvmet_req_init", "nvmet_req_complete"]},
                timeout_s=300)
    return jobs


def diag_publication_batch_jobs(profile):
    """The Q5 batch-32 c16 publication arm: D control, P arm, native twin.

    The frame-write analysis found no frame-write defect and put the client
    share on the serial publication arm, so this is the batch shape that
    carried the 555 us frame write at c16.
    """
    if not profile.get("publication_batch"):
        return []
    jobs = []
    keys = in_memory_keys(profile, 1024)
    shape = {"keys": keys, "value_size": 1024, "concurrency": 16,
             "batch_size": 32, "distribution": "uniform",
             "mix": cloud_campaign.mix(put_batch=100),
             # The owner completes batches up to 32 operations by default.
             "batch_limits": {"max_operations": 32,
                              "max_encoded_bytes": max(3 * 1024**2,
                                                       (1024 + 64) * 32 + 4096)},
             "put_key_policy": "new",
             "remote_config_overrides": copy.deepcopy(
                 PUBLICATION_CONTROL_OVERRIDES)}
    for repeat in _repeat_range(profile):
        control = _cell(jobs, profile, "q5", "diag-pub-batch32-c16-o1",
                        owners=1, backend=distributed_backend(profile),
                        shape=shape, repeat=repeat)
        _paired(jobs, [control], profile)
        # Same switch id and label as the sealed diag1 matrix; only the
        # override values differ (P-only: the parallel switch alone).
        _publication_arm(jobs, control, "q5",
                         overrides=PUBLICATION_ONLY_OVERRIDES)
    return jobs


DIAG_BUILDERS = (diag_poll_jobs, next_q2_jobs, next_memory_jobs,
                 next_q6_jobs, next_publication_jobs,
                 diag_publication_batch_jobs, diag_kernel_jobs)
NEXT_BUILDERS = (next_q1_jobs, next_publication_jobs, next_poll_jobs,
                 next_spin_ab_jobs, next_get_many_poll_jobs, next_q2_jobs,
                 next_q5_jobs, next_q6_jobs, next_memory_jobs)

REDUCED_BUILDERS = (next_publication_jobs, next_poll_jobs, next_spin_ab_jobs,
                    next_get_many_poll_jobs, next_q2_jobs, next_q5_jobs,
                    next_q6_jobs, reduced_kernel_jobs)
DEFAULT_BUILDERS = (q1_jobs, q2_jobs, q3_jobs, q4_jobs, q5_jobs, q6_jobs,
                    five_owner_jobs)


def matrix(profile_name, *, include_pack=True):
    """The exact cell list of one profile, sources and native twins.

    `include_pack=False` prices the campaign without its frame-packing arm; the
    arm's delta is then exact rather than an estimate.
    """
    if profile_name == "parallel":
        import parallel_campaign
        return parallel_campaign.matrix(include_pack=include_pack)
    if profile_name == "parallel-pack":
        import parallel_pack_campaign
        return parallel_pack_campaign.matrix(include_pack=include_pack)
    if profile_name == "parallel-pack-wide":
        import parallel_pack_campaign
        return parallel_pack_campaign.wide_matrix(include_pack=include_pack)
    if profile_name == "device-tier":
        import device_tier_campaign
        return device_tier_campaign.matrix()
    if profile_name == "device-ra":
        import device_ra_campaign
        return device_ra_campaign.matrix()
    if profile_name in ("next-fleet", "sui-restore"):
        import next_fleet_campaign
        return next_fleet_campaign.matrix(profile_name)
    profile = profile_for(profile_name)
    omitted = set(profile.get("omit_questions", ()))
    jobs = []
    if profile.get("builder") == "next":
        builders = NEXT_BUILDERS
    elif profile.get("builder") == "reduced":
        builders = REDUCED_BUILDERS
    elif profile.get("builder") == "diag":
        builders = DIAG_BUILDERS
    else:
        builders = DEFAULT_BUILDERS
    for builder in builders:
        jobs.extend(job for job in builder(profile)
                    if job["fair_question"] not in omitted)
    if not include_pack:
        jobs = [job for job in jobs if job.get("fair_role") != "pack_arm"]
    if profile.get("builder") in ("next", "diag"):
        # The window packer fills in order. Longest first keeps the residual
        # window small, which is the difference between four and five windows
        # on the same cells. Within a window the emitted order is kept.
        jobs.sort(key=cell_slot_seconds, reverse=True)
    return jobs


def validate_matrix(profile_name, jobs=None):
    """Admit the matrix shape; refuse a cell the plan or the harness cannot run."""
    profile = profile_for(profile_name)
    jobs = matrix(profile_name) if jobs is None else jobs
    if profile_name in ("device-tier", "device-ra", "next-fleet", "sui-restore"):
        if not jobs:
            raise ValueError("fair matrix is empty")
        ids = [job["case_id"] for job in jobs]
        if len(ids) != len(set(ids)):
            raise ValueError("duplicate fair case ID")
        return {"profile": profile_name, "launchable": profile["launchable"],
                "cells": len(jobs)}
    if not jobs:
        raise ValueError("fair matrix is empty")
    ids = [job["case_id"] for job in jobs]
    if len(ids) != len(set(ids)):
        raise ValueError("duplicate fair case ID")
    for job in jobs:
        _validate_cell(profile, job)
    _validate_twins(jobs, profile)
    _validate_profile(profile, jobs)
    return {"profile": profile_name, "launchable": profile["launchable"],
            "cells": len(jobs)}


def cell_rows(job):
    """Rows one cell can write: a sealed dataset has no preload rows."""
    preload = 0 if job.get("dataset_kind") == "sealed" else job.get("keys", 0)
    return (preload + job.get("warmup_operations", 0)
            + job.get("measurement_operations", 0))


def _validate_cell(profile, job):
    if job.get("case_kind") in DIAG_KERNEL_CASE_KINDS:
        if profile["name"] not in ("diag1", "next-reduced"):
            raise ValueError("kernel path cells are admitted only in diag1")
        if job.get("backend") not in ("tidehunter_nvme_rdma",
                                      "tidehunter_nvme_tcp"):
            raise ValueError("kernel path cell must use the distributed backend")
        if job.get("owner_count") != 1 or job.get("measurement_operations") != 0:
            raise ValueError("kernel path cell is one bounded one-owner cell")
        required = ["transport", "owner_index", "io_mode", "queue_geometry",
                    "workload", "timeout_s"]
        required += (["roles", "trace"]
                     if job["case_kind"] == "nvmeof_stage_trace" else ["warm"])
        missing = [name for name in required if name not in job]
        if missing:
            raise ValueError("kernel path cell lacks: " + ", ".join(missing))
        return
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
    if job.get("frame_packing") is not None:
        if job["frame_packing"] != PACK_ARM or job.get("fair_role") != "pack_arm":
            raise ValueError("frame packing is admitted only on a pack arm")
        if job.get("fair_question") == "q2" and mix.get("put") != 100:
            raise ValueError("the Q2 pack arm covers single-put cells only")
        if (job.get("fair_question") == "q1"
                and not (mix.get("read") == 100 or mix.get("put") == 100)):
            raise ValueError("the Q1 pack arm covers pure-read or pure-put cells only")
    if job.get("fair_role") == "pack_arm" and "frame_packing" not in job:
        raise ValueError("a pack arm must state frame_packing")
    if job.get("fair_role") in ("publication_arm", "poll_arm", "spin_arm"):
        arm = job.get("fair_arm")
        if arm == PUBLICATION_ARM:
            if job.get("fair_question") == "q5":
                if job.get("remote_config_overrides") != PUBLICATION_ONLY_OVERRIDES:
                    raise ValueError("batch publication arm lacks the P-only overrides")
            elif job.get("remote_config_overrides") != PUBLICATION_ARM_OVERRIDES:
                raise ValueError("publication arm lacks the reviewed P overrides")
        elif arm == SPIN_ARM:
            if job.get("remote_config_overrides") != SPIN_ARM_OVERRIDES:
                raise ValueError("spin arm lacks the reviewed spin budgets")
            if job.get("live_poll_queues") not in (None, 0):
                raise ValueError("spin arm must keep its poll-0 control")
        elif arm == INBOX_SPIN_ARM:
            if job.get("remote_config_overrides") != INBOX_SPIN_OVERRIDES:
                raise ValueError("inbox spin arm lacks the reviewed spin budget")
            if job.get("live_poll_queues") not in (None, 0):
                raise ValueError("inbox spin arm must keep its poll-0 control")
        elif arm == POLL_ARM:
            if job.get("live_poll_queues") not in (NEXT_POLL_QUEUES,
                                                   NEXT_GET_MANY_POLL_QUEUES):
                raise ValueError("poll arm lacks the reviewed queue geometry")
        else:
            raise ValueError("engine arm role names no reviewed arm")
    elif job.get("fair_arm") not in (None, PACK_ARM):
        raise ValueError("an arm switch is admitted only on its arm role")
    if job.get("fair_role") == "pack_arm" and job.get("fair_arm") != PACK_ARM:
        raise ValueError("a pack arm must name the frame-packing switch")
    allowed_owners = set(profile["owners"])
    if job.get("fair_subset"):
        allowed_owners |= set(profile.get("subset_owners", ()))
    if job.get("case_kind") == "mainnet_replay":
        if job.get("checkpoint_pipeline_depth") not in profile["replay_depths"]:
            raise ValueError("replay depth is outside the profile")
        if job.get("owner_count", profile["owners"][0]) not in allowed_owners:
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
    if rate and profile.get("ladder_client_shards"):
        if job.get("client_shards") != profile["ladder_client_shards"]:
            raise ValueError("open-loop cell must use the profile client shard count")
        capacity = (job.get("execution") or {}).get("queue_capacity")
        if capacity != profile["ladder_queue_capacity"]:
            raise ValueError("open-loop cell must use the profile admission bound")
    if rate and warmup_seconds and job["warmup_operations"] <= rate * warmup_seconds:
        raise ValueError("open-loop warm-up ceiling does not cover the window")
    if job["measurement_operations"] <= 0:
        raise ValueError("fair cell needs a positive measurement ceiling")
    dataset_bytes = job["keys"] * job["value_size"]
    if is_desktop(profile):
        if job.get("dataset_kind") != "in_memory":
            raise ValueError("the desktop profile rehearses in-memory datasets only")
        if dataset_bytes > profile["in_memory_bytes"]:
            raise ValueError("desktop dataset exceeds its 4 GiB bound")
        if job.get("owner_count", profile["owners"][0]) not in allowed_owners:
            raise ValueError("desktop owner count is outside the profile")
        if job["repeat"] != 0:
            raise ValueError("the desktop profile has one repetition")
    else:
        if job.get("owner_count", profile["owners"][0]) not in profile["owners"]:
            raise ValueError("cloud owner count is outside the plan")
        if job.get("dataset_kind") == "sealed" and not isinstance(job.get("sealed_dataset"), dict):
            raise ValueError("a sealed dataset needs its controller identity")
        if job.get("dataset_kind") not in ("in_memory", "sealed"):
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


def _validate_twins(jobs, profile):
    by_id = {job["case_id"]: job for job in jobs}
    sources = [job for job in jobs if job.get("fair_role") == "source"]
    twins = [job for job in jobs if job.get("fair_role") == "native_twin"]
    twin_sources = {job["fair_twin_source"] for job in twins}
    if len(twins) != len(twin_sources):
        raise ValueError("duplicate native twin")
    # A distributed cell has exactly one native twin; a native cell is itself
    # the single-host comparison and needs none.
    expected = {job["case_id"] for job in sources
                if job["backend"] != "native"
                and job.get("case_kind") not in DIAG_KERNEL_CASE_KINDS}
    if twin_sources != expected:
        raise ValueError("every distributed fair cell needs exactly one native twin")
    for twin in twins:
        source = by_id.get(twin["fair_twin_source"])
        if source is None:
            raise ValueError("native twin names an unknown source cell")
        _admit_twin_equality(source, twin, profile)
    packs = [job for job in jobs if job.get("fair_role") == "pack_arm"]
    arms = [job for job in jobs
            if job.get("fair_role") in ("publication_arm", "poll_arm")]
    if twin_sources & {job["case_id"] for job in packs + arms}:
        raise ValueError("an engine arm must not carry a native twin")
    for pack in packs:
        control = by_id.get(pack.get("fair_control_case"))
        if control is None or control.get("fair_role") != "source":
            raise ValueError("frame-packing arm names an unknown Off control")
        if control["case_id"] not in twin_sources:
            raise ValueError("frame-packing control lacks its native twin")
        _admit_pack_equality(control, pack)
    for arm in arms:
        control = by_id.get(arm.get("fair_control_case"))
        if control is None or control.get("fair_role") != "source":
            raise ValueError("engine arm names an unknown control")
        if control["case_id"] not in twin_sources:
            raise ValueError("engine arm control lacks its native twin")
        _admit_arm_equality(control, arm)


def _admit_arm_equality(control, arm):
    """Only the arm switch and the identity may differ from the control."""
    for field, value in control.items():
        if field in ARM_IDENTITY:
            continue
        if arm.get(field) != value:
            raise ValueError(f"engine arm differs in a matched field: {field}")
    extra = set(arm) - set(control) - ARM_IDENTITY
    if extra:
        raise ValueError("engine arm added fields: " + ", ".join(sorted(extra)))


def _admit_pack_equality(control, pack):
    """Only the frame-packing switch and the identity may differ from Off."""
    if pack.get("frame_packing") != PACK_ARM:
        raise ValueError("frame-packing arm does not request pack")
    if "frame_packing" in control:
        raise ValueError("Off control already names a frame packing")
    for field, value in control.items():
        if field in PACK_IDENTITY:
            continue
        if pack.get(field) != value:
            raise ValueError(f"frame-packing arm differs in a matched field: {field}")
    extra = set(pack) - set(control) - PACK_IDENTITY
    if extra:
        raise ValueError("frame-packing arm added fields: " + ", ".join(sorted(extra)))


def _admit_twin_equality(source, twin, profile):
    """Twins differ only in the documented backend and identity fields."""
    for field, value in TWIN_REPLACED.items():
        if twin.get(field) != value:
            raise ValueError("native twin does not name the native backend")
    for field in TWIN_DROPPED:
        if field in twin:
            raise ValueError(f"native twin kept a distributed-only field: {field}")
    # The one reviewed deviation: a native replay's wall-clock gate is lower
    # while repetitions, trace and every work field stay matched.
    gate = twin.get("case_kind") == "mainnet_replay" and twin["backend"] == "native"
    native_gate = replay_native_gate(profile)
    for field in source:
        if field in TWIN_DROPPED or field in TWIN_REPLACED or field in TWIN_IDENTITY:
            continue
        if gate and field == "minimum_measurement_seconds":
            if twin.get(field) != native_gate:
                raise ValueError("native replay minimum differs from the reviewed gate")
            continue
        if twin.get(field) != source[field]:
            raise ValueError(f"native twin differs in a matched field: {field}")
    extra = (set(twin) - set(source) - set(TWIN_REPLACED) - TWIN_IDENTITY
             - TWIN_OPTIONAL - (TWIN_GATE_ONLY if gate else frozenset()))
    if extra:
        raise ValueError("native twin added fields: " + ", ".join(sorted(extra)))
    if gate and twin.get("replay_source_minimum_seconds") != source.get(
            "minimum_measurement_seconds"):
        raise ValueError("native replay does not record the leased gate")
    if (twin["fair_question"] != source["fair_question"]
            or twin["fair_label"] != source["fair_label"]):
        raise ValueError("native twin changes its plan identity")


def _validate_profile(profile, jobs):
    questions = {job["fair_question"] for job in jobs}
    omitted = set(profile.get("omit_questions", ()))
    expected = {"q1", "q2", "q5", "q6"} - omitted
    if profile["name"] in ("cloud", "cloud-fit"):
        expected |= {"q3", "q4"} - omitted
    if not expected <= questions:
        raise ValueError("fair matrix is missing a plan question")
    if questions & omitted:
        raise ValueError("fair matrix kept an omitted plan question")
    if profile["name"] == "cloud-fit":
        # A cut may only remove cells from the approved matrix. The full
        # cloud matrix is the reference, never the other way round.
        def identity(job):
            return (job["fair_question"], job["fair_label"], job["backend"],
                    job.get("owner_count"), job["repeat"])
        approved = {identity(job) for job in matrix("cloud")}
        extra = [job["case_id"] for job in jobs if identity(job) not in approved]
        if extra:
            raise ValueError("a trimmed fair profile adds cells outside the approved matrix")
    if is_desktop(profile):
        if any(job["keys"] * job["value_size"] > DESKTOP_IN_MEMORY_BYTES
               for job in jobs if job.get("case_kind") != "mainnet_replay"):
            raise ValueError("desktop matrix exceeds its dataset bound")
        owners = {job["owner_count"] for job in jobs if "owner_count" in job}
        allowed = set(profile["owners"]) | set(profile.get("subset_owners", ()))
        if owners - allowed:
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
    return replay_cell_config(job, case_root, backend_options(job, case_root),
                              source_revision)


def replay_cell_config(job, case_root, options, source_revision=None):
    """ReplayConfig of one cell over the native adapter options.

    The limits cover the trace cost of the cell's repetitions and do not
    depend on the backend options, so one builder states them for the native
    twin and for the configuration admission of either backend.
    """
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
        "limits": {**cloud_campaign.replay_limits(job["repetitions"], fixture),
                   "deadline_seconds": 600,
                   "shutdown_grace_seconds": 20},
    }
    config["backend"] = {"kind": "native", "options": options}
    if source_revision is not None:
        config["source_revision"] = source_revision
    return config


def packaged_admission_binary(package_dir):
    """The kv-research of a sealed package root or of a bare package tree."""
    for candidate in (Path(package_dir) / "package/runtime/bin/kv-research",
                      Path(package_dir) / "runtime/bin/kv-research"):
        if candidate.is_file():
            return candidate
    raise ValueError(
        "configuration admission needs the packaged kv-research under "
        + str(package_dir))


def admit_replay_cells(profile_names, binary, workdir=None):
    """Admit every replay cell of the profiles with the packaged binary.

    `kv-research --config FILE --validate-config` is the configuration-only
    admission of the engine (`ReplayConfig::admit_configuration`): it loads the
    trace and rejects a cell whose repetitions exceed its limits, without a
    host or a backend. The three replay limits and the node-database selection
    do not depend on the backend options the fleet prepares, so one
    native-option config per cell carries the exact workload and limits; a
    ceiling below the cell's cost fails here, not in its window.
    """
    binary = Path(binary)
    if not binary.is_file():
        raise ValueError("configuration admission needs the packaged kv-research: "
                         + str(binary))
    environment = dict(os.environ)
    libraries = binary.parent.parent / "lib"
    if libraries.is_dir():
        existing = environment.get("LD_LIBRARY_PATH")
        environment["LD_LIBRARY_PATH"] = os.pathsep.join(
            [str(libraries), existing] if existing else [str(libraries)])
    admitted = []
    with tempfile.TemporaryDirectory(dir=workdir) as root:
        for profile_name in profile_names:
            for job in matrix(profile_name):
                if job.get("case_kind") != "mainnet_replay":
                    continue
                case_root = Path(root) / profile_name / job["case_id"]
                case_root.mkdir(parents=True)
                native = dict(job, backend="native")
                config = replay_cell_config(
                    native, case_root, backend_options(native, case_root),
                    source_revision="configuration-admission")
                path = case_root / "config.json"
                path.write_text(json.dumps(config, sort_keys=True) + "\n")
                result = subprocess.run(
                    [str(binary), "--config", str(path), "--validate-config"],
                    capture_output=True, text=True, timeout=600, env=environment)
                if result.returncode:
                    raise ValueError(
                        f"replay cell {job['case_id']} fails configuration admission: "
                        + (result.stderr.strip() or result.stdout.strip()))
                admitted.append(job["case_id"])
    return {"profiles": list(profile_names), "replay_cells": admitted}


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


# ---------------------------------------------------------------------------
# Cloud fleet planning
#
# One fleet is one host layout: a one-host native twin or a coordinator plus
# 1, 2 or 5 owners. The existing campaign route serves one fleet per run, so a
# fleet is split into consecutive windows of at most five hours; each window
# reserves its own budget receipt and lease. The rates below are planning
# bounds from the campaign-B measurements (local://GcpCampaignB-report.md):
# native fill 1.33M puts/s at 64 B and 0.74M/s at 1 KiB; distributed fill
# 119k puts/s at 1 KiB; closed-loop reads 610k/s native and 98k/s distributed
# at 1 KiB. They are not results; the dry run uses them to bound fleet-hours.
FLEET_MACHINE = CLOUD_MACHINE
FLEET_OVERHEAD_SECONDS = 45 * 60
IN_MEMORY_CELL_OVERHEAD_SECONDS = 100
# One cell's slot also carries systemd start/stop, checkpoint export and the
# slot gate: campaign-B window-1 attempt 5 measured 585.8 s slot against a
# 496.4 s case span for the 64 B read c1 cell (CAMPAIGN-LOG.md), 89.4 s.
SLOT_CELL_OVERHEAD_SECONDS = 90
SEALED_CELL_OVERHEAD_SECONDS = 300
REPLAY_CELL_SECONDS = 660
SEALED_PREPARE_BYTES_PER_SECOND = 120 * 1024**2
SEALED_NATIVE_PREPARE_BYTES_PER_SECOND = 400 * 1024**2
# Closed-loop c1 rates in calls/s, measured on campaign-B GCP cells:
# w4-k-cells.md (distributed) and w4-k-twin-cells.md (native). Per-caller
# rates are the c8/c16 measurements divided by their caller count; get_many
# rates come from the many8-1k c8 (55k calls/s) and many32-8k c16 (23k calls/s)
# cells scaled to 32-key calls. Concurrency multiplies the rate (Little's law
# between the measured c1 and c8/c16 points).
C1_READ = {
    ("native", 64): 76_000, ("native", 512): 60_000,
    ("native", 1024): 60_000, ("native", 8192): 40_000,
    ("distributed", 64): 12_000, ("distributed", 512): 10_000,
    ("distributed", 1024): 11_800, ("distributed", 8192): 8_000,
}
C1_PUT = {
    ("native", 64): 55_000, ("native", 512): 45_000,
    ("native", 1024): 35_000, ("native", 8192): 10_000,
    ("distributed", 64): 12_000, ("distributed", 512): 10_000,
    ("distributed", 1024): 12_000, ("distributed", 8192): 8_000,
}
C1_GET_MANY = {
    ("native", 64): 12_000, ("native", 512): 10_000,
    ("native", 1024): 8_000, ("native", 8192): 3_000,
    ("distributed", 64): 4_000, ("distributed", 512): 3_000,
    ("distributed", 1024): 1_700, ("distributed", 8192): 1_400,
}
C1_BATCH = {("native", 32): 8_000, ("native", 256): 2_000,
            ("distributed", 32): 2_000, ("distributed", 256): 500}


RELOCATION = cloud_campaign.RELOCATION_EVIDENCE
FAMILY_ORDER = {"mem": 0, "mem24": 1, "q4": 2, "q3": 3}


def is_fair_selection(selection):
    return isinstance(selection, str) and selection.startswith("fair_")


def selection_profile(selection):
    """The profile one fair selection names."""
    if not is_fair_selection(selection):
        raise ValueError("not a fair selection: " + str(selection))
    if selection == "fair_desktop":
        return "desktop"
    for name, prefix in sorted(
            ((name, PROFILES[name].get(
                "selection_prefix", "fair_" + name.replace("-", "") + "_"))
             for name in PROFILES),
            key=lambda item: (-len(item[1]), item[0])):
        if selection.startswith(prefix):
            return name
    raise ValueError("fair selection names no profile: " + selection)


def fleet_cells(selection, drops=()):
    """The exact ordered cells of one fleet, from the profile matrix.

    A parallel-pack window records its drop set in the spec; the cells the
    guest runs must be built with the same drops, or the matrix digest differs
    from `spec["matrix_sha256"]` and dropped cases still run.
    """
    profile_name = selection_profile(selection)
    drops = tuple(drops)
    if profile_name == "parallel":
        if drops:
            raise ValueError("the parallel profile has no drop order")
        import parallel_campaign
        return parallel_campaign.fleet_cells(selection)
    if profile_name == "parallel-pack":
        import parallel_pack_campaign
        return parallel_pack_campaign.fleet_cells(selection, drops)
    if profile_name == "parallel-pack-wide":
        import parallel_pack_campaign
        return parallel_pack_campaign.fleet_cells(selection, drops)
    if profile_name == "device-tier":
        if drops:
            raise ValueError("the device-tier profile has no drop order")
        import device_tier_campaign
        return device_tier_campaign.fleet_cells(selection)
    if profile_name == "device-ra":
        if drops:
            raise ValueError("the device-ra profile has no drop order")
        import device_ra_campaign
        return device_ra_campaign.fleet_cells(selection)
    if profile_name in ("next-fleet", "sui-restore"):
        if drops:
            raise ValueError("the next-fleet profile has no drop order")
        import next_fleet_campaign
        return next_fleet_campaign.fleet_cells(selection)
    if drops:
        raise ValueError("fair profile has no drop order: " + selection)
    jobs = [job for job in matrix(profile_name) if job["selection"] == selection]
    if not jobs:
        raise ValueError("fair selection has no cells: " + selection)
    return jobs


@functools.lru_cache(maxsize=None)
def _reviewed_index(profile_name):
    """Canonical job documents by case ID, built once per profile.

    `active_owner_count` and `validate_focused_job` run for every case config;
    rebuilding the whole matrix there would be quadratic in the window size.
    """
    return {job["case_id"]: _canonical(job) for job in matrix(profile_name)}


@functools.lru_cache(maxsize=None)
def _pack_drop_index():
    """Reviewed pack cells over every reviewed drop set.

    A parallel-pack window records its drops in the spec; its cells are the
    trimmed cells of that drop set. The guest compares a case against the
    reviewed cells, so the index is the union of every reviewed drop set's
    cells (the operational drops and the fit order). The emission separately
    checks the exact window spec with `admit_guest_spec`.
    """
    import parallel_pack_campaign
    cells = []
    for fleet in parallel_pack_campaign.FLEETS:
        if fleet["key"] == "rehearsal":
            cells.extend(parallel_pack_campaign.fleet_cells(fleet["selection"]))
            continue
        for drops in parallel_pack_campaign.reviewed_drop_sets():
            cells.extend(parallel_pack_campaign.fleet_cells(
                fleet["selection"], drops))
    return {job["case_id"]: _canonical(job) for job in cells}


def admit_reviewed_case(job):
    """Admit one job against the reviewed cells of its fair fleet."""
    if not is_fair_selection(job.get("selection")):
        raise ValueError("not a fair cell")
    profile_name = selection_profile(job["selection"])
    index = (_pack_drop_index() if profile_name == "parallel-pack"
             else _reviewed_index(profile_name))
    if index.get(job["case_id"]) != _canonical(job):
        raise ValueError("fair cell differs from the reviewed fair fleet")
    return job.get("owner_count", PROFILES[profile_name]["owners"][0])


def admit_guest_spec(spec):
    """Run the guest-side admissions on the exact controller matrix of a spec.

    The emission writes no GO for a window whose guest path would refuse a
    case: the controller builder, the count and digest checks, and the per-case
    validators the guest runs before I/O all run here.
    """
    import cloud_campaign
    import cloud_controller
    jobs = cloud_controller.controller_matrix(spec)
    if spec.get("job_count") is not None and len(jobs) != spec["job_count"]:
        raise ValueError("guest matrix length differs from spec.job_count")
    if (spec.get("matrix_sha256") is not None
            and _canonical(jobs) != spec["matrix_sha256"]):
        raise ValueError("guest matrix digest differs from spec.matrix_sha256")
    for job in jobs:
        cloud_campaign.validate_case_job(job)
    return jobs


def fleet_role(job):
    """(family, owner count) of a cell; the native twin has no owner count."""
    family = job.get("fair_family") or family_for(job["fair_question"])
    if job["backend"] == "native":
        return family, 0
    return family, job["owner_count"]


def ordered_fleets(profile_name, *, include_pack=True):
    """Every fleet of one profile, in launch order, with its cells.

    Distributed fleets run before the native twins: the first distributed
    window mints the focused image receipt that the one-host native windows
    pin, so a native window never starts without its package-bound receipt.
    """
    groups = {}
    for job in matrix(profile_name, include_pack=include_pack):
        groups.setdefault(fleet_role(job), []).append(job)
    stated = profile_for(profile_name).get("fleet_order")
    if stated:
        rank = {key: index for index, key in enumerate(stated)}
        order = sorted(groups, key=lambda key: rank.get(key, len(rank)))
        # The first distributed window mints the focused image receipt that the
        # one-host native windows pin, so no native fleet may precede one.
        first_native = next((index for index, key in enumerate(order)
                             if key[1] == 0), len(order))
        if any(key[1] != 0 for key in order[first_native:]):
            raise ValueError("a native fleet must follow every distributed fleet")
    else:
        order = sorted(groups, key=lambda key: (0 if key[1] else 1,
                                               FAMILY_ORDER[key[0]], key[1]))
    return [{"family": key[0], "owners": key[1],
             "selection": cells[0]["selection"],
             "native": cells[0]["backend"] == "native",
             "hosts": 1 if key[1] == 0 else key[1] + 1,
             "cells": cells}
            for key in order for cells in [groups[key]]]


def host_setup(family):
    """Per-host page-cache caps of one family (Q4 caps the owners)."""
    setup = {"apply": True, "dirty_bytes": 2 * GIB,
             "dirty_background_bytes": 512 * 1024**2,
             "owner_page_cache_bytes": None,
             "coordinator_page_cache_bytes": None,
             "twin_page_cache_bytes": None}
    if family == "q4":
        setup["owner_page_cache_bytes"] = Q4_OWNER_PAGE_CACHE_BYTES
        setup["twin_page_cache_bytes"] = Q4_TOTAL_CACHE_BYTES
        profile = PROFILES["cloud"]["windows"]["q4_memory_matched"]
        setup["dirty_bytes"] = profile["dirty_bytes"]
        setup["dirty_background_bytes"] = profile["dirty_background_bytes"]
    return setup


def _canonical(value):
    return hashlib.sha256(json.dumps(value, sort_keys=True,
                                     separators=(",", ":")).encode()).hexdigest()


def cloud_spec(selection):
    """The reviewed specification of one fair fleet for `manual_campaign.run`.

    A window of this fleet states its own `reservation_hours` and
    `hard_deadline_seconds`; every other field is pinned here. The parallel
    profile owns its three window documents in `parallel_campaign`.
    """
    if selection_profile(selection) == "parallel":
        import parallel_campaign
        return parallel_campaign.cloud_spec(selection)
    if selection_profile(selection) in ("parallel-pack", "parallel-pack-wide"):
        import parallel_pack_campaign
        return parallel_pack_campaign.cloud_spec(selection)
    if selection_profile(selection) == "device-tier":
        import device_tier_campaign
        return device_tier_campaign.cloud_spec(selection)
    if selection_profile(selection) == "device-ra":
        import device_ra_campaign
        return device_ra_campaign.cloud_spec(selection)
    if selection_profile(selection) in ("next-fleet", "sui-restore"):
        import next_fleet_campaign
        return next_fleet_campaign.cloud_spec(selection)
    cells = fleet_cells(selection)
    fleet = next(item for item in ordered_fleets(selection_profile(selection))
                 if item["selection"] == selection)
    spec = {
        "schema_version": 1, "suite": "kv",
        # One standard package serves every fair window: a distributed window
        # runs the campaign-B live mode and mints the full receipt; a one-host
        # window keeps the native-twin mode.
        "mode": "native-twin" if fleet["native"] else "standard-with-live-nvmeof",
        "selection": selection,
        "matrix_sha256": _canonical(cells),
        "job_count": len(cells), "max_cases": len(cells),
        # The matrix carries repetitions as distinct case identities; the
        # controller runs each case once.
        "seed": 1775, "repeats": 1,
        "backends": ["native"] if fleet["native"] else ["tidehunter_nvme_rdma"],
        "keys": 4096, "direct_control_arm": True,
        "machine_type": FLEET_MACHINE,
        "case_deadline_seconds": 1800,
        "hard_deadline_seconds": WINDOW_MAX_HOURS * 3600,
        "export_reserve_seconds": EXPORT_RESERVE_SECONDS,
        "max_extension_seconds": MAX_EXTENSION_SECONDS,
        "reservation_hours": WINDOW_MAX_HOURS,
        "owner_hosts": fleet["owners"],
        "continue_on_case_failure": True, "max_failed_cases": 0,
        "case_telemetry": True,
        "host_setup": host_setup(fleet["family"]),
    }
    memory = PROFILES[selection_profile(selection)].get("memory_mib")
    if memory is not None:
        # Every process of this window takes the same cap; the runtime applies
        # it as server and client MemoryMax in MiB.
        spec["fleet_memory_mib"] = int(memory)
    if fleet["native"]:
        spec["native_twin"] = {"native_wal_geometry": "native_default"}
    replay = replay_review.policy(cells)
    if replay:
        spec["replay_memory"] = replay
    return spec


def admit_spec(spec):
    """Admit one reviewed fair window and return its ordered cells."""
    if not isinstance(spec, dict) or not is_fair_selection(spec.get("selection")):
        raise ValueError("fair window specification required")
    selection = spec["selection"]
    if selection_profile(selection) == "parallel":
        import parallel_campaign
        return parallel_campaign.admit_spec(spec)
    if selection_profile(selection) in ("parallel-pack", "parallel-pack-wide"):
        import parallel_pack_campaign
        return parallel_pack_campaign.admit_spec(spec)
    if selection_profile(selection) == "device-tier":
        import device_tier_campaign
        return device_tier_campaign.admit_spec(spec)
    if selection_profile(selection) == "device-ra":
        import device_ra_campaign
        return device_ra_campaign.admit_spec(spec)
    if selection_profile(selection) in ("next-fleet", "sui-restore"):
        import next_fleet_campaign
        return next_fleet_campaign.admit_spec(spec)
    base = cloud_spec(selection)
    hours = spec.get("reservation_hours")
    if type(hours) is not int or not WINDOW_MIN_HOURS <= hours <= WINDOW_MAX_HOURS:
        raise ValueError("fair window reservation must be 2 to 6 hours")
    expected = {**base, "reservation_hours": hours,
                "hard_deadline_seconds": hours * 3600}
    if json.dumps(spec, sort_keys=True, separators=(",", ":")) != json.dumps(
            expected, sort_keys=True, separators=(",", ":")):
        raise ValueError("an exact reviewed fair fleet specification is required")
    cells = fleet_cells(selection)
    if (len(cells) != spec["job_count"]
            or _canonical(cells) != spec["matrix_sha256"]):
        raise ValueError("fair fleet matrix differs from the reviewed specification")
    return cells


def _c1_rate(job, *, kind=None):
    kind = kind or ("native" if job["backend"] == "native" else "distributed")
    mix = job.get("mix") or {}
    value_size = job["value_size"]
    if mix.get("put_batch"):
        return C1_BATCH[(kind, job["batch_size"])]
    if mix.get("get_many"):
        return C1_GET_MANY[(kind, value_size)]
    if mix.get("put") and mix.get("read"):
        return min(C1_PUT[(kind, value_size)], C1_READ[(kind, value_size)])
    if mix.get("put"):
        return C1_PUT[(kind, value_size)]
    return C1_READ[(kind, value_size)]


def _operation_rate(job):
    """Closed-loop throughput at this cell's concurrency (Little's law)."""
    return _c1_rate(job) * max(1, int(job.get("concurrency", 1)))


def sealed_prepare_seconds(job):
    """One prepared dataset per source, priced once per fleet."""
    if job.get("dataset_kind") != "sealed":
        return 0
    rate = (SEALED_NATIVE_PREPARE_BYTES_PER_SECOND
            if job["backend"] == "native" else SEALED_PREPARE_BYTES_PER_SECOND)
    return job["keys"] * job["value_size"] / rate


def cell_slot_seconds(job):
    """The billed slot time of one cell: its case span plus slot overhead."""
    return cell_seconds(job) + SLOT_CELL_OVERHEAD_SECONDS


def cell_seconds(job):
    """Planning bound of one cell's case wall-clock time on its fleet."""
    if job.get("case_kind") in DIAG_KERNEL_CASE_KINDS:
        return job["timeout_s"] + IN_MEMORY_CELL_OVERHEAD_SECONDS
    if job.get("case_kind") == "mainnet_replay":
        return job.get("fair_replay_cell_seconds", REPLAY_CELL_SECONDS)
    kind = "native" if job["backend"] == "native" else "distributed"
    preload = 0
    if job.get("dataset_kind") != "sealed":
        preload = job["keys"] / (_c1_rate({**job, "mix": {"put": 100}},
                                          kind=kind) * 8)
    else:
        # The reopen verifies every key before the measured phase.
        preload = job["keys"] / (_c1_rate({**job, "mix": {"read": 100}},
                                          kind=kind) * 8)
    if job.get("measurement_seconds"):
        active = job["measurement_seconds"] + (job.get("warmup_seconds") or 0)
    else:
        active = ((job.get("warmup_operations") or 0)
                  + job.get("measurement_operations", 0)) / _operation_rate(job)
    overhead = (SEALED_CELL_OVERHEAD_SECONDS if job.get("dataset_kind") == "sealed"
                else IN_MEMORY_CELL_OVERHEAD_SECONDS)
    return preload + active + overhead


def export_seconds(case_count):
    """Modeled export time of one window of `case_count` cells."""
    return EXPORT_BASE_SECONDS + EXPORT_CELL_SECONDS * int(case_count)


def _pack(cells, limit):
    """Greedy windows of at most `limit` seconds of modeled cell time."""
    windows, current, total = [], [], 0.0
    for cell in cells:
        cost = cell_slot_seconds(cell)
        if current and total + cost > limit:
            windows.append(current)
            current, total = [], 0.0
        current.append(cell)
        total += cost
    if current:
        windows.append(current)
    return windows


def _reservation_hours(cell_seconds_total):
    modeled = cell_seconds_total + FLEET_OVERHEAD_SECONDS
    hours = max(WINDOW_MIN_HOURS, -(-int(modeled) // 3600))
    return min(WINDOW_MAX_HOURS, hours)


# Window 5 refused its first native q6 replay document at typed admission after
# 16 q2/q5 cells completed. The reviewed remainder runs only the twelve native
# q6 replay twins; every other native cell, including the sixteen completed
# ones, stays in its skip set. A rebuilt package changes the source tree digest
# and `admit_window_budget` refuses resume evidence across trees, so the
# remainder carries its own reviewed skip set instead of `resume_from`.
REMAINDER_WINDOWS = {
    "fair_cloudfit_mem_native": (("fair_question", "q6"),
                                 ("case_kind", "mainnet_replay")),
    # Window 2 of the reduced campaign stopped at the first depth-4
    # eight-caller cell: its 14.531 s measurement was shorter than the 15 s
    # gate. Depth 4 compares its serial arm with the eight-caller arm under
    # identical conditions, so both arms repeat at the raised count instead of
    # pairing 4,096 repetitions against 6,144; the other 30 cells are skipped.
    "fair_nextreduced_mem_1": (("fair_question", "q6"),
                               ("case_kind", "mainnet_replay")),
    # The native window runs the six native twins of those two arms. Its other
    # 36 cells share the window with replay documents that cannot be admitted
    # at the raised count, and a rebuilt package changes the source tree
    # digest, so the remainder states its own reviewed skip set for the same
    # reason as the distributed one.
    "fair_nextreduced_mem_native": (("fair_question", "q6"),
                                    ("case_kind", "mainnet_replay")),
}
# The exact native replay labels the reviewed remainder still needs. The first
# remainder window was stopped by the native duration gate; this list is
# trimmed to the cells its split did not complete before package14 is built.
REMAINDER_LABELS = {
    "fair_cloudfit_mem_native": (
        "replay-k1-o1", "replay-k1-o2", "replay-k1-o5",
        "replay-k2-o1", "replay-k2-o2", "replay-k2-o5",
        "replay-k4-o1", "replay-k4-o2", "replay-k4-o5",
        "replay-k8-o1", "replay-k8-o2", "replay-k8-o5",
    ),
    "fair_nextreduced_mem_1": ("replay-k4-c1-o1", "replay-k4-c8-o1"),
    "fair_nextreduced_mem_native": ("replay-k4-c1-o1", "replay-k4-c8-o1"),
}


def _window(fleet, cells, cells_seconds, *, remainder=False):
    """One launch window of `fleet`: its modeled time, spec and skip set."""
    # The controller stops work at `hard_deadline - export reserve` and exports
    # after it, so the reservation must carry the reserve itself. The modeled
    # export is the guard that the reserve bounds it.
    export = export_seconds(len(cells))
    if export > EXPORT_RESERVE_SECONDS:
        raise ValueError("a fair window export does not fit its export reserve")
    modeled = cells_seconds + EXPORT_RESERVE_SECONDS
    hours = _reservation_hours(modeled)
    spec = {**cloud_spec(fleet["selection"]),
            "reservation_hours": hours,
            "hard_deadline_seconds": hours * 3600}
    window = {
        "fleet": fleet["selection"], "family": fleet["family"],
        "owners": fleet["owners"], "native": fleet["native"],
        "hosts": fleet["hosts"], "machine": FLEET_MACHINE,
        "local_ssds": CLOUD_LOCAL_SSDS,
        "local_ssd_gib": fleet["hosts"] * CLOUD_LOCAL_SSD_GIB,
        "reservation_hours": hours,
        "cases": [cell["case_id"] for cell in cells],
        "case_count": len(cells),
        "skip_case_ids": [cell["case_id"] for cell in fleet_cells(
                              spec["selection"])
                          if cell["case_id"] not in {c["case_id"] for c in cells}],
        "modeled_seconds": modeled,
        "modeled_cells_seconds": cells_seconds,
        "modeled_export_seconds": export,
        "modeled_hours": modeled / 3600,
        "host_hours": fleet["hosts"] * hours,
        "spec": spec,
    }
    if remainder:
        window["reviewed_remainder"] = True
    if modeled + FLEET_OVERHEAD_SECONDS > hours * 3600:
        raise ValueError("a fair window does not fit its reservation")
    return window


def _remainder_cells(fleet):
    """Cells of a reviewed remainder window, or None for a fleet without one."""
    selectors = REMAINDER_WINDOWS.get(fleet["selection"])
    if selectors is None:
        return None
    cells = [cell for cell in fleet["cells"]
             if all(cell.get(name) == value for name, value in selectors)]
    labels = REMAINDER_LABELS.get(fleet["selection"])
    if labels is not None:
        cells = [cell for cell in cells if cell.get("fair_label") in labels]
    if not cells:
        raise ValueError("a reviewed remainder window selects no cell")
    return cells


def fleet_plan(fleet):
    """Every launch window of one fleet with its quote and budget decision."""
    limit_seconds = WINDOW_MAX_SECONDS - FLEET_OVERHEAD_SECONDS
    prepared = {}
    for cell in fleet["cells"]:
        if cell.get("dataset_kind") == "sealed":
            prepared.setdefault(cell["sealed_dataset"]["source_id"], cell)
    windows = []
    for index, cells in enumerate(_pack(fleet["cells"], limit_seconds)):
        cells_seconds = sum(cell_slot_seconds(cell) for cell in cells)
        if index == 0:
            cells_seconds += sum(sealed_prepare_seconds(cell) for cell in prepared.values())
        windows.append(_window(fleet, cells, cells_seconds))
    remainder = _remainder_cells(fleet)
    if remainder is not None:
        # The remainder replaces the tail window the refusal stopped: the cells
        # that window already completed move from its run set into its skip set.
        tail = windows.pop()
        selected = {cell["case_id"] for cell in remainder}
        if not selected <= set(tail["cases"]):
            raise ValueError("a reviewed remainder is not part of the tail window")
        windows.append(_window(fleet, remainder,
                               sum(cell_slot_seconds(cell) for cell in remainder),
                               remainder=True))
    return windows


def quote(window):
    """The route's own ceiling quote of one window (compute and total cents)."""
    import manual_campaign
    duration, compute, ceiling = manual_campaign.reservation_quote(
        window["spec"], FLEET_MACHINE)
    return {"duration_seconds": duration, "compute_cents": compute,
            "ceiling_cents": ceiling}


def _price_cents(seconds, hosts, campaign):
    """Modeled USD cents for `hosts` hosts running `seconds` at the reviewed price."""
    numerator = (campaign["nanodollars_per_host_hour"] * hosts * int(round(seconds))
                 * campaign["ceiling_numer"] * 100)
    denominator = campaign["ceiling_denom"] * 3600 * 10 ** 9
    return -(-numerator // denominator)


def estimated_cents(window, campaign):
    """The modeled spend of one window at the reviewed price.

    This is the estimate the reviewed stop uses (`spent_usd` semantics); the
    reservation ceiling is the separate worst case the reviewed cap admits.
    """
    return _price_cents(window["modeled_seconds"] + FLEET_OVERHEAD_SECONDS,
                        window["hosts"], campaign)


def fair_budget_document(value=None, *, selection=None):
    """The fair campaign cap as a budget document (`campaign` block).

    A reviewed selection may carry its own cap and stop under
    `selection_caps`; the five approved next-fleet windows carry their own
    USD 1250 cap and stop while other fair selections keep the USD 900 base.
    """
    import gcp_budget
    document = gcp_budget.load() if value is None else value
    fair = document.get("fair")
    if not isinstance(fair, dict):
        raise ValueError("budget.json carries no fair campaign block")
    gcp_budget._campaign({"campaign": fair})
    campaign = dict(fair)
    overrides = fair.get("selection_caps")
    if overrides is not None:
        if not isinstance(overrides, dict):
            raise ValueError("fair selection caps must be an object")
        for name, override in overrides.items():
            if (not isinstance(name, str) or not name or not isinstance(override, dict)
                    or set(override) != {"cap_usd", "watch_stop_usd"}):
                raise ValueError("fair selection cap must name cap_usd and watch_stop_usd")
            gcp_budget._campaign({"campaign": {**fair, **override}})
        if selection in overrides:
            campaign.update(overrides[selection])
            gcp_budget._campaign({"campaign": campaign})
    if (type(campaign.get("watch_stop_usd")) not in (int, float)
            or campaign["watch_stop_usd"] < 0
            or campaign["watch_stop_usd"] > campaign["cap_usd"]):
        raise ValueError("fair watch stop must be a USD amount inside the cap")
    return {"campaign": campaign}


def _job_digest(job):
    import hashlib
    return hashlib.sha256(json.dumps(job, sort_keys=True, separators=(",", ":")).encode()).hexdigest()


def _resume_receipt(root, case_id):
    """The per-case receipt of one previous attempt, extracted or in its archive."""
    root = Path(root)
    for path in (root / "results" / "cases" / case_id / "receipt.json",
                 root / "cases" / case_id / "receipt.json",
                 *sorted(root.glob("results/**/" + case_id + "/receipt.json"))):
        if path.is_file():
            return json.loads(path.read_text())
    import tarfile
    for archive in (root / "results" / "controller.tar.gz",
                    root / "controller.tar.gz"):
        if not archive.is_file():
            continue
        try:
            with tarfile.open(archive) as stream:
                member = stream.getmember("cases/" + case_id + "/receipt.json")
                return json.loads(stream.extractfile(member).read())
        except (KeyError, tarfile.TarError):
            continue
    return None


def _resume_evidence(root, case_id, job, binary_blake2b512, source_tree_sha256):
    """True when a previous attempt completed this exact case with this package."""
    root = Path(root)
    try:
        receipt = _resume_receipt(root, case_id)
        state = json.loads((root / "state.json").read_text())
        package = state.get("package") or {}
        return (isinstance(receipt, dict)
                and receipt.get("status") == "completed"
                and _job_digest(receipt.get("job")) == _job_digest(job)
                and receipt.get("binary_blake2b512") == binary_blake2b512
                and package.get("source_tree_sha256") == source_tree_sha256)
    except (OSError, ValueError, TypeError):
        return False


def admit_window_budget(spec, skip_case_ids=(), budget_value=None, watch_stop_usd=None,
                        *, resume_from=None, binary_blake2b512=None,
                        source_tree_sha256=None):
    """Admit one fair window against its own money, never campaign B's.

    A missing document, a different watch stop, or a `spent_usd` below the
    plan's cumulative estimate for this exact window is refused. A higher
    `spent_usd` is the measured spend of earlier windows. A resumed window may
    add case IDs to the plan's skip set only when each added ID belongs to this
    window and `resume_from` holds a completed receipt for the same job, binary
    and package tree.
    """
    if not isinstance(budget_value, dict):
        raise ValueError("a fair window requires its own budget document")
    # The GO carries exactly the emitted fair block; a full budget.json (with a
    # `fair` key) is accepted only through `fair_budget_document`.
    campaign = budget_value.get("campaign")
    if not isinstance(campaign, dict) or "watch_stop_usd" not in campaign:
        raise ValueError("a fair window requires its own budget document")
    import gcp_budget
    gcp_budget._campaign({"campaign": campaign})
    reviewed = fair_budget_document(
        selection=spec.get("selection") if isinstance(spec, dict) else None)["campaign"]
    for key in ("cap_usd", "watch_stop_usd", "hosts",
                "nanodollars_per_host_hour", "machine_nanodollars_per_host_hour",
                "ceiling_numer", "ceiling_denom"):
        if campaign.get(key) != reviewed[key]:
            raise ValueError(
                f"fair budget {key} differs from the reviewed budget.json")
    if type(watch_stop_usd) not in (int, float) or abs(
            float(watch_stop_usd) - float(reviewed["watch_stop_usd"])) > 1e-9:
        raise ValueError(
            "fair watch stop must equal the reviewed USD "
            f"{reviewed['watch_stop_usd']:.2f}")
    if type(campaign.get("spent_usd")) not in (int, float) or campaign["spent_usd"] < 0:
        raise ValueError("a fair window requires a nonnegative spent_usd")
    validated = {**reviewed, "spent_usd": campaign["spent_usd"],
                 "note": campaign.get("note", reviewed.get("note"))}
    profile = selection_profile(spec["selection"])
    skips = set(skip_case_ids or ())
    # A forced-drop emission plans with the drops its spec records; plan()
    # refuses a drop name it does not review, so this cannot widen admission.
    forced = tuple(spec.get("drops") or ())
    windows = [window for window in plan(profile, forced_drops=forced)["windows"]
               if window.get("launchable") and window["spec"] == spec]
    # A profile can split one matrix into windows that share a spec but not a
    # skip set; the exact plan skip set identifies the intended window.
    for window in windows:
        if set(window["skip_case_ids"]) == skips:
            required = window["budget"]["spent_cents"] / 100
            if validated["spent_usd"] + 1e-9 < required:
                raise ValueError(
                    f"fair spent_usd {validated['spent_usd']:.2f} is below the "
                    f"plan's cumulative estimate {required:.2f} for this window")
            return validated
    extra = None
    candidate = None
    for window in windows:
        planned = set(window["skip_case_ids"])
        if not skips.issuperset(planned) or planned == skips:
            continue
        added = skips - planned
        if not added <= set(window["cases"]):
            continue
        if candidate is None or len(planned) > len(set(candidate["skip_case_ids"])):
            candidate, extra = window, added
    if candidate is None:
        if any(skips.issuperset(set(window["skip_case_ids"]))
               and set(window["skip_case_ids"]) != skips for window in windows):
            raise ValueError("fair window skip set names a case of another window")
        raise ValueError("fair window skip set differs from its reviewed plan")
    if (resume_from is None or not isinstance(binary_blake2b512, str)
            or not isinstance(source_tree_sha256, str)):
        raise ValueError("a resumed fair window requires resume_from, the binary "
                         "Blake2b and the package tree")
    reviewed = {job["case_id"]: job for job in admit_spec(spec)}
    for case_id in sorted(extra):
        if (case_id not in reviewed
                or not _resume_evidence(resume_from, case_id, reviewed[case_id],
                                        binary_blake2b512, source_tree_sha256)):
            raise ValueError(
                f"resumed case {case_id} lacks completed evidence for this job, "
                "binary and package tree in resume_from")
    required = candidate["budget"]["spent_cents"] / 100
    if validated["spent_usd"] + 1e-9 < required:
        raise ValueError(
            f"fair spent_usd {validated['spent_usd']:.2f} is below the "
            f"plan's cumulative estimate {required:.2f} for this window")
    return validated


def max_extension_seconds(spec):
    """The configured extension allowance of one fair window specification."""
    value = spec.get("max_extension_seconds", MAX_EXTENSION_SECONDS)
    if type(value) is not int or value < 0:
        raise ValueError("max_extension_seconds must be a nonnegative integer")
    return value


def admit_window_extension(spec, skip_case_ids=(), *, budget_value=None,
                           watch_stop_usd=None, extension_seconds=None):
    """Re-run the fair budget gate for a live-window extension.

    The measured spend is the budget document's `spent_usd`; the cap and
    watch stop stay the reviewed values. The route is admitted at the full
    configured extension allowance because the fleet and its units are sized
    for reservation + allowance up front (manual_campaign and the systemd
    units), so no later extension can exceed an unaffordable fleet.
    """
    validated = admit_window_budget(spec, skip_case_ids, budget_value,
                                    watch_stop_usd)
    allowed = max_extension_seconds(spec)
    if allowed <= 0:
        raise ValueError("this window has no configured extension allowance")
    if extension_seconds is not None and (
            type(extension_seconds) is not int or extension_seconds <= 0
            or extension_seconds > allowed):
        raise ValueError("requested extension exceeds the configured maximum")
    import manual_campaign
    machine = spec.get("machine_type", FLEET_MACHINE)
    base_seconds = manual_campaign.reservation_seconds(spec)
    quote_seconds = base_seconds + allowed
    duration, compute, ceiling = manual_campaign.reservation_quote(
        spec, machine, seconds=quote_seconds)
    spent_cents = int(round(validated["spent_usd"] * 100))
    cap_cents = int(round(validated["cap_usd"] * 100))
    stop_cents = int(round(validated["watch_stop_usd"] * 100))
    if spent_cents + ceiling > min(cap_cents, stop_cents):
        raise ValueError(
            f"fair campaign cap: ${spent_cents / 100:.2f} measured + "
            f"${ceiling / 100:.2f} extended ceiling exceeds the USD "
            f"{stop_cents / 100:.2f} stop (cap ${cap_cents / 100:.2f})")
    return {"spent_usd": validated["spent_usd"],
            "spent_cents": spent_cents,
            "cap_cents": cap_cents, "stop_cents": stop_cents,
            "base_seconds": base_seconds,
            "max_extension_seconds": allowed,
            "extended_duration_seconds": duration,
            "extended_compute_cents": compute,
            "extended_ceiling_cents": ceiling,
            "remaining_cents": stop_cents - spent_cents - ceiling,
            "watch_stop_usd": validated["watch_stop_usd"]}


def admit_window(window, *, spent_cents=0, value=None):
    """Refuse a window that would cross the reviewed stop (and cap).

    `spent_cents` is the estimated spend of the windows already run, exactly
    the `spent_usd` field the route's cap gate reads. The window's own
    reservation ceiling is the worst case, so this gate also refuses a window
    whose ceiling could push the campaign past the reviewed cap.
    """
    campaign = fair_budget_document(value)["campaign"]
    ceiling = quote(window)["ceiling_cents"]
    estimate = estimated_cents(window, campaign)
    cap = int(round(campaign["cap_usd"] * 100))
    stop = int(round(campaign["watch_stop_usd"] * 100))
    if spent_cents + estimate > stop:
        raise ValueError(
            f"fair campaign cap: ${spent_cents / 100:.2f} estimated + "
            f"${estimate / 100:.2f} window estimate exceeds the USD "
            f"{stop / 100:.2f} stop")
    # The route's own gate: `spent_usd + ceiling <= min(cap, stop)`.
    if spent_cents + ceiling > stop:
        raise ValueError(
            f"fair campaign cap: ${spent_cents / 100:.2f} estimated + "
            f"${ceiling / 100:.2f} window ceiling exceeds the USD "
            f"{stop / 100:.2f} stop (cap ${cap / 100:.2f})")
    return {"spent_cents": spent_cents, "estimated_cents": estimate,
            "ceiling_cents": ceiling, "total_cents": spent_cents + estimate,
            "cap_cents": cap, "stop_cents": stop,
            "remaining_cents": stop - spent_cents - estimate}


def plan(profile_name="cloud", *, value=None, include_pack=True,
         spent_cents=0, forced_drops=()):
    """The full multi-fleet campaign plan, priced and admitted window by window.

    `spent_cents` is the measured spend already committed before the first
    planned window; the gates admit each window against `spent_cents + this
    window`, and after every window the estimated spend accumulates.
    """
    if profile_name == "parallel":
        import parallel_campaign
        return parallel_campaign.plan(value=value, spent_cents=spent_cents)
    if profile_name == "parallel-pack":
        import parallel_pack_campaign
        return parallel_pack_campaign.plan(
            value=value, spent_cents=spent_cents,
            forced_drops=forced_drops)
    if profile_name == "parallel-pack-wide":
        if forced_drops:
            raise ValueError("the parallel-pack-wide set has no drop order")
        import parallel_pack_campaign
        return parallel_pack_campaign.wide_plan(
            value=value, spent_cents=spent_cents)
    if profile_name == "device-tier":
        if forced_drops:
            raise ValueError("the device-tier set has no drop order")
        import device_tier_campaign
        return device_tier_campaign.plan(
            value=value, spent_cents=spent_cents)
    if profile_name == "device-ra":
        if forced_drops:
            raise ValueError("the device-ra set has no drop order")
        import device_ra_campaign
        return device_ra_campaign.plan(
            value=value, spent_cents=spent_cents)
    if profile_name in ("next-fleet", "sui-restore"):
        if forced_drops:
            raise ValueError("the next-fleet set has no drop order")
        import next_fleet_campaign
        return next_fleet_campaign.plan(value=value, spent_cents=spent_cents)
    profile = profile_for(profile_name)
    jobs = matrix(profile_name, include_pack=include_pack)
    validate_matrix(profile_name, jobs)
    fleets = ordered_fleets(profile_name, include_pack=include_pack)
    budget = fair_budget_document(value)
    planned, spent = [], spent_cents
    for fleet in fleets:
        if fleet["family"] == "q3":
            prepared = {cell["sealed_dataset"]["source_id"]: cell
                        for cell in fleet["cells"]
                        if cell.get("dataset_kind") == "sealed"}
            cost = sum(cell_slot_seconds(cell) for cell in fleet["cells"])
            cost += sum(sealed_prepare_seconds(cell) for cell in prepared.values())
            planned.append({"fleet": fleet["selection"], "family": "q3",
                            "launchable": False, "hosts": fleet["hosts"],
                            "owners": fleet["owners"],
                            "reason": ("sealed large datasets: the live NVMe route "
                                       "cannot own a sealed dataset and no fleet "
                                       "harness prepares one per fleet"),
                            "case_count": len(fleet["cells"]),
                            "cases": [cell["case_id"] for cell in fleet["cells"]],
                            "modeled_hours": cost / 3600,
                            "modeled_cents": _price_cents(cost, fleet["hosts"],
                                                          budget["campaign"]),
                            "host_hours": fleet["hosts"] * cost / 3600})
            continue
        windows = fleet_plan(fleet)
        for window in windows:
            cents = quote(window)["ceiling_cents"]
            try:
                decision = admit_window(window, spent_cents=spent, value=value)
            except ValueError as exc:
                # The dry run still prices every window: a refused window is
                # the evidence for the cut, never a reason to hide the rest.
                decision = {"error": str(exc), "ceiling_cents": cents,
                            "spent_cents": spent,
                            "estimated_cents": estimated_cents(
                                window, fair_budget_document(value)["campaign"])}
            window["launchable"] = "error" not in decision
            window["budget"] = decision
            spent += decision["estimated_cents"]
            planned.append(window)
    launchable = [row for row in planned if row["launchable"]]
    total_host_hours = sum(row["host_hours"] for row in launchable)
    total_cents = sum(row["budget"]["ceiling_cents"] for row in planned
                      if row["family"] != "q3")
    admitted_cents = sum(row["budget"]["ceiling_cents"] for row in launchable)
    estimated = sum(row["budget"]["estimated_cents"] for row in planned
                    if row["family"] != "q3")
    # Price each question with its own fleet host count.
    per_question = {}
    for job in jobs:
        family, owners = fleet_role(job)
        hosts = 1 if owners == 0 else owners + 1
        entry = per_question.setdefault(job["fair_question"],
                                        {"cells": 0, "host_hours": 0.0,
                                         "estimated_cents": 0})
        entry["cells"] += 1
        entry["host_hours"] += hosts * cell_slot_seconds(job) / 3600
        entry["estimated_cents"] += _price_cents(
            cell_slot_seconds(job), hosts, budget["campaign"])
    return {
        "profile": profile_name,
        "cells": len(jobs),
        "questions": sorted({job["fair_question"] for job in jobs}),
        "pack_cells": sorted(job["case_id"] for job in jobs
                             if job.get("fair_role") == "pack_arm"),
        "windows": planned,
        "launchable_windows": len(launchable),
        "launchable_cells": sum(row["case_count"] for row in launchable),
        "total_host_hours": total_host_hours,
        "total_ceiling_cents": total_cents,
        "total_ceiling_usd": total_cents / 100,
        "admitted_ceiling_cents": admitted_cents,
        "admitted_ceiling_usd": admitted_cents / 100,
        "estimated_cents": estimated,
        "estimated_usd": estimated / 100,
        "budget": {"cap_usd": budget["campaign"]["cap_usd"],
                   "stop_usd": budget["campaign"]["watch_stop_usd"],
                   "spent_before_usd": spent_cents / 100,
                   "fits": (admitted_cents == total_cents
                            and spent_cents + estimated <= int(round(
                                budget["campaign"]["watch_stop_usd"] * 100)))},
        "relocation": RELOCATION,
        # The one-host native windows pin the focused image receipt that the
        # first distributed window of this plan mints for the same package.
        "image_receipt": {
            "minted_by": next((row["fleet"] for row in launchable
                               if not row["native"]), None),
            "pinned_by": [row["fleet"] for row in launchable if row["native"]],
        },
        "pack_delta": _pack_delta(profile_name, value, total_host_hours,
                                  estimated) if include_pack else None,
        "per_question": per_question,
        "first_refused_window": next(
            ({"index": index, "fleet": row["fleet"],
              "spent_cents": (row.get("budget") or {}).get("spent_cents")}
             for index, row in enumerate(planned, start=1)
             if not row.get("launchable")), None),
    }


def _pack_delta(profile_name, value, host_hours, estimated):
    """Exact cells, host-hours and USD the frame-packing arm adds."""
    without = plan(profile_name, value=value, include_pack=False)
    return {
        "cells": len([job for job in matrix(profile_name)
                      if job.get("fair_role") == "pack_arm"]),
        "host_hours": host_hours - without["total_host_hours"],
        "estimated_cents": estimated - without["estimated_cents"],
    }


def format_plan(document):
    """Text report: every fleet, window and cell in execution order."""
    if document.get("profile") == "parallel":
        import parallel_campaign
        return parallel_campaign.format_plan(document)
    if document.get("profile") in ("parallel-pack", "parallel-pack-wide"):
        import parallel_pack_campaign
        return parallel_pack_campaign.format_plan(document)
    if document.get("profile") == "device-tier":
        import device_tier_campaign
        return device_tier_campaign.format_plan(document)
    if document.get("profile") == "device-ra":
        import device_ra_campaign
        return device_ra_campaign.format_plan(document)
    if document.get("profile") in ("next-fleet", "sui-restore"):
        import next_fleet_campaign
        return next_fleet_campaign.format_plan(document)
    lines = [f"fair campaign plan: profile {document['profile']}, "
             f"{document['cells']} cells, {document['launchable_windows']} windows",
             ""]
    for row in document["windows"]:
        if not row["launchable"]:
            usd = row.get("modeled_cents")
            lines.append(f"NOT LAUNCHABLE {row['fleet']}: "
                         f"{row.get('reason') or row['budget'].get('error')}; "
                         f"{row['case_count']} cells, {row['host_hours']:.1f} host-hours"
                         + (f", USD {usd / 100:.2f} modeled" if usd is not None else ""))
            for case in row.get("cases", []):
                lines.append("  " + case)
            continue
        lines.append(
            f"{row['fleet']}: {row['hosts']} x {row['machine']} "
            f"({row['owners']} owners, {row['local_ssds']} SSD/host), "
            f"reserve {row['reservation_hours']} h, modeled "
            f"{row['modeled_hours']:.2f} h, estimate "
            f"${row['budget']['estimated_cents'] / 100:.2f}, ceiling "
            f"${row['budget']['ceiling_cents'] / 100:.2f}, {row['case_count']} cells")
        for case in row["cases"]:
            lines.append("  " + case)
    fleets = {}
    for row in document["windows"]:
        if not row.get("launchable"):
            continue
        entry = fleets.setdefault(row["fleet"], {"windows": 0, "hosts": row["hosts"],
                                                 "host_hours": 0.0, "cents": 0, "cells": 0})
        entry["windows"] += 1
        entry["host_hours"] += row["host_hours"]
        entry["cents"] += row["budget"]["estimated_cents"]
        entry["cells"] += row["case_count"]
    lines += ["", "per question (cell time only, no window overhead):"]
    for name, entry in document.get("per_question", {}).items():
        lines.append(f"  {name}: {entry['cells']} cells, "
                     f"{entry['host_hours']:.1f} host-hours, "
                     f"USD {entry['estimated_cents'] / 100:.2f}")
    lines += ["", "per fleet:"]
    for name, entry in fleets.items():
        lines.append(f"  {name}: {entry['windows']} windows, {entry['hosts']} hosts, "
                     f"{entry['host_hours']:.1f} reserved host-hours, "
                     f"USD {entry['cents'] / 100:.2f} estimated, {entry['cells']} cells")
    lines += ["", f"total {document['total_host_hours']:.1f} reserved host-hours, "
                  f"USD {document['estimated_usd']:.2f} estimated, "
                  f"USD {document['total_ceiling_usd']:.2f} worst-case ceiling, "
                  f"fits USD {document['budget']['stop_usd']:.2f} stop: "
                  f"{document['budget']['fits']}"]
    delta = document.get("pack_delta")
    if delta is not None:
        lines.append(f"frame packing arm: {delta['cells']} cells, "
                     f"{delta['host_hours']:.1f} host-hours, "
                     f"USD {delta['estimated_cents'] / 100:.2f} estimated")
    return "\n".join(lines)


def emit_launch(directory, profile_name, template, *, spent_cents=0,
                admission_binary=None):
    """Write one GO document and its window spec and budget per launch window.

    `template` is the sealed-launch identity the build step produces: repo,
    config, package_dir, revision, wheels, base_image, base_image_id,
    rdma_device, qualified_package, source_tree_sha256, output_root. The GO
    stays in DRAFT: only the owner changes it to AUTHORIZED.

    Every replay cell of the profile is admitted with the packaged binary
    before a file is written: a window whose limits cannot cover its own
    repetitions must not be emitted.
    """
    directory = Path(directory).resolve()
    required = ("repo", "config", "package_dir", "revision", "wheels",
                "base_image", "base_image_id", "rdma_device",
                "qualified_package", "source_tree_sha256", "output_root")
    missing = [key for key in required if key not in template]
    if missing:
        raise ValueError("launch template lacks: " + ", ".join(missing))
    # The guest boots the full qualification profile, so a package without the
    # Valkey trio is refused here, before any GO is written.
    import gcp_qualify_bootstrap
    package_root = Path(template["package_dir"])
    for name in ("package", "package-receipt.json", "qualification"):
        if not (package_root / name).exists():
            raise ValueError("standard package lacks: " + name)
    manifest = json.loads((package_root / "package" / "manifest.json").read_text())
    absent = gcp_qualify_bootstrap.missing_full_profile_files(manifest)
    if absent:
        raise ValueError("standard package lacks full-profile runtime files: "
                         + ", ".join(absent))
    if any(job.get("case_kind") == "mainnet_replay" for job in matrix(profile_name)):
        admit_replay_cells([profile_name],
                           admission_binary if admission_binary is not None
                           else packaged_admission_binary(template["package_dir"]))
    directory.mkdir(parents=True, exist_ok=False)
    document = plan(profile_name, spent_cents=spent_cents,
                    forced_drops=tuple(template.get("forced_drops", ())))
    # No GO is written for a window the guest would refuse: build the exact
    # controller matrix and run every guest-side admission before the files.
    for window in document["windows"]:
        if window["launchable"]:
            admit_guest_spec(window["spec"])
    (directory / "plan.json").write_text(json.dumps(document, indent=2, sort_keys=True) + "\n")
    go_paths = []
    prepared = []
    for index, window in enumerate(document["windows"], start=1):
        if not window["launchable"]:
            continue
        stem = f"{index:02d}-{window['fleet']}"
        spec_path = directory / (stem + "-spec.json")
        spec_path.write_text(json.dumps(window["spec"], indent=2, sort_keys=True) + "\n")
        budget = fair_budget_document(
            selection=window["spec"].get("selection"))["campaign"]
        budget = {**budget, "spent_usd": spent_cents / 100}
        budget_path = directory / (stem + "-budget.json")
        budget_path.write_text(json.dumps({"campaign": budget}, indent=2, sort_keys=True) + "\n")
        # The GO's package_dir is this window's root. The package, its receipt
        # and the qualification evidence are hard-linked (the admission refuses
        # symlinks and hashes the tree); the window's spec.json is real.
        root = directory / "package-roots" / stem
        root.mkdir(parents=True, exist_ok=True)
        for name in ("package", "qualification"):
            target_dir = Path(template["package_dir"]) / name
            destination = root / name
            if destination.exists():
                shutil.rmtree(destination)
            shutil.copytree(target_dir, destination, copy_function=os.link)
        receipt = root / "package-receipt.json"
        if receipt.exists():
            receipt.unlink()
        os.link(Path(template["package_dir"]) / "package-receipt.json", receipt)
        (root / "spec.json").write_text(
            json.dumps(window["spec"], indent=2, sort_keys=True) + "\n")
        # The launcher's own admission: the emitter and the operator run the
        # same check on the exact root, before any GO exists.
        import manual_campaign
        manual_campaign._admit_package(root, template["revision"], window["spec"])
        costs = quote(window)
        prepared.append((stem, window, budget, budget_path, costs))
        spent_cents += window["budget"]["estimated_cents"]
    image_receipt = document.get("image_receipt") or {}
    pinned_by = set(image_receipt.get("pinned_by") or ())
    for stem, window, budget, budget_path, costs in prepared:
        config = copy.deepcopy(template["config"])
        # A window may use a different machine from the template (the parallel
        # native-48 window); the route refuses a config whose machine differs
        # from the spec's machine.
        config["machine_type"] = window.get("machine", config.get("machine_type"))
        # Compact placement is the reviewed default; an operator may raise it to
        # 2, then 3, only after GCP refuses capacity at create time.
        config["max_distance"] = 1
        if window["native"] or window["fleet"] in pinned_by:
            # Pinned windows boot the same image and pin the full receipt
            # minted by the plan's minting window; the operator fills the
            # reference before each run.
            config["image"] = template["base_image"]
            config["qualification_profile"] = "full"
            config.setdefault("image_qualification", None)
        go = {
            "execution_status": "DRAFT",
            "repo": template["repo"],
            "watch_stop_usd": budget["watch_stop_usd"],
            "source_tree_sha256": template["source_tree_sha256"],
            "qualified_package": template["qualified_package"],
            "budget_document": str(budget_path),
            "arguments": {
                "config": config,
                "output": str(Path(template["output_root"]) / stem),
                # One exact package root per window: hardlink the sealed tree
                # and replace spec.json with this window's spec.
                "package_dir": str(directory / "package-roots" / stem),
                "revision": template["revision"],
                "wheels": template["wheels"],
                "base_image": template["base_image"],
                "base_image_id": template["base_image_id"],
                "rdma_device": template["rdma_device"],
                "surcharge_cents": costs["ceiling_cents"] - costs["compute_cents"],
                "spec": window["spec"],
                "skip_case_ids": window["skip_case_ids"],
            },
        }
        go_path = directory / (stem + "-go.json")
        go_path.write_text(json.dumps(go, indent=2, sort_keys=True) + "\n")
        go_paths.append(str(go_path))
    (directory / "launch-order.json").write_text(json.dumps(
        {"profile": profile_name, "go": go_paths}, indent=2, sort_keys=True) + "\n")
    return go_paths


def twin_parity(profile_name):
    """Matched workload fields of every twin and its source (empty = matched).

    Reuses `fair_rehearsal.config_parity`, the rehearsal's field-by-field check;
    the projection carries only the workload and dataset fields a config would
    compare, because the cloud backend options are prepared by the fleet.
    """
    import fair_rehearsal
    by_id = {job["case_id"]: job for job in matrix(profile_name)}
    differences = {}
    for job in by_id.values():
        if job.get("fair_role") != "native_twin":
            continue
        source = by_id[job["fair_twin_source"]]
        delta = fair_rehearsal.config_parity(_workload_view(source),
                                             _workload_view(job))
        if job.get("case_kind") == "mainnet_replay" and job["backend"] == "native":
            # The one reviewed deviation: the native replay's wall-clock
            # minimum is lower, while repetitions and every work field match.
            gate = delta.pop("minimum_measurement_seconds", None)
            native_gate = replay_native_gate(profile_for(profile_name))
            if gate is not None and not (
                    gate.get("native") == native_gate
                    and gate.get("distributed") == source.get(
                        "minimum_measurement_seconds")):
                delta["minimum_measurement_seconds"] = gate
        if delta:
            differences[job["case_id"]] = delta
    return differences


def _workload_view(job):
    """The workload projection two arms must share (backend and id excluded)."""
    return {
        "backend": job["backend"], "case_id": job["case_id"],
        "dataset": {"keys": job["keys"], "value_size": job["value_size"]},
        "workload": {"distribution": job["distribution"], "mix": job["mix"],
                     "batch_size": job.get("batch_size", 32),
                     "put_key_policy": job.get("put_key_policy")},
        "execution": {"mode": ("open_loop" if job.get("offered_ops_per_second")
                               else "closed_loop"),
                      "concurrency": job["concurrency"],
                      "client_shards": job.get("client_shards", 1),
                      "offered_ops_per_second": job.get("offered_ops_per_second")},
        "phases": {"warmup_operations": job.get("warmup_operations"),
                   "measurement_operations": job.get("measurement_operations"),
                   "measurement_seconds": job.get("measurement_seconds"),
                   "warmup_seconds": job.get("warmup_seconds")},
        "minimum_measurement_seconds": job.get("minimum_measurement_seconds"),
        "repeat": job["repeat"],
        "frame_packing": job.get("frame_packing", "off"),
    }


def pack_parity(profile_name):
    """Pack vs Off differences; only the frame-packing switch may differ."""
    import fair_rehearsal
    by_id = {job["case_id"]: job for job in matrix(profile_name)}
    differences = {}
    for job in by_id.values():
        if job.get("fair_role") != "pack_arm":
            continue
        control = by_id[job["fair_control_case"]]
        delta = fair_rehearsal.config_parity(_workload_view(control),
                                             _workload_view(job))
        unexpected = {key: value for key, value in delta.items()
                      if key != "frame_packing"}
        if unexpected or "frame_packing" not in delta:
            differences[job["case_id"]] = delta or {"frame_packing": "missing"}
    return differences


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--profile", choices=sorted(PROFILES), default="desktop")
    parser.add_argument("--json", type=Path, help="write the admitted matrix here")
    parser.add_argument("--emit-configs", type=Path, metavar="FRESH_DIR",
                        help="write one config.json per desktop cell")
    parser.add_argument("--plan", action="store_true",
                        help="print the cloud fleet plan instead of the matrix summary")
    parser.add_argument("--emit-launch", type=Path, metavar="FRESH_DIR",
                        help="write one DRAFT GO, spec and budget per launch window")
    parser.add_argument("--admission-binary", type=Path, metavar="KV_RESEARCH",
                        help="packaged kv-research for the emit-launch replay admission")
    parser.add_argument("--admit-replay-cells", type=Path, metavar="KV_RESEARCH",
                        help="admit every replay cell of every profile, configuration only")
    parser.add_argument("--launch-template", type=Path,
                        help="sealed-launch identity JSON for --emit-launch")
    parser.add_argument("--spent-usd", type=float, metavar="USD",
                        help="measured spend before this profile, for the emitted budgets")
    parser.add_argument("--parallel-dropped-ranks", metavar="1,2,3",
                        help="drop ranks of the parallel seal (default 1)")
    args = parser.parse_args(argv)
    if args.parallel_dropped_ranks is not None:
        import paper_campaign
        try:
            ranks = tuple(sorted({int(item) for item in
                                  args.parallel_dropped_ranks.split(",")
                                  if item.strip()}))
        except ValueError:
            parser.error("--parallel-dropped-ranks takes comma-separated integers")
        if not ranks or any(rank not in (1, 2, 3) for rank in ranks):
            parser.error("--parallel-dropped-ranks takes ranks 1, 2 or 3")
        paper_campaign.PARALLEL_DROPPED_RANKS = ranks
    if args.admit_replay_cells is not None:
        print(json.dumps(admit_replay_cells(sorted(PROFILES),
                                            args.admit_replay_cells), sort_keys=True))
        return 0
    if args.emit_launch is not None:
        if args.profile == "desktop" or args.launch_template is None:
            parser.error("--emit-launch needs a cloud profile and --launch-template")
        template = json.loads(args.launch_template.read_text())
        spent_cents = (0 if args.spent_usd is None
                       else int(round(args.spent_usd * 100)))
        if spent_cents < 0:
            parser.error("--spent-usd must be nonnegative")
        paths = emit_launch(args.emit_launch, args.profile, template,
                            spent_cents=spent_cents,
                            admission_binary=args.admission_binary)
        print(json.dumps({"go": paths}, sort_keys=True))
        return 0
    if args.plan:
        if args.profile == "desktop":
            parser.error("--plan admits the cloud profiles only")
        document = plan(args.profile)
        print(format_plan(document))
        # The parity checks are part of the plan: a twin or arm that differs in
        # a workload field would make the fleet comparison meaningless.
        differences = twin_parity(args.profile)
        if differences:
            raise ValueError("native twin parity differs: " +
                             ", ".join(sorted(differences)))
        pack = pack_parity(args.profile)
        if pack:
            raise ValueError("frame-packing parity differs: " +
                             ", ".join(sorted(pack)))
        print(json.dumps({"plan": document}, sort_keys=True))
        return 0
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
