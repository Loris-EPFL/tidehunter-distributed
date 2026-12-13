#!/usr/bin/env python3
"""Emit the local put-latency decomposition cell lists.

Two lists come out of one invocation:

* ``--distributed`` writes a job list for ``rehearse_kv.py --jobs``: 5 owners,
  arm P, the W4-K K1 shape, one cell per (value size, caller count, arm).
* ``--native`` writes the matching single-process native jobs for
  ``put_profile_native.py``.

The arms are ``plain`` (no diagnostics), ``prof`` (write stage profile) and
``tl`` (write timeline). The write profile and the write timeline cannot run in
one case, so they are separate cells.
"""
import argparse
import copy
import json
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
import cloud_campaign as C  # noqa: E402

SOURCE_SELECTION = "campaign_b_w4_k"
GROUP = "CB4PP"
SIZES = (64, 1024)
CALLERS = (1, 8, 16, 36)
ARMS = ("plain", "prof", "tl")
DIAGNOSTICS = {"plain": None, "prof": {"write_profile_limit": 8192},
               "tl": {"write_timeline_limit": 2048}}
WARMUP = 512
KEYS = 4096


def measurement_operations(seconds):
    """A ceiling a duration-bound cell cannot reach inside its window."""
    return 3 * C.CAMPAIGN_B_TIMED_CALLS_PER_SECOND * seconds


def _shape(size, concurrency, seconds):
    return {"value_size": size, "keys": KEYS, "concurrency": concurrency,
            "mix": C.mix(put=100), "distribution": "uniform",
            "warmup_operations": WARMUP, "offered_ops_per_second": None,
            "measurement_seconds": seconds,
            "measurement_operations": measurement_operations(seconds),
            "coordinator_cache_bytes": 0, "value_cache_size": 0,
            "drop_os_caches": False, "cohort": "primary_rf1"}


def distributed(seconds):
    source = copy.deepcopy(C._campaign_b_source())
    jobs = []
    for size in SIZES:
        for concurrency in CALLERS:
            for arm in ARMS:
                label = f"put{size}-c{concurrency}-{arm}"
                stated = {
                    "profile": f"{GROUP}-{label}", "repeat": 0, "arm": "P",
                    "caller_dispatch": True, "client_shards": concurrency,
                    "remote_config_overrides": copy.deepcopy(
                        C.CAMPAIGN_B_ARM_P_OVERRIDES),
                    **_shape(size, concurrency, seconds),
                }
                diagnostics = DIAGNOSTICS[arm]
                if diagnostics is not None:
                    stated["diagnostics"] = copy.deepcopy(diagnostics)
                job = C._clone_job(jobs, SOURCE_SELECTION, source, GROUP,
                                   case_label=label, **stated)
                if diagnostics is not None:
                    job["diagnostics"] = copy.deepcopy(diagnostics)
                # Two native_default fragments: one 8 s window at 200k/s does
                # not roll a file, so an extent switch stays out of the window.
                job["owner_wal_file_bytes"] = 2 * 1024**3
    return jobs


def native(seconds):
    jobs = []
    for size in SIZES:
        for concurrency in CALLERS:
            for arm in ("plain", "prof"):
                label = f"put{size}-c{concurrency}-{arm}"
                job = {
                    "backend": "native", "repeat": 0,
                    "profile": f"NATPP-{label}", "case_id": f"nat-{label}-r0",
                    "durability_tier": "native", "native_durability": "page_cache",
                    "native_wal_geometry": "native_default", **_shape(
                        size, concurrency, seconds),
                }
                diagnostics = DIAGNOSTICS[arm]
                if diagnostics is not None:
                    job["diagnostics"] = copy.deepcopy(diagnostics)
                jobs.append(job)
    return jobs


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--seconds", type=int, default=8)
    parser.add_argument("--distributed", type=Path)
    parser.add_argument("--native", type=Path)
    args = parser.parse_args()
    if args.distributed is not None:
        jobs = distributed(args.seconds)
        args.distributed.write_text(json.dumps({"jobs": jobs}, indent=2,
                                               sort_keys=True) + "\n")
        print(f"{len(jobs)} distributed jobs -> {args.distributed}")
    if args.native is not None:
        jobs = native(args.seconds)
        args.native.write_text(json.dumps({"jobs": jobs}, indent=2,
                                          sort_keys=True) + "\n")
        print(f"{len(jobs)} native jobs -> {args.native}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
