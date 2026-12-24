#!/usr/bin/env python3
"""Build the reviewed 19-cell old-case rerun for both TideHunter engines.

The plan never launches a cloud resource.  It reconstructs the old job fields
from commit 0d9bd94f1 plus the old specification, checks the old CSV case IDs
and measured counts, emits the ordered distributed/native job list, and prices
one fixed whole-hour fleet window with the reviewed ceiling formula.
"""
from __future__ import annotations

import argparse
import copy
import csv
import json
import math
import sys
from collections import defaultdict
from pathlib import Path

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))
sys.path.insert(0, str(HERE.parent / "gcp-rdma"))
import cloud_campaign
import manual_campaign

OLD_SIZES = (64, 256, 1024, 8192, 65536)
CONTRACT_SIZES = (512, 4096)
CONTRACT_PROFILES = ("read-concurrent", "write-concurrent")
STANDARD_PROFILES = ("read-concurrent", "write-concurrent", "read-many32")
CELL_SIZES = OLD_SIZES + CONTRACT_SIZES
SPEC_OLD = json.loads((HERE / "cloud-campaign.json").read_text())
FLEET_HOSTS = 6
REQUIRED_REPEATS = 3
MAX_REPEATS = 5
SEED = 1775
OLD_JOBS_FIXTURE = HERE / "store_comparison_old_jobs.json"


def _mix(read=0, put=0, delete=0, missing_read=0, get_many=0, put_batch=0):
    return {"read": read, "put": put, "delete": delete, "missing_read": missing_read,
            "get_many": get_many, "put_batch": put_batch}


def make_standard_base(repeats=1):
    spec = copy.deepcopy(SPEC_OLD)
    spec.update(mode="standard-with-live-nvmeof", repeats=repeats, max_cases=2000,
                backends=["tidehunter_nvme_rdma", "native"])
    jobs = cloud_campaign.make_matrix(spec, _allow_live_nvme=True)
    return [job for job in jobs if job.get("cohort") == "primary_rf1"
            and job.get("profile") in STANDARD_PROFILES
            and job.get("value_size") in OLD_SIZES]


def make_contract_base(repeats=1):
    spec = copy.deepcopy(SPEC_OLD)
    spec.update(mode="standard-with-live-nvmeof", shapes="contract_core",
                value_sizes=list(CONTRACT_SIZES), repeats=repeats, max_cases=2000,
                backends=["tidehunter_nvme_rdma", "native"],
                arms={"tidehunter_nvme_rdma": ["native"], "native": ["page_cache"]})
    jobs = cloud_campaign.make_matrix(spec, _allow_live_nvme=True)
    return [job for job in jobs if job.get("cohort") == "primary_rf1"
            and job.get("profile") in CONTRACT_PROFILES
            and job.get("concurrency") == 16]


def _base_jobs():
    jobs = make_standard_base() + make_contract_base()
    by = {}
    for job in jobs:
        key = (job["backend"], job["value_size"], job["profile"])
        if key in by:
            raise ValueError(f"duplicate base cell {key}")
        by[key] = job
    if len(by) != 38:
        raise ValueError(f"expected 38 base cells, got {len(by)}")
    for backend in ("tidehunter_nvme_rdma", "native"):
        n = sum(1 for key in by if key[0] == backend)
        if n != 19:
            raise ValueError(f"{backend} has {n} base cells, expected 19")
    return by


def _cell_order():
    cells = []
    for size in CELL_SIZES:
        for profile in STANDARD_PROFILES:
            if size in CONTRACT_SIZES and profile not in CONTRACT_PROFILES:
                continue
            if size not in CONTRACT_SIZES and profile not in STANDARD_PROFILES:
                continue
            cells.append((size, profile))
    if len(cells) != 19:
        raise ValueError(f"expected 19 cells, got {len(cells)}")
    return cells


def _normalise_new(job):
    job = copy.deepcopy(job)
    backend = job["backend"]
    if backend == "tidehunter_nvme_rdma":
        job["durability_tier"] = "native"
        # Legacy standard jobs carried this owner-level field on distributed
        # rows too; the effective distributed tier is durability_tier.
        job.pop("native_durability", None)
    else:
        job.pop("durability_tier", None)
        job["native_durability"] = "page_cache"
        job["native_wal_geometry"] = "native_default"
        if job["profile"] == "read-many32":
            job["native_read_width"] = 16
    return job


def _label(job):
    if job["backend"] == "tidehunter_nvme_rdma":
        return "th_distributed"
    return "native_parallel_get" if job["profile"] == "read-many32" else "th_single"


def make_new_jobs(repeats, repeat_estimate_seconds=None):
    if repeat_estimate_seconds is not None:
        if type(repeat_estimate_seconds) is not int or repeat_estimate_seconds <= 0:
            raise ValueError("repeat_estimate_seconds must be a positive integer")
    base = _base_jobs()
    order = _cell_order()
    jobs = []
    for repeat in range(repeats):
        for index, (size, profile) in enumerate(order):
            pair = []
            for backend in ("tidehunter_nvme_rdma", "native"):
                job = copy.deepcopy(base[(backend, size, profile)])
                job["repeat"] = repeat
                pair.append((backend, job))
            # Inside a repeat the two engines alternate per cell: an even cell
            # runs distributed then native; an odd cell runs native then
            # distributed.  Every repeat is a complete contiguous block.
            if index % 2:
                pair.reverse()
            for position, (backend, job) in enumerate(pair):
                job = _normalise_new(job)
                job["case_id"] = (
                    f"S{repeat:02d}-{index:02d}-{position}-{backend}-{size}-{profile}-r{repeat}"
                )
                job["_label"] = _label(job)
                job["_repeat_position"] = index * 2 + position
                job["_required_repeat"] = repeat < REQUIRED_REPEATS
                if repeat_estimate_seconds is not None and index == 0 and position == 0:
                    job["repeat_estimate_seconds"] = repeat_estimate_seconds
                jobs.append(job)
    if len(jobs) != repeats * 38:
        raise AssertionError("unexpected job count")
    return [{key: value for key, value in job.items() if not key.startswith("_")}
            for job in jobs]


def labels_for(jobs):
    """Merged-file label by case_id for clean runtime jobs."""
    return {job["case_id"]: _label(job) for job in jobs}


def _load_old_standard_fixture():
    """Old 0d9bd94f1 `_make_matrix` jobs saved as a fixture, keyed by cell."""
    fixture = json.loads(OLD_JOBS_FIXTURE.read_text())
    if fixture.get("source_commit") != "0d9bd94f1":
        raise ValueError("old standard job fixture is not from 0d9bd94f1")
    jobs = fixture.get("jobs")
    if not isinstance(jobs, list) or len(jobs) != 30:
        raise ValueError("old standard job fixture must hold 30 cells")
    by = {(job["backend"], job["value_size"], job["profile"]): job for job in jobs}
    if len(by) != 30:
        raise ValueError("old standard job fixture has duplicate cells")
    return fixture, by


def _read_old_nov10(path):
    by_case = {}
    with Path(path).open(newline="") as handle:
        for row in csv.DictReader(handle):
            by_case.setdefault(row["case_id"], row)
    return by_case


def _read_old_f2b(path):
    d = json.loads(Path(path).read_text())
    by = {}
    for key in ("cross-reads", "cross-writes"):
        for point in d["figures"][key]:
            if not isinstance(point, dict) or point.get("backend") != "tidehunter_nvme_rdma":
                continue
            job = point.get("job")
            if isinstance(job, dict) and job.get("durability_tier") in ("native", "synchronous"):
                k = (job.get("value_size"), job.get("profile"), job.get("durability_tier"))
                by.setdefault(k, job)
    return by


def old_reconstruction_diff(new_jobs, pop_path, f2b_path):
    populations = _read_old_nov10(pop_path)
    f2b = _read_old_f2b(f2b_path)
    standard_fixture, standard_old = _load_old_standard_fixture()
    diffs = []
    for new in new_jobs:
        if new.get("repeat") != 0:
            continue
        backend, size, profile = new["backend"], new["value_size"], new["profile"]
        old = None
        provenance = ""
        if size in OLD_SIZES:
            label = "th_kernel" if backend == "tidehunter_nvme_rdma" else "native"
            old = copy.deepcopy(standard_old.get((backend, size, profile)))
            if old is None:
                raise ValueError(f"old fixture lacks {backend}/{size}/{profile}")
            matches = [row for row in populations.values()
                       if row.get("label") == label and int(row.get("value_bytes", -1)) == size
                       and row.get("profile") == profile and row.get("cohort") == "primary_rf1"
                       and row.get("case_id") and row.get("operation")]
            # The exported population has one row per operation.  All rows for
            # one case agree on case_id, keys, concurrency and planned calls.
            cids = sorted({row["case_id"] for row in matches})
            if len(cids) != 1 or old.get("case_id") != cids[0]:
                raise ValueError(f"old CSV case identity {label}/{size}/{profile}: "
                                 f"{cids} fixture {old.get('case_id')}")
            row = next(row for row in matches if row["case_id"] == cids[0])
            for field, csv_name in (
                    ("keys", "keys"),
                    ("concurrency", "concurrency"),
                    ("measurement_operations", "planned_calls")):
                if int(row[csv_name]) != int(old[field]):
                    raise ValueError(f"{cids[0]} {field} {old[field]} != CSV {row[csv_name]}")
            provenance = (f"old 0d9bd94f1 _make_matrix fixture ({standard_fixture['source_commit']}); "
                          "CSV case_id/counts verified")
        elif backend == "tidehunter_nvme_rdma":
            tier = "synchronous" if profile == "read-concurrent" else "native"
            old = copy.deepcopy(f2b.get((size, profile, tier)))
            if old is None:
                raise ValueError(f"no old F2b job for {size}/{profile}/{tier}")
            provenance = "reconstructed from retained old F2b manifest job; CSV n/a (F2b)"
        else:
            # F2b contained no single-node rows, so there is no old native job.
            old = None
            provenance = "no old native 512/4096 job; new cell only"
        runtime_new = {key: value for key, value in new.items()
                       if not key.startswith("_")}
        fields = sorted(set(old or {}) | set(runtime_new))
        changed = []
        new_fields = []
        if old is None:
            new_fields = fields
        else:
            for field in fields:
                if old.get(field) != runtime_new.get(field):
                    changed.append({"field": field, "old": old.get(field),
                                    "new": runtime_new.get(field)})
        diffs.append({"case_id_new": new["case_id"], "backend": backend, "value_size": size,
                      "profile": profile, "old_case_id": (old or {}).get("case_id"),
                      "old_job_absent": old is None, "new_fields": new_fields,
                      "provenance": provenance, "changed_fields": changed,
                      "unchanged_field_count": len(fields) - len(changed) - len(new_fields)})
    return diffs


def preflight(jobs, labels, diffs, repeats, repeat_estimate_seconds=None):
    failures = []
    if len(jobs) != repeats * 38:
        failures.append(f"planned cases {len(jobs)} != {repeats * 38}")
    if repeats < REQUIRED_REPEATS:
        failures.append("fewer than three repeats")
    estimates = {}
    for job in jobs:
        if job.get("repeat_estimate_seconds") is not None:
            estimates.setdefault(job["repeat"], set()).add(job["repeat_estimate_seconds"])
    for repeat in range(repeats):
        if repeat not in estimates:
            failures.append(f"repeat {repeat} has no repeat_estimate_seconds guard")
            continue
        first = next(job for job in jobs if job["repeat"] == repeat)
        if first.get("repeat_estimate_seconds") is None:
            failures.append(f"repeat {repeat} guard is not on first job")
        if len(estimates[repeat]) != 1:
            failures.append(f"repeat {repeat} has differing repeat_estimate_seconds")
    measured = repeat_estimate_seconds
    fit_seconds = None
    if measured is not None:
        if type(measured) is not int or measured <= 0:
            failures.append("repeat_estimate_seconds must be positive")
        else:
            # Repo planning model: 45 min fleet setup plus 15 min margin plus
            # the measured duration of each required repeat (3).
            fit_seconds = 45 * 60 + 15 * 60 + REQUIRED_REPEATS * measured
            if fit_seconds > 2 * 3600:
                failures.append(f"measured repeat fit {fit_seconds}s exceeds 7200s window")
    orders = defaultdict(list)
    for job in jobs:
        orders[job["repeat"]].append(job)
    for repeat, rows in sorted(orders.items()):
        if len(rows) != 38:
            failures.append(f"repeat {repeat} has {len(rows)} jobs, expected 38")
            continue
        for index in range(19):
            pair = rows[index * 2:index * 2 + 2]
            backends = [row["backend"] for row in pair]
            if sorted(backends) != ["native", "tidehunter_nvme_rdma"]:
                failures.append(f"repeat {repeat} cell {index} engines {backends}")
            expected_first = "native" if index % 2 else "tidehunter_nvme_rdma"
            if backends[0] != expected_first:
                failures.append(f"repeat {repeat} cell {index} order {backends}")
            expected_cell = _cell_order()[index]
            for row in pair:
                if (row["value_size"], row["profile"]) != expected_cell:
                    failures.append(f"{row['case_id']} cell differs from {expected_cell}")
    for job in jobs:
        backend = job["backend"]
        if job.get("backend") not in ("tidehunter_nvme_rdma", "native"):
            failures.append(f"unexpected backend {backend}")
        if backend == "tidehunter_nvme_rdma":
            if job.get("durability_tier") != "native":
                failures.append(f"{job['case_id']} durability_tier != native")
            if "native_read_width" in job:
                failures.append(f"{job['case_id']} distributed carries native_read_width")
            expected_label = "th_distributed"
        else:
            if job.get("native_durability") != "page_cache":
                failures.append(f"{job['case_id']} native_durability != page_cache")
            width = job.get("native_read_width")
            if job["profile"] == "read-many32":
                if width != 16:
                    failures.append(f"{job['case_id']} read-many32 width {width} != 16")
                expected_label = "native_parallel_get"
            else:
                if width is not None:
                    failures.append(f"{job['case_id']} non-batch native width {width}")
                expected_label = "th_single"
        if labels.get(job["case_id"]) != expected_label:
            failures.append(f"{job['case_id']} label {labels.get(job['case_id'])} != {expected_label}")
        effective_field = "durability_tier" if backend == "tidehunter_nvme_rdma" else "native_durability"
        if str(job.get(effective_field, "")).lower() in ("synchronous", "value_wal_barrier"):
            failures.append(f"{job['case_id']} has forbidden synced tier {effective_field}")
        other_field = "native_durability" if effective_field == "durability_tier" else "durability_tier"
        if job.get(other_field) is not None:
            failures.append(f"{job['case_id']} carries stray {other_field}")
    expected_keys = [(size, profile) for size, profile in _cell_order()]
    if len(expected_keys) != 19:
        failures.append("cell order is not 19")
    if len(diffs) != 38:
        failures.append(f"old diff has {len(diffs)} repeat-0 cases, expected 38")
    standard_old = [d for d in diffs if d["value_size"] in OLD_SIZES]
    f2b_old = [d for d in diffs if d["value_size"] in CONTRACT_SIZES and d["backend"] == "tidehunter_nvme_rdma"]
    native_contract_absent = [d for d in diffs if d["value_size"] in CONTRACT_SIZES
                              and d["backend"] == "native"]
    if len(standard_old) != 30 or any(d["old_job_absent"] for d in standard_old):
        failures.append(f"old CSV-verified standard cells {len(standard_old)} != 30")
    if len(f2b_old) != 4 or any(d["old_job_absent"] for d in f2b_old):
        failures.append(f"old F2b cells {len(f2b_old)} != 4")
    if len(native_contract_absent) != 4 or any(not d["old_job_absent"] for d in native_contract_absent):
        failures.append(f"native 512/4096 absent-old cells {len(native_contract_absent)} != 4")
    for d in diffs:
        if d["old_job_absent"]:
            continue
        changed = {item["field"] for item in d["changed_fields"]}
        allowed = {"case_id", "durability_tier", "native_durability", "native_read_width",
                   "read_lanes", "repeat_estimate_seconds"}
        # repeat_estimate_seconds is the reviewed repeat-boundary guard field;
        # selection/owner_count/value_cache_size are added by the launch
        # selection after this matrix builder and are reported separately.
        unexpected = changed - allowed
        if unexpected:
            failures.append(f"{d['case_id_new']} old diff unexpected fields {sorted(unexpected)}")
    quote2 = ceiling()
    quote3 = ceiling(hours=3)
    if quote2["hard_ceiling_usd"] > 50.0:
        failures.append("2 h ceiling exceeds USD 50")
    return {
        "green": not failures,
        "failures": failures,
        "planned_cases": len(jobs),
        "required_cases": len([job for job in jobs if job["repeat"] < REQUIRED_REPEATS]),
        "cells_per_engine_per_repeat": 19,
        "repeat_estimate_seconds": measured,
        "required_fit_seconds": fit_seconds,
        "window_seconds": 2 * 3600,
        "repeat_count": repeats,
        "required_repeats": REQUIRED_REPEATS,
        "engines_page_cache_only": True,
        "old_csv_verified_cases": len(standard_old),
        "old_f2b_job_cases": len(f2b_old),
        "old_native_contract_absent": len(native_contract_absent),
        "ceiling_2h_usd": quote2["hard_ceiling_usd"],
        "ceiling_3h_usd": quote3["hard_ceiling_usd"],
        "ceiling_limit_usd": 50.0,
        "labels": {"distributed": "th_distributed", "single": "th_single",
                   "single_read_many32": "native_parallel_get"},
    }


def ceiling(hosts=FLEET_HOSTS, hours=2):
    duration, compute, cents = manual_campaign.reservation_quote(
        {"reservation_hours": hours, "owner_hosts": hosts - 1}, "z4m-highmem-16")
    return {"hosts": hosts, "reservation_hours": hours, "duration_seconds": duration,
            "compute_cents": compute, "ceiling_cents": cents,
            "expected_usd_at_compute": compute / 100.0,
            "hard_ceiling_usd": cents / 100.0}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--repeats", type=int, default=MAX_REPEATS)
    parser.add_argument("--repeat-estimate-seconds", type=int, default=None,
                        help="measured wall seconds of one 38-case repeat; stamped on first job of each repeat")
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--populations", type=Path,
                        default=Path("/home/hybr1d/Desktop/PDM/TideHunter/scratch/W4/brief-1213/docs/research/supervisor-brief-2026-12-15/evidence/nov10/populations.csv"))
    parser.add_argument("--f2b", type=Path,
                        default=Path("/home/hybr1d/Desktop/PDM/TideHunter/scratch/brief-v5-wt/docs/research/supervisor-brief-v5/data/cross-figure-manifest-v3.json"))
    args = parser.parse_args()
    if not REQUIRED_REPEATS <= args.repeats <= MAX_REPEATS:
        parser.error("repeats must be 3..5")
    jobs = make_new_jobs(args.repeats, args.repeat_estimate_seconds)
    diffs = old_reconstruction_diff(jobs, args.populations, args.f2b)
    labels = labels_for(jobs)
    required_cases = {job["case_id"] for job in jobs
                      if job["repeat"] < REQUIRED_REPEATS}
    args.output.mkdir(parents=True, exist_ok=True)
    preflight_result = preflight(jobs, labels, diffs, args.repeats, args.repeat_estimate_seconds)
    summary = {
        "schema_version": 1,
        "status": "plan_only_no_cloud_launch",
        "value_sizes": list(CELL_SIZES),
        "cells_per_engine_per_repeat": 19,
        "engines": ["th_distributed", "native_parallel_get/th_single"],
        "acknowledgement": "memory: page cache for both engines",
        "required_repeats": REQUIRED_REPEATS,
        "planned_repeats": args.repeats,
        "cases_required": REQUIRED_REPEATS * 38,
        "cases_planned": len(jobs),
        "fleet": {"stores": ["tidehunter_nvme_rdma", "native"], "hosts": FLEET_HOSTS,
                  "machine_type": "z4m-highmem-16", "window_hours": 2,
                  "reservation_30_minute_export_reserve": True},
        "ceiling_2h": ceiling(),
        "ceiling_3h": ceiling(hours=3),
        "labels": labels,
        "required_case_ids": sorted(required_cases),
        "old_diff": diffs,
        "preflight": preflight_result,
        "jobs": jobs,
    }
    (args.output / "plan.json").write_text(json.dumps(summary, indent=2, sort_keys=True) + "\n")
    (args.output / "jobs.json").write_text(json.dumps({"jobs": jobs}, indent=2, sort_keys=True) + "\n")
    (args.output / "preflight.json").write_text(
        json.dumps(preflight_result, indent=2, sort_keys=True) + "\n")
    lines = [
        "# Store comparison rerun plan", "",
        f"Cases: {len(jobs)} planned, {REQUIRED_REPEATS * 48} required "
        f"({REQUIRED_REPEATS} repeats x 24 cells x 2 engines).", "",
        f"Hard ceiling 2 h / 6 hosts: USD {summary['ceiling_2h']['hard_ceiling_usd']:.2f} "
        f"(compute USD {summary['ceiling_2h']['expected_usd_at_compute']:.2f}).", "",
        "## Cells", "",
        "| # | size | profile | caller | planned calls | warmup |",
        "|---:|---:|---|---:|---:|---:|"]
    for i, (size, profile) in enumerate(_cell_order()):
        base = _base_jobs()[("tidehunter_nvme_rdma", size, profile)]
        lines.append(f"| {i} | {size} | {profile} | {base['concurrency']} | "
                     f"{base['measurement_operations']} | {base['warmup_operations']} |")
    lines += ["", "## Old job field diff (repeat 0)", "",
              "| new case | backend | size | profile | old case | changed fields |",
              "|---|---|---:|---|---|---|"]
    for d in diffs:
        changed = ("no old native 512/4096 job" if d["old_job_absent"] else
                   ", ".join(f"{c['field']}: {c['old']!r} -> {c['new']!r}"
                             for c in d["changed_fields"]))
        lines.append(f"| {d['case_id_new']} | {d['backend']} | {d['value_size']} | "
                     f"{d['profile']} | {d['old_case_id']} | {changed} |")
    (args.output / "plan.md").write_text("\n".join(lines) + "\n")
    print(json.dumps({"cases_planned": len(jobs), "cases_required": REQUIRED_REPEATS * 38,
                      "ceiling_2h_usd": summary["ceiling_2h"]["hard_ceiling_usd"],
                      "output": str(args.output)}, sort_keys=True))


if __name__ == "__main__":
    main()
