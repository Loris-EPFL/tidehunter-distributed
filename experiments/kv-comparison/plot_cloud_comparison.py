#!/usr/bin/env python3
"""Offline, plan-aware matched-run figures from a cloud comparison export.

No raw samples are pooled. Single-planned-repeat observations have no run-to-run
variability estimate or whiskers. Multi-repeat points are medians of per-run
conditional quantiles, with observed run min/max whiskers, NOT CIs.
Matplotlib is imported only when rendering; data validation needs stdlib only.
"""
import argparse
from collections import Counter
import csv
import hashlib
import json
import math
from pathlib import Path
import statistics
import textwrap

import ack_contract
from cloud_campaign import BACKENDS, TIMED_EXPOSURE_TOLERANCE, comparison_backend


# One style per backend, including when only a subset is present in a cohort.
STYLES = {
    "native": ("Native", "#333333", "o", "-"),
    "tidehunter_tcp": ("TH RPC TCP/TLS", "#0072B2", "s", "-"),
    "tidehunter_nvme_tcp": ("TH NVMe/TCP", "#E69F00", "X", "-"),
    "tidehunter_nvme_rdma": ("TH NVMe/RDMA", "#009E73", "D", ":"),
    "tidehunter_spdk_rdma": ("TH SPDK NVMe/RDMA (direct file)", "#660099", "p", "--"),
    "tidehunter_spdk_live_rdma": ("TH live SPDK NVMe/RDMA (direct file)", "#AA4499", "P", "-."),
    "tidehunter_efa": ("TH EFA", "#56B4E9", "^", "--"),
    "tidehunter_efa_direct": ("TH EFA direct", "#009E73", "D", "-.") ,
    "tidehunter_efa_native": ("TH EFA native", "#D55E00", "v", "-"),
    "tidehunter_verbs": ("TH RPC verbs/TLS", "#5E3C99", "<", "--"),
    "tidehunter_verbs_native": ("TH RPC verbs (trusted)", "#B35806", ">", "-."),
    "tikv": ("TiKV", "#CC79A7", "P", "--"),
    "cassandra": ("Cassandra", "#8C6500", "X", ":"),
    "foundationdb": ("FoundationDB", "#7854A3", "h", "-."),
    "valkey_tcp": ("Valkey TCP", "#C23B83", "*", "--"),
    "valkey_rdma": ("Valkey RDMA", "#008B8B", "P", ":"),
    "garnet": ("Garnet", "#6F4E7C", "H", "--"),
    "kvrocks": ("Kvrocks", "#4C956C", "d", "-."),
}
PLANNABLE_BACKENDS = tuple(STYLES)
OBSERVED_NAMES = {"tikv": "tikv_raw", "cassandra": "cassandra_cql_vendor_unverified"}
TH = tuple(name for name in BACKENDS if name.startswith("tidehunter_"))
SIZES = (64, 256, 1024, 8192, 65536)
TIMINGS = ("api_ns", "response_ns", "scheduling_ns")
GOODPUT = ("success_calls_per_second", "success_logical_keys_per_second",
           "success_value_mib_per_second")
# Storage semantics: https://github.com/microsoft/garnet/blob/v2.2.5/website/docs/getting-started/configuration.md
# and https://github.com/apache/kvrocks/blob/v2.17.0/kvrocks.conf
BASE_CAPTION = (
    "No pooled quantiles or confidence/significance claims. Successful latency is conditional on operation/outcome. "
    "RF1 does not equalize consistency, durability, security, or transaction semantics. "
    "Primary RF1 only: native uses value_wal_barrier and TH explicit caches are off; other cohorts use their stated settings. "
    "Valkey GET remains RAM-resident, including cold OS; AOF writes are not value-WAL reads. "
    "Synced Valkey uses appendfsync always; periodic_sync uses everysec; os_buffered uses no. Neither relaxed mode proves a per-case page-cache write; Valkey page_cache is unsupported. "
    "Garnet's SSD hybrid log is distinct from its AOF; Kvrocks uses RocksDB WAL and SST files with compaction. "
    "Engine and OS caches and background work can affect reads and writes; no per-API disk incidence is implied. "
    "Live SPDK target file I/O bypasses the target OS page cache; device/controller caches remain. "
    "Warm OS is not guaranteed cache residency. Tail quantiles are descriptive, including small populations."
)


def canonical(value):
    return json.dumps(value, sort_keys=True, separators=(",", ":"))


def nonnegative(value, name):
    if isinstance(value, bool) or not isinstance(value, (int, float)) or not math.isfinite(value) or value < 0:
        raise ValueError(f"{name}: expected finite nonnegative number")
    return value


def integer(value, name, minimum=0):
    if isinstance(value, bool) or not isinstance(value, int) or value < minimum:
        raise ValueError(f"{name}: expected integer >= {minimum}")
    return value


def close(left, right):
    return math.isclose(left, right, rel_tol=1e-6, abs_tol=1e-7)


def validate_measurement_denominator(metrics, job):
    """Admit the case's offered-call denominator against its own measurement bound.

    A count-bound cell must hold exactly its planned calls, which equals the job's
    measurement operations. A duration-bound cell has no planned call count: its
    measurement operations are only the safety ceiling above the wall-clock
    window, so the campaign admission already certified `measurement_rows_complete`
    from drained raw rows and a window that ended at its bound. Those certified
    fields are re-checked here, and the count still cannot exceed its ceiling.
    """
    offered = integer(metrics.get("offered_calls"), "offered_calls", 1)
    success = integer(metrics.get("success_calls"), "success_calls")
    failed = integer(metrics.get("unsuccessful_calls"), "unsuccessful_calls")
    timed = metrics.get("measurement_seconds")
    if timed is None:
        if offered != success + failed or offered != metrics.get("planned_measurement_calls"):
            raise ValueError("inconsistent offered/success/unsuccessful/planned accounting")
        if offered != job["measurement_operations"]:
            raise ValueError("measurement count differs from job")
        return
    if (type(timed) not in (int, float) or isinstance(timed, bool) or timed <= 0
            or metrics.get("planned_measurement_calls") is not None
            or metrics.get("measurement_end") != "duration"):
        raise ValueError("duration-bound case lacks its wall-clock measurement evidence")
    ceiling = integer(metrics.get("measurement_operation_ceiling"), "measurement_operation_ceiling", 1)
    if ceiling != job["measurement_operations"] or offered > ceiling:
        raise ValueError("duration-bound offered calls differ from the job ceiling")
    if offered != success + failed:
        raise ValueError("inconsistent offered/success/unsuccessful accounting")
    elapsed = nonnegative(metrics.get("elapsed_seconds"), "elapsed_seconds")
    if elapsed < timed * TIMED_EXPOSURE_TOLERANCE:
        raise ValueError("duration-bound exposure is shorter than its wall-clock bound")


def validate_metrics(case):
    """Reject inconsistent denominators and duplicate operation/outcome groups."""
    metrics = case.get("metrics")
    if not isinstance(metrics, dict) or metrics.get("measurement_rows_complete") is not True:
        raise ValueError(f"{case['case_id']}: completed case lacks complete measurement metrics")
    success = integer(metrics.get("success_calls"), "success_calls")
    offered = integer(metrics.get("offered_calls"), "offered_calls", 1)
    validate_measurement_denominator(metrics, case["job"])
    if not close(nonnegative(metrics.get("success_fraction"), "success_fraction"), success / offered):
        raise ValueError("success fraction differs from offered denominator")
    elapsed = nonnegative(metrics.get("elapsed_seconds"), "elapsed_seconds")
    if not elapsed or not close(nonnegative(metrics.get(GOODPUT[0]), GOODPUT[0]), success / elapsed):
        raise ValueError("goodput differs from observed elapsed measurement span")
    seen, total, successful, keys = set(), 0, 0, 0
    for population in metrics.get("populations", []):
        identity = population.get("operation"), population.get("outcome")
        if None in identity or identity in seen:
            raise ValueError("missing or duplicate operation/outcome population")
        seen.add(identity)
        count = integer(population.get("count"), "population count", 1)
        logical = integer(population.get("logical_keys"), "logical_keys", 1)
        total += count
        if identity[1] in ("success", "ok"):
            successful += count
            keys += logical
        for timing in TIMINGS:
            summary = population.get(timing)
            if not isinstance(summary, dict):
                raise ValueError("missing timing summary")
            samples = integer(summary.get("sample_count"), "sample_count")
            if samples > count:
                raise ValueError("timed samples exceed population")
            values = [summary.get(key) for key in ("p50", "p95", "p99", "p999", "max")]
            if not samples:
                if any(value is not None for value in values):
                    raise ValueError("zero timed samples cannot have latency")
            else:
                for value in values:
                    nonnegative(value, timing)
                if values != sorted(values):
                    raise ValueError("quantiles are not monotone")
            if identity[1] == "rejected" and timing != "response_ns" and samples:
                raise ValueError("rejected arrivals have no API/scheduling clocks")
    if total != offered or successful != success:
        raise ValueError("population counts differ from workload accounting")
    if not close(nonnegative(metrics.get(GOODPUT[1]), GOODPUT[1]), keys / elapsed):
        raise ValueError("logical-key goodput differs from successful populations")
    nonnegative(metrics.get(GOODPUT[2]), GOODPUT[2])


class Dataset:
    def __init__(self, document):
        if document.get("schema_version") != 1 or not isinstance(document.get("cases"), list):
            raise ValueError("expected comparison.json schema_version 1 with cases")
        self.cases = document["cases"]
        if document.get("planned_cases") != len(self.cases):
            raise ValueError("planned_cases does not match case coverage")
        self.index = {}
        planned_repeats = set()
        ids, contracts, implementation_contracts = set(), {}, {}
        logical_data_contracts = {}
        tiers = self.durability_tiers = {}
        modes = self.contract_modes = {}
        self.ack_contracts = {}
        for case in self.cases:
            job = case["job"]
            case_id = case["case_id"]
            runtime_backend = job["backend"]
            backend = comparison_backend(job)
            contract_ack = ack_contract.selected(runtime_backend, job.get("ack_contract", "synced"))
            if self.ack_contracts.setdefault(backend, contract_ack) != contract_ack:
                raise ValueError(f"{backend}: ack_contract changes within one dataset; "
                                 "plot each selected acknowledgement contract from a separate comparison document")
            if backend not in STYLES:
                raise ValueError(f"unknown backend {backend}; add an explicit style")
            route = job.get("nvmeof_route")
            if route is not None:
                if runtime_backend not in ("tidehunter_nvme_tcp", "tidehunter_nvme_rdma") or route not in ("live", "sealed_read"):
                    raise ValueError("invalid requested NVMe-oF route")
                if (route == "sealed_read") != (job["cohort"] == "sealed_read"):
                    raise ValueError("NVMe-oF route and workload population disagree")
            integer(job["repeat"], "repeat")
            planned_repeats.add(job["repeat"])
            integer(job["value_size"], "value_size", 1)
            if case_id in ids or job.get("case_id") != case_id:
                raise ValueError("duplicate or inconsistent case identity")
            ids.add(case_id)
            key = (backend, job["cohort"], job["profile"], job["value_size"], contract_ack, job["repeat"])
            if key in self.index:
                raise ValueError("duplicate backend/cohort/profile/size/repeat identity")
            self.index[key] = case
            if case["status"] not in ("completed", "failed", "not_run"):
                raise ValueError("unknown case status")
            if case["status"] != "completed":
                # Failed measurements remain diagnostics, never performance points.
                if case["status"] == "not_run" and case.get("metrics") is not None:
                    raise ValueError("not-run case must not carry performance metrics")
                continue
            expected_backend = OBSERVED_NAMES.get(runtime_backend, runtime_backend)
            if route == "sealed_read":
                expected_backend += "_sealed_read"
            elif route == "live":
                expected_backend = "tidehunter_live_nvmeof"
            if case.get("backend", {}).get("name") != expected_backend:
                raise ValueError("job and observed backend differ")
            # The visibility and recovery modes are part of the contract too;
            # never join two modes of one backend in one series.
            contracted = (job.get("visibility", "native"), job.get("recovery", "native"))
            if modes.setdefault(backend, contracted) != contracted:
                raise ValueError(f"{backend}: visibility or recovery contract changes within one dataset; "
                                 "plot each contract arm from its own comparison document")
            implementation = {name: job[name] for name in
                              ("native_wal_geometry", "owner_read_resident_first", "durability_tier",
                               "visibility", "recovery") if name in job}
            implementation["ack_contract"] = contract_ack
            if "nvmeof_route" in job:
                implementation["nvmeof_route"] = job["nvmeof_route"]
            if backend == "native":
                implementation["native_config_preset"] = (
                    case.get("backend", {}).get("configuration", {}).get("native_config_preset"))
            if job["cohort"] == "sealed_read":
                logical_cell = (job["cohort"], job["profile"], job["value_size"], job["repeat"])
                logical_id = job.get("sealed_dataset", {}).get("data_id")
                if logical_cell in logical_data_contracts and logical_data_contracts[logical_cell] != logical_id:
                    raise ValueError("logical dataset contract changed between backends")
                logical_data_contracts[logical_cell] = logical_id
                implementation["mapped_eviction"] = job.get("evict_mapped_wal_before_measurement")
                implementation["sealed_io"] = {
                    key: job.get("sealed_dataset", {}).get(key) for key in
                    ("directness", "mapped_wal_eviction", "target_cache", "page_cache_policy")}
            if job["cohort"] == "native_write_regression":
                implementation["write_path"] = job.get("write_path")
            implementation_cell = (backend, job["cohort"], job["profile"], job["value_size"], contract_ack)
            if implementation_cell in implementation_contracts and implementation_contracts[implementation_cell] != implementation:
                raise ValueError("backend implementation contract changed between repetitions")
            implementation_contracts[implementation_cell] = implementation
            # One backend, one acknowledgement tier: a series never joins points of two
            # tiers. A pure-read cell is tier-independent and joins no tier.
            if (job.get("read_tier_independent") is not True
                    and tiers.setdefault(backend, job.get("durability_tier")) != job.get("durability_tier")):
                raise ValueError(f"{backend}: durability tier changes within one dataset; "
                                 "plot each tier from its own comparison document")
            contract = {name: value for name, value in job.items()
                        if name not in ("backend", "case_id", "repeat", "native_wal_geometry", "owner_read_resident_first", "nvmeof_route", "nvmeof_target", "durability_tier", "ack_contract")}
            for identity_field in ("read_tier", "sealed_dataset"):
                if isinstance(contract.get(identity_field), dict):
                    contract[identity_field] = {k: v for k, v in contract[identity_field].items()
                                                if k not in ("source_id", "data_id", "effective")}
            if job["cohort"] in ("sealed_read", "native_write_regression"):
                # These are backend implementation/instrumentation settings, not
                # workload shape. Keep the original settings in the appendix.
                contract.pop("read_lanes", None)
                contract.pop("diagnostics", None)
                contract.pop("write_path", None)
                if job["cohort"] == "sealed_read":
                    contract.pop("drop_os_caches", None)
                    contract.pop("evict_mapped_wal_before_measurement", None)
                if isinstance(contract.get("sealed_dataset"), dict):
                    contract["sealed_dataset"].pop("target_cache", None)
                    contract["sealed_dataset"].pop("page_cache_policy", None)
                    contract["sealed_dataset"].pop("mapped_wal_eviction", None)
                    contract["sealed_dataset"].pop("directness", None)
                    contract["sealed_dataset"].pop("cold_claim", None)
            cohort_cell = (job["cohort"], job["profile"], job["value_size"])
            if cohort_cell in contracts and contracts[cohort_cell] != contract:
                raise ValueError("workload contract changed between repetitions or backends")
            contracts[cohort_cell] = contract
            validate_metrics(case)
        completed = sum(case["status"] == "completed" for case in self.cases)
        if document.get("completed_cases") != completed:
            raise ValueError("completed_cases does not match coverage")
        self.planned_repeats = sorted(planned_repeats)
        self.single_repetition = len(self.planned_repeats) == 1
        self.minimum_common_repeats = 1 if self.single_repetition else 2
        observed_backends = {comparison_backend(case["job"]) for case in self.cases}
        selected = document.get("planned_backends", sorted(observed_backends))
        if (not isinstance(selected, list) or not selected
                or any(not isinstance(name, str) or name not in STYLES for name in selected)
                or len(selected) != len(set(selected))
                or not observed_backends <= set(selected)):
            raise ValueError("planned backend inventory is invalid or excludes observed cases")
        self.planned_backends = sorted(selected)

    def repetition_metadata(self):
        return {
            "repetition_mode": "single" if self.single_repetition else "multiple",
            "planned_backends": self.planned_backends,
            "current_backend_coverage": set(BACKENDS) <= set(self.planned_backends),
            "planned_repeats": self.planned_repeats,
            "minimum_common_repeats": self.minimum_common_repeats,
            "run_to_run_errorbars": not self.single_repetition,
            "aggregation": ("one independent repetition; source scalar metrics/conditional quantiles, never pooled samples"
                            if self.single_repetition else
                            "median of per-repeat scalar metrics/conditional quantiles, never pooled samples"),
            "variation": ("no run-to-run variability estimate; no between-run errorbars; no confidence/significance claim"
                          if self.single_repetition else
                          "observed min/max across matched repeats, NOT CI; no confidence/significance claim"),
            "repeat_policy": ("intersection of completed repeat identities across EVERY cell in each figure; "
                              "minimum one only when ALL planned cases have one repeat identity; "
                              "otherwise minimum two; no one-repeat fallback"),
        }

    def cell_key(self, cell):
        return cell + (self.ack_contracts.get(cell[0], "synced"),)

    def completed_repeats(self, cell):
        key_cell = self.cell_key(cell)
        return {key[-1] for key, case in self.index.items()
                if key[:-1] == key_cell and case["status"] == "completed"}

    def matched_repeats(self, cells):
        """No per-backend downselection: every point in a figure shares repeats."""
        sets = [self.completed_repeats(cell) for cell in cells]
        common = sorted(set.intersection(*sets)) if sets else []
        if len(common) < self.minimum_common_repeats:
            minimum = "one" if self.single_repetition else "two"
            raise ValueError(f"fewer than {minimum} common completed repeats across every requested cell; figure omitted")
        return common


def metric_value(case, metric, operation=None, outcome="success", percentile="p99"):
    metrics = case["metrics"]
    if metric in GOODPUT:
        return metrics[metric], None
    if metric == "rejection_fraction":
        count = sum(row["count"] for row in metrics["populations"] if row["outcome"] == "rejected")
        return count / metrics["offered_calls"], metrics["offered_calls"]
    if metric in TIMINGS:
        rows = [row for row in metrics["populations"]
                if row["operation"] == operation and row["outcome"] == outcome]
        if not rows or not rows[0][metric]["sample_count"]:
            return None, 0
        return rows[0][metric][percentile], rows[0][metric]["sample_count"]
    raise ValueError(f"unknown metric {metric}")


def aggregate_point(dataset, cell, repeats, metric, operation=None, outcome="success", percentile="p99"):
    observations = []
    for repeat in repeats:
        case = dataset.index.get(dataset.cell_key(cell) + (repeat,))
        if case is None or case["status"] != "completed":
            return None, "failed or missing matched case"
        value, samples = metric_value(case, metric, operation, outcome, percentile)
        if value is None:
            return None, f"{operation}/{outcome}/{metric} absent or untimed in repeat {repeat}; not zero"
        identity = case_identity(case)
        observations.append({"repeat": repeat, **identity, "value": value,
                             "timed_sample_count_or_denominator": samples})
    values = [item["value"] for item in observations]
    if len(values) < dataset.minimum_common_repeats:
        return None, f"fewer than {dataset.minimum_common_repeats} matched observations; not a comparative point"
    return {"backend": cell[0], "cohort": cell[1], "profile": cell[2], "value_bytes": cell[3],
            "ack_contract": dataset.ack_contracts.get(cell[0], "synced"),
            "operation": operation, "outcome": outcome if operation else "whole_workload",
            "metric": metric, "percentile": percentile if metric in TIMINGS else None,
            "repeats": repeats, "observations": observations, "median": statistics.median(values),
            "observed_min": min(values), "observed_max": max(values),
            "repetition_mode": "single" if dataset.single_repetition else "multiple",
            "independent_repetitions": len(repeats), "run_to_run_errorbars": not dataset.single_repetition}, None


def case_identity(case):
    job = case["job"]
    source = job.get("sealed_dataset") or job.get("read_tier") or {}
    if not isinstance(source, dict):
        source = {}
    return {"case_id": case["case_id"], "backend": comparison_backend(job),
            "runtime_backend": job["backend"],
            "durability_tier": ("read-path-tier-independent" if job.get("read_tier_independent") is True
                                else job.get("durability_tier")),
            "visibility": job.get("visibility", "native"),
            "recovery": job.get("recovery", "native"),
            "ack_contract": ack_contract.selected(job["backend"], job.get("ack_contract", "synced")),
            "requested_nvmeof_route": job.get("nvmeof_route"),
            "requested_nvmeof_target": job.get("nvmeof_target"),
            "source_id": source.get("source_id"), "data_id": source.get("data_id")}


def evidence_appendix(dataset):
    """Keep each case's supplied evidence intact; missing is unknown, never zero."""
    fields = ("dataset_source", "nvmeof_trace_evidence", "nvmeof_trace_raw_location", "trace_event_ratios",
              "nvmeof_measurement_qualification", "nvmeof_target_evidence", "measurement_read_evidence",
              "cold_device_evidence", "cold_device_raw_location",
              "read_diagnostics", "write_diagnostics", "read_tier_qualification",
              "read_path_qualification", "raw_samples", "samples",
              "spdk_target_measurement", "spdk_target_io", "raw_artifacts", "artifacts_sha256")
    return [{
        **case_identity(case), "status": case["status"],
        "cohort": case["job"]["cohort"], "profile": case["job"]["profile"], "job": case["job"],
        "repeat": case["job"]["repeat"],
        "evidence": {field: case.get(field) for field in fields},
        "availability_note": "null means not supplied or unsupported, not a measured zero",
    } for case in dataset.cases]


def sealed_campaign_specs(cases):
    """Use only planned cells and keep baseline and diagnostic populations separate."""
    specs = []
    for cohort in ("sealed_read", "native_write_regression"):
        selected = [case for case in cases if case["job"]["cohort"] == cohort]
        for profile in sorted({case["job"]["profile"] for case in selected}):
            jobs = [case["job"] for case in selected if case["job"]["profile"] == profile]
            operations = set()
            for job in jobs:
                mix = job.get("mix")
                if not isinstance(mix, dict):
                    raise ValueError(f"{cohort}/{profile}: workload mix unavailable")
                active = [name for name, weight in mix.items() if weight]
                if len(active) != 1 or active[0] not in ("read", "get_many", "put", "put_batch"):
                    raise ValueError(f"{cohort}/{profile}: expected a pure read, get_many, put or put_batch mix")
                operations.add(active[0])
            if len(operations) != 1:
                raise ValueError(f"{cohort}/{profile}: incompatible operation mixes")
            operation = operations.pop()
            series = []
            for backend in PLANNABLE_BACKENDS:
                sizes = sorted({job["value_size"] for job in jobs if comparison_backend(job) == backend})
                if sizes:
                    series.extend(size_series((backend,), cohort, profile, sizes))
            specs.append(dict(name=cohort + "-" + profile, title=cohort + " — " + profile,
                              series=series,
                              panels=[panel("API p50", "api_ns", operation, "p50"),
                                      panel("API p99", "api_ns", operation)] + goodput_panels(),
                              columns=3, xkind="size", xticks=None,
                              caption="Separate per-case populations; baseline and diagnostic cases are not pooled. "
                              "Backend-specific lane, cache, cache-drop and diagnostic settings differ; see case jobs. "
                              "NVMe arms read pinned sealed exports, not a new live-WAL write path. Logical data match, "
                              "but original WAL and export image have independent page caches and physical source identities. "
                              "SPDK file AIO bypasses the target OS page cache; repeat-read is not a RAM-cache-hit claim. "
                              "Get-many latency is per call, not per key. Trace evidence is device or transport "
                              "scoped, not per-API, NAND or pure wire latency. "))
    return specs


def panel(title, metric, operation=None, percentile="p99", outcome="success", **kwargs):
    return dict(title=title, metric=metric, operation=operation, percentile=percentile,
                outcome=outcome, **kwargs)


def size_series(backends, cohort, profile, sizes=SIZES, suffix=""):
    return [{"label": STYLES[backend][0] + (" / sealed export" if cohort == "sealed_read" and backend.startswith("tidehunter_nvme_") else "") + suffix,
             "backend": backend, "cells": [(backend, cohort, profile, size) for size in sizes], "x": list(sizes)}
            for backend in backends]


def goodput_panels():
    return [panel("Whole-workload successful calls", GOODPUT[0]),
            panel("Successful logical keys", GOODPUT[1]),
            panel("Successful value payload", GOODPUT[2])]


def figure_specs(backends=BACKENDS, cohorts=()):
    specs = []
    tidehunter_backends = tuple(name for name in backends if name.startswith("tidehunter_"))

    def add(name, title, series, panels, columns, caption, xkind="size", xticks=None):
        if not series:
            return
        specs.append(dict(name=name, title=title, series=series, panels=panels, columns=columns,
                          caption=caption, xkind=xkind, xticks=xticks))
    focused = any(name.startswith("read_tier_") for name in cohorts)
    for cohort in sorted(name for name in cohorts if name.startswith("read_tier_") or
                         (focused and name == "registered_ram_fullset_control")):
        for profile, operation in (("read-tier-baseline", "read"), ("read-tier-profiled", "read"),
                                   ("read-tier-c16-scalar-baseline", "read"),
                                   ("read-tier-c16-scalar-profiled", "read"),
                                   ("read-tier-c16-batch32-baseline", "get_many"),
                                   ("read-tier-c16-batch32-profiled", "get_many")):
            historical = cohort.startswith(("read_tier_owner_hit", "read_tier_registered",
                                             "read_tier_first_touch_no_promotion"))
            add(cohort + "-" + profile, ("Historical: " if historical else "") + cohort + " — " + profile,
                size_series(backends, cohort, profile, (256, 1024, 8192, 65536)),
                [panel("API p50", "api_ns", operation, "p50"), panel("API p99", "api_ns", operation)],
                2, ("Historical removed owner-cache/registered-value cohort. " if historical else "") +
                "Distinct per-case populations; configured tiers are not pure-path claims. "
                "Consult per-case qualification and cache/device evidence; no block timing is per-API NAND latency.")

    for profile, operation, title in (("read-concurrent", "read", "Pure reads"),
                                      ("write-concurrent", "put", "Pure writes"),
                                      ("read-many32", "get_many", "Read-many32")):
        add("primary-" + profile, title + " — primary RF1, c16",
            size_series(backends, "primary_rf1", profile),
            [panel("API p50", "api_ns", operation, "p50"), panel("API p99", "api_ns", operation),
             panel("Response p99", "response_ns", operation)] + goodput_panels(), 3,
            "Closed-loop c16; all five value sizes. " +
            ("Get-many latency is PER CALL of 32 keys, not per key. FoundationDB performs 32 sequential transaction gets. "
             if operation == "get_many" else "One key per API call. ") +
            "Valkey get-many uses ordered bounded per-key GET routing, not cross-slot MGET; no atomic PUT-batch support. ")
    mixed = size_series(backends, "primary_rf1", "point-mixed")
    add("primary-point-mixed-latency", "Point-mixed — primary RF1, c1", mixed,
        [panel(f"{operation} API {quantile}", "api_ns", operation, quantile)
         for quantile in ("p50", "p99") for operation in ("read", "put", "delete", "missing_read")], 4,
        "Closed-loop c1: 45% read, 45% put, 5% delete, 5% missing_read. Missing-read success is a successful absence result, not a hit. "
        "Each operation/outcome remains separate; delete/missing tails have small populations. ")
    add("primary-point-mixed-goodput", "Point-mixed — whole-workload goodput, c1", mixed,
        goodput_panels(), 3, "Goodput covers the ENTIRE mixed workload, not the adjacent operation-specific latency populations. "
        "Value MiB/s uses successful value payload accounting, not wire traffic or delete/missing bytes. ")
    offered = [{"label": STYLES[backend][0], "backend": backend,
                "cells": [(backend, "primary_rf1", f"offered-{rate}", 1024) for rate in (1000, 10000, 50000)],
                "x": [1000, 10000, 50000]} for backend in backends]
    add("offered-load-accounting", "Offered load — 1 KiB, c32", offered,
        goodput_panels() + [panel("Rejected arrivals / offered arrivals", "rejection_fraction")], 2,
        "Open-loop 70% read / 30% put; c32 dispatch bound; configured arrival rates, not achieved throughput, on x. "
        "Rejection fractions retain ALL offered arrivals in the denominator. Goodput uses observed measurement span. ", "offered")
    add("offered-load-tails", "Offered-load conditional p99 — 1 KiB, c32", offered,
        [panel(f"{operation} {metric.removesuffix('_ns')} p99 / success", metric, operation)
         for operation in ("read", "put") for metric in TIMINGS] +
        [panel(f"{operation} response p99 / rejected", "response_ns", operation, outcome="rejected")
         for operation in ("read", "put")], 3,
        "Success and rejected populations are NEVER mixed. API is dispatch-to-completion; response is scheduled-arrival-to-completion; "
        "scheduling is arrival-to-dispatch. Rejected arrivals have response only (API/scheduling undefined). "
        "Rejected-response points require a timed rejection in every matched repeat; missing populations are gaps, not zeros. "
        "Read with offered-load-accounting; fast conditional tails alone do not imply accepting offered load. ", "offered")
    zipf = []
    for backend in backends:
        zipf.append({"label": STYLES[backend][0], "backend": backend,
                     "cells": [(backend, "primary_rf1", profile, 1024) for profile in ("read-concurrent", "zipf-read")],
                     "x": [0, 1]})
    add("zipf-versus-uniform", "Uniform versus Zipf(0.99) — 1 KiB reads, c16", zipf,
        [panel("API p50", "api_ns", "read", "p50"), panel("API p99", "api_ns", "read"),
         panel("Successful calls", GOODPUT[0])], 3,
        "Same 1 KiB c16 pure-read profile; access frequency differs, not key-bit distribution. No explicit coordinator/owner cache in either primary cohort. ",
        "category", ["Uniform", "Zipf 0.99"])
    cache_series, cache_panels = [], []
    # Separate panels, not a pooled cache-mode curve or an unmatched c16 baseline.
    for cohort, profile, cache_backends, label in (
            ("coordinator_cache_configured", "coordinator-cache", tidehunter_backends, "Coordinator cache"),
            ("owner_cache_configured", "owner-cache", tidehunter_backends, "Owner cache"),
            ("registered_ram_configured", "registered-ram", ("tidehunter_efa_native",), "Registered RAM")):
        if cohort != "coordinator_cache_configured" and cohort not in cohorts:
            continue
        cache_backends = tuple(name for name in cache_backends if name in backends)
        if not cache_backends:
            continue
        rows = size_series(cache_backends, cohort, profile, (256, 8192))
        cache_series.extend(rows)
        for metric, quantile, heading in (("api_ns", "p50", "API p50"), ("api_ns", "p99", "API p99"),
                                          (GOODPUT[0], "p99", "successful calls")):
            cache_panels.append(panel(f"{label}: {heading}", metric, "read" if metric in TIMINGS else None,
                                      quantile, cohort_filter=cohort))
    add("cache-cohorts", "Separate configured-cache cohorts — c1, 256 B and 8 KiB", cache_series,
        cache_panels, 3, "Every row is a distinct c1 cohort; no comparison against primary c16 pure reads. "
        "The coordinator cache is distinct from Linux page cache. Historical owner-cache cohorts include "
        "misses/WAL fallbacks and are not isolated hits. Historical registered RAM is mixed RMA plus "
        "message fallback, NOT isolated RDMA latency. "
        "Cumulative path counters include preload/warmup/qualification and are not timing fractions. ")
    read_modes = (("read-concurrent", "read", 1024, "1 KiB scalar"),
                  ("read-many32", "get_many", 8192, "8 KiB batch32"))
    for profile, operation, size, label in (
            read_modes if "resident_first_stage_diagnostics" in cohorts else ()):
        modes = [{"label": STYLES[backend][0], "backend": backend,
                  "cells": [(backend, cohort, profile, size) for cohort in
                            ("read_stage_diagnostics", "resident_first_stage_diagnostics")],
                  "x": [0, 1]} for backend in tidehunter_backends]
        add("read-modes-" + profile, "Historical: " + label + " — matched sampled read modes, c16", modes,
            [panel("API p50", "api_ns", operation, "p50"),
             panel("API p99", "api_ns", operation)] + goodput_panels(), 3,
            "Separate diagnostic cohorts, unchanged key count and measured call count, explicit caches zero. "
            "Resident-first has bounded NOWAIT attempts and async fallback; consult actual path counters. "
            "Sampled-prefix stage clocks are not the complete API population or physical SSD service. ",
            "category", ["Async only", "Resident first"])
    if "tidehunter_efa_native" in backends and "registered_ram_fullset_control" in cohorts:
        for profile, operation, size in (("registered-scalar", "read", 1024),
                                         ("registered-many32", "get_many", 8192)):
            add("registered-fullset-" + profile, "Historical qualified registered full-set " + profile + " — c1",
                size_series(("tidehunter_efa_native",), "registered_ram_fullset_control", profile, (size,)),
                [panel("API p50", "api_ns", operation, "p50"),
                 panel("API p99", "api_ns", operation)] + goodput_panels(), 3,
                "All 4096 logical keys; explicit complete warm-up, one read lane per owner, uniform measurement. "
                "Only independently qualified no-fallback hardware-read cases enter this figure; "
                "not a comparison against primary c16, first-access costs or a hardware-only RTT. ")
    cold = [{"label": STYLES[backend][0], "backend": backend,
             "cells": [(backend, "cold_os_cache", "cold-os-large", 65536)], "x": [i]}
            for i, backend in enumerate(backends)]
    add("cold-os-cache", "Cold-OS-cache protocol — 64 KiB reads, c16", cold,
        [panel("API p50", "api_ns", "read", "p50"), panel("API p99", "api_ns", "read")] + goodput_panels(), 3,
        "8 GiB value preload, no warmup, cache-drop gate. Valkey GET remains RAM-resident: AOF is not a read backing store. "
        "Cold OS does NOT mean isolated NVMe/device latency: engine and controller caches, network, scheduling and metadata may contribute. "
        "Systems must meet the planned-mode completion minimum to enter this separate cohort; "
        "all plotted systems share matched repeats and exclusions remain explicit. Missing results are never plotted as zero. ",
        "backend", [STYLES[name][0] for name in backends])
    if "native" not in backends:
        return specs
    native = []
    for cohort, suffix in (("primary_rf1", " / WAL barrier"), ("native_pagecache", " / pagecache")):
        for profile, short in (("point-mixed", "mixed c1"), ("read-many32", "many32 c16")):
            rows = size_series(("native",), cohort, profile, suffix=suffix + " / " + short)
            rows[0]["variant"] = len(native)
            native.extend(rows)
    add("native-pagecache-latency", "Native pagecache versus value-WAL barrier — distinct durability", native,
        [panel(f"{operation} API {quantile}", "api_ns", operation, quantile,
               profile_filter="read-many32" if operation == "get_many" else "point-mixed")
         for quantile in ("p50", "p99") for operation in ("read", "put", "delete", "missing_read", "get_many")], 5,
        "Native-only durability extras; pagecache acknowledgment is not equivalent to value_wal_barrier. "
        "Point-mixed c1 operations are separate; get_many c16 is one 32-key call. Both modes can use Linux page cache for reads. ")
    add("native-pagecache-goodput", "Native durability extras — whole-workload goodput", native,
        goodput_panels(), 3, "Four labeled series: mixed c1 and read-many32 c16, each with barrier/pagecache durability. "
        "Do not interpret different profiles/concurrency as a durability-only speedup. ")
    if "native_async_write" in cohorts:
        writes = []
        for cohort, suffix in (("primary_rf1", " / WAL barrier"),
                               ("native_async_write", " / foreground without barrier")):
            rows = size_series(("native",), cohort, "write-concurrent", suffix=suffix)
            rows[0]["variant"] = len(writes)
            writes.extend(rows)
        add("native-write-boundaries", "Native pure writes — distinct acknowledgement boundaries",
            writes, [panel("API p50", "api_ns", "put", "p50"),
                     panel("API p99", "api_ns", "put")] + goodput_panels(), 3,
            "Closed-loop c16, identical planned workload; foreground completion does not wait for the "
            "per-put Value-WAL barrier. These are distinct durability populations, not equivalent acknowledgements.")
    return specs


def build_figures(dataset):
    figures, omitted = [], []
    # Select from the frozen plan, never infer selection from successful cases.
    # Historical reports without explicit inventory retain their planned case rows.
    backends = tuple(name for name in PLANNABLE_BACKENDS
                     if name != "tidehunter_spdk_rdma" and name in dataset.planned_backends)
    specs = figure_specs(backends, {case["job"]["cohort"] for case in dataset.cases})
    specs.extend(sealed_campaign_specs(dataset.cases))
    for spec in specs:
        unavailable = []
        if spec["name"] == "cold-os-cache":
            available = []
            for series in spec["series"]:
                cell = series["cells"][0]
                if len(dataset.completed_repeats(cell)) >= dataset.minimum_common_repeats:
                    available.append(series)
                else:
                    unavailable.append({
                        "backend": series["backend"],
                        "reason": f"Fewer than {dataset.minimum_common_repeats} completed cold-OS repeats required by planned mode",
                        "case_ids": [case["case_id"] for key, case in dataset.index.items()
                                     if key[:-1] == dataset.cell_key(cell)]})
            spec = dict(spec, series=available)
        cells = list(dict.fromkeys(cell for series in spec["series"] for cell in series["cells"]))
        try:
            repeats = dataset.matched_repeats(cells)
        except ValueError as error:
            omitted.append({"figure": spec["name"], "reason": str(error),
                            **({"unavailable_systems": unavailable} if spec["name"] == "cold-os-cache" else {})})
            continue
        qualifications = {}
        if spec["name"].startswith("registered-fullset-"):
            for cell in cells:
                for repeat in repeats:
                    case = dataset.index[dataset.cell_key(cell) + (repeat,)]
                    proof = case.get("read_path_qualification")
                    if (not isinstance(proof, dict) or proof.get("qualified") is not True
                            or proof.get("hardware_read_required") is not True):
                        unavailable.append({"case_id": case["case_id"],
                                            "reason": "no qualified no-fallback hardware-read evidence"})
                    else:
                        qualifications[case["case_id"]] = proof
            if unavailable:
                omitted.append({"figure": spec["name"], "reason": "registered full-set qualification failed",
                                "unavailable_systems": unavailable})
                continue
        result = {key: value for key, value in spec.items() if key not in ("series", "panels")}
        result.update(repeats=repeats, panels=[], files=[spec["name"] + extension for extension in (".png", ".pdf")])
        result.update(dataset.repetition_metadata())
        result.update(independent_repetitions=len(repeats), run_to_run_errorbars=not dataset.single_repetition)
        if qualifications:
            result["read_path_qualifications"] = qualifications
        repeat_names = ", ".join("r" + str(value) for value in repeats)
        if dataset.single_repetition:
            result["title"] += f"\nOne independent repetition ({repeat_names}); no run-to-run variability estimate"
            result["caption"] += ("One independent repetition; points are source per-case values/conditional quantiles. "
                                  "No run-to-run variability estimate or between-run errorbars. ")
        else:
            result["title"] += "\nMatched repeats " + repeat_names
            result["caption"] += ("Points: median of matched per-repeat values; whiskers: observed run min/max, NOT confidence intervals. "
                                  "Few repetitions support no confidence claim. ")
        used = set()
        for number, request in enumerate(spec["panels"]):
            plotted = dict(request, id=f"{spec['name']}:{number}", series=[], unavailable=[])
            for source in spec["series"]:
                points = []
                for x, cell in zip(source["x"], source["cells"]):
                    if request.get("cohort_filter", cell[1]) != cell[1] or request.get("profile_filter", cell[2]) != cell[2]:
                        continue
                    point, reason = aggregate_point(dataset, cell, repeats, request["metric"],
                                                    request["operation"], request["outcome"], request["percentile"])
                    if reason:
                        plotted["unavailable"].append({"cell": cell, "x": x, "reason": reason})
                    else:
                        point["x"] = x
                        points.append(point)
                        used.update(item["case_id"] for item in point["observations"])
                if points:
                    plotted["series"].append({key: value for key, value in source.items() if key not in ("cells", "x")} | {"points": points})
                    plotted["series"][-1]["ack_contract"] = dataset.ack_contracts[source["backend"]]
                    if dataset.ack_contracts[source["backend"]] != "synced":
                        plotted["series"][-1]["label"] += f" ({dataset.ack_contracts[source['backend']]} ack)"
            plotted["status"] = "available" if plotted["series"] else "unavailable"
            if not plotted["series"]:
                plotted["reason"] = "No complete matched operation/outcome timing population; not plotted as zero"
            result["panels"].append(plotted)
        result["case_ids"] = sorted(used)
        result["ack_contract_by_backend"] = {
            backend: dataset.ack_contracts[backend] for backend in
            dict.fromkeys(series["backend"] for panel in result["panels"] for series in panel["series"])}
        external_contracts = [f"{backend}={contract}" for backend, contract in
                              result["ack_contract_by_backend"].items()
                              if backend in ("valkey_tcp", "valkey_rdma", "kvrocks")]
        if external_contracts:
            result["caption"] += "Selected external ack_contract: " + ", ".join(external_contracts) + ". "
        result["caption"] += BASE_CAPTION
        if spec["name"] == "cold-os-cache":
            result["unavailable_systems"] = unavailable
            result["caption"] += f" Cold-cohort inclusion requires at least {dataset.minimum_common_repeats} completed repetition(s) per system."
        figures.append(result)
    return figures, omitted


def coverage(dataset):
    result = {"total": dict(Counter(case["status"] for case in dataset.cases)), "by_backend": {}, "by_cohort": {},
              **dataset.repetition_metadata(),
              "title": ("Campaign coverage — one planned independent repetition\nNo run-to-run variability estimate" if dataset.single_repetition else
                        "Campaign coverage — all planned repeats, not the matched performance subset"),
              "caption": ("Coverage counts are not performance zeros. Performance figures use only their stated common complete repetition identities. "
                          "Completed/failed/not_run are original campaign states, not reconstructed successes; no new runs or Sui replay. "
                          + ("One independent repetition; no run-to-run variability estimate or between-run errorbars."
                             if dataset.single_repetition else
                             "Coverage includes all planned repetitions, not just the matched performance subset."))}
    for field, destination in (("backend", "by_backend"), ("cohort", "by_cohort")):
        for name in sorted({case["job"][field] for case in dataset.cases}):
            result[destination][name] = dict(Counter(case["status"] for case in dataset.cases if case["job"][field] == name))
    return result


def render(figures, coverage_data, output):
    import matplotlib
    matplotlib.use("Agg")
    import matplotlib.pyplot as plt
    from matplotlib.lines import Line2D
    plt.rcParams.update({"font.size": 10, "axes.titlesize": 11, "axes.labelsize": 10,
                         "legend.fontsize": 9, "pdf.fonttype": 42, "savefig.dpi": 200})
    units = {GOODPUT[0]: "Successful API calls/s", GOODPUT[1]: "Successful logical keys/s",
             GOODPUT[2]: "Successful value MiB/s", "rejection_fraction": "Rejected / offered arrivals"}
    for figure in figures:
        columns = min(3, figure["columns"])
        rows = math.ceil(len(figure["panels"]) / columns)
        fig, axes = plt.subplots(rows, columns, figsize=(5.0 * columns, 3.7 * rows + 3.3), squeeze=False)
        labels = {}
        for axis, item in zip(axes.flat, figure["panels"]):
            axis.set_title(item["title"])
            axis.set_ylabel("Latency (µs per API call)" if item["metric"] in TIMINGS else units[item["metric"]])
            if item["status"] == "unavailable":
                axis.text(.5, .5, "Unavailable\n(no matched timing population)", ha="center", transform=axis.transAxes)
                continue
            positive, zero = False, False
            for series in item["series"]:
                label, color, marker, line = STYLES[series["backend"]]
                variant = series.get("variant")
                if variant is not None:
                    line = ("-", "--", "-.", ":")[variant]
                    marker = ("o", "s", "^", "D")[variant]
                points = series["points"]
                scale = 1 / 1000 if item["metric"] in TIMINGS else 1
                x = [point["x"] for point in points]
                y = [point["median"] * scale for point in points]
                error = ([[(point["median"] - point["observed_min"]) * scale for point in points],
                          [(point["observed_max"] - point["median"]) * scale for point in points]]
                         if figure["run_to_run_errorbars"] else None)
                positive |= any(value > 0 for value in y)
                zero |= any(point["observed_min"] == 0 for point in points)
                # Do not connect across an unavailable x: missing values are explicit NaN gaps.
                unavailable_x = {entry["x"] for entry in item["unavailable"] if entry["cell"][0] == series["backend"]}
                if unavailable_x:
                    lookup = dict(zip(x, y))
                    joined = sorted(set(x) | unavailable_x)
                    axis.plot(joined, [lookup.get(value, math.nan) for value in joined], color=color, linestyle=line)
                    line_for_error = "none"
                else:
                    line_for_error = line if figure["xkind"] != "backend" else "none"
                if figure["run_to_run_errorbars"]:
                    axis.errorbar(x, y, yerr=error, color=color, marker=marker, linestyle=line_for_error,
                                  capsize=3, markersize=5, linewidth=1.3)
                else:
                    axis.plot(x, y, color=color, marker=marker, linestyle=line_for_error,
                              markersize=5, linewidth=1.3)
                labels[series["label"]] = Line2D([], [], color=color, marker=marker, linestyle=line)
            if item["metric"] == "rejection_fraction":
                axis.set_ylim(-.02, 1.02)
            elif positive and not zero:
                axis.set_yscale("log")
            elif positive:
                axis.set_yscale("symlog", linthresh=1)
            if figure["xkind"] == "size":
                axis.set_xscale("log", base=2)
                ticks = sorted({point["x"] for source in item["series"] for point in source["points"]})
                axis.set_xticks(ticks, [str(value) for value in ticks])
                axis.set_xlabel("Value size (bytes)")
            elif figure["xkind"] == "offered":
                axis.set_xscale("log")
                axis.set_xticks([1000, 10000, 50000], ["1k", "10k", "50k"])
                axis.set_xlabel("Configured offered API calls/s")
            else:
                axis.set_xticks(range(len(figure["xticks"])), figure["xticks"],
                                rotation=45 if figure["xkind"] == "backend" else 0,
                                ha="right" if figure["xkind"] == "backend" else "center")
                if figure["xkind"] == "backend":
                    excluded = [STYLES[entry["backend"]][0] for entry in figure.get("unavailable_systems", [])]
                    if excluded:
                        axis.text(.98, .97, "Unavailable: " + ", ".join(excluded), transform=axis.transAxes,
                                  ha="right", va="top", fontsize=9)
            axis.grid(True, which="major", alpha=.25)
        for axis in list(axes.flat)[len(figure["panels"]):]:
            axis.set_visible(False)
        fig.suptitle(figure["title"], fontsize=15, y=.995)
        fig.legend(list(labels.values()), list(labels), loc="upper center", bbox_to_anchor=(.5, .947), ncol=min(4, len(labels)))
        caption = "\n".join(textwrap.wrap(figure["caption"], width=columns * 49))
        fig.text(.025, .015, caption, va="bottom", fontsize=8)
        fig.tight_layout(rect=(0, .19 if rows > 1 else .30, 1, .88))
        for name in figure["files"]:
            fig.savefig(output / name, bbox_inches="tight")
        plt.close(fig)
    fig, axes = plt.subplots(1, 2, figsize=(16, 7.5))
    for axis, key, title in zip(axes, ("by_backend", "by_cohort"), ("By backend", "By cohort")):
        names = list(coverage_data[key])
        bottom = [0] * len(names)
        for status, color in (("completed", "#009E73"), ("failed", "#D55E00"), ("not_run", "#999999")):
            counts = [coverage_data[key][name].get(status, 0) for name in names]
            bars = axis.bar(range(len(names)), counts, bottom=bottom, color=color, label=status)
            axis.bar_label(bars, labels=[str(count) if count else "" for count in counts], label_type="center", fontsize=9)
            bottom = [a + b for a, b in zip(bottom, counts)]
        axis.set_xticks(range(len(names)), [STYLES[name][0] if key == "by_backend" else name for name in names], rotation=40, ha="right")
        axis.set_ylabel("Planned cases (count)")
        axis.set_title(title)
        axis.legend()
    fig.suptitle(coverage_data["title"])
    fig.text(.03, .025, "\n".join(textwrap.wrap(coverage_data["caption"], width=145)), fontsize=10)
    fig.tight_layout(rect=(0, .11, 1, .94))
    for extension in ("png", "pdf"):
        fig.savefig(output / ("coverage." + extension), bbox_inches="tight")
    plt.close(fig)


def export_data(figures, coverage_data, output):
    fields = ["figure", "panel", "series", "backend", "runtime_backend", "ack_contract", "durability_tier",
              "visibility", "recovery", "requested_nvmeof_route", "requested_nvmeof_target",
              "source_id", "data_id", "cohort", "profile", "value_bytes", "x", "operation", "outcome",
              "metric", "percentile", "unit", "median", "observed_min", "observed_max", "repeat", "case_id", "value",
              "timed_sample_count_or_denominator", "repetition_mode", "independent_repetitions",
              "run_to_run_errorbars", "planned_repeats", "aggregation", "variation"]
    with (output / "plot-data.csv").open("w", newline="") as stream:
        writer = csv.DictWriter(stream, fieldnames=fields)
        writer.writeheader()
        for figure in figures:
            for item in figure["panels"]:
                for series in item["series"]:
                    for point in series["points"]:
                        base = {key: point.get(key) for key in fields if key in point}
                        base.update(figure=figure["name"], panel=item["id"], series=series["label"],
                                    planned_repeats=canonical(figure["planned_repeats"]),
                                    aggregation=figure["aggregation"], variation=figure["variation"],
                                    unit="ns" if point["metric"] in TIMINGS else
                                    {GOODPUT[0]: "calls/s", GOODPUT[1]: "keys/s", GOODPUT[2]: "value MiB/s", "rejection_fraction": "fraction"}[point["metric"]])
                        for observation in point["observations"]:
                            writer.writerow(base | observation)
        for grouping in ("total", "by_backend", "by_cohort"):
            groups = {"all": coverage_data["total"]} if grouping == "total" else coverage_data[grouping]
            for name, counts in groups.items():
                for status in ("completed", "failed", "not_run"):
                    writer.writerow(dict(figure="coverage", panel=grouping, series=name, outcome=status,
                                         metric="case_count", unit="cases", value=counts.get(status, 0)))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--input", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    raw = args.input.read_bytes()
    dataset = Dataset(json.loads(raw))
    figures, omitted = build_figures(dataset)
    coverage_data = coverage(dataset)
    # Never permit outputs to overwrite immutable source evidence.
    source_root = args.input.resolve().parent
    destination = args.output.resolve()
    if destination == source_root or source_root in destination.parents:
        parser.error("output must be outside the immutable input directory")
    args.output.mkdir(parents=True, exist_ok=True)
    render(figures, coverage_data, args.output)
    export_data(figures, coverage_data, args.output)
    used = set().union(*(set(figure["case_ids"]) for figure in figures))
    manifest = {"schema_version": 1, "input": str(args.input), "input_sha256": hashlib.sha256(raw).hexdigest(),
                **dataset.repetition_metadata(), "durability_tier_by_backend": dataset.durability_tiers,
                "visibility_by_backend": {name: modes[0]
                                           for name, modes in dataset.contract_modes.items()},
                "recovery_by_backend": {name: modes[1]
                                         for name, modes in dataset.contract_modes.items()},
                "ack_contract_by_backend": dataset.ack_contracts,
                "units": "plot-data.csv retains exact source ns; latency figures convert ns / 1000 to µs; MiB = 2^20 bytes",
                "figures": figures, "omitted_figures": omitted, "coverage": coverage_data,
                "case_evidence": evidence_appendix(dataset),
                "coverage_figure": {"files": ["coverage.png", "coverage.pdf"], "title": coverage_data["title"],
                                    "caption": coverage_data["caption"]},
                "completed_cases_not_in_figures": [case["case_id"] for case in dataset.cases if case["status"] == "completed" and case["case_id"] not in used],
                "limitations": ["Unmatched cases remain in case_evidence and are not pooled into matched curves.",
                                "Source samples remain in their original artifacts; no raw-sample verification or independence proof beyond exported case/repeat identity; source receipts remain authoritative.",
                                "No rejection API/scheduling latency: undispatched arrivals have no such clocks.",
                                "No Sui checkpoint replay, isolated disk/RDMA microbenchmark, or confidence inference; rendering is offline."]}
    (args.output / "plots.json").write_text(json.dumps(manifest, indent=2, allow_nan=False) + "\n")
    print(f"Wrote {len(figures) + 1} figure pairs, plot-data.csv and plots.json to {args.output}")


if __name__ == "__main__":
    main()
