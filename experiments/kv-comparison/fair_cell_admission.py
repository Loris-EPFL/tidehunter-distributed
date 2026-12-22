#!/usr/bin/env python3
"""Typed admission of every fair cloud-fit cell, offline, through kv-research.

The cloud controller builds each case's run document from its own option paths:
a native cell gets the native adapter's options, and a leased cell gets the
prepared external document. This tool reproduces both option paths for the
reviewed matrix and runs the real package binary's `--validate-config`, so a
document that the fleet would refuse at typed admission fails here instead.

No owner process, device or workload starts. `--prepare-external-case` writes a
prepared document only; the case documents themselves are never executed.

Exit status 0 means every cell admitted. Otherwise the failing cases are listed.
"""
import argparse
import json
import os
import shutil
import subprocess
import sys
from pathlib import Path


def allowed_cpus(count):
    """The first `count` CPUs this process may use, for a 16-vCPU coordinator."""
    cpus = sorted(os.sched_getaffinity(0))
    if len(cpus) < count:
        raise SystemExit(f"need at least {count} allowed CPUs for admission, have {len(cpus)}")
    return cpus[:count]


def restrict(cpus):
    """Child-only affinity, so automatic read lanes resolve as on the fleet."""
    def apply():
        os.sched_setaffinity(0, cpus)
    return apply


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--binary", required=True, type=Path,
                        help="packaged kv-research binary to admit with")
    parser.add_argument("--work", required=True, type=Path,
                        help="fresh directory for the generated documents")
    parser.add_argument("--source-root", type=Path, default=None,
                        help="checkout whose controller builds the documents")
    parser.add_argument("--profile", default="cloud-fit")
    parser.add_argument("--revision", default="offline-admission")
    parser.add_argument("--lib-dir", type=Path, default=None,
                        help="extra shared-library directory for the binary")
    parser.add_argument("--cpus", type=int, default=16,
                        help="coordinator vCPUs the admission host must mimic")
    parser.add_argument("--limit", type=int, default=None,
                        help="admit only the first N cells (a smoke check)")
    parser.add_argument("--only", default=None,
                        help="admit only case ids containing this substring")
    args = parser.parse_args()

    root = (args.source_root or Path(__file__).resolve().parents[2]).resolve()
    sys.path[:0] = [str(root / "experiments/gcp-rdma"),
                    str(root / "experiments/kv-comparison")]
    sys.dont_write_bytecode = True
    import cloud_campaign
    import cloud_controller
    import fair_campaign

    work = args.work.resolve()
    if work.exists():
        raise SystemExit(f"{work} exists; a fresh work directory is required")
    work.mkdir(parents=True)
    binary = args.binary.resolve(strict=True)
    cpus = allowed_cpus(args.cpus)
    environment = dict(os.environ)
    environment["CLOUDSDK_METRICS_REQUEST_ATTRIBUTION"] = ""
    if args.lib_dir is not None:
        environment["LD_LIBRARY_PATH"] = (str(args.lib_dir.resolve()) + ":"
                                          + environment.get("LD_LIBRARY_PATH", ""))

    jobs = fair_campaign.matrix(args.profile)
    if args.profile == "cloud-fit" and args.limit is None and len(jobs) != 191:
        raise SystemExit(f"the reviewed cloud-fit matrix is 191 cells, not {len(jobs)}")
    if args.only is not None:
        jobs = [job for job in jobs if args.only in job["case_id"]]
    if args.limit is not None:
        jobs = jobs[:args.limit]
    if not jobs:
        raise SystemExit("the cell filter selected nothing")
    selections = {}
    for job in jobs:
        selections.setdefault(job["selection"], []).append(job)

    def controller_config(selection, selection_jobs):
        spec = fair_campaign.cloud_spec(selection)
        hosts = spec["owner_hosts"]
        nodes = [{"index": index, "instance_id": f"offline-{index}",
                  "address": f"10.0.0.{10 + index}",
                  "rdma_address": f"10.1.0.{10 + index}"} for index in range(hosts)]
        memory = spec.get("fleet_memory_mib", 16384)
        fleet = {"schema_version": 1, "run_id": "fair-cell-admission",
                 "data_root": str(work / "cells"), "replication_factor": 1,
                 "qualification_only": True,
                 "coordinator": {"instance_id": "offline-client",
                                 "address": "10.0.0.1"},
                 "nodes": nodes, "client_cpus": args.cpus, "server_cpus": args.cpus,
                 "client_memory_mib": memory, "server_memory_mib": memory}
        return {"spec": spec, "fleet": fleet, "jobs": selection_jobs,
                "bucket": "offline", "prefix": "fair-cell-admission",
                "source_revision": args.revision, "binary": str(binary),
                "repository_root": str(root), "platform": None}

    def prepare(config, job):
        """The prepared external document of one leased cell, as the fleet builds it."""
        case = job["case_id"]
        guest_root = str(work / "cells" / case)
        owners = cloud_campaign.active_owner_count(job)
        batches = cloud_controller.planned_write_batches_per_partition(
            dict(job, owner_count=owners))
        prep = cloud_controller.external_prepare_input(
            config, job, guest_root, storage_batches=batches)
        document = work / "prepare" / (case + ".json")
        document.parent.mkdir(parents=True, exist_ok=True)
        document.write_text(json.dumps(prep, indent=2, sort_keys=True) + "\n")
        output = work / "prepared" / case
        output.parent.mkdir(parents=True, exist_ok=True)
        run(["--prepare-external-case", str(document), "--output", str(output)])
        options = {
            "path": str(work / "cells" / case / "database"),
            "evidence": str(work / "cells" / case / "read-evidence"),
            "owners": owners,
            "key_count": max(1048576, job["keys"]),
            "max_batches_per_partition": prep["max_batches_per_partition"],
            "coordinator_read_cache_bytes": job["coordinator_cache_bytes"],
            "external_remote_config": json.loads(
                (output / "remote.json").read_text()),
            "durability_tier": cloud_campaign.durability_tier(job),
            "transport": cloud_campaign.CONTROL_TRANSPORTS[
                cloud_campaign.owner_control_backend(job)],
            "external_owner_durability_receipts": [
                str(work / "cells" / case / "owner-durability"
                    / f"node-{index}.durability.json")
                for index in range(owners)],
        }
        if job.get("value_cache_size"):
            options["value_cache_size"] = job["value_cache_size"]
        return options

    def run(arguments):
        result = subprocess.run(
            [str(binary), *arguments], env=environment,
            capture_output=True, text=True, preexec_fn=restrict(cpus))
        return result

    failures = []
    outcomes = []
    configs = {selection: controller_config(selection, selection_jobs)
               for selection, selection_jobs in selections.items()}
    for index, job in enumerate(jobs, start=1):
        case = job["case_id"]
        case_root = work / "cells" / case
        case_root.mkdir(parents=True, exist_ok=True)
        if job.get("case_kind") in ("nvmeof_floor", "nvmeof_stage_trace"):
            try:
                cloud_campaign.validate_floor_job(job)
                detail = "probe schema admitted; fleet admission runs in the controller"
                admitted = True
            except Exception as error:
                admitted = False
                detail = f"{type(error).__name__}: {error}"
            outcomes.append({"case_id": case, "admitted": admitted,
                             "stage": "controller", "backend": job["backend"],
                             "case_kind": job["case_kind"], "detail": detail})
            if not admitted:
                failures.append({"case_id": case, "stage": "fabric",
                                 "case_kind": job["case_kind"],
                                 "error": detail})
            continue
        try:
            if job["backend"] == "native":
                options = {"path": str(case_root / "database"),
                           "key_count": max(1048576, job["keys"]),
                           "durability": job["native_durability"]}
            else:
                options = prepare(configs[job["selection"]], job)
            config = cloud_campaign.make_run_config(
                job, case_root, options, args.revision,
                deadline_seconds=job.get("measurement_sizing", {}).get(
                    "case_deadline_seconds", 180))
        except Exception as error:  # a builder refusal is a failed cell too
            failures.append({"case_id": case, "stage": "build",
                             "error": f"{type(error).__name__}: {error}"})
            outcomes.append({"case_id": case, "admitted": False,
                             "stage": "build"})
            continue
        path = case_root / "config.json"
        path.write_text(json.dumps(config, indent=2, sort_keys=True) + "\n")
        result = run(["--config", str(path), "--validate-config"])
        admitted = result.returncode == 0
        outcomes.append({"case_id": case, "admitted": admitted,
                         "backend": job["backend"],
                         "case_kind": job.get("case_kind"),
                         "detail": (result.stdout or result.stderr).strip()[:2000]})
        if not admitted:
            failures.append({"case_id": case, "stage": "admit",
                             "backend": job["backend"],
                             "case_kind": job.get("case_kind"),
                             "error": (result.stderr or result.stdout).strip()})
        print(f"[{index}/{len(jobs)}] {'PASS' if admitted else 'FAIL'} {case}",
              flush=True)
    report = {
        "binary": str(binary),
        "binary_sha256": __import__("hashlib").sha256(binary.read_bytes()).hexdigest(),
        "cells": len(jobs), "admitted": len(jobs) - len(failures),
        "failed": failures, "outcomes": outcomes,
        "profile": args.profile, "revision": args.revision,
        "admission_cpus": cpus,
    }
    (work / "report.json").write_text(json.dumps(report, indent=2, sort_keys=True) + "\n")
    shutil.rmtree(work / "prepared", ignore_errors=True)
    print(json.dumps({"cells": report["cells"], "admitted": report["admitted"],
                      "failed": len(failures),
                      "failed_cases": [row["case_id"] for row in failures]},
                     sort_keys=True))
    return 0 if not failures else 1


if __name__ == "__main__":
    sys.exit(main())
