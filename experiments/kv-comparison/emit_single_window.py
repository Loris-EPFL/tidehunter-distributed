#!/usr/bin/env python3
"""Emit and preflight the one GO of a window launched alone.

    emit_single_window.py --selection S --repo R --package P --launch L --output O \\
        --spent-usd N

writes the DRAFT GO, its budget document and spec under L, then checks the
package, the budget, the login, the bucket and the quota. After `--` it runs the
launch command only when every check holds:

    emit_single_window.py --go L/go.json -- <launch command>
"""
import argparse
import json
import os
import shutil
import sys
from pathlib import Path

HERE = Path(__file__).resolve().parent
sys.path[:0] = [str(HERE), str(HERE.parent / "gcp-rdma")]

import emit_next_fleet_six as six
import fair_campaign
import manual_campaign
import next_fleet_campaign as campaign
import next_fleet_preflight as checks
import shipped_images


def emit(selection, repo, package, launch, output, spent_usd):
    repo, package = Path(repo).resolve(strict=True), Path(package).resolve(strict=True)
    launch, output = Path(launch).resolve(), Path(output).resolve()
    if selection not in (campaign.STORE, campaign.QUEUE_TEST, campaign.TRIAL, *campaign.SCALING,
                         *campaign.MATRIX, *campaign.CUSTOM):
        raise ValueError("not a window that launches alone: " + str(selection))
    source = json.loads((package / "package/source.json").read_text())
    receipt = json.loads((package / "package-receipt.json").read_text())
    revision = source.get("revision")
    if source.get("dirty") or receipt.get("source_revision") != revision:
        raise ValueError("package source is dirty or its revision metadata differs")
    stores = campaign.FLEET_BY_SELECTION[selection].get("stores", ())
    if missing := shipped_images.missing_images(stores, package / "package"):
        raise ValueError("server images are missing: " + "; ".join(missing))
    spec = fair_campaign.cloud_spec(selection)
    fair_campaign.admit_guest_spec(spec)
    budget = {**fair_campaign.fair_budget_document(selection=selection)["campaign"],
              "spent_usd": float(spent_usd)}
    admitted = fair_campaign.admit_window_budget(
        spec, [], {"campaign": budget}, budget["watch_stop_usd"])
    _, compute, ceiling = manual_campaign.reservation_quote(spec, spec["machine_type"])
    manual_campaign.admit_campaign_cap(
        ceiling, watch_stop_usd=admitted["watch_stop_usd"], value={"campaign": budget})
    launch.mkdir(parents=True)
    root = launch / "package-root"
    root.mkdir()
    for name in ("package", "qualification"):
        shutil.copytree(package / name, root / name, copy_function=os.link)
    os.link(package / "package-receipt.json", root / "package-receipt.json")
    (root / "spec.json").write_text(json.dumps(spec, indent=2, sort_keys=True) + "\n")
    manual_campaign._admit_package(root, revision, spec)
    budget_path = launch / "budget.json"
    budget_path.write_text(json.dumps({"campaign": budget}, indent=2, sort_keys=True) + "\n")
    config = {
        "bucket": "mysten-research-bench-artifacts",
        "candidates": [{
            "network_profile": "projects/mysten-research/global/networkProfiles/us-central1-a-vpc-falcon",
            "ordinary_subnet": "projects/mysten-research/regions/us-central1/subnetworks/default",
            "rdma_subnet": "projects/mysten-research/regions/us-central1/subnetworks/falcon-rdma-us-central1-a",
            "zone": "us-central1-a"}],
        "image": "", "image_qualification": None, "machine_type": spec["machine_type"],
        "max_distance": 3, "spread_domains": spec["owner_hosts"] + 1, "project_id": "mysten-research",
        # The limits that count are the machines and the campaign stop.
        "max_concurrent_runs": 5,
        "project_number": "514867804006",
        "service_account": "bench-guest@mysten-research.iam.gserviceaccount.com",
        "version": 1,
    }
    go = {
        "execution_status": "DRAFT",
        "repo": str(repo),
        "watch_stop_usd": admitted["watch_stop_usd"],
        "source_tree_sha256": source["tree_sha256"],
        "qualified_package": {key: receipt[key] for key in
                              ("sha256", "manifest_sha256", "binary_sha256", "source_sha256")},
        "budget_document": str(budget_path),
        "arguments": {
            "config": config, "output": str(output), "package_dir": str(root),
            "revision": revision, "wheels": six.WHEELS, "base_image": six.BASE_IMAGE,
            "base_image_id": six.BASE_IMAGE_ID, "rdma_device": "irdma0",
            "surcharge_cents": ceiling - compute, "spec": spec, "skip_case_ids": [],
        },
    }
    go_path = launch / "go.json"
    go_path.write_text(json.dumps(go, indent=2, sort_keys=True) + "\n")
    manual_campaign.offline_preflight(go_path)
    return {"go": str(go_path), "ceiling_cents": ceiling, "revision": revision}


def check_package(pair, args):
    """The bundle and the research binary hash to what was sealed."""
    go = pair.gos[0]
    root = Path(go["arguments"]["package_dir"])
    bundle = checks._sha256(root / "package/bundle.tar.gz")
    checks._require(bundle == go["qualified_package"]["sha256"],
                    "bundle hash differs from the GO")
    checks._require(checks._sha256(root / "package/runtime/bin/kv-research")
                    == pair.binary_sha("kv-research"),
                    "runtime/bin/kv-research differs from the manifest")
    return f"bundle {bundle[:12]}"


CHECKS = (
    ("package hash", check_package),
    ("budget cap", checks.check_budget),
    ("login", checks.check_login),
    ("bucket", checks.check_bucket),
    ("quota", checks.check_quota),
)


def preflight(go_path):
    pair = checks.Pair([go_path])
    missed = 0
    for name, check in CHECKS:
        try:
            print(f"OK   {name}: {check(pair, None)}", flush=True)
        except Exception as error:  # every miss, of any kind, refuses the launch
            missed += 1
            print(f"FAIL {name}: {type(error).__name__}: {error}", flush=True)
    return missed


def main(argv=None):
    argv = list(sys.argv[1:] if argv is None else argv)
    launch = []
    if "--" in argv:
        split = argv.index("--")
        argv, launch = argv[:split], argv[split + 1:]
    parser = argparse.ArgumentParser(description=__doc__,
                                     formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--go", type=Path, help="preflight an emitted GO")
    parser.add_argument("--selection")
    for name in ("repo", "package", "launch", "output"):
        parser.add_argument("--" + name, type=Path)
    parser.add_argument("--spent-usd", type=float)
    args = parser.parse_args(argv)
    go = args.go
    if go is None:
        result = emit(args.selection, args.repo, args.package, args.launch, args.output, args.spent_usd)
        print(json.dumps(result, sort_keys=True))
        go = Path(result["go"])
    if preflight(go):
        print("REFUSED: nothing was launched")
        return 1
    if launch:
        sys.stdout.flush()
        os.execvp(launch[0], launch)
    return 0


if __name__ == "__main__":
    sys.exit(main())
