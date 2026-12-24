#!/usr/bin/env python3
"""Emit the single-revision six-window next-fleet launch set as DRAFT GOs.

The six windows are emitted in side-by-side pair order:
W2 || W2N, W1-a || W3-a, W1-b || W3-b.  Every GO binds one sealed package
built from H (the harness revision); its Sui tools were built at engine
revision R, and the package engine metadata proves R..H differs only in
harness files.  All six budget documents carry the same measured pre-campaign
spent_usd so the atomic lease admission counts each live sibling's ceiling
without double counting.
"""
import argparse
import copy
import json
import os
import shutil
import sys
from pathlib import Path

HERE = Path(__file__).resolve().parent
GCP_DIR = HERE.parent / "gcp-rdma"
for _path in (HERE, GCP_DIR):
    if str(_path) not in sys.path:
        sys.path.insert(0, str(_path))

# W1-a launches first: its probe case proves the RDMA path on a campaign fleet.
PAIRS = (
    ("w1w3-4k16k", ("next-w1a", "next-w3a")),
    ("sui-restore", ("next-w2", "next-w2n")),
    ("w1w3-1k", ("next-w1b", "next-w3b")),
)
CAP_USD = 2500.0
# The budget guard of this campaign: no launch or extension may cross it.
STOP_USD = 2400.0
WHEELS = [
    {"path": "/home/hybr1d/th/seal/seal-9a577802/preparation-assets/PyYAML-6.0.2-cp310-cp310-manylinux_2_17_x86_64.manylinux2014_x86_64.whl",
     "sha256": "ec031d5d2feb36d1d1a24380e4db6d43695f3748343d99434e6f5f9156aaa2ed"},
    {"path": "/home/hybr1d/th/seal/seal-9a577802/preparation-assets/PyYAML-6.0.2-cp311-cp311-manylinux_2_17_x86_64.manylinux2014_x86_64.whl",
     "sha256": "3ad2a3decf9aaba3d29c8f537ac4b243e36bef957511b4766cb0057d32b0be85"},
    {"path": "/home/hybr1d/th/seal/seal-9a577802/preparation-assets/PyYAML-6.0.2-cp312-cp312-manylinux_2_17_x86_64.manylinux2014_x86_64.whl",
     "sha256": "80bab7bfc629882493af4aa31a4cfa43a4c57c83813253626916b8c7ada83476"},
]
BASE_IMAGE = "projects/mysten-research/global/images/bench-img-3012611b9ce24218-image"
BASE_IMAGE_ID = "1937849582956621267"


def _pairs(campaign):
    names = {
        "sui-restore": (campaign.W2, campaign.W2N),
        "w1w3-4k16k": (campaign.W1A, campaign.W3A),
        "w1w3-1k": (campaign.W1B, campaign.W3B),
    }
    result = [{"key": key, "selections": names[key], "units": units}
              for key, units in PAIRS]
    covered = tuple(row for item in result for row in item["selections"])
    if sorted(covered) != sorted(campaign.SELECTIONS):
        raise ValueError("the six-window pair layout does not cover the campaign selections")
    return result


def _pinning(campaign):
    pins = {**campaign.PINNED_IMAGE_RECEIPT, **campaign.RESTORE_PINNED_IMAGE_RECEIPT}
    minted_by = set(pins.values())
    if minted_by & set(pins):
        raise ValueError("a minting window cannot also pin a receipt")
    if set(pins) | minted_by != set(campaign.SELECTIONS):
        raise ValueError("the receipt-pinning map does not cover the six selections")
    return pins, minted_by


def _validate_package(repo, package, campaign):
    import cloud_package
    import gcp_qualify_bootstrap

    source = json.loads((package / "package/source.json").read_text())
    receipt = json.loads((package / "package-receipt.json").read_text())
    manifest = json.loads((package / "package/manifest.json").read_text())
    revision = source.get("revision")
    if (source.get("dirty") or not isinstance(revision, str)
            or receipt.get("source_revision") != revision
            or manifest.get("revision") != revision):
        raise ValueError("package source is dirty or its revision metadata differs")
    absent = gcp_qualify_bootstrap.missing_full_profile_files(manifest)
    if absent:
        raise ValueError("package lacks full-profile runtime files: " + ", ".join(absent))
    files = manifest.get("files", {})
    for name in ("runtime/bin/sui-tool", "runtime/bin/sui-tool-native"):
        if name not in files:
            raise ValueError("package lacks " + name)
    if files["runtime/bin/sui-tool"]["sha256"] != campaign.W2_SUI_TOOL_SHA256:
        raise ValueError("package sharded sui-tool differs from the reviewed W2 hash")
    if files["runtime/bin/sui-tool-native"]["sha256"] != campaign.W2N_SUI_TOOL_SHA256:
        raise ValueError("package native sui-tool differs from the reviewed W2N hash")
    if "sui_tool_engine" not in receipt or "sui_tool_engine" not in manifest:
        raise ValueError("package lacks the recorded Sui tool engine metadata")
    engine = cloud_package.check_sui_tool_engine_metadata(manifest)
    if receipt.get("sui_tool_engine") != engine:
        raise ValueError("package receipt Sui tool engine metadata differs from the manifest")
    # Re-prove prepare.py's engine identity proof here: the Sui tools embed R,
    # the package revision is H, and R..H differs only under experiments/.
    tools = {name.rsplit("/", 1)[-1]: package / "package" / name
             for name in ("runtime/bin/sui-tool", "runtime/bin/sui-tool-native")}
    admitted = cloud_package.admit_sui_tool_engines(tools, revision, repo)
    if admitted != engine:
        raise ValueError("re-admitted Sui tool engine metadata differs from the package")
    return {k: receipt[k] for k in
            ("sha256", "manifest_sha256", "binary_sha256", "source_sha256")}, \
        source, receipt, engine


def repeat_rows(campaign, repeat):
    """`{selection: drops}` of the report's repeat list (`repeat.json`)."""
    wanted = {}
    for cell in repeat["cells"]:
        wanted.setdefault(cell["selection"], {})[cell["value_size"]] = cell["phases"]
    rows = {}
    for selection, sizes in wanted.items():
        if selection in (campaign.W2, campaign.W2N):
            rows[selection] = ()
            continue
        cells = {cell["value_size"]: [row["name"] for row in cell["paper"]["workloads"]]
                 for cell in campaign.fleet_cells(selection)}
        for size, phases in sizes.items():
            unknown = sorted(set(phases) - set(cells.get(size, ())))
            if unknown:
                raise ValueError(f"{selection} {size}: unknown rows to repeat {unknown}")
        rows[selection] = tuple(sorted(
            f"{size}:{name}" for size, names in cells.items() for name in names
            if name not in sizes.get(size, ())))
    if not rows:
        raise ValueError("the repeat list is empty")
    return rows


def _check_arms(campaign, rows):
    """Refuse a launch whose two arms would not run the same rows and settings."""
    import matched_settings

    for distributed, native in ((campaign.W1A, campaign.W3A), (campaign.W1B, campaign.W3B)):
        # A repeat list may rerun the distributed window alone (an engine
        # change that the single node has not).
        if rows is not None and native not in rows:
            continue
        arms = [{cell["value_size"]: cell
                 for cell in campaign.cells_for(sel, () if rows is None else rows[sel])}
                if rows is None or sel in rows else {}
                for sel in (distributed, native)]
        if set(arms[0]) != set(arms[1]):
            raise ValueError(f"{distributed} and {native} would not run the same cells")
        for size, cell in arms[0].items():
            matched_settings.compare_arm_jobs(arms[1][size], cell)


def emit(repo, package, launch, output_root, spent_usd, *, run_preflight=True,
         round_number=1, repeat=None):
    """Emit one round on fresh fleets: the six windows, or with `repeat` (the
    report's `repeat.json`, rounds 2 and 3) only its cells and rows.

    Each round has its own launch and output directories and unit names. In an
    even round the single-node window of each pair launches first; its image
    receipt then comes from round 1 of the same package.
    """
    import fair_campaign
    import manual_campaign
    import next_fleet_campaign as campaign

    repo = Path(repo).resolve(strict=True)
    package = Path(package).resolve(strict=True)
    launch = Path(launch).resolve()
    output_root = Path(output_root).resolve()
    if (isinstance(spent_usd, bool) or not isinstance(spent_usd, (int, float))
            or spent_usd != spent_usd or spent_usd in (float("inf"), float("-inf"))
            or spent_usd < 0):
        raise ValueError("spent_usd must be a finite nonnegative number")
    spent_usd = float(spent_usd)
    if round_number not in (1, 2, 3):
        raise ValueError("a campaign has rounds 1 to 3")
    if repeat is not None and round_number == 1:
        raise ValueError("a repeat list runs in round 2 or 3")
    if launch.exists():
        raise SystemExit(f"launch directory already exists: {launch}")
    qualified_package, source, receipt, engine = _validate_package(
        repo, package, campaign)
    revision = source["revision"]
    engine_revision = engine["embedded_commit"]
    harness_revision = engine["package_revision"]
    if harness_revision != revision:
        raise ValueError("package execution revision differs from engine metadata")
    if engine.get("embedded_revision") != engine_revision[:7] and \
            engine.get("embedded_revision") != engine_revision:
        raise ValueError("embedded short revision differs from embedded commit")

    rows = None if repeat is None else repeat_rows(campaign, repeat)
    selections = tuple(sel for sel in campaign.SELECTIONS if rows is None or sel in rows)
    _check_arms(campaign, rows)
    document = campaign.plan(spent_cents=0, rows=rows)
    windows = {row["fleet"]: row for row in document["windows"]}
    if set(windows) != set(selections):
        raise ValueError("next-fleet plan is missing a reviewed window")
    if not all(row["launchable"] for row in windows.values()):
        raise ValueError("all next-fleet windows must be launchable")
    pin_map, minted_by = _pinning(campaign)
    pin_map = {sel: src for sel, src in pin_map.items() if sel in selections}
    pairs = [{**pair, "selections": tuple(s for s, u in zip(pair["selections"], pair["units"])
                                          if s in selections),
              "units": tuple(u for s, u in zip(pair["selections"], pair["units"])
                             if s in selections)}
             for pair in _pairs(campaign)]
    pairs = [pair for pair in pairs if pair["selections"]]
    for selection in selections:
        spec_source = windows[selection]["spec"].get("image_receipt_from")
        expected = pin_map.get(selection)
        if spec_source != expected:
            raise ValueError(
                f"{selection} spec receipt pin {spec_source!r} differs from {expected!r}")

    pair_rows = []
    for pair in pairs:
        ceiling = sum(windows[sel]["budget"]["ceiling_cents"]
                      for sel in pair["selections"])
        if spent_usd + ceiling / 100 > STOP_USD + 1e-9:
            raise ValueError(
                f"pair {pair['key']} ceiling ${ceiling / 100:.2f} + spent "
                f"${spent_usd:.3f} exceeds USD {STOP_USD:.2f}")
        pair_rows.append({**pair, "ceiling_cents": ceiling,
                          "spent_plus_ceiling_usd": round(spent_usd + ceiling / 100, 6)})
    total_estimate = sum(row["budget"]["estimated_cents"] for row in windows.values())
    if spent_usd + total_estimate / 100 > STOP_USD + 1e-9:
        raise ValueError(f"sequentially estimated spend exceeds the USD {STOP_USD:.0f} stop")

    template_config = {
        "bucket": "mysten-research-bench-artifacts",
        "candidates": [{
            "network_profile": "projects/mysten-research/global/networkProfiles/us-central1-a-vpc-falcon",
            "ordinary_subnet": "projects/mysten-research/regions/us-central1/subnetworks/default",
            "rdma_subnet": "projects/mysten-research/regions/us-central1/subnetworks/falcon-rdma-us-central1-a",
            "zone": "us-central1-a"}],
        "image": "",
        "image_qualification": None,
        "machine_type": "z4m-highmem-16",
        "max_distance": 1,
        "project_id": "mysten-research",
        "project_number": "514867804006",
        "service_account": "bench-guest@mysten-research.iam.gserviceaccount.com",
        "version": 1,
    }
    launch.mkdir(parents=True)
    spent_usd_document = fair_campaign.fair_budget_document()["campaign"]["spent_usd"]
    try:
        prepared = []
        index = 0
        for pair in pair_rows:
            for selection, unit in zip(pair["selections"], pair["units"]):
                index += 1
                window = windows[selection]
                spec = copy.deepcopy(window["spec"])
                fair_campaign.admit_guest_spec(spec)
                stem = f"{index:02d}-{selection}"
                spec_path = launch / (stem + "-spec.json")
                spec_path.write_text(json.dumps(spec, indent=2, sort_keys=True) + "\n")
                budget_base = fair_campaign.fair_budget_document(
                    selection=selection)["campaign"]
                if (float(budget_base["cap_usd"]) != CAP_USD
                        or float(budget_base["watch_stop_usd"]) != STOP_USD):
                    raise ValueError(f"{selection} budget is not gated at USD {STOP_USD:.0f}")
                budget = {**budget_base, "spent_usd": spent_usd}
                budget_path = launch / (stem + "-budget.json")
                budget_path.write_text(
                    json.dumps({"campaign": budget}, indent=2, sort_keys=True) + "\n")
                admitted = fair_campaign.admit_window_budget(
                    spec, window["skip_case_ids"], {"campaign": budget},
                    budget["watch_stop_usd"])
                if (float(admitted["cap_usd"]) != CAP_USD
                        or float(admitted["watch_stop_usd"]) != STOP_USD):
                    raise ValueError(
                        f"{selection} admitted budget is not gated at USD {STOP_USD:.0f}")
                manual_campaign.admit_campaign_cap(
                    window["budget"]["ceiling_cents"],
                    watch_stop_usd=budget["watch_stop_usd"],
                    value={"campaign": budget})
                root = launch / "package-roots" / stem
                root.mkdir(parents=True)
                for name in ("package", "qualification"):
                    shutil.copytree(package / name, root / name, copy_function=os.link)
                os.link(package / "package-receipt.json", root / "package-receipt.json")
                (root / "spec.json").write_text(
                    json.dumps(spec, indent=2, sort_keys=True) + "\n")
                manual_campaign._admit_package(root, revision, spec)
                costs = campaign._quote(window)
                prepared.append({
                    "index": index, "pair": pair, "selection": selection,
                    "unit": unit, "window": window, "spec": spec, "stem": stem,
                    "spec_path": spec_path, "budget": budget,
                    "budget_path": budget_path, "root": root, "costs": costs,
                })
        go_paths, plan_rows, preflights = [], [], {}
        for entry in prepared:
            selection = entry["selection"]
            window = entry["window"]
            spec = entry["spec"]
            stem = entry["stem"]
            config = copy.deepcopy(template_config)
            config["machine_type"] = window.get("machine", config["machine_type"])
            config["max_distance"] = 1
            pinned = spec.get("image_receipt_from") is not None or window["native"]
            if pinned:
                config["image"] = BASE_IMAGE
                config["qualification_profile"] = "full"
                config["image_qualification"] = None
            go = {
                "execution_status": "DRAFT",
                "repo": str(repo),
                "watch_stop_usd": entry["budget"]["watch_stop_usd"],
                "source_tree_sha256": source["tree_sha256"],
                "qualified_package": qualified_package,
                "budget_document": str(entry["budget_path"]),
                "engine_revision": engine_revision,
                "harness_revision": harness_revision,
                "sui_tool_engine_tree_sha256": engine["tree_sha256"],
                "arguments": {
                    "config": config,
                    "output": str(output_root / stem),
                    "package_dir": str(entry["root"]),
                    "revision": revision,
                    "wheels": copy.deepcopy(WHEELS),
                    "base_image": BASE_IMAGE,
                    "base_image_id": BASE_IMAGE_ID,
                    "rdma_device": "irdma0",
                    "surcharge_cents": entry["costs"]["ceiling_cents"] - entry["costs"]["compute_cents"],
                    "spec": spec,
                    "skip_case_ids": window["skip_case_ids"],
                },
            }
            go_path = launch / (stem + "-go.json")
            go_path.write_text(json.dumps(go, indent=2, sort_keys=True) + "\n")
            go_paths.append(str(go_path))
            row = copy.deepcopy(window)
            row.update({
                "stem": stem, "unit": entry["unit"],
                "pair": entry["pair"]["key"],
                "engine_revision": engine_revision,
                "harness_revision": harness_revision,
                "budget": {
                    "spent_usd": spent_usd,
                    "estimated_cents": window["budget"]["estimated_cents"],
                    "ceiling_cents": window["budget"]["ceiling_cents"],
                    "cap_usd": CAP_USD, "stop_usd": STOP_USD,
                    "spent_plus_estimate_usd": round(
                        spent_usd + window["budget"]["estimated_cents"] / 100, 6),
                    "spent_plus_ceiling_usd": round(
                        spent_usd + window["budget"]["ceiling_cents"] / 100, 6),
                },
            })
            plan_rows.append(row)
            if (spec.get("image_receipt_from") is not None or window["native"]):
                source_fleet = pin_map.get(selection)
                preflights[Path(go_path).name] = {
                    "status": "deferred",
                    "reason": f"pinned window requires the {source_fleet} image receipt before offline_preflight",
                }
            elif run_preflight:
                preflights[Path(go_path).name] = manual_campaign.offline_preflight(go_path)
            else:
                preflights[Path(go_path).name] = {
                    "status": "skipped", "reason": "dry-run preflight disabled"}

        pair_details = []
        for pair in pair_rows:
            entries = [entry for entry in prepared if entry["pair"]["key"] == pair["key"]]
            if round_number % 2 == 0:
                entries.reverse()
            pair_details.append({
                "key": pair["key"],
                "units": [f"{entry['unit']}-r{round_number}" for entry in entries],
                "launch_order": [entry["selection"] for entry in entries],
                "go": [str(launch / (entry["stem"] + "-go.json")) for entry in entries],
                "ceiling_cents": pair["ceiling_cents"],
                "spent_plus_ceiling_usd": pair["spent_plus_ceiling_usd"],
                "spend_before_pair_launch": (
                    "Run op-window.sh spend <go> <measured_usd> on both pair GOs "
                    "with the measured cumulative spend at the pair launch boundary"),
                "receipt_pinning": {
                    "mints": [entry["selection"] for entry in entries
                              if entry["selection"] in minted_by],
                    "pins": {entry["selection"]: pin_map[entry["selection"]]
                             for entry in entries if entry["selection"] in pin_map},
                    # A window that launches before its source, or without it,
                    # pins the receipt that source minted in round 1.
                    **({"from_round": 1} if round_number % 2 == 0
                       or set(pin_map.values()) - set(selections) else {}),
                },
            })
        receipt_pinning_order = []
        step = 0
        for selection in (sel for pair in pair_rows for sel in pair["selections"]):
            if selection in minted_by:
                step += 1
                receipt_pinning_order.append({
                    "step": step, "action": "mint",
                    "window": selection, "receipt": "image-receipt.json",
                    "pinned_by": [pinned for pinned in pin_map
                                  if pin_map[pinned] == selection],
                })
            elif selection in pin_map:
                step += 1
                receipt_pinning_order.append({
                    "step": step, "action": "pin",
                    "window": selection, "receipt_from": pin_map[selection],
                })
        image_receipt = {"minted_by": campaign.W1A,
                         "pinned_by": [sel for sel, src in pin_map.items()
                                       if src == campaign.W1A]}
        restore_image_receipt = {"minted_by": campaign.W2,
                                 "pinned_by": [sel for sel, src in pin_map.items()
                                               if src == campaign.W2]}
        plan_document = {
            "profile": campaign.PROFILE,
            "engine_revision": engine_revision,
            "harness_revision": harness_revision,
            "sui_tool_engine": {
                "embedded_commit": engine_revision,
                "package_revision": harness_revision,
                "tree_sha256": engine["tree_sha256"],
                "tools": {name: meta["sha256"]
                          for name, meta in (engine.get("tools") or {}).items()},
            },
            "launch_pairs": pair_details,
            "launch_order": [row["fleet"] for row in plan_rows],
            "receipt_pinning_order": receipt_pinning_order,
            "image_receipt": image_receipt,
            "restore_image_receipt": restore_image_receipt,
            "windows": plan_rows,
            "budget": {
                "cap_usd": CAP_USD, "stop_usd": STOP_USD,
                "spent_before_usd": spent_usd,
                "spent_usd_document": spent_usd_document,
                "fits": True,
            },
            "estimated_cents": total_estimate,
            "estimated_usd": total_estimate / 100,
            "admitted_ceiling_cents": sum(
                row["budget"]["ceiling_cents"] for row in plan_rows),
            "admitted_ceiling_usd": sum(
                row["budget"]["ceiling_cents"] for row in plan_rows) / 100,
        }
        (launch / "plan.json").write_text(
            json.dumps(plan_document, indent=2, sort_keys=True) + "\n")
        (launch / "launch-pairs.json").write_text(json.dumps({
            "profile": campaign.PROFILE,
            "engine_revision": engine_revision,
            "harness_revision": harness_revision,
            "spent_usd": spent_usd,
            "cap_usd": CAP_USD, "stop_usd": STOP_USD,
            "pairs": pair_details,
            "spend_rule": (
                "All six GOs start at the same pre-campaign measured spent_usd; "
                "before each pair launches, run op-window.sh spend on both GOs "
                "of that pair with the measured cumulative spend at that moment."),
            "receipt_pinning_order": receipt_pinning_order,
            "image_receipt": image_receipt,
            "restore_image_receipt": restore_image_receipt,
        }, indent=2, sort_keys=True) + "\n")
        (launch / "launch-order.json").write_text(json.dumps({
            "profile": campaign.PROFILE,
            "round": round_number,
            "launch_order": [selection for pair in pair_details
                             for selection in pair["launch_order"]],
            "go": [go for pair in pair_details for go in pair["go"]],
            "pairs": [{"key": pair["key"], "go": pair["go"],
                       "units": pair["units"]} for pair in pair_details],
        }, indent=2, sort_keys=True) + "\n")
        (launch / "offline-preflight.json").write_text(
            json.dumps(preflights, indent=2, sort_keys=True) + "\n")
        return {
            "launch": str(launch),
            "engine_revision": engine_revision,
            "harness_revision": harness_revision,
            "go": go_paths,
            "estimated_cents": total_estimate,
            "ceiling_cents": [row["budget"]["ceiling_cents"] for row in plan_rows],
            "spent_cents": [int(round(row["budget"]["spent_usd"] * 100))
                            for row in plan_rows],
        }
    except BaseException:
        shutil.rmtree(launch, ignore_errors=True)
        raise


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--repo", required=True, type=Path)
    parser.add_argument("--package", required=True, type=Path)
    parser.add_argument("--launch", required=True, type=Path)
    parser.add_argument("--output-root", required=True, type=Path)
    parser.add_argument("--spent-usd", required=True, type=float)
    parser.add_argument("--round", type=int, default=1, choices=(1, 2, 3),
                        help="campaign round, with its own directories")
    parser.add_argument("--repeat", type=Path,
                        help="the report's repeat.json: run only its cells and rows")
    parser.add_argument("--skip-preflight", action="store_true",
                        help="emit and validate locally without running offline_preflight")
    args = parser.parse_args()
    result = emit(args.repo, args.package, args.launch, args.output_root,
                  args.spent_usd, run_preflight=not args.skip_preflight,
                  round_number=args.round,
                  repeat=None if args.repeat is None else json.loads(args.repeat.read_text()))
    print(json.dumps(result, sort_keys=True))


if __name__ == "__main__":
    main()
