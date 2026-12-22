#!/usr/bin/env python3
"""Pre-launch checklist of one next-fleet window pair.

Run it on the machine that dispatches the launch. It prints one line per item.
With `-- <launch command>` it runs that command only when every item is OK; any
miss returns non-zero and launches nothing.

    next_fleet_preflight.py --engine <commit> --go <go.json> <go.json> \\
        --sui-receipt <4 sui-tool .build.json files> \\
        --rehearsal <rehearsal.json of the same package> [-- <launch command>]
"""
from __future__ import annotations

import argparse
import copy
import hashlib
import json
import os
from pathlib import Path
import re
import subprocess
import sys

HERE = Path(__file__).resolve().parent
for _extra in (HERE, HERE.parent / "gcp-rdma"):
    if str(_extra) not in sys.path:
        sys.path.append(str(_extra))

import cloud_package
import gcp_lease
import gcp_runtime
import manual_campaign

# The operator reads the lease and the artifacts as this identity (op-window.sh).
SERVICE_ACCOUNT = "bench-guest@mysten-research.iam.gserviceaccount.com"
BINARIES = ("kv-research", "paper-benchmark", "sui-tool", "sui-tool-native")


class Miss(Exception):
    """One checklist item does not hold."""


def _require(condition, message):
    if not condition:
        raise Miss(message)


def _sha256(path):
    digest = hashlib.sha256()
    with Path(path).open("rb") as stream:
        for block in iter(lambda: stream.read(1024 * 1024), b""):
            digest.update(block)
    return digest.hexdigest()


def _gcloud(*argv):
    result = subprocess.run(["gcloud", *argv], capture_output=True, text=True, timeout=60)
    _require(result.returncode == 0,
             f"gcloud {argv[0]} {argv[1]} failed: {result.stderr.strip()[-200:]}")
    return result.stdout


class Pair:
    """The two GOs and the one package both of them launch."""

    def __init__(self, go_paths):
        self.gos = [json.loads(Path(path).read_text()) for path in go_paths]
        self.root = Path(self.gos[0]["arguments"]["package_dir"])

    def manifest(self):
        return json.loads((self.root / "package/manifest.json").read_text())

    def binary_sha(self, name):
        return self.manifest()["files"]["runtime/bin/" + name]["sha256"]


def check_package(pair, args):
    """The bundle and binaries of each GO's package hash to what was sealed."""
    bundles = set()
    for go in pair.gos:
        root = Path(go["arguments"]["package_dir"])
        receipt = json.loads((root / "package-receipt.json").read_text())
        bundle = _sha256(root / "package/bundle.tar.gz")
        _require(bundle == receipt["sha256"] == go["qualified_package"]["sha256"],
                 f"bundle hash {bundle[:12]} differs from the receipt or the GO in {root}")
        manifest_sha = _sha256(root / "package/manifest.json")
        _require(manifest_sha == receipt["manifest_sha256"], f"manifest changed in {root}")
        files = json.loads((root / "package/manifest.json").read_text())["files"]
        for name in BINARIES:
            _require(_sha256(root / "package/runtime/bin" / name)
                     == files["runtime/bin/" + name]["sha256"],
                     f"runtime/bin/{name} differs from the manifest in {root}")
        bundles.add(bundle)
    _require(len(bundles) == 1, "the two GOs launch different packages")
    return f"bundle {bundles.pop()[:12]}, {len(BINARIES)} binaries as sealed"


def check_tool_pins(pair, args):
    """The W2 and W2N jobs name the Sui tools the package carries."""
    source = (pair.root / "package/source/experiments/kv-comparison/next_fleet_campaign.py"
              ).read_text()
    for constant, name in (("W2_SUI_TOOL_SHA256", "sui-tool"),
                           ("W2N_SUI_TOOL_SHA256", "sui-tool-native")):
        found = re.search(rf'^{constant} = "([0-9a-f]{{64}})"$', source, re.M)
        _require(found is not None, f"the packaged campaign has no {constant}")
        _require(found[1] == pair.binary_sha(name),
                 f"{constant} {found[1][:12]} is not the packaged {name} "
                 f"{pair.binary_sha(name)[:12]}")
    return "W2 and W2N hashes equal the packaged sui-tool and sui-tool-native"


def check_engine(pair, args):
    """Four Sui tools, kv-research and paper-benchmark compile one engine commit."""
    receipts = {}
    for path in args.sui_receipt:
        receipt = json.loads(path.read_text())
        tool = path.with_name(path.name.removesuffix(".build.json"))
        _require(receipt["engine_commit"] == args.engine,
                 f"{tool.name} was built at engine {receipt['engine_commit'][:8]}")
        _require(_sha256(tool) == receipt["sha256"], f"{tool.name} differs from its receipt")
        receipts[receipt["sha256"]] = receipt
    _require(len(receipts) == 4
             and sum(row["features"] == "sharded-wal" for row in receipts.values()) == 2,
             "four distinct tools (two sharded-wal, two native) are needed")
    manifest = pair.manifest()
    for name in ("sui-tool", "sui-tool-native"):
        _require(pair.binary_sha(name) in receipts, f"the packaged {name} has no receipt")
        embedded = manifest["sui_tool_engine"]["tools"][name]["embedded_commit"]
        _require(embedded == args.engine, f"the packaged {name} embeds {embedded[:8]}")
    # kv-research and paper-benchmark are compiled from the package revision.
    revision = manifest["revision"]
    repo = Path(pair.gos[0]["repo"])
    _require(cloud_package._engine_code_identity(repo, revision)[1]
             == cloud_package._engine_code_identity(repo, args.engine)[1],
             f"package revision {revision[:8]} compiles other engine code")
    cloud_package._harness_only_revision_diff(repo, args.engine, revision)
    return f"engine {args.engine[:8]} in 4 Sui tools, kv-research and paper-benchmark"


def check_settings(pair, args):
    """The rehearsal of these binaries compared every pair and all matched."""
    report = json.loads(args.rehearsal.read_text())
    _require(report["complete"] is True and not report["errors"],
             "the rehearsal is not complete and clean")
    rows = report["settings_check"] or []
    _require(rows and all(row["matched"] for row in rows),
             "the settings comparison is missing or has a mismatch")
    _require(report["owner_binary_sha256"] == pair.binary_sha("kv-research")
             and report["paper_binary_sha256"] == pair.binary_sha("paper-benchmark"),
             "the rehearsal ran other binaries than this package")
    return f"{len(rows)} file pairs matched"


def _preflight(go, selections):
    """The offline admission of one window, and the receipt it still waits for.

    A window whose image receipt its pair partner mints has none before the
    partner launches. Its GO is admitted with a placeholder of the receipt's
    shape; the launcher refuses the window itself until the receipt is set.
    """
    spec, config = go["arguments"]["spec"], go["arguments"]["config"]
    source = spec.get("image_receipt_from")
    if (source is None or source not in selections
            or config.get("image_qualification") is not None):
        return manual_campaign.offline_preflight(go), None
    go = copy.deepcopy(go)
    go["arguments"]["config"]["image_qualification"] = {
        "bucket": config["bucket"], "generation": "1", "sha256": "0" * 64,
        "object": "runs/bench-0000000000000000/qualification/image-receipt.json"}
    return (manual_campaign.offline_preflight(go),
            f"image receipt of {spec['selection']} pending from {source}")


def check_budget(pair, args):
    """Spent money plus both ceilings stays under the cap and the watch stop."""
    selections = {go["arguments"]["spec"].get("selection") for go in pair.gos}
    admitted = [_preflight(go, selections) for go in pair.gos]
    ceiling = sum(result["ceiling_cents"] for result, _ in admitted)
    pending = "".join("; " + note for _, note in admitted if note)
    spent, limits = set(), []
    for go in pair.gos:
        campaign = json.loads(Path(go["budget_document"]).read_text())["campaign"]
        spent.add(campaign["spent_usd"])
        limits.append(min(campaign["cap_usd"], go.get(
            "watch_stop_usd", manual_campaign.CAMPAIGN_CAP_WATCH_STOP_USD)))
    _require(len(spent) == 1, f"the two budget documents differ in spent_usd: {sorted(spent)}")
    total, limit = spent.pop() + ceiling / 100, min(limits)
    _require(total <= limit, f"spent plus pair ceiling USD {total:.2f} exceeds USD {limit:.2f}")
    return f"spent plus pair ceiling USD {total:.2f} of USD {limit:.2f}{pending}"


def check_login(pair, args):
    """This machine can act as the campaign's operator identity."""
    token = _gcloud("auth", "print-access-token",
                    "--impersonate-service-account=" + SERVICE_ACCOUNT)
    _require(token.strip(), "gcloud returned no access token")
    return "access token for " + SERVICE_ACCOUNT


def check_bucket(pair, args):
    """The artifact bucket of each GO answers."""
    buckets = {go["arguments"]["config"]["bucket"] for go in pair.gos}
    for bucket in buckets:
        _gcloud("storage", "ls", "--impersonate-service-account=" + SERVICE_ACCOUNT,
                f"gs://{bucket}/lifecycle/")
    return ", ".join("gs://" + bucket for bucket in sorted(buckets))


def check_quota(pair, args):
    """The regional quota holds both fleets on top of the current usage."""
    reservations, projects = [], set()
    for go in pair.gos:
        config, spec = go["arguments"]["config"], go["arguments"]["spec"]
        machine = config.get("machine_type", "z4m-highmem-16")
        hosts = spec.get("owner_hosts", 5) + 1
        reservations.append({
            "instances": hosts, "vcpus": int(machine.rsplit("-", 1)[-1]) * hosts,
            "local_ssd_gib": gcp_runtime.LOCAL_SSD_COUNTS[machine] * hosts * 14000})
        projects.add(config["project_id"])
    _require(len(projects) == 1, "the two GOs name different projects")
    region = json.loads(_gcloud("compute", "regions", "describe", "us-central1",
                                "--project=" + projects.pop(), "--format=json"))
    gcp_lease.check_quota(region["quotas"], reservations)
    return (f"{sum(row['instances'] for row in reservations)} instances, "
            f"{sum(row['vcpus'] for row in reservations)} vCPUs fit us-central1")


CHECKS = (
    ("package hash", check_package),
    ("W2 tool hashes", check_tool_pins),
    ("engine commit", check_engine),
    ("settings comparison", check_settings),
    ("budget cap", check_budget),
    ("login", check_login),
    ("bucket", check_bucket),
    ("quota for the pair", check_quota),
)


def main(argv=None):
    argv = list(sys.argv[1:] if argv is None else argv)
    launch = []
    if "--" in argv:
        split = argv.index("--")
        argv, launch = argv[:split], argv[split + 1:]
    parser = argparse.ArgumentParser(description=__doc__,
                                     formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--engine", required=True, help="full engine commit of the campaign")
    parser.add_argument("--go", nargs=2, type=Path, required=True, help="the two GOs of the pair")
    parser.add_argument("--sui-receipt", nargs=4, type=Path, required=True)
    parser.add_argument("--rehearsal", type=Path, required=True)
    args = parser.parse_args(argv)
    missed = 0
    pair = None
    for name, check in CHECKS:
        try:
            pair = pair or Pair(args.go)
            print(f"OK   {name}: {check(pair, args)}", flush=True)
        except Exception as error:  # every miss, of any kind, refuses the launch
            missed += 1
            kind = "" if isinstance(error, Miss) else type(error).__name__ + ": "
            print(f"FAIL {name}: {kind}{error}", flush=True)
    if missed:
        print(f"REFUSED: {missed} of {len(CHECKS)} items failed; nothing was launched")
        return 1
    if launch:
        sys.stdout.flush()
        os.execvp(launch[0], launch)
    return 0


if __name__ == "__main__":
    sys.exit(main())
