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
        self.paths = [Path(path).resolve() for path in go_paths]
        self.gos = [json.loads(path.read_text()) for path in self.paths]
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


def _rust_tree(repo, revision):
    """Digest of every Rust source, manifest and lock file of one revision."""
    listing = subprocess.run(
        ["git", "-C", str(repo), "ls-tree", "-r", "--full-tree", revision],
        capture_output=True, text=True, check=True, timeout=60).stdout.splitlines()
    rust = [line for line in listing
            if line.endswith((".rs", ".toml")) or line.endswith("/Cargo.lock")
            or line.endswith("\tCargo.lock")]
    _require(rust, f"revision {revision[:8]} lists no Rust files")
    return hashlib.sha256("\n".join(rust).encode()).hexdigest()


def _ran_these_binaries(report, pair):
    return (report["owner_binary_sha256"] == pair.binary_sha("kv-research")
            and report["paper_binary_sha256"] == pair.binary_sha("paper-benchmark"))


def _bound_by_rust_tree(report, pair, args):
    """A complete rehearsal of other binaries counts only for the same Rust tree and
    toolchain, together with a run of the check case and both 4 KiB cells on this package."""
    earlier = Path(report["package"]).parent
    builds = [json.loads((root / "build.json").read_text())
              for root in (earlier, pair.root / "package")]
    for key in ("builder_image", "rustc", "cargo", "codegen", "features", "target"):
        _require(builds[0][key] == builds[1][key], f"the rehearsed package has another {key}")
    repo = pair.gos[0]["repo"]
    rehearsed = json.loads((earlier / "manifest.json").read_text())["revision"]
    packaged = pair.manifest()["revision"]
    tree = _rust_tree(repo, packaged)
    _require(_rust_tree(repo, rehearsed) == tree,
             f"rehearsed revision {rehearsed[:8]} has another Rust tree than {packaged[:8]}")
    completed = set()
    for path in args.package_rehearsal or ():
        run = json.loads(path.read_text())
        _require(not run["errors"] and run["leak_check"]["work_state"] == "clean",
                 f"package run {path} is not clean")
        _require(_ran_these_binaries(run, pair), f"package run {path} ran other binaries")
        completed.update(case["case_id"] for case in run["cases"] if case["status"] == "completed")
    for part in ("-paper-probe-", "-next-w1-4096-", "-next-w3-4096-"):
        _require(any(part in case_id for case_id in completed),
                 f"no completed {part.strip('-')} case ran on these binaries")
    return (f"full rehearsal of {rehearsed[:8]} bound by Rust tree {tree[:12]} and toolchain; "
            f"{len(completed)} cases ran on these binaries")


def check_settings(pair, args):
    """A complete rehearsal compared every pair and all matched, on these binaries
    or, bound by the Rust tree, on an earlier package of the same engine code."""
    report = json.loads(args.rehearsal.read_text())
    _require(report["complete"] is True and not report["errors"],
             "the rehearsal is not complete and clean")
    rows = report["settings_check"] or []
    _require(rows and all(row["matched"] for row in rows),
             "the settings comparison is missing or has a mismatch")
    if _ran_these_binaries(report, pair):
        return f"{len(rows)} file pairs matched"
    return f"{len(rows)} file pairs matched; " + _bound_by_rust_tree(report, pair, args)


def _live_cents(bucket):
    """The reserved ceilings of the windows that run now, from the lease registry."""
    registry = json.loads(_gcloud(
        "storage", "cat", f"gs://{bucket}/lifecycle/active-runs.json",
        "--impersonate-service-account=" + SERVICE_ACCOUNT))
    return sum(lease["reservation"]["cents"] for lease in registry["runs"].values())


def check_budget(pair, args):
    """Spent money, this launch and every live window stay under the cap and the
    watch stop. A GO passed twice (one window launched alone) counts once."""
    gos = list(dict(zip(pair.paths, pair.gos)).values())
    ceiling = sum(manual_campaign.offline_preflight(go)["ceiling_cents"] for go in gos)
    live = _live_cents(gos[0]["arguments"]["config"]["bucket"])
    spent, limits = set(), []
    for go in pair.gos:
        campaign = json.loads(Path(go["budget_document"]).read_text())["campaign"]
        spent.add(campaign["spent_usd"])
        limits.append(min(campaign["cap_usd"], go.get(
            "watch_stop_usd", manual_campaign.CAMPAIGN_CAP_WATCH_STOP_USD)))
    _require(len(spent) == 1, f"the two budget documents differ in spent_usd: {sorted(spent)}")
    total, limit = spent.pop() + (ceiling + live) / 100, min(limits)
    what = f"spent plus launch and USD {live / 100:.2f} of live ceilings USD {total:.2f}"
    _require(total <= limit, f"{what} exceeds USD {limit:.2f}")
    return f"{what} of USD {limit:.2f}"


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
    parser.add_argument("--package-rehearsal", type=Path, nargs="+",
                        help="subset runs on this package when --rehearsal ran other binaries")
    args = parser.parse_args(argv)
    # Never a miss: no run has shown that these count RDMA payload on GCP.
    print("WARN network counters: unproven on GCP; check the first cloud cell's report",
          flush=True)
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
