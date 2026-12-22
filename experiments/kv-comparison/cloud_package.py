#!/usr/bin/env python3
"""Freeze dirty sources, build a portable comparison executable, and seal a runtime.

No AWS access. A receipt is written only after the corresponding operation succeeds.
All output directories must be new. See README.md for local/container commands.
"""
import argparse
import gzip
import hashlib
import importlib.util
import json
import os
from pathlib import Path, PurePosixPath
import platform
import re
import shutil
import stat
import subprocess
import sys
import tarfile
import tempfile
import time
import zipfile

ROOT = Path(__file__).resolve().parents[2]
FEATURES = ["tikv", "cassandra", "foundationdb", "valkey-tcp", "garnet", "kvrocks", "fabric", "test-utils"]
FOCUSED_FEATURES = ["fabric", "test-utils"]
ADMISSION_OPTIONS_SOURCES = frozenset({
    "tidehunter/examples/admission_options.rs",
    "tidehunter/benches/admission_options/core.rs",
    "tidehunter/benches/admission_options/cli.rs",
})
FOCUSED_VALKEY_FEATURES = FOCUSED_FEATURES + ["valkey-rdma"]
FOCUSED_SOURCE_CLOSURE = frozenset({
    "experiments/gcp-rdma/gcp_image_qualify.py", "experiments/gcp-rdma/gcp_image.py",
    "experiments/gcp-rdma/gcp_image_receipt.py", "experiments/gcp-rdma/gcp_qualify_bootstrap.py",
    "experiments/gcp-rdma/gcp_runtime.py", "experiments/gcp-rdma/gcp_bootstrap.py",
    "experiments/gcp-rdma/manual_campaign.py", "experiments/gcp-rdma/workflow_input.py",
    "experiments/gcp-rdma/nvmeof_path_probe.py",
    "experiments/gcp-rdma/prepare.py", "experiments/gcp-rdma/build-container.sh",
    "experiments/kv-comparison/cloud_package.py", "experiments/kv-comparison/ci_prepare.py",
    "experiments/kv-comparison/cloud_controller.py",
    "experiments/kv-comparison/kernel_logs.py",
    "experiments/kv-comparison/ack_contract.py",
})
VALKEY_COMMIT = "fe8d406c0b5a64ec897f6455e4de684629883764"
VALKEY_ARTIFACTS = ("src/valkey-server", "src/valkey-cli", "src/valkey-benchmark",
                    "deps/libvalkey/lib/libvalkey.a", "deps/libvalkey/lib/libvalkey_rdma.a")
TARGET = "x86_64-unknown-linux-gnu"
# Measured campaign codegen. Both arms build with this profile and CPU, and every
# package manifest names them, so a campaign row states its codegen.
BUILD_PROFILE = "bench-release"
BUILD_LTO = "fat"
TARGET_CPU = "x86-64-v3"
CODEGEN = {"cargo_profile": BUILD_PROFILE, "lto": BUILD_LTO, "target_cpu": TARGET_CPU,
           "panic": "abort"}
MAX_GLIBC = (2, 39)  # Ubuntu 24.04, not the build host's version.
MAX_GLIBCXX = (3, 4, 33)  # Ubuntu 24.04 libstdc++6 (GCC 14).
MAX_SOURCE = 256 * 1024 * 1024
MAX_FILE = 16 * 1024 * 1024
MAX_BUNDLE = 512 * 1024 * 1024
MAX_FILES = 20000
FDB_IMAGE = "foundationdb/foundationdb:7.3.77@sha256:559b178a137bbe09272ad6e3752531aa04e2ddacab8ccfa4ffa86467db033bea"
# Independently observed from the native client in the pinned server image.
FDB_SHA256 = "617572467897d0360f76ffc33f24b58090ee691e3273750d2ff334cc71aae3fa"
FDB_BLAKE2B = "00724ddd562fe794722eefb0acd3fb8ccfcd001500a5c8912aa34ba1b0853350a9da34f47268d4bf514285fa21088c809aa8c2fcf965e253f39498b38deee638"
EFA = {"installer_version": "1.50.0", "installer_sha256": "fa6dff8593d866866c13cb4640d9059835cd4efa427971f100ab40c97bef2841",
       "libfabric_version": "2.6.0amzn1.0", "provider_version": "206.0", "rdm_protocol_version": 4, "direct_protocol_version": 1,
       "upstream_commit": "3cc1095272b07ebeb5cc8f44851af6aa3eb75e41",
       "runtime_library_dir": "/opt/amazon/efa/lib", "required_environment": {"FI_EFA_USE_DEVICE_RDMA": "1"},
       "hardware_admission": "provider efa, RDM fabrics efa (MSG|DIRECTED_RECV) and efa-direct (MSG); registered-RAM additionally requires efa-direct RMA|READ|REMOTE_READ; Rust enforces geometry and native device reads; no TCP fallback"}
NEW_ROOTS = ("benchmarks/kv-research/", "tidehunter/src/distributed/",
             "experiments/kv-comparison/", "experiments/gcp-rdma/", "experiments/nvmeof/", "experiments/portable_transport.py")
SUFFIXES = {".rs", ".toml", ".lock", ".py", ".json", ".yaml", ".yml", ".sh", ".md", ".c", ".h", ".cpp", ".proto", ".html", ".css", ".js", ".txt", ".patch"}
EXCLUDED = {".git", "target", "checkpoint-work", "logs", "results", "artifacts", "data", "secrets", "credentials", ".state", "__pycache__", ".aws", ".ssh", "node_modules", ".venv"}
REQUIRED = {"Cargo.toml", "Cargo.lock", "rust-toolchain.toml", ".cargo/config.toml", "benchmarks/kv-research/Cargo.toml",
            "benchmarks/kv-research/src/main.rs", "tidehunter/Cargo.toml", "tidehunter-fabric/Cargo.toml",
            "experiments/portable_transport.py", "experiments/resident_config.py",
            "experiments/gcp-rdma/gcp_live_qualification.py", "experiments/gcp-rdma/gcp_worker.py",
            "experiments/gcp-rdma/gcp_qualify_bootstrap.py", "experiments/kv-comparison/control_execution.py",
            "experiments/kv-comparison/cloud_package.py", "experiments/kv-comparison/cloud_controller.py",
            "experiments/kv-comparison/kernel_logs.py",
            "experiments/kv-comparison/cloud_campaign.py", "experiments/kv-comparison/cloud_layout.py",
            "experiments/kv-comparison/analyze.py", "experiments/kv-comparison/campaign.py",
            "experiments/kv-comparison/ack_contract.py",
            "experiments/kv-comparison/physical_storage.py",
            "experiments/kv-comparison/cloud-campaign.json", "experiments/kv-comparison/local.py",
            "experiments/kv-comparison/resource_accounting.py",
            "experiments/kv-comparison/rdma_diagnostics.py",
            "experiments/kv-comparison/industry_service.py",
            "experiments/kv-comparison/observability/campaign_monitor.py",
            "experiments/kv-comparison/observability/campaign_exporter.py",
            "experiments/kv-comparison/observability/exporter.py",
            "experiments/kv-comparison/observability/images.lock.json",
            "experiments/kv-comparison/observability/dashboards/campaign.json",
            "experiments/kv-comparison/observability/dashboards/nvmeof.json",
            "experiments/kv-comparison/cloud_bootstrap.py",
            "experiments/kv-comparison/cloud-nvmeof-campaign.json",
            "experiments/kv-comparison/nvme_campaign_owner.py",
            "experiments/kv-comparison/nvme_campaign_native.py",
            "experiments/kv-comparison/nvme_campaign_trace.py",
            "benchmarks/kv-research/src/backends/tidehunter/live_qualification.rs",
            "tidehunter/src/distributed/nvmeof/live_storage.rs",
            "tidehunter/src/distributed/nvmeof/live_io.rs",
            "tidehunter/src/distributed/nvmeof/live_target.rs",
            "tidehunter/src/distributed/nvmeof/live_connect.rs",
            "tidehunter/src/distributed/nvmeof/live_metrics.rs",
            "tidehunter/src/distributed/nvmeof/live_pool.rs",
            "tidehunter/src/distributed/tcp/live_client.rs",
            "tidehunter/src/distributed/tcp/live_control.rs",
            "tidehunter/src/distributed/tcp/live_read.rs",
            "tidehunter/src/distributed/tcp/live_recovery.rs",
            "tidehunter/src/distributed/nvmeof/live_namespace.rs",
            "experiments/nvmeof/manage.py", "experiments/nvmeof/trace.py",
            "experiments/nvmeof/collect.py", "experiments/nvmeof/campaign_targets.py"}
REPLAY_FIXTURE_FILES = {
    "experiments/sui-mainnet/fixture/" + name
    for name in ("manifest.json", "trace.bin", "preload.bin", "profile.json", "345683547.binpb.zst")
}
REQUIRED |= REPLAY_FIXTURE_FILES
NVMET_FILES = ("nvmet.ko", "abi-admission.json", "source.json", "partial-nowait-read.patch")
NVMET_HELPER = "experiments/nvmeof/kernel_fix.py"
NVMET_PATCH = "experiments/nvmeof/patches/linux-nvmet-file-short-nowait-read.patch"



def command(argv, *, cwd=None, env=None, timeout=60):
    return subprocess.check_output([str(x) for x in argv], cwd=cwd, env=env, text=True,
                                   stderr=subprocess.STDOUT, timeout=timeout).strip()


def encode(value):
    return (json.dumps(value, sort_keys=True, indent=2) + "\n").encode()


def dump(path, value):
    path.write_bytes(encode(value))


_ENGINE_CHECKOUT_RE = re.compile(rb"tidehunter-distributed-[0-9a-f]+/([0-9a-f]{7,40})/")
ENGINE_COMPILED_PATHS = (
    "Cargo.toml",
    "Cargo.lock",
    "tidehunter",
    "tidehunter-fabric",
    "tidehunter-sync-core",
    "third-party/minibytes",
)
HARNESS_REVISION_PREFIXES = ("experiments/",)


def embedded_tidehunter_revision(path):
    """Read the TideHunter git revision embedded by Cargo in a Sui tool binary."""
    path = Path(path)
    regular(path)
    revisions = set()
    overlap = b""
    with path.open("rb") as stream:
        while True:
            chunk = stream.read(8 * 1024 * 1024)
            if not chunk:
                break
            data = overlap + chunk
            revisions.update(match.group(1).decode("ascii")
                             for match in _ENGINE_CHECKOUT_RE.finditer(data))
            overlap = data[-256:]
    if not revisions:
        raise ValueError("sui-tool binary lacks an embedded TideHunter engine revision")
    if len(revisions) != 1:
        raise ValueError(
            "sui-tool binary embeds multiple TideHunter engine revisions: "
            + ", ".join(sorted(revisions)))
    return revisions.pop()


def _engine_code_identity(repo, revision):
    repo = Path(repo).resolve(strict=True)
    try:
        commit = command(["git", "rev-parse", "--verify", f"{revision}^{{commit}}"], cwd=repo)
    except (OSError, subprocess.CalledProcessError) as exc:
        raise ValueError(f"cannot resolve engine revision {revision}") from exc
    if not re.fullmatch(r"[0-9a-f]{40}", commit):
        raise ValueError(f"engine revision {revision} did not resolve to one commit")
    paths = {}
    for path in ENGINE_COMPILED_PATHS:
        try:
            paths[path] = command(
                ["git", "rev-parse", "--verify", f"{commit}:{path}"], cwd=repo)
        except (OSError, subprocess.CalledProcessError) as exc:
            raise ValueError(f"engine revision {commit[:7]} lacks {path}") from exc
    tree_sha256 = hashlib.sha256(json.dumps(
        paths, sort_keys=True, separators=(",", ":")).encode()).hexdigest()
    return commit, paths, tree_sha256


def admit_sui_tool_engines(tools, revision, repo):
    """Admit one or more named Sui tools and report their shared engine identity."""
    admitted = {}
    for name in sorted(tools):
        admitted[name] = admit_sui_tool_engine(Path(tools[name]), revision, repo)
    if not admitted:
        return None
    primary = dict(next(iter(admitted.values())))
    primary["tools"] = admitted
    return primary


def check_sui_tool_engine_metadata(manifest):
    """Require every staged Sui restore tool to be bound to recorded engine metadata."""
    files = manifest.get("files") or {}
    present = [name for name in ("runtime/bin/sui-tool", "runtime/bin/sui-tool-native")
               if name in files]
    if not present:
        return None
    engine = manifest.get("sui_tool_engine")
    if not isinstance(engine, dict):
        raise ValueError("Sui restore package lacks recorded sui_tool_engine metadata")
    required = {"embedded_revision", "embedded_commit", "package_revision",
                "tree_sha256", "paths", "sha256"}
    if (not required <= set(engine) or not isinstance(engine.get("paths"), dict)
            or engine.get("package_revision") != manifest.get("revision")):
        raise ValueError("Sui restore package engine metadata is incomplete or mismatched")
    tool_meta = engine.get("tools")
    if tool_meta is None and len(present) == 1:
        tool_meta = {present[0].rsplit("/", 1)[-1]: engine}
    if (not isinstance(tool_meta, dict)
            or set(tool_meta) != {name.rsplit("/", 1)[-1] for name in present}):
        raise ValueError("Sui restore package engine metadata does not cover its staged tools")
    for tool in present:
        meta = tool_meta[tool.rsplit("/", 1)[-1]]
        if (not isinstance(meta, dict) or not required <= set(meta)
                or not isinstance(meta.get("paths"), dict)
                or meta.get("package_revision") != manifest.get("revision")):
            raise ValueError(f"Sui restore {tool} engine metadata is incomplete or mismatched")
        if meta.get("sha256") != files[tool].get("sha256"):
            raise ValueError(f"Sui restore {tool} digest does not match engine metadata")
        if meta.get("tree_sha256") != engine.get("tree_sha256") or meta.get("paths") != engine.get("paths"):
            raise ValueError(f"Sui restore {tool} engine identity differs from the package engine identity")
    if len(present) == 1 and engine.get("sha256") != files[present[0]].get("sha256"):
        raise ValueError("Sui restore package engine metadata digest mismatch")
    return engine


def _harness_only_revision_diff(repo, embedded_commit, package_commit):
    """Prove the package revision only advances the harness beyond the engine."""
    try:
        command(["git", "merge-base", "--is-ancestor",
                 embedded_commit, package_commit], cwd=repo)
    except (OSError, subprocess.CalledProcessError) as exc:
        raise ValueError(
            f"sui-tool embedded TideHunter engine {embedded_commit[:7]} is not "
            f"an ancestor of package revision {package_commit[:7]}") from exc
    changed = command(
        ["git", "diff", "--no-renames", "--name-only",
         embedded_commit, package_commit], cwd=repo)
    outside = [path for path in changed.splitlines()
               if path and not path.startswith(HARNESS_REVISION_PREFIXES)]
    if outside:
        raise ValueError(
            f"sui-tool embedded TideHunter engine {embedded_commit[:7]} and "
            f"package revision {package_commit[:7]} differ outside the harness: "
            + ", ".join(outside[:8]))


def admit_sui_tool_engine(path, revision, repo):
    """Admit the Sui tool when its embedded engine code matches the package revision.

    The tool may have been built from an earlier engine commit (for example a
    harness-only commit after the Sui build); compare the compiled engine paths
    at both revisions and prove every differing path is a harness file.
    """
    if not isinstance(revision, str) or not re.fullmatch(r"[0-9a-f]{40}", revision):
        raise ValueError("package revision must be a full lowercase commit")
    embedded = embedded_tidehunter_revision(path)
    embedded_commit, embedded_paths, _ = _engine_code_identity(repo, embedded)
    package_commit, package_paths, package_sha = _engine_code_identity(repo, revision)
    if embedded_paths != package_paths:
        changed = ", ".join(path for path in ENGINE_COMPILED_PATHS
                            if embedded_paths[path] != package_paths[path])
        raise ValueError(
            f"sui-tool embedded TideHunter engine {embedded_commit[:7]} differs from "
            f"package revision {package_commit[:7]} on: {changed}")
    _harness_only_revision_diff(repo, embedded_commit, package_commit)
    return {"embedded_revision": embedded,
            "embedded_commit": embedded_commit,
            "package_revision": package_commit,
            "tree_sha256": package_sha,
            "sha256": identity(path)["sha256"],
            "paths": package_paths}


def identity(path):
    regular(path)
    sha, blake = hashlib.sha256(), hashlib.blake2b()
    with path.open("rb") as stream:
        for block in iter(lambda: stream.read(1024 * 1024), b""):
            sha.update(block)
            blake.update(block)
    return {"bytes": path.stat().st_size, "sha256": sha.hexdigest(), "blake2b512": blake.hexdigest()}


def regular(path):
    if not stat.S_ISREG(path.lstat().st_mode) or any(p.is_symlink() for p in path.parents):
        raise ValueError(f"not an ordinary non-symlink file: {path}")


def safe_name(name):
    path = PurePosixPath(name)
    if (not name or path.is_absolute() or ".." in path.parts or "\\" in name
            or path.as_posix() != name or any(ord(c) < 32 for c in name)):
        raise ValueError(f"unsafe archive path: {name!r}")
    return path


def allowed(name):
    path = safe_name(name)
    lowered = {x.lower() for x in path.parts}
    if path.parts[:2] == ("experiments", "valkey-infiniband"):
        return False
    if lowered & EXCLUDED or path.name.startswith(".env") or path.suffix.lower() in {".key", ".pem", ".p12", ".pfx"}:
        return False
    if any("credential" in x or "secret" in x for x in lowered):
        return False
    return name in REPLAY_FIXTURE_FILES or path.suffix in SUFFIXES or path.name in {".gitignore", "Dockerfile", "LICENSE"} or path.name.startswith("Dockerfile.")


def source_paths(repo):
    tracked = command(["git", "ls-files", "-z"], cwd=repo).split("\0")
    new = command(["git", "ls-files", "--others", "--exclude-standard", "-z", "--", *NEW_ROOTS,
                   ".github/workflows/kv-comparison.yaml", ".github/scripts/kv-comparison*",
                   "docs/distributed/KV_COMPARISON_PROTOCOL.md"], cwd=repo).split("\0")
    result = []
    for name in sorted(set(tracked + new) - {""}):
        if not allowed(name):
            continue
        path = repo / name
        if not path.exists() or path.is_symlink() or any(p.is_symlink() for p in path.parents):
            continue  # Deleted tracked files and symlinks are not source bytes.
        regular(path)
        if path.stat().st_size > MAX_FILE:
            raise ValueError(f"source file exceeds {MAX_FILE} bytes: {name}")
        result.append(name)
    if len(result) > MAX_FILES or sum((repo / p).stat().st_size for p in result) > MAX_SOURCE:
        raise ValueError("source snapshot exceeds bounded inventory")
    missing = REQUIRED - set(result)
    if missing:
        raise ValueError(f"required source closure missing: {sorted(missing)}")
    return result


def inventory(repo):
    return {name: identity(repo / name)["sha256"] for name in source_paths(repo)}


def tree_sha(hashes):
    return hashlib.sha256(json.dumps(hashes, sort_keys=True, separators=(",", ":")).encode()).hexdigest()


def private_bytes(block):
    return bool(re.search(rb"-----BEGIN (?:RSA |EC |OPENSSH |ENCRYPTED )?PRIVATE KEY-----|(?:AKIA|ASIA)[A-Z0-9]{16}", block))


def snapshot(repo, output):
    repo = repo.resolve(strict=True)
    output.mkdir(parents=True, exist_ok=False)
    hashes = {}
    with zipfile.ZipFile(output / "source.zip", "w", compression=zipfile.ZIP_DEFLATED, compresslevel=9) as archive:
        for name in source_paths(repo):
            path = repo / name
            # Read each bounded source file once; inventory names the bytes actually archived.
            data = path.read_bytes()
            if private_bytes(data):
                raise ValueError(f"possible private credential in source: {name}")
            info = zipfile.ZipInfo(name, date_time=(1980, 1, 1, 0, 0, 0))
            info.compress_type = zipfile.ZIP_DEFLATED
            info.external_attr = (stat.S_IFREG | (0o755 if path.stat().st_mode & 0o111 else 0o644)) << 16
            archive.writestr(info, data)
            hashes[name] = hashlib.sha256(data).hexdigest()
    if inventory(repo) != hashes:
        raise ValueError("source changed while freezing; use a new output directory")
    manifest = {"schema_version": 1, "revision": command(["git", "rev-parse", "HEAD"], cwd=repo),
                "branch": command(["git", "branch", "--show-current"], cwd=repo),
                "dirty": bool(command(["git", "status", "--porcelain", "--untracked-files=normal"], cwd=repo)),
                "sha256": hashes, "tree_sha256": tree_sha(hashes), "snapshot_sha256": identity(output / "source.zip")["sha256"]}
    dump(output / "source.json", manifest)
    return manifest


def admit_source(directory, extracted=None):
    regular(directory / "source.json")
    metadata = json.loads((directory / "source.json").read_text())
    hashes = metadata["sha256"]
    if metadata["schema_version"] != 1 or not hashes or len(hashes) > MAX_FILES or REQUIRED - hashes.keys():
        raise ValueError("source inventory schema/closure mismatch")
    if tree_sha(hashes) != metadata["tree_sha256"] or identity(directory / "source.zip")["sha256"] != metadata["snapshot_sha256"]:
        raise ValueError("source archive/inventory digest mismatch")
    with zipfile.ZipFile(directory / "source.zip") as archive:
        entries = archive.infolist()
        if len(entries) != len(hashes) or {x.filename for x in entries} != set(hashes):
            raise ValueError("source ZIP inventory/duplicate mismatch")
        if sum(x.file_size for x in entries) > MAX_SOURCE:
            raise ValueError("source ZIP exceeds expanded bound")
        for item in entries:
            safe_name(item.filename)
            if (not allowed(item.filename) or item.file_size > MAX_FILE
                    or not stat.S_ISREG(item.external_attr >> 16)):
                raise ValueError("source ZIP contains non-source, oversized or non-regular entry")
            with archive.open(item) as stream:
                data = stream.read(MAX_FILE + 1)
            if len(data) != item.file_size or hashlib.sha256(data).hexdigest() != hashes[item.filename] or private_bytes(data):
                raise ValueError(f"source ZIP byte admission failed: {item.filename}")
            if extracted is not None:
                path = extracted / item.filename
                if identity(path)["sha256"] != hashes[item.filename]:
                    raise ValueError(f"extracted source differs: {item.filename}")
    if extracted is not None:
        actual = {p.relative_to(extracted).as_posix() for p in extracted.rglob("*") if p.is_symlink() or not p.is_dir()}
        if actual != set(hashes):
            raise ValueError("extracted source contains extra or missing files")
    return metadata


def extract_source(directory, destination):
    admit_source(directory)
    destination.mkdir(parents=True, exist_ok=False)
    with zipfile.ZipFile(directory / "source.zip") as archive:
        for item in archive.infolist():
            path = destination / item.filename
            path.parent.mkdir(parents=True, exist_ok=True)
            with archive.open(item) as source, path.open("xb") as target:
                shutil.copyfileobj(source, target)
            path.chmod((item.external_attr >> 16) & 0o777)
    return admit_source(directory, destination)


def version_tuple(text):
    return tuple(int(x) for x in text.split("."))


def elf_identity(path, provider="aws", *, portable=True):
    if provider not in ("aws", "gcp"):
        raise ValueError("unknown runtime provider")
    regular(path)
    header = command(["readelf", "-hW", path])
    if "Advanced Micro Devices X86-64" not in header or "ELF64" not in header:
        raise ValueError("runtime requires ELF64 x86_64")
    dynamic = command(["readelf", "-dW", path])
    versions = command(["readelf", "--version-info", "-W", path])
    needs = versions.split("Version needs section", 1)[-1] if "Version needs section" in versions else ""
    requirements = {}
    for family, maximum in (("GLIBC", MAX_GLIBC), ("GLIBCXX", MAX_GLIBCXX), ("CXXABI", (1, 3, 15)), ("OPENSSL", (3, 0, 0))):
        found = sorted(set(re.findall(r"\b" + family + r"_(\d+(?:\.\d+)+)", needs)), key=version_tuple)
        if portable and found and version_tuple(found[-1]) > maximum:
            raise ValueError(f"{path.name} requires {family}_{found[-1]}, newer than Ubuntu24; use the container build")
        requirements[family] = found
    definitions = versions.split("Version definition section", 1)[-1].split("Version needs section", 1)[0] if "Version definition section" in versions else ""
    exported = {family: sorted(set(re.findall(r"\b" + family + r"_(\d+(?:\.\d+)+)", definitions)), key=version_tuple)
                for family in requirements}
    sonames = re.findall(r"\(SONAME\).*\[(.*?)\]", dynamic)
    if len(sonames) > 1:
        raise ValueError("ambiguous ELF SONAME")
    rpaths = re.findall(r"\((?:RPATH|RUNPATH)\).*\[(.*?)\]", dynamic)
    if any(x not in {"$ORIGIN/../lib", "$ORIGIN"} for group in rpaths for x in group.split(":")):
        raise ValueError("absolute/unadmitted ELF rpath is not portable")
    needed = re.findall(r"\(NEEDED\).*\[(.*?)\]", dynamic)
    supported = {"libc.so.6", "libm.so.6", "libpthread.so.0", "librt.so.1", "libdl.so.2", "ld-linux-x86-64.so.2",
                 "libgcc_s.so.1", "libstdc++.so.6", "liblzma.so.5", "libz.so.1", "libatomic.so.1",
                 "libssl.so.3", "libcrypto.so.3", "libfabric.so.1", "libfdb_c.so", "libnuma.so.1",
                 "libibverbs.so.1", "librdmacm.so.1", "libefa.so.1", "libnl-3.so.200", "libnl-route-3.so.200", "libuuid.so.1", "libaio.so.1"}
    # Only the qualified GCP runtime image supplies hwloc for verbs libfabric.
    if provider == "gcp":
        supported.add("libhwloc.so.15")
    if set(needed) - supported:
        raise ValueError(f"unadmitted Ubuntu24 runtime SONAMEs: {sorted(set(needed) - supported)}")
    return {"identity": identity(path), "needed": needed, "version_requirements": requirements,
            "version_definitions": exported, "soname": sonames[0] if sonames else None, "rpaths": rpaths}


def abi_requirements(identities):
    """Keep static requirements separate from source hashes and absolute paths."""
    return {"needed": sorted({name for item in identities for name in item["needed"]}),
            "version_requirements": {family: sorted({version for item in identities for version in item["version_requirements"][family]},
                                                    key=version_tuple)
                                     for family in ("GLIBC", "GLIBCXX", "CXXABI", "OPENSSL")}}


def clean_environment():
    environment = dict(os.environ)
    for key in list(environment):
        if (key in {"RUSTFLAGS", "CARGO_ENCODED_RUSTFLAGS", "LD_PRELOAD", "LD_AUDIT", "CFLAGS", "CXXFLAGS",
                    "RUSTC_WRAPPER", "RUSTC_WORKSPACE_WRAPPER", "RUSTC_BOOTSTRAP"}
                or key.endswith(("_RUSTFLAGS", "_CFLAGS", "_CXXFLAGS"))
                or key.startswith(("BINDGEN_EXTRA_CLANG_ARGS", "CFLAGS_", "CXXFLAGS_"))):
            environment.pop(key)
    environment.update({"CARGO_BUILD_JOBS": "2", "CARGO_INCREMENTAL": "0", "CFLAGS": "-march=x86-64 -mtune=generic",
                        "CXXFLAGS": "-march=x86-64 -mtune=generic", "PYTHONDONTWRITEBYTECODE": "1"})
    return environment
# FoundationDB's version getter is unsafe before selecting an API version.
# Keep that process-global initialization out of the controller/build process:
# each admission gets a fresh interpreter, no network setup, and a hard deadline.
_FDB_VERSION_PROBE = """
import ctypes
import json
import sys

client = ctypes.CDLL(sys.argv[1])
select_api = client.fdb_select_api_version_impl
select_api.argtypes = [ctypes.c_int, ctypes.c_int]
select_api.restype = ctypes.c_int
status = select_api(730, 730)
if status != 0:
    raise RuntimeError(f"FoundationDB API730 selection returned {status}")
get_version = client.fdb_get_client_version
get_version.argtypes = []
get_version.restype = ctypes.c_char_p
raw_version = get_version()
if raw_version is None:
    raise RuntimeError("FoundationDB native client returned a null version")
version = raw_version.decode("utf-8")
if not version.startswith("7.3.77,"):
    raise RuntimeError(f"FoundationDB native client reports unexpected version: {version!r}")
print(json.dumps({"api": 730, "client_version": version}))
"""


def fdb_client_version(library):
    """Admit the actual native API in an isolated, bounded, faulthandler child."""
    regular(library)
    library = library.resolve(strict=True)
    environment = clean_environment()
    environment["LD_LIBRARY_PATH"] = str(library.parent)
    try:
        result = subprocess.run(
            [sys.executable, "-I", "-B", "-X", "faulthandler", "-c", _FDB_VERSION_PROBE, str(library)],
            cwd="/", env=environment, stdin=subprocess.DEVNULL, capture_output=True,
            text=True, timeout=10, check=False)
    except subprocess.TimeoutExpired as error:
        raise RuntimeError(f"FoundationDB native version probe exceeded 10 seconds; stderr={error.stderr!r}") from error
    if result.returncode != 0:
        raise RuntimeError(f"FoundationDB native version probe exited {result.returncode}; stderr={result.stderr[-4096:]}")
    try:
        observed = json.loads(result.stdout)
    except json.JSONDecodeError as error:
        raise ValueError("FoundationDB native version probe returned invalid JSON") from error
    if (not isinstance(observed, dict) or observed.get("api") != 730
            or not isinstance(observed.get("client_version"), str)
            or not observed["client_version"].startswith("7.3.77,")):
        raise ValueError("FoundationDB native version probe returned invalid API/version")
    return observed["client_version"]




def fdb_identity(prefix):
    metadata = json.loads((prefix / "client.json").read_text())
    library = prefix / "lib/libfdb_c.so"
    observed = identity(library)
    if (metadata.get("version") != "7.3.77" or metadata.get("api") != 730 or metadata.get("image") != FDB_IMAGE
            or metadata.get("sha256") != FDB_SHA256 or observed["sha256"] != FDB_SHA256
            or observed["blake2b512"] != FDB_BLAKE2B
            or metadata.get("blake2b512", FDB_BLAKE2B) != FDB_BLAKE2B):
        raise ValueError("FoundationDB native client differs from pinned image/version/API/hashes")
    return {"version": "7.3.77", "api": 730, "image": FDB_IMAGE, **observed,
            "elf": elf_identity(library), "client_version": fdb_client_version(library)}


def linked_libraries(path, environment, provider="aws", *, extra_names=()):
    # Build floors constrain shipped artifacts, not compatible newer host libraries.
    # Ask the host loader to check the actual SONAME and symbol-version closure.
    if (not isinstance(extra_names, (list, tuple)) or len(extra_names) > 16
            or any(not isinstance(name, str) or not name or re.search(r"[/\s:]", name) for name in extra_names)
            or len(set(extra_names)) != len(extra_names)):
        raise ValueError("invalid extra library SONAMEs")
    loader_environment = {**environment, "LC_ALL": "C"}
    if extra_names:
        loader_environment["LD_PRELOAD"] = ":".join([*extra_names, *filter(None, [environment.get("LD_PRELOAD")])])
    text = command(["ldd", "-v", path], env=loader_environment)
    if extra_names and "cannot be preloaded" in text:
        raise ValueError("Sui libraries cannot be preloaded: " + ", ".join(extra_names) + ": " + text)
    if "not found" in text or "no version information available" in text:
        raise ValueError(f"unresolved runtime library or symbol version: {text}")
    listing = text.split("Version information:", 1)[0]
    paths = sorted(set(re.findall(r"(?:=>\s+|^\s*)(/[^\s]+)", listing, re.MULTILINE)))
    result = {"ldd": text, "resolved": {str(Path(p).resolve(strict=True)):
            elf_identity(Path(p).resolve(strict=True), provider, portable=False) for p in paths}}
    missing = set(extra_names) - {elf.get("soname") for elf in result["resolved"].values()}
    if missing:
        raise ValueError("unresolved Sui libraries: " + ", ".join(sorted(missing)))
    return result


def valkey_source_identity(source):
    source = source.resolve(strict=True)
    if command(["git", "rev-parse", "HEAD"], cwd=source) != VALKEY_COMMIT:
        raise ValueError("Valkey source is not the pinned commit")
    diagnostic = {}
    if command(["git", "status", "--porcelain", "--untracked-files=no"], cwd=source):
        changed = command(["git", "diff", "HEAD", "--name-only"], cwd=source).splitlines()
        if changed != ["deps/libvalkey/src/rdma.c"]:
            raise ValueError("Valkey tracked source has unapproved local modifications")
        import prepare_valkey_rdma
        prepare_valkey_rdma.verify_hook(source)
        diagnostic = {"diagnostic_cq_hook": "pinned-client-cq-v1",
                      "rdma_source": identity(source / changed[0])}
    settings = dict(line.split("=", 1) for line in (source / "src/.make-settings").read_text().splitlines()
                    if "=" in line)
    build_options = {name: settings.get(name) for name in ("BUILD_RDMA", "USE_SYSTEMD")}
    if build_options != {"BUILD_RDMA": "yes", "USE_SYSTEMD": "no"}:
        raise ValueError("Valkey server requires BUILD_RDMA=yes USE_SYSTEMD=no for the fixed runtime ABI")
    artifacts = {name: identity(source / name) for name in VALKEY_ARTIFACTS}
    if "--rdma" not in command([source / "src/valkey-cli", "--help"]):
        raise ValueError("Valkey CLI lacks RDMA support")
    if "--rdma" not in command([source / "src/valkey-benchmark", "--help"]):
        raise ValueError("Valkey native benchmark lacks RDMA support")
    return {"source_commit": VALKEY_COMMIT, "artifacts": artifacts, "server_build_options": build_options,
            "server_elf": elf_identity(source / "src/valkey-server"),
            "cli_elf": elf_identity(source / "src/valkey-cli"),
            "benchmark_elf": elf_identity(source / "src/valkey-benchmark"), **diagnostic}


def admission_options_command(build_command):
    """Keep the sealed generic target/CPU flags; exclude engine/fabric features."""
    return build_command[:build_command.index("-p")] + [
        "-p", "tidehunter", "--example", "admission_options", "--no-default-features"]


def admit_admission_options(receipt, build_command, binary):
    if receipt is None:
        if binary.exists():
            raise ValueError("unbound admission-options executable")
        return None
    expected = elf_identity(binary)
    if (not isinstance(receipt, dict) or set(receipt) != {"build_command", "binary"}
            or receipt["build_command"] != admission_options_command(build_command)
            or receipt["binary"] != expected or not binary.stat().st_mode & 0o111
            or any(name.startswith(("libfabric", "libfdb")) for name in expected["needed"])):
        raise ValueError("admission-options build command, ELF or dependency binding differs")
    return expected


def paper_benchmark_command(build_command):
    """Keep the sealed generic target/CPU flags; the paper stress client builds
    with its default features: no engine, fabric or rocks features."""
    return build_command[:build_command.index("-p")] + [
        "-p", "paper-benchmark", "--bin", "paper-benchmark"]


def admit_paper_client(receipt, build_command, binary):
    if receipt is None:
        if binary.exists():
            raise ValueError("unbound paper-benchmark executable")
        return None
    expected = elf_identity(binary)
    if (not isinstance(receipt, dict) or set(receipt) != {"build_command", "binary"}
            or receipt["build_command"] != paper_benchmark_command(build_command)
            or receipt["binary"] != expected or not binary.stat().st_mode & 0o111
            or any(name.startswith(("libfabric", "libfdb")) for name in expected["needed"])):
        raise ValueError("paper-benchmark build command, ELF or dependency binding differs")
    return expected


def build(snapshot_dir, output, fdb_prefix, fabric_prefix, timeout=5400, valkey_source=None, target_dir=None,
          *, focused=False, focused_valkey=False, admission_options=False, paper_client=False):
    if platform.machine() != "x86_64" or version_tuple(command(["getconf", "GNU_LIBC_VERSION"]).split()[-1]) > MAX_GLIBC:
        raise ValueError("build host must be x86_64 and glibc<=2.39; use Dockerfile.cloud-build")
    if not 1 <= timeout <= 7200:
        raise ValueError("build timeout must be 1..7200 seconds")
    if type(admission_options) is not bool:
        raise ValueError("admission_options must be a boolean")
    if type(paper_client) is not bool:
        raise ValueError("paper_client must be a boolean")
    if (type(focused) is not bool or type(focused_valkey) is not bool
            or focused and focused_valkey
            or focused and (valkey_source is not None or fdb_prefix is not None)
            or focused_valkey and (valkey_source is None or fdb_prefix is not None)):
        raise ValueError("focused profiles require exact external-store dependencies")
    profile = "focused_valkey" if focused_valkey else "focused"
    focused = focused or focused_valkey
    snapshot_dir, fabric_prefix = (p.resolve(strict=True) for p in (snapshot_dir, fabric_prefix))
    if not focused:
        fdb_prefix = fdb_prefix.resolve(strict=True)
    output = output.absolute()
    output.mkdir(parents=True, exist_ok=False)
    source = output / "source"
    metadata = extract_source(snapshot_dir, source)
    if admission_options and not ADMISSION_OPTIONS_SOURCES <= metadata["sha256"].keys():
        raise ValueError("frozen source snapshot lacks admission-options example/core/CLI")
    # Reuse only Cargo outputs. Sources are freshly extracted and hash-checked,
    # and Cargo still runs with the frozen lockfile and complete build flags.
    target = output / "target" if target_dir is None else Path(target_dir).resolve(strict=True)
    if target_dir is not None and not target.is_dir():
        raise ValueError("Cargo cache must be an existing directory")
    fdb = None if focused else fdb_identity(fdb_prefix)
    valkey = valkey_source_identity(valkey_source) if valkey_source is not None else None
    features = list(FOCUSED_VALKEY_FEATURES if focused_valkey else FOCUSED_FEATURES) if focused else FEATURES + (["valkey-rdma"] if valkey else [])
    environment = clean_environment()
    if focused:
        for key in ("FDB_CLIENT_LIB_DIR", "FDB_CLIENT_LIB_PATH", "LIBRARY_PATH"):
            environment.pop(key, None)
        environment.update({"PKG_CONFIG_PATH": str(fabric_prefix / "lib/pkgconfig"),
                            "LD_LIBRARY_PATH": str(fabric_prefix / "lib"),
                            "CARGO_TARGET_DIR": str(target), "SOURCE_DATE_EPOCH": "0"})
    else:
        environment.update({"PKG_CONFIG_PATH": str(fabric_prefix / "lib/pkgconfig"),
                            "FDB_CLIENT_LIB_DIR": str(fdb_prefix / "lib"), "FDB_CLIENT_LIB_PATH": str(fdb_prefix / "lib"),
                            "LIBRARY_PATH": str(fdb_prefix / "lib"), "LD_LIBRARY_PATH": f"{fdb_prefix}/lib:{fabric_prefix}/lib",
                            "CARGO_TARGET_DIR": str(target), "SOURCE_DATE_EPOCH": "0"})
    if valkey:
        environment["VALKEY_SOURCE_DIR"] = str(valkey_source.resolve(strict=True))
    fabric_version = command(["pkg-config", "--modversion", "libfabric"], env=environment)
    if fabric_version not in {"2.6.0", EFA["libfabric_version"]}:
        raise ValueError("build libfabric must match pinned 2.6.0 ABI, not a floating system provider")
    libdir = Path(command(["pkg-config", "--variable=libdir", "libfabric"], env=environment))
    if libdir.resolve() != (fabric_prefix / "lib").resolve():
        raise ValueError("pkg-config selected a different libfabric prefix")
    fabric_library = (libdir / "libfabric.so.1").resolve(strict=True)
    fabric = {"version": fabric_version, "path": str(fabric_library), **elf_identity(fabric_library)}
    # Fixed x86-64-v3 CPU (AVX2/BMI2; Z4M Emerald Rapids supports it), frozen
    # lockfile/cache, explicit target; never inherit target-cpu=native.
    flags = ["-C", f"target-cpu={TARGET_CPU}", f"--remap-path-prefix={source}=/tidehunter-src"]
    argv = ["cargo", "--config", "build.rustflags=" + json.dumps(flags),
            "--config", f"target.{TARGET}.rustflags=" + json.dumps(flags), "build",
            "--profile", BUILD_PROFILE, "--frozen",
            "--target", TARGET, "-p", "kv-research", "--bin", "kv-research",
            "--no-default-features", "--features", ",".join(features)]
    rustc = command(["rustc", "-vV"], cwd=source, env=environment)
    if not rustc.startswith("rustc 1.90.0 "):
        raise ValueError("the source-pinned Rust1.90.0 toolchain is required")
    if identity(Path(__file__).resolve())["sha256"] != metadata["sha256"]["experiments/kv-comparison/cloud_package.py"]:
        raise ValueError("executing packager differs from frozen source")
    admission = None
    paper = None
    deadline = time.monotonic() + timeout
    with (output / "build.log").open("xb") as log:
        subprocess.run(argv, cwd=source, env=environment, stdout=log, stderr=subprocess.STDOUT,
                       timeout=timeout, check=True)
        if admission_options:
            admission_argv = admission_options_command(argv)
            subprocess.run(admission_argv, cwd=source, env=environment,
                           stdout=log, stderr=subprocess.STDOUT,
                           timeout=max(1, deadline - time.monotonic()), check=True)
            shutil.copyfile(target / TARGET / BUILD_PROFILE / "examples/admission_options", output / "admission-options")
            (output / "admission-options").chmod(0o755)
            admission = {"build_command": admission_argv, "binary": elf_identity(output / "admission-options")}
            admit_admission_options(admission, argv, output / "admission-options")
        if paper_client:
            paper_argv = paper_benchmark_command(argv)
            subprocess.run(paper_argv, cwd=source, env=environment,
                           stdout=log, stderr=subprocess.STDOUT,
                           timeout=max(1, deadline - time.monotonic()), check=True)
            shutil.copyfile(target / TARGET / BUILD_PROFILE / "paper-benchmark",
                            output / "paper-benchmark")
            (output / "paper-benchmark").chmod(0o755)
            paper = {"build_command": paper_argv,
                     "binary": elf_identity(output / "paper-benchmark")}
            admit_paper_client(paper, argv, output / "paper-benchmark")
    admit_source(snapshot_dir, source)
    if ((not focused and fdb_identity(fdb_prefix) != fdb)
            or elf_identity(fabric_library) != {k: v for k, v in fabric.items() if k not in {"version", "path"}}):
        raise ValueError("native build dependency changed during compilation")
    if valkey and valkey_source_identity(valkey_source) != valkey:
        raise ValueError("Valkey build dependency changed during compilation")
    shutil.copyfile(target / TARGET / BUILD_PROFILE / "kv-research", output / "kv-research")
    (output / "kv-research").chmod(0o755)
    binary = elf_identity(output / "kv-research")
    linkage = linked_libraries(output / "kv-research", environment)
    resolved = linkage["resolved"]
    if focused:
        if "libfdb_c.so" in binary["needed"] or any(Path(path).name.startswith("libfdb_c.so") for path in resolved):
            raise ValueError("focused executable must not link FoundationDB")
        if str(fabric_library) not in resolved:
            raise ValueError("focused executable did not link the admitted libfabric library")
    elif str((fdb_prefix / "lib/libfdb_c.so").resolve()) not in resolved or str(fabric_library) not in resolved:
        raise ValueError("executable did not link the admitted FDB and libfabric libraries")
    receipt = {"schema_version": 1, "source_sha256": metadata["snapshot_sha256"], "source_tree_sha256": metadata["tree_sha256"],
               "features": features, "valkey_rdma": valkey, "target": TARGET,
               "cpu": TARGET_CPU, "codegen": dict(CODEGEN),
               "build_command": argv, "rustc": rustc,
               "cargo_target_directory": str(target),
               "cargo": command(["cargo", "--version"], cwd=source, env=environment), "glibc": command(["getconf", "GNU_LIBC_VERSION"]),
               "binary": binary, "fdb": fdb, "fabric_build": fabric, "linkage": linkage,
               "build_log": identity(output / "build.log"), "runtime_efa": EFA,
               "builder_image": os.environ.get("CLOUD_PACKAGE_BUILDER_IMAGE"),
               "builder_recipe_sha256": metadata["sha256"].get(
                   os.environ.get("CLOUD_PACKAGE_BUILDER_RECIPE", "experiments/kv-comparison/Dockerfile.cloud-build"))}
    if focused:
        receipt["build_profile"] = profile
    if admission is not None:
        receipt["admission_options"] = admission
    if paper is not None:
        receipt["paper_client"] = paper
    dump(output / "build.json", receipt)
    return receipt


def admit_build(snapshot_dir, build_dir, fdb_prefix, valkey_source=None, *, focused=False, focused_valkey=False):
    source = admit_source(snapshot_dir)
    receipt = json.loads((build_dir / "build.json").read_text())
    if (type(focused) is not bool or type(focused_valkey) is not bool
            or focused and focused_valkey
            or focused and (valkey_source is not None or fdb_prefix is not None)
            or focused_valkey and (valkey_source is None or fdb_prefix is not None)):
        raise ValueError("focused profiles require exact external-store dependencies")
    profile = "focused_valkey" if focused_valkey else "focused"
    focused = focused or focused_valkey
    valkey = valkey_source_identity(valkey_source) if valkey_source is not None else None
    features = list(FOCUSED_VALKEY_FEATURES if focused_valkey else FOCUSED_FEATURES) if focused else FEATURES + (["valkey-rdma"] if valkey else [])
    if (receipt.get("schema_version") != 1 or receipt.get("source_sha256") != source["snapshot_sha256"]
            or receipt.get("source_tree_sha256") != source["tree_sha256"] or receipt.get("features") != features
            or receipt.get("valkey_rdma") != valkey
            or receipt.get("target") != TARGET or receipt.get("cpu") != TARGET_CPU
            or receipt.get("codegen") != CODEGEN or receipt.get("runtime_efa") != EFA
            or receipt.get("binary") != elf_identity(build_dir / "kv-research")
            or receipt.get("fdb") != (None if focused else fdb_identity(fdb_prefix))
            or receipt.get("build_log") != identity(build_dir / "build.log")):
        raise ValueError("source/build/native-client binding differs")
    if focused:
        argv = receipt.get("build_command", [])
        if (receipt.get("build_profile") != profile or "libfdb_c.so" in receipt["binary"]["needed"]
                or not isinstance(argv, list) or "--no-default-features" not in argv
                or argv.count("--features") != 1 or argv[argv.index("--features") + 1:][:1] != [",".join(features)]):
            raise ValueError("focused build command or binary profile mismatch")
    elif "build_profile" in receipt:
        raise ValueError("unexpected focused build profile")
    admit_admission_options(receipt.get("admission_options"), receipt.get("build_command", []), build_dir / "admission-options")
    admit_paper_client(receipt.get("paper_client"), receipt.get("build_command", []),
                       build_dir / "paper-benchmark")
    admit_source(snapshot_dir, build_dir / "source")
    return source, receipt


def deterministic_tar(output, paths):
    with output.open("xb") as raw, gzip.GzipFile(filename="", mode="wb", fileobj=raw, mtime=0) as compressed:
        with tarfile.open(fileobj=compressed, mode="w|") as archive:
            total = 0
            for name, path in sorted(paths.items()):
                safe_name(name)
                regular(path)
                total += path.stat().st_size
                if total > MAX_BUNDLE:
                    raise ValueError("runtime bundle exceeds expanded bound")
                info = tarfile.TarInfo(name)
                info.size = path.stat().st_size
                info.mode = 0o755 if path.stat().st_mode & 0o111 else 0o644
                info.mtime = info.uid = info.gid = 0
                with path.open("rb") as stream:
                    archive.addfile(info, stream)


def spdk_artifacts(prefix):
    path = ROOT / "experiments/nvmeof/spdk_artifacts.py"
    spec = importlib.util.spec_from_file_location("kv_spdk_artifacts", path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module.admit_prefix(Path(prefix))

def nvmet_fix_module(source_root):
    path = Path(source_root) / NVMET_HELPER
    regular(path)
    spec = importlib.util.spec_from_file_location("kv_nvmet_fix", path)
    module = importlib.util.module_from_spec(spec)
    # Never write bytecode into the sealed source tree during admission.
    exec(compile(path.read_bytes(), str(path), "exec"), module.__dict__)
    return module


def nvmet_fix_identity(source_root, prefix):
    prefix = Path(prefix)
    if identity(prefix / "partial-nowait-read.patch")["sha256"] != identity(Path(source_root) / NVMET_PATCH)["sha256"]:
        raise ValueError("nvmet patch differs from frozen source")
    return nvmet_fix_module(source_root).validate_prefix(prefix)


def admit_nvmet_assets(directory, files, declared):
    names = {"nvmet-fix/" + name for name in NVMET_FILES}
    observed = {name for name in files if name.startswith("nvmet-fix/")}
    if declared is None:
        if observed:
            raise ValueError("undeclared nvmet fix assets")
        return None
    if observed != names:
        raise ValueError("nvmet fix asset inventory mismatch")
    if not {"source/" + NVMET_HELPER, "source/" + NVMET_PATCH} <= files.keys():
        raise ValueError("nvmet fix source closure missing")
    actual = nvmet_fix_identity(directory / "source", directory / "nvmet-fix")
    if actual != declared:
        raise ValueError("nvmet fix static identity differs from manifest")
    return actual



def case_binary_path(directory, sha256):
    if not isinstance(sha256, str) or not re.fullmatch(r"[a-f0-9]{64}", sha256):
        raise ValueError("invalid case binary SHA-256")
    return directory / "runtime/case-binaries" / sha256 / "kv-research"


def _case_binary_inventory(directory, manifest, expected):
    import q0_campaign
    q0_campaign.validate_binaries(expected)
    if manifest.get("case_binaries") != expected:
        raise ValueError("package case binary seals differ from reviewed Q0 spec")
    default = expected["land4"]
    if (manifest.get("revision") != default["revision"]
            or manifest.get("binary_sha256") != default["sha256"] or manifest.get("dirty") is not False):
        raise ValueError("Q0 default binary must be the clean instrumented land4 revision")
    alternate_paths = {
        case_binary_path(directory, seal["sha256"]).relative_to(directory).as_posix(): seal["sha256"]
        for role, seal in expected.items() if role != "land4"
    }
    inventory = manifest["files"]
    if ({name for name in inventory if name.startswith("runtime/case-binaries/")} != set(alternate_paths)
            or any(inventory[name].get("sha256") != sha for name, sha in alternate_paths.items())):
        raise ValueError("Q0 binary artifact missing, extra or mismatched in package inventory")
    return [directory / name for name in sorted(alternate_paths)]


def admit_case_binaries(directory, expected):
    """Bind externally reviewed binary identities to the already verified package."""
    manifest = json.loads((directory / "manifest.json").read_text())
    return _case_binary_inventory(directory, manifest, expected)


def _stage_case_binaries(output, packages, seals):
    import q0_campaign
    q0_campaign.validate_binaries(seals)
    if not isinstance(packages, dict) or set(packages) != set(seals) - {"land4"}:
        raise ValueError("Q0 requires an exact alternate package set")
    staged = set()
    for role, source in packages.items():
        source = Path(source)
        verified = verify_directory(source)
        manifest = json.loads((source / "manifest.json").read_text())
        seal = seals[role]
        if (verified.get("build_profile") != "focused" or "case_binaries" in manifest
                or manifest["revision"] != seal["revision"] or verified["binary_sha256"] != seal["sha256"]
                or manifest["dirty"] is not (role == "baseline_ab")):
            raise ValueError(f"case package does not bind the Q0 seal for {role}")
        if seal["sha256"] in staged:
            continue
        target = case_binary_path(output, seal["sha256"])
        target.parent.mkdir(parents=True, exist_ok=False)
        shutil.copyfile(source / "runtime/bin/kv-research", target)
        target.chmod(0o755)
        staged.add(seal["sha256"])


def stage(repo, snapshot_dir, build_dir, fdb_prefix, output, valkey_source=None, spdk_prefix=None, nvmet_fix_prefix=None,
          *, focused=False, focused_valkey=False, case_packages=None, case_binaries=None, sui_tool=None,
          sui_tool_native=None):
    source, receipt = admit_build(snapshot_dir, build_dir, fdb_prefix, valkey_source,
                                  focused=focused, focused_valkey=focused_valkey)
    profile = "focused_valkey" if focused_valkey else "focused"
    focused = focused or focused_valkey
    if inventory(repo.resolve(strict=True)) != source["sha256"]:
        raise ValueError("checkout changed after source freeze; snapshot and rebuild latest sources")
    output.mkdir(parents=True, exist_ok=False)
    extract_source(snapshot_dir, output / "source")
    for name in ("source.zip", "source.json"):
        shutil.copyfile(snapshot_dir / name, output / name)
    for name in ("build.json", "build.log"):
        shutil.copyfile(build_dir / name, output / name)
    (output / "runtime/bin").mkdir(parents=True)
    (output / "runtime/lib").mkdir()
    shutil.copyfile(build_dir / "kv-research", output / "runtime/bin/kv-research")
    (output / "runtime/bin/kv-research").chmod(0o755)
    if receipt.get("admission_options") is not None:
        shutil.copyfile(build_dir / "admission-options", output / "runtime/bin/admission-options")
        (output / "runtime/bin/admission-options").chmod(0o755)
    if receipt.get("paper_client") is not None:
        shutil.copyfile(build_dir / "paper-benchmark", output / "runtime/bin/paper-benchmark")
        (output / "runtime/bin/paper-benchmark").chmod(0o755)
    sui_tool_paths = {}
    if sui_tool is not None:
        sui_tool_paths["sui-tool"] = Path(sui_tool)
    if sui_tool_native is not None:
        sui_tool_paths["sui-tool-native"] = Path(sui_tool_native)
    sui_tool_engine = None
    for name, original in sorted(sui_tool_paths.items()):
        regular(original)
        target = output / "runtime/bin" / name
        shutil.copyfile(original, target)
        target.chmod(0o755)
        # The settings check reads each arm's codegen from this receipt.
        build_receipt_path = original.with_name(original.name + ".build.json")
        regular(build_receipt_path)
        shutil.copyfile(build_receipt_path, target.with_name(name + ".build.json"))
    if sui_tool_paths:
        sui_tool_engine = admit_sui_tool_engines(sui_tool_paths, source["revision"], repo)
    if not focused:
        shutil.copyfile(fdb_prefix / "lib/libfdb_c.so", output / "runtime/lib/libfdb_c.so")
        dump(output / "runtime/fdb-client.json", receipt["fdb"])
    if valkey_source is not None:
        for name in ("valkey-server", "valkey-cli", "valkey-benchmark"):
            target = output / "runtime/bin" / name
            shutil.copyfile(valkey_source / "src" / name, target)
            target.chmod(0o755)
        dump(output / "runtime/valkey-rdma.json", receipt["valkey_rdma"])
    if spdk_prefix is not None:
        spdk = spdk_artifacts(spdk_prefix)
        for name in sorted(set(spdk["files"]) | {"spdk.json"}):
            safe_name(name)
            original = Path(spdk_prefix) / name
            regular(original)
            target = output / "runtime/spdk" / name
            target.parent.mkdir(parents=True, exist_ok=True)
            shutil.copyfile(original, target)
            target.chmod(0o755 if original.stat().st_mode & 0o111 else 0o644)
        if spdk_artifacts(output / "runtime/spdk") != spdk:
            raise ValueError("SPDK artifact identity changed while staging")
    nvmet_fix = None
    if nvmet_fix_prefix is not None:
        nvmet_fix = nvmet_fix_identity(output / "source", nvmet_fix_prefix)
        (output / "nvmet-fix").mkdir()
        for name in NVMET_FILES:
            original = Path(nvmet_fix_prefix) / name
            regular(original)
            shutil.copyfile(original, output / "nvmet-fix" / name)
        if nvmet_fix_identity(output / "source", output / "nvmet-fix") != nvmet_fix:
            raise ValueError("nvmet fix identity changed while staging")
    if case_packages is not None or case_binaries is not None:
        if not focused or focused_valkey:
            raise ValueError("Q0 case binaries require a focused TideHunter package")
        _stage_case_binaries(output, case_packages, case_binaries)
    files = {p.relative_to(output).as_posix(): p for p in output.rglob("*") if p.is_file()}
    manifest = {"schema_version": 1, "revision": source["revision"], "branch": source["branch"], "dirty": source["dirty"],
                "source_sha256": source["snapshot_sha256"], "source_tree_sha256": source["tree_sha256"],
                "binary_sha256": receipt["binary"]["identity"]["sha256"],
                "binary_blake2b512": receipt["binary"]["identity"]["blake2b512"], "features": receipt["features"],
                "paths": {"repository_root": "source", "binary": "runtime/bin/kv-research", "fdb_library_dir": "runtime/lib"},
                "runtime_efa": EFA, "codegen": dict(receipt["codegen"]),
                "files": {name: identity(path) for name, path in sorted(files.items())}}
    if focused:
        manifest["build_profile"] = profile
    if sui_tool_engine is not None:
        manifest["sui_tool_engine"] = sui_tool_engine
    if case_binaries is not None:
        manifest["case_binaries"] = case_binaries
        _case_binary_inventory(output, manifest, case_binaries)
    if nvmet_fix is not None:
        manifest["nvmet_fix"] = nvmet_fix
    dump(output / "manifest.json", manifest)
    files["manifest.json"] = output / "manifest.json"
    deterministic_tar(output / "bundle.tar.gz", files)
    # Admit actual tar bytes, not just the directory used to assemble them.
    verify_archive(output / "bundle.tar.gz", identity(output / "bundle.tar.gz")["sha256"])
    if inventory(repo.resolve(strict=True)) != source["sha256"]:
        raise ValueError("checkout changed during staging; no deployable bundle receipt written")
    dump(output / "bundle.json", {"schema_version": 1, "archive": identity(output / "bundle.tar.gz"),
                                  "manifest": identity(output / "manifest.json")})
    return manifest


def verify_directory(directory, runtime=False, provider="aws"):
    if provider not in ("aws", "gcp"):
        raise ValueError("unknown runtime provider")
    manifest = json.loads((directory / "manifest.json").read_text())
    files = manifest["files"]
    profile = manifest.get("build_profile")
    focused = profile in {"focused", "focused_valkey"}
    if "build_profile" in manifest and not focused:
        raise ValueError("unknown runtime build profile")
    if manifest.get("codegen") != CODEGEN:
        raise ValueError("runtime codegen differs from the admitted profile")
    if focused and runtime and provider != "gcp":
        raise ValueError("focused runtime is only admitted for GCP")
    if (manifest.get("schema_version") != 1
            or manifest.get("features") not in ((FOCUSED_VALKEY_FEATURES if profile == "focused_valkey" else FOCUSED_FEATURES,) if focused else (FEATURES, FEATURES + ["valkey-rdma"]))
            or manifest.get("runtime_efa") != EFA or len(files) > MAX_FILES):
        raise ValueError("runtime manifest schema/features/provider mismatch")
    if manifest.get("paths") != {"repository_root": "source", "binary": "runtime/bin/kv-research", "fdb_library_dir": "runtime/lib"}:
        raise ValueError("runtime manifest paths differ from package interface")
    required_files = {"source.zip", "source.json", "build.json", "build.log", "runtime/bin/kv-research"}
    if focused:
        forbidden = {"runtime/lib/libfdb_c.so", "runtime/fdb-client.json"}
        if any(name in forbidden or (profile == "focused" and (name == "runtime/valkey-rdma.json" or name.startswith("runtime/bin/valkey-"))) for name in files):
            raise ValueError("focused runtime contains external-store binaries")
    else:
        required_files |= {"runtime/lib/libfdb_c.so", "runtime/fdb-client.json"}
    if "valkey-rdma" in manifest["features"]:
        required_files |= {"runtime/bin/valkey-server", "runtime/bin/valkey-cli",
                           "runtime/bin/valkey-benchmark", "runtime/valkey-rdma.json"}
    if required_files - files.keys():
        raise ValueError("runtime manifest omits mandatory artifact identities")
    if sum(x["bytes"] for x in files.values()) > MAX_BUNDLE:
        raise ValueError("runtime inventory exceeds expanded bound")
    for name, expected in files.items():
        safe_name(name)
        if identity(directory / name) != expected:
            raise ValueError(f"runtime file differs: {name}")
    actual = {p.relative_to(directory).as_posix() for p in directory.rglob("*") if p.is_symlink() or not p.is_dir()}
    if actual - {"manifest.json", "bundle.tar.gz", "bundle.json"} != set(files):
        raise ValueError("runtime directory contains extra or missing files")
    alternates = []
    if "case_binaries" in manifest:
        if profile != "focused":
            raise ValueError("case binaries require a focused TideHunter package")
        alternates = _case_binary_inventory(directory, manifest, manifest["case_binaries"])
    elif any(name.startswith("runtime/case-binaries/") for name in files):
        raise ValueError("case binaries missing their sealed inventory")
    source = admit_source(directory, directory / "source")
    if focused and not FOCUSED_SOURCE_CLOSURE <= set(source.get("sha256", {})):
        raise ValueError("focused qualification source closure is incomplete")
    nvmet_fix = admit_nvmet_assets(directory, files, manifest.get("nvmet_fix"))
    if any(manifest.get(key) != source[key] for key in ("revision", "branch", "dirty")):
        raise ValueError("runtime source revision/branch/dirty metadata differs")
    check_sui_tool_engine_metadata(manifest)
    build_receipt = json.loads((directory / "build.json").read_text())
    binary = directory / "runtime/bin/kv-research"
    library = directory / "runtime/lib/libfdb_c.so"
    native = None if focused else json.loads((directory / "runtime/fdb-client.json").read_text())
    if (manifest["source_sha256"] != source["snapshot_sha256"] or manifest["source_tree_sha256"] != source["tree_sha256"]
            or build_receipt["source_sha256"] != manifest["source_sha256"] or build_receipt["features"] != manifest["features"]
            or build_receipt["source_tree_sha256"] != manifest["source_tree_sha256"]
            or build_receipt.get("target") != TARGET or build_receipt.get("cpu") != TARGET_CPU
            or build_receipt.get("codegen") != CODEGEN
            or build_receipt.get("runtime_efa") != EFA or build_receipt.get("schema_version") != 1
            or build_receipt["binary"]["identity"] != identity(binary) or native != build_receipt["fdb"]
            or manifest["binary_sha256"] != identity(binary)["sha256"]
            or manifest["binary_blake2b512"] != identity(binary)["blake2b512"]
            or (not focused and (identity(library)["sha256"] != FDB_SHA256
                                 or identity(library)["blake2b512"] != FDB_BLAKE2B
                                 or native["sha256"] != FDB_SHA256 or native["blake2b512"] != FDB_BLAKE2B))):
        raise ValueError("manifest source/binary/native-client binding mismatch")
    roots = [elf_identity(binary)]
    for alternate in alternates:
        if not alternate.stat().st_mode & 0o111:
            raise ValueError(f"sealed case binary is not executable: {alternate}")
        alternate_elf = elf_identity(alternate)
        if "libfdb_c.so" in alternate_elf["needed"]:
            raise ValueError("focused case binary links FoundationDB")
        roots.append(alternate_elf)
    admission = admit_admission_options(build_receipt.get("admission_options"),
                                        build_receipt.get("build_command", []), directory / "runtime/bin/admission-options")
    if admission is not None:
        roots.append(admission)
    if focused:
        argv = build_receipt.get("build_command", [])
        if (build_receipt.get("build_profile") != profile or build_receipt.get("fdb") is not None
                or "libfdb_c.so" in roots[0]["needed"] or not isinstance(argv, list)
                or "--no-default-features" not in argv or argv.count("--features") != 1
                or argv[argv.index("--features") + 1:][:1] != [",".join(manifest["features"])]):
            raise ValueError("focused runtime build profile or ELF dependencies differ")
    else:
        if "build_profile" in build_receipt:
            raise ValueError("unexpected focused build profile")
        roots.append(elf_identity(library))
    if "valkey-rdma" in manifest["features"]:
        valkey = json.loads((directory / "runtime/valkey-rdma.json").read_text())
        if valkey != build_receipt.get("valkey_rdma") or valkey.get("source_commit") != VALKEY_COMMIT:
            raise ValueError("Valkey source/build identity differs")
        for name in ("valkey-server", "valkey-cli", "valkey-benchmark"):
            if identity(directory / "runtime/bin" / name) != valkey["artifacts"]["src/" + name]:
                raise ValueError("Valkey runtime executable differs from build")
            roots.append(elf_identity(directory / "runtime/bin" / name))
    elif build_receipt.get("valkey_rdma") is not None:
        raise ValueError("unexpected Valkey RDMA build identity")
    spdk = None
    if "runtime/spdk/spdk.json" in files:
        spdk = spdk_artifacts(directory / "runtime/spdk")
        roots.append(elf_identity(directory / "runtime/spdk/bin/nvmf_tgt"))
        roots.extend(elf_identity(directory / "runtime/spdk" / name)
                     for name in spdk["files"] if name.startswith("lib/"))
    if not binary.stat().st_mode & 0o111:
        raise ValueError("comparison binary is not executable")
    result = {"schema_version": 1, "manifest_sha256": identity(directory / "manifest.json")["sha256"],
              "source_sha256": manifest["source_sha256"], "binary_sha256": manifest["binary_sha256"],
              "binary_blake2b512": manifest["binary_blake2b512"], "runtime_checked": runtime,
              "abi": abi_requirements(roots)}
    if focused:
        result["build_profile"] = profile
    if spdk is not None:
        result["spdk"] = spdk
    if nvmet_fix is not None:
        result["nvmet_fix"] = nvmet_fix
    if runtime:
        environment = clean_environment()
        environment["LD_LIBRARY_PATH"] = (f"{library.parent.resolve()}:{EFA['runtime_library_dir']}"
                                          if provider == "aws" else str(library.parent.resolve()))
        result["linkage"] = linked_libraries(binary, environment, provider)
        for alternate in alternates:
            linked_libraries(alternate, environment, provider)
        if "valkey-rdma" in manifest["features"]:
            result["valkey_runtime_linkage"] = {
                name: linked_libraries(directory / "runtime/bin" / name, environment, provider)
                for name in ("valkey-server", "valkey-cli", "valkey-benchmark")}
        if spdk is not None:
            spdk_env = dict(environment, LD_LIBRARY_PATH=str(directory / "runtime/spdk/lib"))
            result["spdk_runtime_linkage"] = linked_libraries(directory / "runtime/spdk/bin/nvmf_tgt", spdk_env, provider)
        if focused:
            if any(Path(path).name.startswith("libfdb_c.so") for path in result["linkage"]["resolved"]):
                raise ValueError("focused runtime loaded FoundationDB")
        elif str(library.resolve()) not in result["linkage"]["resolved"]:
            raise ValueError("runtime linker selected a different FDB client")
        if provider == "aws":
            fabric = Path(EFA["runtime_library_dir"]) / "libfabric.so.1"
            if str(fabric.resolve(strict=True)) not in result["linkage"]["resolved"]:
                raise ValueError("runtime linker selected a different EFA provider library")
            result["fabric_version"] = command(["/opt/amazon/efa/bin/fi_info", "--version"], env=environment)
            if EFA["libfabric_version"] not in result["fabric_version"]:
                raise ValueError("runtime libfabric differs from pinned AWS installer")
        else:
            libraries = [path for path in result["linkage"]["resolved"] if Path(path).name.startswith("libfabric.so")]
            if len(libraries) != 1:
                raise ValueError("GCP runtime requires exactly one linked system libfabric")
            result["fabric_version"] = command(["fi_info", "--version"], env=environment)
            if "2.6.0" not in result["fabric_version"]:
                raise ValueError("GCP libfabric version differs from pinned build")
            result["fabric_library"] = libraries[0]
        # Selecting API730 before the getter is mandatory; never initialize FDB
        # process-global state in the long-lived controller itself.
        if not focused:
            result["fdb_client_version"] = fdb_client_version(library)
            if result["fdb_client_version"] != native.get("client_version"):
                raise ValueError("loaded FoundationDB client version differs from local build admission")
    return result


def verify_archive(archive_path, expected_sha256, destination=None, runtime=False):
    if identity(archive_path)["sha256"] != expected_sha256:
        raise ValueError("outer archive checksum differs from caller-admitted digest")
    with tempfile.TemporaryDirectory(prefix="kv-package-") as temporary:
        target = Path(temporary) / "bundle" if destination is None else destination
        target.mkdir(parents=True, exist_ok=False)
        with tarfile.open(archive_path, "r:gz") as archive:
            names, size = set(), 0
            for member in archive:
                safe_name(member.name)
                size += member.size
                if not member.isfile() or member.name in names or size > MAX_BUNDLE or len(names) >= MAX_FILES:
                    raise ValueError("unsafe/duplicate/oversized runtime archive member")
                names.add(member.name)
                path = target / member.name
                path.parent.mkdir(parents=True, exist_ok=True)
                with archive.extractfile(member) as source, path.open("xb") as output:
                    shutil.copyfileobj(source, output)
                path.chmod(0o755 if member.mode & 0o111 else 0o644)
        return verify_directory(target, runtime)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    sub = parser.add_subparsers(dest="action", required=True)
    freeze = sub.add_parser("snapshot")
    freeze.add_argument("--repo", type=Path, default=ROOT)
    freeze.add_argument("--output", type=Path, required=True)
    compile_parser = sub.add_parser("build")
    compile_parser.add_argument("--snapshot", type=Path, required=True)
    compile_parser.add_argument("--output", type=Path, required=True)
    compile_parser.add_argument("--fdb-prefix", type=Path)
    compile_parser.add_argument("--focused", action="store_true")
    compile_parser.add_argument("--focused-valkey", action="store_true")
    compile_parser.add_argument("--admission-options", action="store_true",
                                help="seal the standalone pinned admission-model example")
    compile_parser.add_argument("--paper-client", action="store_true",
                                help="seal the paper stress client binary for the W4 paper windows")
    compile_parser.add_argument("--fabric-prefix", type=Path, required=True)
    compile_parser.add_argument("--timeout", type=int, default=5400)
    compile_parser.add_argument("--valkey-source", type=Path)
    compile_parser.add_argument("--target-dir", type=Path, help="existing Cargo cache; always rebuild/check frozen inputs")
    pack = sub.add_parser("stage")
    pack.add_argument("--repo", type=Path, default=ROOT)
    pack.add_argument("--snapshot", type=Path, required=True)
    pack.add_argument("--build", type=Path, required=True)
    pack.add_argument("--fdb-prefix", type=Path)
    pack.add_argument("--focused", action="store_true")
    pack.add_argument("--focused-valkey", action="store_true")
    pack.add_argument("--output", type=Path, required=True)
    pack.add_argument("--valkey-source", type=Path)
    pack.add_argument("--spdk-prefix", type=Path)
    pack.add_argument("--nvmet-fix-prefix", type=Path)
    pack.add_argument("--sui-tool", type=Path,
                      help="seal the Sui fork mainnet restore binary as runtime/bin/sui-tool")
    pack.add_argument("--sui-tool-native", type=Path,
                      help="seal the native single-host Sui restore binary as runtime/bin/sui-tool-native")
    verify = sub.add_parser("verify")
    choice = verify.add_mutually_exclusive_group(required=True)
    choice.add_argument("--directory", type=Path)
    choice.add_argument("--archive", type=Path)
    verify.add_argument("--sha256")
    verify.add_argument("--extract-to", type=Path)
    verify.add_argument("--runtime", action="store_true")
    args = parser.parse_args()
    if args.action == "snapshot":
        result = snapshot(args.repo, args.output)
        result = {k: v for k, v in result.items() if k != "sha256"}
    elif args.action == "build":
        if not (args.focused or args.focused_valkey) and args.fdb_prefix is None:
            parser.error("--fdb-prefix is required for a full build")
        result = build(args.snapshot, args.output, args.fdb_prefix, args.fabric_prefix, args.timeout,
                       args.valkey_source, args.target_dir, focused=args.focused, focused_valkey=args.focused_valkey,
                       admission_options=args.admission_options, paper_client=args.paper_client)
    elif args.action == "stage":
        if not (args.focused or args.focused_valkey) and args.fdb_prefix is None:
            parser.error("--fdb-prefix is required for a full package")
        result = stage(args.repo, args.snapshot, args.build, args.fdb_prefix, args.output,
                       args.valkey_source, args.spdk_prefix, args.nvmet_fix_prefix,
                       focused=args.focused, focused_valkey=args.focused_valkey,
                       sui_tool=args.sui_tool, sui_tool_native=args.sui_tool_native)
        result = {k: v for k, v in result.items() if k != "files"}
    else:
        if args.archive:
            if not args.sha256:
                parser.error("--archive requires externally admitted --sha256")
            result = verify_archive(args.archive, args.sha256, args.extract_to, args.runtime)
        else:
            if args.extract_to or args.sha256:
                parser.error("--extract-to/--sha256 require --archive")
            result = verify_directory(args.directory, args.runtime)
    print(encode(result).decode(), end="")


if __name__ == "__main__":
    main()
