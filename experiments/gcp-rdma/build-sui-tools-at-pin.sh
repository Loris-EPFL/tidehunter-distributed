#!/bin/bash
# Build sharded/native Sui tools (host + Rocky) at the prepared engine pin.
# Usage: ~/th/run-slot.sh build-sui-tools-at-pin.sh <40-hex-sui-commit> <40-hex-tidehunter-revision>
set -euo pipefail
if [ "$#" -ne 2 ]; then echo "usage: $0 <full-sui-sha> <full-tidehunter-sha>" >&2; exit 2; fi
sui=$1
rev=$2
for sha in "$sui" "$rev"; do
  if ! [[ "$sha" =~ ^[0-9a-f]{40}$ ]]; then echo "full lowercase commit SHA required" >&2; exit 2; fi
done
# One build slot holds all four builds; a nested run-slot would wait on itself.
if [ "${TH_SLOT_HELD:-}" != 1 ]; then echo "start this script through ~/th/run-slot.sh" >&2; exit 2; fi
WT=/home/hybr1d/th/work/sui-restore/sui-bump-afb
ART=/home/hybr1d/th/work/sui-restore/artifacts
LOGS=/home/hybr1d/th/logs
SHORT=${rev:0:8}
if [ ! -e "$WT/.git" ]; then echo "missing prepared branch worktree $WT" >&2; exit 1; fi
pinned=$(sed -n 's/^tidehunter = { git = "[^"]*", rev = "\([0-9a-f]\{40\}\)".*/\1/p' "$WT/crates/typed-store/Cargo.toml")
if [ "$pinned" != "$rev" ]; then echo "Sui branch pins $pinned, expected $rev" >&2; exit 1; fi
if [ -n "$(git -C "$WT" status --porcelain)" ]; then echo "$WT is dirty" >&2; exit 1; fi
SUI_COMMIT=$(git -C "$WT" rev-parse HEAD)
if [ "$SUI_COMMIT" != "$sui" ]; then echo "$WT is at $SUI_COMMIT, expected $sui" >&2; exit 1; fi
mkdir -p "$ART" "$LOGS"

# The campaign settings check reads each tool's codegen from <tool>.build.json.
receipt() {
  local binary=$1 feat=$2
  python3 - "$binary" "$feat" "$WT" "$SUI_COMMIT" "$rev" <<'PY'
import hashlib, json, pathlib, sys, tomllib
binary, features, worktree, sui_commit, engine_commit = sys.argv[1:]
root = pathlib.Path(worktree)
release = tomllib.loads((root / "Cargo.toml").read_text())["profile"]["release"]
config = tomllib.loads((root / ".cargo/config.toml").read_text())
pathlib.Path(binary + ".build.json").write_text(json.dumps({
    "schema_version": 1,
    "sha256": hashlib.sha256(pathlib.Path(binary).read_bytes()).hexdigest(),
    "sui_commit": sui_commit, "engine_commit": engine_commit,
    "cargo_profile": "release", "lto": release.get("lto", False),
    "codegen_units": release.get("codegen-units", 16),
    "panic": release.get("panic", "unwind"), "target_cpu": None,
    "rustflags": config.get("build", {}).get("rustflags", []),
    "features": features}, indent=1, sort_keys=True) + "\n")
PY
}

build_host() {
  local kind=$1 feat=$2
  bash -c "
    set -o pipefail
    cd '$WT'
    unset CARGO_NET_OFFLINE SUI_SHARDED_WAL_CONFIG SUI_SHARDED_WAL_ROOT
    export USE_TIDEHUNTER=1 CXXFLAGS='-include cstdint' GIT_REVISION='$SUI_COMMIT' GIT_FULL_SHA_REVISION='$SUI_COMMIT'
    export CARGO_TARGET_DIR=/home/hybr1d/th/target/sui-pr16-target CARGO_BUILD_JOBS=16 CARGO_INCREMENTAL=0 TMPDIR=/home/hybr1d/th/tmp
    nice -n 19 cargo build --release --locked -p sui-tool --features $feat 2>&1 | tee '$LOGS/next-$SHORT-host-$kind-build.log'
  "
  cp /home/hybr1d/th/target/sui-pr16-target/release/sui-tool "$ART/sui-tool-$SHORT-$kind-host"
  chmod 755 "$ART/sui-tool-$SHORT-$kind-host"
  receipt "$ART/sui-tool-$SHORT-$kind-host" "$feat"
}

build_rocky() {
  local kind=$1 feat=$2
  docker run --rm --name tidehunter-sui-tool-next-$SHORT-rocky-$kind \
    --memory=16g --memory-swap=16g --cpuset-cpus=0-4,6-12,16-20,22-28 --cpu-shares=2 \
    --device-read-bps /dev/nvme0n1:20mb --device-write-bps /dev/nvme0n1:20mb \
    --device-read-iops /dev/nvme0n1:300 --device-write-iops /dev/nvme0n1:300 \
    --user "$(id -u):$(id -g)" -e HOME=/home/hybr1d \
    -e PATH=/home/hybr1d/.rustup/toolchains/1.96.1-x86_64-unknown-linux-gnu/bin:/usr/local/bin:/usr/bin:/bin \
    -e USE_TIDEHUNTER=1 -e GIT_REVISION=$SUI_COMMIT -e GIT_FULL_SHA_REVISION=$SUI_COMMIT \
    -e CXXFLAGS="-include cstdint" -e CARGO_TARGET_DIR=/home/hybr1d/th/target/sui-pr16-rocky \
    -e CARGO_BUILD_JOBS=16 -e CARGO_NET_OFFLINE=true \
    -v /home/hybr1d:/home/hybr1d -w "$WT" \
    tidehunter-gcp-build:latest \
    bash -c "set -o pipefail; nice -n 19 cargo build --release --locked -p sui-tool --features $feat 2>&1 | tee '$LOGS/next-$SHORT-rocky-$kind-build.log'"
  cp /home/hybr1d/th/target/sui-pr16-rocky/release/sui-tool "$ART/sui-tool-$SHORT-$kind-rocky"
  chmod 755 "$ART/sui-tool-$SHORT-$kind-rocky"
  receipt "$ART/sui-tool-$SHORT-$kind-rocky" "$feat"
}

build_host native typed-store/tidehunter
build_host sharded sharded-wal
build_rocky native typed-store/tidehunter
build_rocky sharded sharded-wal
sha256sum "$ART/sui-tool-$SHORT-native-host" "$ART/sui-tool-$SHORT-native-rocky" \
  "$ART/sui-tool-$SHORT-sharded-host" "$ART/sui-tool-$SHORT-sharded-rocky" \
  | tee "$ART/sui-tool-$SHORT.sha256"
echo "BUILT_SUI_TOOLS $SHORT"
