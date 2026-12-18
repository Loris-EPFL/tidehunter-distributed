#!/bin/bash
# Build sharded/native Sui tools (host + Rocky) at the prepared engine pin.
# Usage: build_sui_tools_at_pin.sh <40-hex-tidehunter-revision>
set -euo pipefail
if [ "$#" -ne 1 ]; then echo "usage: $0 <full-tidehunter-sha>" >&2; exit 2; fi
rev=$1
if ! [[ "$rev" =~ ^[0-9a-f]{40}$ ]]; then echo "full lowercase commit SHA required" >&2; exit 2; fi
WT=/home/hybr1d/th/work/sui-restore/sui-bump-afb
ART=/home/hybr1d/th/work/sui-restore/artifacts
LOGS=/home/hybr1d/th/logs
SHORT=${rev:0:8}
if [ ! -e "$WT/.git" ]; then echo "missing prepared branch worktree $WT" >&2; exit 1; fi
pinned=$(sed -n 's/^tidehunter = { git = "[^"]*", rev = "\([0-9a-f]\{40\}\)".*/\1/p' "$WT/crates/typed-store/Cargo.toml")
if [ "$pinned" != "$rev" ]; then echo "Sui branch pins $pinned, expected $rev" >&2; exit 1; fi
if [ -n "$(git -C "$WT" status --porcelain)" ]; then echo "$WT is dirty" >&2; exit 1; fi
SUI_COMMIT=$(git -C "$WT" rev-parse HEAD)
mkdir -p "$ART" "$LOGS"

build_host() {
  local kind=$1 feat=$2
  /home/hybr1d/th/run-slot.sh bash -c "
    set -o pipefail
    cd '$WT'
    unset CARGO_NET_OFFLINE SUI_SHARDED_WAL_CONFIG SUI_SHARDED_WAL_ROOT
    export USE_TIDEHUNTER=1 CXXFLAGS='-include cstdint' GIT_REVISION='$SUI_COMMIT' GIT_FULL_SHA_REVISION='$SUI_COMMIT'
    export CARGO_TARGET_DIR=/home/hybr1d/th/target/sui-pr16-target CARGO_BUILD_JOBS=16 CARGO_INCREMENTAL=0 TMPDIR=/home/hybr1d/th/tmp
    nice -n 19 cargo build --release --locked -p sui-tool --features $feat 2>&1 | tee '$LOGS/next-$SHORT-host-$kind-build.log'
  "
  cp /home/hybr1d/th/target/sui-pr16-target/release/sui-tool "$ART/sui-tool-$SHORT-$kind-host"
  chmod 755 "$ART/sui-tool-$SHORT-$kind-host"
}

build_rocky() {
  local kind=$1 feat=$2
  /home/hybr1d/th/run-slot.sh docker run --rm --name tidehunter-sui-tool-next-$SHORT-rocky-$kind \
    --memory=16g --memory-swap=16g --cpuset-cpus=0-4,6-12,16-20,22-28 --cpu-shares=2 --device-read-bps /dev/nvme0n1:100mb --device-write-bps /dev/nvme0n1:100mb \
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
}

build_host native typed-store/tidehunter
build_host sharded sharded-wal
build_rocky native typed-store/tidehunter
build_rocky sharded sharded-wal
sha256sum "$ART/sui-tool-$SHORT-native-host" "$ART/sui-tool-$SHORT-native-rocky" \
  "$ART/sui-tool-$SHORT-sharded-host" "$ART/sui-tool-$SHORT-sharded-rocky" \
  | tee "$ART/sui-tool-$SHORT.sha256"
echo "BUILT_SUI_TOOLS $SHORT"
