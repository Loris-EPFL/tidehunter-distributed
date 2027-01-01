#!/bin/bash
# Desktop wrapper of compare.sh (run it through the measurement slot): builds
# walrus-store-lab, then runs the arms as root in the host namespaces under a
# memory cap, killed first under memory pressure.
# usage: WALRUS_BIN=<test binary> [NOBUILD=1 MEMORY=6g EPOCHS=.. BLOBS=..
#        TUNED_INTERVAL=.. TUNED_PERCENT=..] desktop-compare.sh <tag> <arm>...
set -u
R=$(cd "$(dirname "$0")" && pwd)
TAG=$1
shift
OUT=$HOME/th/walrus-cmp/results/$TAG
# Root-owned all the way up: the storage process refuses other paths.
IMAGES=/var/lib/walrus-cmp
T=$HOME/th/target/WalrusBackend
MEMORY=${MEMORY:-6g}
free=$(df -BG --output=avail / | tail -1 | tr -dc 0-9)
[ "$free" -ge $((${IMAGE_GIB:-120} + 120)) ] || { echo "only $free GiB free on /"; exit 9; }
# Other jobs run on this desktop: wait for the room, at most 2 hours.
for _ in $(seq 240); do
  avail=$(awk '/MemAvailable/{print int($2/1048576)}' /proc/meminfo)
  [ "$avail" -ge 32 ] && break
  sleep 30
done
[ "$avail" -ge 32 ] || { echo "only $avail GB available, need 32"; exit 9; }
# NOBUILD=1 uses the program built before; the desktop's cargo builds only in
# the build slot.
[ "${NOBUILD:-0}" = 1 ] ||
  (cd "$R/.." && CARGO_TARGET_DIR=$T cargo +1.90 build -q --locked --release -p walrus-store --features lab --bin walrus-store-lab) ||
  exit 1
mkdir -p "$OUT"
docker run --rm --name th-walrus-cmp --privileged --pid=host --cgroup-parent th-lab.slice \
  --memory "$MEMORY" --memory-swap "$MEMORY" --oom-score-adj 1000 tidehunter-rehearsal:latest \
  nsenter -t 1 -m -u -i -n -p -- sh -c \
  "MEMORY_CAP=$MEMORY EPOCHS='${EPOCHS:-24}' BLOBS='${BLOBS:-24000}' IMAGE_GIB='${IMAGE_GIB:-120}' TUNED_INTERVAL='${TUNED_INTERVAL:-10}' TUNED_PERCENT='${TUNED_PERCENT:-10}' timeout -s INT 28800 bash $R/compare.sh '$WALRUS_BIN' $T/release/walrus-store-lab $IMAGES $OUT $*"
