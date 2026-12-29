#!/bin/bash
# Desktop wrapper (run it through ~/th/run-slot.sh): builds the lab program,
# then run.sh as root in the host namespaces under a 24 GB cap, killed first
# under memory pressure. usage: [WALRUS_BIN=...] desktop.sh [step ...]
set -u
R=$(cd "$(dirname "$0")" && pwd)
W=/var/lib/th-reh/ext4/walrus-lab
T=$HOME/th/target/WalrusBackend
avail=$(awk '/MemAvailable/{print int($2/1048576)}' /proc/meminfo)
[ "$avail" -ge 32 ] || { echo "only $avail GB available, need 32"; exit 9; }
(cd "$R/.." && CARGO_TARGET_DIR=$T cargo +1.90 build --locked --release -p walrus-store --features lab --bin walrus-store-lab 2>&1 | grep -E '^(error|warning: unused)|-->|Finished') || exit 1
docker run --rm --name th-walrus --privileged --pid=host --cgroup-parent th-lab.slice --memory 24g --memory-swap 24g \
  --oom-score-adj 1000 tidehunter-rehearsal:latest nsenter -t 1 -m -u -i -n -p -- \
  sh -c "rm -rf $W && WALRUS_BIN='${WALRUS_BIN:-}' timeout -s INT 1800 bash $R/run.sh $T/release/walrus-store-lab $W $*"
