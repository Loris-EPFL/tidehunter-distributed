#!/bin/bash
# desktop wrapper (run it through ~/th/run-slot.sh): builds the extension and
# runs run-step2.sh. Storage processes capped at 8 GB, LMCache at 12 GB.
# usage: desktop-step2.sh ["check bench"]
PARTS=${1:-"check bench"}
W=/var/lib/th-reh/ext4/lmcache-step2
R=$(cd "$(dirname "$0")" && pwd)
T=$HOME/th/target/LmCache
avail=$(awk '/MemAvailable/{print int($2/1048576)}' /proc/meminfo)
[ "$avail" -ge 32 ] || { echo "only $avail GB available, need 32"; exit 9; }
(cd "$R/.." && CARGO_TARGET_DIR=$T cargo build --release --features python,lab 2>&1 | grep -E '^(error|warning)|-->|Finished') || exit 1
mkdir -p "$T/py" && cp "$T/release/libtidehunter_lmcache.so" "$T/py/tidehunter_lmcache.abi3.so" || exit 1
docker run --rm --name th-lmcache --privileged --pid=host --cgroup-parent th-lab.slice --memory 8g --memory-swap 8g \
  --oom-score-adj 1000 tidehunter-rehearsal:latest nsenter -t 1 -m -u -i -n -p -- \
  sh -c "rm -rf $W && env PARTS='$PARTS' timeout -s INT 2400 bash $R/run-step2.sh $T/release/th-lmcache-lab $W $T/py $HOME/th/lmcache-venv"
