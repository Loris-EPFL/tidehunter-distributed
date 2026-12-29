#!/bin/bash
# desktop wrapper (run it through ~/th/run-slot.sh): one heavy job, 24 GB cap,
# killed first under memory pressure
# usage: desktop-step1.sh ["step ..."]
STEPS=${1:-"crud kill-app kill-owner relocate"}
W=/var/lib/th-reh/ext4/lmcache-lab
R=$(cd "$(dirname "$0")" && pwd)
BIN=$HOME/th/target/LmCache/release/th-lmcache-lab
avail=$(awk '/MemAvailable/{print int($2/1048576)}' /proc/meminfo)
[ "$avail" -ge 32 ] || { echo "only $avail GB available, need 32"; exit 9; }
docker run --rm --name th-lmcache --privileged --pid=host --cgroup-parent th-lab.slice --memory 24g --memory-swap 24g \
  --oom-score-adj 1000 tidehunter-rehearsal:latest nsenter -t 1 -m -u -i -n -p -- \
  sh -c "rm -rf $W && env STEPS='$STEPS' timeout -s INT 1800 bash $R/run-step1.sh $BIN $W"
