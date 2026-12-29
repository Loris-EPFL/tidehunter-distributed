#!/bin/bash
# Runs compare.sh's arms one after the other on the desktop, each through the
# measurement slot, with a gap in which other queued jobs take the slot first.
# usage: WALRUS_BIN=<test binary> desktop-arms.sh <tag> <arm>...
# walrus-store-lab must be built. Start it with nohup; it prints
# ARM-DONE <arm> rc=<code> after each arm. EPOCHS, BLOBS, MEMORY and IMAGE_GIB
# pass through to desktop-compare.sh.
set -u
R=$(cd "$(dirname "$0")" && pwd)
SLOTS=${SLOTS:-/home/hybr1d/Desktop/PDM/TideHunter/scratch/Wave3/gate/desktop-2026-12-06-d9630726/reg-gate-r3/with_slots_4h.sh}
TAG=$1
shift
for arm in "$@"; do
  while :; do
    NOBUILD=1 bash "$SLOTS" bash "$R/desktop-compare.sh" "$TAG" "$arm"
    rc=$?
    [ "$rc" != 75 ] && break # 75: other jobs held the slot for 4 hours
  done
  echo "ARM-DONE $arm rc=$rc $(date +%T)"
  sleep "${GAP:-120}"
done
echo ARMS-FINISHED
