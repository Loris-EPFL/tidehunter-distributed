#!/bin/bash
# Repeat the first application kill until the application burns cores and the
# stacks are taken, for at most 2 h. One slot ticket per round of three cases,
# and none while another job waits for the slot or cargo runs.
# usage: restart_gap_loop.sh <package 8 hex>
H=$HOME/th/src/RestartGap; end=$(($(date +%s) + 7200)); round=0; baseline=baseline
while [ $(date +%s) -lt $end ]; do
  while [ -n "$(ls ~/th/locks/queue 2>/dev/null)" ] || pgrep -x cargo >/dev/null; do
    [ $(date +%s) -lt $end ] || { echo "time is up, no catch"; exit 0; }
    sleep 30
  done
  round=$((round + 1)); echo "round $round $(date +%T)"
  RSGAP_BASELINE=$baseline ~/th/run-slot.sh bash $H/experiments/kv-comparison/restart_gap.sh $1 stall
  baseline=
  E=$(ls -td $HOME/th/evidence/restartgap-stall-* | head -1)
  if ls $E/stall/profile-[0-9]*-0.txt >/dev/null 2>&1; then echo "CAUGHT $E"; exit 0; fi
  # The round's data is large and shows nothing.
  rm -rf $E/losses
done
echo "time is up, no catch"
