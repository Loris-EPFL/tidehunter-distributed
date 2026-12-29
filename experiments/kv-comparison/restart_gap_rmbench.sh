#!/bin/bash
# Run restart_gap_rmbench.py in a privileged container on the desktop.
# usage: restart_gap_rmbench.sh <spec>...   (see the .py)
set -euo pipefail
H=$HOME/th/src/RestartGap/experiments/kv-comparison
E=$HOME/th/evidence/restartgap-rmbench-$(date +%d%H%M); mkdir -p $E
docker run --rm --name rsgap-rmbench --privileged --network host --pid host --memory 4g --memory-swap 4g \
  --oom-score-adj 1000 -v /sys/kernel/config:/sys/kernel/config -v /sys:/sys -v /dev:/dev -v /run/udev:/run/udev:ro \
  -v $H:/bench:ro -v /var/lib/th-reh/ext4:/data --entrypoint sh tidehunter-rehearsal:latest -c \
  'mkdir -p /data/rsgap-rm && truncate -s 8M /data/rsgap-rm/backing &&
   python3 -u /bench/restart_gap_rmbench.py /var/lib/th-reh/ext4/rsgap-rm/backing "$@"; rc=$?; rm -rf /data/rsgap-rm; exit $rc' \
  sh "$@" 2>&1 | tee $E/rmbench.log
journalctl -k --since '-30 min' --no-pager | grep -cE 'Bad page|BUG:|Oops|general protection' || true
