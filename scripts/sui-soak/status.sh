#!/usr/bin/env bash
# What runs, the newest sample and the newest alarms.
source "$(dirname "$0")/common.sh"

running "$NODE_BOX" && echo "node: running" || echo "node: NOT running"
while read -r host address; do
  state=$(on "$host" "docker inspect -f '{{.State.Status}}' $STORE_BOX" </dev/null 2>/dev/null) || state=unknown
  echo "storage $host: $state"
done < <(servers)
if [ -f "$OUT/watch.pid" ] && kill -0 "$(cat "$OUT/watch.pid")" 2>/dev/null; then
  echo "watcher: running"
else
  echo "watcher: NOT running"
fi
[ -f "$OUT/samples.jsonl" ] && tail -1 "$OUT/samples.jsonl" | python3 -m json.tool
echo "--- alarms"
[ -f "$OUT/alarms.log" ] && tail -15 "$OUT/alarms.log" || echo none
