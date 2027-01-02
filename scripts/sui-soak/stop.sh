#!/usr/bin/env bash
# Stops the watcher, the node (SIGTERM, up to 10 minutes) and the storage nodes.
# Keeps every log and all data; nothing is deleted.
source "$(dirname "$0")/common.sh"

if [ -z "${SOAK_FROM_WATCHER:-}" ] && [ -f "$OUT/watch.pid" ]; then
  kill "$(cat "$OUT/watch.pid")" 2>/dev/null || true
  rm -f "$OUT/watch.pid"
fi
docker rm -f sui-soak-restore >/dev/null 2>&1 || true
if running "$NODE_BOX"; then
  event "stopping the node"
  docker stop -t 600 "$NODE_BOX" >/dev/null
fi
save_node_log
while read -r host address; do
  # SIGTERM removes the targets before the process exits.
  on "$host" "docker stop -t 120 $STORE_BOX >/dev/null 2>&1; docker logs $STORE_BOX 2>&1" \
    >"$OUT/storage-$host-stop.log" </dev/null || event "WARN: could not stop storage on $host"
done < <(servers)
event "stopped"
