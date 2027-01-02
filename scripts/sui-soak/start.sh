#!/usr/bin/env bash
# usage: start.sh [--check]
# One command: checks, configs, storage nodes, the formal snapshot restore on a
# fresh directory, the node and the watcher. --check only runs the checks.
source "$(dirname "$0")/common.sh"

check() {
  local bad=0 fail
  fail() { event "NOT MET: $*"; bad=1; }

  for file in sui-node sui-tool arm/tidehunter-storage-node MANIFEST; do
    [ -f "$BIN/$file" ] || fail "missing $BIN/$file"
  done
  [ -f "$BIN/MANIFEST" ] && { (cd "$BIN" && sha256sum --quiet -c MANIFEST) || fail "binaries differ from MANIFEST"; }
  [ -f "$GENESIS" ] || fail "missing genesis blob $GENESIS"

  local protocol
  protocol=$(curl -sS -m 30 -H 'content-type: application/json' \
    -d '{"query":"{ protocolConfigs { protocolVersion } }"}' "$PUBLIC_GRAPHQL" |
    grep -oE '"protocolVersion":[0-9]+' | grep -oE '[0-9]+$') || protocol=
  if [ -z "$protocol" ]; then fail "no protocol version from $PUBLIC_GRAPHQL"
  elif [ "$protocol" -gt "$SUI_MAX_PROTOCOL" ]; then
    fail "$NETWORK runs protocol $protocol, the build supports $SUI_MAX_PROTOCOL"
  fi

  local free need
  mkdir -p "$DB"
  free=$(df -B1G --output=avail "$DB" | tail -1)
  need=$((DESKTOP_FLOOR_GIB + STOP_MARGIN_GB))
  [ -f "$DB/restored" ] || need=$((need + DB_NEED_GB))
  [ "$free" -ge "$need" ] || fail "$DB has $free GiB free, needs $need"

  local available
  available=$(awk '/MemAvailable/ {print int($2 / 1048576)}' /proc/meminfo)
  need=${NODE_MEMORY%g}
  [ -f "$DB/restored" ] || need=${RESTORE_MEMORY%g}
  [ "$available" -ge $((need + MEM_FLOOR_GIB)) ] ||
    fail "$available GiB of memory available, needs $((need + MEM_FLOOR_GIB))"

  docker image inspect "$NODE_IMAGE" >/dev/null 2>&1 || fail "no image $NODE_IMAGE"
  [ -e /dev/nvme-fabrics ] || fail "no /dev/nvme-fabrics (modprobe nvme-$TRANSPORT)"
  if running "$NODE_BOX"; then fail "$NODE_BOX runs already"; fi
  if ss -Hlun 'sport = :8084' | grep -q .; then fail "UDP port 8084 is taken"; fi

  local host address
  while read -r host address; do
    on "$host" true </dev/null || { fail "no ssh to $host"; continue; }
    on "$host" "docker image inspect $STORAGE_IMAGE >/dev/null" </dev/null || fail "$host: no image $STORAGE_IMAGE"
    on "$host" "ip -o -4 addr show | grep -q ' $address/'" </dev/null || fail "$host: no address $address"
    on "$host" "test -d /sys/kernel/config/nvmet" </dev/null || fail "$host: nvmet is not loaded"
    free=$(on "$host" "mkdir -p $STORE_DIR && df -B1 --output=avail $STORE_DIR | tail -1" </dev/null)
    need=$((SPARK_FLOOR_GB + STOP_MARGIN_GB))
    [ -f "$DB/restored" ] || need=$((need + STORE_NEED_GB))
    [ $((free / 1000000000)) -ge "$need" ] || fail "$host has $((free / 1000000000)) GB free, needs $need"
  done < <(servers)
  return $bad
}

check || die "not everything is met; nothing was started"
[ "${1:-}" != --check ] || { event "all conditions met"; exit 0; }

python3 "$HERE/render.py" "$OUT/conf"
{ echo "sui $SUI_REV"; echo "engine $ENGINE_REV"; cat "$BIN/MANIFEST"; } >"$OUT/build.txt"

fresh=
[ -f "$DB/restored" ] || fresh=1
if [ -n "$fresh" ]; then
  [ -z "$(ls -A "$DB/live" 2>/dev/null)" ] || die "$DB/live is not empty but was never restored; move it away"
  # A fresh coordinator directory needs empty storage roots.
  while read -r host address; do
    left=$(on "$host" "docker run --rm -v \$HOME/$STORE_DIR:/lab $STORAGE_IMAGE sh -c 'ls -A /lab/node/soak 2>/dev/null || true'" </dev/null)
    [ -z "$left" ] || die "$host:$STORE_DIR/node/soak is not empty; move it away (it belongs to another database)"
  done < <(servers)
fi

while read -r host address; do
  start_storage "$host" "$address" </dev/null
done < <(servers)

if [ -n "$fresh" ]; then
  mkdir -p "$DB/live"
  event "restoring the newest formal snapshot of $NETWORK (about 150 GB of download)"
  # shellcheck disable=SC2046
  host_run --rm --name sui-soak-restore --memory "$RESTORE_MEMORY" --memory-swap "$RESTORE_MEMORY" \
    $(node_env) -- "$BIN/sui-tool" download-formal-snapshot --latest --network "$NETWORK" \
    --genesis "$GENESIS" --path "$DB" --no-sign-request --num-parallel-downloads 50 \
    2>&1 | tee "$OUT/restore.log"
  date -Is >"$DB/restored"
  event "restore finished"
fi

start_node
rm -f "$OUT/fault" "$OUT/fault-end"
setsid nohup python3 "$HERE/watch.py" >>"$OUT/watch.log" 2>&1 </dev/null &
echo $! >"$OUT/watch.pid"
event "watcher started (pid $!); status: $HERE/status.sh"
