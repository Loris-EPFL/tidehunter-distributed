# Sourced by start.sh, stop.sh, status.sh and kill-test.sh.
set -euo pipefail

HERE=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
set -a
# shellcheck source=soak.env
source "${SOAK_ENV:-$HERE/soak.env}"
set +a

NODE_BOX=sui-soak-node
STORE_BOX=sui-soak-storage
mkdir -p "$OUT"

event() { echo "$(date -Is) $*" | tee -a "$OUT/events.log" >&2; }
die() { event "ERROR: $*"; exit 1; }

on() { local host=$1; shift; ssh -o BatchMode=yes -o ConnectTimeout=10 "$host" "$@"; }

# Lines "<ssh name> <data address>".
servers() { local item; for item in $STORAGE; do echo "${item%=*} ${item#*=}"; done; }

running() { [ "$(docker inspect -f '{{.State.Running}}' "$1" 2>/dev/null)" = true ]; }

# A root process on this host, in the host's mount and network namespaces, with
# the memory limit of a container: host_run <docker options...> -- <command...>
host_run() {
  local options=()
  while [ "$1" != -- ]; do options+=("$1"); shift; done
  shift
  docker run "${options[@]}" --privileged --pid=host --network=host --cgroupns=host \
    --ulimit nofile=1048576 --ulimit memlock=-1 --entrypoint nsenter "$NODE_IMAGE" \
    --target 1 --mount --root --wd -- "$@"
}

node_env() {
  echo --env "SUI_SHARDED_WAL_CONFIG=$OUT/conf/sharded-wal.json" \
    --env "RUST_LOG=warn,sui_core::authority=info" --env RUST_BACKTRACE=1
}

start_node() {
  docker rm -f "$NODE_BOX" >/dev/null 2>&1 || true
  # shellcheck disable=SC2046
  host_run -d --name "$NODE_BOX" --memory "$NODE_MEMORY" --memory-swap "$NODE_MEMORY" \
    $(node_env) -- "$BIN/sui-node" --config-path "$OUT/conf/node.yaml" >/dev/null
  event "node started"
}

# Keeps the logs of the node before its container is removed or started again.
save_node_log() {
  docker inspect "$NODE_BOX" >/dev/null 2>&1 || return 0
  docker logs "$NODE_BOX" >"$OUT/node-$(date +%Y%m%d-%H%M%S).log" 2>&1 || true
}

start_storage() { # <ssh name> <data address>
  local host=$1 home
  home="\$HOME/$STORE_DIR"
  on "$host" "mkdir -p $home/node $home/bin"
  scp -q "$BIN/arm/tidehunter-storage-node" "$host:$STORE_DIR/bin/"
  scp -q "$OUT/conf/storage-$host.yaml" "$host:$STORE_DIR/node.yaml"
  # The node refuses a root below a directory that root does not own.
  on "$host" "docker rm -f $STORE_BOX >/dev/null 2>&1; docker run -d --name $STORE_BOX \
    --memory $STORAGE_MEMORY --memory-swap $STORAGE_MEMORY --network host --privileged \
    --device /dev/infiniband --cap-add IPC_LOCK --ulimit memlock=-1 --ulimit nofile=1048576 \
    -v /dev:/dev -v /sys/kernel/config:/sys/kernel/config -v /lib/modules:/lib/modules:ro \
    -v $home:/lab -v $home/node:/var/lib/th-node $STORAGE_IMAGE sh -c \
    'chown root:root /var/lib/th-node && chmod 755 /var/lib/th-node && mkdir -p -m 700 /var/lib/th-node/soak && exec nice -n 10 /lab/bin/tidehunter-storage-node /lab/node.yaml'" >/dev/null
  local tries=0
  until on "$host" "docker logs $STORE_BOX 2>&1 | grep -q 'listening on'"; do
    tries=$((tries + 1))
    [ $tries -lt 60 ] || die "storage node on $host did not start: $(on "$host" "docker logs --tail 20 $STORE_BOX 2>&1")"
    sleep 1
  done
  event "storage node on $host started"
}

# Logs, the kernel log and the stacks of the storage processes, before anything
# is restarted.
collect_evidence() {
  local dir
  dir="$OUT/evidence-$(date +%Y%m%d-%H%M%S)"
  mkdir -p "$dir"
  cp -r "$OUT/conf" "$dir/" 2>/dev/null || true
  docker inspect "$NODE_BOX" >"$dir/node-inspect.json" 2>&1 || true
  docker logs "$NODE_BOX" >"$dir/node.log" 2>&1 || true
  docker run --rm --privileged --entrypoint dmesg "$NODE_IMAGE" -T >"$dir/kernel-desktop.log" 2>&1 || true
  local host address
  while read -r host address; do
    on "$host" "docker logs $STORE_BOX 2>&1" >"$dir/storage-$host.log" 2>&1 </dev/null || true
    on "$host" "docker exec $STORE_BOX dmesg -T" >"$dir/kernel-$host.log" 2>&1 </dev/null || true
    on "$host" "docker exec $STORE_BOX sh -c 'for t in /proc/1/task/*; do echo \"== \$t \$(cat \$t/comm)\"; cat \$t/stack; done'" \
      >"$dir/stacks-$host.log" 2>&1 </dev/null || true
  done < <(servers)
  event "evidence in $dir"
}
