#!/bin/bash
# A Walrus node's store against three storage processes over kernel NVMe/TCP on
# 127.0.0.1: write, restart the node and the storage processes, kill one
# storage process, kill the node, reclaim; every byte compared. No speeds.
#
# usage (root in the host namespaces, nvmet-tcp):
#   run.sh <walrus-store-lab> <tidehunter-storage-node> <work dir on an SSD> [step ...]
# steps: restart kill-owner kill-node reclaim (default), walrus (WALRUS_BIN)
# Only objects of this run are touched: its directory, its processes and the
# NVMe controllers that carry one of its host NQNs. Storage processes are
# stopped one at a time (two concurrent nvmet teardowns can corrupt the
# kernel's port list).
set -u
BIN=$1
NODE=$2
WORK=$3
shift 3
STEPS=${*:-"restart kill-owner kill-node reclaim"}
PORT=${PORT:-47400}
CASE=
OWNER_PID=()
WRITER=

log () { echo "== $(date +%T) $*"; }

start_owner () { # <owner>
  local p=$1 started
  mkdir -p -m 700 "$CASE/nodes/n$p"
  started=$(grep -c 'listening on' "$CASE/owner-$p.log" 2>/dev/null)
  "$NODE" "$CASE/node-$p.yaml" >>"$CASE/owner-$p.log" 2>&1 &
  OWNER_PID[p]=$!
  for _ in $(seq 600); do
    [ "$(grep -c 'listening on' "$CASE/owner-$p.log")" -gt "${started:-0}" ] && return 0
    kill -0 "${OWNER_PID[p]}" 2>/dev/null || break
    sleep 0.1
  done
  log "owner $p did not become ready"; tail -5 "$CASE/owner-$p.log"; return 1
}

stop_owner () { # <owner>
  local p=$1 pid=${OWNER_PID[$1]:-}
  [ -n "$pid" ] || return 0
  kill -TERM "$pid"
  for _ in $(seq 1200); do
    kill -0 "$pid" 2>/dev/null || break
    sleep 0.1
  done
  if kill -0 "$pid" 2>/dev/null; then
    log "owner $p did not stop in 120 s, stacks:"; cat /proc/"$pid"/task/*/stack 2>/dev/null | head -60
    kill -9 "$pid"
  fi
  wait "$pid" 2>/dev/null
  log "owner $p stopped rc=$?"
  unset "OWNER_PID[p]"
}

kill_owner () { # <owner>
  kill -9 "${OWNER_PID[$1]}"
  wait "${OWNER_PID[$1]}" 2>/dev/null
  unset "OWNER_PID[$1]"
}

controllers () { # controllers of this case
  local c nqn
  [ -f "$CASE/store.json" ] || return 0
  for nqn in $(grep -oE 'nqn\.2014-08\.org\.nvmexpress:uuid:[0-9a-f-]+' "$CASE/store.json" | sort -u); do
    for c in /sys/class/nvme/nvme*; do
      [ "$(cat "$c/transport" 2>/dev/null)" = tcp ] || continue
      [ "$(cat "$c/hostnqn" 2>/dev/null)" = "$nqn" ] && echo "${c##*/}"
    done
  done
}

new_case () { # <name> <full|small>
  CASE=$WORK/$1
  rm -rf "$CASE" # a repeated step
  "$BIN" prepare "$CASE" "$2" tcp "$CASE/nodes" \
    127.0.0.1:"$PORT" 127.0.0.1:"$((PORT + 1))" 127.0.0.1:"$((PORT + 2))" || return 1
  local p
  for p in 0 1 2; do start_owner "$p" || return 1; done
}

end_case () {
  local p c
  [ -n "$CASE" ] || return 0
  [ -n "$WRITER" ] && kill -9 "$WRITER" 2>/dev/null
  WRITER=
  for p in 0 1 2; do stop_owner "$p"; done
  for c in $(controllers); do echo 1 >"/sys/class/nvme/$c/delete_controller"; done
  log "case ended, controllers left=[$(controllers | tr '\n' ' ')]"
  CASE=
}

run () { # <label> <command...>: the program, its output, its exit code
  local label=$1
  shift
  "$BIN" "$@" >"$CASE/$label.log" 2>&1
  local rc=$?
  grep -E '=ok|^check-acks|^reclaim|^Error' "$CASE/$label.log" | cut -c1-300
  [ $rc = 0 ] || { log "$label failed rc=$rc"; tail -5 "$CASE/$label.log" | cut -c1-300; }
  return $rc
}

start_writer () { # until it has confirmed 60 blobs
  "$BIN" writer "$CASE" "$CASE/acks" >"$CASE/writer.log" 2>&1 &
  WRITER=$!
  for _ in $(seq 6000); do
    [ "$(grep -c '^A ' "$CASE/acks" 2>/dev/null)" -ge 60 ] 2>/dev/null && return 0
    kill -0 "$WRITER" 2>/dev/null || break
    sleep 0.05
  done
  log "writer ended early"; tail -5 "$CASE/writer.log" | cut -c1-300; return 1
}

step () {
  case $1 in
    restart)
      new_case restart full || return 1
      run write write "$CASE" || return 1
      # A new process is a restarted node.
      run node-restart verify "$CASE" || return 1
      for p in 0 1 2; do stop_owner "$p"; start_owner "$p" || return 1; done
      run storage-restart verify "$CASE" || return 1
      kill_owner 1; start_owner 1 || return 1
      run storage-killed verify "$CASE" ;;
    kill-owner)
      new_case kill-owner full || return 1
      run write write "$CASE" || return 1
      start_writer || return 1
      log "kill -9 storage process 1 after $(grep -c '^A ' "$CASE/acks") confirmed blobs"
      kill_owner 1
      wait "$WRITER"; log "writer ended rc=$? (a failed write is expected)"
      WRITER=
      grep -E '^Error' "$CASE/writer.log" | cut -c1-300
      start_owner 1 || return 1
      run check check-acks "$CASE" "$CASE/acks" ;;
    kill-node)
      new_case kill-node full || return 1
      run write write "$CASE" || return 1
      start_writer || return 1
      log "kill -9 node after $(grep -c '^A ' "$CASE/acks") confirmed blobs"
      kill -9 "$WRITER"; wait "$WRITER" 2>/dev/null
      WRITER=
      run check check-acks "$CASE" "$CASE/acks" ;;
    reclaim)
      new_case reclaim small || return 1
      run reclaim reclaim "$CASE" ;;
    walrus)
      # Walrus's own storage tests on these servers. WALRUS_BIN is the lib test
      # binary of walrus-service built with --features tidehunter-test.
      new_case walrus full || return 1
      mkdir -p "$CASE/tmp"
      WALRUS_TEST_TIDEHUNTER=$CASE/store.json TMPDIR=$CASE/tmp "$WALRUS_BIN" --exact --test-threads=1 \
        node::storage::tests::slivers_and_metadata_survive_a_reopen \
        node::storage::tests::can_reopen_storage_with_shards_and_access_data \
        node::storage::tests::stores_and_deletes_metadata >"$CASE/walrus.log" 2>&1
      local rc=$?
      grep -E '^test |^test result|panicked' "$CASE/walrus.log" | cut -c1-300
      return $rc ;;
    *) log "unknown step $1"; return 1 ;;
  esac
}

report () {
  end_case
  echo "left subsystems=$(ls /sys/kernel/config/nvmet/subsystems | wc -l) ports=$(ls /sys/kernel/config/nvmet/ports | wc -l)"
  echo "kernel_errors=$(dmesg | grep -cE 'Bad page|BUG:|Oops|general protection')"
}

ulimit -n 65536
mkdir -p "$WORK" || exit 1
trap report EXIT
FAILED=
for s in $STEPS; do
  log "step $s"
  step "$s" || FAILED="$FAILED $s"
  end_case
done
log "done failed=[$FAILED ]"
[ -z "$FAILED" ]
