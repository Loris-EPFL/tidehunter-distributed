#!/bin/bash
# Large values on the distributed engine over real nvmet TCP on 127.0.0.1:
# three storage processes and one application, every byte compared.
#
# usage (root, host namespaces): run-step1.sh <lab binary> <work dir>
# STEPS="crud kill-app kill-owner relocate" (default), or repeats
# kill-app-busy-<n> and kill-owner-busy-<n>.
set -u
BIN=$1
WORK=$2
PORT=${PORT:-47310}
# shellcheck source=common.sh
. "$(dirname "$0")/common.sh"

cleanup () {
  local p
  [ -n "${WRITER:-}" ] && kill -9 "$WRITER" 2>/dev/null
  for p in $(controllers); do echo 1 >"/sys/class/nvme/$p/delete_controller"; done
  for p in 0 1 2; do stop_owner "$p"; done
  lab_report
}

wait_line () { # <pattern> <count> <file>: until the writer logged it or ended
  for _ in $(seq 6000); do
    [ "$(grep -c "$1" "$3")" -ge "$2" ] && return 0
    kill -0 "$WRITER" 2>/dev/null || return 1
    sleep 0.05
  done
  return 1
}

# Kill <victim> ("app" or an owner number) while four writers are busy
# (mode busy, after <acks> acknowledgements) or while the application is idle
# with the database open (mode idle, after <acks> batches, all acknowledged).
kill_case () { # <name> <victim> <busy|idle> <acks>
  local name=$1 victim=$2 mode=$3 acks=$4 acklog=$WORK/$1.acks
  new_case "$name" || return 1
  : >"$acklog"
  if [ "$mode" = idle ]; then
    "$BIN" writer "$CASE" "$acklog" "$acks" hold >"$WORK/$name-writer.log" 2>&1 &
    WRITER=$!
    wait_line '^D' 1 "$acklog" || { log "writer did not finish"; return 1; }
  else
    "$BIN" writer "$CASE" "$acklog" 400 >"$WORK/$name-writer.log" 2>&1 &
    WRITER=$!
    wait_line '^A ' "$acks" "$acklog" || { log "writer ended early"; return 1; }
  fi
  if [ "$victim" = app ]; then
    log "kill -9 application ($mode) after $(grep -c '^A ' "$acklog") acks"
    kill -9 "$WRITER"; wait "$WRITER" 2>/dev/null
  else
    log "kill -9 owner $victim ($mode) after $(grep -c '^A ' "$acklog") acks"
    kill -9 "${OWNER_PID[$victim]}"; wait "${OWNER_PID[$victim]}" 2>/dev/null; unset "OWNER_PID[$victim]"
    if [ "$mode" = idle ]; then
      # The next write of the running application must fail visibly or work.
      wait_line '^H' 1 "$acklog"
      grep write_after_hold "$WORK/$name-writer.log" | cut -c1-400
      kill -9 "$WRITER"; wait "$WRITER" 2>/dev/null
    else
      wait "$WRITER"; log "writer rc=$?"
    fi
    start_owner "$victim" || return 1
  fi
  WRITER=
  echo "acks=$(grep -c '^A ' "$acklog") started=$(grep -c '^S ' "$acklog") errors=$(grep -c '^E ' "$acklog")"
  grep -E 'failed|close_after' "$WORK/$name-writer.log" | cut -c1-400 | head -8
  "$BIN" verify "$CASE" "$acklog" 2>&1 | tee "$WORK/$name-verify.log"
  local rc=${PIPESTATUS[0]}
  log "$name verify rc=$rc"
  owner_memory "$name"
  end_case
  return "$rc"
}

trap cleanup EXIT
STEPS=${STEPS:-"crud kill-app kill-owner relocate"}
FAILED=
for step in $STEPS; do
  log "step $step"
  case $step in
    kill-app-busy-*) kill_case "$step" app busy 60 || FAILED="$FAILED $step" ;;
    kill-owner-busy-*) kill_case "$step" 1 busy 60 || FAILED="$FAILED $step" ;;
    crud)
      new_case crud || exit 1
      "$BIN" crud "$CASE" 2>&1 | tee "$WORK/crud.log"; [ "${PIPESTATUS[0]}" = 0 ] || FAILED="$FAILED crud"
      owner_memory crud
      # All storage processes restarted one at a time, then the same data again.
      for p in 0 1 2; do stop_owner "$p"; start_owner "$p" || exit 1; done
      "$BIN" reread "$CASE" 2>&1 | tee "$WORK/reread.log"; [ "${PIPESTATUS[0]}" = 0 ] || FAILED="$FAILED reread"
      # One storage process killed while idle.
      kill -9 "${OWNER_PID[1]}"; wait "${OWNER_PID[1]}" 2>/dev/null; unset "OWNER_PID[1]"; start_owner 1 || exit 1
      "$BIN" reread "$CASE" 2>&1 | tee "$WORK/reread-killed.log"; [ "${PIPESTATUS[0]}" = 0 ] || FAILED="$FAILED reread-killed"
      end_case ;;
    kill-app)
      kill_case kill-app app busy 60 || FAILED="$FAILED kill-app"
      kill_case kill-app-idle app idle 20 || FAILED="$FAILED kill-app-idle" ;;
    kill-owner)
      kill_case kill-owner 1 busy 60 || FAILED="$FAILED kill-owner"
      kill_case kill-owner-idle 1 idle 20 || FAILED="$FAILED kill-owner-idle" ;;
    relocate)
      new_case relocate || exit 1
      "$BIN" relocate "$CASE" 2>&1 | tee "$WORK/relocate.log"; [ "${PIPESTATUS[0]}" = 0 ] || FAILED="$FAILED relocate"
      owner_memory relocate
      end_case ;;
  esac
done
log "step1 done failed=[$FAILED ]"
