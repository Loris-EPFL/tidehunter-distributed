# Shared by the lab scripts: storage processes of one case on 127.0.0.1 and
# their teardown. Sourced, not run. Needs root in the host namespaces and BIN
# (the lab program), WORK and PORT.
#
# Only objects of this run are touched: its directory, its processes and the
# NVMe controllers that carry one of its host NQNs. Owners are stopped one at a
# time (two concurrent nvmet teardowns can corrupt the kernel's port list).

CASE=$WORK/case
OWNER_PID=()

log () { echo "== $(date +%T) $*"; }

start_owner () { # <owner>
  local p=$1 dir=$CASE/node-$1
  rm -f "$dir/ready" "$dir/stop"
  "$BIN" --experimental-storage-node "$dir/launch.yaml" >>"$WORK/owner-$p.log" 2>&1 &
  OWNER_PID[$p]=$!
  for _ in $(seq 600); do
    [ -f "$dir/ready" ] && return 0
    kill -0 "${OWNER_PID[$p]}" 2>/dev/null || break
    sleep 0.1
  done
  log "owner $p did not become ready"; tail -5 "$WORK/owner-$p.log"; return 1
}

owner_memory () { # <label>
  local p
  for p in "${!OWNER_PID[@]}"; do
    echo "owner=$p label=$1 $(grep -E '^Vm(HWM|RSS)' "/proc/${OWNER_PID[$p]}/status" 2>/dev/null | tr -s ' \t' ' ' | tr '\n' ' ')"
  done
}

stop_owner () { # <owner>
  local p=$1 pid=${OWNER_PID[$1]:-}
  [ -n "$pid" ] || return 0
  touch "$CASE/node-$p/stop"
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
  unset "OWNER_PID[$p]"
}

controllers () { # controllers of this case: "nvmeN"
  local c nqn
  [ -f "$CASE/remote.yaml" ] || return 0
  for nqn in $(grep -oE 'nqn\.2014-08\.org\.nvmexpress:uuid:[0-9a-f-]+' "$CASE/remote.yaml" | sort -u); do
    for c in /sys/class/nvme/nvme*; do
      [ "$(cat "$c/transport" 2>/dev/null)" = tcp ] || continue
      [ "$(cat "$c/hostnqn" 2>/dev/null)" = "$nqn" ] && echo "${c##*/}"
    done
  done
}

new_case () { # <name>: fresh directory and configuration, owners started
  CASE=$WORK/$1
  "$BIN" prepare "$CASE" "$PORT" || return 1
  local p
  for p in 0 1 2; do start_owner "$p" || return 1; done
}

end_case () {
  local p c
  for p in 0 1 2; do stop_owner "$p"; done
  for c in $(controllers); do echo 1 >"/sys/class/nvme/$c/delete_controller"; done
}

lab_report () { # after the last teardown
  echo "left controllers=[$(controllers | tr '\n' ' ')] subsystems=$(ls /sys/kernel/config/nvmet/subsystems | wc -l) ports=$(ls /sys/kernel/config/nvmet/ports | wc -l)"
  echo "kernel_errors=$(dmesg | grep -cE 'Bad page|BUG:|Oops|general protection')"
  local procs
  procs=$(find /sys/fs/cgroup -name cgroup.procs -exec grep -lx "$$" {} + 2>/dev/null | head -1)
  [ -n "$procs" ] && echo "cgroup_memory_peak=$(cat "${procs%/*}/memory.peak")"
}

# Archived WAL files and the new files of three owners (the engine warns below
# about 3100).
ulimit -n 65536
mkdir -p "$WORK" || exit 1
