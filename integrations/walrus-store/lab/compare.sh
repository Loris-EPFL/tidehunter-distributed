#!/bin/bash
# One Walrus storage node's slivers and metadata on RocksDB or TideHunter, with
# Walrus's own storage code (walrus-compare.patch): bytes written to the disk
# and space used, every value checked, after a kill -9. One arm after the other,
# each on a new ext4 on a new, preallocated loop image with direct I/O.
#
# usage (root in the host namespaces, nvmet-tcp):
#   compare.sh <walrus-service test binary> <walrus-store-lab> <image dir> <out dir> <arm>...
# arms: rocksdb rocksdb-sync native native-sync native-tuned remote remote-tuned
# env: EPOCHS (24), BLOBS (24000 per epoch), UPLOADERS (32), IMAGE_GIB (120),
#      TUNED_INTERVAL (10 s), TUNED_PERCENT (10)
# Only objects of this run are touched.
set -u
BIN=$1 LAB=$2 IMAGES=$3 OUT=$4
shift 4
EPOCHS=${EPOCHS:-24} BLOBS=${BLOBS:-24000} UPLOADERS=${UPLOADERS:-32}
IMAGE_GIB=${IMAGE_GIB:-120}
TUNED_INTERVAL=${TUNED_INTERVAL:-10} TUNED_PERCENT=${TUNED_PERCENT:-10}
PORT=${PORT:-47500}
TEST=node::storage::compare_bench::compare_stores
MNT=$IMAGES/mnt
IMG=$IMAGES/disk.img
LOOP=
OWNER=

log () { echo "== $(date +%T) $*"; }

start_owner () {
  local dir=$MNT/case/node-0
  rm -f "$dir/ready" "$dir/stop"
  "$LAB" --experimental-storage-node "$dir/launch.yaml" >>"$MNT/case/owner.log" 2>&1 &
  OWNER=$!
  for _ in $(seq 600); do
    [ -f "$dir/ready" ] && return 0
    kill -0 "$OWNER" 2>/dev/null || break
    sleep 0.1
  done
  log "storage process did not become ready"; tail -5 "$MNT/case/owner.log"; return 1
}

stop_owner () {
  [ -n "$OWNER" ] || return 0
  touch "$MNT/case/node-0/stop"
  for _ in $(seq 1200); do
    kill -0 "$OWNER" 2>/dev/null || break
    sleep 0.1
  done
  kill -0 "$OWNER" 2>/dev/null && { log "storage process did not stop"; kill -9 "$OWNER"; }
  wait "$OWNER" 2>/dev/null
  OWNER=
}

controllers () {
  local c nqn
  [ -f "$MNT/case/remote.yaml" ] || return 0
  for nqn in $(grep -oE 'nqn\.2014-08\.org\.nvmexpress:uuid:[0-9a-f-]+' "$MNT/case/remote.yaml" | sort -u); do
    for c in /sys/class/nvme/nvme*; do
      [ "$(cat "$c/transport" 2>/dev/null)" = tcp ] || continue
      [ "$(cat "$c/hostnqn" 2>/dev/null)" = "$nqn" ] && echo "${c##*/}"
    done
  done
}

make_disk () {
  rm -f "$IMG"
  # On btrfs: without copy-on-write and compression (no effect elsewhere).
  touch "$IMG"
  chattr +C "$IMG" 2>/dev/null
  fallocate -l "${IMAGE_GIB}G" "$IMG" || return 1
  LOOP=$(losetup --direct-io=on -f --show "$IMG") || return 1
  # Nothing of mkfs left to write in the background during the run.
  mkfs.ext4 -q -F -E lazy_itable_init=0,lazy_journal_init=0 "$LOOP" || return 1
  mkdir -p "$MNT" && mount -o noatime "$LOOP" "$MNT" || return 1
  sync -f "$MNT"
  log "disk $LOOP dio=$(cat /sys/block/${LOOP##*/}/loop/dio) $(findmnt -no FSTYPE,OPTIONS "$MNT")"
}

drop_disk () {
  local c
  stop_owner
  for c in $(controllers); do echo 1 >"/sys/class/nvme/$c/delete_controller"; done
  sync -f "$MNT" 2>/dev/null
  mountpoint -q "$MNT" && { umount "$MNT" || { log "umount failed"; return 1; }; }
  [ -n "$LOOP" ] && losetup -d "$LOOP"
  LOOP=
  rm -f "$IMG"
}

configure () { # <arm>: the store file and environment of the arm
  local arm=$1 interval=60 percent=5
  case $arm in *-tuned) interval=$TUNED_INTERVAL percent=$TUNED_PERCENT ;; esac
  STORE= SYNC_ENV=0 KIND=${arm%%-*}
  case $arm in
    rocksdb) ;;
    rocksdb-sync) SYNC_ENV=1 ;;
    native*)
      STORE=$MNT/native.json
      "$LAB" native-config "$STORE" || return 1
      python3 - "$STORE" "$arm" "$interval" "$percent" <<'PY' || return 1
import json, sys
path, arm, interval, percent = sys.argv[1:]
config = json.load(open(path))
config["sync_every_write"] = arm == "native-sync"
config["relocation_interval_secs"] = int(interval)
config["database"]["relocation_max_reclaim_pct"] = int(percent)
json.dump(config, open(path, "w"))
PY
      ;;
    remote*)
      "$LAB" prepare "$MNT/case" "$PORT" full 1 || return 1
      STORE=$MNT/case/store.json
      python3 - "$STORE" "$interval" "$percent" <<'PY' || return 1
import json, sys
path, interval, percent = sys.argv[1:]
config = json.load(open(path))
config["relocation_interval_secs"] = int(interval)
config["database"]["index"]["relocation_max_reclaim_pct"] = int(percent)
json.dump(config, open(path, "w"))
PY
      start_owner || return 1 ;;
    *) log "unknown arm $arm"; return 1 ;;
  esac
}

# Replaces the calling subshell, so that its pid is the node's process.
bench () { # <phase> <log>
  local env=(BENCH_ARM="$KIND" BENCH_STORE="$STORE" BENCH_DIR="$MNT/node" BENCH_PHASE="$1"
    BENCH_ACKS="$MNT/acks" BENCH_LOOP="${LOOP##*/}" BENCH_MOUNT="$MNT" BENCH_EPOCHS="$EPOCHS"
    BENCH_BLOBS_PER_EPOCH="$BLOBS" BENCH_UPLOADERS="$UPLOADERS" RUST_BACKTRACE=1)
  [ "$SYNC_ENV" = 1 ] && env+=(BENCH_SYNC_VALUES=1)
  exec env "${env[@]}" "$BIN" --ignored --exact "$TEST" --nocapture --test-threads=1 >"$2" 2>&1
}

sizes () { # space of each part, logical file sizes and allocated
  du -sB1 "$MNT"/node/* "$MNT"/case/node-0/storage 2>/dev/null
  find "$MNT" -name 'wal_*' -printf '%s %p\n' 2>/dev/null | sed "s|$MNT/||" | sort -k2
  find "$MNT/node" -name 'LOG' -exec cp {} "$R/rocksdb.LOG" \; 2>/dev/null
}

processes () { # <pid>...: CPU ticks (100 per second) and peak memory
  local p
  for p in "$@"; do
    echo "$p $(tr '\0' ' ' </proc/$p/cmdline | cut -c1-60) cpu_ticks=$(awk '{print $14+$15}' /proc/$p/stat) $(grep VmHWM /proc/$p/status | tr -s ' \t' ' ')"
  done
}

run_arm () { # <arm>
  local arm=$1 pid
  R=$OUT/$arm
  mkdir -p "$R"
  make_disk || return 1
  # Attribute C: no copy-on-write and no compression below the image.
  { lsattr "$IMG"; cat "/sys/block/${LOOP##*/}/loop/dio"; } >"$R/image.txt" 2>&1
  configure "$arm" || return 1
  : >"$MNT/acks"
  log "$arm write: $EPOCHS epochs of $BLOBS blobs"
  ( bench write "$R/write.log" ) &
  pid=$!
  until grep -q '^MEASURED' "$R/write.log" 2>/dev/null; do
    kill -0 "$pid" 2>/dev/null || { log "write failed"; tail -20 "$R/write.log"; return 1; }
    sleep 5
  done
  grep -o '^EPOCH.*' "$R/write.log" | tail -1
  sizes >"$R/sizes.txt"
  processes "$pid" $OWNER >"$R/processes.txt"
  sleep 5
  # The process that holds the values dies during writes.
  if [ "$KIND" = remote ]; then
    log "kill -9 the storage process after $(wc -l <"$MNT/acks") more blobs"
    kill -9 "$OWNER"; wait "$OWNER" 2>/dev/null; OWNER=
    for _ in $(seq 120); do kill -0 "$pid" 2>/dev/null || break; sleep 1; done
  else
    log "kill -9 the node after $(wc -l <"$MNT/acks") more blobs"
  fi
  kill -9 "$pid" 2>/dev/null
  wait "$pid" 2>/dev/null
  [ "$KIND" = remote ] && { start_owner || return 1; }
  ( bench verify "$R/verify.log" ) || { log "verify failed"; grep -v '^ *[0-9]*:' "$R/verify.log" | head -20; return 1; }
  grep -o 'VERIFIED.*' "$R/verify.log"
  [ "$KIND" = remote ] && cp "$MNT/case/owner.log" "$R/"
  cp "$MNT/acks" "$R/"
  return 0
}

report () {
  drop_disk
  echo "left subsystems=$(ls /sys/kernel/config/nvmet/subsystems | wc -l) ports=$(ls /sys/kernel/config/nvmet/ports | wc -l)"
  echo "kernel_errors=$(dmesg | grep -cE 'Bad page|BUG:|Oops|general protection')"
}

ulimit -n 65536
mkdir -p "$IMAGES" "$OUT" || exit 1
trap report EXIT
{
  uname -r; grep PRETTY /etc/os-release
  sysctl vm.dirty_bytes vm.dirty_background_bytes vm.dirty_expire_centisecs
  echo "memory cap of node and storage process: ${MEMORY_CAP:-none}"
  findmnt -no SOURCE,FSTYPE,OPTIONS -T "$IMAGES"
  echo "EPOCHS=$EPOCHS BLOBS=$BLOBS UPLOADERS=$UPLOADERS tuned=$TUNED_INTERVAL/$TUNED_PERCENT"
} >"$OUT/host.txt"
FAILED=
for arm in "$@"; do
  run_arm "$arm" || FAILED="$FAILED $arm"
  drop_disk || break
done
log "done failed=[$FAILED ]"
[ -z "$FAILED" ]
