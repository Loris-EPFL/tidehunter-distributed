#!/bin/bash
# The connector inside LMCache 0.5.9 (pinned, CPU only) on the desktop:
# a data check across a restart, then `lmcache bench l2` with verification,
# for the distributed engine (three storage processes over nvmet TCP), the
# single-node engine, and LMCache's fs and raw_block adapters on the same disk.
# Desktop speeds are not results.
#
# usage (root, host namespaces):
#   run-step2.sh <lab binary> <work dir> <extension dir> <venv dir>
# PARTS="check bench" (default). The venv is made with the image below:
#   pip install torch==2.14.0 --index-url https://download.pytorch.org/whl/cpu
#   pip install lmcache==0.5.9 lmcache-rust-raw-block-io==0.5.9
set -u
BIN=$1
WORK=$2
EXT=$3
VENV=$4
PORT=${PORT:-47320}
IMAGE=${IMAGE:-python:3.12-slim}
LAB=$(cd "$(dirname "$0")" && pwd)
# shellcheck source=common.sh
. "$LAB/common.sh"

cleanup () {
  local p
  docker rm -f th-lmcache-py >/dev/null 2>&1
  for p in $(controllers); do echo 1 >"/sys/class/nvme/$p/delete_controller"; done
  for p in 0 1 2; do stop_owner "$p"; done
  lab_report
}
trap cleanup EXIT

# A command inside the LMCache container: the host's devices for the NVMe
# connections, the same paths for the case directories.
lm () {
  timeout 600 docker run --rm --name th-lmcache-py --privileged --network host \
    --cgroup-parent th-lab.slice --memory 12g --memory-swap 12g --oom-score-adj 1000 \
    --ulimit nofile=65536:65536 -v /dev:/dev -v "$WORK:$WORK" -v "$VENV:/venv:ro" \
    -v "$EXT:/ext:ro" -v "$LAB:/lab:ro" -e PYTHONPATH=/ext "$IMAGE" "$@"
}

remote_spec () {
  echo "{\"type\":\"native_plugin\",\"module_path\":\"tidehunter_lmcache\",\"class_name\":\"TideHunterConnector\",\"adapter_params\":{\"database_dir\":\"$CASE/authority\",\"remote_config\":\"$CASE/remote.yaml\"}}"
}

native_spec () { # <dir>
  echo "{\"type\":\"native_plugin\",\"module_path\":\"tidehunter_lmcache\",\"class_name\":\"TideHunterConnector\",\"adapter_params\":{\"native_path\":\"$1\"}}"
}

check () { # <label> <spec>
  local phase
  for phase in store reload; do
    lm /venv/bin/python /lab/lmcache_check.py "$phase" "$2" >"$WORK/check-$1-$phase.log" 2>&1 \
      || FAILED="$FAILED check-$1-$phase"
    grep -E '^(ok|FAIL|check=)|ERROR|Error' "$WORK/check-$1-$phase.log" | cut -c1-200
  done
}

bench () { # <backend> <size KiB> <keys per submit> <in flight> <spec>
  local out=$WORK/bench-$1-$2.log
  lm /venv/bin/lmcache bench l2 --l2-adapter "$5" --data-size-kb "$2" --num-keys "$3" \
    --in-flight "$4" --rounds 5 --warmup-rounds 1 --l1-align-bytes 4096 \
    --lookup-max-hit-rate 0.5 --no-skip-verify >"$out" 2>&1 || FAILED="$FAILED bench-$1-$2"
  echo "bench backend=$1 size_kib=$2 keys=$3 in_flight=$4 $(grep -E 'Verify\] (All|[0-9]+/)' "$out" | tail -1 | tr -s ' ')"
  grep -E 'Operation  |Total success|Total keys|Duration p50|Throughput avg|TIMEOUT|ERROR' "$out" | tr -s ' ' | tr '\n' ' ' | cut -c1-600
  echo
}

FAILED=
PARTS=${PARTS:-"check bench"}
for part in $PARTS; do
  case $part in
    check)
      log "data check, distributed engine"
      new_case check || exit 1
      check distributed "$(remote_spec)"
      end_case
      log "data check, single-node engine"
      check native "$(native_spec "$WORK/check-native")" ;;
    bench)
      # size KiB, keys per submit, submits in flight
      for shape in "64 32 4" "1024 8 4" "8192 8 4" "32768 2 4" "81920 1 4"; do
        read -r size keys flight <<<"$shape"
        log "bench size_kib=$size"
        new_case "bench-$size" || exit 1
        bench tidehunter-distributed "$size" "$keys" "$flight" "$(remote_spec)"
        end_case
        bench tidehunter-single-node "$size" "$keys" "$flight" "$(native_spec "$WORK/native-$size")"
        bench fs "$size" "$keys" "$flight" "{\"type\":\"fs\",\"base_path\":\"$WORK/fs-$size\"}"
        # One slot per key of six rounds, and LMCache's 256 MiB index area.
        slot=$((size * 1024 + 4096))
        capacity=$((268435456 + 7 * keys * flight * slot))
        truncate -s "$capacity" "$WORK/raw-$size.img"
        bench raw_block "$size" "$keys" "$flight" \
          "{\"type\":\"raw_block\",\"device_path\":\"$WORK/raw-$size.img\",\"slot_bytes\":$slot,\"capacity_bytes\":$capacity}"
        rm -rf "$WORK/native-$size" "$WORK/fs-$size" "$WORK/raw-$size.img" "$CASE"
      done ;;
  esac
done
log "step2 done failed=[$FAILED ]"
