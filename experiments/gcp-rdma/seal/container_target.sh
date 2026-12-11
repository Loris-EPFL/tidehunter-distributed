#!/usr/bin/env bash
# Guest-ABI build used by seal.sh. Same steps as experiments/gcp-rdma/
# build-container.sh (standard, unfocused profile) plus the tracked
# cloud_package.py --target-dir flag so an existing Cargo cache is reused
# instead of creating a second target tree. with_valkey builds the pinned
# Valkey RDMA runtime inside this container (glibc 2.34).
set -euo pipefail
if [[ ${TIDEHUNTER_GCP_BUILD_CHILD:-0} != 1 ]]; then
    remaining=$(( ${TIDEHUNTER_GCP_BUILD_DEADLINE_EPOCH:?} - $(date +%s) ))
    (( remaining > 0 )) || exit 124
    export TIDEHUNTER_GCP_BUILD_CHILD=1
    exec timeout --signal=TERM --kill-after=5 "$remaining" "$BASH" "$0" "$@"
fi
engine=$1
output=$2
with_valkey=${3:-0}
paper_client=${4:-0}
export HOME="$output/container-home"
export CARGO_HOME="$HOME/cargo" RUSTUP_HOME="$HOME/rustup"
export PATH="$CARGO_HOME/bin:$PATH"
export TIDEHUNTER_SETUP_SKIP_APT=1 TIDEHUNTER_SETUP_SKIP_AWS_SDK=1
export TIDEHUNTER_LIBFABRIC_PREFIX="$output/fabric"
mkdir -p "$HOME"
bash "$engine/.github/scripts/setup.sh" fabric
args=()
if [[ $paper_client == 1 ]]; then
    args+=(--paper-client)
fi
if [[ $with_valkey == 1 ]]; then
    source_args=()
    if [[ -n ${SEAL_VALKEY_SOURCE:-} ]]; then
        source_args=(--source "$SEAL_VALKEY_SOURCE")
    fi
    python3 "$engine/experiments/kv-comparison/prepare_valkey_rdma.py" \
        --output "$output/valkey-source" --cq-diagnostics "${source_args[@]}"
    args+=(--valkey-source "$output/valkey-source")
fi
exec python3 "$engine/experiments/kv-comparison/cloud_package.py" build \
    --snapshot "$output/snapshot" --output "$output/build" \
    --fdb-prefix "$output/fdb-client" --fabric-prefix "$output/fabric" \
    --timeout "$SEAL_BUILD_TIMEOUT" --target-dir "$SEAL_TARGET_DIR" "${args[@]}"
