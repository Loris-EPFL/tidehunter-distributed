#!/usr/bin/env bash
# Guest-ABI full-profile admission gate. Runs inside tidehunter-gcp-build.
set -euo pipefail
package=$1
json_out=$2
ldd_out=$3
export PYTHONDONTWRITEBYTECODE=1
: > "$ldd_out"
for name in kv-research valkey-server valkey-cli valkey-benchmark; do
    path="$package/runtime/bin/$name"
    test -x "$path"
    printf '== %s\n' "$name" >> "$ldd_out"
    LD_LIBRARY_PATH="$package/runtime/lib" ldd "$path" >> "$ldd_out"
done
if grep -q 'not found' "$ldd_out"; then
    echo "unresolved runtime library:" >&2
    cat "$ldd_out" >&2
    exit 1
fi
python3 -B "$(dirname "$0")/full_gate.py" "$package" "$json_out"
