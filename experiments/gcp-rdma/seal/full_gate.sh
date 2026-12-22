#!/usr/bin/env bash
# Guest-ABI simulation of the image's /usr/local/lib libfabric 2.6.0 layout,
# then the full-profile admission gate. Runs inside tidehunter-gcp-build.
set -euo pipefail
package=$1
fabric=$2
json_out=$3
ldd_out=$4
cp -a "$fabric"/lib/libfabric.so* /usr/local/lib/
cp -a "$fabric"/bin/fi_info /usr/local/bin/
printf '/usr/local/lib\n' > /etc/ld.so.conf.d/zz-tidehunter-libfabric.conf
ldconfig
export PATH="/usr/local/bin:$PATH"
export PYTHONDONTWRITEBYTECODE=1
fi_info --version | grep -q '2\.6\.0'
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
