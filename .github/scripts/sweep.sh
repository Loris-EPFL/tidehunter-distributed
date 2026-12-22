#!/usr/bin/env bash
# sweep.sh EXECUTABLE LOG TEST
# Run one ignored sweep by its exact name. Fail unless it ran once and passed.
# The log starts with the TH_ settings, so a failure names its seed.
set -u
if [[ $# != 3 ]]; then
    echo 'usage: sweep.sh EXECUTABLE LOG TEST' >&2
    exit 2
fi
executable=$1 log=$2 name=$3

{
    env | grep '^TH_' | sort
    echo "test: $name"
} >"$log"
"$executable" "$name" --ignored --exact --nocapture --test-threads=1 >>"$log" 2>&1
status=$?
tail -n 40 "$log"
if [[ $status != 0 ]]; then
    echo "sweep $name failed with exit code $status; first panic:"
    grep -m1 -A20 'panicked at' "$log"
    exit "$status"
fi
if ! grep -q '^test result: ok\. 1 passed; 0 failed; 0 ignored;' "$log"; then
    echo "sweep $name did not run exactly once" >&2
    exit 1
fi
