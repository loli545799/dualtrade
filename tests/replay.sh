#!/usr/bin/env bash
set -euo pipefail
if [[ ${2:-} == tsan ]]; then
    replay_binary=$1
    launcher=$(dirname "$0")/tsan_start.py
    replay_in_debugger() { python3 -B "$launcher" "$replay_binary" "$@" </dev/null; }
    app=replay_in_debugger
else
    app=$1
fi
expected=''
for workers in 0 1 2 3 4; do
    row=$("$app" "$workers" 12001 0)
    [[ $row =~ " hash="([0-9]+) ]]
    got=${BASH_REMATCH[1]}
    if [[ -n $expected && $got != "$expected" ]]; then
        echo "result differs for worker count $workers" >&2
        exit 1
    fi
    expected=$got
done
row=$("$app" 3 12001 300000)
[[ $row == *" hash=$expected "* ]]
row=$("$app" 3 12001 0 8)
[[ $row == *" hash=$expected "* ]]
row=$("$app" 3 12001 0 8 --grow)
[[ $row == *" hash=$expected "* ]]
row=$("$app" 3 12001 300000 8 --batch --pending 113 --burst 37 --stall-us 250)
[[ $row == *" hash=$expected "* && $row == *" stalls=9 "* ]]
row=$("$app" 0 12001 0 --hot)
[[ $row =~ " hash="([0-9]+) ]]
skew=${BASH_REMATCH[1]}
[[ $skew != "$expected" ]]
for workers in 1 2 3 4; do
    row=$("$app" "$workers" 12001 0 8 --hot --batch)
    [[ $row == *" hash=$skew "* ]]
    if (( workers>1 )); then
        row=$("$app" "$workers" 12001 400000 128 --hot --balance --batch --burst 48)
        [[ $row == *" hash=$skew "* ]]
        if (( workers==3 )); then [[ $row == *" max_lane=4801 "* ]]; fi
    fi
done
if "$app" 3 10000 0 --burst 48 >/dev/null 2>&1; then exit 1; fi
if "$app" 0 10000 0 --batch >/dev/null 2>&1; then exit 1; fi
if "$app" 3 10000 0 --pending 8 >/dev/null 2>&1; then exit 1; fi
if "$app" 3 10000 0 --batch --pending 114 >/dev/null 2>&1; then exit 1; fi
if "$app" 1 10000 0 --stall-us 200 >/dev/null 2>&1; then exit 1; fi
if "$app" 3 10000 0 --balance --balance >/dev/null 2>&1; then exit 1; fi
if "$app" 5 10000 0 >/dev/null 2>&1; then exit 1; fi
if "$app" 1 10000 0 --perf >/dev/null 2>&1; then exit 1; fi
if "$app" 0 10000 0 --pin --pin >/dev/null 2>&1; then exit 1; fi
if "$app" 0 10000 0 9 >/dev/null 2>&1; then exit 1; fi
echo "PASS direct and 1-4 workers, bursts, stalled lane, hash=$expected hot_hash=$skew"
