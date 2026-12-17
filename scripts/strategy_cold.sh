#!/usr/bin/env bash
# Interleave variants before advancing to the next repetition.
set -euo pipefail
cpu=${CPU:-3}
count=${SAMPLES:-100}
normal=${1:-build}
pgo=${2:-build-pgo}
layout=${3:-}
date -u
for round in {1..5}; do
    for ms in 0 1 10 100 700; do
        for mode in cold warm layout pgo; do
            bin=$normal
            command=warm
            case $mode in
                cold) command=cold ;;
                layout) [[ -n "$layout" ]] || continue; bin=$layout ;;
                pgo) bin=$pgo ;;
            esac
            echo "SCAN round=$round ms=$ms mode=$mode cpu=$cpu"
            taskset -c "$cpu" "$bin/strategy_bench" "$command" "$ms" "$count"
        done
    done
done
date -u
