#!/usr/bin/env bash
# Keep the same binary and CPU across all five delay sweeps.
set -euo pipefail
bench=${1:-./build/tick_bench}
date -u
lscpu | grep 'Model name:'
c++ --version | head -1
sha256sum "$bench"
echo 'Release, CPU 2, 5 rounds per delay, OKX spot fixture, steady_clock ns'
for ms in 0 1 10 100 700; do
    for round in 1 2 3 4 5; do
        echo "ROUND $round delay_ms=$ms $(date -u +%FT%TZ)"
        taskset -c 2 "$bench" --cold-ms "$ms"
    done
done
date -u
