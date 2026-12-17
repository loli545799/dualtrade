#!/usr/bin/env bash
set -euo pipefail
recording=${1:?single-instrument imbalance recording}
build=${2:-build-pgo}
for pass in GENERATE USE; do
    cmake -S . -B "$build" -G Ninja -DCMAKE_BUILD_TYPE=Release -DDUALTRADE_PGO="$pass"
    cmake --build "$build" --parallel 2 --target dualtrade strategy_bench
    if [[ $pass == GENERATE ]]; then
        "$build/dualtrade" replay-strategy "$recording" --strategy imbalance
        "$build/strategy_bench" book "$recording" 400 5 1
        "$build/strategy_bench" cold 0 50000
        "$build/strategy_bench" warm 0 50000
    fi
done
"$build/dualtrade" replay-strategy "$recording" --strategy imbalance
