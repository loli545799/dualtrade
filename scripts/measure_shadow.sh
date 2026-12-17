#!/usr/bin/env bash
# Run from a quiet host. Each sample uses a fresh process and a common WS window.
set -euo pipefail
app=${1:?expected executable}
dir=${2:?expected output directory}
mode=${3:?expected baseline or candidate}
mkdir -p "$dir"
set -C
case $mode in
    baseline) cases=(free pinned free pinned free pinned btc btc btc) ;;
    candidate) cases=(pinned pinned pinned) ;;
    *) exit 2 ;;
esac
declare -A rounds=([free]=0 [pinned]=0 [btc]=0)
for config in "${cases[@]}"; do
    round=$((rounds[$config]+1))
    rounds[$config]=$round
    file="$dir/$mode-$config-$round.txt"
    flags=()
    symbols=BTC,ETH,SOL,XRP,DOGE,ADA,LINK,LTC
    workers=2
    case $config in
        free) if ((round==1)); then flags=(--sample-frames); fi ;;
        pinned) flags=(--cpus 1,2) ;;
        btc) symbols=BTC; workers=1; flags=(--cpus 2) ;;
    esac
    args=(multi okx-swap "$symbols" "$workers" --dual --live-data --shadow --seconds 600 "${flags[@]}")
    echo "$(date -u +%FT%TZ) START $file"
    {
        date -u
        uname -srmo
        lscpu | grep 'Model name:'
        sha256sum "$app"
        printf 'RUN %s\n' "${args[*]}"
        env -i PATH=/usr/bin:/bin timeout 780 "$app" "${args[@]}"
        date -u
    } >"$file" 2>&1
    grep -q '^SHADOW .*seconds=600 submitted=0$' "$file"
    grep -E '^(WORKER |DIST ALL segment=t0-t2 |INPUT ALL |SHADOW )' "$file"
    sleep 2
done
