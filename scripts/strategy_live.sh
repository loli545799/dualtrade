#!/usr/bin/env bash
# A failed window stops the series. Never silently replace a broken link.
set -euo pipefail
binary=${1:?dualtrade executable}
out=${2:?new output directory}
series=${3:-core}
mkdir "$out"
sha256sum "$binary" >"$out/binary.sha256"
run() {
    local label=$1
    shift
    local log="$out/$label.log"
    sha256sum -c "$out/binary.sha256"
    printf 'Starting %s\n' "$label"
    {
        date -u
        env -i PATH=/usr/bin:/bin "$binary" run okx-swap BTC,ETH,SOL,XRP,DOGE,ADA,LINK,LTC \
            --strategy imbalance --live-data --shadow --dual --workers 2 --cpus 1,2 --seconds 600 "$@"
        date -u
    } >"$log" 2>&1
    grep -q '^BLOCK ALL ' "$log"
}
for round in {1..3}; do
    case $series in
        core)
            run "base$round" --full-depth
            run "five$round"
            run "warm$round" --warm-us 1000
            ;;
        reference)
            run "five$round"
            run "warm$round" --warm-us 1000
            run "full$round" --param levels=400
            run "delta$round" --param levels=400 --param incremental=1
            ;;
        profile) run "pgo$round" --warm-us 1000 ;;
        *) echo 'expected core, reference or profile' >&2; exit 2 ;;
    esac
done
sha256sum -c "$out/binary.sha256"
