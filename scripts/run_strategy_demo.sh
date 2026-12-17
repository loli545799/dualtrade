#!/usr/bin/env bash
# No implicit confirmation, retry or automatic flattening.
set +x
set -euo pipefail
umask 077
cd "$(dirname "$0")/.."
cmd=(bash scripts/demo.sh run okx-swap BTC --strategy twap_once --param qty=0.03
     --param duration_ms=6000 --param slices=3 --param sweep=1 --seconds 12 --submit-demo)
printf 'OKX demo only. Fills can leave an open position.\n'
printf '%q ' "${cmd[@]}"
printf '\n'
if [[ $# == 0 ]]; then
    printf 'Preview only. Use --confirm and type DEMO to proceed.\n'
    exit 0
fi
[[ $# == 1 && $1 == --confirm ]] || exit 2
read -r -p 'Type DEMO to submit this exact order schedule: ' consent </dev/tty
[[ $consent == DEMO ]] || exit 2
dir=$(mktemp -d /tmp/dualtrade-strategy.XXXXXXXX)
printf 'Audit directory %s\n' "$dir"
python3 scripts/audit_strategy.py "$dir" --before BTC-USDT-SWAP
status=0
"${cmd[@]}" | tee "$dir/session.txt" || status=$?
printf 'Read-only audit command   python3 scripts/audit_strategy.py %q\n' "$dir"
python3 scripts/audit_strategy.py "$dir"
exit "$status"
