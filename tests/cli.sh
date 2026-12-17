#!/usr/bin/env bash
# Run without any inherited credentials. These checks must fail before network I/O.
set -euo pipefail
app=$(realpath "$1")
guard=$(realpath "$2")
runner=$(realpath "$(dirname "$0")/tsan_start.py")
sandbox=$(mktemp -d)
trap 'rmdir "$sandbox"' EXIT
cd "$sandbox"
actual_conflict() {
    local output trace
    local -a invoke=(env -i)
    if command -v strace >/dev/null; then
        # Also fail on attempted network access or credential file lookups.
        # LeakSanitizer cannot scan a ptraced process.
        trace=$(mktemp)
        invoke=(env -i ASAN_OPTIONS=detect_leaks=0 strace -qq -f -e trace=%file,connect,socket -e inject=socket:error=EPERM
                -o "$trace")
    fi
    if output=$("${invoke[@]}" "$app" run okx-swap BTC --strategy sample "$@" 2>&1); then
        echo "unexpected execution mode accepted" >&2
        exit 1
    fi
    [[ $output == 'error: select one isolated execution mode' ]]
    if [[ -n ${trace:-} ]]; then
        if grep -Eq '\.env|socket\(|connect\(' "$trace"; then
            echo "unexpected resource access, inspect $trace" >&2
            exit 1
        fi
        unlink "$trace"
    fi
    [[ -z $(ls -A) ]]
}
if [[ ${3:-} == demo-conflicts ]]; then
    command -v strace >/dev/null || { echo "strace required for demo conflict checks" >&2; exit 1; }
    actual_conflict --submit-demo --live-data
    actual_conflict --submit-demo --shadow
    actual_conflict --submit-demo --paper
    exit 0
fi
actual_conflict --shadow --paper
launch=(env -i)
if [[ ${3:-} == tsan ]]; then launch+=("TMPDIR=$sandbox" /usr/bin/python3 -B "$runner"); fi
help=$(env -i "$app" 2>&1 || test "$?" = 2)
grep -Fq 'dualtrade run MARKET' <<<"$help"
grep -Fq 'dualtrade replay-strategy FILE' <<<"$help"
grep -Eq 'live-data.*run' <<<"$help"
markets=$(env -i "$app" markets)
[[ $(wc -l <<<"$markets") -ge 4 ]]
[[ $markets == *'binance-um product=perpetual bbo=1 rest=1 pending=0 depth=0 watch=0 ws_cycle=0'* ]]
[[ $markets == *'okx-spot product=spot bbo=1 rest=1 pending=1 depth=1 watch=1 ws_cycle=1'* ]]
denied() {
    local expected=$1 output
    shift
    if output=$(printf '%s\n' "$@" | "${launch[@]}" "$guard" 2>&1); then
        printf 'unexpected success for %s\n' "$*" >&2
        exit 1
    fi
    if ! grep -Fq -- "$expected" <<<"$output"; then
        printf 'wrong error for %s, got %s\n' "$*" "$output" >&2
        exit 1
    fi
}
denied 'missing DT_BINANCE_SPOT_TESTNET_KEY' account binance-spot
denied 'missing DT_BINANCE_UM_DEMO_KEY' account binance-um
denied 'missing DT_OKX_DEMO_KEY' account okx-swap
denied 'missing DT_OKX_DEMO_KEY' snapshot okx-swap BTC
denied 'missing DT_BINANCE_UM_DEMO_KEY' snapshot binance-um ETH
denied 'dualtrade snapshot' snapshot all BTC
denied 'missing DT_OKX_DEMO_KEY' recover okx-spot BTC
denied 'dualtrade recover' recover all BTC
denied 'missing DT_OKX_DEMO_KEY' cycle okx-spot BTC --submit-demo
denied 'missing --submit-demo' place binance-um BTC sell 999 1
denied 'missing --submit-demo' cancel okx-swap BTC dtaaaaaaaaaaaaaaaaaaaaaaaa
denied 'dualtrade cycle' cycle all BTC --submit-demo
denied 'dualtrade cycle' cycle binance-spot BTC
denied 'invalid dualtrade client ID' cancel okx-spot BTC random --submit-demo
denied 'base asset' probe okx-spot 'BTC&something'
denied 'unknown market' probe live
denied 'unknown market' account fixture-spot
denied 'count' paper all BTC 0
denied 'select okx' watch all BTC 10
denied 'missing DT_OKX_DEMO_KEY' watch okx-spot BTC 3
denied 'select okx' feed binance-spot ETH 10
denied 'count' sweep okx-swap BTC -1
denied 'requires MARKET' ws-cycle okx-swap BTC
denied 'requires MARKET' ws-cycle okx-spot BTC 1 --warm-us 1000
denied 'missing --warm-us' ws-cycle okx-spot BTC --warm-us --submit-demo
denied 'count' ws-cycle okx-spot BTC --warm-us 0 --submit-demo
denied 'count' ws-cycle okx-spot BTC --warm-us -1 --submit-demo
denied 'unknown or duplicate' ws-cycle okx-spot BTC --warm-us 1 --warm-us 2 --submit-demo
denied 'unknown or duplicate' ws-cycle okx-spot BTC 1 --busy-poll --busy-poll --submit-demo
denied 'missing DT_OKX_DEMO_KEY' ws-cycle okx-spot BTC 1 --dual --warm-us 1000 --submit-demo
if [[ $(taskset -cp $$) =~ [0-9][,-][0-9] ]]; then
    denied 'requires a single pinned CPU' ws-cycle okx-spot BTC --busy-poll --submit-demo
fi
denied 'select okx' ws-cycle all BTC --submit-demo
denied 'select okx' ws-cycle binance-spot BTC --submit-demo
denied 'limited to 20' ws-cycle okx-spot BTC 21 --submit-demo
denied 'count' ws-cycle okx-spot BTC 0 --submit-demo
denied 'missing DT_OKX_DEMO_KEY' ws-cycle okx-swap BTC --submit-demo
denied 'missing DT_OKX_DEMO_KEY' multi okx-swap BTC,ETH 2 --dual --submit-demo
denied 'select okx' multi binance-spot BTC,ETH 2
denied 'duplicate symbol' multi okx-spot BTC,BTC 1
denied 'invalid multi options' multi okx-spot BTC 2
denied 'count' multi okx-spot BTC:0 1
denied 'unknown or duplicate' multi okx-spot BTC 1 --submit-demo --pin
denied 'tick count is public-only' multi okx-spot BTC 1 10 --submit-demo
denied 'select okx' probe binance-spot BTC 1 --dual
denied 'unknown or duplicate' multi okx-spot BTC 1 --dual --dual-first
denied 'missing DT_OKX_DEMO_KEY' multi okx-swap BTC,ETH 2 --dual-first --submit-demo
denied 'missing DT_OKX_DEMO_KEY' ws-cycle okx-swap BTC 1 --dual-first --submit-demo
denied 'missing DT_OKX_DEMO_KEY' ws-cycle okx-spot BTC --dual --submit-demo
denied 'requires MARKET' ws-cycle okx-swap BTC --dual-first
denied 'select okx' probe binance-spot BTC 1 --dual-first
denied 'CPU count' multi okx-spot BTC,ETH 2 --cpus 0
denied 'invalid CPU list' multi okx-spot BTC,ETH 2 --cpus=1,
denied 'invalid CPU list' multi okx-spot BTC 1 --cpus=-1
denied 'outside allowed mask' multi okx-spot BTC 1 --cpus=999999
denied 'unknown or duplicate' multi okx-spot BTC 1 --pin --cpus 0
denied 'missing CPU list' multi okx-spot BTC 1 --cpus
for private in account snapshot recover watch cycle ws-cycle query place cancel; do
    denied '--live-data is public only' "$private" okx-spot BTC --live-data
    denied '--live-data is public only' "$private" okx-swap BTC --submit-demo --live-data
done
for public in probe feed paper sweep multi; do
    denied '--live-data is public only' "$public" okx-swap BTC 1 --live-data --submit-demo
    denied '--live-data is public only' "$public" okx-spot BTC 1 --submit-demo --live-data
done
denied '--shadow requires public multi' multi okx-swap BTC 1 --shadow --submit-demo
denied '--shadow requires public multi' multi okx-spot BTC 1 --submit-demo --shadow --live-data
denied '--shadow requires public multi' ws-cycle okx-spot BTC --shadow --submit-demo
denied '--shadow requires public multi' probe all --shadow
denied 'unknown or duplicate' multi okx-swap BTC 1 --shadow --shadow
denied 'unknown or duplicate' multi okx-swap BTC 1 10 --shadow --seconds 1
denied 'unknown or duplicate' multi okx-swap BTC 1 --seconds 2
denied 'count' multi okx-swap BTC 1 --seconds 0 --shadow
denied 'missing --seconds' multi okx-spot BTC 1 --shadow --seconds
denied 'duplicate --live-data' probe all --live-data --live-data
denied '--live-data is public only' markets --live-data
for modes in '' '--shadow --paper' '--paper --submit-demo' '--shadow --submit-demo' \
             '--submit-demo --live-data' '--live-data --submit-demo' '--submit-demo --paper --shadow'; do
    read -r -a flags <<<"$modes"
    denied 'select one isolated execution mode' run okx-swap BTC --strategy sample "${flags[@]}"
done
denied 'duplicate run option' run okx-spot BTC --shadow --shadow --strategy sample
denied 'missing DT_OKX_DEMO_KEY' run okx-spot BTC --strategy sample --submit-demo
denied 'unknown strategy' run okx-spot BTC --strategy missing --shadow --live-data
