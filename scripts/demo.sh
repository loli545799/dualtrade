#!/usr/bin/env bash
# Prefer explicit environment variables. Never execute credentials as shell code.
set +x
set -euo pipefail
for arg in "$@"; do
    if [[ $arg == --live-data || $arg == --shadow || $arg == --paper ]]; then
        # A public command must reach the CLI without loading any keys.
        cd "$(dirname "$0")/.."
        exec ./build/dualtrade "$@"
    fi
done
cd "$(dirname "$0")/.."
if [[ ! -x build/dualtrade ]]; then
    printf 'Build first: cmake -S . -B build -DCMAKE_BUILD_TYPE=Release && cmake --build build\n' >&2
    exit 1
fi
prompt() {
    local var=$1 value
    if [[ -z ${!var:-} ]]; then
        IFS= read -rsp "$var (demo only): " value </dev/tty
        printf '\n' >&2
        [[ -n $value ]] || exit 1
        export "$var=$value"
    fi
}
load_okx_demo() {
    local file=.env.okx-demo line key value
    local -A fields=()
    if [[ -n ${DT_OKX_DEMO_KEY:-} || -n ${DT_OKX_DEMO_SECRET:-} || -n ${DT_OKX_DEMO_PASSPHRASE:-} ]]; then
        return 0
    fi
    if [[ ! -e $file && ! -L $file ]]; then return 0; fi
    if [[ ! -f $file || -L $file || ! -O $file || $(stat -c '%a' "$file") != 600 ]]; then
        printf 'Expected a private, owner-only regular file (mode 600) for OKX demo\n' >&2
        exit 1
    fi
    while IFS= read -r line || [[ -n $line ]]; do
        key=${line%%=*}
        value=${line#*=}
        case "$key" in
            DT_OKX_DEMO_KEY|DT_OKX_DEMO_SECRET|DT_OKX_DEMO_PASSPHRASE) ;;
            *) printf 'Unexpected field in OKX demo configuration\n' >&2; exit 1 ;;
        esac
        if [[ $line != *=* || -z $value || -n ${fields[$key]:-} ]]; then
            printf 'Invalid or duplicate OKX demo field\n' >&2
            exit 1
        fi
        fields[$key]=$value
    done < "$file"
    if [[ ${#fields[@]} != 3 ]]; then
        printf 'Incomplete OKX demo configuration\n' >&2
        exit 1
    fi
    for key in "${!fields[@]}"; do export "$key=${fields[$key]}"; done
}
case "${1:-}" in
    multi|run)
        if [[ ${!#} != --submit-demo ]]; then exec ./build/dualtrade "$@"; fi
        ;;
    account|snapshot|recover|watch|query|place|cancel|cycle|ws-cycle) ;;
    *) printf 'usage: scripts/demo.sh account MARKET or a demo order command\n' >&2; exit 2 ;;
esac
# Read only schema metadata from the compiled registry. No shell evaluation.
selector=${2:-}
if [[ $selector == all && $1 != account ]]; then exit 2; fi
markets=$(./build/dualtrade markets)
declare -A required=()
while read -r market features; do
    [[ $selector == all || $selector == "$market" ]] || continue
    [[ $features =~ [[:space:]]prefix=(DT_[A-Z0-9_]+_)[[:space:]]passphrase=([01])$ ]] || exit 2
    required[${BASH_REMATCH[1]}]=${BASH_REMATCH[2]}
done <<< "$markets"
if [[ ${#required[@]} == 0 ]]; then
    printf 'Unknown market. Run ./build/dualtrade markets\n' >&2
    exit 2
fi
for prefix in "${!required[@]}"; do
    if [[ $prefix == DT_OKX_DEMO_ ]]; then load_okx_demo; fi
    prompt "${prefix}KEY"
    prompt "${prefix}SECRET"
    if [[ ${required[$prefix]} == 1 ]]; then prompt "${prefix}PASSPHRASE"; fi
done
exec ./build/dualtrade "$@"
