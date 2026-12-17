#!/usr/bin/env bash
set -euo pipefail
dir=$(mktemp -d)
trap 'unlink "$dir/key.pem"; unlink "$dir/cert.pem"; rmdir "$dir"' EXIT
openssl req -x509 -newkey rsa:2048 -nodes -days 1 -subj /CN=localhost \
    -addext subjectAltName=IP:127.0.0.1 -keyout "$dir/key.pem" -out "$dir/cert.pem" 2>/dev/null
"$1" "$dir/cert.pem" "$dir/key.pem" "${2:-200}" "${3:-batch}"
