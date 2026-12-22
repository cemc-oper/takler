#!/usr/bin/env bash
# Build independent wheel sets. Supply additional Python versions to select targets.
set -euo pipefail
umask 077
mkdir -- "${1:?supply an unused private output directory outside the checkout}"
root=$(realpath "$1")
shift
if (( !$# )); then set -- 3.11 3.12 3.13 3.14; fi
export CARGO_NET_OFFLINE=true UV_OFFLINE=true
uv export --locked --no-default-groups --extra http --extra tui --extra log \
    --no-emit-project --no-hashes > "$root/runtime.txt"
for minor in "$@"; do
    interpreter=$(uv python find --system "$minor")
    "$interpreter" -IB scripts/build_wheels.py "$root/$minor"
done
