#!/usr/bin/env bash
# Build independent wheel sets. Supply additional Python versions to select targets.
set -euo pipefail
umask 077
git diff --quiet HEAD -- || { echo "Start from a clean checkout" >&2; exit 1; }
mkdir -- "${1:?supply an unused private output directory outside the checkout}"
root=$(realpath "$1")
shift
if (( !$# )); then set -- 3.11 3.12 3.13 3.14; fi
export CARGO_NET_OFFLINE=true UV_OFFLINE=true
uv export --locked --no-default-groups --extra http --extra tui --extra log \
    --no-emit-project --no-hashes > "$root/runtime.txt"
first=$(uv python find --system "$1")
uv build --python "$first" --out-dir "$root/main"
main=("$root"/main/takler-*-py3-none-any.whl)
[[ ${#main[@]} == 1 && -f "${main[0]}" ]]
for minor in "$@"; do
    interpreter=$(uv python find --system "$minor")
    "$interpreter" -IB scripts/build_wheels.py "$root/$minor" --main-wheel "${main[0]}"
done
if [[ "$*" == "3.11 3.12 3.13 3.14" ]]; then
    "$first" -B scripts/release_bundle.py "$root" --commit "$(git rev-parse HEAD)"
fi
