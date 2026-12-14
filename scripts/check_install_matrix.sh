#!/usr/bin/env bash
# Verify isolated wheel installations with the locked third-party runtime.
set -euo pipefail
umask 077

cd "$(dirname "${BASH_SOURCE[0]}")/.."
work_dir="$(mktemp -d)"
trap 'rm -rf "$work_dir"' EXIT
python="$(uv python find "${TAKLER_INSTALL_PYTHON:-$(command -v python)}")"
dist="$work_dir/dist"
"$python" scripts/build_wheels.py "$dist"
uv export --locked --no-default-groups --extra http --extra tui --no-emit-project --no-hashes > "$work_dir/constraints.txt"
wheels=("$dist"/takler-*.whl)
for variant in client server http tui summary; do
    environment="$work_dir/$variant"
    uv venv --python "$python" "$environment"
    requirement=("${wheels[0]}")
    case "$variant" in
        server) requirement=("${wheels[0]}[server]") ;;
        http) requirement=("${wheels[0]}[server,http]") ;;
        tui) requirement=("${wheels[0]}[tui]") ;;
        summary) requirement=("${wheels[0]}[server]" "$dist"/takler_summary_kernel-*.whl) ;;
    esac
    uv pip install --python "$environment/bin/python" --find-links "$dist" -c "$work_dir/constraints.txt" "${requirement[@]}"
    uv pip check --python "$environment/bin/python"
    "$environment/bin/python" -I -B scripts/check_installed.py "$variant" "$work_dir/$variant.check"
    "$environment/bin/takler-server" --help > /dev/null
    "$environment/bin/takler-client-py" --help > /dev/null
    "$environment/bin/takler-client-py" server-status --help > /dev/null
    if [[ "$variant" == tui ]]; then
        "$environment/bin/takler-tui" --help > /dev/null
    fi
    echo "$variant wheel install and entry points: OK"
done
