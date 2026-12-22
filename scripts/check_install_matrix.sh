#!/usr/bin/env bash
# Verify isolated wheel installations with the locked third-party runtime.
set -euo pipefail
umask 077

cd "$(dirname "${BASH_SOURCE[0]}")/.."
work_dir="$(mktemp -d)"
trap 'rm -rf "$work_dir"' EXIT
python="$(uv python find "${TAKLER_INSTALL_PYTHON:-$(command -v python)}")"
dist="${TAKLER_WHEEL_DIR:-$work_dir/dist}"
if [[ -z "${TAKLER_WHEEL_DIR:-}" ]]; then
    "$python" scripts/build_wheels.py "$dist"
fi
"$python" scripts/build_wheels.py "$dist" --verify
uv export --locked --no-default-groups --extra http --extra tui --extra log --no-emit-project --no-hashes > "$work_dir/constraints.txt"
wheels=("$dist"/takler-*.whl)
for variant in client tui http-client native tui-native server http all; do
    environment="$work_dir/$variant"
    uv venv --python "$python" "$environment"
    requirement=("${wheels[0]}")
    case "$variant" in
        server) requirement=("${wheels[0]}[server]") ;;
        http) requirement=("${wheels[0]}[server,http]") ;;
        tui) requirement=("${wheels[0]}[tui]") ;;
        http-client) requirement=("${wheels[0]}[http]") ;;
        native) requirement=("${wheels[0]}[native]") ;;
        tui-native) requirement=("${wheels[0]}[tui,native]") ;;
        all) requirement=("${wheels[0]}[server,native,tui,http,log]") ;;
    esac
    uv pip install --python "$environment/bin/python" --find-links "$dist" -c "$work_dir/constraints.txt" "${requirement[@]}"
    uv pip check --python "$environment/bin/python"
    "$environment/bin/python" -I -B scripts/check_installed.py "$variant" "$work_dir/$variant.check"
    "$environment/bin/takler-server" --help > /dev/null
    "$environment/bin/takler-client-py" --help > /dev/null
    "$environment/bin/takler-client-py" server-status --help > /dev/null
    "$environment/bin/takler-client-py" recovery inspect --help > /dev/null
    "$environment/bin/takler-client-py" recovery cancel --help > /dev/null
    if [[ "$variant" == tui* || "$variant" == all ]]; then
        "$environment/bin/takler-tui" --help > /dev/null
    fi
    case "$variant" in
        server|http|native|tui-native|all) uv pip uninstall --python "$environment/bin/python" takler-core-native ;;
    esac
    "$environment/bin/python" -I -B scripts/check_installed.py client "$work_dir/$variant.removed"
    uv pip uninstall --python "$environment/bin/python" takler
    "$environment/bin/python" -I -c 'from importlib.util import find_spec; assert all(find_spec(k) is None for k in ("takler", "takler_core_native", "takler_summary_kernel"))'
    for entry in takler-client-py takler-server takler-tui; do
        test ! -e "$environment/bin/$entry"
    done
    echo "$variant wheel install, entry points and uninstall: OK"
done
