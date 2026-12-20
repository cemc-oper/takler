#!/usr/bin/env bash
# Run from the checkout root against trusted local wheels in a private directory.
set -euo pipefail
umask 077
root=$(realpath "${1:?wheel directory required}")
minor=${2:?Python minor version required}
legacy=${3:-}
dist="$root/$minor"
work=$(mktemp -d "$dist/smoke.XXXXXXXX")
echo "Evidence $work"
uv venv --offline --python "$minor" "$work/env"
p="$work/env/bin/python"
probe() {
    "$p" -I -B native/tools/release/installed.py "$work" "$@"
}
install_wheel() {
    uv pip install --offline --python "$p" --no-deps --reinstall "$@"
}
uv pip install --offline --python "$p" -r "$root/runtime.txt" "$root"/old/takler-*.whl "$dist"/old/takler_summary_kernel-*.whl
uv pip check --python "$p"
probe old --native-client
uv pip install --offline --python "$p" --no-deps --upgrade "$root"/candidate/takler-*.whl
probe python --native-client
probe missing
# Optionally check a previously released service API before installing API 10.
if [[ -n "$legacy" ]]; then
    install_wheel "$legacy/$minor"/candidate/takler_core_native-*.whl
    probe stale
fi
install_wheel "$dist"/candidate/takler_core_native-*.whl
probe incompatible
probe default --native-client
test -s "$work/state.check.b"
probe python --native-client
uv pip uninstall --python "$p" takler-summary-kernel
probe default
probe rust
install_wheel "$dist"/candidate/takler_summary_kernel-*.whl
probe default --native-client
probe rust --native-client
probe default --mismatched-client
uv pip uninstall --python "$p" takler-core-native
probe missing
install_wheel "$dist"/candidate/takler_core_native-*.whl
probe default --native-client
uv pip check --python "$p"
