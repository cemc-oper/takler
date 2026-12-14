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
install_wheel "$dist"/candidate/takler_summary_kernel-*.whl
probe python --native-client
uv pip uninstall --python "$p" takler-summary-kernel
probe python
# Optionally exercise a real API 1 installation before replacing it with API 3.
if [[ -n "$legacy" ]]; then
    install_wheel "$legacy/$minor"/candidate/takler_core_native-*.whl
    probe stale
    probe python
fi
install_wheel "$dist"/candidate/takler_core_native-*.whl
probe incompatible
probe default
probe rust
install_wheel "$dist"/candidate/takler_summary_kernel-*.whl
probe rust --native-client
probe rust --native-client
probe rust --mismatched-client
probe default --native-client
uv pip uninstall --python "$p" takler-core-native
probe missing
probe python --native-client
install_wheel "$dist"/candidate/takler_core_native-*.whl
probe rust --native-client
uv pip check --python "$p"
