#!/usr/bin/env bash
# Upgrade an archived S5 installation using trusted, pre-verified wheel directories.
set -euo pipefail
umask 077
root=$(realpath "${1:?new wheel sets}")
minor=${2:?Python minor version}
old=$(realpath "${3:?archived S5 wheel sets}")/$minor
dist="$root/$minor"
work=$(mktemp -d "${TMPDIR:-/tmp}/takler-upgrade.XXXXXXXX")
echo "Evidence $work"
uv venv --offline --python "$minor" "$work/env"
p="$work/env/bin/python"
"$p" -IB scripts/build_wheels.py "$dist" --verify
"$p" -IB scripts/build_wheels.py "$old" --verify --legacy
probe() {
    "$p" -IB native/tools/release/installed.py "$work" "$@"
}
install_wheel() {
    uv pip install --offline --python "$p" --no-deps --reinstall "$@"
}
uv pip install --offline --python "$p" -r "$root/runtime.txt" "$old"/*.whl
uv pip check --python "$p"
probe old --receiver standalone
install_wheel "$dist"/takler-*.whl
probe python
if [[ -n "${4:-}" ]]; then
    legacy=$(realpath "$4")/$minor
    "$p" -IB scripts/build_wheels.py "$legacy" --verify --legacy
    install_wheel "$legacy"/takler_core_native-*.whl
    probe stale
fi
install_wheel "$dist"/takler_core_native-*.whl
probe incompatible
probe default --receiver combined
test -s "$work/state.check.b"
uv pip uninstall --python "$p" takler-summary-kernel
probe rust --receiver combined
probe default --receiver mismatched
uv pip uninstall --python "$p" takler-core-native
probe missing
install_wheel "$dist"/takler_core_native-*.whl
probe default --receiver combined
uv pip check --python "$p"
"$p" -IB native/tools/release/transitions.py "$work" "$dist" "$old"
# Roll back the entire environment using independent copies of the final pair.
mkdir "$work/rollback"
cp "$work/state.check" "$work/state.check.b" "$work/rollback/"
sha256sum "$work/state.check" "$work/state.check.b" > "$work/before.sha256"
uv venv --offline --python "$minor" "$work/rollback/env"
rollback="$work/rollback/env/bin/python"
uv pip install --offline --python "$rollback" -r "$root/runtime.txt" "$old"/*.whl
uv pip check --python "$rollback"
"$rollback" -IB native/tools/release/installed.py "$work/rollback" rollback --receiver standalone
sha256sum -c "$work/before.sha256"
