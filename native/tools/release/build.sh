#!/usr/bin/env bash
# Build from the current clean checkout and the pinned original scheduler.
set -euo pipefail
umask 077
mkdir "${1:?supply an unused private output directory outside the checkout}"
root=$(realpath "$1")
mkdir "$root"/{old,candidate,baseline-src}
git archive 16e11efc9b09c70f59d56f4f0bb162095216852f | tar -xf - -C "$root/baseline-src"
export CARGO_NET_OFFLINE=true
SETUPTOOLS_SCM_PRETEND_VERSION_FOR_TAKLER=0.1.1.dev196+g16e11efc9 uv build --offline --wheel --out-dir "$root/old" "$root/baseline-src"
uv build --offline --wheel --out-dir "$root/candidate"
uv export --locked --offline --no-default-groups --no-emit-project --no-hashes > "$root/runtime.txt"
for minor in 3.11 3.12 3.13 3.14; do
    dest="$root/$minor"
    mkdir -p "$dest"/{old,candidate}
    uv venv --offline --python "$minor" "$dest/env"
    export PYO3_PYTHON="$dest/env/bin/python"
    uv pip install --python "$PYO3_PYTHON" -r "$root/runtime.txt" "$root"/old/takler-*.whl
    uv pip check --python "$PYO3_PYTHON"
    uv build --offline --python "$PYO3_PYTHON" --wheel --out-dir "$dest/old" "$root/baseline-src/native/summary"
    for pkg in native/summary native/crates/takler-py; do
        uv build --offline --python "$PYO3_PYTHON" --wheel --out-dir "$dest/candidate" "$pkg"
    done
done
sha256sum "$root"/{old,candidate}/*.whl "$root"/3.*/{old,candidate}/*.whl > "$root/SHA256SUMS"
