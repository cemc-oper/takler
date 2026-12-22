#!/usr/bin/env bash
# Rehearse a binding change in two private copies of a verified source revision.
set -euo pipefail
umask 077
dist=$(realpath "${1:?supply the verified CPython 3.14 pair}")
python=$(uv python find --system 3.14)
"$python" -IB scripts/build_wheels.py "$dist" --verify
commit=$("$python" -IB -c 'import json, sys; print(json.load(open(sys.argv[1]))["commit"])' "$dist/manifest.json")
[[ "$commit" =~ ^[0-9a-f]{40}$ ]]
root=$(mktemp -d "${TMPDIR:-/tmp}/takler-cache.XXXXXXXX")
echo "Evidence $root"
export CARGO_NET_OFFLINE=true UV_OFFLINE=true
unset UV_PROJECT_ENVIRONMENT
binding=native/crates/takler-py/src/summary.rs
for name in same clean; do
    mkdir "$root/$name"
    git archive "$commit" pyproject.toml uv.lock README.md native/Cargo.lock native/Cargo.toml native/crates |
        tar -x -C "$root/$name"
done

probe_cache() {
    local base="$root/$1" id="$2" marker="$3" p
    p="$base/.venv/bin/python"
    sha256sum "$base/$binding" > "$root/$id.source"
    CARGO_TARGET_DIR="$base/target" uv sync --locked --project "$base" --python "$python" \
        --no-default-groups --extra native --no-install-project -v > "$root/$id.build" 2>&1
    cp "$base"/.venv/lib/python3.14/site-packages/takler_core_native-*.dist-info/uv_cache.json "$root/$id.cache"
    uv pip install --offline --no-deps --python "$p" "$dist"/takler-*.whl
    uv pip check --python "$p"
    "$p" -IB - "$marker" > "$root/$id.binary" <<'PY'
from hashlib import file_digest
from pathlib import Path
import sys
import takler_core_native as core
assert getattr(core.summary, "CACHE_PROBE", "absent") == sys.argv[1]
lib = Path(core.takler_core_native.__file__).resolve()
assert lib.is_relative_to(Path(sys.prefix).resolve())
with lib.open("rb") as stream:
    print(file_digest(stream, "sha256").hexdigest())
PY
    "$p" -IB scripts/check_installed.py native "$root/$id.check"
}

probe_cache same original absent
probe_cache same cached absent
cmp "$root/original.cache" "$root/cached.cache"
cmp "$root/original.binary" "$root/cached.binary"
if grep -q 'Building takler-core-native' "$root/cached.build"; then exit 1; fi
for name in same clean; do
    sed -i '/m.add_class::<Kernel>()?;/a\    m.add("CACHE_PROBE", "changed")?;' "$root/$name/$binding"
done
cmp "$root/same/$binding" "$root/clean/$binding"
probe_cache same incremental changed
probe_cache clean fresh changed
if cmp -s "$root/cached.cache" "$root/incremental.cache"; then exit 1; fi
if cmp -s "$root/cached.binary" "$root/incremental.binary"; then exit 1; fi
grep -q 'Building takler-core-native' "$root/incremental.build"
echo "PASS changed binding rebuilt and loaded in incremental and clean environments"
