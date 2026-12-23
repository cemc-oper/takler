#!/usr/bin/env bash
# Run from a trusted Takler checkout with the S6 verifier and its independent pins.
set -euo pipefail
umask 077

if [[ $# != 4 || "$2" != /* || "$3" != /* ]]; then
    echo "Usage: bash $0 MEDIA /path/to/python /new/environment ROLE" >&2
    exit 2
fi
media=$(realpath -e -- "$1")
python=$2
dest=$3
role=$4
if [[ -e "$dest" || -L "$dest" || "$(realpath -m -- "$dest")/" == "$media/"* ]]; then
    echo "Choose a new environment outside the installation media" >&2
    exit 2
fi

source_dir=linux-x86_64
check=native
case "$role" in
    client)      packages=(takler); check=client ;;
    tui)         packages=('takler[tui]'); check=client ;;
    http-client) packages=('takler[http]'); check=client ;;
    native)      packages=('takler[native]') ;;
    tui-native)  packages=('takler[tui,native]') ;;
    server)      packages=('takler[server]') ;;
    server-http) packages=('takler[server,http]') ;;
    all)         packages=('takler[server,native,tui,http,log]') ;;
    s5-service|s5)
        source_dir=rollback/s5/wheels
        check=$role
        packages=('takler[server,http]')
        if [[ "$role" == s5 ]]; then
            packages+=(takler-summary-kernel==0.1.0)
        fi
        ;;
    *) echo "Unknown installation role: $role" >&2; exit 2 ;;
esac

"$python" -IB scripts/check_offline_release.py "$media"
minor=$("$python" -IB -c 'import sys; print("%d.%d" % sys.version_info[:2])')
wheels="$media/$source_dir/$minor"
deps="$media/third-party/$minor"
if [[ ! -f "$wheels/manifest.json" || ! -d "$deps" ]]; then
    echo "Missing offline wheels for Python $minor" >&2
    exit 2
fi

# mkdir refuses to reuse any existing environment. Keep failed installs for diagnosis.
mkdir -m 700 -- "$dest"
offline=(uv --offline --no-cache --no-config --no-python-downloads)
"${offline[@]}" venv --no-project --python "$python" "$dest"
py="$dest/bin/python"
"${offline[@]}" pip install --python "$py" --no-index --only-binary :all: \
    --find-links "$deps" --find-links "$wheels" \
    --constraint "$media/third-party/runtime.txt" "${packages[@]}"
"${offline[@]}" pip check --python "$py"
"$py" -IB scripts/check_offline_release.py "$media" --installed "$check"
