"""Classify pinned copies of the two API 10 manifests for offline handoff.

Only release metadata is read here. Operators must independently verify the
wheel set and the actual service processes before presenting either digest.
"""

from hashlib import sha256
from pathlib import Path
import re

from .storage import decode, private_read, require

MAIN = "takler"
CORE = "takler_core_native"
LEGACY = "takler_summary_kernel"


def _hex(value, length=64):
    return isinstance(value, str) and bool(re.fullmatch(f"[0-9a-f]{{{length}}}", value))


def _release(path: Path, expected: str):
    require(isinstance(path, Path) and _hex(expected))
    raw = private_read(path, 65536)
    require(sha256(raw).hexdigest() == expected)
    doc = decode(raw)
    target = doc["target"]
    minor = target["python"]
    require(minor in ("3.11", "3.12", "3.13", "3.14"))
    tag = "cp" + minor.replace(".", "")
    abi = f"cpython-{tag[2:]}-x86_64-linux-gnu"
    require(
        target
        == dict(
            implementation="cpython", python=minor, abi=abi, platform="linux-x86_64"
        )
        and isinstance(doc["python"], str)
        and doc["python"].startswith(minor + ".")
        and isinstance(doc["locks"], dict)
        and set(doc["locks"]) == {"uv.lock", "native/Cargo.lock"}
        and all(_hex(value) for value in doc["locks"].values())
    )
    packages = doc["packages"]
    main, core = packages[MAIN], packages[CORE]
    require(type(core["service_api"]) is int and core["service_api"] == 10)
    prefix = f"lib/python{minor}/site-packages/"
    if core["version"] == "0.1.5":
        require(
            set(packages) == {MAIN, CORE, LEGACY}
            and "format" not in doc
            and "summary_api" not in core
            and packages[LEGACY]["version"] == "0.1.0"
            and type(packages[LEGACY]["api"]) is int
            and packages[LEGACY]["api"] == 1
        )
        label = "S5"
    else:
        require(
            set(packages) == {MAIN, CORE}
            and core["version"] == "0.1.6"
            and type(doc["format"]) is int
            and doc["format"] == 2
            and _hex(doc["commit"], 40)
            and type(core["summary_api"]) is int
            and core["summary_api"] == 1
            and core["library"] == f"{prefix}{CORE}/{CORE}.{abi}.so"
            and _hex(core["library_sha256"])
        )
        label = "S6"
    require(
        isinstance(main["version"], str)
        and re.fullmatch("[A-Za-z0-9.+_]+", main["version"])
    )
    for name, item in packages.items():
        tags = "py3-none-any" if name == MAIN else f"{tag}-{tag}-linux_x86_64"
        require(
            item["origin"] == f"{prefix}{name}/__init__.py"
            and item["wheel"] == f"{name}-{item['version']}-{tags}.whl"
            and _hex(item["sha256"])
        )
    return label, target, main, core


def releases(source, source_build, target, target_build):
    """Return the exact direction or fail closed for an unrecognized pair."""
    try:
        left, source_abi, source_main, source_core = _release(source, source_build)
        right, target_abi, target_main, target_core = _release(target, target_build)
        require(
            left != right
            and source_abi == target_abi
            and source_main["version"] != target_main["version"]
            and source_main["sha256"] != target_main["sha256"]
            and source_core["sha256"] != target_core["sha256"]
        )
    except (KeyError, TypeError, ValueError, OSError):
        return None
    return left, right
