"""Verify the private S6 media against a separately trusted checkout.

Use Python -I for an installed role. No packages from the media are installed,
executed or placed on sys.path by this checker.
"""

import argparse
from hashlib import file_digest, sha256
from importlib import import_module, metadata, util
import json
from pathlib import Path
import sys
import sysconfig
from zipfile import BadZipFile, ZipFile

PINS = Path(__file__).resolve().parents[1] / "native/tests/s6-release.json"
MAIN = "takler"
CORE = "takler_core_native"
SUMMARY = "takler_summary_kernel"
ROLES = {
    "client": (MAIN,),
    "native": (MAIN, CORE),
    "s5-service": (MAIN, CORE),
    "s5": (MAIN, CORE, SUMMARY),
}


def digest(path):
    with path.open("rb") as stream:
        return file_digest(stream, "sha256").hexdigest()


def verify_media(root, pins):
    index = root / "SHA256SUMS"
    if (
        index.is_symlink()
        or not index.is_file()
        or digest(index) != pins["index_sha256"]
    ):
        raise ValueError("Untrusted media index")
    # Derive names from the actual tree. Never follow a path taken from a list.
    rows = []
    for item in sorted(root.rglob("*"), key=lambda p: p.relative_to(root).as_posix()):
        if item.is_symlink():
            raise ValueError("Unexpected link in media")
        if item == index or item.is_dir():
            continue
        name = item.relative_to(root).as_posix()
        if not item.is_file() or "\n" in name or "\r" in name:
            raise ValueError("Unexpected media entry")
        rows.append(f"{digest(item)}  {name}\n")
    if (
        len(rows) != pins["files"]
        or sha256("".join(rows).encode()).hexdigest() != pins["index_sha256"]
    ):
        raise ValueError("Media content or file set changed")


def verify_payload(directory, record, name, origin):
    wheel = directory / record["wheel"]
    if digest(wheel) != record["sha256"]:
        raise ValueError(f"Wrong wheel for {name}")
    site = origin.parent.parent
    with ZipFile(wheel) as archive:
        members = [
            n
            for n in archive.namelist()
            if n.startswith(name + "/") and not n.endswith("/")
        ]
        actual = set()
        for path in origin.parent.rglob("*"):
            if path.is_symlink():
                raise ValueError(f"Unexpected link inside {name}")
            if path.is_dir() or (
                path.parent.name == "__pycache__" and path.suffix == ".pyc"
            ):
                continue
            if not path.is_file():
                raise ValueError(f"Unexpected entry inside {name}")
            actual.add(path.relative_to(site).as_posix())
        if not members or len(members) != len(actual) or set(members) != actual:
            raise ValueError(f"Unexpected file set for {name}")
        for member in members:
            if archive.read(member) != (site / member).read_bytes():
                raise ValueError(f"Changed installed file: {member}")
    return len(members)


def verify_install(root, role, pins):
    if not sys.flags.isolated:
        raise ValueError("Use the installed interpreter with -I")
    minor = f"{sys.version_info.major}.{sys.version_info.minor}"
    release = "S5" if role.startswith("s5") else "S6"
    directory = (
        root / ("rollback/s5/wheels" if release == "S5" else pins["platform"]) / minor
    )
    path = directory / "manifest.json"
    if digest(path) != pins["targets"][minor][release]:
        raise ValueError("Untrusted interpreter manifest")
    manifest = json.loads(path.read_bytes())
    if manifest["target"]["abi"] != sysconfig.get_config_var("SOABI"):
        raise ValueError("Wrong interpreter ABI")
    prefix = Path(sys.prefix).resolve()
    checked = {}
    for name in (MAIN, CORE, SUMMARY):
        spec = util.find_spec(name)
        versions = [dist.version for dist in metadata.distributions(name=name)]
        if name not in ROLES[role]:
            if spec or versions:
                raise ValueError(f"Unexpected installed distribution: {name}")
            continue
        record = manifest["packages"][name]
        origin = prefix / record["origin"]
        if (
            versions != [record["version"]]
            or not spec
            or not spec.origin
            or Path(spec.origin).resolve() != origin
        ):
            raise ValueError(f"Wrong version or import path for {name}")
        count = verify_payload(directory, record, name, origin)
        checked[name] = dict(version=record["version"], files=count, origin=str(origin))
    # Only import the installed packages after checking every payload.
    for name in checked:
        module = import_module(name)
        origin = Path(checked[name]["origin"])
        if Path(module.__file__).resolve() != origin:
            raise ValueError(f"Unexpected loaded package: {name}")
        if name == MAIN:
            continue
        binary = Path(getattr(module, name).__file__).resolve()
        if binary.parent != origin.parent:
            raise ValueError(f"Unexpected loaded library: {name}")
        checked[name]["library_sha256"] = digest(binary)
        if name == CORE:
            if module.SERVICE_API != 10:
                raise ValueError("Unexpected service API")
            if release == "S6" and (
                module.SUMMARY_API != 1
                or binary != prefix / manifest["packages"][CORE]["library"]
                or digest(binary) != manifest["packages"][CORE]["library_sha256"]
            ):
                raise ValueError("Unexpected combined Core")
        elif module.API_VERSION != 1:
            raise ValueError("Unexpected standalone Summary API")
    return checked


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("root", type=Path)
    parser.add_argument("--installed", choices=ROLES)
    args = parser.parse_args()
    try:
        root = args.root.resolve(strict=True)
        pins = json.loads(PINS.read_bytes())
        verify_media(root, pins)
        result = dict(
            commit=pins["commit"], files=pins["files"], index=pins["index_sha256"]
        )
        if args.installed:
            result["installed"] = verify_install(root, args.installed, pins)
            result["python"] = sys.version.split()[0]
        print(json.dumps(result, indent=2))
    except (
        OSError,
        ValueError,
        KeyError,
        ImportError,
        BadZipFile,
        AttributeError,
    ) as exc:
        parser.error(str(exc))


if __name__ == "__main__":
    main()
