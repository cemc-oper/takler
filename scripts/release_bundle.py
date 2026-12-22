"""Index all four tested ABI pairs for one Linux x86-64 release directory."""

import argparse
from email.parser import BytesHeaderParser
import json
from pathlib import Path
import re
import tarfile
from zipfile import BadZipFile

from build_wheels import CORE, sha256, verify

MINORS = ("3.11", "3.12", "3.13", "3.14")
PLATFORM = "linux-x86_64"


def target_for(minor):
    return {
        "implementation": "cpython",
        "python": minor,
        "abi": f"cpython-{minor.replace('.', '')}-x86_64-linux-gnu",
        "platform": PLATFORM,
    }


def check_main(main, version, digest, commit, tagged):
    base = f"takler-{version}"
    wheel = main / f"{base}-py3-none-any.whl"
    source = main / f"{base}.tar.gz"
    files = {
        p
        for p in main.iterdir()
        if p.name not in {".gitignore", "release-manifest.json"}
    }
    if files != {wheel, source} or any(
        p.is_symlink() or not p.is_file() for p in files
    ):
        raise ValueError("Expected exactly one matching main wheel and sdist")
    hashes = {p.name: sha256(p) for p in files}
    if hashes[wheel.name] != digest:
        raise ValueError("Main wheel differs from paired wheels")
    with tarfile.open(source, "r:gz") as archive:
        with archive.extractfile(f"{base}/PKG-INFO") as stream:
            meta = BytesHeaderParser().parse(stream)
        if meta["Name"] != "takler" or meta["Version"] != version:
            raise ValueError("Source distribution metadata mismatch")
    proof = main / "release-manifest.json"
    if tagged or proof.exists():
        release = json.loads(proof.read_text())
        if release["commit"] != commit or release["artifacts"] != hashes:
            raise ValueError("Tagged release manifest mismatch")
        hashes[proof.name] = sha256(proof)
    return hashes


def collect(root, commit, *, tagged=False):
    if not re.fullmatch("[0-9a-f]{40}", commit):
        raise ValueError("Expected the full source commit")
    locks = {name: sha256(Path(name)) for name in ("uv.lock", "native/Cargo.lock")}
    targets = {}
    master = None
    for minor in MINORS:
        directory = root / minor
        target = target_for(minor)
        if directory.is_symlink():
            raise ValueError("Each target needs its own directory")
        manifest = verify(directory, expected_target=target)
        if manifest.get("commit") != commit or not manifest["python"].startswith(
            minor + "."
        ):
            raise ValueError(f"Wrong source or interpreter for {minor}")
        main = manifest["packages"]["takler"]
        if master is None:
            master = (main["version"], main["sha256"])
        if (main["version"], main["sha256"]) != master or manifest["locks"] != locks:
            raise ValueError(f"Inconsistent main wheel or locks for {minor}")
        native = manifest["packages"][CORE]
        suffix = f"-{target['platform'].replace('-', '_')}.whl"
        if not native["wheel"].endswith(suffix) or not native["library"].endswith(
            f".{target['abi']}.so"
        ):
            raise ValueError(f"Wrong platform or ABI for {minor}")
        targets[minor] = {
            "target": target,
            "manifest_sha256": sha256(directory / "manifest.json"),
            "native": native,
        }
    return {
        "format": 1,
        "commit": commit,
        "platform": PLATFORM,
        "locks": locks,
        "main": check_main(root / "main", *master, commit, tagged),
        "targets": targets,
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("root", type=Path)
    parser.add_argument("--commit", required=True)
    parser.add_argument(
        "--tagged",
        action="store_true",
        help="require the checked release_gate.py manifest",
    )
    parser.add_argument("--verify", action="store_true")
    args = parser.parse_args()
    index = args.root / "bundle.json"
    try:
        data = collect(args.root, args.commit, tagged=args.tagged)
        if args.verify:
            if json.loads(index.read_text()) != data:
                raise ValueError("Delivery index does not match the build")
        else:
            with index.open("x") as stream:
                json.dump(data, stream, sort_keys=True, indent=2)
                stream.write("\n")
    except (
        ValueError,
        KeyError,
        OSError,
        TypeError,
        AttributeError,
        BadZipFile,
        tarfile.TarError,
    ) as exc:
        parser.error(str(exc))
    print(f"Checked {PLATFORM} for {', '.join(MINORS)} at {args.commit}")


if __name__ == "__main__":
    main()
