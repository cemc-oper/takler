"""Build and smoke-test one interpreter's Takler distributions from the repo root."""

import argparse
from email.parser import BytesHeaderParser
import hashlib
from importlib import import_module, metadata
import json
import os
from pathlib import Path
from shutil import copyfile
import subprocess
import sys
import sysconfig
from tempfile import TemporaryDirectory
from zipfile import BadZipFile, ZipFile

PROJECTS = {
    "takler": ".",
    "takler_core_native": "native/crates/takler-py",
}
CORE = "takler_core_native"
LEGACY = "takler_summary_kernel"
CORE_VERSION = "0.1.8"
LEGACY_APIS = {"0.1.4": 9, "0.1.5": 10}


def inspect_install(modules):
    records = {}
    for name in modules:
        module = import_module(name)
        origin = Path(module.__file__).resolve().relative_to(Path(sys.prefix).resolve())
        record = {"version": metadata.version(name), "origin": origin.as_posix()}
        if name == CORE:
            from takler._native.capabilities import (
                supports_embedded,
                supports_service,
                supports_summary,
            )

            if record["version"] != CORE_VERSION or not supports_service(module):
                raise RuntimeError("incompatible Core service API or version")
            if not supports_summary(module):
                raise RuntimeError("incompatible combined Summary API")
            if not supports_embedded(module):
                raise RuntimeError("incompatible embedded server API")
            binary = Path(module.takler_core_native.__file__).resolve()
            if binary.parent != Path(module.__file__).resolve().parent:
                raise RuntimeError("Core library outside the installed package")
            record.update(
                service_api=module.SERVICE_API,
                summary_api=module.SUMMARY_API,
                embedded_api=module.EMBEDDED_API,
                library=binary.relative_to(Path(sys.prefix).resolve()).as_posix(),
                library_sha256=sha256(binary),
            )
        elif name != "takler":
            raise ValueError(f"Unexpected distribution {name}")
        records[name] = record
    return records


def sha256(path):
    with path.open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


def native_target():
    return {
        "implementation": sys.implementation.name,
        "python": f"{sys.version_info.major}.{sys.version_info.minor}",
        "abi": sysconfig.get_config_var("SOABI"),
        "platform": sysconfig.get_platform(),
    }


def selected_packages(client_only):
    return ("takler",) if client_only else tuple(PROJECTS)


def _check_wheel(path, name, record, core_version, legacy, target):
    with ZipFile(path) as archive:
        version = record["version"]
        prefix = f"{name}-{version}"
        metadata = BytesHeaderParser().parsebytes(
            archive.read(f"{prefix}.dist-info/METADATA")
        )
        if metadata["Name"].replace("-", "_") != name or metadata["Version"] != version:
            raise ValueError(f"Distribution metadata mismatch in {path.name}")
        tags = BytesHeaderParser().parsebytes(archive.read(f"{prefix}.dist-info/WHEEL"))
        tag = tags["Tag"]
        if not tag or path.name != f"{prefix}-{tag}.whl":
            raise ValueError(f"Wheel tag mismatch in {path.name}")
        if name == "takler":
            if tag != "py3-none-any":
                raise ValueError(f"Expected a portable main wheel in {path.name}")
            requires = metadata.get_all("Requires-Dist", [])
            for extra in ("server",) if legacy else ("server", "native"):
                if (
                    f'takler-core-native=={core_version}; extra == "{extra}"'
                    not in requires
                ):
                    raise ValueError(
                        f"Incorrect Core dependency for {extra} in {path.name}"
                    )
        else:
            python = "cp" + target["python"].replace(".", "")
            if not tag.startswith(f"{python}-{python}-"):
                raise ValueError(f"Wrong Python ABI in {path.name}")
            if not legacy:
                lib = Path(record["library"])
                if lib.parent.name != name or lib.is_absolute() or ".." in lib.parts:
                    raise ValueError(f"Invalid library path in {path.name}")
                data = archive.read(f"{name}/{lib.name}")
                if hashlib.sha256(data).hexdigest() != record["library_sha256"]:
                    raise ValueError(f"Native payload mismatch in {path.name}")


def verify(output, client_only=False, *, legacy=False, expected_target=None):
    """Verify a trusted local manifest. Historical bundles require explicit opt-in."""
    manifest = json.loads((output / "manifest.json").read_text(encoding="utf-8"))
    records = manifest["packages"]
    if (legacy and "format" in manifest) or (
        not legacy and manifest.get("format") != 2
    ):
        raise ValueError("Wrong manifest format. Use --verify --legacy only for S4/S5.")
    target = expected_target or native_target()
    if not client_only and manifest.get("target") != target:
        raise ValueError(
            f"Native wheels target {manifest.get('target')}, expected {target}. "
            "Build a fresh directory with the target Python or use --client-only."
        )
    expected = {"takler", CORE, LEGACY} if legacy else set(PROJECTS)
    if set(records) != expected and not (client_only and set(records) == {"takler"}):
        raise ValueError(f"Unexpected package set: {sorted(records)}")
    core_version = CORE_VERSION
    if legacy:
        core_version = records.get(CORE, {}).get("version", "0.1.5")
        if core_version not in LEGACY_APIS:
            raise ValueError("Unknown historical Core version")
    if CORE in records:
        core = records[CORE]
        if core["version"] != core_version or core["service_api"] != (
            LEGACY_APIS[core_version] if legacy else 10
        ):
            raise ValueError("Mismatched Core release or service API")
        if legacy:
            if records[LEGACY]["version"] != "0.1.0" or records[LEGACY]["api"] != 1:
                raise ValueError("Mismatched historical Summary API")
        elif type(core.get("summary_api")) is not int or core["summary_api"] != 1:
            raise ValueError("Missing or incompatible combined Summary API")
        elif type(core.get("embedded_api")) is not int or core["embedded_api"] != 2:
            raise ValueError("Missing or incompatible embedded server API")
    for name in ("takler",) if client_only else records:
        record = records[name]
        matches = list(output.glob(f"{name}-*.whl"))
        if len(matches) != 1 or matches[0].name != record["wheel"]:
            raise ValueError(f"Expected one matching {name} wheel in {output}.")
        path = matches[0]
        if path.is_symlink() or not path.is_file() or sha256(path) != record["sha256"]:
            raise ValueError(f"Cannot verify {path.name}. Check the local build.")
        _check_wheel(path, name, record, core_version, legacy, target)
    extra = {p.name for p in output.glob("*.whl")} - {
        r["wheel"] for r in records.values()
    }
    if extra:
        raise ValueError(f"Unexpected wheel files: {sorted(extra)}")
    sums = (output / "SHA256SUMS").read_text().splitlines()
    if sorted(sums) != sorted(f"{r['sha256']}  {r['wheel']}" for r in records.values()):
        raise ValueError("SHA256SUMS does not match manifest.json")
    return manifest


def build(output, client_only=False, *, main_wheel=None):
    output.mkdir(parents=True, exist_ok=False)
    python = sys.executable
    subprocess.run(["uv", "lock", "--check", "--python", python], check=True)
    wheels = {}
    for name in selected_packages(client_only):
        if name == "takler" and main_wheel is not None:
            if (
                not main_wheel.match("takler-*-py3-none-any.whl")
                or main_wheel.is_symlink()
            ):
                raise ValueError("Expected a portable Takler wheel from the main build")
            wheels[name] = output / main_wheel.name
            copyfile(main_wheel, wheels[name])
            continue
        project = PROJECTS[name]
        subprocess.run(
            [
                "uv",
                "build",
                "--wheel",
                "--python",
                python,
                "--out-dir",
                output,
                project,
            ],
            check=True,
            env={**os.environ, "PYO3_PYTHON": python},
        )
        (wheels[name],) = output.glob(f"{name}-*.whl")

    with TemporaryDirectory() as tmp:
        env = Path(tmp) / "env"
        subprocess.run(["uv", "venv", "--python", python, env], check=True)
        target = env / ("Scripts/python.exe" if os.name == "nt" else "bin/python")
        constraints = Path(tmp) / "runtime.txt"
        subprocess.run(
            [
                "uv",
                "export",
                "--locked",
                "--no-default-groups",
                "--no-emit-project",
                "--no-hashes",
                "--output-file",
                constraints,
            ],
            stdout=subprocess.DEVNULL,
            check=True,
        )
        subprocess.run(
            [
                "uv",
                "pip",
                "install",
                "--python",
                target,
                "-c",
                constraints,
                *wheels.values(),
            ],
            check=True,
        )
        subprocess.run(["uv", "pip", "check", "--python", target], check=True)
        records = json.loads(
            subprocess.check_output(
                [target, "-I", "-B", __file__, "--inspect", *wheels]
            )
        )

    for name, path in wheels.items():
        records[name].update(wheel=path.name, sha256=sha256(path))
    manifest = {
        "format": 2,
        "python": sys.version.split()[0],
        "target": native_target(),
        "packages": records,
        "locks": {
            name: sha256(Path(name)) for name in ("uv.lock", "native/Cargo.lock")
        },
    }
    if Path(".git").exists():
        manifest["commit"] = subprocess.check_output(
            ["git", "rev-parse", "HEAD"], text=True
        ).strip()
    (output / "manifest.json").write_text(
        json.dumps(manifest, indent=2) + "\n", encoding="utf-8"
    )
    (output / "SHA256SUMS").write_text(
        "".join(f"{item['sha256']}  {item['wheel']}\n" for item in records.values()),
        encoding="utf-8",
    )
    verify(output, client_only)


if __name__ == "__main__":
    if sys.argv[1:2] == ["--inspect"]:
        print(json.dumps(inspect_install(sys.argv[2:])))
    else:
        parser = argparse.ArgumentParser(description=__doc__)
        parser.add_argument(
            "output", type=Path, help="wheel directory outside the checkout"
        )
        parser.add_argument(
            "--main-wheel",
            type=Path,
            help="reuse a verified main build when building a native pair",
        )
        selection = parser.add_mutually_exclusive_group()
        selection.add_argument("--without-summary", action="store_true")
        selection.add_argument("--client-only", action="store_true")
        parser.add_argument(
            "--verify",
            action="store_true",
            help="check an existing build without installing",
        )
        parser.add_argument(
            "--legacy",
            action="store_true",
            help="verify an archived S4 or S5 wheel set",
        )
        args = parser.parse_args()
        if args.main_wheel and (args.verify or args.client_only):
            parser.error("--main-wheel is only for building native pairs")
        if args.without_summary:
            parser.error(
                "Core now includes Summary. Omit --without-summary or use --client-only."
            )
        if args.legacy and not args.verify:
            parser.error("--legacy is only supported with --verify")
        try:
            if args.verify:
                verify(args.output.resolve(), args.client_only, legacy=args.legacy)
            else:
                build(
                    args.output.resolve(), args.client_only, main_wheel=args.main_wheel
                )
        except (
            OSError,
            BadZipFile,
            ValueError,
            KeyError,
            TypeError,
            AttributeError,
        ) as error:
            parser.error(f"Invalid wheel directory or manifest. {error}")
