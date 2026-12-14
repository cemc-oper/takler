"""Build and smoke-test one interpreter's Takler distributions from the repo root."""

import argparse
import hashlib
from importlib import import_module, metadata
import json
import os
from pathlib import Path
import subprocess
import sys
from tempfile import TemporaryDirectory

PROJECTS = {
    "takler": ".",
    "takler_core_native": "native/crates/takler-py",
    "takler_summary_kernel": "native/summary",
}


def inspect_install(modules):
    records = {}
    for name in modules:
        module = import_module(name)
        origin = Path(module.__file__).resolve().relative_to(Path(sys.prefix).resolve())
        record = {"version": metadata.version(name), "origin": origin.as_posix()}
        if name == "takler_core_native":
            record["service_api"] = module.SERVICE_API
            if module.SERVICE_API != 3 or not callable(module.LiveCore):
                raise RuntimeError("incompatible Core service API")
        if name == "takler_summary_kernel":
            record["api"] = module.API_VERSION
            if module.API_VERSION != 1:
                raise RuntimeError("incompatible Summary API")
        records[name] = record
    return records


def sha256(path):
    with path.open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


def build(output, summary):
    output.mkdir(parents=True, exist_ok=False)
    python = sys.executable
    subprocess.run(["uv", "lock", "--check", "--python", python], check=True)
    wheels = {}
    for name, project in PROJECTS.items():
        if not summary and name == "takler_summary_kernel":
            continue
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
        "python": sys.version.split()[0],
        "packages": records,
        "locks": {
            name: sha256(Path(name)) for name in ("uv.lock", "native/Cargo.lock")
        },
    }
    (output / "manifest.json").write_text(
        json.dumps(manifest, indent=2) + "\n", encoding="utf-8"
    )
    (output / "SHA256SUMS").write_text(
        "".join(f"{item['sha256']}  {item['wheel']}\n" for item in records.values()),
        encoding="utf-8",
    )


if __name__ == "__main__":
    if sys.argv[1:2] == ["--inspect"]:
        print(json.dumps(inspect_install(sys.argv[2:])))
    else:
        parser = argparse.ArgumentParser(description=__doc__)
        parser.add_argument(
            "output", type=Path, help="a new directory outside the checkout"
        )
        parser.add_argument("--without-summary", action="store_true")
        args = parser.parse_args()
        build(args.output.resolve(), not args.without_summary)
