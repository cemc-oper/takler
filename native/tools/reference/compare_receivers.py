"""Compare S5 standalone and combined Core wheels with the same Python sources."""

import argparse
import hashlib
import os
from pathlib import Path
import subprocess
import sys
import tempfile


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("original", type=Path)
    parser.add_argument("candidate", type=Path)
    args = parser.parse_args()
    with tempfile.TemporaryDirectory() as tmp:
        root = Path(tmp)
        deps = root / "requirements.txt"
        subprocess.run(
            [
                "uv",
                "export",
                "--locked",
                "--no-default-groups",
                "--group",
                "test",
                "--extra",
                "http",
                "--no-emit-project",
                "--output-file",
                deps,
            ],
            stdout=subprocess.DEVNULL,
            check=True,
        )
        for mode, wheel, module in (
            ("standalone", args.original, "takler_summary_kernel"),
            ("combined", args.candidate, "takler_core_native"),
        ):
            print(mode, hashlib.sha256(wheel.read_bytes()).hexdigest(), flush=True)
            env = root / mode
            subprocess.run(["uv", "venv", "--python", sys.executable, env], check=True)
            python = env / ("Scripts/python.exe" if os.name == "nt" else "bin/python")
            subprocess.run(
                ["uv", "pip", "install", "--python", python, "-r", deps, wheel],
                check=True,
            )
            options = {
                **os.environ,
                "PYTHONPATH": str(Path("src").resolve()),
                "PYTHONNOUSERSITE": "1",
                "TAKLER_TEST_RECEIVER": mode,
            }
            for command in (
                [
                    "-c",
                    "import importlib, pathlib, sys; "
                    "binding = importlib.import_module(sys.argv[1]); "
                    "assert pathlib.Path(binding.__file__).resolve().is_relative_to(sys.prefix)",
                    module,
                ],
                ["native/tools/reference/summary.py", mode],
                [
                    "-m",
                    "pytest",
                    "-q",
                    "tests/unit/client/test_summary_native.py",
                    "tests/unit/client/test_summary_transport.py",
                ],
            ):
                subprocess.run([python, "-B", *command], env=options, check=True)


if __name__ == "__main__":
    main()
