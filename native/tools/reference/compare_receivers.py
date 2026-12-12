"""Compare trusted local old/new wheels with the same pure Python client tests."""

import argparse
import hashlib
import os
from pathlib import Path
import subprocess
import sys
import tempfile
from zipfile import ZipFile


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("original", type=Path)
    parser.add_argument("candidate", type=Path)
    args = parser.parse_args()
    for name, wheel in (("old", args.original), ("new", args.candidate)):
        print(name, hashlib.sha256(wheel.read_bytes()).hexdigest(), flush=True)
        with tempfile.TemporaryDirectory() as directory:
            with ZipFile(wheel) as archive:
                archive.extractall(directory)
            env = {
                **os.environ,
                "PYTHONPATH": directory,
                "PYTHONDONTWRITEBYTECODE": "1",
            }
            for command in (
                [
                    "-c",
                    "import takler_summary_kernel as k, pathlib, sys; "
                    "assert k.API_VERSION == 1 and pathlib.Path(k.__file__).is_relative_to(sys.argv[1])",
                    directory,
                ],
                ["native/tools/reference/summary.py", "native"],
                [
                    "-m",
                    "pytest",
                    "-q",
                    "tests/unit/client/test_summary_native.py",
                    "tests/unit/client/test_summary_transport.py",
                ],
            ):
                subprocess.run([sys.executable, *command], env=env, check=True)


if __name__ == "__main__":
    main()
