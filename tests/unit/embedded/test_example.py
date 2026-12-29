"""Run both paths of the installed-style example in a clean working directory."""

from pathlib import Path
import subprocess
import sys

import pytest


@pytest.mark.parametrize("options", [[], ["--empty"]])
def test_embedded_workflow_example(tmp_path, options):
    script = Path(__file__).resolve().parents[3] / "doc/examples/embedded/workflow.py"
    result = subprocess.run(
        [sys.executable, "-B", str(script), *options],
        cwd=tmp_path,
        check=True,
        text=True,
        capture_output=True,
        timeout=20,
    )
    assert result.stdout.splitlines() == [
        "/forecast/check {'cycle': '00'}",
        "/forecast/model {'hours': 3}",
        "/forecast/publish {'published': True}",
    ]
