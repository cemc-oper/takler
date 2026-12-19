"""Run the local examples unchanged, including real Python CLI child reports."""

import os
from pathlib import Path
import subprocess
import sys

import pytest


EXAMPLES = Path(__file__).resolve().parents[3] / "doc/examples/getting_started"


def _run_example(tmp_path, filename, *args):
    env = os.environ.copy()
    env["PATH"] = os.pathsep.join([str(Path(sys.executable).parent), env["PATH"]])
    env["TMPDIR"] = str(tmp_path)
    result = subprocess.run(
        [sys.executable, "-B", str(EXAMPLES / filename), *args],
        cwd=tmp_path,
        env=env,
        text=True,
        capture_output=True,
        timeout=60,
    )
    assert result.returncode == 0, result.stderr
    assert not list(tmp_path.glob("**/demo.check*"))
    return result.stdout.splitlines()


@pytest.mark.integration
@pytest.mark.parametrize("args", [(), ("--empty",)], ids=["preloaded", "empty"])
def test_first_workflow(args, tmp_path):
    lines = _run_example(tmp_path, "first_workflow.py", *args)
    assert lines.count("/demo/hello complete") == 1
    assert lines.count("Restored /demo/hello complete") == 1
    assert lines.count("Hello from Takler") == 1


@pytest.mark.integration
def test_event_wakeup_example(tmp_path):
    lines = _run_example(tmp_path, "event_wakeup.py")
    assert [line for line in lines if line.startswith("/demo/")] == [
        "/demo/hello complete 1",
        "/demo/again complete 1",
    ]


@pytest.mark.integration
@pytest.mark.skipif(os.name != "posix", reason="template checks require POSIX")
def test_observe_result_example(tmp_path):
    lines = _run_example(tmp_path, "observe_result.py")
    assert "preflight passed" in lines
    assert "observation success required_complete" in lines
    assert lines.count("/demo/hello complete reported_complete") == 1
    assert lines.count("Hello from Takler") == 1
    assert not list(tmp_path.rglob("*.job*"))
