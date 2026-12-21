"""Keep both documented decision paths runnable with an installed service."""

import json
import os
from pathlib import Path
import subprocess
import sys

import pytest


@pytest.mark.skipif(
    not sys.platform.startswith("linux"), reason="local Linux receipt source"
)
@pytest.mark.parametrize(
    ("args", "outcome", "other"),
    [
        (("--blocked",), "BLOCKED submitter_unfenced", "RESUMED verified"),
        ((), "RESUMED verified", "BLOCKED submitter_unfenced"),
    ],
)
def test_operator_drill(tmp_path, args, outcome, other):
    example = Path(__file__).resolve().parents[3] / "doc/examples/recovery/drill.py"
    result = subprocess.run(
        [sys.executable, "-IB", example, *args],
        text=True,
        capture_output=True,
        cwd=tmp_path,
        env=dict(os.environ, TMPDIR=str(tmp_path)),
        timeout=35,
        check=True,
    )
    lines = result.stdout.splitlines()
    assert lines.count(outcome) == 1 and other not in result.stdout
    replies = [json.loads(line) for line in lines if line.startswith("{")]
    assert [r["flag"] for r in replies] == ([33] if args else [33, 0])
    assert replies[0]["status"] == "halted" and "recovery" in replies[0]["halt_causes"]
    if not args:
        assert replies[1]["status"] == "running" and not replies[1]["halt_causes"]
    assert not list(tmp_path.iterdir())
