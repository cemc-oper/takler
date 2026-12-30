"""Run each example directly and through an empty service in a clean directory."""

from pathlib import Path
import subprocess
import sys

import pytest


@pytest.mark.parametrize(
    ("filename", "expected"),
    [
        (
            "workflow.py",
            [
                "/forecast/check {'cycle': '00'}",
                "/forecast/model {'hours': 3}",
                "/forecast/publish {'published': True}",
            ],
        ),
        ("process_flow.py", ["2666664666667000000"]),
        ("paused.py", ["Checks complete, publication paused", "published 06"]),
        ("receipts.py", ["forecast/20260101/06  2 attempts  1 delivery"]),
        ("recovery.py", ["{'published': True}"]),
        ("watch.py", ["queued", "complete"]),
        (
            "export.py",
            ["takler.public 2", "/forecast complete", "/forecast/publish complete"],
        ),
        (
            "flow_batch.py",
            [
                "/products/h06 2026-01-01T06:00:00+00:00",
                "/products/h12 2026-01-01T12:00:00+00:00",
            ],
        ),
    ],
)
@pytest.mark.parametrize("options", [[], ["--empty"]])
def test_embedded_workflow_example(tmp_path, filename, expected, options):
    script = Path(__file__).resolve().parents[3] / "doc/examples/embedded" / filename
    result = subprocess.run(
        [sys.executable, "-B", str(script), *options],
        cwd=tmp_path,
        check=True,
        text=True,
        capture_output=True,
        timeout=20,
    )
    assert result.stdout.splitlines() == expected
