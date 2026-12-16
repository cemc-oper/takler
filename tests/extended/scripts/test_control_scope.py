"""The observer preserves dispatch and separates counts from timing samples."""

import json
from pathlib import Path
import subprocess
import sys

import pytest


@pytest.mark.skipif(sys.platform != "linux", reason="requires the Linux raw clock")
@pytest.mark.parametrize(
    "layout, fallback", [("fixed", False), ("first", True), ("last", False)]
)
def test_scope_census_and_warmup(layout, fallback):
    result = subprocess.run(
        [
            sys.executable,
            "-B",
            str(Path(__file__).resolve().parents[3] / "scripts/control_scope.py"),
            "--leaves",
            "102",
            "--layout",
            layout,
            "--level",
            "WARNING",
            "--repeats",
            "1",
            *(["--fallback"] if fallback else []),
        ],
        check=True,
        capture_output=True,
        timeout=30,
        text=True,
    )
    report = json.loads(result.stdout)
    assert report["siblings"] == (2 if layout == "fixed" else 3)
    counts = report["counts"]
    assert len(counts) == 6
    assert counts["write"]["paths"] == ["/f/focus/task"]
    assert all(not row["installs"] and not row["rebuilds"] for row in counts.values())
    assert all(row["index_reused"] for row in counts.values())
    assert len(report["samples"]) == 2 * len(counts)
    for sample in report["samples"]:
        assert sample["round"] in (0, 1)
        assert sample["elapsed_ms"] >= 0 and sample["ready_ms"] >= 0
        assert sample["binding_calls"] == counts[sample["name"]]["binding_calls"]
    if fallback:
        assert counts["requeue_same"]["snapshots"] == 2
        assert counts["force_same"]["effect"] == "applied"
    else:
        for name in ("force", "requeue"):
            assert counts[name]["snapshots"] == counts[name + "_same"]["snapshots"] == 0
            assert counts[name]["effect"] == "applied"
            assert counts[name + "_same"]["effect"] == "none"
        for name, row in counts.items():
            changed = name not in ("force_same", "requeue_same")
            paths = ["/f/focus/task"] if changed else []
            assert row["paths"] == row["changes"] == paths
            assert (
                row["captures"]
                == row["copied_shards"]
                == row["revisions"]
                == len(paths)
            )
            assert row["publishes"] == int(name != "force_same")
            assert row["marks"] == (2 if name == "force" else len(paths))
