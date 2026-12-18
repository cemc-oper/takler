"""Exercise the diagnostic path on a tiny fixture without a network or timer gate."""

import asyncio
from pathlib import Path
import runpy

import pytest


@pytest.mark.parametrize(
    ("diagnostics", "retain"), [("off", False), ("normal", True), ("detail", True)]
)
def test_monitor_profile_uses_real_pages_and_committed_changes(
    monkeypatch, diagnostics, retain
):
    scripts = Path(__file__).resolve().parents[3] / "scripts"
    monkeypatch.syspath_prepend(str(scripts))
    profile = runpy.run_path(str(scripts / "monitor_profile.py"))["profile"]
    report = asyncio.run(profile(8, diagnostics, 1, retain=retain))
    assert report["reference"]["exact"] and report["nodes"] == 10
    assert report["retained_roots"] == (5 if retain else 0)
    assert report["base"]["pages"] == 1 and report["base"]["records"] == 11
    assert report["visits"] == (16 if diagnostics != "off" else None)
    assert (report["samples"] > 0) == (diagnostics != "off")
    assert report["scans"][0]["slices"] >= 1
    measured = [item for item in report["updates"] if not item["warmup"]]
    assert len(measured) == 8
    for row in measured:
        assert row["rebound"] == (row["kind"] == "inherited")
        assert row["pages"] and row["content_bytes"] > 0
        assert row["request_bytes"] and row["response_bytes"]
        if row["kind"] == "sparse":
            assert (
                row["changed"] == 1 and row["pending"] == 1 and not row["rebuilt_order"]
            )
        elif row["kind"] == "value":
            assert row["changed"] == row["pending"] == 1
        elif row["kind"] == "inherited":
            assert row["changed"] == 9 and row["pending"] == 1
        else:
            assert row["kind"] == "wide" and row["pending"] == row["changed"] == 8
