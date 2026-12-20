"""Smoke-test the cross-release driver with the current installed server."""

import json
from pathlib import Path
import subprocess
import sys

import pytest

SCRIPTS = Path(__file__).resolve().parents[3] / "scripts"


def run(name, *args, success=True):
    child = subprocess.run(
        [sys.executable, "-IB", SCRIPTS / name, *args],
        capture_output=True,
        text=True,
        timeout=60,
    )
    assert (child.returncode == 0) is success, child.stderr
    return child


@pytest.mark.parametrize("kind", ("T1", "T2", "T3"))
@pytest.mark.parametrize("policy", ("python", "reuse"))
def test_isolated_pair_and_tamper(tmp_path, kind, policy):
    source, dest = tmp_path / "fixture", tmp_path / "run"
    run("checkpoint_corpus.py", source, kind, "8")
    probe = "checkpoint_matrix.py"
    run(probe, "write", source, dest, dest / "write.json", "--validation", policy)
    data = json.loads((dest / "write.json").read_bytes())
    assert len(data["rejected"]) == (22 if kind == "T3" else 15)
    assert data["rejected"]["wrong-credential"] == "invalid_secret"
    for row in data["rows"]:
        assert row["validation"] == (policy if kind == "T1" else "python")
        assert (row["reused_rows"] > 0) == (kind == "T1" and policy == "reuse")
        assert row["worker"] == ("process" if kind == "T1" else "thread")
        result = tmp_path / (row["source"] + ".json")
        run(probe, row["source"], source, dest, result)
        read = json.loads(result.read_bytes())
        assert read["held"] and read["reports"] == 3 and read["wrong"] == 1
        assert read["input"] == data["input"]
        assert read["source"] == row["source"]
    fallback = tmp_path / "fallback.json"
    run(probe, "fallback", source, dest, fallback)
    selected = json.loads(fallback.read_bytes())
    assert (
        selected["rejected_pair"]
        and selected["source"] == "backup"
        and selected["held"]
    )
    # A valid second file must not mask a mismatch in the selected one.
    bad = tmp_path / "bad.json"
    primary = dest / "state.check"
    primary.write_bytes((dest / "state.check.b").read_bytes())
    outcome = run(probe, "primary", source, dest, bad, success=False)
    assert "AssertionError" in outcome.stderr and not bad.exists()


@pytest.mark.parametrize(
    "selection", [(), ("--validation", "python"), ("--validation", "reuse")]
)
def test_installed_checkpoint_policy(selection):
    from hashlib import sha256
    import takler
    from takler_core_native import takler_core_native as core

    result = json.loads(run("checkpoint_policy.py", *selection).stdout)
    assert Path(result["service"]) == Path(takler.__file__).resolve()
    binary = Path(core.__file__).resolve()
    assert result["native"] == str(binary) and result["api"] == core.SERVICE_API
    assert result["binary"] == sha256(binary.read_bytes()).hexdigest()
    rows = result["paths"]
    assert [row["kind"] for row in rows] == ["T1", "T2", "T3"]
    for row in rows:
        builtin = row["kind"] == "T1"
        option = selection[-1] if selection else "default"
        expect = "reuse" if builtin and option == "reuse" else "python"
        assert row["requested"] == option
        assert row["validation"] == row["shutdown"] == expect
        assert row["reused"] + row["validated"] == 12
        assert (row["reused"] > 0) == (expect == "reuse")
        assert row["worker"] == ("process" if builtin else "thread")


def test_no_unverified_policy_or_unchecked_diagnostic():
    result = run("checkpoint_policy.py", "--validation", "other", success=False)
    assert result.returncode == 2 and not result.stdout
    optimized = subprocess.run(
        [sys.executable, "-IBO", SCRIPTS / "checkpoint_policy.py"],
        capture_output=True,
        text=True,
        timeout=30,
    )
    assert (
        optimized.returncode == 2 and "assertions must be enabled" in optimized.stderr
    )
