"""Verify the supplemental controls over real gRPC without timing assertions."""

import asyncio

import pytest

from native.benches.full_service import exercise
from takler.client import full_snapshot


@pytest.mark.parametrize("mode", ["stream", "assemble"])
def test_count_full_wire_and_cleanup(monkeypatch, tmp_path, mode):
    monkeypatch.setenv("TAKLER_CORE_BACKEND", "rust")
    result = asyncio.run(exercise(mode, 3, True, tmp_path, False))
    assert result["nodes"] == 5
    assert result["outcome"] == "complete"
    assert result["reply_bytes"] > 3 * 2048
    assert result["calls"]["GetCapabilities"] == 1
    assert result["calls"]["CancelFullSnapshot"] == 1
    assert result["calls"]["ReadFullSnapshot"] >= 1
    assert len(result["timings"]) == 1
    assert not result["timings"][0]["overlap"]


def test_refused_assembly_is_not_a_complete_read(monkeypatch, tmp_path):
    monkeypatch.setenv("TAKLER_CORE_BACKEND", "rust")
    monkeypatch.setattr(full_snapshot, "MAX_ASSEMBLED_BYTES", 1)
    result = asyncio.run(exercise("assemble", 3, True, tmp_path, False))
    assert result["outcome"] == "assembly_limit"
    assert result["calls"]["CancelFullSnapshot"] == 1
    assert "nodes" not in result


def test_stable_revision_excludes_initial_load(monkeypatch, tmp_path):
    monkeypatch.setenv("TAKLER_CORE_BACKEND", "rust")
    result = asyncio.run(exercise("stable", 3, False, tmp_path, True))
    assert result["checkpoint_bytes"] > 0
    assert result["nodes"] == 5
    assert "ReadPage" not in result["calls"]
    assert result["final_revision"] > result["revision"]
    assert result["calls"]["ReadSince"] == result["calls"]["ReadDetail"] == 10
    assert len(result["timings"]) == 20
    operations = [row["operation"] for row in result["timings"]]
    assert operations.count("service_update") <= 1
    assert operations.count("same_revision") + operations.count("service_update") == 10
    assert all(not row["inside"] or row["overlap"] for row in result["timings"])
