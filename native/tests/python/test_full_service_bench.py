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


@pytest.mark.parametrize(
    "wide,reduce_budget", [(False, False), (True, False), (True, True)]
)
def test_full_readers_pin_different_versions_and_release_capacity(
    monkeypatch, tmp_path, wide, reduce_budget
):
    from native.benches.live_full import exercise as live

    monkeypatch.setenv("TAKLER_CORE_BACKEND", "rust")
    if reduce_budget:
        # Allow the final single-node read but reject whole-tree assembly.
        monkeypatch.setattr(full_snapshot, "MAX_ASSEMBLED_BYTES", 64 * 1024)
    import gc

    previous = list(gc.callbacks)
    result = asyncio.run(live(500, wide, tmp_path))
    assert gc.callbacks == previous
    assert set(result["collections"]) == {0, 1, 2}
    assert result["stream"]["nodes"] == 502
    assert result["stream"]["read_revision"] < result["final_revision"]
    if reduce_budget:
        assert result["assembly"]["outcome"] == "assembly_limit"
        assert "nodes" not in result["assembly"]
    else:
        assert result["assembly"]["nodes"] == 502
        assert result["stream"]["read_revision"] < result["assembly"]["read_revision"]
    assert result["selection_pressure"] == {
        "workers": 2,
        "queued": 2,
        "error": "full snapshot worker limit",
    }
    assert result["owner_limit"] == "full snapshot retention limit"
    assert result["closed"]["outcome"] == "closed_after_first_node"
    assert 0 < result["nodes_before_cancellation"] < 502
    assert result["control_calls"]["CancelFullSnapshot"] == 2
    assert result["released_versions"] == result["writes"]["n"] >= 2
    assert result["checkpoint_bytes"] > 0
