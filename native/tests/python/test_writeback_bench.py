"""Check both file paths without imposing host-specific latency assertions."""

import os

import pytest

from native.benches.writeback import measure


@pytest.mark.parametrize(("step", "offsets"), [(0, [3]), (1, [1, 2, 3]), (2, [2, 3])])
def test_synchronizes_prefixes_and_always_saves_tail(
    tmp_path, monkeypatch, step, offsets
):
    observed = []

    def capture(fd):
        observed.append(os.fstat(fd).st_size)

    monkeypatch.setattr(os, "fsync", capture)
    result = measure(tmp_path, 3, step, 0, 1)
    assert observed == [n * 1024 * 1024 for n in offsets]
    assert result["sync"]["n"] == len(observed)
    assert result["append"]["n"] >= 1
    assert result["append_during_sync"]["n"] <= result["append"]["n"]
    assert not list(tmp_path.iterdir())


def test_failure_propagates_and_drops_temporary_files(tmp_path, monkeypatch):
    def fail(fd):
        raise OSError("writeback failed")

    monkeypatch.setattr(os, "fsync", fail)
    with pytest.raises(OSError, match="writeback failed"):
        measure(tmp_path, 2, 1, 0, 1)
    assert not list(tmp_path.iterdir())
