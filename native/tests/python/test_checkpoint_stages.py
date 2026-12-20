"""Exercise the instrumented worker, publication, restart and drain."""

import asyncio
import os

import pytest

from native.benches.checkpoint_stages import measure, pings


@pytest.mark.skipif(os.name != "posix", reason="checks POSIX checkpoint file modes")
@pytest.mark.parametrize("validation", ["python", "reuse"])
def test_background_save_restarts_once_at_the_same_address(tmp_path, validation):
    results = asyncio.run(measure(8, tmp_path, validation=validation))
    assert results["validation"] == validation
    assert results["rest"]["n"] >= 25
    assert results["workers_reaped"] == 1
    assert len(results["recovery"]["schema_ms"]) == 1
    for save in (results["cold"], results["warm"]):
        assert save["bytes"] > 0 and save["version"] > 0
        assert save["ping"]["n"] >= save["during_worker"]["n"]
        assert sum(
            save[k]
            for k in ("pin_ms", "encode_ms", "output_ms", "publish_ms", "other_ms")
        ) == pytest.approx(save["total_ms"])
    assert not list(tmp_path.glob("*.tmp.*"))


def test_worker_sampling_excludes_straddling_calls_and_exposes_gaps():
    samples = [(0, 2_000_000), (5_000_000, 7_000_000), (9_000_000, 11_000_000)]
    assert pings(samples, 1_000_000, 10_000_000)["n"] == 3
    window = pings(samples, 1_000_000, 10_000_000, inside=True)
    assert window["n"] == 1 and window["gap_ms"] == 3
    assert pings(samples, 2_000_000, 5_000_000) == {"n": 0, "gap_ms": 3.0}
