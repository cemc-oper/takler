"""Validate admission probes and resource accounting without timing thresholds."""

import asyncio

from native.benches.shell_waves import measure


def test_two_waves_run_each_real_script_once(tmp_path):
    result = asyncio.run(measure(tmp_path, count=4, slots=2, background=3))
    assert result["jobs"] == result["attempts"] == 4
    assert result["slots"] == 2
    assert result["elapsed_ms"] > 0 and result["jobs_per_s"] > 0
    samples = result["samples_ms"]
    assert {name: len(values) for name, values in samples.items()} == {
        "batch": 1,
        "scan": 2,
        "visit": 2,
        "admission": 2,
        "hook": 4,
        "spawn": 4,
        "to_spawn": 4,
        "report": 8,
    }
    assert all(value >= 0 for series in samples.values() for value in series)
    assert all(time >= samples["batch"][0] for time in samples["to_spawn"])
    assert len((tmp_path / "entered").read_text().splitlines()) == 4
