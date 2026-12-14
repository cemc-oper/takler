"""Run with the matching installed core wheel, independently of client extras."""

from collections import Counter
import json
from pathlib import Path

import pytest
import takler_core_native as native

from native.tools.reference.replay import Host, snapshot

DATA = json.loads((Path(__file__).parents[1] / "fixtures/chain.json").read_bytes())


def test_every_step_through_binding():
    assert native.API_VERSION == 1
    totals = Counter()
    for case in DATA["cases"]:
        host = Host(case["definition"])
        for index, step in enumerate(case["steps"], 1):
            submitted = []
            error = None
            try:
                submitted.extend(host.step(step["command"]))
            except (native.AttemptMismatchError, native.ZombieError) as exc:
                error = type(exc).__name__
            assert snapshot(host, submitted, error) == step["expect"], (
                case["name"],
                index,
            )
            totals["steps"] += 1
        totals.update(
            dict(
                zip(
                    ("calls", "input_bytes", "output_bytes"),
                    host.core.counts(),
                    strict=True,
                )
            )
        )
    assert totals["steps"] == 80
    print(dict(totals))


def test_invalid_inputs():
    with pytest.raises(ValueError, match=DATA["rejected"]["error"]):
        Host(DATA["rejected"]["definition"])
    host = Host(DATA["cases"][0]["definition"])
    with pytest.raises(LookupError):
        host("inspect", path="/missing")
    with pytest.raises(ValueError):
        host("begin", typo="field")
    with pytest.raises(RuntimeError):
        host("next", budget=0)
