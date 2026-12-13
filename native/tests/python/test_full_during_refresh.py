"""Check the evidence from a stream crossing real child meter updates."""

from dataclasses import replace
from threading import Event

import pytest

from native.benches.sync_control import consume
from takler.client.full_snapshot import FullSnapshotComplete


@pytest.fixture
def records():
    return [
        {"path": "/"},
        {
            "path": "/w",
            "groups": {"runtime": {"attempt_id": "a", "meter_values": {"step": 3}}},
        },
        FullSnapshotComplete("s", "f", 10, "as_of", "/", 2, 100, "hash", [], None),
    ]


def test_start_after_root_and_require_prior_attempt(records):
    ready = Event()

    def replies():
        assert not ready.is_set()
        yield records[0]
        assert ready.is_set()
        yield from records[1:]

    assert consume(replies(), {"/w": "a"}, 3, ready, 2) == dict(
        nodes=2, revision=10, record_bytes=100
    )


@pytest.mark.parametrize(
    "fault",
    ["missing", "attempt", "changed", "duplicate", "proof", "count", "scope", "after"],
)
def test_no_credit_for_changed_or_incomplete_versions(records, fault):
    runtime = records[1]["groups"]["runtime"]
    if fault == "missing":
        records[1]["path"] = "/z"
    elif fault == "attempt":
        runtime["attempt_id"] = "b"
    elif fault == "changed":
        runtime["meter_values"]["step"] = 61
    elif fault == "duplicate":
        records.insert(1, records[1])
    elif fault == "proof":
        records.pop()
    elif fault == "count":
        records[-1] = replace(records[-1], total_nodes=3)
    elif fault == "scope":
        records[-1] = replace(records[-1], scope_path="/w")
    elif fault == "after":
        records.append({"path": "/z"})
    with pytest.raises(AssertionError):
        consume(records, {"/w": "a"}, 3, Event(), 2)
