"""The review uses nearest-rank tails, closed intervals and distinct outcomes."""

import json

from native.benches.review import Review, stats


def test_rank_and_closed_overlap(tmp_path):
    assert stats([]) == {"n": 0}
    assert stats(range(1, 21)) == {
        "n": 20,
        "median": 10.5,
        "p95": 19,
        "p99": 20,
        "max": 20,
    }
    windows = [dict(start_lower_ns=a, end_upper_ns=b) for a, b in [(20, 30), (10, 50)]]
    (tmp_path / "checkpoint-events.jsonl").write_text(
        "".join(json.dumps(x) + "\n" for x in windows)
    )
    review = Review(tmp_path)
    for start, end in [(1, 9), (9, 10), (14, 29), (50, 55), (51, 60)]:
        review.add("read", start, end)
    groups = review.report()["groups"]
    assert groups["read"]["n"] == 5
    assert groups["read@save"]["n"] == 3


def test_one_blocked_tick_and_expected_denial(tmp_path):
    (tmp_path / "observed-1.lag").write_text("10000000 60000000\n70000000 71000000\n")
    (tmp_path / "observed-1.roots").write_text("60000000 1 0 3 0\n")
    (tmp_path / "windows.jsonl").write_text(
        json.dumps(
            dict(
                phase="scope-denial",
                start_ns=1,
                end_ns=2,
                result="failed",
                expected_failure=True,
            )
        )
    )
    report = Review(tmp_path).report()
    groups = report["groups"]
    assert groups["lag"]["n"] == 2 and groups["lag"]["max"] == 50
    assert groups["expected_denial"]["failures"] == 0
    assert "lag@save" not in groups
    assert report["versions"][0]["final_snapshots"] == 3
