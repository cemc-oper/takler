"""The review uses nearest-rank tails, closed intervals and distinct outcomes."""

import json

import pytest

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
    assert "peak_full_leases" not in report["versions"][0]


def test_sampled_full_and_summary_readers(tmp_path):
    (tmp_path / "observed-2.lag").write_text("10 11\n")
    roots = tmp_path / "observed-2.roots"
    roots.write_text("11 1 0 2 1 3 2 1 1\n22 2 0 0 0 0 0 0 0\n")
    (version,) = Review(tmp_path).report()["versions"]
    assert version["peak_query_leases"] == 3
    assert version["peak_full_leases"] == 2
    assert version["peak_full_waiting"] == version["peak_reserved"] == 1
    assert version["final_query_leases"] == version["final_full_leases"] == 0
    roots.write_text("11 1 0 2 1 3 2 1 1\n22 2 0 0 0\n")
    with pytest.raises(ValueError, match="root samples"):
        Review(tmp_path).report()


def test_endurance_reports_pre_probe_state_and_actual_rpc_retries(tmp_path):
    def write(filename, *records):
        (tmp_path / filename).write_text(
            "".join(json.dumps(row) + "\n" for row in records)
        )

    write(
        "resources.jsonl",
        dict(
            phase="settle",
            mono_ns=15,
            rss_bytes=1,
            fds=2,
            threads=3,
            processes=1,
            artifact_bytes=3,
            available_bytes=7,
        ),
    )
    (tmp_path / "observed-3.lag").write_text("10 11\n")
    (tmp_path / "observed-3.roots").write_text(
        "12 1 2 2 1 3 2 1 1\n16 2 0 0 0 0 0 0 0\n20 2 0 1 0 1 0 0 0\n"
    )
    write(
        "after-settle.queries.jsonl",
        dict(
            id="probe",
            phase="settle",
            mode="summary",
            result="ok",
            start_ns=20,
            end_ns=30,
            rpc_calls=1,
            reply_bytes=9,
        ),
    )
    write(
        "after-settle.rpc.jsonl",
        dict(
            operation="probe",
            kind="page_request",
            retries=1,
            result="ok",
        ),
    )
    report = Review(tmp_path).report()
    (version,) = report["versions"]
    assert version["quiet_samples"] == 1
    assert not any(version["settled"].values())
    assert version["final_query_leases"] == 1
    assert report["groups"]["summary"]["retries"] == 1
    assert report["query_rpc"]["page_request"]["calls"] == 1
