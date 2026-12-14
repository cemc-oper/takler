"""The review uses nearest-rank tails, closed intervals and distinct outcomes."""

import json

import pytest

from native.benches.review import Review, same_revision, stats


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
                error_code="permission_denied",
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


def test_monitor_keeps_failed_attempts_distinct_from_unchanged_state(tmp_path):
    def row(phase, **kw):
        data = dict(
            phase=phase,
            action="refresh",
            planned_ns=10,
            start_ns=20,
            end_ns=100,
            summary_ready_ns=55,
            view_ready_ns=80,
            expected_failure=False,
            result="ok",
            revision=9,
            previous_revision=9,
            marker_changed=False,
            rpcs=[],
        )
        return data | kw

    windows = [
        row("cold-open", action="open", result="failed", retries=2),
        row("unchanged-61-writing-1", rpcs=[dict(method="ReadSince", code="OK")]),
        row("unchanged", revision=10, screen_ready_ns=90),
        row("steady-3", marker_changed=True, revision=11),
        row("checkpoint-sync-1", start_ns=None, end_ns=None, result="not_sent"),
        row(
            "scope-denial", expected_failure=True, result="failed", error_code="timeout"
        ),
    ]
    (tmp_path / "windows.jsonl").write_text(
        "".join(json.dumps(w) + "\n" for w in windows)
    )
    (tmp_path / "checkpoint-events.jsonl").write_text(
        json.dumps(dict(start_lower_ns=91, end_upper_ns=110)) + "\n"
    )
    (tmp_path / "observed-3.lag").write_text("10 12\n20 22\n100 101\n102 111\n")
    (tmp_path / "observed-3.roots").touch()
    report = Review(tmp_path).report()
    assert report["groups"]["before_monitor"]["n"] == 1
    assert report["groups"]["monitor_lag"]["n"] == 2
    assert report["groups"]["after_monitor"]["n"] == 1
    assert report["windows"]["failures"] == 2
    assert report["windows"]["unsent"] == 1
    assert report["windows"]["unchanged_without_equal_revision"] == 1
    assert report["groups"]["planned_open@save"]["retries"] == 2
    assert report["groups"]["cold-open@save"]["failures"] == 1
    assert report["groups"]["marker_detail_bound@save"]["n"] == 2
    assert report["groups"]["same_revision"]["n"] == 1
    assert report["groups"]["planned_equal"]["n"] == 1
    assert report["groups"]["sparse"]["n"] == 1
    assert report["groups"]["planned_sparse"]["n"] == 1
    assert report["groups"]["planned_unchanged"]["n"] == 2
    assert "unchanged@save" not in report["groups"]


def test_cli_and_rpc_have_separate_overlap_windows(tmp_path):
    data = dict(
        start_ns=0,
        end_ns=400_000_000,
        returncode=0,
        rpcs=[
            dict(start_ns=300_000_000, end_ns=305_000_000, code="UNAVAILABLE"),
            dict(start_ns=310_000_000, end_ns=325_000_000, code="OK"),
        ],
    )
    (tmp_path / "child-receipts.jsonl").write_text(json.dumps(data) + "\n")
    (tmp_path / "checkpoint-events.jsonl").write_text(
        json.dumps(dict(start_lower_ns=1, end_upper_ns=1000)) + "\n"
    )
    groups = Review(tmp_path).report()["groups"]
    assert groups["child_cli@save"]["max"] == 400
    assert groups["child_cli"]["retries"] == 1
    assert groups["before_rpc@save"]["max"] == 300
    assert groups["after_rpc"]["max"] == 75
    assert groups["child_rpc"]["failures"] == 1
    assert "child_rpc@save" not in groups


def test_equal_revision_needs_successful_delta_calls_and_unchanged_marker():
    call = dict(method="ReadSince", code="OK")
    row = dict(
        result="ok", previous_revision=0, revision=0, marker_changed=False, rpcs=[call]
    )
    assert same_revision(row)
    for change in [
        dict(rpcs=[]),
        dict(rpcs=[call, call | dict(query_error="invalid_request")]),
        dict(rpcs=[call | dict(method="ReadPage")]),
        dict(previous_revision=None, revision=None),
        dict(result="failed"),
        dict(marker_changed=True),
    ]:
        assert not same_revision(row | change)


def test_long_wakeups_keep_ambiguous_and_unmatched_intervals(tmp_path):
    events = [
        dict(
            kind="monitor_setup_command", command="load", start_ns=0, end_ns=300_000_000
        ),
        dict(
            kind="marker_write",
            command="resume",
            start_ns=270_000_000,
            end_ns=600_000_000,
        ),
    ]
    (tmp_path / "events.jsonl").write_text(
        "".join(json.dumps(e) + "\n" for e in events)
    )
    (tmp_path / "observed-7.lag").write_text(
        "0 260000000\n270000000 560000000\n600000000 950000000\n"
        "960000000 1250000000\n1260000000 1510000000\n"
    )
    (tmp_path / "observed-7.roots").touch()
    groups = Review(tmp_path).report()["groups"]
    assert groups["lag"]["n"] == 5
    assert groups["command_load"]["max"] == 300
    assert groups["stall_load"]["max"] == 260
    assert groups["stall_multiple"]["max"] == 290
    assert groups["stall_resume"]["max"] == 350
    assert groups["stall_outside"]["n"] == 1


def test_compare_limits_before_rounding_and_keep_absent_windows(tmp_path):
    review = Review(tmp_path)
    review.add("lag", 0, 250_000_001)
    report = review.report()
    assert report["groups"]["lag"]["max"] == 250.0
    limits = review.latency_checks()
    assert limits["lag"]["observed_ms"]["max"] == 250.000001
    assert limits["lag"]["exceeded"] == ["p99", "max"]
    assert limits["lag@save"]["status"] == "unmeasured"
    assert limits["child_cli"]["status"] == "unmeasured"
    assert "lag@save" not in review.measurements


def test_check_child_population_and_its_intersection_independently(tmp_path):
    (tmp_path / "checkpoint-events.jsonl").write_text(
        '{"start_lower_ns":0,"end_upper_ns":20}\n'
    )
    review = Review(tmp_path)
    review.add("child_cli", 20, 200_000_021)
    for _ in range(19):
        review.add("child_cli", 21, 200_000_021)
    # The 19th sorted time meets p95. Only the slow command touched the save.
    checks = review.latency_checks()
    assert checks["child_cli"]["status"] == "within"
    assert checks["child_cli"]["n"] == 20
    assert checks["child_cli"]["observed_ms"] == {
        "p95": 200,
        "p99": 200.000001,
        "max": 200.000001,
    }
    assert checks["child_cli@save"]["status"] == "exceeded"
    assert checks["child_cli@save"]["n"] == 1
    assert checks["child_cli@save"]["exceeded"] == ["p95"]


@pytest.mark.parametrize(
    ("group", "metric", "threshold"),
    [
        ("lag", "p99", 50),
        ("lag", "max", 250),
        ("measure-100000/summary", "p95", 5000),
        ("planned_open", "p95", 5000),
        ("marker_detail_bound", "max", 200),
        ("planned_equal", "max", 100),
        ("planned_sparse", "max", 200),
        ("child_cli", "p95", 200),
        ("child_cli", "p99", 500),
        ("child_cli", "max", 1000),
    ],
)
def test_limits_are_inclusive(tmp_path, group, metric, threshold):
    review = Review(tmp_path)
    review.add(group, 0, threshold * 1_000_000)
    assert metric not in review.latency_checks()[group]["exceeded"]
    review.add(group, 0, threshold * 1_000_000 + 1)
    assert metric in review.latency_checks()[group]["exceeded"]
