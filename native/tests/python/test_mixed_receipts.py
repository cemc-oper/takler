"""Cross-check traced child commands against the original mixed-service waves."""

import json

import pytest

from native.benches.mixed_receipts import verify


def record(directory, name, rows):
    (directory / name).write_text("".join(json.dumps(row) + "\n" for row in rows))


@pytest.fixture
def receipts(tmp_path):
    attempts = list("abcd")
    keys = [f"load.worker{i}.{name}" for i, name in enumerate(attempts)]
    record(
        tmp_path,
        "report.json",
        [
            {
                "result": "passed",
                "checks": {
                    "rounds": 1,
                    "jobs": len(attempts),
                    "child_successes": dict.fromkeys(keys, 4),
                    "outcomes": dict.fromkeys(keys, "success"),
                    "real_meter_reports": 8,
                    "synthetic_child_reports": 0,
                },
            }
        ],
    )
    record(tmp_path, "rounds.jsonl", [{"jobs": 4, "attempts": attempts, "round": 0}])
    result = []
    for offset, (name, value) in enumerate(
        [("init", None), ("meter", 50), ("meter", 100), ("complete", None)]
    ):
        t = offset * 10
        for i, attempt in enumerate(attempts):
            rpc = {
                "method": "RunCommand" + name.capitalize(),
                "start_ns": t + 1,
                "end_ns": t + 5,
                "code": "OK",
            }
            receipt = {
                "attempt": attempt,
                "path": f"/load/worker{i}",
                "start_ns": t,
                "end_ns": t + 7,
                "returncode": 0,
                "rpcs": [rpc],
                "command": name,
            }
            if value is not None:
                receipt["meter_value"] = value
            result.append(receipt)
    return result


def test_match_interleaved_receipts(tmp_path, receipts):
    record(tmp_path, "child-receipts.jsonl", receipts)
    assert verify(tmp_path) == {"jobs": 4, "receipts": 16}


@pytest.mark.parametrize(
    "fault",
    [
        "attempt",
        "worker",
        "missing",
        "duplicate",
        "meter",
        "retry",
        "method",
        "rpc",
        "time",
        "exit",
        "overlap",
        "outcome",
        "report",
    ],
)
def test_no_credit_for_inconsistent_receipts(tmp_path, receipts, fault):
    row = receipts[4]
    rpc = row["rpcs"][0]
    if fault == "attempt":
        row["attempt"] = "unknown"
    elif fault == "worker":
        row["path"] = "/load/worker1"
    elif fault == "missing":
        receipts.pop()
    elif fault == "duplicate":
        receipts.append(row)
    elif fault == "meter":
        row["meter_value"] = 100
    elif fault == "retry":
        row["rpcs"].append(rpc)
    elif fault == "method":
        rpc["method"] = "RunCommandComplete"
    elif fault == "rpc":
        rpc["code"] = "CANCELLED"
    elif fault == "time":
        rpc["end_ns"] = row["end_ns"] + 1
    elif fault == "overlap":
        row["start_ns"] = 6
    elif fault in {"report", "outcome"}:
        report = json.loads((tmp_path / "report.json").read_bytes())
        checks = report["checks"]
        if fault == "report":
            checks["child_successes"]["load.worker0.a"] = 3
        else:
            checks["outcomes"]["load.worker0.a"] = "failure"
        record(tmp_path, "report.json", [report])
    elif fault == "exit":
        row["returncode"] = 1
    record(tmp_path, "child-receipts.jsonl", receipts)
    with pytest.raises(AssertionError):
        verify(tmp_path)


def test_contention_requires_all_seven_meter_updates():
    from native.benches.child_contention import summarize

    workers = {f"attempt{i}": f"/workers/task{i}" for i in range(4)}
    rows = []
    for i, command in enumerate(["init", *["meter"] * 7, "complete"]):
        start = i * 10_000_000
        for attempt, path in workers.items():
            rows.append(
                dict(
                    command=command,
                    path=path,
                    attempt=attempt,
                    start_ns=start,
                    end_ns=start + 6_000_000,
                    returncode=0,
                    meter_value=i if command == "meter" else None,
                    rpcs=[
                        dict(
                            method="RunCommand" + command.capitalize(),
                            code="OK",
                            start_ns=start + 1_000_000,
                            end_ns=start + 3_000_000,
                        )
                    ],
                )
            )
    result = summarize(rows, workers)
    assert result["cli"]["n"] == 36
    assert result["init"]["n"] == 4
    assert result["init"]["p95"] == 6
    assert [result[name]["p95"] for name in ("cli", "before", "rpc", "after")] == [
        6,
        1,
        2,
        3,
    ]

    rows[4]["meter_value"] = 2
    with pytest.raises(AssertionError):
        summarize(rows, workers)


def test_startup_distinguishes_interpreter_and_rpc_overlap():
    from native.benches.child_startup import timing

    marks = (
        b"@ python 10\n@ grpc 20\n@ imports 30\n@ send 40\n@ reply 50\n@ return 60\n"
    )
    preparing = timing(0, marks, 70, (5, 40))
    assert preparing["save_overlap"]
    assert not preparing["rpc_overlap"]
    assert timing(0, marks, 70, (49, 50))["rpc_overlap"]
    assert not timing(0, marks, 70, (70, 80))["save_overlap"]
    assert not timing(0, marks, 70)["save_overlap"]
    with pytest.raises(ValueError, match="one successful RPC"):
        timing(0, marks + b"@ send 61\n@ reply 62\n", 70)
    with pytest.raises(ValueError, match="out-of-order"):
        timing(11, marks, 70)
