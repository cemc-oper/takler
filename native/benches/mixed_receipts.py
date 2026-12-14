"""Supplement CAP-002/003 with the real CAP-004 child receipt tracer.

Run from the pinned scenario checkout in a fresh suite process. The original
unmodified workloads must be executed independently for the frozen comparison.
"""

import argparse
from hashlib import sha256
import json
import os
from pathlib import Path
import shlex
import sys


CONFIG_SHA256 = "91ae40d94d5c0d061d8edc51795184915135fba145cf1ea001a43833d5957344"
TRACER_SHA256 = "5b2ba1c1ec25cb8c2e799fd24b6ae9f897381a4a9801e20c10a0107743f908d5"


def verify_calls(rows, workers, expected):
    """Match ordered calls to each worker's attempt, including the saved RPC."""
    calls = {attempt: [] for attempt in workers}
    last_exit = {}
    for row in rows:
        attempt = row["attempt"]
        assert attempt in workers and row["path"] == workers[attempt]
        assert row["returncode"] == 0 and len(row["rpcs"]) == 1
        rpc = row["rpcs"][0]
        command = row["command"]
        assert rpc["method"] == "RunCommand" + command.capitalize()
        assert rpc["code"] == "OK"
        assert row["start_ns"] <= rpc["start_ns"] <= rpc["end_ns"] <= row["end_ns"]
        assert last_exit.get(attempt, 0) <= row["start_ns"]
        last_exit[attempt] = row["end_ns"]
        calls[attempt].append((command, row.get("meter_value")))
    assert all(batch == expected for batch in calls.values())


def verify(directory):
    """Match every command to the attempt and worker observed by the service."""
    report = json.loads((directory / "report.json").read_bytes())
    assert report["result"] == "passed"
    checks = report["checks"]
    assert checks["rounds"] > 0 and checks["synthetic_child_reports"] == 0
    attempts = {}
    with (directory / "rounds.jsonl").open() as rounds:
        for index, line in enumerate(rounds):
            wave = json.loads(line)
            assert wave["round"] == index and wave["jobs"] == len(wave["attempts"]) == 4
            for number, attempt in enumerate(wave["attempts"]):
                assert attempt and attempt not in attempts
                attempts[attempt] = f"/load/worker{number}"
    assert len(attempts) == checks["rounds"] * 4 == checks["jobs"]
    keys = {
        f"{path[1:].replace('/', '.')}.{attempt}" for attempt, path in attempts.items()
    }
    assert checks["child_successes"] == dict.fromkeys(keys, 4)
    assert checks["outcomes"] == dict.fromkeys(keys, "success")
    assert checks["real_meter_reports"] == 2 * len(attempts)
    expected = [("init", None), ("meter", 50), ("meter", 100), ("complete", None)]
    with (directory / "child-receipts.jsonl").open() as receipts:
        verify_calls(map(json.loads, receipts), attempts, expected)
    return {"jobs": len(attempts), "receipts": len(attempts) * len(expected)}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--runs-dir", type=Path, required=True)
    parser.add_argument("case", choices=("CAP-002", "CAP-003"))
    args = parser.parse_args()
    if not __debug__ or args.runs_dir.exists():
        parser.error("enable assertions and supply an unused directory")
    config = Path.cwd() / "assets" / "capacity.toml"
    tracer = Path.cwd() / "assets" / "monitor_child.py"
    if (
        sha256(config.read_bytes()).hexdigest() != CONFIG_SHA256
        or sha256(tracer.read_bytes()).hexdigest() != TRACER_SHA256
    ):
        parser.error("use the original scenario configuration and child tracer")
    os.environ["SCENARIO_CAPACITY_CONFIG"] = str(config)
    os.umask(0o077)
    sys.path.insert(0, str(Path.cwd() / "src"))
    from takler_test_suite.harness import capacity_load, runner

    case = runner.load_catalog(Path.cwd() / "catalog.toml")[args.case]
    original = capacity_load.build_job_wave

    def traced(jobs, index, count):
        flow = original(jobs, index, count)
        destination = jobs.evidence.directory / "child-receipts.jsonl"
        flow.add_parameter(
            "SCENARIO_CHILD",
            shlex.join(
                [
                    sys.executable,
                    "-B",
                    str(tracer),
                    str(destination),
                    str(jobs.service.client_bin),
                ]
            ),
        )
        return flow

    capacity_load.build_job_wave = traced
    try:
        code = runner.execute(case, "local", args.runs_dir.resolve())
    finally:
        capacity_load.build_job_wave = original
    if not code:
        [directory] = args.runs_dir.glob(args.case.lower() + "-*")
        print(json.dumps(verify(directory)))
    return code


if __name__ == "__main__":
    sys.exit(main())
