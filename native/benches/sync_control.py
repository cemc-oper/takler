"""Additional CAP-004 diagnostic. Run from the pinned scenario suite checkout."""

import argparse
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing, contextmanager, nullcontext
from hashlib import sha256
import os
from pathlib import Path
import sys
from threading import Event
from time import monotonic_ns


CONFIG_SHA256 = "bd42d4c687b0b53f01d1e27815070cd3e729ebaf07eddf80ec271496d32ae262"


def consume(records, attempts, previous, ready, expected_nodes):
    """Verify the version held before the four workers report new meters."""
    from takler.client.full_snapshot import FullSnapshotComplete

    workers = set()
    total = 0
    proof = None
    for record in records:
        assert proof is None
        if isinstance(record, FullSnapshotComplete):
            proof = record
            continue
        path = record["path"]
        if total == 0:
            assert path == "/"
            ready.set()
        total += 1
        if path in attempts:
            runtime = record["groups"]["runtime"]
            assert path not in workers and runtime["attempt_id"] == attempts[path]
            assert runtime["meter_values"] == {"step": previous}
            workers.add(path)
    assert workers == attempts.keys()
    assert proof is not None and proof.scope_path == "/"
    assert proof.total_nodes == total == expected_nodes
    return dict(
        nodes=total, revision=proof.state_version, record_bytes=proof.total_bytes
    )


@contextmanager
def full_reader(workload, meter):
    """Start one more authenticated gRPC reader inside a real checkpoint."""
    from takler.client.query_client import QueryClient
    from takler_test_suite.harness.monitoring.tree import tree_counts
    from takler_test_suite.harness.monitoring.windows import _WindowTransport

    service = workload.service
    attempts = {
        path: workload.active[path]["groups"]["runtime"]["attempt_id"]
        for path in workload.paths
    }
    nodes = tree_counts(workload.cfg)["nodes"]
    previous = workload.meter_values[-1]
    ready = Event()
    timeout = workload.cfg["rpc_timeout_seconds"]

    def read():
        wire = _WindowTransport(
            service.port, service.env["TAKLER_SECRET_FILE"], timeout
        )
        result = dict(meter=meter, previous=previous, start_ns=monotonic_ns(), ok=False)
        try:
            wire.open()
            records = QueryClient(wire).iter_full_snapshot()
            with closing(records):
                result.update(consume(records, attempts, previous, ready, nodes))
            result["ok"] = True
        finally:
            wire.close()
            result.update(end_ns=monotonic_ns(), **wire.trace.evidence())
            workload.evidence.write_json(f"joint-stream-{meter}.json", result)
        return result

    with ThreadPoolExecutor(max_workers=1) as pool:
        future = pool.submit(read)
        future.add_done_callback(lambda _: ready.set())
        if not ready.wait(timeout):
            raise TimeoutError("first full page did not arrive")
        if future.done():
            future.result()
            raise AssertionError("reader exited before the meter commands")
        yield
        finished = monotonic_ns()
        row = future.result()
    assert row["retries"] == 0 and row["end_ns"] - row["start_ns"] <= 300_000_000_000
    assert all(r["code"] == "OK" and not r.get("query_error") for r in row["rpcs"])
    pages = [r for r in row["rpcs"] if r["method"] == "ReadFullSnapshot"]
    assert pages[-1]["end_ns"] >= finished, "stream ended before refreshes"


def burst(group, suspended, name):
    rows = []
    for sequence in range(5):
        rows.extend(
            group.wave(f"unchanged-{name}-{sequence + 1}", "refresh", suspended)
        )
    return rows


def additional_checks(workload, group, *, full_stream=False):
    from takler_test_suite.harness.monitoring.checkpoint import (
        _inside,
        _next_create,
        _publication,
    )
    from takler_test_suite.harness.runtime import require

    suspended = group.rows[-1]["suspended"]
    rounds = []
    for meter in (61, 62, 63):
        before = burst(group, suspended, f"{meter}-before")
        start = _next_create(workload, monotonic_ns())
        with full_reader(workload, meter) if full_stream else nullcontext():
            workload.report_meter(meter)
            writing = burst(group, suspended, f"{meter}-writing")
        window = _publication(workload, start)
        require(
            window["matched_temp_rename"] and window["bytes"] > 0, "Unmatched write"
        )
        counts = dict(meter=meter, total=0, equal=0, inside=0, equal_inside=0)
        for row in before + writing:
            calls = [c for c in row["rpcs"] if c["method"] == "ReadSince"]
            require(
                calls
                and not row["marker_changed"]
                and row["previous_revision"] is not None,
                "Missing refresh evidence or unexpected marker change",
            )
            equal = row["revision"] == row["previous_revision"]
            inside = _inside(window, row["planned_ns"], row["end_ns"]) and all(
                _inside(window, c["start_ns"], c["end_ns"]) for c in calls
            )
            counts["total"] += 1
            counts["equal"] += equal
            counts["inside"] += inside
            counts["equal_inside"] += equal and inside
        rounds.append(counts)
        workload.evidence.write_json("sync-control.json", rounds)
    return rounds


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--runs-dir", type=Path, required=True)
    parser.add_argument(
        "--full-stream",
        action="store_true",
        help="Keep a full reader active across meter commands and refreshes",
    )
    args = parser.parse_args()
    if args.full_stream and (not __debug__ or args.runs_dir.exists()):
        parser.error("enable assertions and supply an unused directory")
    config = Path(os.environ["SCENARIO_MONITOR_CONFIG"])
    if sha256(config.read_bytes()).hexdigest() != CONFIG_SHA256:
        parser.error("use the fixed M12 checkpoint overlap configuration")
    os.umask(0o077)
    sys.path.insert(0, str(Path.cwd() / "src"))
    from takler_test_suite.harness import runner

    case = runner.load_catalog(Path.cwd() / "catalog.toml")["CAP-004"]
    entry = runner.load_entry(case.entry)
    original = entry.run_optional_checks

    def extended(workload, group, cfg):
        checks = original(workload, group, cfg)
        checks["sync_control"] = additional_checks(
            workload, group, full_stream=args.full_stream
        )
        return checks

    # Extend only this disposable case instance. The original workload, recovery
    # assertions and cleanup still run. Retain a separate report and raw rows.
    entry.run_optional_checks = extended
    return runner.execute(case, "local", args.runs_dir.resolve(), entry=entry)


if __name__ == "__main__":
    sys.exit(main())
