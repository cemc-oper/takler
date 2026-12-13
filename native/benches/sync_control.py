"""Additional CAP-004 diagnostic. Run from the pinned scenario suite checkout."""

import argparse
from hashlib import sha256
import os
from pathlib import Path
import sys
from time import monotonic_ns


CONFIG_SHA256 = "bd42d4c687b0b53f01d1e27815070cd3e729ebaf07eddf80ec271496d32ae262"


def burst(group, suspended, name):
    rows = []
    for sequence in range(5):
        rows.extend(
            group.wave(f"unchanged-{name}-{sequence + 1}", "refresh", suspended)
        )
    return rows


def additional_checks(workload, group):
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
    args = parser.parse_args()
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
        checks["sync_control"] = additional_checks(workload, group)
        return checks

    # Extend only this disposable case instance. The original workload, recovery
    # assertions and cleanup still run. Retain a separate report and raw rows.
    entry.run_optional_checks = extended
    return runner.execute(case, "local", args.runs_dir.resolve(), entry=entry)


if __name__ == "__main__":
    sys.exit(main())
