"""Read private CAP evidence and print aggregate costs without credentials or identifiers."""

from argparse import ArgumentParser
from bisect import bisect_right
from collections import Counter, defaultdict
import json
from math import ceil
from pathlib import Path
from statistics import median


def rows(directory, pattern):
    for path in sorted(directory.glob(pattern)):
        with path.open() as f:
            for line in f:
                yield json.loads(line)


def stats(values):
    if not values:
        return {"n": 0}
    values = sorted(values)
    return {
        "n": len(values),
        "median": round(median(values), 3),
        "p95": round(values[ceil(len(values) * 0.95) - 1], 3),
        "p99": round(values[ceil(len(values) * 0.99) - 1], 3),
        "max": round(values[-1], 3),
    }


def same_revision(row):
    """Only count successful deltas with evidence of an unchanged watermark."""
    calls = [c for c in row.get("rpcs", []) if c["method"] == "ReadSince"]
    return (
        row["result"] == "ok"
        and row.get("marker_changed") is False
        and row.get("previous_revision") is not None
        and row.get("revision") == row["previous_revision"]
        and bool(calls)
        and all(c["code"] == "OK" and not c.get("query_error") for c in calls)
    )


# Frozen in acceptance.md. Each whole-run limit also applies during saves.
_LATENCY_LIMITS_MS = {
    "lag": {"p99": 50, "max": 250},
    "measure-100000/summary": {"p95": 5000},
    "planned_open": {"p95": 5000},
    "marker_detail_bound": {"max": 200},
    "planned_equal": {"max": 100},
    "planned_sparse": {"max": 200},
    "child_cli": {"p95": 200, "p99": 500, "max": 1000},
}


class Review:
    def __init__(self, directory):
        self.d = directory
        self.measurements = defaultdict(list)
        self.counts = defaultdict(Counter)
        times = sorted(
            (r["start_lower_ns"], r["end_upper_ns"])
            for r in rows(directory, "checkpoint-events.jsonl")
        )
        self.starts = []
        self.ends = []
        for start, end in times:
            self.starts.append(start)
            self.ends.append(max(end, self.ends[-1] if self.ends else end))
        self.output = {"publications": len(times), "units": "ms"}
        self.windows = list(rows(directory, "windows.jsonl"))

    def add(self, name, start, end, failed=False, retries=0):
        duration = max(0, end - start) / 1e6
        index = bisect_right(self.starts, end) - 1
        overlap = index >= 0 and start <= self.ends[index]
        for group in [name, name + "@save"] if overlap else [name]:
            self.measurements[group].append(duration)
            self.counts[group]["failures"] += int(failed)
            self.counts[group]["retries"] += retries

    def scheduler(self):
        roots = []
        phases = [(r["mono_ns"], r["phase"]) for r in rows(self.d, "resources.jsonl")]
        controls = []
        for event in rows(self.d, "events.jsonl"):
            if event.get("kind") not in {"monitor_setup_command", "marker_write"}:
                continue
            name = event["command"]
            if name not in {"load", "begin", "suspend", "resume"}:
                continue
            start, end = event["start_ns"], event["end_ns"]
            controls.append((name, start, end))
            self.add("command_" + name, start, end, not event.get("success", True))
        times = [t for t, _ in phases]
        settle = next((t for t, phase in phases if phase == "settle"), None)
        check = next(rows(self.d, "after-settle.queries.jsonl"), None)
        sent = [w for w in self.windows if w["start_ns"] is not None]
        first = min((w["start_ns"] for w in sent), default=0)
        last = max((w["end_ns"] for w in sent), default=-1)
        by_phase = defaultdict(list)
        for f in sorted(self.d.glob("observed-*.lag")):
            with f.open() as lines:
                for line in lines:
                    target, actual = map(int, line.split())
                    self.add("lag", target, actual)
                    # Classify long ticks once by closed interval intersection.
                    # This identifies a time window, not the responsible callback.
                    if controls and actual - target > 250_000_000:
                        matches = [
                            name
                            for name, a, b in controls
                            if target <= b and a <= actual
                        ]
                        label = (
                            "multiple"
                            if len(matches) > 1
                            else next(iter(matches), "outside")
                        )
                        self.add("stall_" + label, target, actual)
                    if sent:
                        if target < first:
                            window = "before_monitor"
                        elif target <= last:
                            window = "monitor_lag"
                        else:
                            window = "after_monitor"
                        self.add(window, target, actual)
                    if phases:
                        index = max(0, bisect_right(times, target) - 1)
                        by_phase[phases[index][1]].append(max(0, actual - target) / 1e6)
            with f.with_suffix(".roots").open() as lines:
                samples = [tuple(map(int, r.split())) for r in lines]
            if samples:
                names = ("predecessors", "snapshots", "captures")
                # Earlier runs recorded only the three root counters.
                if len(samples[0]) == 9:
                    names += ("query_leases", "full_leases", "full_waiting", "reserved")
                if any(len(s) != len(names) + 2 for s in samples):
                    raise ValueError("inconsistent root samples")
                root = dict(samples=len(samples), seen=samples[-1][1])
                for index, name in enumerate(names, start=2):
                    root["peak_" + name] = max(s[index] for s in samples)
                    root["final_" + name] = samples[-1][index]
                # The final validation read creates a fresh lease. Inspect
                # the last quiet sample before it, without counting shutdown.
                if settle is not None and check is not None:
                    quiet = [s for s in samples if settle <= s[0] < check["start_ns"]]
                    if quiet:
                        root["settled"] = dict(zip(names, quiet[-1][2:], strict=True))
                        root["quiet_samples"] = len(quiet)
                        root["quiet_lead_ms"] = (check["start_ns"] - quiet[-1][0]) / 1e6
                roots.append(root)
        self.output["versions"] = roots
        self.output["lag_by_phase"] = {
            phase: {**stats(costs), "over_250ms": sum(cost > 250 for cost in costs)}
            for phase, costs in by_phase.items()
        }

    def resources(self):
        resources = list(rows(self.d, "resources.jsonl"))
        if not resources:
            return
        self.output["resources"] = {
            "samples": len(resources),
            "min_available_bytes": min(r["available_bytes"] for r in resources),
            **{
                key: [max(r[key] for r in resources), resources[-1][key]]
                for key in [
                    "rss_bytes",
                    "fds",
                    "threads",
                    "processes",
                    "artifact_bytes",
                ]
            },
        }
        host = list(rows(self.d, "host-resources.jsonl"))
        if host:
            self.output["host"] = {
                "samples": len(host),
                "min_available_bytes": min(r["available_bytes"] for r in host),
                "min_disk_free_bytes": min(r["disk_free_bytes"] for r in host),
                "peak_swap_growth_bytes": max(r["swap_used_bytes"] for r in host)
                - host[0]["swap_used_bytes"],
            }
        self.output["phase_medians"] = {
            phase: [
                median(r[key] for r in resources if r["phase"] == phase)
                for key in ["rss_bytes", "fds", "threads"]
            ]
            for phase in sorted({r["phase"] for r in resources})
        }
        self.output["rounds"] = sum(1 for _ in rows(self.d, "rounds.jsonl"))

    def queries(self):
        traffic = defaultdict(Counter)
        rpc = defaultdict(Counter)
        retries = Counter()
        for call in rows(self.d, "*.rpc.jsonl"):
            counts = rpc[call["kind"]]
            counts["calls"] += 1
            counts["errors"] += int(call["result"] != "ok")
            counts["retries"] += call["retries"]
            retries[call["operation"]] += call["retries"]
        self.output["query_rpc"] = rpc
        for row in rows(self.d, "*.queries.jsonl"):
            group = row["phase"] + "/" if row["phase"].startswith("measure-") else ""
            name = group + row["mode"]
            self.add(
                name,
                row["start_ns"],
                row["end_ns"],
                row["result"] != "ok",
                retries[row["id"]],
            )
            if row.get("cancelled"):
                traffic[name]["cancelled"] += 1
                traffic[name]["cancelled_complete"] += int(row.get("complete", False))
            for key in ("rpc_calls", "reply_bytes"):
                traffic[name][key] += row[key]
        self.output["query_totals"] = traffic

    def commands(self):
        for row in rows(self.d, "child-receipts.jsonl"):
            calls = row["rpcs"]
            start, end = row["start_ns"], row["end_ns"]
            failed = row["returncode"] != 0
            self.add("child_cli", start, end, failed, max(0, len(calls) - 1))
            if calls:
                first, last = calls[0]["start_ns"], calls[-1]["end_ns"]
                if not start <= first <= last <= end:
                    raise ValueError("inconsistent child timing")
                self.add("before_rpc", start, first, failed)
                self.add("after_rpc", last, end, failed)
            for call in calls:
                self.add(
                    "child_rpc", call["start_ns"], call["end_ns"], call["code"] != "OK"
                )

    def monitors(self):
        ledger = Counter()
        self.output["windows"] = ledger
        for row in self.windows:
            ledger["planned"] += 1
            phase = row["phase"]
            if phase.startswith("steady-"):
                phase = "steady"
            elif phase.startswith("unchanged-"):
                phase = "unchanged"
            start = row["start_ns"]
            if start is None:
                ledger["unsent"] += 1
                continue
            ledger["retries"] += row.get("retries", 0)
            ledger["resets"] += int(bool(row.get("reset_reason")))
            if row["expected_failure"]:
                failed = row["result"] != "failed" or (
                    row.get("error_code") != "permission_denied"
                )
                self.add("expected_denial", start, row["end_ns"], failed)
                ledger["expected_denials"] += int(not failed)
                ledger["failures"] += int(failed)
                continue
            failed = row["result"] != "ok"
            ledger["failures"] += int(failed)
            if row["action"] == "disconnect":
                ledger["disconnects"] += 1
                continue
            # Charge the entire failed operation even if it had a partial view.
            ready = row["end_ns"] if failed else row["summary_ready_ns"]
            retries = row.get("retries", 0)
            self.add(phase, start, ready, failed, retries)
            if row["action"] == "open":
                self.add("planned_open", row["planned_ns"], ready, failed, retries)
            elif row["action"] == "refresh":
                if phase == "unchanged":
                    self.add(
                        "planned_unchanged", row["planned_ns"], ready, failed, retries
                    )
                    if same_revision(row):
                        self.add("same_revision", start, ready, failed, retries)
                        self.add(
                            "planned_equal", row["planned_ns"], ready, failed, retries
                        )
                    else:
                        ledger["unchanged_without_equal_revision"] += 1
                elif row.get("marker_changed") or failed:
                    self.add("sparse", start, ready, failed, retries)
                    self.add(
                        "planned_sparse", row["planned_ns"], ready, failed, retries
                    )
            # For a headless window the marker read begins just after the
            # root becomes ready. Include validation and any process handoff.
            view = row.get("view_ready_ns")
            if view is not None and not row.get("screen_ready_ns") and not failed:
                self.add("marker_detail_bound", view, row["end_ns"])
            if row.get("screen_ready_ns"):
                self.add(phase + "-screen", start, row["screen_ready_ns"])
            for call in row.get("rpcs", []):
                if call["method"] == "ReadDetail":
                    self.add(
                        "detail_rpc",
                        call["start_ns"],
                        call["end_ns"],
                        call["code"] != "OK" or bool(call.get("query_error")),
                    )

    def latency_checks(self):
        """Compare unrounded samples. Completeness and integrity need separate checks."""
        checks = {}
        for name, limits in _LATENCY_LIMITS_MS.items():
            for key in (name, name + "@save"):
                values = sorted(self.measurements.get(key, ()))
                row = checks[key] = {"n": len(values), "limits_ms": limits.copy()}
                if not values:
                    row["status"] = "unmeasured"
                    continue
                observed = {}
                for metric in limits:
                    rank = {"p95": 95, "p99": 99, "max": 100}[metric]
                    # Zero-based index of the nearest upper rank.
                    observed[metric] = values[(len(values) * rank - 1) // 100]
                exceeded = [k for k, limit in limits.items() if observed[k] > limit]
                row.update(
                    observed_ms=observed,
                    exceeded=exceeded,
                    status="exceeded" if exceeded else "within",
                )
        return checks

    def report(self):
        self.scheduler()
        self.resources()
        self.queries()
        self.commands()
        self.monitors()
        self.output["groups"] = {
            k: {**stats(v), **self.counts[k]} for k, v in self.measurements.items()
        }
        return self.output


if __name__ == "__main__":
    parser = ArgumentParser(description=__doc__)
    parser.add_argument("run", type=Path)
    parser.add_argument(
        "--latency-checks",
        action="store_true",
        help="compare unrounded timing populations with the frozen latency limits",
    )
    args = parser.parse_args()
    if not (args.run / "report.json").is_file():
        parser.error("expected a single CAP run directory")
    review = Review(args.run)
    report = review.report()
    if args.latency_checks:
        report["latency_checks"] = review.latency_checks()
    print(json.dumps(report, indent=2, sort_keys=True))
