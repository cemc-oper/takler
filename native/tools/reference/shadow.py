"""Record trusted built-in Python commands or replay them with no executor."""

import argparse
from datetime import datetime
import json
from pathlib import Path

import takler_core_native as native
from .replay import Host, snapshot


class Incomplete(ValueError):
    """Only complete, supported traces count in the comparison."""


def replay_scan(host, command):
    if not command.get("clock"):
        raise Incomplete("clock")
    if not command.get("slices"):
        raise Incomplete("slices")
    when = datetime.fromisoformat(command["clock"])
    host("clock", path="/chain", hour=when.hour, minute=when.minute)
    host("start")
    # The root check precedes the Python generator's first leaf yield.
    if host("next", budget=1) != "yield":
        raise Incomplete("unsupported root")
    for index, part in enumerate(command["slices"]):
        if part.get("budget") != 1:
            raise Incomplete("slice budget")
        if "outcomes" not in part:
            raise Incomplete("execution outcomes")
        action = host("next", budget=1)
        emitted = [] if action == "yield" else [action["submit"]["path"]]
        if [row[0] for row in part["outcomes"]] != emitted:
            raise AssertionError(f"submission differs at slice {index}")
        if emitted:
            if part["outcomes"][0][1] != "submitted":
                raise Incomplete("unsupported execution outcome")
            ticket = action["submit"]
            host("authorize", ticket=ticket)
            host("settle", ticket=ticket, outcome="submitted")
            yield ticket["path"]
    if host("next", budget=1) != "done":
        raise Incomplete("missing tail slice")


def compare(case):
    host = Host(case["definition"])
    for step_index, step in enumerate(case["steps"], 1):
        command = step["command"]
        error = None
        submitted = []
        try:
            if command["op"] == "scan":
                submitted.extend(replay_scan(host, command))
            else:
                submitted.extend(host.step(command))
        except (native.AttemptMismatchError, native.ZombieError) as exc:
            error = type(exc).__name__
        result = snapshot(host, submitted, error)
        for key, value in step["expect"].items():
            if result[key] != value:
                raise AssertionError(
                    f"{case['name']} step {step_index} differs in {key}"
                )
    return len(case["steps"])


def frozen_cases():
    """Rebuild the original Python trace from its definition and scan records."""
    fixtures = Path(__file__).resolve().parents[2] / "tests" / "fixtures"
    baseline = json.loads((fixtures / "chain.json").read_bytes())
    scans = json.loads((fixtures / "shadow-scans.json").read_bytes())
    if scans["revision"] != baseline["revision"]:
        raise Incomplete("reference revision")
    by_name = scans["cases"]
    for case in baseline["cases"]:
        ticks = by_name.pop(case["name"], {})
        for step in case["steps"]:
            command = step["command"]
            if command["op"] == "scan":
                record = ticks.pop(str(command["tick"]), None)
                if not record or set(record) != {"clock", "slices"}:
                    raise Incomplete("scan record")
                command.update(record)
        if ticks:
            raise Incomplete("unused scan records")
    if by_name:
        raise Incomplete("unused cases")
    return baseline["cases"]


def capture():
    from .chain import cases, trace

    return [
        dict(
            name=name,
            definition=data,
            steps=list(trace(data, commands, record_slices=True)),
        )
        for name, data, commands in cases()
    ]


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    mode = parser.add_mutually_exclusive_group(required=True)
    mode.add_argument("--capture", type=Path)
    mode.add_argument("--replay", type=Path)
    args = parser.parse_args()
    if args.capture:
        with args.capture.open("x") as stream:
            json.dump(capture(), stream)
        return
    steps = 0
    incomplete = {}
    for case in json.loads(args.replay.read_bytes()):
        try:
            steps += compare(case)
        except Incomplete as exc:
            incomplete[case["name"]] = str(exc)
    print(json.dumps({"matched_steps": steps, "incomplete": incomplete}))
    if incomplete or not steps:
        raise SystemExit(1)


if __name__ == "__main__":
    main()
