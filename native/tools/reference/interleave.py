"""Compare ordered submissions, dependencies, identities and real holders per step."""

import argparse
from datetime import datetime, timedelta
import json
from pathlib import Path
import subprocess
from unittest.mock import patch

from hypothesis import given, settings, strategies as st

from takler.core import Bunch, NodeStatus, RepeatDate, Task
from takler.serialization.builder import build_definition, walk
from takler.serialization.definition import export_definition

START = datetime(2028, 2, 28, 23, 59, 30)
OPS = (
    "scan",
    "tick",
    "halt",
    "init",
    "complete",
    "abort",
    "force",
    "free",
    "suspend",
    "resume",
    "requeue",
    "event",
    "meter",
)
ACTIONS = st.lists(
    st.tuples(st.sampled_from(OPS), st.integers(0, 7)), min_size=2, max_size=36
)


def definition(capacity):
    bunch = Bunch()
    f = bunch.add_flow("f")
    f.add_limit("pool", capacity)
    f.add_event("ready")
    f.add_meter("m", 0, 7)
    f.add_task("source")
    t = f.add_task("repeat")
    t.add_repeat(RepeatDate("ymd", "20280228", "20280301"))
    t.add_in_limit("pool")
    t.add_trigger("/f:m >= 3")
    t.add_time("00:00")
    u = f.add_task("next")
    u.add_in_limit("pool")
    u.add_trigger("./repeat == complete")
    u.add_complete_trigger("/f:ready == set")
    q = bunch.add_flow("q")
    q.add_in_limit("pool", node_path="/f")
    q.add_task("other").add_trigger("/f:ready == set")
    q.add_task("last").add_trigger("/q/other == complete")
    return export_definition(bunch).model_dump(mode="json", exclude_defaults=True)


def observe(capacity, actions):
    doc = definition(capacity)
    b = build_definition(doc)
    f = b.find_flow("f")
    tasks = [n for n in walk(b) if isinstance(n, Task)]
    pool = f.find_limit("pool")
    commands = []
    expected = []
    submitted = []
    attempts = {}
    running = True
    next_id = 0

    def accept(task):
        nonlocal next_id
        submitted.append(task.node_path)
        next_id += 1
        attempts[task.node_path] = next_id
        return True

    def record(op, **fields):
        commands.append(dict(op=op, **fields))
        rows = [
            [
                n.node_path,
                n.state.node_status.name,
                n.state.suspended,
                getattr(n, "try_no", 0),
                getattr(n, "attempt_id", None) is not None,
                getattr(n, "task_id", None),
                [ev.value for ev in n.events],
                [m.value for m in n.meters],
                [a.free for a in n.times],
                bool(n.trigger_expression and n.trigger_expression.free),
                n.is_complete_triggered,
                n.repeat.value() if n.repeat else None,
            ]
            for n in walk(b)
            if n is not b
        ]
        expected.append(
            [rows, pool.value, sorted(pool.node_paths), submitted.copy(), running]
        )
        submitted.clear()

    for flow in b.flows.values():
        flow.begin()
        flow.calendar.begin(START)
        flow.calendar.initial_real_time = flow.calendar.last_real_time = START
    record("begin_at", initial=START.isoformat(), real=START.isoformat())
    with patch.object(Task, "do_run", accept):
        for op, i in [
            ("scan", 0),
            ("tick", 1),
            ("meter", 3),
            ("scan", 1),
            *actions,
            ("scan", 0),
        ]:
            task = tasks[i % len(tasks)]
            path = task.node_path
            if op == "tick":
                now = START + timedelta(seconds=60 * i)
                for flow in b.flows.values():
                    if running:
                        flow.update_calendar(now)
                    record("tick", path=flow.node_path, now=now.isoformat())
                continue
            if op == "halt":
                running = not running
                record("halt", value=not running)
                continue
            if op in ("init", "complete", "abort", "meter", "event"):
                if op in ("meter", "event"):
                    task = tasks[0]
                    path = task.node_path
                if task.state.node_status not in (
                    NodeStatus.submitted,
                    NodeStatus.active,
                ):
                    op = "scan"
                elif op in ("meter", "event"):
                    name, value = ("m", i) if op == "meter" else ("ready", True)
                    getattr(f, "set_" + op)(name, value)
                    record(
                        op,
                        source=path,
                        attempt=attempts[path],
                        path="/f",
                        name=name,
                        value=value,
                    )
                    continue
                else:
                    payload = {
                        "init": {"task_id": "same"},
                        "abort": {"reason": "test"},
                        "complete": {},
                    }[op]
                    if not (
                        op == "init" and task.state.node_status == NodeStatus.active
                    ):
                        getattr(task, op)(**payload)
                    record(
                        "report",
                        path=path,
                        attempt=attempts[path],
                        report=dict(op=op, **payload),
                    )
                    continue
            if op == "scan":
                if running:
                    for flow in b.flows.values():
                        flow.resolve_dependencies()
                record("scan")
            elif op == "force":
                task.clear_current_attempt()
                task.set_node_status(NodeStatus.queued)
                record("force", path=path, status="queued")
            elif op == "free":
                task.free_dependencies("all")
                record("free", path=path)
            else:
                getattr(task, op)()
                record(op, path=path)
    return {"definition": doc, "commands": commands}, expected


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--failure", type=Path)
    parser.add_argument("--cases", type=int, default=250)
    options = parser.parse_args()
    counts = [0, 0, 0]

    @settings(max_examples=options.cases, deadline=None, derandomize=True)
    @given(st.integers(1, 3), ACTIONS)
    def compare(capacity, actions):
        case, expected = observe(capacity, actions)
        proc = subprocess.run(
            ["native/target/debug/examples/interleave"],
            input=json.dumps(case),
            capture_output=True,
            text=True,
            check=True,
        )
        actual = [json.loads(row) for row in proc.stdout.splitlines()]
        for i, (a, b) in enumerate(zip(expected, actual, strict=True)):
            if a != b and options.failure:
                options.failure.write_text(
                    json.dumps(
                        dict(case=case, step=i + 1, expected=a, actual=b), indent=2
                    )
                    + "\n"
                )
            assert a == b, (i + 1, case["commands"][i], a, b)
        counts[0] += 1
        counts[1] += len(actual)
        counts[2] += sum(len(step[3]) for step in actual)

    compare()
    print(f"Matched {counts[0]} cases, {counts[1]} steps, {counts[2]} submissions")


if __name__ == "__main__":
    main()
