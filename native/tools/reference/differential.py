"""Compare generated command traces with the reference Python scheduler."""

import argparse
import asyncio
from datetime import datetime
import json
from pathlib import Path
import subprocess

from hypothesis import given, settings, strategies as st

from takler.core import Bunch, NodeStatus
from takler.protocol.commands import (
    AbortCommand,
    CompleteCommand,
    ForceCommand,
    ForceState,
    InitCommand,
    RequeueCommand,
    ResumeCommand,
    SuspendCommand,
)
from takler.serialization.builder import walk
from takler.serialization.definition import export_definition
from takler.server.scheduler import Scheduler


@st.composite
def traces(draw):
    count = draw(st.integers(1, 7))
    capacity = draw(st.integers(1, count))
    nested = draw(st.booleans())
    depends = draw(st.lists(st.booleans(), min_size=count, max_size=count))
    actions = draw(
        st.lists(
            st.tuples(
                st.sampled_from(
                    [
                        "scan",
                        "init",
                        "complete",
                        "abort",
                        "suspend",
                        "resume",
                        "requeue",
                        "force",
                    ]
                ),
                st.integers(0, count - 1),
            ),
            max_size=25,
        )
    )
    return capacity, nested, depends, [("scan", 0), *actions, ("scan", 0)]


def run_reference(data):
    capacity, nested, depends, actions = data
    bunch = Bunch()
    flow = bunch.add_flow("f")
    limit = flow.add_limit("slots", capacity)
    parent = flow.add_container("group") if nested else flow
    tasks = []
    for i, dep in enumerate(depends):
        t = parent.add_task(f"t{i}")
        t.add_in_limit("slots")
        if i and dep:
            t.add_trigger(f"./t{i - 1} == complete")
        tasks.append(t)
    definition = export_definition(bunch).model_dump(mode="json", exclude_defaults=True)
    scheduler = Scheduler(bunch)
    flow.begin()
    commands = []
    expected = []
    for op, i in actions:
        task = tasks[i]
        path = task.node_path
        if op in ("init", "complete", "abort") and task.state.node_status not in (
            NodeStatus.active,
            NodeStatus.submitted,
        ):
            op = "scan"
        commands.append([op, path])
        if op == "scan":
            list(scheduler._flow_work("f", flow, datetime.now()))
        elif op in ("init", "complete", "abort"):
            fields = dict(node_path=path, attempt_id=task.attempt_id)
            if op == "complete":
                scheduler.run_command_complete(CompleteCommand(**fields))
            elif op == "init":
                asyncio.run(
                    scheduler.run_command_init(InitCommand(task_id="job", **fields))
                )
            else:
                scheduler.run_command_abort(AbortCommand(reason="test", **fields))
        elif op == "force":
            scheduler.run_command_force(
                ForceCommand(paths=[path], state=ForceState.QUEUED, recursive=False)
            )
        else:
            cls = {
                "requeue": RequeueCommand,
                "suspend": SuspendCommand,
                "resume": ResumeCommand,
            }[op]
            getattr(scheduler, "run_command_" + op)(cls(node_paths=[path]))
        rows = [
            [
                n.node_path,
                n.state.node_status.name,
                n.state.suspended,
                getattr(n, "try_no", 0),
                getattr(n, "attempt_id", None) is not None,
            ]
            for n in walk(flow)
        ]
        expected.append([rows, limit.value, sorted(limit.node_paths)])
    return dict(definition=definition, commands=commands), expected


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--binary", type=Path, default=Path("native/target/debug/examples/trace")
    )
    parser.add_argument(
        "--failure",
        type=Path,
        help="Store the last shrinking counterexample outside the checkout",
    )
    parser.add_argument("--examples", type=int, default=150)
    args = parser.parse_args()
    counts = [0, 0]

    @settings(max_examples=args.examples, deadline=None, derandomize=True)
    @given(traces())
    def compare(data):
        case, expected = run_reference(data)
        proc = subprocess.run(
            [args.binary], input=json.dumps(case), text=True, capture_output=True
        )
        actual = [json.loads(line) for line in proc.stdout.splitlines()]
        if proc.returncode or expected != actual:
            if args.failure:
                args.failure.write_text(
                    json.dumps(dict(case=case, expected=expected, actual=actual))
                )
            proc.check_returncode()
            for index, (a, b) in enumerate(zip(expected, actual, strict=True)):
                assert a == b, (index, case["commands"][index], a, b)
        for _, used, holders in actual:
            assert used == len(holders) == len(set(holders)) and used <= data[0]
        counts[0] += 1
        counts[1] += len(actual)

    compare()
    print(f"Matched {counts[0]} cases, {counts[1]} steps")


if __name__ == "__main__":
    main()
