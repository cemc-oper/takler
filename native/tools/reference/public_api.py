"""Freeze signatures and externally visible Python behavior without starting a service."""

import argparse
from inspect import Parameter as Argument, iscoroutinefunction, signature
import json
from pathlib import Path

from takler import core
from takler.core import Bunch, Flow, NodeContainer, Task, NodeStatus, Parameter
from takler.core.node import Node
from takler.server import (
    TaklerServer,
    start_server,
    stop_server,
    run_server_until_complete,
    wait_server_until_complete,
)
from takler.tasks.shell import ShellScriptTask
from takler.visitor import NodeVisitor, pre_order_travel

FIXTURE = Path(__file__).parents[2] / "tests" / "fixtures" / "python-api.json"


def expected(*, original=False):
    """Keep the pre-migration fixture intact when the product API grows."""
    data = json.loads(FIXTURE.read_text())
    if not original:
        updates = json.loads(FIXTURE.with_name("python-service-api.json").read_text())
        data["signatures"].update(updates)
    return data


class Collector(NodeVisitor):
    def __init__(self):
        self.rows = []

    def visit(self, node):
        self.rows.append(
            [node.node_path, type(node).__name__, node.state.node_status.name]
        )


def contract():
    classes = (Bunch, Flow, NodeContainer, Task, Node, ShellScriptTask, TaklerServer)
    functions = (
        start_server,
        stop_server,
        run_server_until_complete,
        wait_server_until_complete,
        pre_order_travel,
        core.task,
        core.async_task,
    )
    members = {
        f"{cls.__name__}.{name}": getattr(cls, name)
        for cls in classes
        for name in vars(cls)
        if (not name.startswith("_") or name == "__init__")
        and callable(getattr(cls, name))
    }
    members.update((f.__name__, f) for f in functions)
    methods = {}
    for name, func in sorted(members.items()):
        params = []
        for p in signature(func).parameters.values():
            row = [p.name, p.kind.name]
            if p.default is not Argument.empty:
                row.append(repr(p.default))
            params.append(row)
        methods[name] = [iscoroutinefunction(func), params]
    return {"exports": core.__all__, "signatures": methods}


def exercise(bunch):
    class Custom(Task):
        pass

    flow = Flow("f")
    group = flow.add_container("g")
    leaf = Custom("t")
    state = leaf.state
    p = Parameter("n", 3)
    parameter = leaf.add_parameter(p)
    event = leaf.add_event("ready")
    meter = leaf.add_meter("m", 1, 5)
    returned = group.add_task(leaf)
    shell = flow.add_task(ShellScriptTask("job"))
    shell.add_parameter("TAKLER_SCRIPT", Path("job.takler"))
    f = bunch.add_flow(flow)
    second = bunch.add_flow("q")
    second.add_task("next")
    results = {
        "identity": [
            f is flow,
            returned is leaf,
            group.children[0] is leaf,
            leaf.parent is group,
            leaf.state is state,
            parameter is p,
            leaf.find_user_parameter("n") is p,
            leaf.find_event("ready") is event,
            leaf.find_meter("m") is meter,
            bunch.find_node("/f/g/t") is leaf,
            bunch.find_node("/f/missing") is None,
            isinstance(shell.find_parameter("TAKLER_SCRIPT").value, Path),
            second is bunch.find_flow("q"),
        ],
        "initial": [state.node_status.name, flow.begun, leaf.try_no],
        "results": [
            f.begin() is None,
            leaf.suspend() is None,
            leaf.resume() is None,
            leaf.set_event("missing", True),
            leaf.set_meter("missing", 1),
        ],
    }
    state.suspended = True
    state.node_status = NodeStatus.aborted
    event.value = True
    meter.value = 4
    p.value = 5
    leaf.aborted_reason = "local"
    leaf.default_node_status = NodeStatus.complete
    results["direct"] = [
        leaf.is_suspended(),
        leaf.state.node_status.name,
        leaf.find_event("ready").value,
        leaf.find_meter("m").value,
        leaf.find_parameter("n").value,
        leaf.aborted_reason,
        leaf.default_node_status.name,
    ]
    errors = []
    for call in (
        f.begin,
        lambda: group.delete_child("missing"),
        lambda: leaf.add_trigger("bad", parse=True),
        lambda: leaf.add_parameter("empty"),
        lambda: leaf.set_meter("m", 20),
    ):
        try:
            call()
        except Exception as exc:
            errors.append(type(exc).__name__)
        else:
            errors.append(None)
    results["exceptions"] = errors
    v = Collector()
    pre_order_travel(flow, v)
    results["visitor"] = v.rows
    results["reset"] = [
        leaf.requeue() is None,
        state.node_status.name,
        event.value,
        meter.value,
        p.value,
        state.suspended,
    ]
    return results


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--write", action="store_true")
    parser.add_argument(
        "--original", action="store_true", help="Check the pinned Python revision"
    )
    args = parser.parse_args()
    data = {**contract(), "example": exercise(Bunch())}
    if args.write:
        if not args.original:
            parser.error("--write is reserved for the --original fixture")
        lines = [
            f"    {json.dumps(k)}: {json.dumps(v)}"
            for k, v in data["signatures"].items()
        ]
        FIXTURE.write_text(
            '{\n  "exports": '
            + json.dumps(data["exports"])
            + ',\n  "example": '
            + json.dumps(data["example"])
            + ',\n  "signatures": {\n'
            + ",\n".join(lines)
            + "\n  }\n}\n"
        )
    assert data == expected(original=args.original)
    print(len(data["signatures"]), data["example"])


if __name__ == "__main__":
    main()
