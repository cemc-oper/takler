"""Generate deterministic structural edits and compare every visible row."""

import json
from pathlib import Path
import subprocess

from hypothesis import given, settings, strategies as st

from takler.core import Bunch, Flow, Task
from takler.serialization.builder import walk
from takler.serialization.definition import export_definition


def document(root):
    return export_definition(root).model_dump(mode="json")


def rows(bunch):
    return [
        bunch.get_node_status().name,
        [
            [
                n.node_path,
                None if n.parent is None else n.parent.node_path,
                n.state.node_status.name,
                n.state.suspended,
            ]
            for n in walk(bunch)
            if n is not bunch
        ],
    ]


def scenario(choices):
    root = Bunch()
    case = {"initial": document(root), "edits": []}
    expected = []
    for step, (op, index) in enumerate(choices):
        new = None
        if not root.flows or op == "load":
            flow = root.add_flow(Flow(f"f{step}"))
            flow.add_container("group").add_task("first")
            op, path, new = "load", flow.node_path, document(flow)["root"]
        else:
            flow = list(root.flows.values())[index % len(root.flows)]
            group = flow.children[0]
            if op == "delete_flow":
                path = root.delete_flow(flow).node_path
            elif op == "append" or not group.children:
                group.add_task(f"t{step}")
                op, path = "append", group.node_path
                new = document(flow)["root"]["children"][0]["children"][-1]
            else:
                child = group.children[index % len(group.children)]
                path = child.node_path
                if op == "update":
                    group.update_child(child, Task(child.name))
                    new = document(flow)["root"]["children"][0]["children"][
                        index % len(group.children)
                    ]
                elif op == "delete":
                    group.delete_child(child)
                else:
                    child.suspend()
        case["edits"].append((op, path, new))
        expected.append(rows(root))
    for flow in root.flows.values():
        flow.begin()
    case["edits"].append(("begin", "/", None))
    expected.append(rows(root))
    return case, expected


def main():
    totals = [0, 0]
    operations = st.sampled_from(
        ["load", "append", "suspend", "update", "delete", "delete_flow"]
    )

    @settings(max_examples=150, deadline=None, derandomize=True)
    @given(st.lists(st.tuples(operations, st.integers(0, 12)), min_size=1, max_size=24))
    def compare(choices):
        case, expected = scenario(choices)
        proc = subprocess.run(
            [Path("native/target/debug/examples/tree_trace")],
            input=json.dumps(case),
            text=True,
            capture_output=True,
            check=True,
        )
        actual = [json.loads(line) for line in proc.stdout.splitlines()]
        for step, (left, right) in enumerate(zip(expected, actual, strict=True)):
            assert left == right, (step, case["edits"][step], left, right)
        totals[0] += 1
        totals[1] += len(expected)

    compare()
    print(f"Matched {totals[0]} cases, {totals[1]} steps")


if __name__ == "__main__":
    main()
