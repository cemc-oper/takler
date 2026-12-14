"""Pair the same public calls with and without registration after every step."""

from hypothesis import given, settings, strategies as st
import takler_core_native as native

from takler.core import Bunch, NodeStatus, Task
from takler._native.tree import LiveTree
from takler.exceptions import FlowStateError
from takler.serialization.builder import walk


def build():
    root = Bunch()
    f = root.add_flow("f")
    f.add_limit("workers", 1)
    group = f.add_container("group")
    group.add_in_limit("workers")
    first = group.add_task("a")
    first.add_event("done")
    first.add_meter("counter", 0, 4)
    second = group.add_task("b")
    second.add_trigger("./a:counter > 2")
    second.add_complete_trigger("./a:done == 1")
    f.add_task("c").add_trigger("./group == complete")
    return root


def view(root):
    f = root.find_flow("f")
    nodes = [
        (n.node_path, n.state.node_status, n.state.suspended, n.is_complete_triggered)
        for n in walk(f)
    ]
    tasks = [
        (
            n.try_no,
            bool(n.attempt_id),
            bool(n.job_password),
            n.task_id,
            n.aborted_reason,
            bool(n.submitted_at),
            bool(n.started_at),
            bool(n.ended_at),
        )
        for n in walk(f)
        if isinstance(n, Task)
    ]
    pool = f.limits[0]
    a = root.find_node("/f/group/a")
    return (
        nodes,
        tasks,
        pool.value,
        sorted(pool.node_paths),
        a.events[0].value,
        a.meters[0].value,
    )


def apply(root, operation, offset, value):
    f = root.find_flow("f")
    n = list(walk(f))[offset]
    a = root.find_node("/f/group/a")
    if operation == "scan":
        if tree := getattr(root, "_native_tree", None):
            list(tree.steps(f, value + 1))
        else:
            f.resolve_dependencies()
    elif operation == "event":
        a.events[0].value = bool(value % 2)
    elif operation == "meter":
        a.set_meter("counter", value)
    elif operation == "reset":
        n.requeue()
    elif operation == "begin":
        f.begin(force=True)
    elif operation == "free":
        n.free_dependencies("trigger")
    elif operation == "suspend":
        n.suspend()
    elif operation == "resume":
        n.resume()
    elif isinstance(n, Task):
        if operation == "run":
            try:
                return n.run()
            except FlowStateError:
                return "rejected"
        if n.state.node_status in (NodeStatus.submitted, NodeStatus.active):
            if operation == "complete":
                n.complete()
            elif operation == "abort":
                n.abort("failed")
            elif operation == "init" and n.state.node_status is NodeStatus.submitted:
                n.init("host")


@settings(deadline=None, max_examples=120, derandomize=True, database=None)
@given(
    st.lists(
        st.tuples(
            st.sampled_from(
                (
                    "scan",
                    "suspend",
                    "resume",
                    "run",
                    "init",
                    "abort",
                    "complete",
                    "event",
                    "meter",
                    "reset",
                    "begin",
                    "free",
                )
            ),
            st.integers(0, 4),
            st.integers(0, 4),
        ),
        min_size=1,
        max_size=32,
    )
)
def test_every_public_step_is_visible_before_return(operations):
    reference, live = build(), build()
    tree = LiveTree(live, native)
    for bunch in (reference, live):
        bunch.find_flow("f").begin()
    for args in operations:
        assert apply(reference, *args) == apply(live, *args)
        assert view(reference) == view(live)
        assert not tree.core.pending()
