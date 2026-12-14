"""An original Python object remains a view across native commands and rebinds."""

from datetime import datetime, timedelta
from pathlib import Path

import takler_core_native as native

from native.tools.reference.public_api import Collector
from takler._native.tree import LiveTree
from takler.core import Bunch, NodeStatus, RepeatDate
from takler.visitor import pre_order_travel


def test_retained_handles_and_preorder():
    bunch = Bunch()
    flow = bunch.add_flow("f")
    group = flow.add_container("g")
    task = group.add_task("t")
    event = task.add_event("ready", True)
    meter = task.add_meter("count", -3, 7)
    param = group.add_parameter("path", Path("work"))
    time = task.add_time("12:15")
    repeat = task.add_repeat(RepeatDate("day", 20260101, 20260103))
    task.add_trigger("./t == complete")
    expr = task.trigger_expression
    state = task.state
    flow.begin()
    start = flow.calendar.flow_time
    tree = LiveTree(bunch, native)
    assert not {"node_status", "suspended"}.intersection(vars(state))
    assert "try_no" not in vars(task) and "_value" not in vars(param)
    assert flow.calendar.flow_time == start
    assert isinstance(start, datetime) and flow.calendar.duration == timedelta()
    assert group.find_parameter("path") is param and param.value == Path("work")
    index = task._native_ref.index
    for name, value in (
        ("node_status", NodeStatus.active.value),
        ("event", False),
        ("meter", 3),
        ("time", True),
        ("trigger", True),
        ("repeat", 20260102),
        ("task_id", "external"),
    ):
        tree.core.write(index, name, 0, value)
    tree.publish()
    assert task.parent is group and group.parent is flow
    assert bunch.find_node("/f/g/t") is task and task.state is state
    assert group.computed_status(True) is NodeStatus.active
    assert state.node_status is NodeStatus.active and task.task_id == "external"
    assert not event.value and meter.value == 3 and time.free and expr.free
    assert repeat.value == 20260102
    visitor = Collector()
    pre_order_travel(flow, visitor)
    assert visitor.rows == [
        ["/f", "Flow", "queued"],
        ["/f/g", "NodeContainer", "queued"],
        ["/f/g/t", "Task", "active"],
    ]
    group.add_task("later")
    tree.flush()
    assert group.computed_status(True) is NodeStatus.active
    assert task.task_id == "external" and task.state is state
    assert flow.calendar.flow_time == start and repeat.value == 20260102
    assert not event.value and meter.value == 3 and time.free and expr.free


def test_reservation_follows_original_task_through_layout_change():
    root = Bunch()
    root.add_flow("prefix")
    flow = root.add_flow("f")
    pool = flow.add_limit("cpus", 3)
    t = flow.add_task("t")
    t.add_in_limit("cpus", tokens=2)
    flow.begin()
    tree = LiveTree(root, native)
    tree.core.write(t._native_ref.index, "node_status", 0, NodeStatus.submitted.value)
    tree.publish()
    assert pool.value == 2 and pool.node_paths == {"/f/t"}
    old_index = t._native_ref.index
    root.delete_flow("prefix")
    assert t._native_ref.index != old_index and t._native_ref.resolve() is t
    assert pool.value == 2 and pool.node_paths == {"/f/t"}
    tree.core.write(t._native_ref.index, "node_status", 0, NodeStatus.complete.value)
    tree.publish()
    assert pool.value == 0 and not pool.node_paths
