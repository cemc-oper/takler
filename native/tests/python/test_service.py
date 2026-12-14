"""Scheduling, manual visits and custom callbacks on a live service."""

from datetime import datetime
import sys
from types import SimpleNamespace

import pytest

from takler.core import Bunch, NodeContainer, NodeStatus, Task
from takler.server.scheduler import Scheduler


def test_backend_fails_before_attaching(monkeypatch):
    monkeypatch.delenv("TAKLER_CORE_BACKEND", raising=False)
    assert Scheduler(Bunch()).core_backend.name == "rust"
    bunch = Bunch()
    monkeypatch.setenv("TAKLER_CORE_BACKEND", "invalid")
    with pytest.raises(ValueError):
        Scheduler(bunch)
    monkeypatch.setenv("TAKLER_CORE_BACKEND", "rust")
    for module in [None, SimpleNamespace(SERVICE_API=-1)]:
        monkeypatch.setitem(sys.modules, "takler_core_native", module)
        with pytest.raises(RuntimeError, match="takler-core-native"):
            Scheduler(bunch)
        assert not hasattr(bunch, "_query_tracker")


def test_live_core_handles_suspension_completion_and_shared_slots():
    root = Bunch()
    flow = root.add_flow("f")
    flow.add_limit("work", 1)
    group = flow.add_container("g")
    a = group.add_task("a")
    b = group.add_task("b")
    c = group.add_task("c")
    c.add_trigger("./b == complete")
    c.add_complete_trigger("./a == complete")
    for task in (a, b):
        task.add_in_limit("work")
    flow.begin()
    server = Scheduler(root)

    def tick():
        list(server._flow_work("f", flow, datetime.now()))

    group.suspend()
    tick()
    assert a.try_no == b.try_no == 0
    group.resume()
    tick()
    assert a.try_no == 1 and b.try_no == 0
    a.complete()
    tick()
    assert (
        b.try_no == 1
        and c.is_complete_triggered
        and c.state.node_status is NodeStatus.complete
    )
    assert server.core_backend.calls > 0


def test_live_actions_are_chosen_by_rust(monkeypatch):
    monkeypatch.setenv("TAKLER_CORE_BACKEND", "rust")
    root = Bunch()
    flow = root.add_flow("f")
    tasks = [flow.add_task(str(i)) for i in range(16)]
    flow.begin()
    server = Scheduler(root)
    server.core_backend.budget = 16

    def forbidden(*args):
        raise AssertionError("legacy decision")

    monkeypatch.setattr(Task, "check_dependencies", forbidden)
    server._process_flow("f", flow, datetime.now())
    assert all(t.try_no == 1 for t in tasks)
    before = server.core_backend.calls
    server._process_flow("f", flow, datetime.now())
    assert server.core_backend.calls - before == 2


def test_opaque_dependency_hook_runs_once(monkeypatch):
    class Delegate(NodeContainer):
        calls = 0

        def resolve_dependencies(self):
            self.calls += 1
            return False

    monkeypatch.setenv("TAKLER_CORE_BACKEND", "rust")
    root = Bunch()
    flow = root.add_flow("f")
    group = flow.add_container(Delegate("d"))
    inside = group.add_task("inside")
    sibling = flow.add_task("outside")
    flow.begin()
    Scheduler(root)._process_flow("f", flow, datetime.now())
    assert group.calls == 1 and inside.try_no == 0 and sibling.try_no == 1


def test_manual_visit_uses_live_decisions_without_advancing_calendar(monkeypatch):
    root = Bunch()
    root.add_flow("unbegun").add_task("waiting")
    flow = root.add_flow("f")
    pool = flow.add_limit("work", 1)
    first, second = (flow.add_task(name) for name in ("a", "b"))
    for item in (first, second):
        item.add_in_limit("work")
    second.add_trigger("./a == complete")
    service = Scheduler(root)
    flow.begin()
    clock = flow.calendar.flow_time

    def forbidden(*args):
        pytest.fail("manual visit bypassed the live scheduler or ticked the calendar")

    monkeypatch.setattr(Task, "check_dependencies", forbidden)
    monkeypatch.setattr(flow, "update_calendar", forbidden)
    service.travel_bunch()
    assert first.try_no == 1 and pool.node_paths == {first.node_path}
    assert not second.try_no
    first.complete()
    service.travel_bunch()
    assert second.try_no == 1 and pool.node_paths == {second.node_path}
    assert flow.calendar.flow_time == clock
    assert not root.find_node("/unbegun/waiting").try_no
