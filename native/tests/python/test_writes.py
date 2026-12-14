"""The unmodified public API contract executes against a live Rust registry."""

from datetime import timedelta
import json

import pytest
import takler_core_native as native

from native.tools.reference.public_api import FIXTURE, exercise
from takler._native.tree import LiveTree
from takler.core import Bunch, NodeStatus
from takler.exceptions import FlowStateError
from takler.server.query_changes import QueryChanges


def test_import_does_not_turn_status_only_into_a_reservation():
    bunch = Bunch()
    flow = bunch.add_flow("f")
    pool = flow.add_limit("work", 1)
    active = flow.add_task("active")
    waiting = flow.add_task("waiting")
    for task in (active, waiting):
        task.add_in_limit("work")
    flow.begin()
    active.set_node_status_only(NodeStatus.submitted)
    LiveTree(bunch, native)
    assert active.state.node_status is NodeStatus.submitted
    assert not pool.node_paths and pool.value == 0
    with pytest.raises(FlowStateError, match="capacity"):
        waiting.run()
    assert not waiting.attempt_id
    active.set_node_status_only(NodeStatus.complete)
    assert waiting.run()
    assert pool.node_paths == {waiting.node_path} and pool.value == 1


def test_import_blocks_undercounted_holders_until_reconciled():
    bunch = Bunch()
    flow = bunch.add_flow("f")
    pool = flow.add_limit("work", 2)
    active = flow.add_task("active")
    active.add_in_limit("work")
    waiting = flow.add_task("waiting")
    waiting.add_in_limit("work")
    flow.begin()
    active.set_node_status_only(NodeStatus.submitted)
    pool.node_paths = {active.node_path}
    pool.value = 0
    LiveTree(bunch, native)
    with pytest.raises(FlowStateError, match="capacity"):
        waiting.run()
    pool.value = 1
    assert waiting.run()
    assert pool.value == 2 and pool.node_paths == {active.node_path, waiting.node_path}


def test_public_example_unchanged():
    b = Bunch()
    LiveTree(b, native)
    assert exercise(b) == json.loads(FIXTURE.read_text())["example"]


def test_sync_actions_and_immediate_reads():
    b = Bunch()
    journal = b._query_tracker = QueryChanges()
    tree = LiveTree(b, native)
    f = b.add_flow("f")
    f.add_limit("limit", 1)
    t = f.add_task("a")
    t.add_in_limit("limit")
    second = f.add_task("b")
    second.add_trigger("./a == complete")
    date = f.generated_parameters.date
    assert f.begin() is None
    assert f.state.node_status is t.state.node_status is NodeStatus.queued
    assert not tree.dirty and f.calendar.initial_time
    t0 = f.calendar.initial_time
    assert (
        f.update_calendar(f.calendar.initial_real_time + timedelta(seconds=1)) is None
    )
    assert date.value == f.calendar.flow_time.strftime("%Y-%m-%d")
    assert f.calendar.flow_time == t0 + timedelta(seconds=1)
    assert not second.check_dependencies()
    assert t.check_dependencies()
    t.suspend()
    assert not t.check_dependencies()
    t.resume()
    t.set_node_status(NodeStatus.submitted)
    assert f.state.node_status is NodeStatus.submitted
    assert f.limits[0].value == 1
    t.set_node_status(NodeStatus.complete)
    assert f.limits[0].value == 0
    assert second.check_dependencies()
    assert journal.revision > 1
    with pytest.raises(FlowStateError, match="already begun"):
        f.begin()
    t.state.suspended = True
    t.default_node_status = NodeStatus.complete
    f.begin(force=True)
    assert t.state.suspended and t.state.node_status is NodeStatus.complete


def test_pending_unknown_and_generated_credentials():
    b = Bunch()
    tree = LiveTree(b, native)
    flow = b.add_flow("f")
    task = flow.add_task("t")
    flow.begin()
    task.increment_try_no()
    generated = task.generated_parameters
    assert "_value" not in vars(generated.takler_pass)
    assert generated.takler_pass.value == task.job_password
    task.set_node_status(NodeStatus.submitted)
    task.mark_submission_unknown("verify")
    with pytest.raises(FlowStateError, match="operator verification"):
        flow.requeue()
    assert task.state.node_status is NodeStatus.submitted
    assert task.submission_unknown_reason == "verify"
    task.set_node_status(NodeStatus.aborted)
    flow.requeue()
    assert task.job_password is None and generated.takler_pass.value is None
    assert tree.core.read(task._native_ref.index, "try_no", 0) == 0


def test_status_only_reconciliation_uses_the_live_reservations(monkeypatch):
    root = Bunch()
    flow = root.add_flow("f")
    shared = flow.add_limit("worker", 1)
    first, second = (flow.add_task(name) for name in ("a", "b"))
    local = second.add_limit("local", 1)
    second.add_in_limit("local")
    for job in (first, second):
        job.add_in_limit("worker")
    tree = LiveTree(root, native)
    flow.begin()
    assert first.run()
    second.set_node_status_only(NodeStatus.submitted)
    monkeypatch.setattr(second, "increment_in_limit", lambda *args: pytest.fail())
    with pytest.raises(FlowStateError, match="capacity"):
        second.update_limits()
    assert shared.node_paths == {first.node_path} and local.value == 0
    first.complete()
    for _ in range(2):
        second.update_limits()
        assert shared.node_paths == local.node_paths == {second.node_path}
    second.set_node_status_only(NodeStatus.queued)
    monkeypatch.setattr(second, "decrement_in_limit", lambda *args: pytest.fail())
    for _ in range(2):
        second.update_limits()
    assert shared.value == local.value == 0
    assert not tree.core.pending()
