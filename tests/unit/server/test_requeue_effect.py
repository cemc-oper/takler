"""Requeue effects reflect serialized differences, including repeated resets."""

from copy import deepcopy
import logging
from unittest.mock import Mock

import pytest

from takler.core import Bunch, NodeStatus, RepeatDate, Task
from takler.exceptions import AttemptMismatchError, FlowStateError
from takler.logging.backends.stdlib_backend import StdlibBackend
from takler.protocol.commands import CompleteCommand, RequeueCommand
from takler.server import batch, run_effect, scheduler as scheduler_module
from takler.server.scheduler import Scheduler


@pytest.fixture(autouse=True)
def quiet_controls(monkeypatch):
    adapter = StdlibBackend().get_named_logger("server.scheduler")
    monkeypatch.setattr(adapter._logger, "level", logging.WARNING)
    monkeypatch.setattr(adapter._logger, "_cache", {})
    monkeypatch.setattr(scheduler_module, "logger", adapter)


@pytest.fixture
def leaf():
    bunch = Bunch()
    flow = bunch.add_flow("f")
    group = flow.add_container("g")
    task = group.add_task("t")
    task.add_event("ready")
    task.add_meter("progress", 2, 20)
    flow.begin()
    scheduler = Scheduler(bunch)
    try:
        yield scheduler, task
    finally:
        scheduler.query_service.close()


@pytest.mark.parametrize(
    "initial, serial_delta, expected",
    [
        ("idle", 0, "none"),
        ("event", 1, "applied"),
        ("meter", 1, "applied"),
        ("attempt", 1, "applied"),
        ("private", 1, "none"),
        ("empty_details", 1, "none"),
    ],
)
def test_reset_serial_does_not_define_the_result(leaf, initial, serial_delta, expected):
    scheduler, task = leaf
    if initial == "event":
        task.set_event("ready", True)
    elif initial == "meter":
        task.set_meter("progress", 7)
    elif initial == "attempt":
        assert task.run()
        task.init("local")
    elif initial == "private":
        task.job_password = "synthetic"
    elif initial == "empty_details":
        task.submitted_at = None

    tree = scheduler.core_backend.tree
    serial = tree.serial
    before = deepcopy(scheduler.bunch.to_dict())
    evidence = run_effect.controlled_requeue(scheduler, task.node_path)
    assert (evidence is None) == (initial == "private")
    response = scheduler.run_command_requeue(
        RequeueCommand(node_paths=[task.node_path, task.node_path])
    )
    assert response.flag == 0
    assert [r.effect for r in response.results] == [expected, "none"]
    assert (before != scheduler.bunch.to_dict()) == (expected == "applied")
    if evidence is not None:
        assert evidence.effect() == ("partial" if expected == "applied" else "none")
    assert tree.serial == serial + serial_delta
    assert task.job_password is None and task.attempt_id is None
    assert not task.find_event("ready").value
    assert task.find_meter("progress").value == 2


@pytest.mark.parametrize("leaf_first", [True, False])
def test_overlapping_reset_reports_only_the_first_visible_change(leaf, leaf_first):
    scheduler, task = leaf
    task.set_event("ready", True)
    paths = [task.node_path, task.parent.node_path]
    if not leaf_first:
        paths.reverse()
    response = scheduler.run_command_requeue(RequeueCommand(node_paths=paths))
    assert [r.target for r in response.results] == paths
    assert [r.effect for r in response.results] == ["applied", "none"]
    assert response.flag == 0 and not task.find_event("ready").value


def test_only_registered_leaves_qualify(leaf):
    scheduler, task = leaf
    for path in ("/f", "/f/g", "/f/g/missing"):
        assert run_effect._requeue_target(scheduler, path) is None
    tree, node, owner = run_effect._requeue_target(scheduler, task.node_path)
    assert node is owner.resolve() is task
    assert tree is scheduler.core_backend.tree
    task.parent.add_task("new")
    assert tree.dirty
    assert run_effect._requeue_target(scheduler, task.node_path) is None
    assert tree.dirty


@pytest.mark.parametrize(
    "change", ["parent", "field", "target", "lookup", "reset", "ancestor", "core"]
)
def test_qualification_rejects_changed_owners_and_hooks(leaf, change, monkeypatch):
    scheduler, task = leaf
    path = task.node_path
    tree = scheduler.core_backend.tree
    spy = Mock()
    owner, attr, value = {
        "parent": (task.parent, "_native_ref", task._native_ref),
        "field": (task.meters[0], "_native_ref", task.parent._native_ref),
        "target": (task, "_native_ref", task.parent._native_ref),
        "lookup": (scheduler.bunch, "find_node", spy),
        "ancestor": (task.parent, "get_root", spy),
        "reset": (task, "requeue", spy),
        "core": (tree, "core", spy),
    }[change]
    assert run_effect._requeue_target(scheduler, path) is not None
    monkeypatch.setattr(owner, attr, value)
    assert run_effect._requeue_target(scheduler, path) is None
    assert not spy.mock_calls


def test_custom_task_never_qualifies():
    class CustomTask(Task):
        def requeue(self, reset_repeat=True):
            pytest.fail("qualification must not run a task")

    bunch = Bunch()
    flow = bunch.add_flow("f")
    task = CustomTask("custom")
    flow.add_task(task)
    scheduler = Scheduler(bunch)
    try:
        assert run_effect._requeue_target(scheduler, task.node_path) is None
    finally:
        scheduler.query_service.close()


@pytest.mark.parametrize(
    "attr",
    [
        "task_id",
        "aborted_reason",
        "try_no",
        "attempt_id",
        "submitted_at",
        "started_at",
        "ended_at",
        "job_path",
        "jobout_path",
        "orvix_info_path",
        "is_complete_triggered",
    ],
)
def test_single_visible_attempt_field_is_sufficient(leaf, attr):
    scheduler, task = leaf
    value = {"try_no": 3, "is_complete_triggered": True}.get(attr, "test")
    setattr(task, attr, value)
    before = deepcopy(scheduler.bunch.to_dict())
    evidence = run_effect.controlled_requeue(scheduler, task.node_path)
    task.requeue()
    assert before != scheduler.bunch.to_dict()
    assert evidence.effect() == "partial"


def test_rejection_preserves_live_attempt_and_limit():
    bunch = Bunch()
    flow = bunch.add_flow("f")
    slots = flow.add_limit("slots", 1)
    task = flow.add_task("t")
    task.add_in_limit("slots")
    flow.begin()
    scheduler = Scheduler(bunch)
    try:
        assert task.run()
        task.submission_unknown_reason = "pending"
        before = deepcopy(bunch.to_dict())
        evidence = run_effect.controlled_requeue(scheduler, task.node_path)
        with pytest.raises(FlowStateError):
            task.requeue()
        assert before == bunch.to_dict()
        assert evidence.effect() == "none"
        assert slots.value == 1 and slots.node_paths == {task.node_path}
        task.submission_unknown_reason = None
        evidence = run_effect.controlled_requeue(scheduler, task.node_path)
        task.requeue()
        assert evidence.effect() == "partial"
        assert slots.value == 0 and not slots.node_paths
    finally:
        scheduler.query_service.close()


def test_unpaired_generated_binding_can_be_public_on_another_node(leaf):
    scheduler, task = leaf
    alias = task.generated_parameters.takler_rid
    alias.value = "unpaired"
    assert task.task_id is None and task.attempt_id is None
    task.parent.user_parameters[alias.name] = alias
    assert run_effect.controlled_requeue(scheduler, task.node_path) is None
    before = deepcopy(scheduler.bunch.to_dict())
    task.requeue()
    assert alias.value is None and scheduler.bunch.to_dict() != before


def test_mixed_requeue_checks_eligibility_per_item(monkeypatch):
    bunch = Bunch()
    flow = bunch.add_flow("f")
    pending = flow.add_task("pending")
    active = flow.add_task("active")
    idle = bunch.add_flow("idle").add_task("t")
    flow.begin()
    scheduler = Scheduler(bunch)
    try:
        assert pending.run() and active.run()
        pending.submission_unknown_reason = "pending"
        attempt = pending.attempt_id
        spy = Mock(wraps=batch._snapshot)
        monkeypatch.setattr(batch, "_snapshot", spy)
        paths = [
            "bad",
            idle.node_path,
            "/missing",
            pending.node_path,
            active.node_path,
            active.node_path,
        ]
        result = scheduler.run_command_requeue(RequeueCommand(node_paths=paths))
        assert result.flag == 16 and result._had_exception
        assert [r.target for r in result.results] == paths
        assert [(r.flag, r.effect) for r in result.results] == [
            (11, "none"),
            (14, "none"),
            (10, "none"),
            (14, "none"),
            (0, "applied"),
            (0, "none"),
        ]
        assert pending.attempt_id == attempt and active.attempt_id is None
        assert spy.call_count == 2  # Only the missing path uses snapshots.
    finally:
        scheduler.query_service.close()


def test_reset_rechecks_method_replacement_after_a_fallback(leaf, monkeypatch):
    scheduler, task = leaf
    spy = Mock(wraps=batch._snapshot)
    monkeypatch.setattr(batch, "_snapshot", spy)
    calls = []

    def replace():
        calls.append("first")
        task.requeue = reject

    def reject():
        calls.append("next")
        task.parent.suspend()
        raise FlowStateError("interrupted")

    monkeypatch.setattr(task, "requeue", replace)
    result = scheduler.run_command_requeue(
        RequeueCommand(node_paths=[task.node_path] * 2)
    )
    assert [(r.flag, r.effect) for r in result.results] == [
        (0, "none"),
        (14, "partial"),
    ]
    assert spy.call_count == 4 and calls == ["first", "next"]


def test_active_reset_releases_cross_flow_claim_once_and_rejects_stale_completion(
    monkeypatch,
):
    bunch = Bunch()
    pool = bunch.add_flow("pool").add_limit("slots", 2)
    flow = bunch.add_flow("f")
    task = flow.add_task("t")
    sibling = flow.add_task("s")
    for child in (task, sibling):
        child.add_in_limit("slots", "/pool")
    task.add_event("ready")
    task.add_event("enabled", True)
    task.add_meter("x", 0, 10)
    task.add_meter("y", 2, 20)
    flow.begin()
    scheduler = Scheduler(bunch)
    try:
        assert task.run() and sibling.run()
        task.init("job")
        task.job_path = "job"
        task.jobout_path = "jobout"
        task.set_event("ready", True)
        task.set_event("enabled", False)
        task.set_meter("y", 7)
        assert pool.node_paths == {task.node_path, sibling.node_path}
        old = CompleteCommand(node_path=task.node_path, attempt_id=task.attempt_id)
        before_parent = flow.state.node_status
        spy = Mock(wraps=batch._snapshot)
        monkeypatch.setattr(batch, "_snapshot", spy)
        result = scheduler.run_command_requeue(
            RequeueCommand(node_paths=[task.node_path] * 2)
        )
        assert [r.effect for r in result.results] == ["applied", "none"]
        spy.assert_not_called()
        assert task.state.node_status is NodeStatus.queued
        assert flow.state.node_status is before_parent
        assert pool.value == 1 and pool.node_paths == {sibling.node_path}
        assert task.try_no == 0 and task.task_id is None
        assert task.job_path is task.jobout_path is task.job_password is None
        assert task.submitted_at is task.started_at is task.attempt_id is None
        assert [e.value for e in task.events] == [False, True]
        assert [m.value for m in task.meters] == [0, 2]
        generated = task.generated_parameters
        assert generated.takler_pass.value is generated.takler_rid.value is None
        assert generated.takler_attempt_id.value is None
        with pytest.raises(AttemptMismatchError):
            scheduler.run_command_complete(old)
        assert task.run() and task.attempt_id != old.attempt_id
        assert pool.value == 2 and task.try_no == 1
        before = deepcopy(bunch.to_dict())
        with pytest.raises(AttemptMismatchError):
            scheduler.run_command_complete(old)
        assert before == bunch.to_dict()
    finally:
        scheduler.query_service.close()


def test_complex_leaf_uses_snapshots_and_resets_time_trigger_and_repeat(monkeypatch):
    bunch = Bunch()
    flow = bunch.add_flow("f")
    flow.add_task("prior")
    task = flow.add_task("t")
    date = task.add_repeat(RepeatDate("DAY", "20260101", "20260131"))
    at = task.add_time("12:30")
    task.add_trigger("./prior == complete")
    flow.begin()
    scheduler = Scheduler(bunch)
    try:
        date.change("20260110")
        at.free = task.trigger_expression.free = True
        assert date.value == 20260110 and at.free and task.trigger_expression.free
        spy = Mock(wraps=batch._snapshot)
        monkeypatch.setattr(batch, "_snapshot", spy)
        result = scheduler.run_command_requeue(
            RequeueCommand(node_paths=[task.node_path] * 2)
        )
        assert [r.effect for r in result.results] == ["applied", "none"]
        assert spy.call_count == 4
        assert (
            date.value == 20260101 and not at.free and not task.trigger_expression.free
        )
    finally:
        scheduler.query_service.close()
