"""Requeue effects reflect serialized differences, including repeated resets."""

from copy import deepcopy

import pytest

from takler.core import Bunch
from takler.protocol.commands import RequeueCommand
from takler.server.scheduler import Scheduler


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
    response = scheduler.run_command_requeue(
        RequeueCommand(node_paths=[task.node_path, task.node_path])
    )
    assert response.flag == 0
    assert [r.effect for r in response.results] == [expected, "none"]
    assert (before != scheduler.bunch.to_dict()) == (expected == "applied")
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
