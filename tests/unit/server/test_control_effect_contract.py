"""Characterize the original snapshot contract, including failure boundaries."""

from unittest.mock import Mock

import pytest

from takler.core import Bunch
from takler.exceptions import FlowStateError
from takler.protocol.commands import (
    BeginCommand,
    ForceCommand,
    RequeueCommand,
    ResumeCommand,
    RunCommand,
    SuspendCommand,
)
from takler.server import batch
from takler.server.scheduler import Scheduler


class SnapshotScheduler(Scheduler):
    """An extension must use the compatibility path for every target."""


@pytest.fixture
def tree(monkeypatch):
    bunch = Bunch()
    flow = bunch.add_flow("f")
    task = flow.add_task("a")
    task.add_event("ready")
    other = flow.add_task("b")
    flow.begin()
    scheduler = SnapshotScheduler(bunch)
    spy = Mock(wraps=batch._snapshot)
    monkeypatch.setattr(batch, "_snapshot", spy)
    try:
        yield scheduler, task, other, spy
    finally:
        scheduler.query_service.close()


@pytest.mark.parametrize(
    "name,command,second_flag,snapshots",
    [
        ("requeue", RequeueCommand(node_paths=["/f/a"]), 0, 4),
        ("force", ForceCommand(paths=["/f/a:ready"], state="set"), 0, 4),
        ("force", ForceCommand(paths=["/f/a"], state="complete"), 0, 4),
        ("suspend", SuspendCommand(node_paths=["/f/a"]), 0, 4),
        ("resume", ResumeCommand(node_paths=["/f/a"]), 0, 4),
        # A successful RUN is accepted unconditionally, so only its
        # rejection needs an after-snapshot.
        ("run", RunCommand(node_paths=["/f/a"]), 14, 3),
    ],
)
def test_repeated_controls_on_the_snapshot_path(
    tree, name, command, second_flag, snapshots
):
    scheduler, task, _, spy = tree
    if name == "requeue":
        task.set_event("ready", True)
    if name == "resume":
        task.suspend()
    operation = getattr(scheduler, "run_command_" + name)
    field = "paths" if name == "force" else "node_paths"
    empty = operation(command.model_copy(update={field: []}))
    assert empty.flag == 15 and not empty.results
    spy.assert_not_called()
    (target,) = getattr(command, field)
    result = operation(command.model_copy(update={field: [target, "bad", target]}))
    assert [(r.index, r.target, r.flag, r.effect) for r in result.results] == [
        (0, target, 0, "applied"),
        (1, "bad", 11, "none"),
        (2, target, second_flag, "none"),
    ]
    assert result.flag == 16 and result._had_exception
    assert spy.call_count == snapshots


def test_begin_expands_once_and_rejects_invalid_syntax_before_snapshots(tree):
    scheduler, _, _, spy = tree
    scheduler.bunch.add_flow("later")
    malformed = scheduler.run_command_begin(BeginCommand(flow_name="f/a"))
    assert [(r.flag, r.effect) for r in malformed.results] == [(11, "none")]
    spy.assert_not_called()
    result = scheduler.run_command_begin(BeginCommand())
    assert [(r.target, r.flag, r.effect) for r in result.results] == [
        ("/f", 14, "none"),
        ("/later", 0, "applied"),
    ]
    assert result.flag == 16 and spy.call_count == 4


@pytest.mark.parametrize(
    "error,mutate,expected,shots",
    [
        (FlowStateError, False, "none", 2),
        (FlowStateError, True, "partial", 2),
        (RuntimeError, True, "unknown", 1),
    ],
)
def test_failure_observes_off_target_effect_only_when_classifiable(
    tree, monkeypatch, error, mutate, expected, shots
):
    scheduler, task, other, spy = tree
    observed = []

    def fail():
        observed.append(spy.call_count)
        if mutate:
            other.suspend()
        raise error("do not expose")

    monkeypatch.setattr(task, "requeue", fail)
    response = scheduler.run_command_requeue(RequeueCommand(node_paths=["bad", "/f/a"]))
    assert observed == [1]  # Only the second item reached the operation.
    assert spy.call_count == shots
    assert [item.effect for item in response.results] == ["none", expected]
    assert other.state.suspended is mutate
    assert response._had_exception and "do not expose" not in response.model_dump_json()
