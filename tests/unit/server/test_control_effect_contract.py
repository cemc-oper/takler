"""Characterize the original snapshot contract, including failure boundaries."""

import asyncio
from copy import deepcopy
from unittest.mock import Mock, patch

import pytest

from takler.core import Bunch
from takler.exceptions import FlowStateError
from takler.protocol.commands import (
    BeginCommand,
    Command,
    ForceCommand,
    RequeueCommand,
    ResumeCommand,
    RunCommand,
    SuspendCommand,
)
from takler.server import batch
from takler.server.handlers import CommandHandlers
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


def build_controls():
    bunch = Bunch()
    flow = bunch.add_flow("f")
    flow.add_limit("slots", 2)
    for name in ("a", "b"):
        task = flow.add_task(name)
        task.add_event("ready")
        task.add_meter("progress", 0, 10)
    flow.begin()
    return bunch


async def replay_controls(initial, commands, scheduler_type, install=None):
    """Use independent trees but identical identities, timestamps and inputs."""
    scheduler = scheduler_type(deepcopy(initial))
    handler = CommandHandlers(scheduler)
    history = []
    callbacks = []
    try:
        if install:
            install(scheduler, callbacks)
        with patch.object(batch, "_snapshot", wraps=batch._snapshot) as spy:
            for kind, request in commands:
                old_revision = scheduler.query_changes.revision
                reply = await handler.handle(kind, request.model_copy(deep=True))
                version = scheduler.version_store.pin()
                limit = scheduler.bunch.find_flow("f").find_limit("slots")
                history.append(
                    dict(
                        results=[r.model_dump() for r in reply.results],
                        batch=(reply.flag, reply.message, reply._had_exception),
                        tree=deepcopy(scheduler.bunch.to_dict()),
                        resources=(limit.value, frozenset(limit.node_paths)),
                        revision=version.state_version,
                        # Compare all exposed rows without the wall-clock as_of.
                        public={r.path: r.public for r in version.iter_nodes()},
                        changes=tuple(
                            b.changes
                            for b in scheduler.query_changes.since(old_revision)
                        ),
                        callbacks=tuple(callbacks),
                    )
                )
            return history, spy.call_count
    finally:
        scheduler.query_service.close()


def compare_controls(expected, actual):
    for step, (left, right) in enumerate(zip(expected, actual, strict=True)):
        for index, (item, other) in enumerate(
            zip(left["results"], right["results"], strict=True)
        ):
            assert item == other, f"command {step}, target {index}"
        for key in left.keys() - {"results"}:
            assert left[key] == right[key], f"command {step}, {key}"


def compare_strategies(initial, commands, install=None):
    async def exercise():
        results = []
        for cls in (SnapshotScheduler, Scheduler):
            results.append(await replay_controls(initial, commands, cls, install))
        return results

    (reference, legacy_count), (chosen, selected_count) = asyncio.run(exercise())
    compare_controls(reference, chosen)
    return chosen, legacy_count, selected_count


def test_control_differential_and_first_wrong_item():
    commands = [
        (Command.SUSPEND, SuspendCommand(node_paths=["/f/b", "/f/b"])),
        (Command.RESUME, ResumeCommand(node_paths=["/f/b"])),
        (Command.FORCE, ForceCommand(paths=["/f/a:ready"] * 2, state="set")),
        (Command.REQUEUE, RequeueCommand(node_paths=["/f/a", "/missing", "/f/a"])),
    ]
    history, legacy_count, selected_count = compare_strategies(
        build_controls(), commands
    )
    assert selected_count < legacy_count
    corrupted = deepcopy(history)
    corrupted[2]["results"][1]["effect"] = "applied"
    corrupted[3]["results"][0]["target"] = "/f/b"
    with pytest.raises(AssertionError, match="command 2, target 1"):
        compare_controls(history, corrupted)


def test_differential_preserves_nonlocal_writes_and_callback_counts():
    def install(scheduler, calls):
        def interrupt():
            calls.append("first")
            scheduler.bunch.find_node("/f/b").suspend()
            raise FlowStateError("interrupted")

        scheduler.bunch.find_node("/f/a").requeue = interrupt

    commands = [(Command.REQUEUE, RequeueCommand(node_paths=["/f/a", "/f/b"]))]
    history, _, _ = compare_strategies(build_controls(), commands, install)
    assert history[0]["callbacks"] == ("first",)
    assert history[0]["results"][0]["effect"] == "partial"


def test_differential_observes_slot_release_only_once():
    bunch = build_controls()
    task = bunch.find_node("/f/b")
    task.add_in_limit("slots")
    assert task.run()
    assert task.parent.find_limit("slots").value == 1
    commands = [
        (Command.REQUEUE, RequeueCommand(node_paths=["/f/b"])),
        (Command.REQUEUE, RequeueCommand(node_paths=["/f/b"])),
    ]
    history, _, _ = compare_strategies(bunch, commands)
    assert [h["resources"] for h in history] == [(0, frozenset())] * 2
    assert [h["results"][0]["effect"] for h in history] == ["applied", "none"]
