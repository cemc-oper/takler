"""Characterize the original snapshot contract, including failure boundaries."""

import asyncio
from copy import deepcopy
from unittest.mock import Mock, patch

import pytest
from hypothesis import example, given, settings, strategies as st

from takler.core import Bunch
from takler.exceptions import AttemptMismatchError, FlowStateError
from takler.protocol.commands import (
    BeginCommand,
    Command,
    CompleteCommand,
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
        original = scheduler.bunch.find_node("/f/a")
        attempt = original.attempt_id
        if install:
            install(scheduler, callbacks)
        with patch.object(batch, "_snapshot", wraps=batch._snapshot) as spy:
            for kind, request in commands:
                old_revision = scheduler.query_changes.revision
                reply = await handler.handle(kind, request.model_copy(deep=True))
                if attempt and original.attempt_id != attempt:
                    with pytest.raises(AttemptMismatchError):
                        scheduler.run_command_complete(
                            CompleteCommand(
                                node_path=original.node_path, attempt_id=attempt
                            )
                        )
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


def test_batch_rechecks_another_nodes_new_method_and_then_recovers(quiet_controls):
    def install(server, calls):
        first = server.bunch.find_node("/f/a")
        second = server.bunch.find_node("/f/b")

        def interrupted():
            calls.append("second")
            first.suspend()
            del second.requeue
            raise FlowStateError("off-target update")

        def replace():
            calls.append("first")
            second.requeue = interrupted
            del first.requeue

        first.requeue = replace

    request = RequeueCommand(node_paths=["/f/a", "/f/b", "/f/b"])
    history, full, selected = compare_strategies(
        build_controls(), [(Command.REQUEUE, request)], install
    )
    assert (full, selected) == (6, 4)
    assert history[0]["callbacks"] == ("first", "second")
    assert [r["effect"] for r in history[0]["results"]] == ["none", "partial", "none"]
    assert [c.path for c in history[0]["changes"][0]] == ["/f/a"]


@pytest.mark.parametrize("operation", ["force", "requeue"])
@pytest.mark.parametrize(
    "failure, error, flag, effect, shots",
    [
        ("before", FlowStateError, 14, "unknown", 1),
        ("after", FlowStateError, 14, "unknown", 2),
        (None, FlowStateError, 14, "partial", 2),
        (None, RuntimeError, 99, "unknown", 1),
    ],
)
def test_failed_evidence_does_not_hide_writes_or_replay_the_item(
    operation, failure, error, flag, effect, shots, quiet_controls, monkeypatch
):
    scheduler = Scheduler(build_controls())
    source = scheduler.bunch.find_node("/f/a")
    other = scheduler.bunch.find_node("/f/b")
    calls = []
    serialize = source.to_dict

    def snapshot():
        if failure == ("after" if calls else "before"):
            raise RuntimeError("private snapshot text")
        return serialize()

    def fail(*args):
        calls.append(args)
        other.suspend()
        raise error("private operation text")

    monkeypatch.setattr(source, "to_dict", snapshot)
    spy = Mock(wraps=batch._snapshot)
    monkeypatch.setattr(batch, "_snapshot", spy)
    if operation == "force":
        monkeypatch.setattr(source, "find_event", fail)
        request = ForceCommand(paths=["/f/a:ready", "/f/b:ready"], state="set")
        kind = Command.FORCE
    else:
        monkeypatch.setattr(source, "requeue", fail)
        other.set_event("ready", True)
        request = RequeueCommand(node_paths=["/f/a", "/f/b"])
        kind = Command.REQUEUE
    try:
        before = scheduler.version_store.pin()
        result = asyncio.run(CommandHandlers(scheduler).handle(kind, request))
        assert result.flag == 16 and "private" not in result.model_dump_json()
        assert [(r.flag, r.effect) for r in result.results] == [
            (flag, effect),
            (0, "applied"),
        ]
        # The custom serializer remains installed for the second target.
        # A missing pre-snapshot short-circuits the success comparison.
        subsequent = 1 if failure == "after" else 2
        assert len(calls) == 1 and spy.call_count == shots + subsequent
        after = scheduler.version_store.pin()
        assert after.state_version == before.state_version + 1
        public = after.public_node(other.node_path)
        assert public["state"]["suspended"]
        assert public["events"][0]["value"] is (operation == "force")
        assert not before.public_node(other.node_path)["state"]["suspended"]
    finally:
        scheduler.query_service.close()


@pytest.mark.parametrize("path", ["/f/a", "/f/b"])
@pytest.mark.parametrize("op", ["event", "requeue"])
@pytest.mark.parametrize(
    "timing",
    [
        "offline",
        "live",
        "field",
        "parameter",
        "limit",
        "root",
        "root_parameter",
        "config",
    ],
)
def test_nonlocal_serializer_failure_is_independent_of_lookup_order(
    path, op, timing, quiet_controls
):
    def install(bunch, calls):
        other = bunch.find_node("/f/b" if path.endswith("a") else "/f/a")
        if timing == "field":
            other = other.events[0]

        def broken():
            calls.append("serialize")
            raise RuntimeError("custom serialization failed")

        if timing in ("parameter", "root_parameter"):
            from takler.core.parameter import Parameter

            class CustomParameter(Parameter):
                def to_dict(self):
                    return broken()

            owner = bunch if timing == "root_parameter" else other
            owner.add_parameter(CustomParameter("extra", "0"))
        elif timing == "limit":
            from takler.core.limit import Limit

            class CustomLimit(Limit):
                def to_dict(self):
                    return broken()

            other.add_limit_object(CustomLimit("extra", 1))
        elif timing == "root":
            bunch.state.to_dict = broken
        elif timing == "config":
            from takler.core.bunch import ServerConfig

            class CustomConfig(ServerConfig):
                def to_dict(self):
                    return broken()

            bunch.server_config = CustomConfig()
        else:
            other.to_dict = broken

    if op == "event":
        command = (Command.FORCE, ForceCommand(paths=[path + ":ready"], state="clear"))
    else:
        command = (Command.REQUEUE, RequeueCommand(node_paths=[path]))
    # Compare the receipt directly. The injected serializer cannot be used
    # to produce a post-command tree for the general differential helper.
    observed = []
    for cls in (SnapshotScheduler, Scheduler):
        calls = []
        bunch = build_controls()
        offline = timing in ("offline", "parameter", "limit", "root_parameter")
        if offline:
            install(bunch, calls)
        server = cls(bunch)
        try:
            if not offline:
                install(server.bunch, calls)
            result = asyncio.run(CommandHandlers(server).handle(*command))
            observed.append((result.results[0].effect, calls))
        finally:
            server.query_service.close()
    assert observed[0] == ("applied", ["serialize"])
    assert observed[1] == observed[0]


@pytest.mark.parametrize("kind", ["manager", "claim", "repeat", "root_parameter"])
@pytest.mark.parametrize("timing", ["offline", "live", "class"])
def test_nested_serializer_revokes_evidence_without_running_during_qualification(
    kind, timing, monkeypatch, quiet_controls
):
    from takler.core import RepeatDate
    from takler.server.run_effect import controlled_event, controlled_requeue

    bunch = build_controls()
    other = bunch.find_node("/f/b")
    claim = other.add_in_limit("slots")
    other.add_repeat(RepeatDate("DAY", "20260101", "20260131"))
    field = {
        "manager": other.in_limit_manager,
        "claim": claim,
        "repeat": other.repeat,
        "root_parameter": bunch.add_parameter("marker", "0"),
    }[kind]
    broken = Mock(side_effect=RuntimeError("unrelated serializer"))
    if timing == "offline":
        monkeypatch.setattr(field, "to_dict", broken)
    server = Scheduler(bunch)
    try:
        if timing != "offline":
            assert controlled_requeue(server, "/f/a") is not None
            assert controlled_event(server, "/f/a:ready") is not None
            monkeypatch.setattr(
                type(field) if timing == "class" else field, "to_dict", broken
            )
        assert controlled_requeue(server, "/f/a") is None
        assert controlled_event(server, "/f/a:ready") is None
        broken.assert_not_called()
        result = server.run_command_requeue(RequeueCommand(node_paths=["/f/a"]))
        assert result.results[0].effect == "applied"
        broken.assert_called_once()
    finally:
        server.query_service.close()


def test_serialization_override_is_scoped_to_its_current_registration(quiet_controls):
    from takler.server.run_effect import controlled_requeue

    server = Scheduler(build_controls())
    independent = Scheduler(build_controls())
    try:
        branch = server.bunch.find_node("/f/b")
        branch.to_dict = Mock(wraps=branch.to_dict)
        assert controlled_requeue(server, "/f/a") is None
        assert controlled_requeue(independent, "/f/a") is not None
        branch.to_dict.assert_not_called()
        del branch.to_dict
        # The next normal structural registration checks every field again.
        branch.add_parameter("added", "value")
        server.version_store.pin()
        assert controlled_requeue(server, "/f/a") is not None
    finally:
        server.query_service.close()
        independent.query_service.close()


@st.composite
def control_cases(draw):
    active = draw(st.booleans())
    armed = draw(st.booleans())
    progress = draw(st.integers(0, 10))
    extra = draw(st.integers(0, 3))
    swap = draw(st.booleans())
    paths = ["/f/a", "/f/b", "/f", "/missing", "bad", "/f/../a", "/f/g/t0"]
    events = [p + ":ready" for p in paths[:2]] + [
        "/f/a:progress",
        "/f/a:absent",
        "/f/a:",
    ]
    steps = []
    for _ in range(draw(st.integers(1, 6))):
        op = draw(
            st.sampled_from(["reset", "set", "clear", "complete", "suspend", "resume"])
        )
        choices = paths + events if op in ("set", "clear", "complete") else paths
        if draw(st.booleans()):
            targets = draw(st.lists(st.sampled_from(choices), max_size=4))
        else:
            target = draw(
                st.sampled_from(events[:2] if op in ("set", "clear") else paths[:2])
            )
            targets = [target] * draw(st.integers(1, 3))
        steps.append((op, targets))
    return active, armed, progress, extra, swap, steps


def swap_on_reset(server, calls):
    left, right = server.bunch.find_flow("f").children[:2]

    def interrupt():
        calls.append("interrupt")
        right.suspend()
        del left.requeue
        raise FlowStateError("interrupted")

    def swap():
        calls.append("swap")
        left.requeue = interrupt
        del right.requeue

    right.requeue = swap


@pytest.mark.usefixtures("quiet_controls")
@settings(max_examples=80, deadline=None)
@given(case=control_cases())
@example(
    case=(
        True,
        True,
        9,
        2,
        True,
        [
            ("reset", ["/f/b", "/f/a", "/f/a"]),
            ("clear", ["/f/b:ready", "bad"]),
            ("resume", ["/f/b"]),
            ("set", ["/f/a:ready"] * 2),
            ("reset", []),
        ],
    )
)
def test_generated_control_sequences_match_snapshot_execution(case):
    active, armed, progress, extra, swap, steps = case
    bunch = build_controls()
    flow = bunch.find_flow("f")
    if extra:
        group = flow.add_container("g")
        for i in range(extra):
            group.add_task(f"t{i}")
    task = bunch.find_node("/f/a")
    task.add_in_limit("slots")
    if active:
        assert task.run()
    task.set_event("ready", armed)
    task.set_meter("progress", progress)
    # Include a qualified operation in every trial so two fallback executions
    # cannot pass this property simply by producing identical snapshots.
    commands = [(Command.FORCE, ForceCommand(paths=["/f/a:ready"], state="set"))]
    for op, paths in steps:
        if op in ("set", "clear", "complete"):
            commands.append((Command.FORCE, ForceCommand(paths=paths, state=op)))
        else:
            kind, model = {
                "reset": (Command.REQUEUE, RequeueCommand),
                "suspend": (Command.SUSPEND, SuspendCommand),
                "resume": (Command.RESUME, ResumeCommand),
            }[op]
            commands.append((kind, model(node_paths=paths)))
    _, full, selected = compare_strategies(
        bunch, commands, swap_on_reset if swap else None
    )
    assert selected < full
