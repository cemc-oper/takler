"""Exercise protected recovery using real child identity and fsynced v3 files."""

import asyncio
from hashlib import sha256
from uuid import uuid4

import pytest

from takler.core import NodeStatus
from takler.protocol.commands import (
    AbortCommand,
    Command,
    CompleteCommand,
    EventCommand,
    InitCommand,
    MeterCommand,
)
from takler.server.auth import (
    CallCredentials,
    reset_call_credentials,
    set_call_credentials,
)
from takler.server.connect_config import AuthMode, ZombiePolicy
from takler.server.handlers import CommandHandlers
from takler.server.recovery.control import Authority
from takler.server.recovery.storage import EvidenceError
from takler.server.zombie import ZombieDetector


OPERATOR = Authority("local/operator", lambda: True)


def request(view, index=0):
    entry = view.entries[index]
    return dict(
        session=view.source.session,
        revision=view.revision,
        operation=str(uuid4()),
        item=entry.item,
        proof=entry.evidence,
        action=entry.action,
    )


def terminate(lab, event):
    if event == "not_started":
        lab.add("intent", event)
    else:
        lab.add("intent", "accepted", "started", event)
        lab.end()
    lab.publish()


@pytest.mark.parametrize("event", ["completed", "failed", "terminated", "not_started"])
@pytest.mark.parametrize("missing", [False, True])
def test_r04_r07_r09_terminal_leaf_is_published_once_without_new_identity(
    lab, missing, event
):
    lab.seed("queued" if missing else "unknown" if event == "not_started" else "active")
    terminate(lab, event)
    response = lab.inspect()
    (entry,) = response.entries
    if missing and event == "not_started":
        assert not response.unresolved and entry.reason == "never_started"
        assert lab.a.state.node_status == NodeStatus.queued and not lab.a.attempt_id
        return
    assert response.unresolved == 1 and entry.action
    m = lab.manager
    control = m.recovery
    args = request(response)
    old = (lab.a.attempt_id, lab.a.try_no, lab.a.task_id)
    result = asyncio.run(control.resolve(OPERATOR, **args))
    expected = "complete" if event == "completed" else "aborted"
    assert result.phase == "resolved" and result.after == expected and result.flag == 0
    assert result.snapshot == sha256(lab.path.read_bytes()).hexdigest()
    assert lab.a.state.node_status.name == expected
    assert (lab.a.attempt_id, lab.a.try_no, lab.a.task_id) == old
    assert not lab.limit.value and not lab.limit.node_paths
    assert not lab.inspect().unresolved
    assert not lab.a.get_flow().find_node("/f/b").try_no
    if missing:
        assert not any(old) and not lab.a.job_password
    before = lab.path.stat(), m.ledger.record
    assert asyncio.run(control.resolve(OPERATOR, **args)) == result
    assert (lab.path.stat(), m.ledger.record) == before
    with pytest.raises(EvidenceError, match="operation_conflict"):
        asyncio.run(control.resolve(OPERATOR, **dict(args, proof="e" * 64)))
    with pytest.raises(EvidenceError, match="stale_revision"):
        asyncio.run(control.resolve(OPERATOR, **dict(args, operation=str(uuid4()))))
    lab.restart()
    assert lab.a.state.node_status.name == expected
    assert not lab.inspect().unresolved
    assert not lab.limit.value and not lab.limit.node_paths
    assert lab.manager.recovery.operation(OPERATOR, args["operation"]) == result
    with pytest.raises(EvidenceError, match="stale_session"):
        asyncio.run(lab.manager.recovery.resolve(OPERATOR, **args))


@pytest.mark.parametrize("policy", list(ZombiePolicy))
@pytest.mark.parametrize("terminal", [Command.COMPLETE, Command.ABORT])
def test_r08_authenticated_original_reports_only(lab, policy, terminal):
    srv = lab.seed("unknown")
    lab.add("intent", "accepted", "started")
    lab.publish()
    password = lab.a.job_password
    assert password
    scheduler = srv.scheduler
    scheduler.zombie_detector = ZombieDetector(
        auth_mode=AuthMode.ENABLED, zombie_policy=policy
    )
    handle = CommandHandlers(scheduler).handle
    child = dict(node_path="/f/a", attempt_id=lab.attempt)
    init = InitCommand(**child, task_id=lab.job)
    event = EventCommand(**child, event_name="ready", source_task_path="/f/a")
    meter = MeterCommand(
        **child, meter_name="level", meter_value=6, source_task_path="/f/a"
    )
    last = (
        CompleteCommand(**child)
        if terminal == Command.COMPLETE
        else AbortCommand(**child, reason="stopped")
    )

    async def invoke(kind, command, credential=password):
        token = set_call_credentials(CallCredentials(job_password=credential))
        try:
            return (await handle(kind, command)).flag
        finally:
            reset_call_credentials(token)

    async def original():
        before = srv.bunch.to_dict()
        for kind, command in (
            (Command.INIT, init),
            (Command.EVENT, event),
            (Command.METER, meter),
            (terminal, last),
        ):
            assert await invoke(kind, command, "wrong") == (
                0 if policy == ZombiePolicy.FOB else 31
            )
            assert (
                await invoke(
                    kind, command.model_copy(update={"attempt_id": str(uuid4())})
                )
                == 32
            )
            assert srv.bunch.to_dict() == before and lab.a.job_password == password
        assert not await invoke(Command.INIT, init)
        assert lab.a.state.node_status == NodeStatus.active and lab.limit.value == 1
        view = await lab.manager.inspect_recovery()
        assert not view.unresolved
        assert not await invoke(Command.INIT, init)
        assert await invoke(Command.INIT, init, "wrong") == 31
        assert (
            await invoke(Command.INIT, init.model_copy(update={"task_id": "other"}))
            == 31
        )
        assert (await lab.manager.inspect_recovery()) == view
        assert (
            not await invoke(Command.EVENT, event) and lab.a.find_event("ready").value
        )
        assert (
            not await invoke(Command.METER, meter)
            and lab.a.find_meter("level").value == 6
        )
        assert (await lab.manager.inspect_recovery()).revision != view.revision
        assert (
            await invoke(
                Command.EVENT, event.model_copy(update={"node_path": "/other/wait"})
            )
            == 15
        )
        assert lab.a.job_password == password
        assert not await invoke(terminal, last)
        assert lab.limit.value == 0
        after = srv.bunch.to_dict()
        for kind, command in (
            (Command.INIT, init),
            (Command.EVENT, event),
            (Command.METER, meter),
            (terminal, last),
        ):
            assert await invoke(kind, command) == 32
        assert srv.bunch.to_dict() == after
        assert srv.bunch.recovery_held

    asyncio.run(original())


@pytest.mark.parametrize(
    "fault", ["source", "auth", "child", "publication", "after_publish"]
)
def test_intent_is_not_a_decision_and_reverification_is_required(
    lab, monkeypatch, fault
):
    lab.seed("active" if fault == "child" else "queued")
    terminate(lab, "completed")
    m = lab.manager
    args = request(lab.inspect())
    allowed = True
    auth = Authority("local/operator", lambda: allowed)
    original = m.ledger.persist

    async def pause(op, **kw):
        nonlocal allowed
        if op.phase == "resolved" and fault == "after_publish":
            raise EvidenceError("interrupted")
        await original(op, **kw)
        assert not m.query_scheduler.query_state_lock.locked()
        if fault == "source":
            lab.publish(fenced=False)
        if fault == "auth":
            allowed = False
        if fault == "child":
            lab.a.abort("late child")

    with monkeypatch.context() as patch:
        patch.setattr(m.ledger, "persist", pause)
        if fault == "publication":

            def refuse(_path):
                raise OSError(28, "no space")

            patch.setattr(m, "_replace_checkpoint", refuse)
        with pytest.raises(EvidenceError):
            asyncio.run(m.recovery.resolve(auth, **args))
    assert m.ledger.record.operations[args["operation"]].phase == "pending"
    assert m.bunch.recovery_held
    if fault == "child":
        assert lab.a.state.node_status == NodeStatus.aborted and not lab.limit.value
        assert lab.inspect().unresolved
    elif fault in ("source", "auth"):
        assert lab.a.state.node_status == NodeStatus.queued
        assert not lab.a.attempt_id and lab.path.read_bytes() == lab.raw
    else:
        if fault == "after_publish":
            lab.restart()
        assert lab.a.state.node_status == NodeStatus.complete
        repeat = lab.inspect()
        assert repeat.unresolved and repeat.entries[0].reason == "verify_result"
        result = asyncio.run(lab.manager.recovery.resolve(OPERATOR, **request(repeat)))
        assert result.phase == "resolved" and not lab.inspect().unresolved
        assert not lab.a.try_no and not lab.a.attempt_id and not lab.limit.value


def test_missing_identity_never_accepts_remote_reports_or_ordinary_force(lab):
    server = lab.seed("queued")
    terminate(lab, "completed")
    handle = CommandHandlers(server.scheduler).handle
    child = dict(node_path="/f/a", attempt_id=lab.attempt)
    m = lab.manager
    before = server.bunch.to_dict()
    for kind, msg in (
        (Command.INIT, InitCommand(**child, task_id=lab.job)),
        (Command.COMPLETE, CompleteCommand(**child)),
        (Command.ABORT, AbortCommand(**child)),
        (
            Command.EVENT,
            EventCommand(**child, source_task_path="/f/a", event_name="ready"),
        ),
        (
            Command.METER,
            MeterCommand(
                **child, source_task_path="/f/a", meter_name="level", meter_value=3
            ),
        ),
    ):
        assert asyncio.run(handle(kind, msg)).flag == 32
    ref = lab.a._native()
    for permit, index, generation, status in (
        (0, ref.index, lab.gen, NodeStatus.complete),
        (m._permit, ref.index, str(uuid4()), NodeStatus.complete),
        (m._permit, ref.index, lab.gen, NodeStatus.active),
        (m._permit, lab.a.get_flow()._native().index, lab.gen, NodeStatus.complete),
    ):
        with pytest.raises((LookupError, RuntimeError, ValueError)):
            ref.tree.core.resolve_missing(permit, index, generation, status.value)
    args = request(lab.inspect())
    for changes in (
        dict(action="abort"),
        dict(item="e" * 64),
        dict(proof="e" * 64),
        dict(operation="x"),
    ):
        with pytest.raises(EvidenceError):
            asyncio.run(m.recovery.resolve(OPERATOR, **dict(args, **changes)))
    assert server.bunch.to_dict() == before and not m.ledger.record.operations


def test_r11_pending_operations_are_read_only_on_duplicate_and_recheck_identity(
    lab, monkeypatch
):
    lab.seed("active")
    terminate(lab, "completed")
    m = lab.manager
    args = request(lab.inspect())
    original = m.ledger.persist
    entered, release = asyncio.Event(), asyncio.Event()

    async def delayed(op, **kw):
        await original(op, **kw)
        entered.set()
        await release.wait()

    async def exercise():
        monkeypatch.setattr(m.ledger, "persist", delayed)
        worker = asyncio.create_task(m.recovery.resolve(OPERATOR, **args))
        await asyncio.wait_for(entered.wait(), timeout=3)
        assert (await m.recovery.resolve(OPERATOR, **args)).phase == "pending"
        with pytest.raises(EvidenceError, match="operation_busy"):
            await m.recovery.resolve(OPERATOR, **dict(args, operation=str(uuid4())))
        with pytest.raises(EvidenceError, match="unknown_operation"):
            m.recovery.operation(Authority("another", lambda: True), args["operation"])
        assert lab.limit.value == 1
        lab.a.suspend()
        release.set()
        with pytest.raises(EvidenceError, match="stale_revision"):
            await worker
        assert lab.limit.value == 1 and lab.a.attempt_id == lab.attempt
        assert lab.a.state.node_status == NodeStatus.active

    asyncio.run(exercise())


def test_a_superseded_publication_is_not_a_witness(lab, monkeypatch):
    lab.seed("queued")
    terminate(lab, "failed")
    m = lab.manager
    original = m._publish_prepared

    def supersede(sequence, prepared):
        m._last_attempted_sequence = sequence + 1
        m._last_attempt_succeeded = True
        return original(sequence, prepared)

    monkeypatch.setattr(m, "_publish_prepared", supersede)
    args = request(lab.inspect())
    with pytest.raises(EvidenceError, match="checkpoint_failed"):
        asyncio.run(m.recovery.resolve(OPERATOR, **args))
    assert lab.path.read_bytes() == lab.raw
    assert m.recovery.operation(OPERATOR, args["operation"]).snapshot is None
    assert lab.inspect().unresolved and m.bunch.recovery_held
