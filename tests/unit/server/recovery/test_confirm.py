"""Approval never launches work and never survives a material change."""

import asyncio
from hashlib import sha256
from uuid import uuid4

import pytest

from takler.core import HaltCause, NodeStatus
from takler.protocol.commands import Command, ServerHaltCommand, ServerResumeCommand
from takler.server.handlers import CommandHandlers
from takler.server.recovery.control import Authority
from takler.server.recovery.storage import EvidenceError


OPERATOR = Authority("trusted/operator", lambda: True)


def approval(view):
    return dict(
        session=view.source.session,
        revision=view.revision,
        operation=str(uuid4()),
        manifest=view.identifier,
        evidence=view.evidence,
    )


def approve(lab, auth=OPERATOR):
    view = lab.inspect()
    assert not view.unresolved
    args = approval(view)
    result = asyncio.run(lab.manager.recovery.confirm(auth, **args))
    assert result.phase == "approved" and result.after == "held" and result.flag == 0
    assert result.snapshot == sha256(lab.path.read_bytes()).hexdigest()
    assert lab.manager.bunch.recovery_held
    return args


def resume(lab):
    return asyncio.run(lab.manager.recovery.resume(OPERATOR))


def halt(lab):
    return lab.server.scheduler.run_command_server_halt(ServerHaltCommand())


def fail(lab, monkeypatch):
    with monkeypatch.context() as patch:

        def stop(_path):
            raise OSError(28, "test")

        patch.setattr(lab.manager, "_replace_checkpoint", stop)
        assert not lab.manager.write_checkpoint()


def test_r13_fault_retry_confirmation_and_explicit_operator_resume(lab, monkeypatch):
    srv = lab.seed("queued")
    lab.add("intent", "accepted", "started")
    lab.publish()
    halt(lab)
    fail(lab, monkeypatch)
    expected = {HaltCause.manual, HaltCause.recovery, HaltCause.checkpoint_failure}
    assert (
        resume(lab).flag == 33 and set(srv.bunch.server_state.halt_causes) == expected
    )
    assert lab.manager.write_checkpoint()
    assert resume(lab).flag == 33 and set(
        srv.bunch.server_state.halt_causes
    ) == expected - {HaltCause.checkpoint_failure}
    with pytest.raises(EvidenceError, match="unresolved"):
        asyncio.run(lab.manager.recovery.confirm(OPERATOR, **approval(lab.inspect())))
    lab.end()
    lab.add("completed")
    lab.publish()
    view = lab.inspect()
    (item,) = view.entries
    asyncio.run(
        lab.manager.recovery.resolve(
            OPERATOR,
            session=view.source.session,
            revision=view.revision,
            operation=str(uuid4()),
            item=item.item,
            proof=item.evidence,
            action=item.action,
        )
    )
    assert lab.a.state.node_status == NodeStatus.complete and not lab.a.try_no
    assert resume(lab).flag == 33
    args = approve(lab)
    other = srv.bunch.find_node("/other/wait")
    b = srv.bunch.find_node("/f/b")
    for _ in range(2):
        assert lab.manager.write_checkpoint()
        srv.scheduler.travel_bunch()
        assert not (b.try_no or other.try_no or lab.limit.value)
        assert lab.inspect().revision == args["revision"]
    duplicate = asyncio.run(lab.manager.recovery.confirm(OPERATOR, **args))
    assert duplicate == lab.manager.recovery.operation(OPERATOR, args["operation"])
    handle = CommandHandlers(srv.scheduler).handle
    assert asyncio.run(handle(Command.SERVER_RESUME, ServerResumeCommand())).flag == 33
    srv.scheduler.recovery_authority = lambda: OPERATOR
    for _ in range(2):
        response = asyncio.run(handle(Command.SERVER_RESUME, ServerResumeCommand()))
        assert (
            response.flag == 0
            and response.status == "running"
            and not response.halt_causes
        )
        srv.scheduler.travel_bunch()
        assert lab.limit.node_paths == {"/f/b"} and lab.limit.value == 1
        assert b.try_no == 1 and not other.try_no and not lab.a.try_no


def test_r01_verified_live_job_stays_bound_and_keeps_its_token(lab):
    srv = lab.seed()
    lab.add("intent", "accepted", "started")
    lab.publish()
    first = lab.a.attempt_id, lab.a.job_password, lab.a.task_id
    approve(lab)
    assert not resume(lab).flag
    srv.scheduler.travel_bunch()
    assert first == (lab.a.attempt_id, lab.a.job_password, lab.a.task_id)
    assert lab.limit.node_paths == {"/f/a"}
    lab.end()
    lab.a.complete()
    srv.scheduler.travel_bunch()
    assert lab.limit.node_paths == {"/f/b"}
    assert lab.a.try_no == 1


@pytest.mark.parametrize(
    "change",
    [
        "restart",
        "report",
        "unfenced",
        "owner",
        "receipt",
        "pause",
        "suspend",
        "failed",
        "damaged",
    ],
)
def test_r14_r15_expiry_and_duplicate_confirmation_never_release(
    lab, monkeypatch, change
):
    lab.seed()
    lab.add("intent", "accepted", "started")
    lab.publish()
    allowed = True
    auth = Authority("trusted/operator", lambda: allowed)
    halt(lab)
    args = approve(lab, auth)
    if change == "restart":
        lab.restart()
    elif change == "report":
        lab.a.complete()
    elif change == "unfenced":
        lab.publish(fenced=False)
        assert lab.inspect().unresolved
        lab.publish()
    elif change == "owner":
        allowed = False
    elif change == "receipt":
        lab.add("intent", path="/other/wait", attempt=str(uuid4()), ticket=str(uuid4()))
        lab.publish()
    elif change == "pause":
        halt(lab)
    elif change == "suspend":
        lab.a.suspend()
    elif change == "failed":
        fail(lab, monkeypatch)
        assert resume(lab).flag == 33
        assert lab.manager.write_checkpoint()
    else:
        lab.manager.operations_file.write_text("{}")
    assert resume(lab).flag == 33
    assert lab.manager.bunch.recovery_held
    assert set(lab.manager.bunch.server_state.halt_causes) == {
        HaltCause.recovery,
        HaltCause.manual,
    }
    if change == "restart":
        with pytest.raises(EvidenceError, match="stale_session"):
            asyncio.run(lab.manager.recovery.confirm(OPERATOR, **args))
    elif change != "damaged":
        result = asyncio.run(lab.manager.recovery.confirm(OPERATOR, **args))
        assert result.phase == "approved"
        assert resume(lab).flag == 33


@pytest.mark.parametrize("field", ["manifest", "evidence", "session", "revision"])
def test_only_an_exact_complete_view_is_eligible(lab, field):
    lab.seed("queued")
    lab.publish()
    args = approval(lab.inspect())
    args[field] = "1" * 64
    with pytest.raises(EvidenceError):
        asyncio.run(lab.manager.recovery.confirm(OPERATOR, **args))
    assert not lab.manager.ledger.record.operations
    assert resume(lab).flag == 33


def test_approval_is_not_available_while_the_result_is_being_saved(lab, monkeypatch):
    lab.seed("queued")
    lab.publish()
    m = lab.manager
    persist = m.ledger.persist
    entered, release = asyncio.Event(), asyncio.Event()

    async def delayed(op, **kw):
        assert not m.query_scheduler.query_state_lock.locked()
        await persist(op, **kw)
        if op.phase == "approved":
            entered.set()
            await release.wait()

    monkeypatch.setattr(m.ledger, "persist", delayed)

    async def exercise():
        args = approval(await m.inspect_recovery())
        worker = asyncio.create_task(m.recovery.confirm(OPERATOR, **args))
        await asyncio.wait_for(entered.wait(), timeout=5)
        assert (await m.recovery.resume(OPERATOR)).flag == 33
        halt(lab)
        release.set()
        with pytest.raises(EvidenceError, match="stale_revision"):
            await worker
        assert (await m.recovery.resume(OPERATOR)).flag == 33
        assert not lab.a.try_no and not lab.limit.value

    asyncio.run(exercise())


def test_r09_new_attempt_is_allocated_only_by_explicit_retry(lab):
    srv = lab.seed("unknown")
    lab.add("intent", "not_started")
    lab.publish()
    view = lab.inspect()
    (item,) = view.entries
    original = lab.a.attempt_id
    asyncio.run(
        lab.manager.recovery.resolve(
            OPERATOR,
            session=view.source.session,
            revision=view.revision,
            operation=str(uuid4()),
            item=item.item,
            proof=item.evidence,
            action=item.action,
        )
    )
    approve(lab)
    assert (
        lab.a.state.node_status == NodeStatus.aborted and lab.a.attempt_id == original
    )
    assert resume(lab).flag == 0
    assert not lab.limit.value and lab.a.try_no == 1
    assert srv.scheduler._run_node("/f/a", False)
    assert lab.a.attempt_id != original and lab.a.try_no == 2
    assert lab.limit.node_paths == {"/f/a"}


def test_publication_failure_during_confirmation_does_not_leave_a_permit(
    lab, monkeypatch
):
    lab.seed("queued")
    lab.publish()
    m = lab.manager
    args = approval(lab.inspect())
    with monkeypatch.context() as patch:

        def fail(_path):
            raise OSError(28, "fixture")

        patch.setattr(m, "_replace_checkpoint", fail)
        with pytest.raises(EvidenceError, match="checkpoint_failed"):
            asyncio.run(m.recovery.confirm(OPERATOR, **args))
    assert resume(lab).flag == 33
    assert m.write_checkpoint()
    assert asyncio.run(m.recovery.confirm(OPERATOR, **args)).phase == "pending"
    assert resume(lab).flag == 33
    approve(lab)
    assert resume(lab).flag == 0


def test_credential_loss_while_reading_the_last_receipt_invalidates_approval(
    lab, monkeypatch
):
    lab.seed("queued")
    lab.publish()
    approve(lab)
    m = lab.manager
    read = m.receipt_history
    allowed = True

    async def revoke():
        nonlocal allowed
        history = await read()
        allowed = False
        return history

    monkeypatch.setattr(m, "receipt_history", revoke)
    response = asyncio.run(m.recovery.resume(Authority("other", lambda: allowed)))
    assert response.flag == 33 and response.message == "forbidden"
    assert resume(lab).flag == 33
    assert not lab.a.try_no and not lab.limit.value
