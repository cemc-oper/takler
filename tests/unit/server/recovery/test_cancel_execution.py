"""Interactions among the local runner, child RPC, durable writer and restart."""

import asyncio
from hashlib import sha256
from uuid import uuid4

import pytest

from takler.core import NodeStatus
from takler.exceptions import FlowStateError
from takler.protocol.commands import AbortCommand, Command, CompleteCommand, InitCommand
from takler.protocol.recovery_v1 import Cancel
from takler.server.auth import (
    CallCredentials,
    reset_call_credentials,
    set_call_credentials,
)
from takler.server.connect_config import AuthMode, ZombiePolicy
from takler.server.handlers import CommandHandlers
from takler.server.recovery.cancellation import Target
from takler.server.recovery.control import Authority
from takler.server.recovery.local import manage
from takler.server.recovery.storage import EvidenceError
from takler.server.zombie import ZombieDetector
from takler.tasks.shell import shell_runner


AUTH = Authority("operator/local", lambda: True)


def request(lab):
    return Cancel(
        version=1,
        op="cancel",
        instance=lab.manager.instance,
        path="/f/a",
        generation=lab.gen,
        attempt=lab.attempt,
        operation=str(uuid4()),
        reason="stop test",
    )


def current(lab, cmd):
    return lab.manager.ledger.record.operations[cmd.operation]


def drive(lab):
    actor = lab.manager.cancellations
    # Each test chooses its next observation boundary.
    actor.start = lambda: None
    return actor


def setup(lab, *, live=True, code=0):
    config = lab.enable_cancellation()
    lab.seed("submitted", live=live)
    lab.spawn(managed=True, code=code)
    lab.add("intent", "accepted", "started")
    lab.publish()
    cmd = request(lab)
    return cmd, manage(config, Target.of(cmd), lab.ticket, lab.process)


async def report(lab, kind, password=None, attempt=None):
    scheduler = lab.server.scheduler
    scheduler.zombie_detector = ZombieDetector(
        auth_mode=AuthMode.ENABLED, zombie_policy=ZombiePolicy.FAIL
    )
    fields = dict(node_path=lab.a.node_path, attempt_id=attempt or lab.attempt)
    command, dto = {
        "init": (Command.INIT, InitCommand(**fields, task_id=lab.job)),
        "complete": (Command.COMPLETE, CompleteCommand(**fields)),
        "abort": (Command.ABORT, AbortCommand(**fields, reason="stopped")),
    }[kind]
    token = set_call_credentials(
        CallCredentials(job_password=password or lab.a.job_password)
    )
    try:
        async with asyncio.timeout(5):
            return (await CommandHandlers(scheduler).handle(command, dto)).flag
    finally:
        reset_call_credentials(token)


def test_c02_withdrawn_runner_releases_once_without_an_external_binding(
    lab, monkeypatch
):
    lab.enable_cancellation()
    lab.seed("queued", live=True, shell=True)
    lab.publish()
    actor = drive(lab)
    born = lab.root / "started"
    monkeypatch.setattr(lab.a, "create_job_script", lambda: "touch " + str(born))

    async def run():
        budget = shell_runner.command_budget()
        budget.processes = asyncio.Semaphore(0)
        assert lab.a.run() and lab.limit.value == 1
        lab.attempt = lab.a.attempt_id
        cmd = request(lab)
        op = await actor.cancel(AUTH, cmd)
        assert op.action == "not_started" and not op.snapshot
        assert not budget.waiting and budget.pending == budget.running == 0
        budget.processes.release()
        await actor.review(op.id)
        assert current(lab, cmd).snapshot
        assert lab.a.state.node_status == NodeStatus.aborted
        assert not lab.limit.value and not born.exists()
        await actor.review(op.id)
        assert not list(actor.backend.root.glob("*.request"))

    asyncio.run(run())
    lab.restart()
    assert not lab.inspect().unresolved and not lab.limit.value


@pytest.mark.parametrize("live", [True, False])
@pytest.mark.parametrize(
    "kind,end",
    [
        ("complete", "completed"),
        ("abort", "failed"),
        ("abort", "terminated"),
        ("complete", "terminated"),
        ("abort", "completed"),
    ],
)
def test_c11_acknowledge_before_exit_and_reconcile_child_only_once(
    lab, kind, end, live
):
    cmd, manager = setup(lab, live=live, code=3 if end == "failed" else 0)
    actor = drive(lab)

    async def run(job):
        op = await actor.cancel(AUTH, cmd)
        assert await actor.cancel(AUTH, cmd) == op
        await actor.review(op.id)
        notice = job.request()
        job.reply(notice, "accepted")
        assert not await report(lab, "init")
        await actor.review(op.id)
        assert (
            current(lab, cmd).phase == "accepted"
            and current(lab, cmd).after == "active"
        )
        assert await report(lab, kind, password="wrong") == 31
        assert await report(lab, kind, attempt=str(uuid4())) == 32
        assert not current(lab, cmd).child
        for _ in range(2):
            assert not await report(lab, kind)
            assert current(lab, cmd).child == kind
        assert await report(lab, "complete" if kind == "abort" else "abort")
        assert lab.process.poll() is None and lab.limit.value == 1
        assert lab.a.state.node_status == NodeStatus.active
        if not live:
            assert "cancel_pending" in (await lab.manager.inspect_recovery()).issues
        if end == "terminated":
            job.terminate(notice)
            lab.process.wait(timeout=4)
        lab.end()
        assert job.exited() == end
        lab.add(end)
        lab.publish()
        await actor.review(op.id)
        outcome = current(lab, cmd)
        await actor.review(op.id)
        assert outcome == current(lab, cmd)
        if (kind == "complete") != (end == "completed"):
            assert outcome.phase == "conflict" and not outcome.snapshot
            assert lab.limit.value == 1 and lab.a.state.node_status == NodeStatus.active
            return
        assert (
            outcome.phase == "settled"
            and outcome.snapshot == sha256(lab.path.read_bytes()).hexdigest()
        )
        assert lab.a.state.node_status.name == (
            "complete" if kind == "complete" else "aborted"
        )
        assert not lab.limit.value and not lab.limit.node_paths
        assert await report(lab, kind, password="wrong") == 32
        assert await actor.cancel(AUTH, cmd) == outcome
        assert not lab.server.bunch._cancellations

    with manager as job:
        asyncio.run(run(job))
    lab.restart()
    outcome = current(lab, cmd)
    if outcome.phase == "conflict":
        assert lab.limit.value == 1 and lab.inspect().unresolved
    else:
        assert not lab.limit.value and not lab.inspect().unresolved


@pytest.mark.parametrize("timing", ["first", "rejected", "before_send"])
def test_c07_c10_natural_success_survives_rejection_or_late_cancel(lab, timing):
    cmd, manager = setup(lab)
    actor = drive(lab)

    async def run(job):
        assert not await report(lab, "init")
        if timing != "first":
            await actor.cancel(AUTH, cmd)
        if timing == "rejected":
            await actor.review(cmd.operation)
            job.reply(job.request(), "rejected")
            await actor.review(cmd.operation)
            assert current(lab, cmd).phase == "rejected" and lab.limit.value == 1
        assert not await report(lab, "complete")
        lab.end()
        assert job.exited() == "completed"
        lab.add("completed")
        lab.publish()
        if timing == "first":
            with pytest.raises(EvidenceError, match="target_changed"):
                await actor.cancel(AUTH, cmd)
        if timing == "before_send":
            await actor.review(cmd.operation)
            assert current(lab, cmd).action == "complete"
        if timing != "rejected":
            assert job.request() is None
        assert not lab.limit.value and lab.a.state.node_status == NodeStatus.complete

    with manager as job:
        asyncio.run(run(job))


@pytest.mark.parametrize(
    "boundary",
    ["registered", "unknown", "accepted", "verified", "published", "settled"],
)
@pytest.mark.parametrize("backup", [False, True])
def test_c13_c14_c15_restart_rechecks_but_never_reissues(
    lab, monkeypatch, boundary, backup
):
    cmd, manager = setup(lab)
    actor = drive(lab)

    async def run(job):
        assert not await report(lab, "init")
        assert lab.manager.write_checkpoint()
        saved = lab.path.read_bytes()
        op = await actor.cancel(AUTH, cmd)
        if boundary != "registered":
            await actor.review(op.id)
            notice = job.request()
            assert notice.operation == op.id
            if boundary != "unknown":
                job.reply(notice, "accepted")
                await actor.review(op.id)
                assert current(lab, cmd).phase == "accepted"
        if boundary in ("verified", "published", "settled"):
            job.terminate(notice)
            lab.process.wait(timeout=4)
            lab.add(job.exited())
            lab.publish()

            async def stop(*_args, **_kw):
                raise InterruptedError

            with monkeypatch.context() as fault:
                if boundary == "verified":
                    fault.setattr(actor, "_settle", stop)
                if boundary == "published":
                    write = lab.manager.ledger.persist

                    async def stop_after_publication(value, **kw):
                        if value.snapshot:
                            raise InterruptedError
                        await write(value, **kw)

                    fault.setattr(lab.manager.ledger, "persist", stop_after_publication)
                if boundary == "settled":
                    await actor.review(op.id)
                else:
                    with pytest.raises(InterruptedError):
                        await actor.review(op.id)
                    assert current(lab, cmd).phase == "pending"
                    assert (lab.path.read_bytes() == saved) == (boundary == "verified")
        requests = list(actor.backend.root.glob("*.request"))
        before = [(x, x.stat()) for x in requests]
        assert len(before) == int(boundary != "registered")
        if backup:
            lab.manager.backup_file.write_bytes(lab.queued)
            lab.path.write_bytes(b"broken")
        lab.restart()
        observer = drive(lab)
        assert not observer._authorities
        assert lab.server.bunch.recovery_held
        if backup:
            assert lab.manager.recovery_source.source == "backup"
            assert lab.a.attempt_id is None and not lab.limit.value
        if boundary in ("registered", "unknown", "accepted"):
            if boundary == "registered":
                with pytest.raises(EvidenceError, match="recheck_required"):
                    await observer.review(op.id)
            else:
                await observer.review(op.id)
            assert "cancel_pending" in (await lab.manager.inspect_recovery()).issues
            assert lab.limit.value == int(not backup)
            assert not current(lab, cmd).snapshot
            assert not lab.server.bunch.find_node("/other/wait").attempt_id
            if boundary == "registered":
                lab.end()
            else:
                job.terminate(notice, reply_lost=boundary == "unknown")
                lab.process.wait(timeout=4)
            lab.add(job.exited())
            lab.publish()
        await observer.review(op.id)
        outcome = current(lab, cmd)
        assert outcome.phase == "settled" and outcome.snapshot
        assert outcome.action == (
            "complete" if boundary == "registered" else "terminate"
        )
        if backup and boundary == "settled":
            # The earlier settlement attests a different file. Never treat
            # that attestation as a mutation of the restored version.
            view = await lab.manager.inspect_recovery()
            assert view.unresolved == 1
            entry = view.entries[0]
            assert entry.reason == "missing_terminal"
            await lab.manager.recovery.resolve(
                AUTH,
                session=view.source.session,
                operation=str(uuid4()),
                revision=view.revision,
                item=entry.item,
                proof=entry.evidence,
                action=entry.action,
            )
        assert lab.a.state.node_status.name == outcome.after and not lab.limit.value
        assert not (await lab.manager.inspect_recovery()).unresolved
        assert not lab.a.attempt_id if backup else lab.a.attempt_id == lab.attempt
        assert not lab.a.try_no if backup else lab.a.try_no == 1
        assert before == [(x, x.stat()) for x in actor.backend.root.glob("*.request")]
        again = lab.manager.ledger.record
        await observer.review(op.id)
        assert lab.manager.ledger.record == again and not lab.limit.node_paths
        assert await observer.cancel(AUTH, cmd) == outcome

    with manager as job:
        asyncio.run(run(job))


def test_c16_old_report_and_reply_do_not_touch_a_retry(lab):
    cmd, manager = setup(lab)
    actor = drive(lab)

    async def run(job):
        password = lab.a.job_password
        op = await actor.cancel(AUTH, cmd)
        await actor.review(op.id)
        notice = job.request()
        job.terminate(notice, reply_lost=True)
        lab.process.wait(timeout=4)
        lab.end()
        lab.add(job.exited())
        lab.publish()
        await actor.review(op.id)
        completed = current(lab, cmd)
        assert completed.phase == "settled" and completed.action == "terminate"
        assert not lab.limit.value
        lab.a.requeue()
        assert lab.a.run()
        lab.attempt = lab.a.attempt_id
        assert lab.attempt and lab.attempt != cmd.attempt
        lab.ticket = str(uuid4())
        lab.process = None
        lab.spawn(managed=True)
        lab.add("intent", "accepted", "started")
        lab.publish()
        assert not await report(lab, "init")
        assert await report(lab, "complete", password, cmd.attempt) == 32
        assert await report(lab, "abort", password, cmd.attempt) == 32
        job.reply(notice, "accepted")
        await actor.review(op.id)
        assert await actor.cancel(AUTH, cmd) == completed
        assert lab.limit.value == 1 and lab.limit.node_paths == {"/f/a"}
        assert (
            lab.a.state.node_status == NodeStatus.active and lab.process.poll() is None
        )
        assert lab.manager.write_checkpoint()
        lab.restart()
        view = await lab.manager.inspect_recovery()
        assert not view.unresolved and len(view.entries) == 1
        assert view.through == 7 and view.entries[0].attempt == lab.attempt
        assert await report(lab, "complete", password, cmd.attempt) == 32
        assert not await report(lab, "complete")
        lab.end()
        lab.add("completed")
        lab.publish()
        assert not (await lab.manager.inspect_recovery()).unresolved
        assert not lab.limit.value and lab.a.state.node_status == NodeStatus.complete
        assert current(lab, cmd) == completed

    with manager as job:
        asyncio.run(run(job))


def test_unbound_pending_target_protected_across_registration_and_native_calls(lab):
    lab.enable_cancellation()
    server = lab.seed("submitted", live=True)
    lab.add("intent")
    lab.publish()
    cmd = request(lab)
    actor = drive(lab)
    op = asyncio.run(actor.cancel(AUTH, cmd))
    for added in (False, True):
        if added:
            other = server.add_flow("unrelated")
            task = other.add_task("allowed")
            other.begin()
            assert task.run()
            task.complete()
        ref = lab.a._native()
        flow = lab.a.get_flow()
        core = ref.tree.core
        for denied in (
            lab.a.requeue,
            lab.a.complete,
            flow.requeue,
            lambda: lab.a.abort("unsafe"),
            lambda: setattr(lab.a, "task_id", "new"),
            lambda: setattr(lab.limit, "value", 0),
            lambda: core.command(ref.index, "reset"),
            lambda: core.command(flow._native().index, "reset"),
            lambda: core.report(ref.index, lab.gen, lab.attempt, "complete", "", "", 1),
            lambda: core.report(ref.index, lab.gen, lab.attempt, "complete", "", ""),
            lambda: core.release_attempt(ref.index, 0),
        ):
            with pytest.raises((FlowStateError, RuntimeError), match="pending"):
                denied()
        assert not ref.tree.core.can_launch(ref.index, lab.gen, lab.attempt)
        assert lab.limit.value == 1 and lab.a.state.node_status == NodeStatus.submitted
    lab.add("not_started")
    lab.publish()
    asyncio.run(actor.review(op.id))
    assert current(lab, cmd).action == "not_started" and not lab.limit.value
    lab.a.requeue()
    assert lab.a.run()


@pytest.mark.parametrize(
    "mismatch", ["overlap", "proof", "generation", "stale_number", "binding"]
)
def test_older_resolution_cannot_hide_concurrent_or_changed_work(lab, mismatch):
    from takler.server.recovery.evidence import read_history

    lab.seed("submitted")
    lab.add("intent", "accepted", "started")
    lab.end()
    lab.add("completed")
    first = lab.rows[-1]
    settled = {(first["path"], lab.gen, lab.attempt, first["proof"], "complete")}
    lab.process = None
    lab.ticket = str(uuid4())
    if mismatch != "stale_number":
        lab.attempt = str(uuid4())
    if mismatch == "generation":
        lab.gen = str(uuid4())
    lab.add("intent", "accepted", "started")
    if mismatch == "overlap":
        lab.rows[3], lab.rows[4] = lab.rows[4], lab.rows[3]
        for n, row in enumerate(lab.rows, 1):
            row["seq"] = n
    if mismatch == "proof":
        first["proof"] = "0" * 64
    if mismatch == "binding":
        for row in lab.rows[-2:]:
            row.update(job=first["job"], unit=first["unit"])
    lab.publish()
    history = read_history(lab.config.recovery, settled=settled)
    assert not history.retired and len(history.executions) == 2
    assert all(e.issue for e in history.executions)


def test_changed_evidence_during_terminal_write_cannot_free_token(lab, monkeypatch):
    cmd, manager = setup(lab)
    actor = drive(lab)
    persist = lab.manager.ledger.persist

    async def change(op, **kwargs):
        await persist(op, **kwargs)
        if op.phase == "pending":
            lab.rows[-1]["proof"] = "0" * 64
            lab.publish()

    async def run(job):
        op = await actor.cancel(AUTH, cmd)
        await actor.review(op.id)
        notice = job.request()
        job.terminate(notice, reply_lost=True)
        lab.process.wait(timeout=4)
        lab.add(job.exited())
        lab.publish()
        monkeypatch.setattr(lab.manager.ledger, "persist", change)
        with pytest.raises(EvidenceError, match="history_rollback"):
            await actor.review(op.id)
        assert lab.limit.value == 1 and lab.a.state.node_status == NodeStatus.submitted
        assert not current(lab, cmd).snapshot

    with manager as job:
        asyncio.run(run(job))


def test_disconnect_does_not_tear_down_the_child_write(lab, monkeypatch):
    cmd, manager = setup(lab)
    actor = drive(lab)
    persist = lab.manager.ledger.persist

    async def run():
        registered = await actor.cancel(AUTH, cmd)
        enter, leave = asyncio.Event(), asyncio.Event()

        async def stop_at_write(op, **kw):
            enter.set()
            await leave.wait()
            await persist(op, **kw)

        monkeypatch.setattr(lab.manager.ledger, "persist", stop_at_write)
        request = asyncio.create_task(report(lab, "complete"))
        await asyncio.wait_for(enter.wait(), timeout=4)
        request.cancel()
        await asyncio.sleep(0)
        leave.set()
        with pytest.raises(asyncio.CancelledError):
            await request
        assert current(lab, cmd).child == "complete" and not lab.manager.ledger.verify()
        assert lab.limit.value == 1 and lab.process.poll() is None
        await actor.review(registered.id)

    with manager as job:
        asyncio.run(run())
        assert job.request() is None
