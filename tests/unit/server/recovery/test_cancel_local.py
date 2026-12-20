"""End-to-end local executor and ledger without using transport handlers."""

import asyncio
import ctypes
from dataclasses import replace
import os
from pathlib import Path
import signal
import subprocess
import sys
import threading
from uuid import uuid4

import pytest

from takler.protocol.recovery_v1 import Cancel
from takler.server.checkpoint import CheckpointRestoreError
from takler.server.recovery import cancellation as state
from takler.server.recovery.control import Authority
from takler.server.recovery.evidence import read_history
from takler.server.recovery.local import LocalBackend, manage
from takler.server.recovery.storage import EvidenceError


AUTH = Authority("operator/local", lambda: True)


def setup(lab, *, accepted=True):
    config = lab.enable_cancellation()
    lab.seed("submitted")
    if accepted:
        lab.spawn(managed=True)
        lab.add("intent", "accepted", "started")
    else:
        lab.add("intent")
    lab.publish()
    ledger = lab.manager.ledger
    cmd = Cancel(
        version=1,
        op="cancel",
        instance=ledger.session,
        path="/f/a",
        generation=lab.gen,
        attempt=lab.attempt,
        operation=str(uuid4()),
        reason="controlled test",
    )
    op = state.register(
        cmd,
        session=ledger.session,
        owner=AUTH.owner,
        operations=ledger.record.operations,
        current=state.Target.of(cmd),
        state="submitted",
    )
    asyncio.run(ledger.persist(op))
    return config, ledger, op, LocalBackend(config)


def send(config, ledger, op, backend, **options):
    return backend.send(
        ledger,
        op,
        read_history(config),
        **dict(dict(task_id=None, authority=AUTH, current=lambda: True), **options),
    )


def test_c04_unbound_or_unrecognized_never_gets_a_request(lab):
    with pytest.raises(EvidenceError, match="unsupported_backend"):
        LocalBackend(lab.config.recovery)
    config, ledger, op, backend = setup(lab, accepted=False)
    for stage in ("missing", "wrapper", "reused", "foreign"):
        if stage == "wrapper":
            lab.spawn(managed=True)
            lab.add("accepted", "started")
        elif stage == "reused":
            for row in lab.rows[1:]:
                row["unit"] = f"{lab.boot}:{lab.job}:1"
        elif stage == "foreign":
            for row in lab.rows:
                row["generation"] = str(uuid4())
        lab.publish()
        with pytest.raises(EvidenceError):
            asyncio.run(send(config, ledger, op, backend))
        assert not list(backend.root.glob("*.request"))
        assert ledger.record.operations[op.id] == op and lab.limit.value == 1


@pytest.mark.parametrize("reply", ["accepted", "rejected", "lost", "timeout"])
def test_c05_to_c09_acceptance_is_not_exit(lab, reply):
    config, ledger, op, backend = setup(lab)
    with manage(config, state.Target.of(op), lab.ticket, lab.process) as job:
        assert job.unit == lab.unit and job.request() is None
        with pytest.raises(EvidenceError, match="job_conflict"):
            asyncio.run(send(config, ledger, op, backend, task_id="999999"))
        assert job.request() is None
        sent = asyncio.run(send(config, ledger, op, backend))
        notice = job.request()
        assert notice.operation == op.id and sent == ledger.record.operations[op.id]
        assert sent.phase == "unknown" and not sent.snapshot
        for repeated in (op, sent):
            with pytest.raises(EvidenceError):
                asyncio.run(send(config, ledger, repeated, backend))
        assert len(list(backend.root.glob("*.request"))) == 1
        with pytest.raises(EvidenceError):
            job.reply(replace(notice, operation=str(uuid4())), "accepted")
        if reply in ("accepted", "rejected"):
            job.reply(notice, reply)
            with pytest.raises(EvidenceError):
                job.reply(notice, reply)
        evidence = backend.observe(sent, read_history(config), None)
        assert not evidence.action
        assert evidence.reply == (
            reply if reply in ("accepted", "rejected") else "unknown"
        )
        assert lab.process.poll() is None and lab.limit.value == 1
        with pytest.raises(EvidenceError, match="still_running"):
            job.exited()
        if reply == "rejected":
            with pytest.raises(EvidenceError):
                job.terminate(notice)
            lab.end()
            assert job.exited() == "completed"
            lab.add("completed")
        elif reply == "timeout":
            assert not list(backend.root.glob("*.signal"))
            return
        else:
            job.terminate(notice, reply_lost=reply == "lost")
            assert lab.process.wait(5) == -signal.SIGTERM
            assert job.exited() == "terminated"
            lab.add("terminated")
        lab.publish()
        final = backend.observe(sent, read_history(config), None)
        assert final.action == ("complete" if reply == "rejected" else "terminate")
        assert len(list(backend.root.glob("*.signal"))) == int(reply != "rejected")
        assert lab.limit.value == 1 and not lab.a.task_id


def test_c06_owned_handle_exit_does_not_prove_group_exit(lab):
    config = lab.enable_cancellation()
    # Reap the orphan here, even under a PID 1 that does not collect zombies.
    libc = ctypes.CDLL(None)
    old = ctypes.c_int()
    assert libc.prctl(37, ctypes.byref(old), 0, 0, 0) == 0
    assert libc.prctl(36, 1, 0, 0, 0) == 0
    source = """import subprocess,sys
p=subprocess.Popen([sys.executable,'-IB','-c','import sys;sys.stdin.read()'])
print(p.pid,flush=True)
"""
    try:
        with subprocess.Popen(
            [sys.executable, "-IB", "-c", source],
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,
            start_new_session=True,
        ) as proc:
            pid = int(proc.stdout.readline())
            assert proc.wait(5) == 0
            try:
                assert os.getpgid(pid) == proc.pid
                from takler.server.recovery.local import _group_gone

                assert not _group_gone(proc.pid)
            finally:
                proc.stdin.close()
                assert os.waitpid(pid, 0) == (pid, 0)
            assert _group_gone(proc.pid)
            with pytest.raises(EvidenceError, match="invalid_binding"):
                with manage(
                    config,
                    state.Target("/f/a", lab.ticket, lab.ticket),
                    lab.ticket,
                    proc,
                ):
                    pytest.fail("terminal handle reused")
    finally:
        libc.prctl(36, old.value, 0, 0, 0)


def test_c08_disconnect_after_durable_claim_never_reposts(lab, monkeypatch):
    config, ledger, op, backend = setup(lab)
    original = backend._post
    entered = threading.Event()
    done = threading.Event()

    def delayed(claim):
        entered.set()
        assert done.wait(5)
        original(claim)

    monkeypatch.setattr(backend, "_post", delayed)

    async def interrupt():
        sender = asyncio.create_task(send(config, ledger, op, backend))
        assert await asyncio.to_thread(entered.wait, 5)
        sender.cancel()
        with pytest.raises(asyncio.CancelledError):
            await sender
        done.set()

    with manage(config, state.Target.of(op), lab.ticket, lab.process) as job:
        asyncio.run(interrupt())
        lab.restart()
        latest = lab.manager.ledger
        assert latest.record.operations[op.id].phase == "unknown"
        with pytest.raises(EvidenceError):
            asyncio.run(send(config, latest, op, backend))
        assert job.request().operation == op.id
        assert len(list(backend.root.glob("*.request"))) == 1
        assert "cancel_pending" in lab.inspect().issues


@pytest.mark.parametrize("fault", ["permission", "target", "identity", "disk"])
def test_c12_change_during_persist_cannot_dispatch(lab, monkeypatch, fault):
    config, ledger, op, backend = setup(lab)
    original = ledger.persist
    posted = False

    async def changed(*args, **kwargs):
        nonlocal posted
        await original(*args, **kwargs)
        posted = True
        if fault == "identity":
            lab.rows[0]["proof"] = "a" * 64
            lab.publish()
        elif fault == "disk":
            ledger.anchor.unlink()

    monkeypatch.setattr(ledger, "persist", changed)
    authority = Authority(
        AUTH.principal, lambda: not (fault == "permission" and posted)
    )
    with manage(config, state.Target.of(op), lab.ticket, lab.process) as job:
        with pytest.raises(EvidenceError):
            asyncio.run(
                send(
                    config,
                    ledger,
                    op,
                    backend,
                    authority=authority,
                    current=lambda: not (fault == "target" and posted),
                )
            )
        assert posted and not job.request() and lab.process.poll() is None


@pytest.mark.parametrize("remove", ["both", "anchor", "all_local"])
def test_c13_independent_anchor_blocks_lost_or_damaged_intent(lab, remove):
    _, ledger, op, _ = setup(lab)
    assert ledger.anchor.read_bytes() and op.id not in ledger.anchor.read_text()
    if remove == "anchor":
        ledger.anchor.write_text("0" * 64)
    else:
        ledger.path.unlink()
        Path(str(ledger.path) + ".pending").unlink()
    if remove == "all_local":
        lab.path.unlink()
        with pytest.raises(CheckpointRestoreError):
            lab.new().checkpoint_manager.restore()
    else:
        lab.restart()
        assert "cancel_record_mismatch" in lab.inspect().issues


def test_controller_requires_both_signal_and_delivery_evidence(lab):
    config, ledger, op, backend = setup(lab)
    with manage(config, state.Target.of(op), lab.ticket, lab.process) as job:
        sent = asyncio.run(send(config, ledger, op, backend))
        job.reply(job.request(), "accepted")
        job.terminate(job.request())
        assert lab.process.wait(5) == -signal.SIGTERM
        delivery = backend.root / (sent.item + ".delivered")
        data = delivery.read_bytes()
        delivery.unlink()
        with pytest.raises(EvidenceError, match="unconfirmed_signal"):
            job.exited()
        delivery.write_bytes(data)
        delivery.chmod(0o600)
        assert job.exited() == "terminated"
        lab.add("terminated")
        lab.publish()
        delivery.unlink()
        with pytest.raises(EvidenceError, match="receipt_conflict"):
            backend.observe(sent, read_history(config), lab.job)


def test_unrelated_process_does_not_receive_another_jobs_request(lab):
    config, ledger, op, backend = setup(lab)
    target = state.Target.of(op)
    with subprocess.Popen(
        [sys.executable, "-IB", "-c", "import sys;sys.stdin.read()"],
        stdin=subprocess.PIPE,
        start_new_session=True,
    ) as other:
        with (
            manage(config, target, lab.ticket, lab.process) as original,
            manage(config, target, str(uuid4()), other) as unrelated,
        ):
            asyncio.run(send(config, ledger, op, backend))
            notice = original.request()
            assert unrelated.request() is None
            with pytest.raises(EvidenceError, match="target_changed"):
                unrelated.terminate(notice, reply_lost=True)
            assert other.poll() is None and lab.process.poll() is None
            assert not list(backend.root.glob("*.signal"))


def test_visible_request_waits_for_directory_sync_before_immediate_reply(
    lab, monkeypatch
):
    config, ledger, op, backend = setup(lab)
    visible = threading.Event()
    release = threading.Event()
    fsync = os.fsync

    def slow_sync(fd):
        if os.path.samestat(os.fstat(fd), backend.root.stat()) and list(
            backend.root.glob("*.request")
        ):
            visible.set()
            assert release.wait(5)
        fsync(fd)

    async def run(job):
        delivery = asyncio.create_task(send(config, ledger, op, backend))
        try:
            assert await asyncio.to_thread(visible.wait, 5)
            assert job.request() is None
            assert not list(backend.root.glob("*.reply"))
        finally:
            release.set()
        await delivery
        notice = job.request()
        assert notice.operation == op.id
        job.reply(notice, "accepted")
        assert len(list(backend.root.glob("*.request"))) == 1
        assert lab.process.poll() is None

    with manage(config, state.Target.of(op), lab.ticket, lab.process) as job:
        monkeypatch.setattr(os, "fsync", slow_sync)
        asyncio.run(run(job))
