"""Crash and integrity checks for a pair of private operation records."""

import asyncio
from hashlib import sha256
import json
import os
from pathlib import Path
import stat
from uuid import uuid4

import pytest

from takler.server.recovery import ledger
from takler.server.recovery.ledger import Operation
from takler.server.recovery.storage import EvidenceError


def operation(lab, **changes):
    values = dict(
        id=str(uuid4()),
        session=lab.manager.instance,
        request="a" * 64,
        kind="cancel",
        owner="b" * 64,
        revision="d" * 64,
        path="/f/a",
        generation=lab.gen,
        attempt=lab.attempt,
        before="active",
    )
    return Operation(**dict(values, **changes))


def pair(lab):
    path = lab.manager.operations_file
    return path, Path(str(path) + ".pending")


def test_r14_old_backup_keeps_earliest_unverified_execution_after_two_rotations(lab):
    lab.seed("queued")
    lab.manager.backup_file.write_bytes(lab.raw)
    lab.path.write_bytes(b"{bad")
    lab.add("intent", "accepted", "started")
    lab.publish()
    lab.restart()
    origin = lab.manager.recovery_source
    assert origin.source == "backup"
    first = lab.manager.ledger.record
    assert first.pending[0].attempt == lab.attempt and first.through == 3
    assert not lab.a.attempt_id and not lab.limit.value
    for _ in range(3):
        assert lab.manager.write_checkpoint()
    assert lab.manager.backup_file.read_bytes() != lab.raw
    lab.restart()
    current = lab.manager.ledger.record
    assert current.origin == first.origin and current.first == 1
    assert current.earliest.instant() <= first.earliest.instant()
    assert current.selected.sha256 != origin.sha256
    assert current.pending == first.pending and current.prefix == first.prefix
    assert current.session != first.session and current.serial == first.serial + 1
    report = lab.inspect()
    assert report.unresolved == 1 and report.entries[0].reason == "missing_attempt"
    assert not lab.limit.value and not lab.a.attempt_id
    lab.rows.clear()
    lab.publish()
    lab.restart()
    report = lab.inspect()
    assert "history_rollback" in report.issues
    assert report.entries[0].attempt == lab.attempt
    assert report.entries[0].reason == "earlier_unverified"
    assert lab.manager.ledger.record == current


def test_reused_window_cannot_replace_previous_receipts_or_identity(lab):
    lab.seed()
    lab.add("intent", "accepted", "started")
    lab.publish()
    lab.restart()
    lab.rows[0]["proof"] = "f" * 64
    lab.publish()
    assert "history_rollback" in lab.inspect().issues
    lab.config.recovery = lab.config.recovery.model_copy(
        update={"submitter": "another"}
    )
    lab.restart()
    assert "scope_mismatch" in lab.inspect().issues


def test_startup_discovers_cancel_intent_but_never_uses_an_old_approval(lab):
    lab.seed()
    lab.add("intent", "accepted", "started")
    lab.publish()
    instance = lab.manager.instance
    store = lab.manager.ledger
    intent = operation(lab)
    approved = operation(
        lab,
        kind="confirm",
        phase="approved",
        flag=0,
        snapshot=sha256(lab.raw).hexdigest(),
    )
    for op in (approved, intent):
        asyncio.run(store.persist(op))
    files = pair(lab)
    for path in files:
        assert stat.S_IMODE(path.stat().st_mode) == 0o600
        assert lab.a.job_password not in path.read_text()
    content = [p.read_bytes() for p in files]
    assert "cancel_pending" in lab.inspect().issues
    assert [p.read_bytes() for p in files] == content
    lab.restart()
    after = lab.manager.ledger
    assert not after.issue and lab.manager.instance != instance
    assert after.record.operations[intent.id] == intent
    assert after.record.operations[approved.id] == approved
    assert lab.server.scheduler.server_status_response().status == "halted"
    assert "cancel_pending" in lab.inspect().issues and lab.limit.value == 1
    with pytest.raises(EvidenceError, match="stale_session"):
        asyncio.run(after.persist(operation(lab, session=instance)))
    with pytest.raises(EvidenceError, match="operation_conflict"):
        asyncio.run(after.persist(intent.model_copy(update={"path": "/f/b"})))
    with pytest.raises(EvidenceError, match="operation_final"):
        asyncio.run(after.persist(approved.model_copy(update={"flag": 33})))


@pytest.mark.parametrize(
    "fault",
    [
        "deleted",
        "marker",
        "truncated",
        "rollback",
        "swapped",
        "both",
        "public",
        "wrong_schema",
    ],
)
def test_damaged_records_require_independent_recovery(lab, fault):
    lab.seed()
    path, marker = pair(lab)
    original = path.read_bytes()
    old = lab.manager.instance
    asyncio.run(lab.manager.ledger.persist(operation(lab)))
    if fault in ("deleted", "both"):
        path.unlink()
    if fault in ("marker", "both"):
        marker.unlink()
    if fault == "truncated":
        path.write_bytes(b"{")
    elif fault == "rollback":
        path.write_bytes(original)
    elif fault == "swapped":
        marker.write_bytes(b"b" * 64)
    elif fault == "public":
        path.chmod(0o640)
    elif fault == "wrong_schema":
        payload = json.loads(path.read_bytes())
        payload["extra"] = "should not be trusted"
        path.write_text(json.dumps(payload))
        marker.write_text(sha256(path.read_bytes()).hexdigest())
    assert lab.manager.ledger.verify()
    lab.restart()
    report = lab.inspect()
    assert lab.manager.instance != old and report.unresolved
    assert lab.a.attempt_id == lab.attempt and lab.limit.value == 1
    if fault == "both":
        # No retained witness can prove these were once present. Recheck
        # the entire business window and all credentials from scratch.
        assert report.issues == ("missing_source",)
        assert report.entries[0].reason == "no_receipt"
    else:
        assert lab.manager.ledger.issue and lab.manager.ledger.issue in report.issues


@pytest.mark.parametrize("call", [1, 2, 3, 4])
def test_failure_at_each_file_and_directory_sync(lab, monkeypatch, call):
    lab.seed()
    before = lab.manager.ledger.record
    fsync = os.fsync
    calls = 0

    def broken(fd):
        nonlocal calls
        calls += 1
        if calls == call:
            raise OSError(28, "fixture")
        return fsync(fd)

    intent = operation(lab)
    with monkeypatch.context() as m:
        m.setattr(os, "fsync", broken)
        with pytest.raises(EvidenceError, match="record_unavailable"):
            asyncio.run(lab.manager.ledger.persist(intent))
    assert calls == call and lab.manager.ledger.record == before
    assert not list(lab.root.glob(".takler-ops-*"))
    assert lab.path.read_bytes() == lab.raw
    lab.restart()
    assert lab.inspect().unresolved and lab.limit.value == 1
    if call in (2, 3):
        assert "record_mismatch" in lab.inspect().issues
    elif call == 4:
        assert "cancel_pending" in lab.inspect().issues


def test_no_silent_eviction_or_second_writer(lab, monkeypatch):
    lab.seed()
    first = lab.manager.ledger
    item = operation(lab)
    asyncio.run(first.persist(item))
    before = [p.read_bytes() for p in pair(lab)]
    with monkeypatch.context() as m:
        m.setattr(ledger, "MAX_OPERATIONS", 1)
        with pytest.raises(EvidenceError, match="record_full"):
            asyncio.run(first.persist(operation(lab)))
        assert first.record.operations == {item.id: item} and not first.issue
    assert before == [p.read_bytes() for p in pair(lab)]
    lab.restart()
    with pytest.raises(EvidenceError, match="record_changed"):
        asyncio.run(first.persist(item))
    assert not lab.manager.ledger.verify()
