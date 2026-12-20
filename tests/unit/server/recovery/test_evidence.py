"""Independent source validation and bidirectional R04-R12 comparison."""

import asyncio
from dataclasses import asdict
import json
import os
import threading
from uuid import uuid4

import pytest

from takler.server.recovery.evidence import read_history
from takler.server.recovery import evidence


def reason(report):
    assert len(report.entries) == 1 and not report.issues
    return report.entries[0].reason


def test_only_complete_fenced_empty_history_is_sufficient(lab):
    lab.seed("queued")
    assert lab.inspect().issues == ("missing_source",)
    lab.file.write_text("[]")
    assert lab.inspect().unresolved
    lab.publish(fenced=False)
    assert lab.inspect().issues == ("submitter_unfenced",)
    lab.publish()
    report = lab.inspect()
    assert report.through == report.unresolved == 0 and report.evidence
    assert lab.inspect() == report
    lab.manager.recovery_config = None
    assert lab.inspect().issues == ("not_configured",)


@pytest.mark.parametrize(
    ("overrides", "issue"),
    [
        (dict(through=1), "sequence_gap"),
        (dict(first=2), "missing_prefix"),
        (dict(pages=[]), "missing_page"),
        (dict(source="sidecar"), "wrong_source"),
        (dict(format=True), "wrong_source"),
        (dict(through=False), "range"),
        (dict(through=32769), "range"),
        (dict(submitter="new"), "wrong_source"),
        (dict(scope="yesterday"), "wrong_source"),
        (dict(boot_id="old"), "wrong_boot"),
        (dict(pages=[dict(number=1, last=False, rows=[])]), "missing_page"),
        (dict(pages=[dict(number=True, last=True, rows=[])]), "missing_page"),
        (dict(pages=[dict(number=1, last=True, rows=[{}] * 257)]), "invalid_page"),
        (dict(extra=[]), "incomplete"),
    ],
)
def test_partial_or_wrong_history_is_never_empty(lab, overrides, issue):
    lab.publish(**overrides)
    assert read_history(lab.config.recovery).issue == issue


@pytest.mark.parametrize(
    "attack",
    [
        "old",
        "future",
        "duplicate",
        "changed",
        "truncated",
        "public",
        "directory",
        "symlink",
        "hardlink",
        "size",
        "unsafe_parent",
    ],
)
def test_tampered_source_never_becomes_trusted(lab, attack, monkeypatch):
    data = lab.publish()
    if attack in ("old", "future"):
        data["observed_ns"] += (1 if attack == "future" else -1) * 301 * 10**9
        lab.file.write_text(json.dumps(data))
    elif attack == "duplicate":
        lab.file.write_text('{"format":1,' + json.dumps(data)[1:])
    elif attack == "changed":
        lab.file.write_text(json.dumps(dict(data, revision="a" * 64)))
    elif attack == "truncated":
        lab.file.write_text("{")
    elif attack == "public":
        lab.file.chmod(0o640)
    elif attack == "directory":
        lab.file.unlink()
        lab.file.mkdir()
    elif attack == "symlink":
        lab.file.rename(lab.root / "real")
        lab.file.symlink_to("real")
    elif attack == "hardlink":
        os.link(lab.file, lab.root / "other")
    elif attack == "size":
        monkeypatch.setattr(evidence, "MAX_BYTES", 64)
    else:
        lab.root.chmod(0o750)
    history = read_history(lab.config.recovery)
    assert history.issue and not history.revision


def test_missing_or_stale_path_blocks_competitors_and_keeps_receipt(lab):
    lab.seed("queued")
    lab.add("intent", "accepted", "started")
    lab.publish()
    live = lab.inspect()
    assert reason(live) == "missing_attempt" and live.unresolved == 1
    assert not lab.a.attempt_id and not lab.a.job_password and not lab.limit.value
    lab.end()
    assert reason(lab.inspect()) == "missing_exit"
    lab.add("completed")
    lab.publish()
    report = lab.inspect()
    assert (
        reason(report) == "missing_terminal" and report.entries[0].action == "complete"
    )
    assert lab.path.read_bytes() == lab.raw and report.revision != live.revision


def test_missing_definition(lab):
    lab.seed(with_task=False)
    lab.add("intent", "accepted", "started")
    lab.publish()
    assert reason(lab.inspect()) == "missing_definition"
    assert not lab.limit.value


@pytest.mark.parametrize(
    ("event", "action"),
    [("completed", "complete"), ("failed", "abort"), ("terminated", "terminate")],
)
def test_active_requires_live_identity_or_real_exit(lab, event, action):
    lab.seed()
    lab.publish()
    assert reason(lab.inspect()) == "no_receipt"
    lab.add("intent", "accepted")
    lab.publish()
    assert reason(lab.inspect()) == "start_unverified"
    lab.add("started")
    lab.publish()
    live = lab.inspect()
    assert reason(live) == "live" and live.unresolved == 0
    assert lab.a.job_password not in json.dumps(asdict(live)) and lab.limit.value == 1
    lab.add(event)
    lab.publish()
    assert reason(lab.inspect()) == "still_running"
    lab.end()
    terminal = lab.inspect()
    assert reason(terminal) == "terminal" and terminal.entries[0].action == action
    assert terminal.unresolved == 1 and lab.limit.value == 1


def test_unknown_outcome_cannot_be_inferred_from_absence(lab):
    lab.seed("unknown")
    lab.add("intent")
    lab.publish()
    assert reason(lab.inspect()) == "unknown_submission"
    lab.add("not_started")
    lab.publish()
    result = lab.inspect()
    assert reason(result) == "not_started" and result.unresolved == 1
    assert lab.a.attempt_id == lab.attempt and lab.limit.value == 1


@pytest.mark.parametrize(
    "fault",
    [
        "attempt",
        "generation",
        "job",
        "pid_reuse",
        "duplicate",
        "second_job",
        "sequence",
        "rebound",
        "order",
        "proof",
        "bad_identity",
        "path",
    ],
)
def test_conflicting_identity_or_receipt(lab, fault, monkeypatch):
    lab.seed()
    lab.add("intent", "accepted", "started")
    if fault in ("attempt", "generation"):
        different = str(uuid4())
        for row in lab.rows:
            row[fault] = different
    elif fault == "job":
        monkeypatch.setattr(type(lab.a), "task_id", property(lambda _: "other"))
    elif fault == "pid_reuse":
        for row in lab.rows[1:]:
            row["unit"] = row["unit"].rsplit(":", 1)[0] + ":1"
    elif fault == "duplicate":
        lab.add("started")
    elif fault == "second_job":
        lab.add(
            "intent", "accepted", "started", ticket=str(uuid4()), attempt=str(uuid4())
        )
    elif fault == "sequence":
        lab.rows[1]["seq"] = True
    elif fault == "rebound":
        lab.rows[-1]["path"] = "/f/b"
    elif fault == "order":
        lab.rows[0]["event"] = "not_started"
    elif fault == "proof":
        lab.rows[-1]["proof"] = "secret"
    elif fault == "bad_identity":
        lab.rows[0]["attempt"] = ""
    else:
        lab.rows[0]["path"] = "/f/../a"
    lab.publish()
    result = lab.inspect()
    assert result.unresolved and all(not entry.action for entry in result.entries)
    assert lab.limit.value == 1 and lab.a.attempt_id == lab.attempt


def test_two_accepted_attempts_for_one_business_execution_block_both(lab):
    lab.seed()
    lab.add("intent", "accepted", "started")
    lab.add("intent", "accepted", "started", ticket=str(uuid4()), attempt=str(uuid4()))
    for row in lab.rows[-2:]:
        row.update(job="90000000", unit=f"{lab.boot}:90000000:1")
    lab.publish()
    result = lab.inspect()
    assert result.unresolved == 2
    assert {e.reason for e in result.entries} == {"multiple_executions"}


def test_private_source_overlapping_reads_are_bounded(lab, monkeypatch):
    lab.seed("queued")
    lab.publish()
    start, finish = threading.Event(), threading.Event()

    def delayed(config, **kw):
        start.set()
        assert finish.wait(3)
        return read_history(config, **kw)

    monkeypatch.setattr("takler.server.checkpoint.read_history", delayed)

    async def run():
        first = asyncio.create_task(lab.manager.inspect_recovery())
        assert await asyncio.to_thread(start.wait, 2)
        try:
            assert (await lab.manager.inspect_recovery()).issues == ("source_busy",)
        finally:
            finish.set()
        assert not (await first).unresolved

    asyncio.run(run())


def test_original_init_changes_manifest_without_dropping_the_binding(lab):
    lab.seed("unknown")
    lab.add("intent", "accepted", "started")
    lab.publish()
    before = lab.inspect()
    assert reason(before) == "live" and before.entries[0].state == "submitted"
    lab.a.init(lab.job)
    current = lab.inspect()
    assert reason(current) == "live" and current.entries[0].state == "active"
    assert current.revision != before.revision
    assert lab.limit.node_paths == {"/f/a"} and lab.limit.value == 1
    lab.a.complete()
    assert reason(lab.inspect()) == "state_conflict"
    lab.end()
    lab.add("completed")
    lab.publish()
    assert reason(lab.inspect()) == "settled" and lab.limit.value == 0


def test_validate_original_credential_and_occupancy(lab, monkeypatch):
    lab.seed()
    lab.add("intent", "accepted", "started")
    lab.publish()
    session = lab.manager.reconciliation
    owner, original = session._originals.popitem()
    session._originals[owner] = (original[0], "changed")
    assert lab.inspect().issues == ("credential_conflict",)
    session._originals[owner] = original
    monkeypatch.setattr(type(lab.limit), "value", property(lambda _: 0))
    assert lab.inspect().issues == ("resource_conflict",)


def test_history_commitments_survive_page_repartition(lab):
    lab.seed()
    lab.add("intent", "accepted")
    lab.publish()
    original = read_history(lab.config.recovery)
    lab.add("started")
    lab.publish(
        pages=[
            dict(number=1, last=False, rows=lab.rows[:1]),
            dict(number=2, last=True, rows=lab.rows[1:]),
        ]
    )
    complete = read_history(lab.config.recovery)
    assert not complete.issue and complete.includes(
        original.through, original.hashes[-1]
    )
    lab.rows[1]["proof"] = "c" * 64
    lab.publish()
    assert not read_history(lab.config.recovery).includes(
        original.through, original.hashes[-1]
    )
