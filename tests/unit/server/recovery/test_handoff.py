import json
from dataclasses import asdict

import pytest

from takler.server.recovery.handoff import check, main


def evaluate(lab, **kwargs):
    params = dict(
        source_api=10,
        target_api=9,
        target_build="a" * 64,
        source_stopped=True,
        final_saved=True,
    )
    return check(lab.path, lab.config.recovery, **{**params, **kwargs})


def files(lab):
    return {
        p.name: (p.stat().st_mtime_ns, p.read_bytes())
        for p in lab.root.iterdir()
        if p.is_file()
    }


@pytest.mark.parametrize("source", ["primary", "only_backup", "bad_primary"])
def test_both_directions_use_real_selection_and_leave_every_copy_unchanged(lab, source):
    lab.seed()
    lab.add("intent", "accepted", "started")
    lab.publish()
    if source != "primary":
        lab.path.replace(lab.manager.backup_file)
        if source == "bad_primary":
            lab.path.write_bytes(b"bad")
            lab.path.chmod(0o600)
    before = files(lab)
    for src, dst in [(9, 10), (10, 9)]:
        result = evaluate(lab, source_api=src, target_api=dst)
        assert (
            result.status == "eligible" and result.in_flight == 1 and not result.pending
        )
        assert result.selected == ("primary" if source == "primary" else "backup")
        assert (
            evaluate(lab, source_api=src, target_api=dst, expected=result.revision)
            == result
        )
    assert files(lab) == before


def test_handoff_binds_exact_target_receipts_and_both_files(lab):
    lab.seed("queued")
    lab.publish()
    old = evaluate(lab)
    assert old.status == "eligible"
    assert (
        evaluate(lab, target_build="b" * 64, expected=old.revision).status == "blocked"
    )
    assert (
        evaluate(lab, source_api=9, target_api=10, expected=old.revision).status
        == "blocked"
    )
    lab.publish()
    assert "stale_check" in evaluate(lab, expected=old.revision).blockers
    new = evaluate(lab)
    lab.path.write_bytes(lab.raw + b" ")
    assert "stale_check" in evaluate(lab, expected=new.revision).blockers
    for changes in [
        dict(target_api=8),
        dict(final_saved=False),
        dict(source_stopped=False),
        dict(target_build="unverified"),
    ]:
        assert evaluate(lab, **changes).status == "blocked"


def test_only_protected_targets_can_inspect_a_missing_live_job(lab):
    lab.seed("queued")
    lab.add("intent", "accepted", "started")
    lab.publish()
    before = files(lab)
    blocked = evaluate(lab)
    assert blocked.status == "blocked" and "missing_attempt" in blocked.blockers
    assert blocked.pending == 1
    assert files(lab) == before
    lab.manager.operations_file.unlink()
    assert evaluate(lab).status == "blocked"
    lab.manager.operations_file.with_suffix(".ops.pending").unlink()
    before = files(lab)
    assert evaluate(lab, source_api=9, target_api=10).status == "protected_only"
    assert files(lab) == before
    lab.publish(fenced=False)
    assert evaluate(lab, source_api=9, target_api=10).status == "blocked"


def test_cli_eligible_stale_and_unreadable(lab, capsys):
    lab.seed("queued")
    lab.publish()
    args = [
        "--checkpoint",
        str(lab.path),
        "--receipt-file",
        str(lab.file),
        "--submitter",
        "executor",
        "--scope",
        "cycle-00Z/1",
        "--source-api",
        "10",
        "--target-api",
        "9",
        "--target-build",
        "a" * 64,
        "--source-stopped",
        "--final-saved",
    ]
    assert main(args) == 0
    assert json.loads(capsys.readouterr().out.splitlines()[-1]) == json.loads(
        json.dumps(asdict(evaluate(lab)))
    )
    assert main([*args, "--expected", "x"]) == 3
    lab.path.unlink()
    assert main(args) == 3


def test_anchor_is_required_even_after_a_verified_non_start(lab):
    import asyncio
    from uuid import uuid4
    from takler.protocol.recovery_v1 import Cancel

    settings = lab.enable_cancellation()
    lab.seed("submitted")
    lab.add("intent", "not_started")
    lab.publish()
    op = Cancel(
        op="cancel",
        version=1,
        instance=lab.manager.instance,
        operation=str(uuid4()),
        path="/f/a",
        generation=lab.gen,
        attempt=lab.attempt,
        reason="non-start",
    )
    actor = lab.manager.cancellations
    actor.start = lambda: None
    assert asyncio.run(lab.server.recovery.local(op)).phase == "registered"
    assert "cancel_pending" in evaluate(lab).blockers
    asyncio.run(actor.review(op.operation))
    assert evaluate(lab).status == "eligible"
    lab.config.recovery = settings.model_copy(update={"cancel_directory": None})
    assert "cancel_anchor_required" in evaluate(lab).blockers
    lab.config.recovery = settings
    lab.manager.ledger.anchor.unlink()
    assert "cancel_record_mismatch" in evaluate(lab).blockers
