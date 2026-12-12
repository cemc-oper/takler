"""Validate linked service checkpoints without exporting credentials to test logs."""

import json
from uuid import uuid4

import pytest

from takler.core import Bunch, HaltCause
from takler.server.checkpoint import CheckpointManager, CheckpointRestoreError
from takler.server.scheduler import Scheduler


def linked(path, root, backend, monkeypatch):
    monkeypatch.setenv("TAKLER_CORE_BACKEND", backend)
    scheduler = Scheduler(root)
    manager = CheckpointManager(root, checkpoint_file=path)
    manager.query_scheduler = scheduler
    scheduler.checkpoint_manager = manager
    return manager, scheduler


def test_rust_checkpoint_fault_handling(tmp_path, monkeypatch):
    path = tmp_path / "recovery.check"
    root = Bunch()
    flow = root.add_flow("f")
    task = flow.add_task("job")
    flow.begin()
    task.run()
    manager, source = linked(path, root, "rust", monkeypatch)
    assert source.version_store.pin()._native_checkpoint
    assert manager.write_checkpoint()
    assert manager.write_checkpoint()
    assert manager.backup_file.is_file()

    def fail(_):
        raise OSError("injected write failure")

    monkeypatch.setattr(manager, "_replace_checkpoint", fail)
    assert not manager.write_checkpoint()
    assert HaltCause.checkpoint_failure in root.server_state.halt_causes

    bad = json.loads(path.read_bytes())
    assert bad["format_version"] == 3
    bad["secrets"]["job_passwords"][task.node_path]["attempt_id"] = str(uuid4())
    # A failed publication can leave the last primary and backup hard-linked.
    # Replace the primary atomically to corrupt just this candidate.
    damaged = tmp_path / "bad"
    damaged.touch(mode=0o600)
    damaged.write_text(json.dumps(bad))
    damaged.replace(path)
    reader, restored = linked(path, Bunch(), "rust", monkeypatch)
    assert reader.restore() and reader.restore_summary["source"] == "backup"
    assert restored.bunch.find_node(task.node_path).attempt_id == task.attempt_id
    manager.backup_file.write_text("corrupt")
    blocked, empty = linked(path, Bunch(), "rust", monkeypatch)
    with pytest.raises(CheckpointRestoreError):
        blocked.restore()
    assert not empty.bunch.flows


@pytest.mark.parametrize("writer,reader", [("python", "rust"), ("rust", "python")])
def test_bidirectional_inflight_and_repeat(tmp_path, monkeypatch, writer, reader):
    import asyncio
    from datetime import datetime
    from takler.core import NodeStatus, RepeatDate
    from takler.protocol.commands import (
        CompleteCommand,
        InitCommand,
        ServerHaltCommand,
        ServerResumeCommand,
    )

    root = Bunch()
    pool = root.add_flow("pool")
    pool.add_limit("slots", 3)
    flow = root.add_flow("f")
    for name in ("sent", "active", "uncertain", "waiting", "daily"):
        flow.add_task(name).add_in_limit("slots", "/pool")
    sent, active, uncertain, waiting, daily = flow.children
    daily.add_repeat(RepeatDate("DAY", 20260101, 20260102))
    pool.begin()
    flow.begin()
    path = tmp_path / "switch.check"
    manager, source = linked(path, root, writer, monkeypatch)
    assert daily.run()
    daily.complete()
    assert daily.repeat.value() == 20260102
    for task in [sent, active, uncertain]:
        assert task.run()
    active.init("current-job")
    uncertain.mark_submission_unknown("timeout")
    source.run_command_server_halt(ServerHaltCommand())
    assert manager.write_checkpoint()
    target, server = linked(path, Bunch(), reader, monkeypatch)
    assert target.restore()
    server.version_store.rebuild(state_version=server.query_changes.revision)
    assert server.version_store.pin()._native_checkpoint == (reader == "rust")
    assert set(server.bunch.server_state.halt_causes) == {
        HaltCause.manual,
        HaltCause.recovery,
    }
    restored = server.bunch.find_flow("f")
    limit = server.bunch.find_flow("pool").find_limit("slots")
    assert limit.value == 3 and limit.node_paths == {
        sent.node_path,
        active.node_path,
        uncertain.node_path,
    }
    assert restored.children[4].repeat.value() == 20260102
    assert server.run_command_server_resume(ServerResumeCommand()).flag == 0
    server._process_flow("f", restored, datetime.now())
    for prior, current in zip(flow.children, restored.children, strict=True):
        assert current.attempt_id == prior.attempt_id
        assert current.definition_generation == prior.definition_generation
        assert (
            current.try_no == prior.try_no
            and current.state.node_status == prior.state.node_status
        )
        if prior.job_password and current.job_password != prior.job_password:
            pytest.fail("in-flight credential changed")
    assert restored.children[2].submission_unknown_reason == "timeout"
    for task in restored.children[:3]:
        if task.state.node_status is NodeStatus.submitted:
            asyncio.run(
                server.run_command_init(
                    InitCommand(
                        node_path=task.node_path,
                        attempt_id=task.attempt_id,
                        task_id="proof",
                    )
                )
            )
        server.run_command_complete(
            CompleteCommand(node_path=task.node_path, attempt_id=task.attempt_id)
        )
    assert limit.value == 0
    server._process_flow("f", restored, datetime.now())
    for task in restored.children[3:]:
        assert task.state.node_status is NodeStatus.submitted
        server.run_command_complete(
            CompleteCommand(node_path=task.node_path, attempt_id=task.attempt_id)
        )
    assert limit.value == 0 and restored.state.node_status is NodeStatus.complete
    assert target.write_checkpoint()
