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
