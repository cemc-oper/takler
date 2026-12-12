"""Never rotate a rejected primary over the only recovered backup."""

import asyncio
import errno
from hashlib import sha256
import stat

import pytest

from takler.core import Bunch, HaltCause
from takler.core.bunch import ServerState
from takler.serialization.checkpoint import restore_checkpoint
from takler.server.checkpoint import CheckpointManager
from takler.server.scheduler import Scheduler


def digest(path):
    return sha256(path.read_bytes()).digest()


@pytest.mark.parametrize("writer", ["standalone", "sync", "background"])
@pytest.mark.parametrize("fault", [False, True])
def test_backup_survives_first_save_after_fallback(
    tmp_path, monkeypatch, writer, fault
):
    path = tmp_path / "primary"
    original = Bunch()
    flow = original.add_flow("f")
    task = flow.add_task("t")
    flow.begin()
    task.run()
    original.server_state = ServerState.from_causes([HaltCause.manual])
    source = CheckpointManager(original, checkpoint_file=path)
    assert source.write_checkpoint() and source.write_checkpoint()
    backup = source.backup_file
    valid = digest(backup)
    path.unlink()
    path.write_bytes(b"corrupt")

    root = Bunch()
    manager = CheckpointManager(root, checkpoint_file=path)
    if writer != "standalone":
        manager.query_scheduler = Scheduler(root)
    assert manager.restore()
    assert manager.restore_summary["source"] == "backup"
    assert root.server_state.halt_causes == [HaltCause.manual, HaltCause.recovery]
    assert root.find_node("/f/t").attempt_id == task.attempt_id

    def fail(_):
        raise OSError(errno.ENOSPC, "no space")

    async def save():
        if writer == "background":
            return await manager.write_checkpoint_async()
        return manager.write_checkpoint()

    async def exercise():
        if fault:
            with monkeypatch.context() as patch:
                patch.setattr(manager, "_replace_checkpoint", fail)
                assert not await save()
            assert HaltCause.checkpoint_failure in root.server_state.halt_causes
            assert manager.checkpoint_failure_reason == "storage full"
            assert path.read_bytes() == b"corrupt"
            assert digest(backup) == valid
            assert not any(".tmp" in p.name for p in tmp_path.iterdir())
        assert await save()
        assert digest(backup) == valid
        assert root.server_state.halt_causes == [HaltCause.manual, HaltCause.recovery]
        assert (
            restore_checkpoint(path.read_bytes()).find_node("/f/t").attempt_id
            == task.attempt_id
        )
        assert stat.S_IMODE(path.stat().st_mode) == 0o600
        assert stat.S_IMODE(backup.stat().st_mode) == 0o600
        first_new = digest(path)
        assert await manager.stop()
        assert digest(backup) == first_new
        assert restore_checkpoint(backup.read_bytes()).find_node("/f/t").try_no == 1
        assert not manager._background_writes and not manager._background_pool

    try:
        asyncio.run(exercise())
    finally:
        if manager._background_pool:
            manager._background_pool.shutdown()
        if writer != "standalone":
            manager.query_scheduler.query_service.close()
