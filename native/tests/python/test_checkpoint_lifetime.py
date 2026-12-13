"""The checkpoint worker must not outlive a crashed server."""

import asyncio
import os
import signal
import subprocess
import sys

import pytest

from takler.core import Bunch
from takler.serialization.checkpoint import restore_checkpoint
from takler.server.checkpoint import CheckpointManager
from takler.server.scheduler import Scheduler


async def _save_then_crash(path):
    root = Bunch()
    root.add_flow("f").add_task("t")
    manager = CheckpointManager(root, checkpoint_file=path)
    manager.query_scheduler = Scheduler(root)
    assert await manager.write_checkpoint_async()
    assert manager._background_pool is not None
    os.kill(os.getpid(), signal.SIGKILL)


@pytest.mark.skipif(os.name != "posix", reason="requires a separate process group")
def test_checkpoint_worker_exits_on_server_crash(tmp_path):
    path = tmp_path / "primary"
    with subprocess.Popen(
        [sys.executable, "-B", __file__, str(path)],
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
        start_new_session=True,
    ) as owner:
        try:
            assert owner.wait(timeout=20) == -signal.SIGKILL
            # The spawned worker and tracker both inherit the output pipe.
            # Waiting for the server PID alone would miss a leaked worker.
            owner.communicate(timeout=5)
        except BaseException:
            try:
                os.killpg(owner.pid, signal.SIGKILL)
            except ProcessLookupError:
                pass
            raise
    assert restore_checkpoint(path.read_bytes()).find_node("/f/t") is not None


if __name__ == "__main__":
    asyncio.run(_save_then_crash(sys.argv[1]))
