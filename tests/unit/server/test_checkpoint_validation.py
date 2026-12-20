"""The selected decoder only ever observes the pinned private state."""

import asyncio
from io import StringIO
import json
import os
from stat import S_IMODE

import pytest

from takler.core import Bunch, Task
from takler.serialization import NodeRegistration, builtin_registry
from takler.serialization.checkpoint import restore_checkpoint
from takler.serialization.registry import using_registry
from takler.server.checkpoint import CheckpointManager, CheckpointTrace
from takler.server.scheduler import Scheduler


@pytest.mark.parametrize(
    "policy,registered,actual",
    [
        (None, False, "python"),
        ("python", False, "python"),
        ("reuse", False, "reuse"),
        ("reuse", True, "python"),
    ],
)
def test_selected_validation_is_observable_for_repeated_saves(
    tmp_path, policy, registered, actual
):
    class Local(Task):
        pass

    registry = builtin_registry()
    if registered:
        registry.register(NodeRegistration("local.test", Local, "task"))
    with using_registry(registry):
        root = Bunch()
        flow = root.add_flow("suite")
        for i in range(20):
            flow.add_task(f"t{i}")
        flow.begin()
        scheduler = Scheduler(root)
        options = {} if policy is None else {"validation": policy}
        tracer = CheckpointTrace("validate")
        manager = CheckpointManager(root, tmp_path / "state", trace=tracer, **options)
        manager.query_scheduler = scheduler

        async def save():
            assert await manager.write_checkpoint_async()
            assert await manager.write_checkpoint_async()
            assert await manager.stop()

        try:
            snapshot = scheduler.version_store.pin()
            output = StringIO()
            snapshot.checkpoint_stream(
                output.write, registry=registry, validation="python"
            )
            expected = json.loads(output.getvalue())
            del expected["saved_at"]
            asyncio.run(save())
            assert manager._background_pool is None
            rows = [e for e in tracer.snapshot()["events"] if e["stage"] == "validated"]
            assert [r["sequence"] for r in rows] == [1, 2, 3]
            assert all(r["validation"] == actual for r in rows)
            assert all(r["validated_rows"] + r["reused_rows"] == 22 for r in rows)
            assert {r["reused_rows"] for r in rows} == (
                {19} if actual == "reuse" else {0}
            )
            assert (rows[0]["pid"] == os.getpid()) is registered
            assert rows[1]["pid"] == rows[0]["pid"] and rows[2]["pid"] == os.getpid()
            for path in (manager.checkpoint_file, manager.backup_file):
                assert S_IMODE(path.stat().st_mode) == 0o600
                actual_data = json.loads(path.read_bytes())
                assert (
                    len(restore_checkpoint(actual_data).find_flow("suite").children)
                    == 20
                )
                del actual_data["saved_at"]
                assert actual_data == expected
        finally:
            if manager._background_pool:
                manager._background_pool.shutdown()
            scheduler.query_service.close()


def test_unknown_policy_fails_before_any_bytes_are_written(tmp_path):
    root = Bunch()
    with pytest.raises(ValueError):
        CheckpointManager(root, tmp_path / "state", validation="unchecked")
    assert not list(tmp_path.iterdir())
    scheduler = Scheduler(root)
    try:
        output = StringIO()
        with pytest.raises(ValueError):
            scheduler.version_store.pin().checkpoint_stream(
                output.write, validation="unchecked"
            )
        assert output.getvalue() == ""
    finally:
        scheduler.query_service.close()
