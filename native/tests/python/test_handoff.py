"""A checkpoint takes over the entire scheduling registry before first use."""

import asyncio
from unittest.mock import AsyncMock

import pytest

from takler.core import Bunch, HaltCause, NodeStatus
from takler.server import TaklerServer, start_server
from takler.server.checkpoint import CheckpointManager, CheckpointRestoreError
from takler.serialization.checkpoint import restore_checkpoint
from tests.integration.conftest import free_port


def saved_tree(path):
    origin = Bunch()
    flow = origin.add_flow("shared")
    task = flow.add_task("restored")
    task.add_meter("value", 0, 10)
    flow.begin()
    manager = CheckpointManager(origin, checkpoint_file=path)
    assert manager.write_checkpoint()
    task.set_meter("value", 7)
    assert manager.write_checkpoint()


def new_server(path):
    server = TaklerServer(host="127.0.0.1", port=free_port(), checkpoint_file=path)
    server.scheduler.interval_main_loop = 0.005
    return server


@pytest.mark.parametrize("preload", [False, True])
@pytest.mark.parametrize("source", ["fresh", "primary", "backup", "corrupt"])
def test_first_pass_and_original_handles(monkeypatch, tmp_path, source, preload):
    monkeypatch.setenv("TAKLER_CORE_BACKEND", "rust")
    path = tmp_path / "main"
    if source != "fresh":
        saved_tree(path)

    async def scenario():
        server = new_server(path)
        scheduler = server.scheduler
        bunch = server.bunch
        tree = bunch._native_tree
        if preload:
            flow = bunch.add_flow("shared")
            local = flow.add_task("local")
            extra = bunch.add_flow("other")
            extra.add_task("job")
            flow.begin()
            old = local._native_ref
        if source in ("backup", "corrupt"):
            path.unlink()
            path.write_bytes(b"bad")
        if source == "corrupt":
            server.checkpoint_manager.backup_file.write_bytes(b"bad")
            start = AsyncMock()
            monkeypatch.setattr(scheduler, "start", start)
            with pytest.raises(CheckpointRestoreError):
                await server.start()
            start.assert_not_awaited()
            assert bunch._native_tree is tree
            if preload:
                assert old.resolve() is local and local.try_no == 0
            else:
                assert not bunch.flows
            await server.stop()
            assert path.read_bytes() == b"bad"
            return
        running = await start_server(server)
        try:
            await asyncio.sleep(0.06)
            if source == "fresh":
                assert not scheduler.restore_summary
                if preload:
                    assert local.try_no == 1 and old.resolve() is local
                    assert bunch.find_flow("other") is extra
                else:
                    assert bunch.get_node_status() is NodeStatus.unknown
            else:
                assert scheduler.restore_summary["source"] == source
                assert bunch.server_state.halt_causes == [HaltCause.recovery]
                restored = bunch.find_node("/shared/restored")
                assert restored._native_ref.tree is tree
                assert (
                    not restored.try_no
                    and restored.state.node_status is NodeStatus.queued
                )
                assert restored.find_meter("value").value == (
                    7 if source == "primary" else 0
                )
                assert list(bunch.flows) == ["shared"]
                if preload:
                    assert flow.bunch is None and extra.bunch is None
                    with pytest.raises(RuntimeError, match="detached"):
                        old.resolve()
                    local.suspend()
                    assert not restored.state.suspended
            published = scheduler.version_store.pin_summary()
            _, private, _ = server.checkpoint_manager._pin_fixed_for_write()
            assert private is published
            assert (
                published.native.revision
                == published.state_version
                == scheduler.query_changes.revision
            )
        finally:
            await server.stop()
            await running
        assert server.shutdown_checkpoint_ok and tree.closed
        assert list(restore_checkpoint(path.read_bytes()).flows) == list(bunch.flows)

    asyncio.run(asyncio.wait_for(scenario(), timeout=7))


def test_direct_restore_replaces_read_and_save_roots_without_start(
    monkeypatch, tmp_path
):
    monkeypatch.setenv("TAKLER_CORE_BACKEND", "rust")
    path = tmp_path / "main"
    saved_tree(path)
    server = new_server(path)
    server.bunch.add_flow("removed")
    store = server.scheduler.version_store
    original = store.pin()
    assert "/removed" in original.index
    assert server.checkpoint_manager.restore()
    current = store.pin_summary()
    assert set(current.index) == {"/", "/shared", "/shared/restored"}
    assert server.checkpoint_manager._pin_fixed_for_write()[1] is current
    assert current.native.revision == server.scheduler.query_changes.revision
    assert "/removed" in original.index
