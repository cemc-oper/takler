"""All exits use a single final save after both listeners have stopped."""

import asyncio
from unittest.mock import AsyncMock

import pytest

from takler.core import NodeStatus
from takler.serialization.checkpoint import restore_checkpoint
from takler.server import TaklerServer, run_server_until_complete, start_server
from takler.server.checkpoint import CheckpointRestoreError
from takler.server.connect_config import Address, ConnectConfig, HttpSettings, Server
from tests.integration.conftest import free_ports


def local_server(directory):
    grpc, http = free_ports(2)
    config = ConnectConfig(
        server=Server(
            address=Address(hostname="127.0.0.1", ip="127.0.0.1", port=str(grpc)),
            http=HttpSettings(host="127.0.0.1", port=str(http)),
        )
    )
    server = TaklerServer(
        host="127.0.0.1",
        port=grpc,
        connect_config=config,
        checkpoint_file=directory / "server.check",
        checkpoint_interval=60,
    )
    server.scheduler.interval_main_loop = 0.005
    return server


def assert_closed(server, tree):
    assert not server._network_tasks and server.scheduler._idle.is_set()
    assert not any(
        t.get_name().startswith("takler.server") for t in asyncio.all_tasks()
    )
    assert tree.closed and not tree.components and tree.core is None
    assert server.bunch._service_stopping
    assert server.checkpoint_manager._snapshot_task is None
    assert server.shutdown_checkpoint_ok


@pytest.mark.parametrize("reason", ["stop", "concurrent", "fatal", "cancel", "no_loop"])
def test_shutdown_after_listening_once(tmp_path, monkeypatch, reason):
    monkeypatch.setenv("TAKLER_CORE_BACKEND", "rust")

    async def scenario():
        server = local_server(tmp_path)
        tree = server.bunch._native_tree
        flow = server.bunch.add_flow("local")
        job = flow.add_task("task")
        save = server.checkpoint_manager.stop

        async def record_final():
            assert asyncio.get_running_loop() is loop
            assert server.scheduler._idle.is_set() and not server._network_tasks
            assert not tree.closed and job._native_ref.tree is tree
            return await save()

        loop = asyncio.get_running_loop()
        final = AsyncMock(side_effect=record_final)
        monkeypatch.setattr(server.checkpoint_manager, "stop", final)
        if reason == "no_loop":
            await server.start()
        else:
            running = await start_server(server)
            assert running.get_loop() is loop
        if reason == "concurrent":
            await asyncio.gather(server.stop(), server.stop())
        elif reason == "fatal":
            server._trigger_fatal_shutdown()
        elif reason == "cancel":
            running.cancel()
            with pytest.raises(asyncio.CancelledError):
                await running
        else:
            await server.stop()
        if reason not in ("cancel", "no_loop"):
            await running
        await server.stop()
        final.assert_awaited_once()
        assert_closed(server, tree)
        assert "_native_ref" not in vars(job)
        restored = restore_checkpoint((tmp_path / "server.check").read_bytes())
        assert (
            restored.find_node("/local/task").state.node_status
            is job.state.node_status
            is NodeStatus.unknown
        )

    asyncio.run(asyncio.wait_for(scenario(), timeout=8))


@pytest.mark.parametrize("reason", ["fatal", "cancel"])
def test_run_until_complete_does_not_leave_waiter_on_empty_tree(
    tmp_path, monkeypatch, reason
):
    monkeypatch.setenv("TAKLER_CORE_BACKEND", "rust")

    async def scenario():
        server = local_server(tmp_path)
        tree = server.bunch._native_tree
        helper = asyncio.create_task(
            run_server_until_complete(server, check_interval=20)
        )
        while not server._network_tasks:
            await asyncio.sleep(0.001)
        if reason == "cancel":
            helper.cancel()
            with pytest.raises(asyncio.CancelledError):
                await helper
        else:
            server._trigger_fatal_shutdown()
            await helper
        assert_closed(server, tree)

    asyncio.run(asyncio.wait_for(scenario(), timeout=8))


def test_partial_start_unwinds_listener_and_never_overwrites_recovery(
    tmp_path, monkeypatch
):
    monkeypatch.setenv("TAKLER_CORE_BACKEND", "rust")

    async def scenario():
        server = local_server(tmp_path)
        tree = server.bunch._native_tree
        stopped = AsyncMock(wraps=server.grpc_transport.stop)
        monkeypatch.setattr(server.grpc_transport, "stop", stopped)
        monkeypatch.setattr(
            server.http_transport, "start", AsyncMock(side_effect=OSError("bind"))
        )
        with pytest.raises(OSError, match="bind"):
            await server.start()
        await server.stop()
        stopped.assert_awaited_once()
        assert tree.closed and not (tmp_path / "server.check").exists()
        assert server.checkpoint_manager._snapshot_task is None

    asyncio.run(asyncio.wait_for(scenario(), timeout=5))


def test_stop_after_failed_recovery_never_publishes_an_empty_tree(
    tmp_path, monkeypatch
):
    monkeypatch.setenv("TAKLER_CORE_BACKEND", "rust")

    async def scenario():
        server = local_server(tmp_path)
        main = server.checkpoint_manager.checkpoint_file
        backup = server.checkpoint_manager.backup_file
        main.write_bytes(b"{")
        backup.write_bytes(b"bad")
        with pytest.raises(CheckpointRestoreError, match="checkpoint"):
            await server.start()
        await server.stop()
        assert (main.read_bytes(), backup.read_bytes()) == (b"{", b"bad")

    asyncio.run(scenario())
