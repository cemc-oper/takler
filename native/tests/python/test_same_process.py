"""Run the getting-started Python file without starting a separate scheduler."""

import asyncio
import os
from pathlib import Path
import runpy
import shutil
import threading

import pytest
import takler

from takler.client.service_client import TaklerServiceClient
from takler.core import NodeStatus
from takler.serialization.checkpoint import restore_checkpoint
from takler.server import TaklerServer, run_server_until_complete, start_server
from tests.integration.conftest import free_port


def local_flow(directory):
    client = os.environ.get("TAKLER_CLIENT_BIN") or shutil.which("takler_client")
    if not client:
        pytest.skip("set TAKLER_CLIENT_BIN to the local Go CLI")
    directory.joinpath("bin").mkdir()
    directory.joinpath("bin/takler_client").symlink_to(
        Path(client).resolve(strict=True)
    )
    here = Path(__file__).resolve().parents[3] / "doc/examples/getting_started"
    example = directory / "step3_start_server.py"
    shutil.copyfile(here / example.name, example)
    directory.joinpath("test").mkdir()
    for name in ("task1", "head", "tail"):
        shutil.copyfile(
            here / "test" / (name + ".takler"), directory / "test" / (name + ".takler")
        )
    api = runpy.run_path(str(example))
    return api["create_flow"](), api["run_takler"]


def begin(port):
    client = TaklerServiceClient(
        host="127.0.0.1", port=port, single_timeout=3, retry_window=3
    )
    client.start()
    try:
        assert client.run_command_begin("test").flag == 0
    finally:
        client.close_channel()


@pytest.mark.parametrize("mode", ["manual", "client", "until_complete"])
def test_original_example_same_process(monkeypatch, tmp_path, mode):
    reference = bool(os.environ.get("TAKLER_TEST_REFERENCE"))
    backend = "python" if reference else os.environ.get("TAKLER_CORE_BACKEND", "rust")
    monkeypatch.setenv("HOME", str(tmp_path))
    flow, run_takler = local_flow(tmp_path)
    task = flow.find_node("/test/t1")
    original = task.do_run
    starts = []
    main = os.getpid(), threading.get_ident()

    def observe():
        starts.append((os.getpid(), threading.get_ident()))
        return original()

    monkeypatch.setattr(task, "do_run", observe)

    async def scenario():
        port = free_port()
        server = TaklerServer(
            host="127.0.0.1", port=port, checkpoint_file=tmp_path / "local.check"
        )
        server.scheduler.interval_main_loop = 0.01
        server.grpc_transport.host = "127.0.0.1"
        if not reference:
            assert server.scheduler.core_backend.name == backend

        def forbidden(*args, **kwargs):
            pytest.fail("a local definition must never be loaded over RPC")

        monkeypatch.setattr(server.scheduler, "run_command_load", forbidden)
        assert server.bunch.add_flow(flow) is flow
        if backend == "rust":
            assert task._native_ref.tree is server.scheduler.core_backend.tree
        task.suspend()
        assert server.bunch.find_node(task.node_path).state.suspended
        task.resume()
        assert not server.bunch.find_node(task.node_path).state.suspended
        if mode != "client":
            flow.begin()
        print("local example", mode, os.getpid(), takler.__file__, backend, tmp_path)
        if mode == "until_complete":
            await run_server_until_complete(server, check_interval=0.01)
        else:
            running = asyncio.create_task(run_takler(server))
            try:
                while server.checkpoint_manager._snapshot_task is None:
                    if running.done():
                        await running
                    await asyncio.sleep(0.005)
                if mode == "client":
                    await asyncio.sleep(0.06)
                    assert not flow.begun and task.try_no == 0 and not starts
                    await asyncio.to_thread(begin, port)
                while task.state.node_status is not NodeStatus.complete:
                    assert task.state.node_status is not NodeStatus.aborted
                    await asyncio.sleep(0.01)
                assert server.bunch.find_flow("test") is flow
                assert server.bunch.find_node("/test/t1") is task
            finally:
                await server.stop()
                await running
        assert starts == [main] and task.try_no == 1
        assert flow.state.node_status is task.state.node_status is NodeStatus.complete
        checkpoint = tmp_path / "local.check"
        assert isinstance(flow.find_parameter("TAKLER_HOME").value, Path)
        if reference:
            # The pinned release rejected a Path from its own getting-started
            # example. Check the scheduling outcome independently of this bug.
            assert not server.shutdown_checkpoint_ok and not checkpoint.exists()
            return
        assert server.shutdown_checkpoint_ok and checkpoint.is_file()
        restored = restore_checkpoint(checkpoint.read_bytes())
        assert restored.find_node("/test/t1").state.node_status is NodeStatus.complete
        assert restored.find_flow("test").find_parameter("TAKLER_HOME").value == str(
            tmp_path
        )
        # Reuse the listener and checkpoint with a fresh server in the same
        # interpreter. Completed work must survive without a second submission.
        restarted = TaklerServer(
            host="127.0.0.1", port=port, checkpoint_file=checkpoint
        )
        restarted.grpc_transport.host = "127.0.0.1"
        restarted.scheduler.interval_main_loop = 0.01
        monkeypatch.setattr(restarted.scheduler, "run_command_load", forbidden)
        running = await start_server(restarted)
        try:
            assert restarted.scheduler.restore_summary["source"] == "primary"
            recovered = restarted.bunch.find_node(task.node_path)
            assert recovered is not task
            assert recovered.state.node_status is NodeStatus.complete
            await asyncio.sleep(0.04)
            assert recovered.try_no == 1 and starts == [main]
        finally:
            await restarted.stop()
            await running
        assert restarted.shutdown_checkpoint_ok

    asyncio.run(asyncio.wait_for(scenario(), timeout=23))
