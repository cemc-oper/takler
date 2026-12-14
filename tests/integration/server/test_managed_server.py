"""Use a real loopback port assigned by gRPC in the caller's event loop."""

import asyncio
import json
import socket

import pytest

from takler.client.service_client import TaklerServiceClient
from takler.core.parameter import TAKLER_PORT
from takler.server import TaklerServer


def local_server(path):
    return TaklerServer(
        host="127.0.0.1",
        bind_host="127.0.0.1",
        port=0,
        scheduler_interval=0.02,
        checkpoint_file=path,
    )


def assert_closed(server):
    assert server.shutdown_checkpoint_ok
    assert not server._network_tasks and server.scheduler._idle.is_set()
    assert server._context_task is None
    assert not any(
        t.get_name().startswith("takler.server") for t in asyncio.all_tasks()
    )
    with socket.socket() as sock:
        sock.settimeout(1)
        assert sock.connect_ex(("127.0.0.1", server.port)) != 0


def snapshot(port):
    client = TaklerServiceClient(
        host="127.0.0.1", port=port, retry_window=0, single_timeout=3
    )
    client.start()
    try:
        return client.query_client.read_snapshot()
    finally:
        client.close_channel()


def test_one_script_and_an_existing_loop_share_the_bound_port(tmp_path):
    path = tmp_path / "local.check"
    server = local_server(path)
    assert server.port == 0 and server.scheduler.interval_main_loop == 0.02
    job = server.add_flow("demo").add_task("first")

    async def scenario():
        async with server as live:
            assert live is server and 0 < live.port <= 65535
            assert job.find_parent_parameter(TAKLER_PORT).value == str(live.port)
            assert live.grpc_transport.listen_address == f"127.0.0.1:{live.port}"
            with pytest.raises(RuntimeError, match="already started"):
                await live.start()
            with pytest.raises(RuntimeError, match="already started"):
                async with live:
                    pytest.fail("nested start succeeded")
            view = await asyncio.to_thread(snapshot, live.port)
            assert view.ordered_paths == ("/", "/demo", "/demo/first")
        assert_closed(server)
        await server.stop()
        with pytest.raises(RuntimeError, match="already stopped"):
            await server.start()
        assert json.loads(path.read_bytes())["source_address"]["port"] == str(
            server.port
        )

        async with local_server(path) as restored:
            assert restored.scheduler.restore_summary["source"] == "primary"
            assert restored.bunch.server_config.port == str(restored.port)
            assert (
                await asyncio.to_thread(snapshot, restored.port)
            ).ordered_paths == view.ordered_paths
        assert_closed(restored)

    asyncio.run(asyncio.wait_for(scenario(), 10))


@pytest.mark.parametrize("mode", ["error", "cancel", "stop"])
def test_context_exit_waits_for_the_listener_and_final_save(tmp_path, mode):
    path = tmp_path / "shutdown.check"

    async def scenario():
        server = local_server(path)
        ready = asyncio.Event()

        async def work():
            async with server:
                ready.set()
                if mode == "error":
                    raise LookupError("body failed")
                if mode == "stop":
                    await asyncio.gather(server.stop(), server.stop())
                    return
                await asyncio.Event().wait()

        running = asyncio.create_task(work())
        await ready.wait()
        if mode == "cancel":
            running.cancel()
            with pytest.raises(asyncio.CancelledError):
                await running
        elif mode == "error":
            with pytest.raises(LookupError, match="body failed"):
                await running
        else:
            await running
        assert_closed(server)
        assert path.is_file() and not path.with_suffix(".check.b").exists()

    asyncio.run(asyncio.wait_for(scenario(), 10))
