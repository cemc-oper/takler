"""One Python service supports an in-process definition and a later Load."""

import asyncio
import os

import pytest

from native.tests.python.test_entrypoints import command, until, write_flow
from native.tests.python.test_lifecycle import assert_closed, local_server
from takler.client.service_client import TaklerServiceClient
from takler.core import Flow, NodeStatus, Task
from takler.exceptions import FlowStateError
from takler.server import run_server_until_complete


@pytest.mark.parametrize("preload", [True, False], ids=["attached", "empty"])
@pytest.mark.parametrize("until_complete", [True, False], ids=["finish", "stay"])
def test_one_service_api(preload, until_complete, tmp_path, monkeypatch):
    starts = []
    original = Task.do_run

    def observe(job):
        starts.append((os.getpid(), job))
        return original(job)

    monkeypatch.setattr(Task, "do_run", observe)

    async def scenario():
        server = local_server(tmp_path)
        tree = server.bunch._native_tree
        server.grpc_transport.host = "127.0.0.1"
        flow = Flow("example")
        job = flow.add_task("job")
        if preload:
            assert server.add_flow(flow) is flow
            assert not flow.begun
            flow.begin()
        client = TaklerServiceClient(
            host="127.0.0.1", port=server.grpc_transport.port, retry_window=0
        )
        serving = asyncio.create_task(server.serve(until_complete=until_complete))
        try:
            await until(lambda: server.checkpoint_manager._snapshot_task is not None)
            await asyncio.to_thread(client.start)
            if not preload:
                assert not serving.done() and not server.bunch.flows
                await command(client.run_command_load, write_flow(flow, tmp_path))
                loaded = server.bunch.find_flow("example")
                assert not loaded.begun and not starts
                job = loaded.children[0]
                await command(client.run_command_begin, "example")
            await until(lambda: job.state.node_status is NodeStatus.submitted)
            assert server.bunch._native_tree is tree
            assert len(starts) == 1 and starts[0][0] == os.getpid()
            assert starts[0][1] is job
            view = await asyncio.to_thread(client.query_client.read_snapshot)
            assert view.get("/example/job").attempt_id == job.attempt_id
            await command(
                client.run_command_init, job.node_path, "local", job.attempt_id
            )
            await command(client.run_command_complete, job.node_path, job.attempt_id)
            if until_complete:
                await asyncio.wait_for(serving, 3)
            else:
                assert not serving.done()
                await server.stop()
        finally:
            await asyncio.to_thread(client.close_channel)
            if not serving.done():
                await server.stop()
            await serving
        assert_closed(server, tree)
        assert job.state.node_status is NodeStatus.complete
        assert (tmp_path / "server.check").exists()
        with pytest.raises(FlowStateError, match="stopped"):
            server.add_flow("late")

    asyncio.run(asyncio.wait_for(scenario(), 10))


def test_attach_by_name_never_replaces_a_live_object(tmp_path):
    server = local_server(tmp_path)
    flow = server.add_flow("first")
    job = flow.add_task("child")
    assert server.bunch.find_flow("first") is flow
    assert server.bunch.find_node("/first/child") is job
    with pytest.raises(TypeError, match="expects a Flow"):
        server.add_flow(job)
    for duplicate in ["first", Flow("first")]:
        with pytest.raises(FlowStateError, match="Replace") as caught:
            server.add_flow(duplicate)
        assert caught.value.flow_name == "first"
        assert server.bunch.find_flow("first") is flow
        assert server.bunch.find_node("/first/child") is job
    assert not flow.begun and job.try_no == 0


@pytest.mark.parametrize("legacy", [False, True])
def test_completion_read_error_propagates_after_shutdown(tmp_path, monkeypatch, legacy):
    async def scenario():
        server = local_server(tmp_path)
        tree = server.bunch._native_tree
        server.grpc_transport.host = "127.0.0.1"

        def broken():
            raise LookupError("completion unavailable")

        monkeypatch.setattr(server.bunch, "get_node_status", broken)
        with pytest.raises(LookupError, match="completion unavailable"):
            if legacy:
                await run_server_until_complete(server)
            else:
                await server.serve(until_complete=True)
        assert_closed(server, tree)

    asyncio.run(asyncio.wait_for(scenario(), 8))
