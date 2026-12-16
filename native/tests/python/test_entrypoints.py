"""Compare identical preloaded and client-loaded definitions on real sockets."""

import asyncio
from contextlib import asynccontextmanager
from unittest.mock import Mock
from uuid import uuid4

import pytest

from takler.client.service_client import TaklerServiceClient
from takler.core import Flow, NodeStatus, Task
from takler.exceptions import FlowStateError
from takler.serialization import export_definition
from takler.serialization.checkpoint import restore_checkpoint
from takler.server import TaklerServer, start_server
from takler.server.connect_config import Address, ConnectConfig, HttpSettings, Server
from tests.integration.conftest import free_ports


@asynccontextmanager
async def connected(directory, transport, preloaded=None):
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
    server.scheduler.interval_main_loop = 0.01
    if preloaded is not None:
        assert server.bunch.add_flow(preloaded) is preloaded
    client = TaklerServiceClient(
        host="127.0.0.1",
        port=grpc if transport == "grpc" else http,
        transport_name=transport,
        single_timeout=3,
        retry_window=3,
    )
    running = await start_server(server)
    try:
        await asyncio.to_thread(client.start)
        yield server, client
    finally:
        await asyncio.to_thread(client.close_channel)
        await server.stop()
        await running
        assert server.shutdown_checkpoint_ok


async def command(method, *args, expected=0):
    response = await asyncio.to_thread(method, *args)
    assert response.flag == expected
    return response


async def until(predicate):
    async with asyncio.timeout(4):
        while not predicate():
            await asyncio.sleep(0.005)


def write_flow(flow, directory):
    path = directory / (flow.name + ".json")
    path.write_text(export_definition(flow).model_dump_json())
    return str(path)


@pytest.mark.parametrize("transport", ["grpc", "http"])
def test_preloaded_and_empty_service_have_the_same_trace(
    transport, tmp_path, monkeypatch
):
    starts = []
    original = Task.do_run

    def observe(task):
        starts.append((task.node_path, task.try_no))
        return original(task)

    monkeypatch.setattr(Task, "do_run", observe)

    async def scenario(preload):
        starts.clear()
        directory = tmp_path / ("preloaded" if preload else "empty")
        directory.mkdir()
        flow = Flow("pair")
        flow.add_limit("slots", 1)
        for name in ("first", "next"):
            flow.add_task(name).add_in_limit("slots")
        document = write_flow(flow, directory)
        trace = []
        async with connected(directory, transport, flow if preload else None) as (
            server,
            client,
        ):
            bunch = server.bunch
            owner = server.scheduler.core_backend.tree
            snapshot = client.query_client.read_snapshot
            if not preload:
                assert bunch.get_node_status() is NodeStatus.unknown
                empty = await asyncio.to_thread(snapshot)
                assert empty.ordered_paths == ("/",)
                await asyncio.sleep(0.04)
                assert not starts and not server._stopped
                await command(client.run_command_load, document)
            pair = bunch.find_flow("pair")
            assert (pair is flow) == preload
            assert pair._native_ref.tree is bunch._native_tree is owner
            await asyncio.sleep(0.04)
            assert not pair.begun and not starts
            view = await asyncio.to_thread(snapshot)
            assert view.ordered_paths == ("/", "/pair", "/pair/first", "/pair/next")
            await command(client.run_command_begin, "pair")
            first, second = pair.children
            pool = pair.find_limit("slots")
            await until(lambda: first.state.node_status is NodeStatus.submitted)
            assert second.state.node_status is NodeStatus.queued
            await command(client.run_command_suspend, [second.node_path])
            assert second.state.suspended
            for job in (first, second):
                await until(lambda: job.state.node_status is NodeStatus.submitted)
                view = await asyncio.to_thread(snapshot)
                row = view.get(job.node_path)
                assert row.status == "submitted" and row.attempt_id == job.attempt_id
                assert pool.value == 1 and pool.node_paths == {job.node_path}
                trace.append(
                    (job.node_path, row.status, pool.value, tuple(pool.node_paths))
                )
                await command(
                    client.run_command_init, job.node_path, "worker", row.attempt_id
                )
                assert job.state.node_status is NodeStatus.active
                await command(
                    client.run_command_complete, job.node_path, row.attempt_id
                )
                assert job.state.node_status is NodeStatus.complete
                trace.append((job.node_path, "complete", pool.value))
                if job is first:
                    assert not pool.value and not pool.node_paths
                    assert second.try_no == 0
                    assert (
                        (await asyncio.to_thread(snapshot))
                        .get(second.node_path)
                        .suspended
                    )
                    await command(client.run_command_resume, [second.node_path])
            assert pair.state.node_status is NodeStatus.complete
            assert not pool.value and not pool.node_paths
            assert starts == [("/pair/first", 1), ("/pair/next", 1)]
            assert (await asyncio.to_thread(snapshot)).get("/pair").status == "complete"
            identities = [job.attempt_id for job in pair.children]
            assert len(set(identities)) == 2 and all(identities)

        async with connected(directory, transport) as (restored, reader):
            assert restored.scheduler.core_backend.name == "rust"
            assert restored.scheduler.restore_summary["source"] == "primary"
            recovered = restored.bunch.find_flow("pair")
            assert recovered is not pair
            assert recovered.state.node_status is NodeStatus.complete
            assert [job.attempt_id for job in recovered.children] == identities
            assert [job.try_no for job in recovered.children] == [1, 1]
            slots = recovered.find_limit("slots")
            assert not slots.value and not slots.node_paths
            result = await asyncio.to_thread(reader.query_client.read_snapshot)
            assert result.ordered_paths == view.ordered_paths
            assert all(
                result.get(job.node_path).status == "complete"
                for job in recovered.children
            )
            assert starts == [("/pair/first", 1), ("/pair/next", 1)]
        return trace, list(starts)

    async def compare():
        assert await scenario(True) == await scenario(False)

    asyncio.run(asyncio.wait_for(compare(), timeout=20))


@pytest.mark.parametrize("transport", ["grpc", "http"])
def test_shared_token_serializes_local_and_remote_writes(transport, tmp_path):
    local = Flow("local")
    pool = local.add_limit("slots", 1)
    first = local.add_task("owner")
    first.add_in_limit("slots")
    remote = Flow("remote")
    consumer = remote.add_task("consumer")
    consumer.add_meter("progress", 0, 100)
    consumer.add_in_limit("slots", "/local")
    document = write_flow(remote, tmp_path)

    async def scenario():
        async with connected(tmp_path, transport, local) as (server, client):
            bunch = server.bunch
            local.begin()
            await until(lambda: first.state.node_status is NodeStatus.submitted)
            await command(client.run_command_load, document)
            other = bunch.find_node("/remote/consumer")
            assert (
                first._native_ref.tree is other._native_ref.tree is bunch._native_tree
            )
            await command(client.run_command_begin, "remote")
            other.suspend()
            await asyncio.sleep(0.05)
            assert not other.try_no and pool.node_paths == {first.node_path}
            snapshot = client.query_client.read_snapshot
            assert (await asyncio.to_thread(snapshot)).get(other.node_path).suspended
            await command(client.run_command_resume, [other.node_path])
            assert not other.state.suspended
            await asyncio.sleep(0.04)
            assert not other.try_no and pool.value == 1
            before = first.to_dict()
            await command(
                client.run_command_complete, first.node_path, str(uuid4()), expected=32
            )
            assert first.to_dict() == before and pool.node_paths == {first.node_path}
            first.init("local-worker")
            first.complete()
            await until(lambda: other.state.node_status is NodeStatus.submitted)
            assert first.try_no == other.try_no == 1
            assert pool.node_paths == {other.node_path} and pool.value == 1
            await command(
                client.run_command_init, other.node_path, "worker", other.attempt_id
            )
            await command(
                client.run_command_meter,
                other.node_path,
                "progress",
                "7",
                other.attempt_id,
            )
            assert other.find_meter("progress").value == 7
            before = other.to_dict()
            await command(
                client.run_command_meter,
                other.node_path,
                "progress",
                "9",
                first.attempt_id,
                first.node_path,
                expected=15,
            )
            assert other.to_dict() == before
            await command(
                client.run_command_complete, other.node_path, other.attempt_id
            )
            assert not pool.value and not pool.node_paths
            assert bunch.get_node_status() is NodeStatus.complete

    asyncio.run(asyncio.wait_for(scenario(), timeout=15))


@pytest.mark.parametrize("preload", [True, False], ids=["attached", "loaded"])
def test_live_leaf_controls_keep_handles_until_replace_and_restore(tmp_path, preload):
    async def exercise():
        source = Flow("f")
        original = source.add_task("t")
        original.add_event("ready")
        document = write_flow(source, tmp_path)
        async with connected(tmp_path, "grpc", source if preload else None) as (
            server,
            client,
        ):
            if not preload:
                await command(client.run_command_load, document)
            flow = server.bunch.find_flow("f")
            task = server.bunch.find_node("/f/t")
            assert (flow is source) is preload and (task is original) is preload
            await command(client.run_command_suspend, ["/f"])
            await command(client.run_command_begin, "f")
            assert task.state.node_status is NodeStatus.queued and flow.begun
            event = task.find_event("ready")
            owner = task._native_ref

            async def visible():
                snapshot = await asyncio.to_thread(client.query_client.read_snapshot)
                detail = await asyncio.to_thread(
                    client.query_client.read_detail, snapshot, "/f/t", ["runtime"]
                )
                return detail.groups.runtime.events[0]["value"]

            event.value = True
            assert await visible()
            reply = await command(client.run_command_requeue, ["/f/t", "/f/t"])
            assert [r.effect for r in reply.results] == ["applied", "none"]
            assert not event.value and not await visible()
            await command(client.run_command_force, ["/f/t:ready"], "set", False)
            assert event.value and await visible()
            assert owner.resolve() is task and task.find_event("ready") is event
            await command(client.run_command_replace, "/f", document)
            current = server.bunch.find_node("/f/t")
            assert current is not task and current.get_flow() is not flow
            with pytest.raises(RuntimeError, match="detached"):
                owner.resolve()
            current.set_event("ready", True)
            event.value = False
            assert await visible()
            saved_owner = current._native_ref

        with pytest.raises(RuntimeError, match="detached"):
            saved_owner.resolve()
        restored = restore_checkpoint((tmp_path / "server.check").read_bytes())
        restored_task = restored.find_node("/f/t")
        assert restored_task is not current
        current.set_event("ready", False)
        assert restored_task.find_event("ready").value

    asyncio.run(asyncio.wait_for(exercise(), 15))


@pytest.mark.parametrize("transport", ["grpc", "http"])
def test_control_receipts_match_audit_and_client_over_real_sockets(
    tmp_path, monkeypatch, transport
):
    async def exercise():
        flow = Flow("f")
        target = flow.add_task("target")
        target.add_event("ready")
        broken = flow.add_task("broken")
        async with connected(tmp_path, transport, flow) as (server, client):
            await command(client.run_command_suspend, ["/f"])
            await command(client.run_command_begin, "f")
            audit = Mock(wraps=server.audit_logger.record)
            monkeypatch.setattr(server.audit_logger, "record", audit)
            path = target.node_path + ":ready"
            forced = await command(client.run_command_force, [path, path], "set", False)
            assert [item.effect for item in forced.results] == ["applied", "none"]
            calls = []

            def interrupt():
                calls.append("reset")
                target.suspend()
                raise FlowStateError("private extension text")

            monkeypatch.setattr(broken, "requeue", interrupt)
            targets = [broken.node_path, "/missing", target.node_path, target.node_path]
            result = await command(client.run_command_requeue, targets, expected=16)
            assert [r.target for r in result.results] == targets
            assert [(r.flag, r.effect) for r in result.results] == [
                (14, "partial"),
                (10, "none"),
                (0, "applied"),
                (0, "none"),
            ]
            assert calls == ["reset"] and not target.events[0].value
            view = await asyncio.to_thread(client.query_client.read_snapshot)
            assert view.get(target.node_path).suspended
            records = [call.args[0] for call in audit.call_args_list]
            assert [r.command for r in records] == ["force", "requeue"]
            for record, response in zip(records, (forced, result), strict=True):
                assert record.error_code == response.flag
                assert record.results == [
                    item.model_dump() for item in response.results
                ]
                assert "private extension text" not in (
                    record.to_json_line() + response.model_dump_json()
                )

    asyncio.run(asyncio.wait_for(exercise(), 15))
