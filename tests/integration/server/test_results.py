"""Exercise the result reader over authenticated loopback and legacy server lifetimes."""

import asyncio
from dataclasses import replace
from threading import Event

import pytest

from takler.client.results import ResultTarget, wait_for_result
from takler.core import NodeStatus
from takler.protocol.commands import ReplaceCommand
from takler.serialization import export_definition
from tests.integration.server.test_managed_server import assert_closed, local_server
from tests.integration.server.test_monitor_client import endpoint, wait_for

pytestmark = pytest.mark.integration


@pytest.mark.parametrize("kind", ["grpc", "http"])
@pytest.mark.parametrize(
    "outcome", ["success", "denied", "attempt_changed", "definition_changed"]
)
def test_active_wait_has_no_authority_over_lifecycle(tmp_path, kind, outcome):
    async def run():
        async with endpoint(tmp_path, kind) as (server, flow, client, store, key):
            flow.begin()
            task = flow.children[1]
            if outcome != "definition_changed":
                task.run()
                task.init("first")
            server.version_store.flush()
            target = ResultTarget(
                "/f", flow.definition_generation, exits=(task.node_path,)
            )
            first = task.attempt_id
            ready = Event()
            observed = asyncio.create_task(
                asyncio.to_thread(
                    wait_for_result,
                    client,
                    target,
                    timeout=5,
                    interval=0.04,
                    on_progress=lambda sample: ready.set(),
                )
            )
            await wait_for(ready.is_set)
            assert not observed.done()
            if outcome == "denied":
                store.write_text("rotated-key\n")
            elif outcome == "definition_changed":
                server.run_command_replace(
                    ReplaceCommand(
                        target_path="/f",
                        flow_bytes=export_definition(flow).model_dump_json().encode(),
                    )
                )
                assert (
                    server.bunch.flows["f"].definition_generation
                    != target.definition_generation
                )
            else:
                if outcome == "attempt_changed":
                    task.run()
                    task.init("second")
                    assert task.attempt_id != first
                task.complete()
            server.version_store.flush()
            outcome_record = await observed
            assert outcome_record.status == outcome
            if outcome == "denied":
                assert outcome_record.last is None and task.attempt_id == first
                assert task.state.node_status == NodeStatus.active
            else:
                assert outcome_record.last.tasks[0].attempt_id == first
                assert not server.query_service.monitors.readers
                assert await asyncio.to_thread(client.ping) is not None
            if outcome == "attempt_changed":
                new = replace(target, attempts={task.node_path: task.attempt_id})
                assert (
                    await asyncio.to_thread(wait_for_result, client, new, timeout=3)
                ).status == "success"
            assert not server.should_stop

    asyncio.run(run())


@pytest.mark.parametrize("mode", ["until_complete", "legacy", "resident"])
def test_existing_server_modes_keep_their_exit_contract(tmp_path, mode, monkeypatch):
    import takler.server as server_api

    async def run():
        server = local_server(tmp_path / "managed.check")
        flow = server.add_flow("example")
        task = flow.add_task("observe")
        flow.begin()
        grace = []

        async def record_grace(instance, seconds):
            grace.append(seconds)
            await instance.stop()

        monkeypatch.setattr(server_api, "stop_server", record_grace)
        if mode == "legacy":
            pending = server_api.run_server_until_complete(server, check_interval=0.02)
        else:
            pending = server.serve(until_complete=mode == "until_complete")
        serving = asyncio.create_task(pending)
        try:
            await wait_for(lambda: task.state.node_status == NodeStatus.submitted)
            task.init("child")
            task.abort("controlled")
            assert not serving.done()
            task.run()
            task.init("again")
            task.complete()
            if mode == "resident":
                await asyncio.sleep(0.3)
                assert not serving.done()
                await server.stop()
            await asyncio.wait_for(serving, 5)
            assert grace == ([10] if mode == "legacy" else [])
            assert_closed(server)
        finally:
            if not serving.done():
                await server.stop()
                await serving

    asyncio.run(run())
