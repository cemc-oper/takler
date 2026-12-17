"""Exercise the writer through live transports with a ten-minute fallback."""

import asyncio
from contextlib import asynccontextmanager
from unittest.mock import Mock

import pytest

from takler._native.timing import ScheduleTiming
from takler.core import Bunch, Flow, NodeStatus
from takler.protocol import commands as cmd
from takler.serialization import export_definition
from takler.server.handlers import CommandHandlers
from takler.server.scheduler import Scheduler


async def eventually(predicate):
    async with asyncio.timeout(2):
        while not predicate():
            await asyncio.sleep(0.002)


@asynccontextmanager
async def running(bunch):
    scheduler = Scheduler(bunch, interval_main_loop=600)
    scheduler._event_driven = True
    timing = scheduler.core_backend.tree.timing = ScheduleTiming()
    loop = asyncio.create_task(scheduler.run())
    try:
        await asyncio.sleep(0)
        yield scheduler, timing
    finally:
        await scheduler.stop()
        await loop
        scheduler.query_service.close()


@pytest.mark.integration
@pytest.mark.parametrize("transport", ["grpc", "http"])
def test_partial_force_survives_client_disconnect(transport):
    async def scenario():
        bunch = Bunch()
        flow = bunch.add_flow("f")
        source = flow.add_task("s")
        source.add_event("ok")
        target = flow.add_task("t")
        target.add_trigger("./s:ok == set")
        flow.begin()
        audit = Mock()
        async with running(bunch) as (scheduler, timing):
            paths = ["/f/s:ok", "/f/missing:ok"]
            options = dict(
                scheduler=scheduler, host="127.0.0.1", port=0, audit_logger=audit
            )
            if transport == "grpc":
                import grpc
                from takler.server.grpc_transport import GrpcTransport
                from takler.server.protocol import takler_pb2 as pb
                from takler.server.protocol.takler_pb2_grpc import TaklerServerStub

                adapter = GrpcTransport(**options)
            else:
                httpx = pytest.importorskip("httpx")
                pytest.importorskip("fastapi")
                from takler.server.http_transport import HttpTransport, API_PREFIX
                from takler.protocol.envelope import Envelope

                adapter = HttpTransport(**options)
            await adapter.start()
            listener = asyncio.create_task(adapter.run())
            try:
                if transport == "grpc":
                    async with grpc.aio.insecure_channel(
                        f"127.0.0.1:{adapter.port}"
                    ) as channel:
                        reply = await TaklerServerStub(channel).RunCommandForce(
                            pb.ForceCommand(path=paths, state=pb.ForceCommand.set),
                            timeout=2,
                        )
                else:
                    port = adapter._server.servers[0].sockets[0].getsockname()[1]
                    async with httpx.AsyncClient(
                        base_url=f"http://127.0.0.1:{port}", trust_env=False
                    ) as client:
                        res = await client.post(
                            f"{API_PREFIX}/commands/force",
                            json=Envelope.for_request(
                                cmd.Command.FORCE,
                                cmd.ForceCommand(paths=paths, state="set"),
                            ).model_dump(mode="json"),
                        )
                        reply = Envelope.model_validate(res.json()).parse_response()
                assert reply.flag == 16
                assert [r.target for r in reply.results] == paths
                assert not reply.results[0].flag and reply.results[1].flag
                audit.record.assert_called_once()
                await eventually(lambda: target.try_no)
                assert target.try_no == 1 and timing.counts["tick"] == 1
            finally:
                await adapter.stop()
                await asyncio.wait_for(listener, 5)

    asyncio.run(scenario())


def test_load_begin_controls_and_replacement_notify_the_actual_tree():
    async def scenario():
        bunch = Bunch()
        async with running(bunch) as (scheduler, timing):
            handlers = CommandHandlers(scheduler)

            async def send(command, **kwargs):
                reply = await handlers.handle(
                    command, cmd.REQUEST_TYPE_BY_COMMAND[command](**kwargs)
                )
                assert reply.flag == 0, reply

            C = cmd.Command
            definition = Flow("f")
            definition.add_task("s").add_event("blocked")
            definition.add_task("t").add_trigger("./s:blocked == set")
            await send(
                C.LOAD,
                flow_bytes=export_definition(definition).model_dump_json().encode(),
            )
            source = bunch.find_node("/f/s")
            target = bunch.find_node("/f/t")
            await asyncio.sleep(0.06)
            assert not source.try_no and not source.get_flow().begun
            await send(C.BEGIN, flow_name="f")
            await eventually(lambda: source.try_no)
            await send(C.SUSPEND, node_paths=["/f/t"])
            await send(C.FREE_DEP, paths=["/f/t"])
            await asyncio.sleep(0.06)
            assert not target.try_no
            await send(C.RESUME, node_paths=["/f/t"])
            await eventually(lambda: target.try_no)
            old = target.attempt_id
            await send(C.REQUEUE, node_paths=["/f/t"])
            assert not target.try_no
            await send(C.RUN, node_paths=["/f/t"])
            assert target.try_no == 1 and target.attempt_id != old
            await send(C.ABORT, node_path="/f/t", attempt_id=target.attempt_id)
            assert target.state.node_status is NodeStatus.aborted
            await send(C.COMPLETE, node_path="/f/s", attempt_id=source.attempt_id)
            await asyncio.sleep(0.08)
            count = timing.counts["notified"]
            stale = await handlers.handle(
                C.COMPLETE, cmd.CompleteCommand(node_path="/f/t", attempt_id=old)
            )
            assert stale.flag and timing.counts["notified"] == count
            replacement = Flow("f")
            replacement.add_task("new")
            await send(
                C.REPLACE,
                target_path="/f",
                flow_bytes=export_definition(replacement).model_dump_json().encode(),
            )
            await eventually(lambda: bunch.find_node("/f/new").try_no)
            assert target.state.node_status is NodeStatus.aborted

    asyncio.run(scenario())


def test_accepted_child_reports_and_service_resume_wake_eligible_tasks():
    async def scenario():
        bunch = Bunch()
        flow = bunch.add_flow("f")
        source = flow.add_task("s")
        flow.add_event("ok")
        flow.add_meter("step", 0, 3)
        conditions = ["./s == active", "/f:ok == set", "/f:step >= 1", "./s == aborted"]
        targets = [flow.add_task(f"t{i}") for i in range(len(conditions))]
        for target, expr in zip(targets, conditions):
            target.add_trigger(expr)
        flow.begin()
        async with running(bunch) as (scheduler, timing):
            handlers = CommandHandlers(scheduler)
            await eventually(lambda: source.try_no)
            child = dict(node_path=source.node_path, attempt_id=source.attempt_id)
            owned = dict(
                node_path="/f",
                source_task_path=source.node_path,
                attempt_id=source.attempt_id,
            )
            C = cmd.Command
            reports = [
                (C.INIT, cmd.InitCommand(**child, task_id="local")),
                (C.EVENT, cmd.EventCommand(**owned, event_name="ok")),
                (C.METER, cmd.MeterCommand(**owned, meter_name="step", meter_value=1)),
                (C.ABORT, cmd.AbortCommand(**child)),
            ]
            for i, (name, report) in enumerate(reports):
                if i == 3:
                    assert not (
                        await handlers.handle(C.SERVER_HALT, cmd.ServerHaltCommand())
                    ).flag
                assert not (await handlers.handle(name, report)).flag
                if i == 3:
                    await asyncio.sleep(0.05)
                    assert not targets[i].try_no
                    assert not (
                        await handlers.handle(
                            C.SERVER_RESUME, cmd.ServerResumeCommand()
                        )
                    ).flag
                await eventually(lambda: targets[i].try_no)
                assert all(t.try_no == int(k <= i) for k, t in enumerate(targets))
            assert timing.counts["tick"] == 2

    asyncio.run(scenario())
