"""Only a complete detached initial registration may become visible."""

import asyncio
from threading import Event, get_ident

import pytest

from takler._native import loading
from takler.core import Bunch, Flow, NodeStatus
from takler.protocol.commands import BeginCommand, Command, LoadCommand, SuspendCommand
from takler.protocol.query_v1 import PageRequest
from takler.serialization import export_definition
from takler.server.handlers import CommandHandlers
from takler.server.scheduler import Scheduler


def definition(trigger="/large/source:step >= 1", count=1):
    flow = Flow("large")
    flow.add_task("source").add_meter("step", 0, 10)
    for i in range(count):
        flow.add_task("t" + str(i)).add_trigger(trigger)
    return LoadCommand(flow_bytes=export_definition(flow).model_dump_json().encode())


@pytest.fixture
def handler(monkeypatch):
    monkeypatch.setenv("TAKLER_CORE_BACKEND", "rust")
    monkeypatch.setattr(loading, "MIN_BACKGROUND_BYTES", 0)
    return CommandHandlers(Scheduler(Bunch()))


@pytest.mark.parametrize("finish", ["publish", "cancel", "interleave", "duplicate"])
def test_detached_work_never_owns_the_live_writer(handler, monkeypatch, finish):
    active, release = Event(), Event()
    loop_thread = get_ident()
    scheduler = handler.scheduler
    original = loading._build
    root = scheduler.bunch
    version = scheduler.version_store.pin()
    registry = root._native_tree

    def wait(*args):
        assert get_ident() != loop_thread
        active.set()
        assert release.wait(timeout=4)
        return original(*args)

    monkeypatch.setattr(loading, "_build", wait)

    async def scenario():
        pending = asyncio.create_task(handler.handle(Command.LOAD, definition()))
        try:
            assert await asyncio.to_thread(active.wait, 3)
            assert not scheduler.query_state_lock.locked()
            assert scheduler.version_store.pin() is version
            assert not root.flows
            if finish == "interleave":
                original_flow = root.add_flow("earlier")
            if finish == "duplicate":
                original_flow = root.add_flow("large")
            if finish == "cancel":
                pending.cancel()
                await asyncio.sleep(0)
        finally:
            release.set()
        if finish == "cancel":
            with pytest.raises(asyncio.CancelledError):
                await pending
            assert not root.flows and scheduler.version_store.pin() is version
            return
        response = await pending
        if finish == "duplicate":
            assert response.flag == 14
            assert root.find_flow("large") is original_flow
            return
        if finish == "interleave":
            assert root.find_flow("earlier") is original_flow
        assert response.flag == 0
        assert registry is root._native_tree
        consumer = root.find_node("/large/t0")
        assert consumer._native_ref.tree is registry and consumer.get_bunch() is root
        assert not consumer.trigger_expression.evaluate()
        current = scheduler.version_store.pin()
        assert current.state_version == scheduler.query_changes.revision
        assert current.native.revision == current.state_version
        assert "/large/t0" in current.index and "/large/t0" not in version.index
        root.find_node("/large/source").set_meter("step", 1)
        assert consumer.trigger_expression.evaluate()
        assert (
            await handler.handle(Command.BEGIN, BeginCommand(flow_name="large"))
        ).flag == 0
        assert consumer.state.node_status is NodeStatus.queued

    asyncio.run(asyncio.wait_for(scenario(), timeout=6))


@pytest.mark.parametrize(
    "trigger", ["invalid ??", "/missing == complete", "/large/source:missing == 1"]
)
def test_native_validation_precedes_registration(handler, trigger):
    version = handler.scheduler.version_store.pin()
    reply = asyncio.run(handler.handle(Command.LOAD, definition(trigger)))
    assert reply.flag == 15
    assert not handler.scheduler.bunch.flows
    assert handler.scheduler.version_store.pin() is version


def test_bulk_commit_allows_fixed_readers_and_serializes_writers(handler):
    async def scenario():
        server = handler.scheduler
        assert (await handler.handle(Command.LOAD, definition(count=650))).flag == 0
        previous = server.version_store.pin()
        begin = asyncio.create_task(
            handler.handle(Command.BEGIN, BeginCommand(flow_name="large"))
        )
        while not server.version_store._assembling:
            assert not begin.done()
            await asyncio.sleep(0)
        suspend = asyncio.create_task(
            handler.handle(Command.SUSPEND, SuspendCommand(node_paths=["/large/t1"]))
        )
        await asyncio.sleep(0)
        assert not suspend.done()
        assert server.query_state_lock.locked()
        assert server.version_store.pin_summary() is previous
        page = await server.query_service.page(
            PageRequest(
                kind="page_request", schema_version=1, depth=0, field_groups=["summary"]
            )
        )
        assert page.base_revision == previous.state_version
        assert (await begin).flag == (await suspend).flag == 0
        assert server.version_store.pin().state_version == previous.state_version + 2
        assert server.bunch.find_node("/large/t1").is_suspended()
        assert not server.query_changes._depth
        server.query_service.close()

    asyncio.run(asyncio.wait_for(scenario(), timeout=8))


def test_builtin_controls_use_native_effects_and_overrides_keep_snapshots(
    handler, monkeypatch
):
    from takler.protocol.commands import ResumeCommand
    from takler.server import batch
    from unittest.mock import Mock

    root = handler.scheduler.bunch
    flow = root.add_flow("job")
    task = flow.add_task("a")
    root._native_tree.flush()
    calls = Mock(wraps=batch._snapshot)
    monkeypatch.setattr(batch, "_snapshot", calls)

    def effect(op, request):
        return op(request).results[0].effect

    scheduler = handler.scheduler
    begin = BeginCommand(flow_name="job")
    assert effect(scheduler.run_command_begin, begin) == "applied"
    assert effect(scheduler.run_command_begin, begin) == "none"
    suspend = SuspendCommand(node_paths=[task.node_path])
    resume = ResumeCommand(node_paths=[task.node_path])
    assert effect(scheduler.run_command_suspend, suspend) == "applied"
    assert effect(scheduler.run_command_suspend, suspend) == "none"
    assert effect(scheduler.run_command_resume, resume) == "applied"
    calls.assert_not_called()
    monkeypatch.setattr(task, "suspend", lambda: None)
    assert effect(scheduler.run_command_suspend, suspend) == "none"
    assert calls.call_count == 2


def test_loop_wrapper_keeps_effects_bounded_but_target_overrides_do_not(
    handler, monkeypatch
):
    from unittest.mock import Mock

    from takler.protocol.commands import ResumeCommand
    from takler.server import batch

    scheduler = handler.scheduler
    for name in ("a", "b"):
        scheduler.bunch.add_flow(name).add_task("task")
    scheduler.bunch._native_tree.flush()
    snapshot = Mock(wraps=batch._snapshot)
    monkeypatch.setattr(batch, "_snapshot", snapshot)
    original = Scheduler.run

    async def measured(self):
        return await original(self)

    monkeypatch.setattr(Scheduler, "run", measured)
    begin = scheduler.run_command_begin(BeginCommand())
    assert [r.effect for r in begin.results] == ["applied", "applied"]
    suspend = SuspendCommand(node_paths=["/b/task", "/b/task"])
    held = scheduler.run_command_suspend(suspend)
    assert [r.effect for r in held.results] == ["applied", "none"]
    resume = ResumeCommand(node_paths=["/b/task"])
    assert scheduler.run_command_resume(resume).results[0].effect == "applied"
    snapshot.assert_not_called()

    # An instance override of target lookup can change another object.
    monkeypatch.setattr(
        scheduler, "_find_node_or_raise", lambda _: scheduler.bunch.find_node("/a/task")
    )
    result = scheduler.run_command_suspend(SuspendCommand(node_paths=["/b/task"]))
    assert result.results[0].effect == "applied"
    assert snapshot.call_count == 2
    assert scheduler.bunch.find_node("/a/task").is_suspended()
    assert not scheduler.bunch.find_node("/b/task").is_suspended()
