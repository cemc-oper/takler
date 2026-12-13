"""Detached replacement preparation must preserve the live writer's final gate."""

import asyncio
from threading import Event, get_ident
from unittest.mock import Mock

import pytest

from takler._native import loading
from takler.core import Bunch, Flow, NodeStatus
from takler.protocol.commands import Command, ReplaceCommand
from takler.serialization import export_definition
from takler.server import flow_replace
from takler.server.handlers import CommandHandlers
from takler.server.scheduler import Scheduler


@pytest.fixture
def server(monkeypatch):
    monkeypatch.setenv("TAKLER_CORE_BACKEND", "rust")
    monkeypatch.setattr(loading, "MIN_BACKGROUND_BYTES", 0)
    bunch = Bunch()
    flow = bunch.add_flow("jobs")
    flow.add_task("old")
    flow.begin()
    source = bunch.add_flow("source")
    source.add_limit("pool", 1)
    source.add_task("ready")
    scheduler = Scheduler(bunch)
    yield scheduler
    scheduler.query_service.close()


def request(target=None):
    flow = Flow("jobs")
    task = flow.add_task("new")
    if target:
        task.add_in_limit("pool", node_path=target)
    return ReplaceCommand(
        target_path="/jobs",
        flow_bytes=export_definition(flow).model_dump_json().encode(),
    )


@pytest.mark.parametrize(
    "interleave", ["success", "cancel", "run", "replace", "suspend"]
)
def test_final_gate_checks_current_tree(server, monkeypatch, interleave):
    working, release = Event(), Event()
    writer = get_ident()
    original = flow_replace._candidate

    def build(command, name, bunch):
        assert get_ident() != writer and bunch is None
        result = original(command, name, bunch)
        working.set()
        assert release.wait(5)
        return result

    monkeypatch.setattr(flow_replace, "_candidate", build)

    async def scenario():
        bunch = server.bunch
        tree = bunch._native_tree
        previous = tree.core
        old = bunch.find_flow("jobs")
        view = server.version_store.pin()
        pending = asyncio.create_task(
            CommandHandlers(server).handle(Command.REPLACE, request())
        )
        try:
            assert await asyncio.to_thread(working.wait, 3)
            assert server.query_state_lock.locked() and server._initial_load.locked()
            assert server.version_store.pin_summary() is view
            assert bunch.find_flow("jobs") is old
            if interleave == "cancel":
                pending.cancel()
                await asyncio.sleep(0)
                assert not pending.done()
            elif interleave == "run":
                bunch.find_node("/jobs/old").run()
            elif interleave == "replace":
                other = bunch.add_flow("jobs")
            elif interleave == "suspend":
                old.suspend()
        finally:
            release.set()
        if interleave == "cancel":
            with pytest.raises(asyncio.CancelledError):
                await pending
            assert server.version_store.pin() is view
            assert tree.core is previous and bunch.find_flow("jobs") is old
        elif interleave == "replace":
            assert (await pending).flag == 14
            assert bunch.find_flow("jobs") is other
        elif interleave == "run":
            assert (await pending).flag == 14
            assert tree.core is previous and bunch.find_flow("jobs") is old
            task = bunch.find_node("/jobs/old")
            assert task.state.node_status is NodeStatus.submitted
            assert task.attempt_id and task.job_password
        else:
            assert not (await pending).flag
            assert bunch.find_node("/jobs/old") is None
            assert old.bunch is None and tree.core is not previous
            new = bunch.find_flow("jobs")
            assert new.begun and new.is_suspended() is (interleave == "suspend")
            latest = server.version_store.pin()
            assert "/jobs/new" in latest.index and "/jobs/old" in view.index
            assert latest.state_version == server.query_changes.revision
        assert (
            not server._initial_load.locked() and not server.query_state_lock.locked()
        )

    asyncio.run(asyncio.wait_for(scenario(), timeout=8))


def test_serial_is_checked_after_last_yield(server, monkeypatch):
    original = flow_replace._prepare
    old = server.bunch.find_flow("jobs")
    previous = server.bunch._native_tree.core

    def before_commit(*args):
        commit = original(*args)
        asyncio.get_running_loop().call_soon(old.suspend)
        return commit

    monkeypatch.setattr(flow_replace, "_prepare", before_commit)
    result = asyncio.run(CommandHandlers(server).handle(Command.REPLACE, request()))
    assert result.flag == 14
    assert server.bunch.find_flow("jobs") is old and old.is_suspended()
    assert server.bunch._native_tree.core is previous


@pytest.mark.parametrize("external", ["/source", "/missing"])
def test_binding_against_live_flow_preserves_validation(server, external):
    old = server.bunch.find_flow("jobs")
    reply = asyncio.run(
        CommandHandlers(server).handle(Command.REPLACE, request(external))
    )
    if external == "/missing":
        assert reply.flag == 15 and server.bunch.find_flow("jobs") is old
    else:
        assert not reply.flag
        task = server.bunch.find_node("/jobs/new")
        pool = server.bunch.find_flow("source").find_limit("pool")
        assert task.in_limit_manager.in_limit_list[0].limit is pool
        assert not pool.node_paths


def test_scheduler_override_owns_replace(server, monkeypatch):
    custom = Mock(wraps=server.run_command_replace)
    monkeypatch.setattr(server, "run_command_replace", custom)
    reply = asyncio.run(CommandHandlers(server).handle(Command.REPLACE, request()))
    assert not reply.flag
    custom.assert_called_once()
