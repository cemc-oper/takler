"""Bounded native publication of a single changed Flow among many."""

import asyncio

import pytest

from takler.core import Bunch, Flow
from takler.protocol.commands import BeginCommand, Command, ReplaceCommand
from takler.serialization import export_definition
from takler.server.handlers import CommandHandlers
from takler.server.scheduler import Scheduler


def make_flow(name, count):
    flow = Flow(name)
    for i in range(count):
        flow.add_task(f"t{i}")
    return flow


@pytest.fixture
def example(monkeypatch):
    monkeypatch.setenv("TAKLER_CORE_BACKEND", "rust")
    bunch = Bunch()
    bunch.add_flow(make_flow("first", 1200))
    bunch.add_flow(make_flow("second", 600))
    server = Scheduler(bunch)
    yield server
    server.query_service.close()


@pytest.mark.parametrize("replace_count", [None, 700, 200])
def test_single_flow_keeps_other_frozen_records(example, replace_count):
    async def scenario():
        server = example
        store = server.version_store
        previous = store.pin()
        handler = CommandHandlers(server)
        if replace_count is None:
            request = handler.handle(Command.BEGIN, BeginCommand(flow_name="second"))
        else:
            definition = export_definition(make_flow("second", replace_count))
            request = handler.handle(
                Command.REPLACE,
                ReplaceCommand(
                    target_path="/second",
                    flow_bytes=definition.model_dump_json().encode(),
                ),
            )
        writing = asyncio.create_task(request)
        while not store._assembling:
            assert not writing.done()
            await asyncio.sleep(0)
        assert store.pin_summary() is previous
        assert not (await writing).flag
        changed = store.pin()
        assert (
            changed.state_version
            == server.query_changes.revision
            == previous.state_version + 1
        )
        assert changed.native.revision == changed.state_version
        assert changed.node("/first/t1111") is previous.node("/first/t1111")
        assert changed.node("/second") is not previous.node("/second")
        assert changed.native.state("/second/t1")[0] == "queued"
        assert len(changed.index) == 1203 + (replace_count or 600)
        if replace_count is None:
            assert changed.index is previous.index
        assert not store._pending and not store._needs_rebuild
        store.rebuild(state_version=changed.state_version)
        rebuilt = store.pin()
        assert changed.nodes == rebuilt.nodes
        assert changed.index == rebuilt.index
        assert changed.secrets == rebuilt.secrets
        assert changed.retained_bytes == rebuilt.retained_bytes
        assert changed.server_state == rebuilt.server_state
        assert [changed.native.state(p) for p in changed.index] == [
            rebuilt.native.state(p) for p in rebuilt.index
        ]

    asyncio.run(asyncio.wait_for(scenario(), timeout=10))


def test_cancel_while_merging_drains_worker_before_losing_pin(example, monkeypatch):
    from threading import Event, get_ident

    from takler.core._fixed import reader

    async def scenario():
        store = example.version_store
        core = example.core_backend.tree.core
        started, release = Event(), Event()
        merged = []
        previous = store.pin()
        writer = get_ident()
        original = store._merge

        def blocking(*args):
            if writer == get_ident():
                return original(*args)
            fixed = reader(core)
            started.set()
            assert release.wait(6)
            assert reader(core) is fixed and fixed is not core
            result = original(*args)
            merged.append(result.state_version)
            return result

        monkeypatch.setattr(store, "_merge", blocking)
        writing = asyncio.create_task(
            CommandHandlers(example).handle(
                Command.BEGIN, BeginCommand(flow_name="second")
            )
        )
        try:
            assert await asyncio.to_thread(started.wait, 4)
            writing.cancel()
            await asyncio.sleep(0)
            assert example.query_state_lock.locked()
            assert store.pin_summary() is previous
        finally:
            release.set()
        with pytest.raises(asyncio.CancelledError):
            await writing
        current = store.pin()
        assert merged == [current.state_version]
        assert current.state_version == previous.state_version + 1
        assert current.native.state("/second/t599")[0] == "queued"
        assert current.node("/first/t0") is previous.node("/first/t0")
        assert not example.query_state_lock.locked()

    asyncio.run(asyncio.wait_for(scenario(), timeout=10))
