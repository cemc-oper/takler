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


@pytest.mark.parametrize("mode", ["full", "equal", "changed"])
def test_open_query_during_replace_reads_only_the_previous_commit(
    example, monkeypatch, mode
):
    from threading import Event

    from takler.protocol.query_v1 import FullSnapshotRequest, SinceRequest
    from takler.serialization.version import VersionUnavailable
    from tests.query_fixtures import page_request

    async def scenario():
        query = example.query_service
        store = example.version_store
        first = await query.page(page_request(scope_path="/first/t0"))
        if mode == "changed":
            example.bunch.find_node("/first/t0").suspend()
        old = store.pin()
        entered, release = Event(), Event()
        merge = store._merge

        def delayed(*args):
            entered.set()
            assert release.wait(6)
            return merge(*args)

        monkeypatch.setattr(store, "_merge", delayed)
        replacement = ReplaceCommand(
            target_path="/second",
            flow_bytes=export_definition(make_flow("second", 4))
            .model_dump_json()
            .encode(),
        )
        writing = asyncio.create_task(
            CommandHandlers(example).handle(Command.REPLACE, replacement)
        )
        try:
            assert await asyncio.to_thread(entered.wait, 4)
            assert store._assembling and store.transaction_open()
            assert example.bunch.find_node("/second/t599") is None
            with pytest.raises(VersionUnavailable, match="state_changing"):
                store.pin()
            if mode == "full":
                request = FullSnapshotRequest(
                    kind="full_snapshot_request", schema_version=1, scope_path="/second"
                )
                page = await query.full_snapshots.page(request)
                assert page.kind == "full_snapshot_page", page
                assert not page.complete
                assert page.state_version == old.state_version
            else:
                since = SinceRequest(
                    kind="since_request",
                    schema_version=1,
                    session_id=first.session_id,
                    query_id=first.query_id,
                    scope_path="/first/t0",
                    field_groups=["summary"],
                    since_revision=first.base_revision,
                )
                delta = await query.since(since)
                assert delta.kind == "since", delta
                assert delta.complete
                assert delta.target_revision == old.state_version
                assert delta.unchanged is (mode == "equal")
                if mode == "changed":
                    [operation] = delta.operations
                    assert operation.path == "/first/t0" and operation.node.suspended
                else:
                    assert not delta.operations
            assert not writing.done()
        finally:
            release.set()
            assert not (await writing).flag
        current = store.pin()
        assert current.state_version == old.state_version + 1
        if mode == "full":
            while not page.complete:
                page = await query.full_snapshots.page(
                    request.model_copy(
                        update={
                            "full_snapshot_id": page.full_snapshot_id,
                            "cursor": page.next_cursor,
                        }
                    )
                )
                assert page.state_version == old.state_version
            assert page.total_nodes == 601 and page.nodes[-1][0] == "/second/t599"
            latest = await query.full_snapshots.page(request)
            assert latest.state_version == current.state_version
            assert latest.complete and latest.total_nodes == 5
        else:
            after = await query.since(since)
            assert after.target_revision == current.state_version
            assert not after.unchanged

    asyncio.run(asyncio.wait_for(scenario(), timeout=10))


def test_public_query_never_pairs_an_unflushed_revision_with_an_older_root(example):
    from takler.serialization.version import VersionUnavailable
    from tests.query_fixtures import page_request

    async def scenario():
        store = example.version_store
        tracker = example.query_changes
        previous = store.pin()
        tracker.begin()
        try:
            with pytest.raises(VersionUnavailable, match="state_changing"):
                store.pin_query()
        finally:
            tracker.end()
        example.bunch.find_node("/first/t0").suspend()
        assert tracker.revision > previous.state_version
        assert store.current is previous
        request = page_request(scope_path="/first/t0")
        pending = asyncio.create_task(
            CommandHandlers(example).handle(
                Command.BEGIN, BeginCommand(flow_name="second")
            )
        )
        while not store._assembling:
            assert not pending.done()
            await asyncio.sleep(0)
        try:
            reply = await example.query_service.page(request)
            assert reply.kind == "error" and reply.message == "state_changing"
        finally:
            assert not (await pending).flag
        page = await example.query_service.page(request)
        assert page.base_revision == tracker.revision and page.nodes[0].suspended

    asyncio.run(asyncio.wait_for(scenario(), timeout=10))
