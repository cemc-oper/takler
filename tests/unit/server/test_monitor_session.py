"""Registration and publication share one writer boundary."""

import asyncio
import inspect

import pytest

from takler.protocol import monitor_v1 as wire
from takler.server.auth import (
    CallCredentials,
    reset_call_credentials,
    set_call_credentials,
)
from tests.full_snapshot_fixtures import _service


def request(key="first", path="/", depth=None, groups=wire.FULL_DEFAULT_GROUPS):
    return wire.Open(
        version=1,
        op="open",
        request_id=key,
        selection=wire.Selection(
            scope_path=path, depth=depth, field_groups=list(groups)
        ),
    )


def test_open_is_atomic_replayable_and_bound_to_policy():
    scheduler, flow = _service()
    service = scheduler.query_service.monitors
    assert not inspect.iscoroutinefunction(service.open)
    flow.children[0].suspend()
    req = request()
    header = service.open(req)
    reader = service.find(header)
    assert (
        header.source is None and header.target.tree == scheduler.query_changes.revision
    )
    assert reader.current.version.public_node("/f/t0000")["state"]["suspended"]
    flow.children[0].resume()
    scheduler.version_store.flush()
    assert service.open(req) == header
    assert reader.current.version.public_node("/f/t0000")["state"]["suspended"]
    assert reader.latest.tree == header.target.tree + 1
    assert "/f/t0000" in reader.pending
    assert service.open(request(path="/f")).code == "conflict"
    assert service.open(request("missing", "/absent")).code == "scope_missing"
    assert (
        service.find(header.model_copy(update={"selection_hash": "1" * 64})).code
        == "selection_changed"
    )
    assert (
        service.find(header.model_copy(update={"session_id": "new"})).code
        == "session_changed"
    )
    token = set_call_credentials(CallCredentials(user="other", secret="different"))
    try:
        assert service.find(header).code == "permission_denied"
        other = service.open(req)
        assert other.monitor_id != header.monitor_id
    finally:
        reset_call_credentials(token)
    scheduler.query_redacted_parameters = ("HOME",)
    assert service.find(header).code == "permission_denied"
    assert service.open(request("another")).code == "permission_denied"
    scheduler.query_service.close()
    assert service.open(req).code == "stopped"
    assert (
        not service.requests
        and not service.readers
        and scheduler.version_store.on_publish is None
    )


def test_failed_publication_cannot_relabel_old_root(monkeypatch):
    scheduler, flow = _service()
    service = scheduler.query_service.monitors
    pinned = scheduler.version_store.pin()
    header = service.open(request())
    with monkeypatch.context() as patch:
        patch.setattr(scheduler.version_store, "max_bytes", 1)
        scheduler._begin_write()
        flow.children[0].suspend()
        assert service.open(request("during")).code == "not_ready"
        scheduler._end_write()
        assert service.find(header).code == "history_lost"
        assert service.open(request("after")).code == "not_ready"
        assert scheduler.version_store.current is pinned
    scheduler.version_store.rebuild(state_version=scheduler.query_changes.revision)
    assert service.open(request("recovered")).target.tree == header.target.tree + 1
    assert service.find(header).code == "history_lost"
    service.close()


@pytest.mark.parametrize("cancel", [False, True])
def test_first_open_while_preparing_bulk_gets_old_root_and_all_following_changes(
    monkeypatch, cancel
):
    async def exercise():
        scheduler, flow = _service(512)
        service = scheduler.query_service.monitors
        store = scheduler.version_store
        old = store.pin()
        scheduler._begin_write()
        for task in flow.children:
            task.suspend()
        ready, release = asyncio.Event(), asyncio.Event()
        worker = asyncio.to_thread

        async def pause(fn, *args, **kwargs):
            ready.set()
            await release.wait()
            return await worker(fn, *args, **kwargs)

        monkeypatch.setattr(asyncio, "to_thread", pause)
        building = asyncio.create_task(store.prepare_bulk(old.state_version + 1))
        try:
            await asyncio.wait_for(ready.wait(), 3)
            header = service.open(request())
            reader = service.find(header)
            assert reader.current.version is old
            assert not reader.pending and reader.latest == header.target
            if cancel:
                service.discard(header.monitor_id)
            release.set()
            await building
            assert not reader.pending
        finally:
            release.set()
            scheduler._end_write()
        if cancel:
            assert service.find(header).code == "expired"
            assert reader.current is None and not reader.pending
        else:
            assert reader.current.version is old
            assert (
                reader.latest.tree == old.state_version + 1 == store.pin().state_version
            )
            assert len(reader.pending) == 512
            assert store.pin().public_node("/f/t0511")["state"]["suspended"]
            assert not old.public_node("/f/t0511")["state"]["suspended"]
        service.close()

    asyncio.run(exercise())
