"""Compare directly projected Rust pages with the canonical host reader."""

from dataclasses import replace
import json

import pytest

from takler.core import Bunch
from takler.server import query_service
from takler.server.scheduler import Scheduler
from tests.query_fixtures import page_request
from tests.unit.server.test_summary_capture_encoding import capture, normalized


@pytest.fixture
def service(monkeypatch):
    monkeypatch.setenv("TAKLER_CORE_BACKEND", "rust")
    root = Bunch("历史")
    for name in ("a", "ab", "子"):
        flow = root.add_flow(name)
        group = flow.add_container("group")
        for i in range(7):
            group.add_task(f"n{i}").add_meter("progress", 0, 10)
        flow.begin()
    scheduler = Scheduler(root)
    try:
        yield scheduler
    finally:
        scheduler.query_service.close()


@pytest.mark.parametrize("depth", [None, 0, 1, 2, 10**20])
@pytest.mark.parametrize("scope", ["/", "/a", "/子/group", "/ab/group/n6"])
def test_exact_pages(service, monkeypatch, depth, scope):
    monkeypatch.setattr(query_service, "PAGE_TARGET_BYTES", 1690)
    monkeypatch.setattr(query_service, "MAX_PAGE_NODES", 3)
    root = service.version_store.pin()
    query = service.query_service
    selection = {"scope_path": scope, "depth": depth}
    actual = normalized(capture(query, root, **selection))
    reference = normalized(capture(query, replace(root, _projection=None), **selection))
    assert actual == reference
    paths = [n["path"] for page in actual[1] for n in page["nodes"]]
    assert len(paths) == len(set(paths)) and paths[0] == scope
    if scope == "/a":
        assert not any(p.startswith("/ab") for p in paths)


def test_page_interleaving_projection_and_budget(service, monkeypatch):
    monkeypatch.setattr(query_service, "MAX_PAGE_NODES", 2)
    store = service.version_store
    query = service.query_service
    old = store.pin()
    task = service.bunch.find_node("/子/group/n6")
    charges = []

    def reserve(size):
        if not charges:
            task.suspend()
        charges.append(size)

    _, pages, size = query._capture(
        page_request(), "o", "q", "s", old.state_version, 2**25, old, reserve
    )
    assert sum(charges) == size and len(charges) == len(pages) > 1
    assert not json.loads(pages[-1])["nodes"][-1]["suspended"]
    with pytest.raises(MemoryError):
        query._capture(page_request(), "o", "q", "s", old.state_version, size - 1, old)
    after = store.pin()
    assert after.native.state(task.node_path)[1]
    task.set_meter("progress", 4)
    latest = store.pin()
    assert latest.native.changed == 0
    assert latest.node(task.node_path).summary is after.node(task.node_path).summary
    assert latest.node(task.node_path).public != after.node(task.node_path).public


def test_only_root_can_supply_a_host_record(service):
    source = service.core_backend.tree.core.pin()
    root = service.version_store.pin()
    item = root.node("/a")
    with pytest.raises(ValueError, match="unexpected host summary"):
        source.public(1, [("/a", "takler.flow", item.summary)])
    with pytest.raises(ValueError, match="unbound"):
        source.public(1, [("/other", "takler.flow", None)])
    labels = [service.version_store._label(row) for row in root.iter_nodes()]
    assert all(data is None for _, _, data in labels[1:])
    from_pin = source.public(root.state_version, labels)
    for row in root.iter_nodes():
        assert from_pin.upserts([row.path])[0][0] == row.summary


def test_cancelled_full_worker_finishes_before_releasing_its_pin(service, monkeypatch):
    import asyncio
    import gc
    import threading
    import weakref

    from takler.protocol.query_v1 import FullSnapshotRequest

    full = service.query_service.full_snapshots
    entered = threading.Event()
    proceed = threading.Event()
    render = full._render_page

    def delayed(lease):
        entered.set()
        assert proceed.wait(5)
        return render(lease)

    async def cancel():
        request = FullSnapshotRequest(kind="full_snapshot_request", schema_version=1)
        pinned = weakref.ref(service.version_store.pin())
        worker = asyncio.create_task(full.page(request))
        try:
            assert await asyncio.to_thread(entered.wait, 3)
            service.bunch.find_node("/a/group/n0").suspend()
            assert service.version_store.pin() is not pinned()
            worker.cancel()
            await asyncio.sleep(0)
            assert full._waiting == 1 and not worker.done()
            assert pinned() is not None
        finally:
            proceed.set()
        with pytest.raises(asyncio.CancelledError):
            await worker
        assert not full._waiting and not full._leases
        return pinned

    monkeypatch.setattr(full, "_render_page", delayed)
    old = asyncio.run(cancel())
    gc.collect()
    assert old() is None
