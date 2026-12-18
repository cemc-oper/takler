"""Reader-local accumulation is independent of the legacy history window."""

import pytest

from takler.protocol import monitor_v1 as wire
from takler.server.monitor_changes import operations
from tests.full_snapshot_fixtures import _service
from tests.unit.server.test_monitor_session import request
from tests.unit.server.test_query_changes import _scheduler


def poll(header):
    return wire.Poll(**header.address(), op="poll", position=header.target)


def test_coalesced_versions_keep_old_values_across_a_history_gap():
    scheduler, flow, task = _scheduler()
    service = scheduler.query_service.monitors
    header = service.open(request())
    reader = service.find(header)
    journal = scheduler.query_changes
    start = header.target.tree
    assert service.poll(poll(header)).code == "conflict"
    for index in range(1025):
        task.set_meter("m", index % 100 + 1)
        scheduler.version_store.flush()
        if index == 1023:
            assert len(journal.since(start)) == 1024
    assert journal.since(start) is None
    assert reader.latest.tree == start + 1025
    assert len(reader.pending) == 1
    assert reader.current.version.public_node("/f/t")["meters"][0]["value"] == 0
    reader.advance()
    batch = service.poll(poll(header))
    assert batch.source == header.target and batch.target == reader.latest
    first = reader.current
    assert not reader.pending
    assert first.version.public_node("/f/t")["meters"][0]["value"] == 25
    task.set_event("e", True)
    scheduler.version_store.flush()
    assert service.poll(poll(header)) == batch
    assert first is reader.current and reader.pending is not first.delta
    assert len(reader.pending) == len(first.delta) == 1
    assert first.version.public_node("/f/t")["events"][0]["value"] is False
    reader.advance()
    assert service.poll(poll(header)).code == "conflict"
    following = service.poll(poll(batch))
    assert following.source == batch.target
    assert following.target.tree == start + 1026
    assert reader.current.version.public_node("/f/t")["events"][0]["value"] is True
    reader.advance()
    assert service.poll(poll(following)).op == "unchanged"
    service.close()


@pytest.mark.parametrize("count", [2048, 2049])
def test_wide_transaction_uses_uncollapsed_hints(count):
    server, flow = _service(count)
    service = server.query_service.monitors
    header = service.open(request())
    reader = service.find(header)
    server._begin_write()
    for task in flow.children:
        task.suspend()
    server._end_write()
    legacy = server.query_changes.since(header.target.tree)[0]
    if count == 2048:
        assert len(legacy.changes) == count
    else:
        assert len(legacy.changes) == 1 and legacy.changes[0].path == "/"
    assert len(reader.pending) == count
    reader.advance()
    assert service.poll(poll(header)).target.tree == header.target.tree + 1
    assert list(
        operations(reader.current.delta, reader.selection, reader.current.version)
    ) == [("put", task.node_path, None) for task in flow.children]
    service.close()


@pytest.mark.parametrize("limit", ["pending_keys", "pending_bytes"])
def test_one_overflow_does_not_advance_or_starve_another_reader(limit):
    server, flow = _service(3)
    service = server.query_service.monitors
    fast = service.open(request("fast"))
    slow = service.open(request("slow"))
    reader = service.find(slow)
    flow.children[0].suspend()
    server.version_store.flush()
    position = reader.latest
    size = reader.pending.size
    if limit == "pending_keys":
        reader.pending.max_keys = 1
    else:
        reader.pending.max_bytes = size
    flow.children[0].resume()
    server.version_store.flush()
    assert reader.pending.size == size and not reader.failure
    flow.children[1].suspend()
    server.version_store.flush()
    assert service.find(slow).code == limit
    assert reader.latest.tree == position.tree + 1
    assert not reader.pending and not reader.pending.size and reader.current is None
    healthy = service.find(fast)
    healthy.advance()
    assert service.poll(poll(fast)).target.tree == server.query_changes.revision
    assert len(healthy.current.delta) == 2
    service.discard(slow.monitor_id)
    fresh = service.open(request("fresh"))
    assert fresh.target == healthy.latest
    flow.children[2].suspend()
    server.version_store.flush()
    assert service.find(fresh).latest == healthy.latest
    service.close()


def test_first_attempt_identity_survives_intermediate_reset_and_ancestor_edits():
    server, flow, task = _scheduler()
    flow.begin()
    assert task.run()
    first = task.attempt_id
    service = server.query_service.monitors
    header = service.open(request())
    reader = service.find(header)
    task.complete()
    server.version_store.flush()
    task.requeue()
    server.version_store.flush()
    assert task.run() and task.attempt_id != first
    server.version_store.flush()
    ops = list(operations(reader.pending, reader.selection, service.published))
    assert ops[0] == ("remove", "/f/t", (flow.definition_generation, first))
    assert ops[-1] == ("put", "/f/t", None)
    flow.add_parameter("P", "updated")
    server.version_store.flush()
    ops = list(operations(reader.pending, reader.selection, service.published))
    assert ops[0] == ("remove", "/f", (flow.definition_generation, None))
    assert [path for op, path, _ in ops if op == "remove"] == ["/f"]
    assert ops[-1] == ("put", "/f/t", None)
    service.close()
