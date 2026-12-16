"""Control and local parameter writes publish a consistent public revision."""

import asyncio
from io import StringIO
import pickle

import pytest

from takler.core import Bunch
from takler.protocol.commands import Command, ForceCommand, RequeueCommand
from takler.protocol.query_v1 import PageRequest, SinceRequest
from takler.serialization.checkpoint import restore_checkpoint
from takler.serialization.version import (
    CheckpointTransfer,
    SHARD_NODES,
    VersionUnavailable,
)
from takler.server import query_changes
from takler.server.handlers import CommandHandlers
from takler.server.scheduler import Scheduler

MARKER = "LOAD_MARKER"


def build_branches(background=0):
    bunch = Bunch()
    flow = bunch.add_flow("f")
    tasks = []
    for name in ("a", "b"):
        task = flow.add_container(name).add_task("t")
        task.add_parameter(MARKER, "start")
        task.add_event("ready")
        tasks.append(task)
        if name == "a" and background:
            group = flow.add_container("background")
            for i in range(background):
                group.add_task(f"t{i}")
    flow.begin()
    return Scheduler(bunch), *tasks


@pytest.fixture
def branches():
    server, left, right = build_branches()
    try:
        yield server, left, right
    finally:
        server.query_service.close()


async def local_write(server, task, value):
    """Use the same writer lock and transaction boundary as CAP-005."""
    async with server.query_state_lock:
        before = server.version_store.pin()
        attempt = task.attempt_id
        server.query_changes.begin()
        try:
            task.find_user_parameter(MARKER).value = value
        finally:
            server.query_changes.end()
            server.version_store.flush()
        after = server.version_store.pin()
        public = after.public_node(task.node_path)
        assert after.state_version == server.query_changes.revision
        assert public["attempt_id"] == task.attempt_id == attempt
        assert params(after, task)[MARKER] == value
        return before, after


def params(version, task):
    row = version.public_node(task.node_path)
    return {p["name"]: p["value"] for p in row["user_parameters"]}


def test_repeated_local_writes_keep_live_handles_and_publish_every_assignment(branches):
    server, left, right = branches
    assert left.run()
    markers = [t.find_user_parameter(MARKER) for t in (left, right)]
    tree = server.core_backend.tree
    core = tree.core
    root = server.version_store.pin()
    values = ["start", "start"]
    for index, value in ((0, "first"), (0, "first"), (1, "other"), (0, "third")):
        task = (left, right)[index]
        serial = tree.serial
        before, after = asyncio.run(local_write(server, task, value))
        # The existing native contract commits a parameter assignment even
        # when its value is equal. A definition hint need not dirty the tree.
        assert after.state_version == before.state_version + 1
        assert params(before, task)[MARKER] == values[index]
        values[index] = value
        assert tree.core is core and tree.serial == serial + 1 and not tree.dirty
        (batch,) = server.query_changes.since(before.state_version)
        (change,) = batch.changes
        assert change.path == task.node_path and not change.invalidate
        assert change.groups == {"parameters", "definition"}
        for node, marker, expected in zip((left, right), markers, values, strict=True):
            assert server.bunch.find_node(node.node_path) is node
            assert node.find_user_parameter(MARKER) is marker
            assert marker.value == expected == params(after, node)[MARKER]
            assert params(root, node)[MARKER] == "start"


def test_new_parameter_invalidates_the_definition_and_reinstalls_once(branches):
    server, left, _ = branches
    before = server.version_store.pin()
    marker = left.find_user_parameter(MARKER)
    tree = server.core_backend.tree
    serial, core = tree.serial, tree.core
    extra = left.add_parameter("extra", "new")
    assert tree.dirty
    (batch,) = server.query_changes.since(before.state_version)
    (change,) = batch.changes
    assert change.path == left.node_path and change.invalidate
    after = server.version_store.pin()
    assert tree.core is not core and not tree.dirty and tree.serial == serial + 1
    assert params(before, left) == {MARKER: "start"}
    assert params(after, left) == {MARKER: "start", "extra": "new"}
    assert left.find_user_parameter("extra") is extra
    assert left.find_user_parameter(MARKER) is marker
    _, latest = asyncio.run(local_write(server, left, "again"))
    assert params(latest, left) == {MARKER: "again", "extra": "new"}
    assert tree.serial == serial + 2


def test_a_sparse_write_shares_other_rows_and_shards():
    server, left, right = build_branches(background=2 * SHARD_NODES)
    try:
        prior = server.version_store.pin()
        assert prior.index[left.node_path][0] != prior.index[right.node_path][0]
        for task in (left, right, left):
            before, after = asyncio.run(local_write(server, task, "value"))
            assert before is prior and before.index is after.index
            touched, slot = before.index[task.node_path]
            for shards, updated in (
                (before.nodes, after.nodes),
                (before.secrets, after.secrets),
            ):
                assert [i for i, old in enumerate(shards) if old is not updated[i]] == [
                    touched
                ]
            for i, row in enumerate(before.nodes[touched]):
                assert (row is after.nodes[touched][i]) == (i != slot)
            assert (
                before.node(task.node_path).summary
                is after.node(task.node_path).summary
            )
            assert after.native.revision == after.state_version
            assert after.native.changed == 0
            prior = after
    finally:
        server.query_service.close()


def since(page):
    return SinceRequest(
        kind="since_request",
        schema_version=1,
        field_groups=["summary"],
        session_id=page.session_id,
        query_id=page.query_id,
        since_revision=page.base_revision,
    )


def test_mixed_batch_incremental_read_matches_full_publication(
    branches, quiet_controls
):
    server, left, right = branches
    assert left.run()
    old = server.version_store.pin()
    attempt = left.attempt_id
    handler = CommandHandlers(server)
    service = server.query_service
    page_request = PageRequest(
        kind="page_request", schema_version=1, field_groups=["summary"]
    )

    async def exercise():
        page = await service.page(page_request)
        assert page.complete and page.base_revision == old.state_version
        cache = {row.path: row for row in page.nodes}
        assert cache[left.node_path].attempt_id == attempt
        reply = await handler.handle(
            Command.FORCE,
            ForceCommand(
                paths=[right.node_path + ":ready", "bad", right.node_path + ":ready"],
                state="set",
            ),
        )
        assert reply.flag == 16
        assert [r.effect for r in reply.results] == ["applied", "none", "none"]
        before, written = await local_write(server, right, "final")
        assert before.public_node(right.node_path)["events"][0]["value"]
        result = await handler.handle(
            Command.REQUEUE, RequeueCommand(node_paths=[left.node_path])
        )
        assert result.results[0].effect == "applied"
        current = server.version_store.pin()
        assert current.state_version == old.state_version + 3
        assert current.state_version == written.state_version + 1
        delta = await service.since(since(page))
        assert delta.kind == "since" and delta.target_revision == current.state_version
        assert {(op.op, op.path) for op in delta.operations} == {
            ("upsert_summary", left.node_path),
            ("invalidate_scope", right.node_path),
        }
        for op in delta.operations:
            if op.op == "upsert_summary":
                cache[op.path] = op.node
            else:
                refresh = await service.page(
                    page_request.model_copy(update={"scope_path": op.path})
                )
                assert refresh.base_revision == current.state_version
                cache.update({row.path: row for row in refresh.nodes})
        fresh = await service.page(page_request)
        assert fresh.base_revision == current.state_version
        assert cache == {row.path: row for row in fresh.nodes}
        assert cache[left.node_path].attempt_id is None
        assert old.public_node(left.node_path)["attempt_id"] == attempt
        assert not old.public_node(right.node_path)["events"][0]["value"]
        assert params(old, right)[MARKER] == "start"
        assert params(current, right)[MARKER] == "final"
        assert current.public_node(right.node_path)["events"][0]["value"]

    asyncio.run(exercise())


def test_failed_publication_never_promotes_a_stale_or_partial_version(
    branches, quiet_controls, monkeypatch
):
    server, left, right = branches
    store = server.version_store
    old = store.pin()
    with monkeypatch.context() as limit:
        limit.setattr(store, "max_bytes", 1)
        response = asyncio.run(
            CommandHandlers(server).handle(
                Command.FORCE,
                ForceCommand(
                    paths=[node.node_path + ":ready" for node in (left, right)],
                    state="set",
                ),
            )
        )
        assert [r.effect for r in response.results] == ["applied", "applied"]
        assert left.events[0].value and right.events[0].value
        assert (
            store.current is old and old.state_version < server.query_changes.revision
        )
        for pin in (store.pin, store.pin_query):
            with pytest.raises(VersionUnavailable, match="version_memory_limit"):
                pin()
    store.rebuild(state_version=server.query_changes.revision)
    restored = store.pin()
    assert restored.state_version == old.state_version + 1
    for node in (left, right):
        assert not old.public_node(node.node_path)["events"][0]["value"]
        assert restored.public_node(node.node_path)["events"][0]["value"]


def test_expired_marker_history_requires_a_fresh_page(branches, monkeypatch):
    server, left, right = branches
    monkeypatch.setattr(query_changes, "MAX_CHANGE_BATCHES", 1)

    async def exercise():
        service = server.query_service
        page = await service.page(
            PageRequest(kind="page_request", schema_version=1, field_groups=["summary"])
        )
        await local_write(server, left, "first")
        await local_write(server, right, "second")
        delta = await service.since(since(page))
        assert delta.kind == "reset" and delta.reason == "history_expired"

    asyncio.run(exercise())


def test_checkpoint_worker_restores_both_sides_of_mixed_controls(
    branches, quiet_controls
):
    server, task, _ = branches
    assert task.run()
    attempt = task.attempt_id
    assert attempt and task.job_password
    handler = CommandHandlers(server)

    async def exercise():
        forced = await handler.handle(
            Command.FORCE, ForceCommand(paths=[task.node_path + ":ready"], state="set")
        )
        assert forced.results[0].effect == "applied"
        _, pinned = await local_write(server, task, "before")
        reset = await handler.handle(
            Command.REQUEUE, RequeueCommand(node_paths=[task.node_path])
        )
        assert reset.results[0].effect == "applied"
        _, current = await local_write(server, task, "after")
        return pinned, current

    pinned, current = asyncio.run(exercise())
    # Serialize both only after the live attempt has been cleared.
    for version, value, identity, ready in (
        (pinned, "before", attempt, True),
        (current, "after", None, False),
    ):
        transferred = pickle.loads(pickle.dumps(CheckpointTransfer(version)))
        output = StringIO()
        transferred.checkpoint_stream(output.write)
        restored = restore_checkpoint(output.getvalue()).find_node(task.node_path)
        assert restored.find_user_parameter(MARKER).value == value
        assert restored.attempt_id == identity
        assert bool(restored.job_password) is ready
        assert restored.events[0].value is ready
        assert restored.try_no == int(ready)
