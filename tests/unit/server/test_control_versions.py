"""Control and local parameter writes publish a consistent public revision."""

import asyncio

import pytest

from takler.core import Bunch
from takler.serialization.version import SHARD_NODES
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
