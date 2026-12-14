"""Keep Rust state pinned during public and private projection."""

from concurrent.futures import ThreadPoolExecutor
from contextvars import copy_context
from hmac import compare_digest
from threading import Event
import json

import pytest

from takler.core import Bunch, NodeStatus
from takler.core._fixed import fixed_fields
from takler.serialization.version import VersionUnavailable
from takler.server.scheduler import Scheduler


@pytest.fixture
def example(monkeypatch):
    monkeypatch.setenv("TAKLER_CORE_BACKEND", "rust")
    root = Bunch("root", host="localhost", port="4302")
    flow = root.add_flow("f")
    flow.add_limit("pool", 2)
    task = flow.add_task("job")
    task.add_meter("progress", 0, 10)
    task.add_in_limit("pool", tokens=2)
    flow.begin()
    scheduler = Scheduler(root)
    task.run()
    yield scheduler, task
    scheduler.query_service.close()


def test_private_capture_and_public_pin_during_completion(example):
    scheduler, task = example
    path = task.node_path
    task.mark_submission_unknown("verify at " + task.job_password)
    store = scheduler.version_store
    reading, proceed = Event(), Event()
    old = store.pin()
    original = task.job_password
    fixed = scheduler.core_backend.tree.core.pin()
    index = task._native_ref.index
    assert fixed.read(index, "attempt_id", 0) == task.attempt_id
    assert original not in repr(fixed) + repr(old)
    assert original not in json.dumps(old.public_node(path))
    assert "verify at" not in old.node(path).summary.decode()
    assert not hasattr(old.native, "read")

    def save():
        reading.set()
        assert proceed.wait(5)
        return old.checkpoint_document()

    with ThreadPoolExecutor(max_workers=1) as pool:
        writing = pool.submit(save)
        try:
            assert reading.wait(5)
            task.complete()
            current = store.pin()
        finally:
            proceed.set()
        previous = writing.result(timeout=5)
    after = current.checkpoint_document()
    assert previous.runtime.nodes["/f"].limit_usage["pool"].value == 2
    assert after.runtime.nodes["/f"].limit_usage["pool"].value == 0
    assert compare_digest(previous.secrets.job_passwords[path].password, original)
    assert not after.secrets.job_passwords
    assert old.native.state(path)[0] == "submitted"
    assert current.native.state(path)[0] == "complete"
    assert fixed.read(index, "node_status", 0) == NodeStatus.submitted.value


def test_only_originating_core_uses_pin_and_callbacks_lose_it(example):
    scheduler, task = example
    tree = scheduler.core_backend.tree
    other = Scheduler(Bunch())
    try:
        with fixed_fields(tree):
            copied = copy_context()
            task.complete()
            other.bunch.add_flow("other").begin()
            assert task.state.node_status is NodeStatus.submitted
            assert task.parent.computed_status(True) is NodeStatus.submitted
            assert task.parent.computed_status(False) is NodeStatus.submitted
            assert other.bunch.find_flow("other").begun
        assert copied.run(lambda: task.state.node_status) is NodeStatus.complete
        assert copied.run(task.parent.computed_status, True) is NodeStatus.complete
    finally:
        other.query_service.close()


def test_reentrant_projection_cannot_publish_mixed_records(example, monkeypatch):
    scheduler, task = example
    store = scheduler.version_store
    pinned = store.pin()
    capture = store._capture

    def edit(node, path):
        if node is task:
            task.set_meter("progress", 3)
        return capture(node, path)

    monkeypatch.setattr(store, "_capture", edit)
    task.suspend()
    with pytest.raises(VersionUnavailable, match="state_changing"):
        store.pin()
    assert pinned.native.state(task.node_path)[1] is False
    monkeypatch.setattr(store, "_capture", capture)
    store.rebuild(state_version=scheduler.query_changes.revision)
    final = store.pin().public_node(task.node_path)
    assert final["state"]["suspended"]
    assert final["meters"][0]["value"] == 3


def test_local_redaction_does_not_weaken_external_definition_validation(monkeypatch):
    from takler.schema.definition import DefinitionError
    from takler.serialization import export_definition

    monkeypatch.setenv("TAKLER_CORE_BACKEND", "rust")
    root = Bunch("root", host="localhost", port="4302")
    flow = root.add_flow("f")
    task = flow.add_task("t")
    scheduler = Scheduler(root)
    try:
        marker = "local-only-value"
        flow.add_parameter("TAKLER_SECRET", marker)
        view = scheduler.version_store.pin()
        assert marker not in json.dumps(view.public_node(task.node_path))
        assert marker not in repr(view)
        with pytest.raises(DefinitionError):
            export_definition(flow)
        with pytest.raises(DefinitionError):
            view.checkpoint_document()
    finally:
        scheduler.query_service.close()
