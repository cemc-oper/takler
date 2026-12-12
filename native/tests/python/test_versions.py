"""Native read roots track the same revision as private recovery data."""

import pytest

from takler.core import Bunch
from takler.serialization.version import VersionUnavailable
from takler.server.scheduler import Scheduler


def tree(monkeypatch):
    monkeypatch.setenv("TAKLER_CORE_BACKEND", "rust")
    root = Bunch()
    flow = root.add_flow("f")
    task = flow.add_task("t")
    task.add_meter("progress", 0, 10)
    flow.begin()
    return Scheduler(root), task


def test_frozen_reader_secret_isolation_and_release(monkeypatch):
    server, task = tree(monkeypatch)
    store = server.version_store
    before = store.pin()
    server.query_changes.begin()
    task.run()
    task.mark_submission_unknown("operator verification")
    with pytest.raises(VersionUnavailable, match="state_changing"):
        store.pin()
    server.query_changes.end()
    submitted = store.pin()
    path = task.node_path
    assert submitted.native.revision == submitted.state_version
    assert submitted.native.changed >= 1
    assert before.native.state(path) == ("queued", False, None, False)
    read = submitted.native.state(path)
    assert read == ("submitted", False, task.attempt_id, True)
    assert task.job_password not in repr(read) and "operator verification" not in repr(
        read
    )
    assert task.job_password.encode() in next(
        s for shard in submitted.secrets for s in shard if s
    )
    task.complete()
    assert store.pin().native.state(path)[0] == "complete"
    assert submitted.native.state(path) == read
    assert before.native.state(path)[0] == "queued"
    with pytest.raises(AttributeError):
        submitted.native.revision = 99


def test_failed_public_version_never_replaces_pinned_root(monkeypatch):
    server, task = tree(monkeypatch)
    store = server.version_store
    old = store.pin()
    store.max_bytes = old.retained_bytes - old.native.retained
    task.suspend()
    with pytest.raises(VersionUnavailable, match="version_memory_limit"):
        store.pin()
    assert old.native.state(task.node_path)[1] is False
