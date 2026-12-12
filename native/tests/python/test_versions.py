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


def test_native_preorder_and_meter_reuse(monkeypatch):
    from dataclasses import replace
    from takler.server import query_service
    from tests.unit.server.test_summary_capture_encoding import capture, normalized

    server, task = tree(monkeypatch)
    group = task.parent.add_container("子")
    for i in range(9):
        group.add_task(f"task{i}")
    before = server.version_store.pin()
    task.set_meter("progress", 1)
    current = server.version_store.pin()
    assert current.native.changed == 0
    assert current.node(task.node_path).runtime != before.node(task.node_path).runtime
    assert current.node(task.node_path).summary is before.node(task.node_path).summary
    monkeypatch.setattr(query_service, "MAX_PAGE_NODES", 3)
    service = server.query_service
    for selection in (
        {},
        {"depth": 1},
        {"scope_path": group.node_path},
        {"scope_path": "/f", "depth": 0},
    ):
        actual = normalized(capture(service, current, **selection))
        expected = normalized(
            capture(service, replace(current, _projection=None), **selection)
        )
        assert actual == expected
        if not selection:
            assert len(actual[1]) == 5
    service.close()


def test_clock_ticks_keep_scoped_summary_live(monkeypatch):
    from datetime import timedelta

    server, task = tree(monkeypatch)
    flow = task.get_flow()
    service = server.query_service
    try:
        old = server.version_store.pin()
        before = flow.calendar.last_real_time
        flow.update_calendar(before + timedelta(minutes=1))
        task.suspend()
        latest = server.version_store.pin()
        assert latest.node("/f").runtime != old.node("/f").runtime
        assert latest.node("/f").public != old.node("/f").public
        changes = server.query_changes.since(old.state_version)
        updates, resets = service._delta_paths(changes, "/f", None)
        assert "/f/t" in updates and not resets
        flow.add_parameter("explicit", "new")
        server.version_store.pin()
        changes = server.query_changes.since(latest.state_version)
        assert service._delta_paths(changes, "/f", None) is None
    finally:
        service.close()


def test_incremental_replacement_excludes_old_generation(monkeypatch):
    from takler.protocol.commands import ReplaceCommand
    from takler.core import Flow
    from takler.serialization import export_definition

    server, task = tree(monkeypatch)
    before = server.version_store.pin()
    service = server.query_service
    old = service._project_delta({task.node_path}, set(), before)[0]
    new = Flow("f")
    new.add_task("t")
    server.run_command_replace(
        ReplaceCommand(
            target_path="/f",
            flow_bytes=export_definition(new).model_dump_json().encode(),
        )
    )
    after = server.version_store.pin()
    batches = server.query_changes.since(before.state_version)
    assert service._delta_paths(batches, "/f", None) is None
    updates, invalidated = service._delta_paths(batches, "/", None)
    assert "/f" in invalidated and "/f/t" not in updates
    assert (
        service._project_delta({"/f/t"}, set(), after)[0].flow_generation
        != old.flow_generation
    )
    assert service._project_delta({"/f/t"}, set(), before) == [old]
    service.close()
