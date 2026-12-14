"""The native registry can seed the host's artifact conflict checks sparsely."""

from pathlib import Path

import pytest

from takler.core import Bunch, Task
from takler.serialization.artifact_path_index import ArtifactPathIndex
from takler.server.scheduler import Scheduler
from takler.tasks.shell import ShellScriptTask


@pytest.fixture
def example(monkeypatch, tmp_path):
    monkeypatch.setenv("TAKLER_CORE_BACKEND", "rust")
    bunch = Bunch()
    flow = bunch.add_flow("jobs")
    flow.add_parameter("TAKLER_HOME", str(tmp_path))
    for i in range(600):
        flow.add_task("waiting" + str(i))
    first = flow.add_task(ShellScriptTask("first", "one"))
    second = flow.add_task(ShellScriptTask("second", "two"))
    other = flow.add_task("other")
    flow.begin()
    scheduler = Scheduler(bunch)
    yield bunch, first, second, other
    scheduler.query_service.close()


@pytest.mark.parametrize("field", ["job_path", "jobout_path", "orvix_info_path"])
def test_sparse_owners_preserve_file_conflicts(example, monkeypatch, field):
    bunch, first, second, other = example
    destination = second._artifact_paths()[0]
    setattr(first, field, str(destination))
    other.job_path = destination
    bunch._artifact_path_index = None
    updates = []
    original = ArtifactPathIndex.update

    def observe(index, task, *args, **kwargs):
        updates.append(task)
        return original(index, task, *args, **kwargs)

    monkeypatch.setattr(ArtifactPathIndex, "update", observe)
    with pytest.raises(ValueError, match="conflicts with current run"):
        second._artifact_paths()
    assert set(updates) == {first, other}
    index = bunch._artifact_path_index
    assert index.entry_count == 2
    setattr(first, field, None)
    with pytest.raises(ValueError, match="conflicts with current run"):
        second._artifact_paths()
    other.job_path = None
    assert second._artifact_paths()[0] == destination
    assert index.entry_count == 0


def test_symlink_and_requeue_release_exact_owners(example, tmp_path):
    bunch, first, second, other = example
    destination = second._artifact_paths()[0]
    destination.parent.mkdir(parents=True, exist_ok=True)
    link = tmp_path / "link"
    link.symlink_to(destination)
    first.jobout_path = str(link)
    bunch._artifact_path_index = None
    with pytest.raises(ValueError, match="conflicts with current run"):
        second._artifact_paths()
    link.unlink()
    link.symlink_to(tmp_path / "safe")
    assert second._artifact_paths()[0] == destination
    other.job_path = destination
    with pytest.raises(ValueError, match="conflicts with current run"):
        second._artifact_paths()
    other.requeue()
    assert other.job_path is None
    assert second._artifact_paths()[0] == destination


def test_normal_submissions_reuse_the_index(example, monkeypatch):
    bunch, first, second, other = example
    seen = []

    def submit(task):
        job, jobout, _ = task._artifact_paths()
        task.job_path, task.jobout_path = str(job), str(jobout)
        seen.append(bunch._artifact_path_index)
        return True

    monkeypatch.setattr(ShellScriptTask, "submit", submit)
    first.run()
    second.run()
    assert len(seen) == 2 and seen[0] is seen[1]
    assert seen[0].entry_count == 4
    assert seen[0].conflicts(other, {first._artifact_paths()[0]})


def test_dirty_builders_consider_unbound_tasks(example):
    bunch, _, second, _ = example
    destination = second._artifact_paths()[0]
    added = bunch.add_flow("new")
    added.add_task(Task("owner")).job_path = str(destination)
    assert bunch._native_tree.dirty
    with pytest.raises(ValueError, match="conflicts with current run"):
        second._artifact_paths()


def test_rejected_hook_restores_previous_file_owner(example, monkeypatch):
    from takler.exceptions import UnsupportedValueError

    bunch, first, second, _ = example
    destination = second._artifact_paths()[0]
    first.job_path = str(destination)

    def reject():
        assert second._artifact_paths()[0] == destination
        raise UnsupportedValueError("rejected hook")

    monkeypatch.setattr(first, "before_run", reject)
    with pytest.raises(UnsupportedValueError, match="rejected hook"):
        first.run()
    assert first.job_path == str(destination)
    with pytest.raises(ValueError, match="conflicts with current run"):
        second._artifact_paths()


def test_custom_task_keeps_host_projection(monkeypatch, tmp_path):
    monkeypatch.setenv("TAKLER_CORE_BACKEND", "rust")

    class CustomTask(Task):
        pass

    bunch = Bunch()
    flow = bunch.add_flow("flow")
    other = flow.add_task("other")
    owner = flow.add_task(CustomTask("custom"))
    destination = tmp_path / "owned"
    owner.job_path = str(destination)
    scheduler = Scheduler(bunch)
    try:
        assert bunch._native_tree.artifact_owners() is None
        index = ArtifactPathIndex(bunch)
        assert index.conflicts(other, {destination})
    finally:
        scheduler.query_service.close()


def test_replacing_live_flow_removes_previous_owners(example):
    from takler.core import Flow

    bunch, first, _, _ = example
    first.jobout_path = "/retired"
    old = bunch._artifact_path_index = ArtifactPathIndex(bunch)
    replacement = Flow("jobs")
    owner = replacement.add_task("new")
    owner.jobout_path = "/current"
    bunch.add_flow(replacement)
    assert bunch._artifact_path_index is None
    assert old.conflicts(owner, {Path("/retired")})
    fresh = ArtifactPathIndex(bunch)
    assert not fresh.conflicts(first, {Path("/retired")})
    assert fresh.conflicts(first, {Path("/current")})
