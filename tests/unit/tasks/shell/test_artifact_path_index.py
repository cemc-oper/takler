"""Artifact references follow the online tree and current attempts."""

import json
import os
from pathlib import Path
from tempfile import TemporaryDirectory

from hypothesis import given, settings, strategies as st
import pytest

from takler.core import Bunch, Flow, Task
from takler.protocol.commands import ReplaceCommand
from takler.serialization import export_definition
from takler.serialization.checkpoint import capture_checkpoint, restore_checkpoint
from takler.server.checkpoint import CheckpointManager
from takler.server.scheduler import Scheduler
from takler.serialization.artifact_path_index import ArtifactPathIndex


def _tree():
    bunch = Bunch()
    flow = bunch.add_flow(Flow("f"))
    first = flow.add_task(Task("first"))
    second = flow.add_task(Task("second"))
    return bunch, flow, first, second


def _conflicts(bunch, owner, path):
    index = bunch._artifact_path_index
    if index is None:
        index = bunch._artifact_path_index = ArtifactPathIndex(bunch)
    return index.conflicts(owner, {path.resolve()})


@pytest.mark.skipif(os.name != "posix", reason="native POSIX key representation")
def test_a_canonical_artifact_reuses_the_existing_string(tmp_path):
    bunch, _, first, second = _tree()
    path = tmp_path.resolve() / "试验 目录" / "out.job"
    raw = str(path)
    first.job_path = raw
    assert _conflicts(bunch, second, path)
    index = bunch._artifact_path_index
    assert next(iter(index.by_path)) is raw
    assert not index.symlink_fields
    assert index.entry_count == 1


def test_aliased_owners_survive_normalization_and_retargeting(tmp_path):
    bunch, _, first, second = _tree()
    a, b, link = (tmp_path / folder for folder in ("a", "b", "link"))
    a.mkdir()
    b.mkdir()
    link.symlink_to(a, target_is_directory=True)
    first.job_path = str(link / "out")
    second.jobout_path = str(a / "unused" / ".." / "out")
    assert _conflicts(bunch, first, a / "out")
    assert _conflicts(bunch, second, a / "out")
    index = bunch._artifact_path_index
    assert index.entry_count == 2 and len(index.by_path) == 1

    link.unlink()
    link.symlink_to(b, target_is_directory=True)
    assert not _conflicts(bunch, second, a / "out")
    assert _conflicts(bunch, first, a / "out")
    assert _conflicts(bunch, second, b / "out")
    assert not _conflicts(bunch, first, b / "out")
    assert index.entry_count == len(index.by_path) == 2
    first.job_path = None
    second.jobout_path = None
    assert index.entry_count == 0
    assert not index.by_path and not index.symlink_fields


@settings(max_examples=48, deadline=None)
@given(
    st.lists(
        st.tuples(
            st.integers(0, 1),
            st.sampled_from(("job_path", "jobout_path", "orvix_info_path")),
            st.sampled_from((None, "a", "b", "sub/../a", "sub/../b", "a b", "作业")),
        ),
        min_size=1,
        max_size=30,
    )
)
def test_incremental_updates_match_a_full_owner_lookup(changes):
    bunch, _, first, second = _tree()
    bunch._artifact_path_index = index = ArtifactPathIndex(bunch)
    with TemporaryDirectory() as tmp:
        current = {}
        for actor, field, name in changes:
            task = (first, second)[actor]
            value = str(Path(tmp, name)) if name is not None else None
            setattr(task, field, value)
            if value is None:
                current.pop((actor, field), None)
            else:
                current[actor, field] = Path(value).resolve()
            assert index.entry_count == len(current)
            assert len(index.by_path) == len(set(current.values()))
            for i, owner in enumerate((first, second)):
                for path in set(current.values()):
                    other = any(j != i and p == path for (j, _), p in current.items())
                    assert index.conflicts(owner, {path}) == other


def test_current_and_terminal_references_are_retained(tmp_path):
    bunch, _, first, second = _tree()
    path = tmp_path / "shared.job"
    first.job_path = str(path)
    assert _conflicts(bunch, second, path)
    assert not _conflicts(bunch, first, path)

    # Status alone does not release an artifact reference.
    first.jobout_path = str(tmp_path / "other.out")
    first.state.node_status = first.state.node_status.complete
    assert _conflicts(bunch, second, path)
    first.clear_current_attempt()
    assert not _conflicts(bunch, second, path)


def test_direct_path_changes_and_tree_edits_invalidate_or_update(tmp_path):
    bunch, flow, first, second = _tree()
    old = tmp_path / "old"
    new = tmp_path / "new"
    first.job_path = str(old)
    assert _conflicts(bunch, second, old)
    first.job_path = str(new)
    assert not _conflicts(bunch, second, old)
    assert _conflicts(bunch, second, new)

    replacement = Task("first")
    replacement.jobout_path = str(old)
    flow.update_child(first, replacement)
    assert _conflicts(bunch, second, old)
    assert not _conflicts(bunch, second, new)
    flow.delete_child(replacement)
    assert not _conflicts(bunch, second, old)
    replacement.job_path = str(new)
    assert not _conflicts(bunch, second, new)


def test_path_update_failure_keeps_old_index_entry(tmp_path):
    bunch, _, first, second = _tree()
    old = tmp_path / "old"
    first.job_path = str(old)
    assert _conflicts(bunch, second, old)
    with pytest.raises(ValueError):
        first.job_path = "bad\x00path"
    assert first.job_path == str(old)
    assert _conflicts(bunch, second, old)


def test_flow_replace_and_restored_tree_rebuild(tmp_path):
    bunch, _, first, second = _tree()
    path = tmp_path / "used"
    first.orvix_info_path = str(path)
    assert _conflicts(bunch, second, path)
    bunch.delete_flow("f")
    assert bunch._artifact_path_index is None
    restored = bunch.add_flow(Flow("f"))
    restored_task = restored.add_task(Task("restored"))
    restored_task.job_path = str(path)
    probe = restored.add_task(Task("probe"))
    assert _conflicts(bunch, probe, path)


def test_replace_command_drops_old_flow_references(tmp_path):
    bunch, _, first, second = _tree()
    path = tmp_path / "old"
    first.job_path = str(path)
    assert _conflicts(bunch, second, path)
    new = Flow("f")
    new.add_task(Task("replacement"))
    payload = export_definition(new).model_dump(mode="json")
    result = Scheduler(bunch).run_command_replace(
        ReplaceCommand(target_path="/f", flow_bytes=json.dumps(payload).encode())
    )
    assert result.flag == 0
    assert bunch._artifact_path_index is None
    assert not _conflicts(bunch, bunch.find_node("/f/replacement"), path)
    first.job_path = str(tmp_path / "stale")
    assert not _conflicts(bunch, bunch.find_node("/f/replacement"), tmp_path / "stale")


def test_symlink_target_change_is_rechecked(tmp_path):
    bunch, _, first, second = _tree()
    target_one = tmp_path / "one"
    target_two = tmp_path / "two"
    target_one.mkdir()
    target_two.mkdir()
    link = tmp_path / "link"
    link.symlink_to(target_one, target_is_directory=True)
    first.job_path = str(link / "job")
    assert _conflicts(bunch, second, target_one / "job")
    link.unlink()
    link.symlink_to(target_two, target_is_directory=True)
    assert not _conflicts(bunch, second, target_one / "job")
    assert _conflicts(bunch, second, target_two / "job")


def test_restore_from_dictionary_builds_index_from_retained_paths(tmp_path):
    bunch, _, first, _ = _tree()
    path = tmp_path / "job"
    first.job_path = str(path)
    restored = Bunch.from_dict(bunch.to_dict())
    assert restored._artifact_path_index is None
    owner = restored.find_node("/f/second")
    assert _conflicts(restored, owner, path)


def test_checkpoint_restore_rebuilds_retained_paths(tmp_path):
    bunch, _, first, _ = _tree()
    path = tmp_path / "job"
    first.job_path = str(path)
    document = capture_checkpoint(bunch)
    restored = restore_checkpoint(document)
    assert restored._artifact_path_index is None
    assert _conflicts(restored, restored.find_node("/f/second"), path)

    manager = CheckpointManager(bunch=Bunch(), checkpoint_file=tmp_path / "state")
    manager._restore_into_bunch(document.model_dump())
    assert manager.bunch._artifact_path_index is not None
    assert _conflicts(manager.bunch, manager.bunch.find_node("/f/second"), path)


def test_three_path_kinds_and_normalization(tmp_path):
    bunch, _, first, second = _tree()
    first.job_path = str(tmp_path / "a" / ".." / "job")
    first.jobout_path = str(tmp_path / "out")
    first.orvix_info_path = str(tmp_path / "info")
    for name in ("job", "out", "info"):
        assert _conflicts(bunch, second, Path(tmp_path, name))


def test_duplicate_references_keep_remaining_owner(tmp_path):
    bunch, _, first, second = _tree()
    path = tmp_path / "same"
    first.job_path = str(path)
    first.jobout_path = str(path)
    assert _conflicts(bunch, second, path)
    first.job_path = None
    assert _conflicts(bunch, second, path)
    first.jobout_path = None
    assert not _conflicts(bunch, second, path)
