"""Revocation, same-path installation, recovery and reference lifetime."""

import gc
import weakref

import pytest
import takler_core_native as native

from takler._native.tree import LiveTree
from takler.core import Bunch, Flow, NodeStatus
from takler.exceptions import FlowStateError
from takler.protocol.commands import ReplaceCommand
from takler.serialization import export_definition
from takler.server.checkpoint import CheckpointManager
from takler.server.flow_replace import replace_flow
from takler.tasks.shell import ShellScriptTask


def definition():
    flow = Flow("f")
    task = flow.add_task("t")
    task.add_meter("value", 0, 7)
    return flow


@pytest.mark.parametrize("action", ["delete", "register", "replace", "restore"])
def test_revoked_handle_cannot_write_replacement(action, tmp_path):
    b = Bunch()
    f = b.add_flow(definition())
    old = f.children[0]
    f.begin()
    f.suspend()
    tree = LiveTree(b, native)
    handle = old._native_ref
    old_meter = old.meters[0]
    if action == "delete":
        assert b.delete_flow(f) is f
        b.add_flow(definition())
    elif action == "register":
        b.add_flow(definition())
    elif action == "replace":
        cmd = ReplaceCommand(
            target_path="/f",
            flow_bytes=export_definition(definition()).model_dump_json().encode(),
        )
        assert replace_flow(b, cmd).flag == 0
        assert b.find_flow("f").state.suspended
    else:
        manager = CheckpointManager(b, checkpoint_file=tmp_path / "checkpoint")
        assert manager.write_checkpoint()
        assert manager.restore()
    current = b.find_node("/f/t")
    assert current is not old and current._native_ref.tree is tree
    before = current.state.node_status
    assert f.bunch is None and "_native_ref" not in vars(old)
    old.state.node_status = NodeStatus.aborted
    old_meter.value = 4
    assert current.state.node_status is before and current.meters[0].value == 0
    with pytest.raises(RuntimeError, match="detached"):
        handle.command("suspend")
    assert not current.state.suspended
    old_weak = weakref.ref(old)
    del old, f
    gc.collect()
    assert old_weak() is None


def test_stale_installation_and_foreign_child():
    b = Bunch()
    f = b.add_flow(definition())
    tree = LiveTree(b, native)
    staged = tree.prepare({"f": definition()})
    f.suspend()
    with pytest.raises(FlowStateError, match="changed"):
        tree.activate(staged)
    assert b.find_flow("f") is f and f.state.suspended
    foreign = Bunch()
    other = foreign.add_flow("g")
    LiveTree(foreign, native)
    with pytest.raises(FlowStateError):
        other.add_task(f.children[0])
    assert f.children[0].parent is f and not other.children


def test_close_releases_registry_and_revokes_pending_callback():
    b = Bunch()
    f = b.add_flow("f")
    job = f.add_task(ShellScriptTask("t"))
    f.begin()
    tree = LiveTree(b, native)
    job._submission_token = object()
    saved = job._native_ref
    tree.close()
    tree.close()
    assert job._submission_token is None
    assert job.state.node_status is NodeStatus.queued
    assert not tree.nodes and not tree.components
    weak = weakref.ref(tree)
    del tree
    gc.collect()
    assert weak() is None
    with pytest.raises(RuntimeError, match="detached"):
        saved.resolve()
    other = LiveTree(b, native)
    assert job._native_ref.tree is other
    with pytest.raises(RuntimeError, match="detached"):
        saved.command("suspend")
    assert not job.state.suspended


def test_edit_subtree_revokes_only_removed_objects():
    b = Bunch()
    f = b.add_flow(definition())
    tree = LiveTree(b, native)
    old = f.children[0]
    other = f.add_task("other")
    f.begin()
    other.state.suspended = True
    with pytest.raises(ValueError):
        f.update_child("t", type(old)("bad/name"))
    assert old._native_ref.resolve() is old
    current = type(old)("t")
    assert f.update_child("t", current) is old
    assert old.parent is None and "_native_ref" not in vars(old)
    old.suspend()
    assert not current.state.suspended and other.state.suspended
    assert f.delete_child("t") is current
    assert "_native_ref" not in vars(current)
    f.delete_children()
    assert "_native_ref" not in vars(other)
    assert tree.nodes == [f]
