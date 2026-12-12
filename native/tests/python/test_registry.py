"""Publication is atomic, including failures before any native handle exists."""

import pytest
import takler_core_native as native

from takler._native.tree import LiveTree
from takler.core import Bunch, Flow
from takler.server import TaklerServer


def live(bunch):
    return getattr(bunch, "_native_tree", None) or LiveTree(bunch, native)


def test_register_original_objects(monkeypatch):
    monkeypatch.setenv("TAKLER_CORE_BACKEND", "rust")
    server = TaklerServer()
    tree = live(server.bunch)
    flow = Flow("sample")
    g = flow.add_container("group")
    task = g.add_task("before")
    assert server.bunch.add_flow(flow) is flow
    assert tree.nodes == [flow, g, task]
    assert task._native_ref.resolve() is task
    assert task._native_ref.tree is tree
    assert tree.core.counts()[0] == 1
    assert tree.core.paths() == ["/sample", "/sample/group", "/sample/group/before"]
    late = server.bunch.add_flow("late")
    initial = tree.core
    tasks = [late.add_task(f"t{i}") for i in range(50)]
    assert tree.core is initial and tree.dirty
    assert tree.flush() is not initial
    assert tree.nodes == [flow, g, task, late, *tasks]
    assert all(t._native_ref.resolve() is t for t in tasks)


def test_failed_replacement_leaves_old_registry():
    bunch = Bunch()
    flow = bunch.add_flow("f")
    saved = flow.add_task("saved")
    tree = live(bunch)
    previous, ref = tree.core, saved._native_ref
    invalid = Flow("f")
    child = invalid.add_task("bad/name")
    with pytest.raises(ValueError):
        bunch.add_flow(invalid)
    assert bunch.find_flow("f") is flow and tree.core is previous
    assert ref.resolve() is saved and saved._native_ref is ref
    assert invalid.bunch is None
    assert all("_native_ref" not in vars(n) for n in (invalid, child))
    invalid.children.append(child)
    with pytest.raises(ValueError, match="once"):
        bunch.add_flow(invalid)
    assert saved._native_ref is ref


def test_cross_instance_publication_is_rejected():
    first, second = Bunch(), Bunch()
    flow = first.add_flow("f")
    task = flow.add_task("worker")
    one = live(first)
    two = live(second)
    with pytest.raises(ValueError, match="another Bunch"):
        second.add_flow(flow)
    assert one.nodes == [flow, task] and two.nodes == []
    assert task._native_ref.resolve() is task and flow.bunch is first
    with pytest.raises(ValueError, match="owner"):
        LiveTree(first, native)
