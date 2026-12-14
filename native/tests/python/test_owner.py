"""The selected core is per server and no deployment switch occurs implicitly."""

from concurrent.futures import ThreadPoolExecutor
from datetime import datetime
from threading import Barrier
from types import SimpleNamespace
import sys

import pytest
import takler_core_native as native

from takler.core import Bunch, HaltCause, NodeStatus, ServerStatus
from takler.core.bunch import ServerState
from takler.protocol.commands import ServerHaltCommand, ServerResumeCommand
from takler.server import TaklerServer
from takler.server.scheduler import Scheduler


@pytest.mark.parametrize("selection", [None, "rust"])
def test_two_servers_distinct_engines_and_same_public_references(
    monkeypatch, tmp_path, selection
):
    if selection is None:
        monkeypatch.delenv("TAKLER_CORE_BACKEND", raising=False)
    else:
        monkeypatch.setenv("TAKLER_CORE_BACKEND", selection)
    first, second = (TaklerServer(checkpoint_file=tmp_path / n) for n in ("a", "b"))
    one = first.scheduler.core_backend
    assert one.name == "rust" and one.state_owner == "takler_core_native.LiveCore"
    assert one.tree is first.bunch._native_tree
    assert isinstance(one.tree.core, native.LiveCore)
    assert one.tree is not second.bunch._native_tree
    assert one.tree.core.paths() == []
    a, b = [s.bunch.add_flow("f") for s in (first, second)]
    first_task, other = a.add_task("job"), b.add_task("job")
    g = first.bunch.add_flow("g")
    peer = g.add_task("job")
    g.begin()
    a.begin()
    assert first_task._native_ref.tree is peer._native_ref.tree is one.tree
    assert "try_no" not in vars(first_task)
    assert "node_status" not in vars(first_task.state)
    assert "_host_service" not in vars(first.bunch)
    assert (
        first.scheduler.run_command_server_halt(ServerHaltCommand()).status == "halted"
    )
    assert one.tree.core.service() == (["manual"], True, False)
    assert second.bunch.server_state.status is ServerStatus.running
    first.scheduler.run_command_server_resume(ServerResumeCommand())
    monkeypatch.setenv("TAKLER_CORE_BACKEND", "python")
    first.scheduler._process_flow("f", a, datetime.now())
    assert first_task.state.node_status is NodeStatus.submitted
    assert first_task.try_no == 1 and not other.try_no
    with pytest.raises(RuntimeError, match="cannot change backend"):
        Scheduler(first.bunch)
    assert first.scheduler.core_backend is one
    assert (
        TaklerServer(checkpoint_file=tmp_path / "fresh").scheduler.core_backend.name
        == "python"
    )


@pytest.mark.parametrize("module", [None, SimpleNamespace(SERVICE_API=-1)])
def test_default_rejects_unavailable_core_before_server_writes(
    monkeypatch, tmp_path, module
):
    monkeypatch.delenv("TAKLER_CORE_BACKEND", raising=False)
    monkeypatch.setitem(sys.modules, "takler_core_native", module)
    monkeypatch.chdir(tmp_path)
    checkpoint = tmp_path / "server.check"
    checkpoint.write_bytes(b"existing state")
    with pytest.raises(RuntimeError, match="takler-core-native"):
        TaklerServer(checkpoint_file=checkpoint)
    assert list(tmp_path.iterdir()) == [checkpoint]
    assert checkpoint.read_bytes() == b"existing state"


@pytest.mark.parametrize("version", [1, 2, 3])
def test_legacy_or_incomplete_service_wheel_cannot_bind(monkeypatch, version):
    monkeypatch.setenv("TAKLER_CORE_BACKEND", "rust")
    root = Bunch()
    t = root.add_flow("f").add_task("t")
    before = root.to_dict()
    bad = SimpleNamespace(**vars(native))
    bad.SERVICE_API = version
    if version == 3:
        bad.LiveCore = object
    monkeypatch.setitem(sys.modules, "takler_core_native", bad)
    with pytest.raises(RuntimeError, match="incompatible"):
        Scheduler(root)
    assert root.to_dict() == before
    assert "_native_tree" not in vars(root) and "_query_tracker" not in vars(root)
    assert "_native_ref" not in vars(t)


def test_invalid_paused_builder_cannot_resume_until_repaired(monkeypatch):
    monkeypatch.setenv("TAKLER_CORE_BACKEND", "rust")
    root = Bunch()
    flow = root.add_flow("f")
    first = flow.add_task("job")
    second = flow.add_task("copy")
    second.name = first.name
    with pytest.raises(ValueError, match="duplicate_name"):
        Scheduler(root)
    assert "_native_tree" not in vars(root)
    root.server_state = ServerState.from_causes([HaltCause.checkpoint_failure])
    scheduler = Scheduler(root)
    tree = scheduler.core_backend.tree
    assert tree.quarantined and tree.core.paths() == []
    assert scheduler.run_command_server_resume(ServerResumeCommand()).flag == 33
    with pytest.raises(ValueError, match="duplicate_name"):
        root.server_state = ServerState()
    assert root.server_state.status is ServerStatus.halted
    second.name = "copy"
    root.server_state = ServerState()
    assert not tree.quarantined
    assert first._native_ref.tree is second._native_ref.tree is tree


def test_root_pool_is_shared_and_manual_edits_use_the_engine(monkeypatch):
    monkeypatch.setenv("TAKLER_CORE_BACKEND", "rust")
    root = Bunch("root")
    pool = root.add_limit("pool", 2)
    flow = root.add_flow("f")
    task = flow.add_task("job")
    task.add_in_limit("pool", "/root", tokens=2)
    scheduler = Scheduler(root)
    assert pool._native_ref.tree is scheduler.core_backend.tree
    pool.increment(1, "/external")
    assert pool.node_paths == {"/external"}
    assert "node_paths" not in vars(pool)
    flow.begin()
    list(scheduler.core_backend.flow_work(scheduler, "f", flow, datetime.now()))
    assert task.try_no == 0
    pool.decrement(1, "/external")
    list(scheduler.core_backend.flow_work(scheduler, "f", flow, datetime.now()))
    assert pool.value == 2 and pool.node_paths == {"/f/job"}
    task.complete()
    assert not pool.value and not pool.node_paths


def test_foreign_observer_can_read_while_scheduler_releases_gil(monkeypatch):
    monkeypatch.setenv("TAKLER_CORE_BACKEND", "rust")
    bunch = Bunch()
    flow = bunch.add_flow("f")
    for index in range(150):
        flow.add_task("t" + str(index)).suspend()
    flow.begin()
    scheduler = Scheduler(bunch)
    barrier = Barrier(2, timeout=4)

    def observe():
        barrier.wait()
        for i in range(3000):
            task = flow.children[i % len(flow.children)]
            assert task.state.suspended
            assert task.try_no == 0
            assert bunch.server_state.status is ServerStatus.running

    with ThreadPoolExecutor(max_workers=1) as pool:
        observer = pool.submit(observe)
        barrier.wait()
        for _ in range(80):
            scheduler._process_flow("f", flow, datetime.now())
        observer.result(timeout=6)
    assert not scheduler.core_backend.tree.core.pending()
