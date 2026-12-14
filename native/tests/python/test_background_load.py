"""Only a complete detached initial registration may become visible."""

import asyncio
from threading import Event, get_ident

import pytest

from takler._native import loading
from takler.core import Bunch, Flow, NodeStatus
from takler.protocol.commands import BeginCommand, Command, LoadCommand, SuspendCommand
from takler.protocol.query_v1 import PageRequest
from takler.serialization import export_definition
from takler.server.handlers import CommandHandlers
from takler.server.scheduler import Scheduler


def definition(trigger="/large/source:step >= 1", count=1):
    flow = Flow("large")
    flow.add_task("source").add_meter("step", 0, 10)
    for i in range(count):
        flow.add_task("t" + str(i)).add_trigger(trigger)
    return LoadCommand(flow_bytes=export_definition(flow).model_dump_json().encode())


@pytest.fixture
def handler(monkeypatch):
    monkeypatch.setenv("TAKLER_CORE_BACKEND", "rust")
    monkeypatch.setattr(loading, "MIN_BACKGROUND_BYTES", 0)
    return CommandHandlers(Scheduler(Bunch()))


@pytest.mark.parametrize("finish", ["publish", "cancel", "interleave", "duplicate"])
def test_detached_work_never_owns_the_live_writer(handler, monkeypatch, finish):
    active, release = Event(), Event()
    loop_thread = get_ident()
    scheduler = handler.scheduler
    original = loading._build
    root = scheduler.bunch
    version = scheduler.version_store.pin()
    registry = root._native_tree

    def wait(*args):
        assert get_ident() != loop_thread
        active.set()
        assert release.wait(timeout=4)
        return original(*args)

    monkeypatch.setattr(loading, "_build", wait)

    async def scenario():
        pending = asyncio.create_task(handler.handle(Command.LOAD, definition()))
        try:
            assert await asyncio.to_thread(active.wait, 3)
            assert not scheduler.query_state_lock.locked()
            assert scheduler.version_store.pin() is version
            assert not root.flows
            if finish == "interleave":
                original_flow = root.add_flow("earlier")
            if finish == "duplicate":
                original_flow = root.add_flow("large")
            if finish == "cancel":
                pending.cancel()
                await asyncio.sleep(0)
        finally:
            release.set()
        if finish == "cancel":
            with pytest.raises(asyncio.CancelledError):
                await pending
            assert not root.flows and scheduler.version_store.pin() is version
            return
        response = await pending
        if finish == "duplicate":
            assert response.flag == 14
            assert root.find_flow("large") is original_flow
            return
        if finish == "interleave":
            assert root.find_flow("earlier") is original_flow
        assert response.flag == 0
        assert registry is root._native_tree
        consumer = root.find_node("/large/t0")
        assert consumer._native_ref.tree is registry and consumer.get_bunch() is root
        assert not consumer.trigger_expression.evaluate()
        current = scheduler.version_store.pin()
        assert current.state_version == scheduler.query_changes.revision
        assert current.native.revision == current.state_version
        assert "/large/t0" in current.index and "/large/t0" not in version.index
        root.find_node("/large/source").set_meter("step", 1)
        assert consumer.trigger_expression.evaluate()
        assert (
            await handler.handle(Command.BEGIN, BeginCommand(flow_name="large"))
        ).flag == 0
        assert consumer.state.node_status is NodeStatus.queued

    asyncio.run(asyncio.wait_for(scenario(), timeout=6))


@pytest.mark.parametrize(
    "trigger", ["invalid ??", "/missing == complete", "/large/source:missing == 1"]
)
def test_native_validation_precedes_registration(handler, trigger):
    version = handler.scheduler.version_store.pin()
    reply = asyncio.run(handler.handle(Command.LOAD, definition(trigger)))
    assert reply.flag == 15
    assert not handler.scheduler.bunch.flows
    assert handler.scheduler.version_store.pin() is version


def test_bulk_commit_allows_fixed_readers_and_serializes_writers(handler):
    async def scenario():
        server = handler.scheduler
        assert (await handler.handle(Command.LOAD, definition(count=650))).flag == 0
        previous = server.version_store.pin()
        begin = asyncio.create_task(
            handler.handle(Command.BEGIN, BeginCommand(flow_name="large"))
        )
        while not server.version_store._assembling:
            assert not begin.done()
            await asyncio.sleep(0)
        suspend = asyncio.create_task(
            handler.handle(Command.SUSPEND, SuspendCommand(node_paths=["/large/t1"]))
        )
        await asyncio.sleep(0)
        assert not suspend.done()
        assert server.query_state_lock.locked()
        assert server.version_store.pin_summary() is previous
        page = await server.query_service.page(
            PageRequest(
                kind="page_request", schema_version=1, depth=0, field_groups=["summary"]
            )
        )
        assert page.base_revision == previous.state_version
        assert (await begin).flag == (await suspend).flag == 0
        assert server.version_store.pin().state_version == previous.state_version + 2
        assert server.bunch.find_node("/large/t1").is_suspended()
        assert not server.query_changes._depth
        server.query_service.close()

    asyncio.run(asyncio.wait_for(scenario(), timeout=8))


def test_builtin_controls_use_native_effects_and_overrides_keep_snapshots(
    handler, monkeypatch
):
    from takler.protocol.commands import ResumeCommand
    from takler.server import batch
    from unittest.mock import Mock

    root = handler.scheduler.bunch
    flow = root.add_flow("job")
    task = flow.add_task("a")
    root._native_tree.flush()
    calls = Mock(wraps=batch._snapshot)
    monkeypatch.setattr(batch, "_snapshot", calls)

    def effect(op, request):
        return op(request).results[0].effect

    scheduler = handler.scheduler
    begin = BeginCommand(flow_name="job")
    assert effect(scheduler.run_command_begin, begin) == "applied"
    assert effect(scheduler.run_command_begin, begin) == "none"
    suspend = SuspendCommand(node_paths=[task.node_path])
    resume = ResumeCommand(node_paths=[task.node_path])
    assert effect(scheduler.run_command_suspend, suspend) == "applied"
    assert effect(scheduler.run_command_suspend, suspend) == "none"
    assert effect(scheduler.run_command_resume, resume) == "applied"
    calls.assert_not_called()
    monkeypatch.setattr(task, "suspend", lambda: None)
    assert effect(scheduler.run_command_suspend, suspend) == "none"
    assert calls.call_count == 2


@pytest.mark.parametrize("observer", ["loop", "class_scan", "instance_scan"])
def test_loop_wrapper_keeps_effects_bounded_but_target_overrides_do_not(
    handler, monkeypatch, observer
):
    from unittest.mock import Mock

    from takler.protocol.commands import ResumeCommand
    from takler.server import batch

    scheduler = handler.scheduler
    for name in ("a", "b"):
        scheduler.bunch.add_flow(name).add_task("task")
    scheduler.bunch._native_tree.flush()
    snapshot = Mock(wraps=batch._snapshot)
    monkeypatch.setattr(batch, "_snapshot", snapshot)
    # Both the installed capacity observer (class) and the service loop
    # diagnostic (instance) instrument scheduling, outside these controls.
    if observer == "loop":
        original = Scheduler.run

        async def measured(self):
            return await original(self)

        monkeypatch.setattr(Scheduler, "run", measured)
    else:
        owner = Scheduler if observer == "class_scan" else scheduler
        scan = owner._flow_work

        def counted(*args):
            yield from scan(*args)

        monkeypatch.setattr(owner, "_flow_work", counted)
    begin = scheduler.run_command_begin(BeginCommand())
    assert [r.effect for r in begin.results] == ["applied", "applied"]
    suspend = SuspendCommand(node_paths=["/b/task", "/b/task"])
    held = scheduler.run_command_suspend(suspend)
    assert [r.effect for r in held.results] == ["applied", "none"]
    resume = ResumeCommand(node_paths=["/b/task"])
    assert scheduler.run_command_resume(resume).results[0].effect == "applied"
    snapshot.assert_not_called()

    # An instance override of target lookup can change another object.
    monkeypatch.setattr(
        scheduler, "_find_node_or_raise", lambda _: scheduler.bunch.find_node("/a/task")
    )
    result = scheduler.run_command_suspend(SuspendCommand(node_paths=["/b/task"]))
    assert result.results[0].effect == "applied"
    assert snapshot.call_count == 2
    assert scheduler.bunch.find_node("/a/task").is_suspended()
    assert not scheduler.bunch.find_node("/b/task").is_suspended()


def encoded(flow):
    return LoadCommand(flow_bytes=export_definition(flow).model_dump_json().encode())


def test_append_preserves_attempts_claims_and_frozen_views(handler):
    from takler.serialization.checkpoint import restore_checkpoint

    async def scenario():
        s = handler.scheduler
        tree = s.bunch._native_tree
        first = Flow("first")
        first.add_limit("slots", 1)
        first.add_task("running").add_in_limit("slots")
        assert not (await handler.handle(Command.LOAD, encoded(first))).flag
        assert not (await handler.handle(Command.BEGIN, BeginCommand())).flag
        task = s.bunch.find_node("/first/running")
        task.run()
        ticket = (task.attempt_id, task.job_password, task.definition_generation)
        pool = task.get_flow().find_limit("slots")
        core, ref = tree.core, task._native_ref
        old = s.version_store.pin()

        next_flow = Flow("next")
        child = next_flow.add_task("t")
        child.add_trigger("/first/running == complete")
        child.add_in_limit("slots", node_path="/first")
        child.add_meter("progress", 1, 10)
        child.add_event("ready", True)
        reply = await handler.handle(Command.LOAD, encoded(next_flow))
        assert not reply.flag, reply.message
        assert tree.core is core and task._native_ref is ref
        assert ref.resolve() is task
        assert ticket == (
            task.attempt_id,
            task.job_password,
            task.definition_generation,
        )
        assert pool.node_paths == {task.node_path}
        other = s.bunch.find_node("/next/t")
        assert other.in_limit_manager.in_limit_list[0].limit is pool
        assert other.definition_generation == other.get_flow().definition_generation
        assert other.definition_generation and other.definition_generation != ticket[-1]
        assert not other.trigger_expression.evaluate()
        new = s.version_store.pin()
        assert new.state_version == old.state_version + 1 == s.query_changes.revision
        assert new.native.revision == new.state_version
        assert new.node(task.node_path) is old.node(task.node_path)
        assert "/next/t" in new.index and "/next" not in old.index
        restored = restore_checkpoint(new.checkpoint_document())
        assert restored.find_node("/first/running").attempt_id == task.attempt_id
        assert (
            restored.find_node("/next/t").definition_generation
            == other.definition_generation
        )
        assert not (
            await handler.handle(Command.BEGIN, BeginCommand(flow_name="next"))
        ).flag
        assert not core.ready(other._native_ref.index)
        task.complete()
        assert other.trigger_expression.evaluate() and core.ready(
            other._native_ref.index
        )
        other.run()
        assert pool.node_paths == {"/next/t"}
        assert old.native.state(task.node_path)[0] == "submitted"

    asyncio.run(scenario())


@pytest.mark.parametrize("failure", ["duplicate", "claim", "trigger", "syntax"])
def test_append_rejection_leaves_no_handles_or_journal(handler, failure):
    async def scenario():
        s = handler.scheduler
        assert not (await handler.handle(Command.LOAD, definition())).flag
        tree = s.bunch._native_tree
        old = s.version_store.pin()
        before = tree.serial, tuple(tree.nodes), len(tree.components)
        candidate = Flow("large" if failure == "duplicate" else "invalid")
        task = candidate.add_task("bad")
        if failure == "claim":
            task.add_in_limit("missing", "/large")
        if failure == "trigger":
            task.add_trigger("/missing == complete")
        if failure == "syntax":
            task.add_trigger("/// ???", parse=False)
        result = await handler.handle(Command.LOAD, encoded(candidate))
        assert result.flag == (14 if failure == "duplicate" else 15)
        assert s.version_store.pin() is old
        assert before == (tree.serial, tuple(tree.nodes), len(tree.components))
        assert list(s.bunch.flows) == ["large"]
        assert not tree.core.commit()
        assert not (await handler.handle(Command.LOAD, encoded(Flow("invalid")))).flag

    asyncio.run(scenario())


@pytest.mark.parametrize("cancel", [True, False])
def test_staged_append_allows_live_mutation_and_drains_on_cancel(
    handler, monkeypatch, cancel
):
    entered, release = Event(), Event()
    original = loading._addition

    def blocked(*args):
        stage = original(*args)
        entered.set()
        assert release.wait(5)
        return stage

    async def scenario():
        s = handler.scheduler
        assert not (await handler.handle(Command.LOAD, definition())).flag
        previous = s.version_store.pin()
        monkeypatch.setattr(loading, "_addition", blocked)
        pending = asyncio.create_task(
            handler.handle(Command.LOAD, encoded(Flow("later")))
        )
        try:
            assert await asyncio.to_thread(entered.wait, 3)
            assert not s.query_state_lock.locked()
            assert s.bunch.find_flow("later") is None
            if cancel:
                pending.cancel()
                await asyncio.sleep(0)
                assert not pending.done()
            else:
                reply = await handler.handle(
                    Command.SUSPEND, SuspendCommand(node_paths=["/large/source"])
                )
                assert not reply.flag
        finally:
            release.set()
        if cancel:
            with pytest.raises(asyncio.CancelledError):
                await pending
            assert s.version_store.pin() is previous and "later" not in s.bunch.flows
        else:
            assert not (await pending).flag
            current = s.version_store.pin()
            assert "later" in s.bunch.flows
            assert current.native.state("/large/source")[1] is True
            assert not previous.native.state("/large/source")[1]

    asyncio.run(scenario())


@pytest.mark.parametrize("size", [1, 254, 255, 510, 620])
def test_append_respects_shard_boundaries_and_preorder(handler, size, monkeypatch):
    async def scenario():
        s = handler.scheduler
        assert not (await handler.handle(Command.LOAD, definition(count=size))).flag
        store = s.version_store
        old = store.pin()
        projected = []
        original = store._label

        def label(row):
            projected.append(row.path)
            return original(row)

        monkeypatch.setattr(store, "_label", label)
        flow = Flow("new")
        for i in range(265):
            flow.add_task(f"added{i}")
        assert not (await handler.handle(Command.LOAD, encoded(flow))).flag
        version = s.version_store.pin()
        assert version.node("/").children == ("/large", "/new")
        assert tuple(version.index) == (
            "/",
            *(node.node_path for node in s.bunch._native_tree.nodes),
        )
        assert all(version.node(p) is old.node(p) for p in old.index if p != "/")
        assert [row.path for row in version.iter_nodes()] == list(version.index)
        assert projected == ["/", "/new", *(f"/new/added{i}" for i in range(265))]
        assert version.native.changed in {266, 267}
        assert old.native.revision < version.native.revision
        with pytest.raises(KeyError):
            old.native.state("/new")
        store.rebuild(state_version=version.state_version)
        rebuilt = store.pin()
        assert rebuilt.retained_bytes == version.retained_bytes
        assert rebuilt.native.retained == version.native.retained
        assert rebuilt.native.upserts(list(version.index)) == version.native.upserts(
            list(version.index)
        )
        assert rebuilt.nodes == version.nodes and rebuilt.secrets == version.secrets
        assert all(
            len(rows) == len(private)
            for rows, private in zip(version.nodes, version.secrets, strict=True)
        )

    asyncio.run(scenario())


def test_older_fixed_reader_falls_back_and_new_one_rejects_bad_order(
    handler, monkeypatch
):
    from takler.serialization import version

    class EarlierFixed:
        def __init__(self, source):
            self.source = source

        def __getattr__(self, name):
            if name == "append_public":
                raise AttributeError(name)
            return getattr(self.source, name)

    async def scenario():
        server = handler.scheduler
        store = server.version_store
        assert not (await handler.handle(Command.LOAD, definition())).flag
        old = store.pin()
        original = version.reader
        monkeypatch.setattr(
            version, "reader", lambda core: EarlierFixed(original(core))
        )
        flow = Flow("extra")
        flow.add_task("t")
        assert not (await handler.handle(Command.LOAD, encoded(flow))).flag
        new = store.pin()
        assert new.native.changed == len(new.index)
        source = server.core_backend.tree.core.pin()
        labels = [store._label(new.node(p)) for p in ("/", "/extra", "/extra/t")]
        generated = source.append_public(new.state_version, labels, old.native)
        assert generated.retained == new.native.retained
        assert generated.upserts(list(new.index)) == new.native.upserts(list(new.index))
        labels[1:] = reversed(labels[1:])
        with pytest.raises(ValueError, match="suffix order"):
            source.append_public(new.state_version, labels, old.native)
        assert store.pin() is new

    asyncio.run(scenario())


async def _begin_during_save(handler, tmp_path, monkeypatch):
    from unittest.mock import Mock

    from takler.server.checkpoint import CheckpointManager

    server = handler.scheduler
    store = server.version_store
    manager = CheckpointManager(server.bunch, checkpoint_file=tmp_path / "state")
    server.checkpoint_manager = manager
    manager.query_scheduler = server
    assert not (await handler.handle(Command.LOAD, definition(count=650))).flag
    previous = store.pin()
    install = Mock(wraps=store.install_prepared)
    monkeypatch.setattr(store, "install_prepared", install)
    begin = asyncio.create_task(handler.handle(Command.BEGIN, BeginCommand()))
    while not store._assembling:
        assert not begin.done()
        await asyncio.sleep(0)
    return manager, previous, install, begin


@pytest.mark.parametrize("outcome", ["saved", "failed", "recovered"])
def test_checkpoint_outcome_joins_bulk_commit(handler, tmp_path, monkeypatch, outcome):
    async def scenario():
        server = handler.scheduler
        store = server.version_store
        manager, previous, install, begin = await _begin_during_save(
            handler, tmp_path, monkeypatch
        )
        if outcome != "saved":
            manager._record_outcome(1, False, False, "", "storage full")
            assert server.server_status_response().status == "halted"
        saved_at = "2026-12-13T05:42:00+00:00"
        if outcome != "failed":
            manager._record_outcome(2, True, True, saved_at, None)
        assert store.pin_summary() is previous
        assert previous.public_node("/")["server_status"]["status"] == "running"
        assert not (await begin).flag
        install.assert_called_once()
        current = store.pin()
        assert previous.state_version + 1 == current.state_version
        assert current.state_version == server.query_changes.revision
        assert current.state_version == current.native.revision
        assert current.native.state("/large/t0")[0] == "queued"
        root = current.public_node("/")["server_status"]
        expected = "halted" if outcome == "failed" else "running"
        assert root["status"] == expected
        assert root.get("last_checkpoint_at") == (
            None if outcome == "failed" else saved_at
        )
        assert current.checkpoint_document().runtime.server_state.status == expected
        assert not store._pending and not store._needs_rebuild
        assert not server.query_changes._depth and not server.query_revision % 2
        server.query_service.close()

    asyncio.run(asyncio.wait_for(scenario(), timeout=8))


@pytest.mark.parametrize("interruption", ["cancel", "edit", "invalidate"])
def test_checkpoint_refresh_survives_abandoned_projection(
    handler, tmp_path, monkeypatch, interruption
):
    async def scenario():
        server = handler.scheduler
        store = server.version_store
        manager, before, install, begin = await _begin_during_save(
            handler, tmp_path, monkeypatch
        )
        manager._record_outcome(1, False, False, "", "storage full")
        if interruption == "cancel":
            begin.cancel()
            with pytest.raises(asyncio.CancelledError):
                await begin
        else:
            if interruption == "edit":
                server.bunch.find_node("/large/t0").suspend()
            else:
                server.notify_query_change("/", invalidate=True)
            assert not (await begin).flag
        install.assert_not_called()
        current = store.pin()
        assert current.state_version == before.state_version + 1
        assert current.native.state("/large/t0")[1] is (interruption == "edit")
        assert current.public_node("/")["server_status"]["status"] == "halted"
        assert not store._assembling and not store._refresh_root
        assert not store._pending and not store._needs_rebuild
        assert not server.query_changes._depth and not server.query_revision % 2
        server.query_service.close()

    asyncio.run(asyncio.wait_for(scenario(), timeout=8))
