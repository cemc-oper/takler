"""Real trusted callbacks against the registered object, without trace replay."""

import warnings
from unittest.mock import Mock

import pytest
import takler_core_native as native

from native.tests.python.test_node_api import Marker, document, registered
from takler._native.tree import LiveTree
from takler.core import Bunch, NodeContainer, NodeStatus, task
from takler.exceptions import FlowStateError, UnsupportedValueError
from takler.protocol.commands import ForceCommand, RequeueCommand
from takler.serialization import build_definition
from takler.serialization.checkpoint import restore_checkpoint
from takler.serialization.registry import using_registry
from takler.server import batch
from takler.server.scheduler import Scheduler


def test_custom_codec_and_reentrant_reports():
    log = []

    class Registered(Marker):
        def before_run(self):
            super().before_run()
            assert self.try_no == 1 and self.job_password and self.attempt_id
            self.set_event("started", True)
            log.append("before")

        def do_run(self):
            assert self.find_event("started").value
            log.append("body")
            return True

        def after_run(self):
            super().after_run()
            assert self.state.node_status is NodeStatus.submitted
            self.init("inline")
            assert self.get_flow().state.node_status is NodeStatus.active
            self.complete()
            log.append("after")

    codec = registered(Registered)
    b = Bunch()
    f = b.add_flow("f")
    f.add_task(Registered("t", "custom")).add_event("started")
    f.add_task("next").add_trigger("./t == complete")
    root = build_definition(document(b, codec), registry=codec)
    t = root.find_node("/f/t")
    f = root.find_flow("f")
    tree = LiveTree(root, native)
    f.begin()
    assert list(tree.steps(f, 8)) == [1, 1]
    assert log == ["before", "body", "after"] and t.tag == "custom"
    assert t.try_no == 1 and t.state.node_status is NodeStatus.complete
    assert root.find_node("/f/next").state.node_status is NodeStatus.submitted
    assert not tree.core.pending()
    assert document(root, codec) == document(b, codec)


def test_inline_callback_and_delegated_dependency_visit_once():
    calls = []

    class Group(NodeContainer):
        def resolve_dependencies(self):
            calls.append("group")
            return False

    @task("local")
    def local(self):
        assert self.state.node_status is NodeStatus.active
        assert self.parent.limits[0].value == 1
        calls.append("body")

    b = Bunch()
    f = b.add_flow("f")
    g = f.add_container(Group("custom"))
    blocked = g.add_task("blocked")
    limit = f.add_limit("slots", 1)
    t = f.add_task(local())
    t.add_in_limit("slots")
    next_task = f.add_task("following")
    next_task.add_in_limit("slots")
    next_task.add_trigger("./local == complete")
    tree = LiveTree(b, native)
    f.begin()
    assert list(tree.steps(f, 2)) == [1, 1, 1]
    assert calls == ["group", "body"]
    assert not blocked.try_no and t.try_no == 1
    assert limit.node_paths == {next_task.node_path}
    assert t.state.node_status is NodeStatus.complete
    assert t.submitted_at and t.started_at and t.ended_at
    next_task.complete()
    assert limit.value == 0


def test_failed_log_hook_cannot_requeue_a_first_submission(monkeypatch):
    bunch = Bunch()
    flow = bunch.add_flow("f")
    current = flow.add_task("t")
    pool = flow.add_limit("work", 1)
    current.add_in_limit("work")
    flow.begin()
    tree = LiveTree(bunch, native)
    after = current.after_run

    def reject():
        after()
        raise UnsupportedValueError("hook rejected")

    monkeypatch.setattr(current, "after_run", reject)
    with pytest.raises(UnsupportedValueError, match="hook rejected"):
        current.run()
    assert current.state.node_status is NodeStatus.submitted
    assert current.attempt_id and current.job_password
    assert pool.value == 1 and not tree.core.pending()
    current.complete()
    assert pool.value == 0


@pytest.mark.parametrize("inline", [False, True])
def test_rejected_after_hook_cannot_rewind_an_inline_report(monkeypatch, inline):
    bunch = Bunch()
    flow = bunch.add_flow("f")
    current = flow.add_task("t")
    current.add_in_limit("work")
    pool = flow.add_limit("work", 1)
    flow.begin()
    tree = LiveTree(bunch, native)
    current.run()
    previous = current.attempt_id
    after = current.after_run

    def reject():
        after()
        if inline:
            current.init("observed")
        raise UnsupportedValueError("hook rejected")

    monkeypatch.setattr(current, "after_run", reject)
    with pytest.raises(UnsupportedValueError, match="hook rejected"):
        current.run()
    assert not tree.core.pending()
    assert (current.attempt_id != previous) is inline
    assert current.try_no == (2 if inline else 1)
    assert current.state.node_status is (
        NodeStatus.active if inline else NodeStatus.submitted
    )
    assert pool.value == 1 and pool.node_paths == {current.node_path}
    current.complete()
    assert pool.value == 0


def test_outer_rejection_keeps_a_newer_nested_attempt(monkeypatch):
    bunch = Bunch()
    flow = bunch.add_flow("f")
    current = flow.add_task("t")
    flow.begin()
    tree = LiveTree(bunch, native)
    assert current.run()
    after = current.after_run
    started = []

    def retry():
        after()
        monkeypatch.setattr(current, "after_run", after)
        assert current.run()
        started.append(current.attempt_id)
        raise UnsupportedValueError("outer hook failed")

    monkeypatch.setattr(current, "after_run", retry)
    with pytest.raises(UnsupportedValueError, match="outer hook failed"):
        current.run()
    assert current.try_no == 3 and started == [current.attempt_id]
    assert current.state.node_status is NodeStatus.submitted
    assert not tree.core.pending()


def test_nested_run_competes_for_last_slot(monkeypatch):
    b = Bunch()
    f = b.add_flow("f")
    limit = f.add_limit("work", 1)
    f.add_in_limit("work")
    inside, caller = (f.add_task(n) for n in ("inside", "caller"))
    tree = LiveTree(b, native)
    f.begin()
    monkeypatch.setattr(caller, "before_run", inside.run)
    monkeypatch.setattr(caller, "do_run", lambda: pytest.fail("not authorized"))
    with pytest.raises(FlowStateError, match="capacity"):
        caller.run()
    assert caller.try_no == 0 and caller.job_password is caller.attempt_id is None
    assert inside.try_no == limit.value == 1
    assert not tree.core.pending()
    inside.complete()
    assert limit.value == 0


@pytest.mark.parametrize("hook", ["before_run", "do_run", "after_run"])
def test_unexpected_coroutine_is_closed_and_identity_rolled_back(monkeypatch, hook):
    b = Bunch()
    f = b.add_flow("f")
    t = f.add_task("t")
    tree = LiveTree(b, native)
    f.begin()

    async def unsupported():
        pytest.fail("must not run")

    with monkeypatch.context() as patch, warnings.catch_warnings():
        warnings.simplefilter("error", RuntimeWarning)
        patch.setattr(t, hook, lambda: unsupported())
        with pytest.raises(UnsupportedValueError, match="asynchronous task"):
            list(tree.steps(f, 16))
        assert t.try_no == 0 and t.attempt_id is t.job_password is None
        assert not tree.core.pending()
    assert t.run() and t.try_no == 1


def test_negative_submission_and_failing_hook_cannot_leak_preparation(monkeypatch):
    root = Bunch()
    flow = root.add_flow("f")
    t = flow.add_task("t")
    tree = LiveTree(root, native)
    flow.begin()

    def reject():
        t.abort("not started")
        return False

    monkeypatch.setattr(t, "do_run", reject)
    assert not t.run()
    assert t.aborted_reason == "not started" and t.ended_at
    assert not tree.core.pending()
    t.requeue()
    monkeypatch.setattr(t, "do_run", lambda: 1 / 0)
    with pytest.raises(ZeroDivisionError):
        list(tree.steps(flow, 1))
    assert not tree.core.pending()
    monkeypatch.setattr(t, "do_run", lambda: True)
    assert t.run()


def test_new_child_cannot_bypass_registration_during_submission(monkeypatch):
    from takler.server.scheduler import Scheduler

    root = Bunch()
    flow = root.add_flow("parent")
    pool = flow.add_limit("one", 1)
    outer = flow.add_task("outer")
    outer.add_in_limit("one")
    scheduler = Scheduler(root)
    flow.begin()
    executions = []

    def add_child():
        child = flow.add_task("inner")
        child.add_in_limit("one")
        monkeypatch.setattr(child, "do_run", lambda: executions.append("inner") or True)
        with pytest.raises(FlowStateError, match="awaiting registration"):
            child.run()
        assert not child.try_no and not child.attempt_id
        executions.append("outer")
        return True

    monkeypatch.setattr(outer, "do_run", add_child)
    assert outer.run()
    child = flow.children[-1]
    assert not child.check_in_limit_up()
    assert outer.try_no == 1 and pool.node_paths == {outer.node_path}
    assert executions == ["outer"] and not scheduler.core_backend.tree.core.pending()
    outer.complete()
    assert child.check_in_limit_up()
    assert child.run()
    assert executions == ["outer", "inner"] and pool.node_paths == {child.node_path}
    child.complete()
    assert not pool.node_paths and pool.value == 0


def test_control_fallback_preserves_registered_data_and_reentrant_lookup(monkeypatch):
    calls = []

    class WithControls(Marker):
        def requeue(self, reset_repeat=True):
            calls.append("reset")
            super().requeue(reset_repeat)
            self.tag = "updated"
            self.notify_query_change("runtime")

        def find_event(self, name):
            if getattr(self, "watch", False):
                calls.append("lookup")
                self.parent.find_node("/f/next").suspend()
            return super().find_event(name)

    codec = registered(WithControls)
    with using_registry(codec):
        root = Bunch()
        flow = root.add_flow("f")
        custom = flow.add_task(WithControls("t", "original"))
        custom.add_event("ready")
        other = flow.add_task("next")
        server = Scheduler(root)
        try:
            flow.begin()
            before = server.version_store.pin()
            spy = Mock(wraps=batch._snapshot)
            monkeypatch.setattr(batch, "_snapshot", spy)
            result = server.run_command_requeue(RequeueCommand(node_paths=["/f/t"]))
            assert result.results[0].effect == "applied"
            assert custom.tag == "updated"
            custom.watch = True
            forced = server.run_command_force(
                ForceCommand(paths=["/f/t:ready"], state="clear")
            )
            assert forced.results[0].effect == "applied"
            assert calls == ["reset", "lookup"] and spy.call_count == 4
            assert not custom.events[0].value and other.state.suspended
            current = server.version_store.pin()
            row = current.public_node("/f/t")
            assert row["type_id"] == "example.marker" and "tag" not in row
            for version, tag in ((before, "original"), (current, "updated")):
                saved = version.checkpoint_document(registry=codec)
                recovered = restore_checkpoint(saved, registry=codec).find_node("/f/t")
                assert type(recovered) is WithControls and recovered.tag == tag
        finally:
            server.query_service.close()
