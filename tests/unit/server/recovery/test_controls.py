"""Ordinary controls cannot change a protected definition or its running jobs."""

import asyncio

import pytest

from takler.core import Flow, NodeStatus, Task
from takler.exceptions import FlowStateError
from takler.protocol.commands import (
    BeginCommand,
    Command,
    ForceCommand,
    FreeDepCommand,
    LoadCommand,
    ReplaceCommand,
    RequeueCommand,
    ResumeCommand,
    RunCommand,
    ServerStatusRequest,
    SuspendCommand,
)
from takler.serialization import export_definition
from takler.server import flow_replace
from takler.server.handlers import CommandHandlers


def state(server):
    a = server.bunch.find_node("/f/a")
    limit = a.get_flow().find_limit("work")
    return (
        server.bunch.to_dict(),
        id(a),
        a.job_password,
        a.attempt_id,
        a.definition_generation,
        id(limit),
        limit.value,
        limit.node_paths,
        server.scheduler.query_changes.revision,
    )


@pytest.mark.parametrize("status", ["queued", "active", "unknown"])
def test_batches_preserve_per_target_errors_effects_and_credentials(lab, status):
    server = lab.seed(status)
    handle = CommandHandlers(server.scheduler).handle
    targets = ["/f/a", "/f", "/gone", "invalid", "/other/wait", "/f/a"]

    async def exercise():
        before = state(server)
        for kind, request in (
            (Command.REQUEUE, RequeueCommand(node_paths=targets)),
            (Command.RESUME, ResumeCommand(node_paths=targets)),
            (Command.RUN, RunCommand(node_paths=targets, force=True)),
            (Command.FORCE, ForceCommand(paths=targets, state="complete")),
            (
                Command.FORCE,
                ForceCommand(paths=targets, state="aborted", recursive=False),
            ),
            (Command.FREE_DEP, FreeDepCommand(paths=targets)),
        ):
            response = await handle(kind, request)
            assert response.flag == 16
            assert [i.target for i in response.results] == targets
            assert [i.flag for i in response.results] == [14, 14, 10, 11, 14, 14]
            assert all(i.effect == "none" for i in response.results)
            assert state(server) == before

        for kind, request in (
            (Command.BEGIN, BeginCommand(force=True)),
            (Command.FORCE, ForceCommand(paths=["/f/a:ready"], state="set")),
        ):
            response = await handle(kind, request)
            assert response.flag == 16
            assert [i.flag for i in response.results] == [14] * (
                2 if kind == Command.BEGIN else 1
            )
            assert all(i.effect == "none" for i in response.results)
            assert state(server) == before

        for name in ("f", "added"):
            raw = export_definition(Flow(name)).model_dump_json().encode()
            for data in (raw, raw + b" " * 150_000):
                if name == "f":
                    kind, request = (
                        Command.REPLACE,
                        ReplaceCommand(target_path="/f", flow_bytes=data),
                    )
                else:
                    kind, request = Command.LOAD, LoadCommand(flow_bytes=data)
                assert (await handle(kind, request)).flag == 14
                assert state(server) == before

        status = await handle(Command.SERVER_STATUS, ServerStatusRequest())
        assert not status.flag and status.status == "halted"
        stopped = await handle(Command.SUSPEND, SuspendCommand(node_paths=targets))
        assert [(i.flag, i.effect) for i in stopped.results] == [
            (0, "applied"),
            (0, "applied"),
            (10, "none"),
            (11, "none"),
            (0, "applied"),
            (0, "none"),
        ]
        assert lab.a.state.suspended and lab.a.get_flow().state.suspended
        assert state(server)[1:-1] == before[1:-1]

    asyncio.run(exercise())


def test_python_methods_attributes_and_native_controls_are_guarded(lab):
    server = lab.seed()
    bunch = server.bunch
    a = lab.a
    flow = a.get_flow()
    b = bunch.find_node("/f/b")
    left = flow.find_limit("work")
    claim = a.in_limit_manager.in_limit_list[0]
    a.suspend()
    before = state(server)
    for op in (
        lambda: flow.begin(force=True),
        flow.requeue,
        a.resume,
        flow.resume,
        a.requeue,
        a.clear_current_attempt,
        a.after_run,
        a.update_limits,
        a.free_dependencies,
        lambda: flow.sink_status_change(NodeStatus.complete),
        lambda: a.set_node_status_only(NodeStatus.complete),
        lambda: a.set_node_status(NodeStatus.aborted),
        lambda: a.add_in_limit("new"),
        lambda: a.add_time("00:00"),
        lambda: flow.add_limit("more", 3),
        lambda: a.add_parameter("P", "v"),
        lambda: a.add_trigger("b == complete"),
        lambda: a.set_event("ready", True),
        lambda: a.set_meter("level", 3),
        lambda: a.add_event("another"),
        lambda: setattr(a, "job_password", "bad"),
        lambda: setattr(a, "attempt_id", "bad"),
        lambda: setattr(a, "job_path", "other"),
        lambda: setattr(a.state, "suspended", False),
        lambda: setattr(flow, "definition_generation", "bad"),
        lambda: setattr(flow, "begun", False),
        lambda: setattr(a.state, "node_status", NodeStatus.aborted),
        lambda: setattr(a, "parent", None),
        lambda: setattr(claim, "tokens", 2),
        lambda: a.in_limit_manager.delete_in_limit("work"),
        lambda: claim.set_limit(None),
        lambda: left.decrement(1, "/f/a"),
        lambda: left.increment(1, "/f/b"),
        left.reset,
        lambda: setattr(left, "limit", 2),
        lambda: flow.add_task("added"),
        flow.delete_children,
        lambda: flow.update_child(a, Task("a")),
        lambda: flow.delete_child(a),
        lambda: bunch.add_flow("new"),
        lambda: server.add_flows([Flow("more")]),
        lambda: bunch.delete_flow(flow),
        lambda: flow_replace._prepare(bunch, flow, Flow("f")),
        lambda: server.scheduler._force_path("/f", "complete", True),
        b.complete,
        b.abort,
        lambda: b.init("unbound"),
    ):
        with pytest.raises(FlowStateError, match="recovery"):
            op()
        assert state(server) == before, op
    assert not b.check_dependencies() and not flow.resolve_dependencies()
    core = bunch._native_tree.core
    index = a._native_ref.index
    for change in (
        lambda: core.command(index, "reset", True),
        lambda: core.command(index, "force", True, NodeStatus.complete.value),
        lambda: core.command(index, "all"),
        lambda: core.command(index, "resume"),
        lambda: core.command(index, "reconcile_limits"),
        lambda: core.write(index, "attempt_id", 0, "changed"),
        lambda: core.write(index, "suspended", 0, False),
        lambda: core.edit_limit(flow._native_ref.index, 0, "reset", "", 0),
    ):
        with pytest.raises(RuntimeError, match="recovery"):
            change()
        assert state(server) == before


def test_staged_replacement_and_displaced_objects_cannot_mutate_current_tree(lab):
    lab.seed("queued")
    server = lab.new()
    old = server.add_flow("f")
    task = old.add_task("a")
    replacement = Flow("f")
    replacement.add_task("new")
    commit = flow_replace._prepare(server.bunch, old, replacement)
    assert server.checkpoint_manager.restore()
    before = state(server)
    for op in (
        task.requeue,
        task.free_dependencies,
        old.requeue,
        task.complete,
        task.resume,
        lambda: old.begin(force=True),
        commit,
    ):
        with pytest.raises(FlowStateError):
            op()
    assert state(server) == before


def test_readiness_is_visible_but_complete_trigger_cannot_mutate(lab):
    server = lab.new()
    flow = server.add_flow("f")
    gate = flow.add_task("gate")
    flow.add_task("ready").add_trigger("/f/gate == complete")
    flow.add_task("finish").add_complete_trigger("/f/gate == complete")
    flow.begin()
    gate.run()
    gate.complete()
    assert server.checkpoint_manager.write_checkpoint()
    restored = lab.new()
    assert restored.checkpoint_manager.restore()
    root = restored.bunch
    before = root.to_dict()
    ready = root.find_node("/f/ready")
    finish = root.find_node("/f/finish")
    assert ready.check_dependencies() and not ready.resolve_dependencies()
    assert not finish.check_dependencies() and not finish.resolve_dependencies()
    assert not finish.is_complete_triggered
    assert not root.find_flow("f").resolve_dependencies()
    assert root.to_dict() == before
