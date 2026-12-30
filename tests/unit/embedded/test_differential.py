"""Run the original scheduler and the embedded owner on independent trees."""

from threading import Event
from time import monotonic

from hypothesis import example, given, settings, strategies as st
import pytest

import takler as tk
from takler.core import Bunch, NodeStatus
from takler.exceptions import AttemptMismatchError
from takler.protocol.commands import (
    BeginCommand,
    CompleteCommand,
    ForceCommand,
    FreeDepCommand,
    RequeueCommand,
    ResumeCommand,
    SuspendCommand,
)
from takler.server.scheduler import Scheduler


PARENT = "/source/gate:ready == set and /source/gate:level >= 1"
LEAF = "/source/gate:score >= 2"


def bind(node, expression, root):
    node.add_trigger(expression, parse=False)
    node.trigger_expression.parse_expression()
    node.trigger_expression.ast.set_parent_node(node, bunch=root)


def settle(api):
    # Observe only between commands. No progress or target is inferred
    # from this notification, and the reference does its own full scan.
    until = monotonic() + 5
    while (status := api.status())["pending_flows"]:
        assert monotonic() < until
        api._wait(status["epoch"], 20)


def legacy():
    root = Bunch()
    source = root.add_flow("source")
    gate = source.add_task("gate")
    gate.add_event("ready")
    gate.add_meter("score", 0, 5)
    gate.add_parameter("level", 0)
    sink = root.add_flow("sink")
    group = sink.add_container("group")
    child = group.add_task("work")
    bind(group, PARENT, root)
    bind(child, LEAF, root)
    scheduler = Scheduler(root)
    scheduler.run_command_begin(BeginCommand())
    scheduler.run_command_suspend(SuspendCommand(node_paths=[gate.node_path]))
    return scheduler, gate, group, child


ACTIONS = (
    "on",
    "off",
    "high",
    "low",
    "enable",
    "disable",
    "pause",
    "resume",
    "hold",
    "release",
    "free",
    "reset",
    "force",
)


@settings(max_examples=60, deadline=None)
@example(["pause", "on", "high", "enable", "resume", "reset", "low", "free"])
@example(
    [
        "free",
        "disable",
        "high",
        "on",
        "enable",
        "off",
        "reset",
        "hold",
        "force",
        "release",
    ]
)
@example(
    ["enable", "on", "high", "low", "reset", "pause", "resume", "high", "low", "high"]
)
@given(st.lists(st.sampled_from(ACTIONS), min_size=1, max_size=24))
def test_same_leaf_admission_at_each_quiescent_boundary(actions):
    old, origin, parent, task = legacy()
    try:
        source = tk.Flow("source")
        gate = (
            source.noop("gate")
            .event("ready")
            .meter("score", 0, 5)
            .parameter("level", 0)
            .initially_suspended()
        )
        sink = tk.Flow("sink")
        group = sink.group("group").when(PARENT)
        item = group.noop("work").when(LEAF)
        with tk.Server(workers=0, shell_workers=0) as api:
            a, b = api.begin_many(api.load_many([source, sink]))
            for op in actions:
                before = task.try_no
                if op in ("on", "off"):
                    old.run_command_force(
                        ForceCommand(
                            paths=[origin.node_path + ":ready"],
                            state="set" if op == "on" else "clear",
                        )
                    )
                    api.event(gate, "ready", op == "on", expected=a.handle)
                elif op in ("low", "high"):
                    value = 3 if op == "high" else 1
                    origin.set_meter("score", value)
                    api.meter(gate, "score", value, expected=a.handle)
                elif op in ("enable", "disable"):
                    value = int(op == "enable")
                    origin.find_parameter("level").value = value
                    api.set_parameter(gate, "level", value, expected=a.handle)
                elif op in ("pause", "hold", "resume", "release"):
                    x, y = (
                        (parent, group) if op in ("pause", "resume") else (task, item)
                    )
                    if op in ("pause", "hold"):
                        old.run_command_suspend(
                            SuspendCommand(node_paths=[x.node_path])
                        )
                        api.suspend(y, expected=b.handle)
                    else:
                        old.run_command_resume(ResumeCommand(node_paths=[x.node_path]))
                        api.resume(y, expected=b.handle)
                elif op == "free" and task.state.node_status == NodeStatus.queued:
                    old.run_command_free_dep(
                        FreeDepCommand(paths=[task.node_path], dep_type="trigger")
                    )
                    api.free_dep(item, "trigger", expected=b.handle)
                elif op == "force":
                    old.run_command_force(
                        ForceCommand(paths=[task.node_path], state="complete")
                    )
                    api.force(item, "complete", expected=b.handle)
                elif op == "reset":
                    old.run_command_requeue(
                        RequeueCommand(node_paths=[parent.node_path])
                    )
                    api.requeue(group, expected=b.handle)

                # A regular Task has separate Submit and Complete. End it
                # immediately to compare against one inline embedded action.
                for flow in old.bunch.flows.values():
                    list(old.core_backend.tree.steps(flow, 1))
                if task.state.node_status == NodeStatus.submitted:
                    assert task.try_no == (1 if op == "reset" else before + 1)
                    task.complete()
                settle(api)
                row = api.inspect(item)
                assert (row["state"], row["execution"]["try_no"], row["suspended"]) == (
                    task.state.node_status.name,
                    task.try_no,
                    task.is_suspended(),
                )
                assert api.inspect(group)["suspended"] == parent.is_suspended()
                state = api.inspect(gate)
                assert state["events"]["ready"] == origin.find_event("ready").value
                assert state["meters"]["score"] == origin.find_meter("score").value
                assert (
                    api.get_parameter(gate, "level")
                    == origin.find_parameter("level").value
                )
                assert state["execution"]["try_no"] == origin.try_no == 0
    finally:
        old.query_service.close()


@pytest.mark.parametrize("order", [("x", "y"), ("y", "x")])
def test_shared_limit_reverse_order_delay_and_late_progress(order):
    root = Bunch()
    old_jobs = [root.add_flow(name).add_task("job") for name in order]
    pool = root.flows[order[0]].add_limit("token", 1)
    for t in old_jobs:
        t.add_in_limit("token", "/" + order[0])
        t.add_event("late")
    old = Scheduler(root)
    old.run_command_begin(BeginCommand())
    contexts = []
    started = [Event(), Event()]
    release = [Event(), Event()]

    @tk.task
    def action(ctx):
        index = len(contexts)
        contexts.append(ctx)
        started[index].set()
        assert release[index].wait(8)

    flows = [tk.Flow(name) for name in order]
    flows[0].limit("token", 1)
    for f in flows:
        f.task("job", action).event("late").needs("token", owner=flows[0])
    try:
        with tk.Server(workers=2) as api:
            api.halt()
            jobs = api.begin_many(api.load_many(flows), delay=0.01)
            assert not contexts
            api.restart()
            try:
                for index, task in enumerate(old_jobs):
                    for f in root.flows.values():
                        list(old.core_backend.tree.steps(f, 1))
                    assert started[index].wait(5)
                    assert len(contexts) == index + 1
                    assert contexts[index].path == task.node_path
                    assert task.state.node_status == NodeStatus.submitted
                    assert task.try_no == contexts[index].try_no == 1
                    assert pool.value == api.inspect(flows[0])["limits"]["token"] == 1
                    old_report = CompleteCommand(
                        node_path=task.node_path, attempt_id=task.attempt_id
                    )
                    old.run_command_complete(old_report)
                    release[index].set()
                    jobs[index].wait(5).raise_for_status()
                    with pytest.raises(AttemptMismatchError):
                        old.run_command_complete(old_report)
                    with pytest.raises(RuntimeError):
                        contexts[index].event("late")
                    assert not api.inspect(task.node_path)["events"]["late"]
                assert pool.value == api.inspect(flows[0])["limits"]["token"] == 0
            finally:
                for signal in release:
                    signal.set()
                for job in jobs:
                    job.wait(5)
    finally:
        old.query_service.close()


def test_deliberate_differences_in_reopening_a_flow_and_retiring_a_live_worker():
    root = Bunch()
    flow = root.add_flow("f")
    pool = flow.add_limit("slot", 1)
    task = flow.add_task("job")
    task.add_in_limit("slot", "/f")
    old = Scheduler(root)
    started, release = Event(), Event()

    @tk.task
    def work(ctx):
        started.set()
        assert release.wait(5)

    new = tk.Flow("f").limit("slot", 1)
    item = new.task("job", work).needs("slot")
    try:
        old.run_command_begin(BeginCommand())
        list(old.core_backend.tree.steps(flow, 1))
        task.init("known")
        path = task.node_path
        reset = RequeueCommand(node_paths=[path])
        with tk.Server() as api:
            job = api.begin(api.load(new))
            try:
                assert started.wait(5)
                assert pool.value == api.inspect(new)["limits"]["slot"] == 1
                old.run_command_requeue(reset)
                assert pool.value == 0
                with pytest.raises(RuntimeError, match="outstanding"):
                    api.requeue(item, expected=job.handle)
                assert api.inspect(new)["limits"]["slot"] == 1
            finally:
                release.set()
            job.wait(5).raise_for_status()
            list(old.core_backend.tree.steps(flow, 1))
            task.complete()
            task.suspend()
            api.suspend(item, expected=job.handle)
            old.run_command_requeue(reset)
            api.requeue(item, expected=job.handle)
            assert task.state.node_status.name == api.inspect(item)["state"] == "queued"
            assert flow.state.node_status is NodeStatus.complete
            assert api.inspect(new)["state"] == "queued"
            assert not job.result().done
    finally:
        old.query_service.close()
