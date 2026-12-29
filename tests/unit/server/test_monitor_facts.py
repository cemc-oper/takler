"""Observation has no authority to schedule, retry or evaluate a predicate."""

import asyncio
from datetime import datetime, timedelta

import pytest

from takler.core import Bunch, Flow
from takler.server.scheduler import Scheduler
from takler.tasks.shell import ShellScriptTask, shell_runner
from tests.unit.server.test_monitor_pending import poll
from tests.unit.server.test_monitor_session import request
from tests.unit.server.test_shell_admission import definition, until


def check(server, path):
    monitor = server.query_service.monitors
    version = server.version_store.pin()
    monitor.finish()
    return monitor.observations.current.get(version.node(path))


def visit(server, flow, capacity=None):
    server._begin_write()
    try:
        list(server.core_backend.tree.steps(flow, 16, capacity))
    finally:
        server._end_write()


def test_native_short_circuit_and_restricted_references(monkeypatch):
    bunch = Bunch()
    flow = bunch.add_flow("f")
    source = flow.add_task("sensitive_name")
    target = flow.add_task("public")
    source.suspend()
    target.add_time((datetime.now() + timedelta(hours=3)).strftime("%H:%M"))
    target.add_complete_trigger("/f/sensitive_name == complete")
    target.add_trigger("/f/sensitive_name == active")
    flow.begin()
    server = Scheduler(bunch)
    monitor = server.query_service.monitors
    visit(server, flow)
    first = check(server, "/f/public")
    assert first.reason == "time" and first.completion is None
    assert "sensitive_name" not in str(first.record())
    target.free_dependencies("time")
    visit(server, flow)
    second = check(server, "/f/public")
    assert second.reason == "dependency" and second.completion is False
    assert second.tree > first.tree and second.checked_at >= first.checked_at
    assert "sensitive_name" not in str(second.record())
    calls = []

    def forbidden(*args, **kwargs):
        calls.append(True)
        raise AssertionError("reader drove the scheduler")

    monkeypatch.setattr(flow, "resolve_dependencies", forbidden)
    monkeypatch.setattr(server, "_request_check", forbidden)
    header = monitor.open(request(path="/f/public", groups=["summary"]))
    reader = monitor.find(header)
    assert (
        reader.current.evidence.get(reader.current.version.node("/f/public")) == second
    )
    reader.advance()
    assert monitor.poll(poll(header)).op == "unchanged"
    assert not calls
    monitor.close()


def test_limit_and_invalidated_evidence_do_not_cross_replacement():
    bunch = Bunch()
    flow = bunch.add_flow("f")
    flow.add_limit("workers", 1)
    for name in ("first", "second"):
        flow.add_task(name).add_in_limit("workers", "/f")
    flow.begin()
    server = Scheduler(bunch)
    visit(server, flow)
    assert check(server, "/f/second").reason == "limit"
    flow.children[1].suspend()
    assert check(server, "/f/second") is None
    flow.children[1].resume()
    assert check(server, "/f/second") is None
    visit(server, flow)
    assert check(server, "/f/second").reason == "limit"
    replacement = Flow("f")
    replacement.add_task("second")
    replacement.begin()
    server.core_backend.tree.attach([replacement])
    assert check(server, "/f/second") is None
    server.query_service.close()


def test_only_real_waiters_get_capacity_evidence_across_overflow(monkeypatch):
    from takler.server import shell_queue

    monkeypatch.setattr(shell_queue, "MAX_WAITING_KEYS", 1)
    monkeypatch.setattr(shell_runner, "MAX_PENDING_COMMANDS", 1)

    async def exercise():
        bunch = Bunch()
        flow = bunch.add_flow("f")
        tasks = [flow.add_task(ShellScriptTask(f"t{i}")) for i in range(5)]
        tasks[2].suspend()
        flow.begin()
        server = Scheduler(bunch)
        monitor = server.query_service.monitors
        start = monitor.open(request())
        reader = monitor.find(start)
        held = shell_runner.command_budget().try_reserve()
        queue = shell_queue.ShellQueue(server.core_backend.tree, None)
        visit(server, flow, queue)
        assert queue.cached == 1 and queue.overflow
        assert reader.latest.tree == start.target.tree
        assert reader.latest.observation > start.target.observation
        reader.advance()
        second = monitor.poll(poll(start))
        assert second.target == reader.latest
        assert reader.current.evidence.get(reader.current.version.node("/f/t2")) is None
        for node in tasks[:2] + tasks[3:]:
            assert check(server, node.node_path).reason == "local_capacity"
            assert not node.try_no and not node.attempt_id
        queue.close()
        held.release()
        server.query_service.close()

    asyncio.run(exercise())


@pytest.mark.parametrize("outcome", ["nonstart", "lost", "init", "success"])
def test_authorization_process_boundary_and_external_ack(monkeypatch, outcome):
    monkeypatch.setattr(shell_runner, "MAX_RUNNING_COMMANDS", 1)

    async def exercise():
        server, flow, pool, task = definition()
        path = task.node_path
        budget = shell_runner.command_budget()
        monitor = server.query_service.monitors
        first = monitor.open(request())
        reader = monitor.find(first)
        await budget.processes.acquire()
        started, release = asyncio.Event(), asyncio.Event()

        class Process:
            async def wait(self):
                started.set()
                await release.wait()
                return 0 if outcome == "success" else 1

        async def spawn(*args, **kwargs):
            return Process()

        monkeypatch.setattr(asyncio, "create_subprocess_exec", spawn)
        monkeypatch.setattr(task, "create_job_script", lambda: "ignored")
        flow.add_parameter("TAKLER_SHELL_JOB_CMD", "site-submit {{ TAKLER_JOB }}")
        visit(server, flow, budget)
        assert check(server, path).reason == "registered"
        assert pool.value == 1
        reader.advance()
        registered = monitor.poll(poll(first))
        reader.advance()
        if outcome == "nonstart":
            next(iter(budget.waiting)).cancel()
            await until(lambda: not budget.pending)
            budget.processes.release()
            assert check(server, path).reason == "not_started"
            assert pool.value == 0 and not started.is_set()
        else:
            budget.processes.release()
            await asyncio.wait_for(started.wait(), 2)
            assert check(server, path).reason == "spawned"
            spawned = monitor.poll(poll(registered))
            assert spawned.target.tree == registered.target.tree
            assert spawned.target.observation > registered.target.observation
            if outcome == "init":
                task.init("remote-id")
                assert check(server, path).reason == "init"
            release.set()
            await until(lambda: not budget.pending)
            expected = {
                "lost": "submission_unknown",
                "init": "init",
                "success": "command_succeeded",
            }
            assert check(server, path).reason == expected[outcome]
            assert pool.value == 1
            if outcome == "lost":
                assert task.submission_unknown_reason
                task.init("verified")
                assert check(server, path).reason == "init"
                assert not task.submission_unknown_reason
            task.complete()
            assert check(server, path) is None
        assert not pool.value
        server.query_service.close()

    asyncio.run(exercise())


def test_unknown_resolver_and_restricted_scope_do_not_execute_extension():
    from takler.core import Task
    from takler.protocol.commands import ServerHaltCommand
    from takler.server.monitor_facts import scope_guard

    calls = []

    class Custom(Task):
        def resolve_dependencies(self):
            calls.append(self.name)
            return False

    root = Bunch()
    flow = root.add_flow("f")
    extension = flow.add_task(Custom("private"))
    server = Scheduler(root)
    scope = extension.node_path
    service = server.query_service.monitors
    assert scope_guard(server.version_store.pin(), scope) == "not_begun"
    flow.begin()
    visit(server, flow)
    assert calls == ["private"]
    first = service.open(request(path=scope))
    assert (
        service.find(first).current.evidence.get(server.version_store.pin().node(scope))
        is None
    )
    flow.suspend()
    assert scope_guard(server.version_store.pin(), scope) == "ancestor_suspended"
    server.run_command_server_halt(ServerHaltCommand())
    assert scope_guard(server.version_store.pin(), scope) == "service_halt"
    assert calls == ["private"]
    server.query_service.close()


def test_replacement_during_unpublished_check_cannot_inherit_a_fact():
    server, flow, _, task = definition()
    service = server.query_service.monitors
    server._begin_write()
    service.record(task.node_path, "local_capacity")
    replacement = Flow("large")
    current = replacement.add_task(ShellScriptTask("job"))
    replacement.begin()
    server.core_backend.tree.attach([replacement])
    server._end_write()
    assert check(server, current.node_path) is None
    server.query_service.close()
