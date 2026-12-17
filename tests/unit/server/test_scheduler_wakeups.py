"""Deterministic checkpoints around real scheduler slices and writer commands."""

import asyncio
from datetime import datetime, timedelta
from types import SimpleNamespace

import pytest

from takler.core import Bunch, NodeStatus
from takler.protocol.commands import (
    Command,
    CompleteCommand,
    EventCommand,
    ForceCommand,
    InitCommand,
    MeterCommand,
    RunCommand,
)
from takler.server import scheduler as module
from takler.server.handlers import CommandHandlers
from takler.server.scheduler import Scheduler


class Clock:
    now = datetime(2026, 12, 17, 7, 59, 40)

    def install(self, monkeypatch):
        wall = SimpleNamespace(now=lambda: self.now)
        monkeypatch.setattr(module, "datetime", SimpleNamespace(datetime=wall))

    def advance(self):
        self.now += timedelta(seconds=10)


def chain():
    bunch = Bunch()
    flow = bunch.add_flow("flow")
    source = flow.add_task("a")
    for name in ("go", "go2", "manual"):
        source.add_event(name)
    source.add_meter("progress", 0, 100)
    targets = {}
    for label, condition in (
        ("event", "./a:go == set"),
        ("meter", "./a:progress >= 1"),
        ("force", "./a:go2 == set"),
        ("complete", "./a == complete"),
        ("manual", "./a:manual == set"),
    ):
        task = flow.add_task("dest_" + label)
        task.add_trigger(condition)
        targets[label] = task
    flow.begin()
    return Scheduler(bunch), flow, source, targets


async def release(scheduler, source, targets):
    handler = CommandHandlers(scheduler)
    args = dict(node_path=source.node_path, attempt_id=source.attempt_id)
    owned = dict(**args, source_task_path=source.node_path)
    commands = (
        (Command.INIT, InitCommand(**args, task_id="local")),
        (Command.EVENT, EventCommand(**owned, event_name="go")),
        (Command.METER, MeterCommand(**owned, meter_name="progress", meter_value=1)),
        (
            Command.FORCE,
            ForceCommand(
                paths=[source.node_path + ":go2"], state="set", recursive=False
            ),
        ),
        (Command.COMPLETE, CompleteCommand(**args)),
        (Command.RUN, RunCommand(node_paths=[targets["manual"].node_path])),
    )
    for command, request in commands:
        reply = await handler.handle(command, request)
        assert reply.flag == 0, (command, reply.flag)
    assert source.state.node_status is NodeStatus.complete
    assert targets["manual"].try_no == 1
    assert not targets["manual"].evaluate_trigger()


@pytest.mark.parametrize("phase", ["before_targets", "last_slice", "idle"])
@pytest.mark.parametrize("extra_pass", [False, True])
def test_periodic_reference(monkeypatch, phase, extra_pass):
    clock = Clock()
    clock.install(monkeypatch)

    async def scenario():
        scheduler, flow, source, targets = chain()
        scheduler.slice_nodes = 1
        first = asyncio.Event()
        last = asyncio.Event()
        idle = asyncio.Event()
        work = scheduler._flow_work
        wait = scheduler._stop_event.wait

        def barrier(*args):
            for used in work(*args):
                if source.try_no:
                    first.set()
                yield used
            last.set()

        async def sleep_until_tick():
            idle.set()
            await wait()
            scheduler._stop_event.clear()

        monkeypatch.setattr(scheduler, "_flow_work", barrier)
        monkeypatch.setattr(scheduler._stop_event, "wait", sleep_until_tick)
        loop = asyncio.create_task(scheduler.run())
        try:
            async with asyncio.timeout(2):
                await {"before_targets": first, "last_slice": last, "idle": idle}[
                    phase
                ].wait()
                assert not scheduler.query_state_lock.locked()
                await release(scheduler, source, targets)
                await idle.wait()
                for name, task in targets.items():
                    assert task.try_no == int(
                        name == "manual" or phase == "before_targets"
                    )
                calendar = flow.calendar.to_dict()
                clock.advance()
                if extra_pass:
                    for _ in range(2):
                        for _ in work(flow.name, flow, None):
                            await asyncio.sleep(0)
                        assert flow.calendar.to_dict() == calendar
                        assert all(t.try_no == 1 for t in targets.values())
                idle.clear()
                scheduler._stop_event.set()
                await idle.wait()
                assert flow.calendar.to_dict() != calendar
                assert all(
                    t.try_no == 1 and t.state.node_status is NodeStatus.submitted
                    for t in targets.values()
                )
        finally:
            await scheduler.stop()
            await loop
            scheduler.query_service.close()

    asyncio.run(scenario())


@pytest.mark.parametrize("fail", [False, True])
def test_optional_timing_preserves_hooks_and_failed_authorizations(fail):
    from takler._native.timing import ScheduleTiming, token
    from takler.core import Task

    def execute(timing):
        order = []

        class Probe(Task):
            def before_run(self):
                order.append("before")
                super().before_run()

            def do_run(self):
                order.append("body")
                if timing is not None:
                    assert timing.samples[-1].kind == "authorized"
                if fail:
                    raise ValueError("private-error")
                return True

            def after_run(self):
                order.append("after")
                super().after_run()

        bunch = Bunch()
        flow = bunch.add_flow("private-flow")
        task = flow.add_task(Probe("private-task"))
        flow.begin()
        scheduler = Scheduler(bunch)
        scheduler.core_backend.tree.timing = timing
        try:
            if fail:
                with pytest.raises(ValueError, match="private-error"):
                    scheduler.travel_bunch()
            else:
                scheduler.travel_bunch()
            if timing is not None:
                (auth,) = [x for x in timing.samples if x.kind == "authorized"]
                assert auth.node == token(task.node_path)
                assert auth.value == 1
                assert timing.counts["submitted"] == int(not fail)
                assert "private" not in repr(timing.samples)
                if task.attempt_id:
                    assert task.attempt_id not in repr(timing.samples)
            return order, task.try_no, task.state.node_status
        finally:
            scheduler.query_service.close()

    assert execute(None) == execute(ScheduleTiming())


def test_bounded_measurements():
    from takler._native.timing import ScheduleTiming

    timing = ScheduleTiming(1)
    for _ in range(100):
        timing.mark("notified", "private-path", "raw-attempt", "raw-generation")
    assert timing.dropped == 99 and timing.counts["notified"] == 100
    assert len(timing.samples) == 1
    assert "private" not in repr(timing.samples) and "raw-" not in repr(timing.samples)
    assert len(timing.drain()) == 1
    assert not timing.samples


def test_measured_shell_and_command_order(tmp_path, monkeypatch):
    from takler._native.timing import ScheduleTiming
    from takler.tasks.shell import ShellScriptTask, shell_runner

    async def scenario(enabled):
        received = []

        async def accept(command, **kwargs):
            received.append(command[-1])

        monkeypatch.setattr(shell_runner, "run_process", accept)
        bunch = Bunch()
        flow = bunch.add_flow("f")
        flow.add_parameter("TAKLER_HOME", str(tmp_path))
        node = flow.add_task(ShellScriptTask("task"))
        monkeypatch.setattr(node, "create_job_script", lambda: "private-command")
        flow.begin()
        scheduler = Scheduler(bunch)
        timing = ScheduleTiming() if enabled else None
        scheduler.core_backend.tree.timing = timing
        try:
            reply = await CommandHandlers(scheduler).handle(
                Command.RUN, RunCommand(node_paths=[node.node_path])
            )
            assert reply.flag == 0
            async with asyncio.timeout(1):
                while asyncio.get_running_loop()._takler_command_budget.pending:
                    await asyncio.sleep(0)
            if enabled:
                assert "private-command" not in repr(timing.samples)
                assert timing.counts["applied"]
                assert [s.kind for s in timing.samples if s.kind != "applied"] == [
                    "authorized",
                    "enqueued",
                    "submitted",
                    "committed",
                    "spawned",
                ]
            return reply.model_dump(), received
        finally:
            scheduler.query_service.close()

    assert asyncio.run(scenario(False)) == asyncio.run(scenario(True))
