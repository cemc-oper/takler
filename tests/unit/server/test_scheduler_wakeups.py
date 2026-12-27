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
        scheduler._event_driven = False  # isolate the periodic or injected signal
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
            async with asyncio.timeout(20):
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
                owner = asyncio.get_running_loop()
                current = owner.time
                # Advance the event loop independently of the Flow's wall sample.
                with monkeypatch.context() as patch:
                    patch.setattr(owner, "time", lambda: current() + 10)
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
                    "exited",
                ]
            return reply.model_dump(), received
        finally:
            scheduler.query_service.close()

    assert asyncio.run(scenario(False)) == asyncio.run(scenario(True))


def test_requests_keep_first_deadline_and_do_not_lose_next_batch(monkeypatch):
    from takler.server.schedule_work import COALESCE_SECONDS, Reason, Requests

    async def scenario():
        signal = asyncio.Event()
        queue = Requests(signal)
        now = 1.0
        with monkeypatch.context() as patch:
            patch.setattr(queue.loop, "time", lambda: now)
            for _ in range(1000):
                queue.request(path="/f/a")
                now += 0.001
            queue.request(Reason.DEFINITION, "/g")
            assert signal.is_set()
            assert queue.deadline == 1.0 + COALESCE_SECONDS < now
            batch = queue.take()
            assert batch.first == 1.0 and batch.sequence == 1001
            assert batch.paths == {"/f/a", "/g"}
            assert batch.reasons == Reason.DEFINITION | Reason.STATE
            assert queue.take() is None
            signal.clear()
            queue.request(Reason.CAPACITY)
            assert signal.is_set() and queue.deadline == now + COALESCE_SECONDS
            again = queue.take()
            assert again.paths is None and again.sequence == 1002
            assert again.reasons == Reason.CAPACITY

    asyncio.run(scenario())


def test_requests_widen_to_flows_then_all():
    from takler.server.schedule_work import MAX_PATHS, Requests

    async def scenario():
        queue = Requests(asyncio.Event())
        for index in range(MAX_PATHS * 2):
            queue.request(path=f"/f/t{index}")
        queue.request(path="/g/s")
        assert queue.take().paths == {"/f", "/g"}
        for index in range(MAX_PATHS * 2):
            queue.request(path=f"/f{index}/a")
        assert queue.take().paths is None
        queue.request(path="/f/" + "x" * 4096)
        assert queue.take().paths is None
        queue.request(path="/f/b")
        assert queue.take().paths == {"/f/b"}
        return queue

    queue = asyncio.run(scenario())

    async def other_loop():
        with pytest.raises(RuntimeError, match="service event loop"):
            queue.request()

    asyncio.run(other_loop())


def test_rotation_preserves_order_and_drops_replaced_flow(monkeypatch):
    from takler.server.schedule_work import Rotation
    from takler.core import Flow, Task

    visited = []

    class Recorder(Task):
        def do_run(self):
            visited.append(self.node_path)
            return True

    async def scenario():
        bunch = Bunch()
        scheduler = Scheduler(bunch)
        scheduler.slice_nodes = 1
        rotation = Rotation()
        ticks = []
        for name in ("a", "b", "c"):
            flow = bunch.add_flow(name)
            for index in range(2):
                flow.add_task(Recorder(f"t{index}"))
            flow.begin()
            update = flow.update_calendar

            def record(now, original=update):
                ticks.append(now)
                original(now)

            monkeypatch.setattr(flow, "update_calendar", record)
            rotation.schedule(name, flow, Clock.now)
        try:
            assert await scheduler._next_slice(rotation)
            assert visited == ["/a/t0"]
            replacement = Flow("b")
            replacement.add_task(Recorder("new"))
            replacement.begin()
            bunch._native_tree.attach([replacement])
            while rotation:
                assert await scheduler._next_slice(rotation)
                assert not scheduler.query_state_lock.locked()
                assert scheduler.query_changes._depth == 0
                assert scheduler.query_revision % 2 == 0
            assert visited == ["/a/t0", "/c/t0", "/a/t1", "/c/t1"]
            assert ticks == [Clock.now, Clock.now]
            rotation.schedule("b", replacement, None)
            scheduler.begin_shutdown()
            assert await scheduler._next_slice(rotation)
            assert not rotation and not replacement.children[0].try_no
        finally:
            scheduler.query_service.close()

    asyncio.run(scenario())


@pytest.mark.parametrize("edge", ["clear", "wait", "claimed", "slice"])
def test_signal_during_handoff_keeps_progress(monkeypatch, edge):
    from takler.server.schedule_work import Requests
    from takler._native.timing import ScheduleTiming

    async def scenario():
        scheduler, flow, source, targets = chain()
        scheduler._event_driven = False  # isolate the periodic or injected signal
        scheduler.slice_nodes = 1
        scheduler.interval_main_loop = 600
        timing = scheduler.core_backend.tree.timing = ScheduleTiming()
        first_idle, finished = asyncio.Event(), asyncio.Event()
        signal = scheduler._stop_event
        clear, wait, take = signal.clear, signal.wait, Requests.take
        triggered = pending = False
        original = scheduler._flow_work
        active = 0
        passes = []

        def inject():
            nonlocal triggered
            if pending and not triggered:
                triggered = True
                scheduler._request_check()

        def at_clear():
            if edge == "clear":
                inject()
            clear()

        async def at_wait():
            if pending and timing.counts["picked"] == (
                2 if edge in ("claimed", "slice") else 1
            ):
                finished.set()
            if edge == "wait":
                inject()
            first_idle.set()
            await wait()

        def at_take(self):
            batch = take(self)
            if edge == "claimed":
                inject()
            return batch

        def at_slice(name, flow, now):
            nonlocal active
            passes.append(now)
            active += 1
            try:
                for cost in original(name, flow, now):
                    if edge == "slice" and now is None:
                        inject()
                    yield cost
            finally:
                active -= 1

        monkeypatch.setattr(signal, "clear", at_clear)
        monkeypatch.setattr(signal, "wait", at_wait)
        monkeypatch.setattr(Requests, "take", at_take)
        monkeypatch.setattr(scheduler, "_flow_work", at_slice)
        loop = asyncio.create_task(scheduler.run())
        try:
            async with asyncio.timeout(2):
                await first_idle.wait()
                calendar = flow.calendar.to_dict()
                await release(scheduler, source, targets)
                pending = True
                if edge in ("claimed", "slice"):
                    scheduler._request_check()
                else:
                    signal.set()
                await finished.wait()
                assert triggered and not active
                assert len(passes) == 1 + timing.counts["picked"]
                assert all(t.try_no == 1 for t in targets.values())
                assert flow.calendar.to_dict() == calendar
                assert timing.counts["tick"] == 1
                assert timing.counts["notified"] == timing.counts["picked"]
        finally:
            await scheduler.stop()
            await loop
            scheduler.query_service.close()

    asyncio.run(scenario())


def timed_chain(clock, *, interval=600):
    from takler._native.timing import ScheduleTiming

    scheduler, flow, source, targets = chain()
    scheduler.interval_main_loop = interval
    scheduler._event_driven = True
    flow.calendar.begin(clock.now)
    flow.calendar.initial_real_time = flow.calendar.last_real_time = clock.now
    for task in (targets["complete"], targets["event"]):
        task.add_time("08:00")
    scheduler.core_backend.tree.timing = ScheduleTiming()
    return scheduler, flow, source, targets


@pytest.mark.parametrize("order", ["time", "state", "coincident", "jump"])
def test_minute_and_dependency_arrival(monkeypatch, order):
    clock = Clock()
    clock.install(monkeypatch)

    async def scenario():
        # Change the loop clock only at a barrier with no outstanding deadline
        # other than the scheduler timer and the test's long safety timeout.
        scheduler, flow, source, targets = timed_chain(
            clock, interval=20 if order == "coincident" else 600
        )
        timing = scheduler.core_backend.tree.timing
        targets["event"].suspend()
        idle = asyncio.Event()
        wait = scheduler._stop_event.wait

        async def at_wait():
            idle.set()
            await wait()

        monkeypatch.setattr(scheduler._stop_event, "wait", at_wait)
        owner = asyncio.get_running_loop()
        real = owner.time
        delta = 0
        with monkeypatch.context() as patch:
            patch.setattr(owner, "time", lambda: real() + delta)
            loop = asyncio.create_task(scheduler.run())
            try:
                async with asyncio.timeout(300):
                    await idle.wait()
                    assert (
                        scheduler._boundaries.deadline - owner.time()
                        == pytest.approx(20, abs=0.2)
                    )
                    if order != "time":
                        await release(scheduler, source, targets)
                        scheduler._request_check()
                    idle.clear()
                    clock.now += timedelta(seconds=80 if order == "jump" else 20)
                    delta = 81 if order == "jump" else 20
                    scheduler._stop_event.set()
                    await idle.wait()
                    assert timing.counts["tick"] == 2
                    assert flow.calendar.flow_time == clock.now
                    assert targets["event"].try_no == 0
                    if order == "time":
                        assert targets["complete"].try_no == 0
                        await release(scheduler, source, targets)
                    targets["event"].resume()
                    scheduler._request_check()
                    await asyncio.sleep(0.08)
                    assert (
                        targets["complete"].try_no
                        == targets["event"].try_no
                        == int(order != "jump")
                    )
                    assert timing.counts["tick"] == 2
                    assert scheduler._boundaries.deadline > owner.time() + 86000
            finally:
                await scheduler.stop()
                await loop
                scheduler.query_service.close()

    asyncio.run(scenario())


def test_early_monotonic_timer_rearms_and_custom_calendars_fall_back():
    from takler.server.schedule_work import Boundaries
    from takler.core import Task

    class Custom(Task):
        def calendar_changed(self, calendar):
            super().calendar_changed(calendar)

    bunch = Bunch()
    flow = bunch.add_flow("flow")
    node = flow.add_task(Custom("task"))
    node.add_time("08:00")
    flow.begin()
    scheduler = Scheduler(bunch)
    try:
        assert scheduler.core_backend.boundary(flow) is None
        clock = Boundaries()
        due = Clock.now + timedelta(seconds=20)
        clock.arm(flow, due, Clock.now, 0)
        assert clock.due(bunch.flows, Clock.now + timedelta(seconds=18), 20) == []
        assert clock.deadline == 22
        assert clock.due(bunch.flows, due, 22) == [flow]
        assert clock.deadline == float("inf")
    finally:
        scheduler.query_service.close()


def test_built_in_minute_wakes_an_idle_service_without_an_external_signal():
    from takler._native.timing import ScheduleTiming

    async def scenario():
        bunch = Bunch()
        flow = bunch.add_flow("f")
        node = flow.add_task("job")
        node.add_time("08:00")
        flow.begin()
        scheduler = Scheduler(bunch, interval_main_loop=600)
        scheduler._event_driven = True
        timing = scheduler.core_backend.tree.timing = ScheduleTiming()
        flow.calendar.begin(datetime(2026, 12, 17, 7, 59, 59, 800000))
        start = datetime.now()
        flow.calendar.initial_real_time = flow.calendar.last_real_time = start
        loop = asyncio.create_task(scheduler.run())
        try:
            async with asyncio.timeout(2):
                while not node.try_no:
                    await asyncio.sleep(0.005)
            assert flow.calendar.flow_time >= datetime(2026, 12, 17, 8)
            assert timing.counts["tick"] == 2
            assert node.try_no == 1
        finally:
            await scheduler.stop()
            await loop
            scheduler.query_service.close()

    asyncio.run(scenario())


def test_halt_causes_survive_coalesced_changes_and_shutdown():
    from takler._native.timing import ScheduleTiming
    from takler.core.bunch import HaltCause, ServerState
    from takler.server.schedule_work import Reason

    async def scenario():
        scheduler, flow, source, _ = chain()
        scheduler.interval_main_loop = 600
        scheduler.bunch.server_state = ServerState.from_causes(
            [HaltCause.manual, HaltCause.checkpoint_failure]
        )
        timing = scheduler.core_backend.tree.timing = ScheduleTiming()
        loop = asyncio.create_task(scheduler.run())
        try:
            await asyncio.sleep(0)
            requests = scheduler._requests
            for _ in range(500):
                scheduler._request_check()
            assert scheduler.run_command_server_resume(None).flag == 33
            scheduler._request_check(Reason.SERVICE)
            await asyncio.sleep(0.04)
            assert timing.counts["slices"] == 0
            assert source.try_no == 0
            scheduler.bunch.server_state = ServerState()
            scheduler._request_check(Reason.SERVICE)
            async with asyncio.timeout(1):
                while not source.try_no:
                    await asyncio.sleep(0)
            assert timing.counts["tick"] == 1
            scheduler.begin_shutdown()
            for _ in range(10):
                scheduler._request_check()
                await asyncio.sleep(0)
            assert not loop.done()
            assert timing.counts["tick"] == 1
        finally:
            await asyncio.wait_for(scheduler.stop(), 1)
            await loop
            scheduler.query_service.close()
        assert requests.closed and not scheduler._stop_event.is_set()
        requests.request(Reason.SERVICE)
        assert not scheduler._stop_event.is_set()

    asyncio.run(scenario())


def test_continuous_signals_do_not_starve_period_or_cancellation():
    from takler._native.timing import ScheduleTiming

    async def scenario():
        scheduler, flow, source, _ = chain()
        scheduler.interval_main_loop = 0.025
        timing = scheduler.core_backend.tree.timing = ScheduleTiming()
        loop = asyncio.create_task(scheduler.run())
        try:
            async with asyncio.timeout(1):
                while timing.counts["tick"] < 4:
                    scheduler._request_check()
                    await asyncio.sleep(0.001)
            assert source.try_no == 1
        finally:
            loop.cancel()
            with pytest.raises(asyncio.CancelledError):
                await loop
            scheduler.query_service.close()
        assert scheduler._idle.is_set()
        assert scheduler.bunch._service_stopping
        assert scheduler._requests is None
        assert scheduler.query_changes._depth == 0
        assert not scheduler.query_state_lock.locked()

    asyncio.run(scenario())


def test_native_effects_survive_private_and_expired_query_history(monkeypatch):
    from takler.server import query_changes

    scheduler, flow, source, _ = chain()
    effects = []
    scheduler.core_backend.tree.on_schedule = lambda path, flags: effects.append(
        (path, flags)
    )
    try:
        monkeypatch.setattr(query_changes, "MAX_CHANGE_BATCHES", 0)
        revision = scheduler.query_changes.revision
        source.set_event("go", True)
        assert effects == [(source.node_path, ["state"])]
        assert scheduler.query_changes.since(revision) is None
        source.set_event("go", True)
        flow.update_calendar(datetime.now())
        assert len(effects) == 1
        scheduler.bunch._query_tracker = None
        source.set_meter("progress", 2)
        assert effects == [(source.node_path, ["state"])] * 2
    finally:
        scheduler.query_service.close()


@pytest.mark.parametrize("failure", ["none", "prepare", "flush"])
def test_command_delivery_waits_for_bulk_publication_even_on_error(
    monkeypatch, failure
):
    from takler._native.timing import ScheduleTiming

    async def scenario():
        scheduler, flow, source, targets = chain()
        source.run()
        scheduler.interval_main_loop = 600
        scheduler._event_driven = True
        timing = scheduler.core_backend.tree.timing = ScheduleTiming()
        entered, released = asyncio.Event(), asyncio.Event()
        flush = scheduler.version_store.flush
        calls = []

        async def prepare(*args, **kwargs):
            entered.set()
            await released.wait()
            if failure == "prepare":
                raise RuntimeError("prepare failed")

        def publish():
            if failure == "flush" and not calls and released.is_set():
                calls.append(True)
                raise RuntimeError("flush failed")
            flush()

        monkeypatch.setattr(scheduler.version_store, "prepare_bulk", prepare)
        monkeypatch.setattr(scheduler.version_store, "flush", publish)
        loop = asyncio.create_task(scheduler.run())
        try:
            async with asyncio.timeout(2):
                while not timing.counts["tick"]:
                    await asyncio.sleep(0)
                command = asyncio.create_task(
                    CommandHandlers(scheduler).handle(
                        Command.COMPLETE,
                        CompleteCommand(
                            node_path=source.node_path, attempt_id=source.attempt_id
                        ),
                    )
                )
                await entered.wait()
                await asyncio.sleep(0.04)
                assert source.state.node_status is NodeStatus.complete
                assert not targets["complete"].try_no and not timing.counts["notified"]
                released.set()
                reply = await command
                assert bool(reply.flag) == (failure != "none")
                assert timing.counts["notified"] == 1
                assert not scheduler._writing and not scheduler.query_changes._depth
                while not targets["complete"].try_no:
                    await asyncio.sleep(0)
                assert scheduler.query_revision % 2 == 0
                assert (
                    scheduler.version_store.pin().state_version
                    == scheduler.query_changes.revision
                )
        finally:
            released.set()
            await scheduler.stop()
            await loop
            scheduler.query_service.close()

    asyncio.run(scenario())


def test_nested_writer_blocks_periodic_scan_and_combines_effects():
    from takler._native.timing import ScheduleTiming

    async def scenario():
        scheduler, flow, source, targets = chain()
        source.run()
        scheduler.interval_main_loop = 0.01
        scheduler._event_driven = True
        timing = scheduler.core_backend.tree.timing = ScheduleTiming()
        loop = asyncio.create_task(scheduler.run())
        try:
            async with asyncio.timeout(1):
                while not timing.counts["tick"]:
                    await asyncio.sleep(0)
                scheduler.query_changes.begin()
                try:
                    source.set_meter("progress", 1)
                    source.set_event("go", True)
                    await asyncio.sleep(0.03)
                    assert timing.counts["tick"] == 1 and timing.counts["notified"] == 0
                    assert not targets["meter"].try_no
                finally:
                    scheduler.query_changes.end()
                assert timing.counts["notified"] == 1
                while not targets["meter"].try_no:
                    await asyncio.sleep(0)
                assert targets["event"].try_no == 1
        finally:
            await scheduler.stop()
            await loop
            scheduler.query_service.close()

    asyncio.run(scenario())


def test_detailed_timing_separates_core_visit_hooks_and_rendering(monkeypatch):
    from takler._native.timing import ScheduleTiming
    from takler.tasks.shell import ShellScriptTask, shell_runner

    async def run():
        async def process(cmd, **kwargs):
            assert cmd[-1] == "opaque"

        bunch = Bunch()
        flow = bunch.add_flow("f")
        node = flow.add_task(ShellScriptTask("s"))
        monkeypatch.setattr(node, "create_job_script", lambda: "opaque")
        monkeypatch.setattr(shell_runner, "run_process", process)
        flow.begin()
        scheduler = Scheduler(bunch)
        tree = scheduler.core_backend.tree
        timing = tree.timing = ScheduleTiming(detail=True)
        budget = shell_runner.command_budget()
        list(tree.steps(flow, 16, budget))
        async with asyncio.timeout(3):
            while budget.pending:
                await asyncio.sleep(0)
        assert timing.counts["visit_ns"] > 0
        events = {s.kind: s for s in timing.samples}
        assert events["hooks"].value >= events["render"].value >= 0
        assert events["checked"].ns < events["authorized"].ns < events["render"].ns
        assert events["render"].ns <= events["enqueued"].ns <= events["hooks"].ns
        assert events["spawned"].ns <= events["exited"].ns <= events["slot_free"].ns
        assert "opaque" not in repr(timing.samples)
        scheduler.query_service.close()

    asyncio.run(run())


def test_newer_calendar_write_wins_a_queued_tick_but_real_clock_jumps_still_apply():
    from takler.server.schedule_work import Rotation

    root = Bunch()
    flow = root.add_flow("f")
    flow.begin()
    scheduler = Scheduler(root)
    try:
        work = Rotation()
        old = flow.calendar.last_real_time
        newer = old + timedelta(minutes=2)
        work.schedule("f", flow, old)
        flow.update_calendar(newer)
        scheduler._scan_slice(work.take())
        assert flow.calendar.last_real_time == newer
        work.schedule("f", flow, old)
        scheduler._scan_slice(work.take())
        assert flow.calendar.last_real_time == old
    finally:
        scheduler.query_service.close()


def test_long_native_pass_still_rotates_before_resuming_or_rescanning():
    from takler._native.service import NATIVE_VISITS_PER_SLICE
    from takler._native.timing import ScheduleTiming
    from takler.server.schedule_work import Rotation

    async def scenario():
        bunch = Bunch()
        large = bunch.add_flow("large")
        other = bunch.add_flow("other")
        first = large.add_task("first")
        first.suspend()
        for i in range(NATIVE_VISITS_PER_SLICE):
            large.add_task(f"waiting{i}").suspend()
        last = large.add_task("last")
        peer = other.add_task("peer")
        large.begin()
        other.begin()
        scheduler = Scheduler(bunch)
        timing = scheduler.core_backend.tree.timing = ScheduleTiming()
        work = Rotation()
        work.schedule("large", large)
        work.schedule("other", other)
        try:
            assert await scheduler._next_slice(work)
            assert timing.counts["visits"] == NATIVE_VISITS_PER_SLICE
            assert not first.try_no and not last.try_no and not peer.try_no
            assert not scheduler.query_state_lock.locked()
            first.resume()
            work.schedule("large", large)
            assert await scheduler._next_slice(work)
            assert peer.try_no == 1 and not last.try_no and not first.try_no
            async with asyncio.timeout(5):
                while work:
                    assert await scheduler._next_slice(work)
            assert first.try_no == last.try_no == peer.try_no == 1
        finally:
            await scheduler.stop()
            scheduler.query_service.close()

    asyncio.run(scenario())
