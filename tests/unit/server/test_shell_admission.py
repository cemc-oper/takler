"""Automatic shell admission through a real native scheduling cursor."""

import asyncio

import pytest

from takler.core import Bunch, NodeStatus
from takler.server.scheduler import Scheduler
from takler.tasks.shell import ShellScriptTask, shell_runner


def definition():
    bunch = Bunch()
    flow = bunch.add_flow("large")
    pool = flow.add_limit("slots", 1)
    shell = flow.add_task(ShellScriptTask("job"))
    shell.add_in_limit("slots", flow.node_path)
    flow.begin()
    return Scheduler(bunch), flow, pool, shell


@pytest.mark.parametrize("optimistic", [False, True])
def test_full_queue_defers_before_identity_and_preserves_every_public_field(
    monkeypatch, tmp_path, optimistic
):
    monkeypatch.setattr(shell_runner, "MAX_PENDING_COMMANDS", 1)

    async def scenario():
        scheduler, flow, pool, shell = definition()
        flow.add_parameter("TAKLER_HOME", str(tmp_path))
        tree = scheduler.core_backend.tree
        budget = shell_runner.command_budget()
        held = budget.try_reserve()
        observed = []
        for name in ("before_run", "create_job_script", "after_run"):
            monkeypatch.setattr(shell, name, lambda: observed.append(True))

        class Queue:
            first = optimistic
            try_reserve = budget.try_reserve

            @property
            def available(self):
                if self.first:
                    self.first = False
                    return True
                return budget.available

        tree.flush()
        before = scheduler.bunch.to_dict()
        serial = tree.serial
        for _ in range(3):
            assert list(tree.steps(flow, 1, Queue())) == [1]
            assert not tree.core.pending()
            assert scheduler.bunch.to_dict() == before
            assert tree.serial == serial
            assert shell.state.node_status is NodeStatus.queued
            assert shell.try_no == 0 and shell.attempt_id is None
            assert pool.value == 0 and not pool.node_paths
            assert not observed and not list(tmp_path.rglob("*"))
        held.release()
        assert not budget.pending

    asyncio.run(scenario())


def test_full_hint_never_skips_an_overridden_submit_or_a_non_shell():
    class Custom(ShellScriptTask):
        def submit(self):
            observed.append(self.node_path)
            return True

    observed = []
    bunch = Bunch()
    flow = bunch.add_flow("f")
    tasks = [
        flow.add_task(ShellScriptTask("waiting")),
        flow.add_task(Custom("custom")),
        flow.add_task("ordinary"),
    ]
    flow.begin()
    tree = Scheduler(bunch).core_backend.tree
    budget = shell_runner._CommandBudget()
    budget.pending = shell_runner.MAX_PENDING_COMMANDS
    assert sum(tree.steps(flow, 10, budget)) == 3
    assert [n.try_no for n in tasks] == [0, 1, 1]
    assert observed == ["/f/custom"]


def test_only_the_outer_automatic_command_can_consume_its_reservation(monkeypatch):
    from takler._native.timing import ScheduleTiming
    from takler.exceptions import JobSubmissionError

    monkeypatch.setattr(shell_runner, "MAX_PENDING_COMMANDS", 1)

    async def scenario():
        started = []
        bunch = Bunch()
        flow = bunch.add_flow("f")
        outer, inner = (flow.add_task(ShellScriptTask(n)) for n in ("outer", "inner"))
        flow.begin()
        tree = Scheduler(bunch).core_backend.tree
        timing = tree.timing = ScheduleTiming()
        budget = shell_runner.command_budget()

        async def process(cmd, **kwargs):
            started.append(cmd[-1])
            assert budget.pending == 1

        def before():
            assert not budget.available
            assert (
                outer._native_ref.take_reservation(
                    outer.definition_generation, outer.attempt_id
                )
                is None
            )
            # Manual Run still checks immediate capacity and cannot borrow a slot.
            assert not inner.run()
            assert "capacity exhausted" in inner.aborted_reason

        def render():
            with pytest.raises(JobSubmissionError, match="capacity exhausted"):
                shell_runner.ShellRunner().spawn("reentrant")
            return "outer"

        monkeypatch.setattr(shell_runner, "run_process", process)
        monkeypatch.setattr(outer, "before_run", before)
        monkeypatch.setattr(outer, "create_job_script", render)
        monkeypatch.setattr(inner, "create_job_script", lambda: "inner")
        list(tree.steps(flow, 10, budget))
        assert outer.state.node_status is NodeStatus.submitted
        assert outer.try_no == inner.try_no == 1 and not tree.core.pending()
        assert tree._automatic is None and budget.pending == 1
        async with asyncio.timeout(2):
            while budget.pending:
                await asyncio.sleep(0)
        assert started == ["outer"]
        assert timing.counts["reserved"] == timing.counts["slot_free"] == 1
        assert timing.counts["enqueued"] == 1

    asyncio.run(scenario())


@pytest.mark.parametrize(
    "guard", ["ancestor", "resource", "trigger", "error", "render"]
)
def test_withdrawal_and_failures_leave_no_command_or_preparation(monkeypatch, guard):
    from takler._native.timing import ScheduleTiming
    from takler.exceptions import JobSubmissionError

    async def scenario():
        scheduler, flow, pool, shell = definition()
        gate = flow.add_task("gate")
        gate.add_event("allow")
        shell.add_trigger("./gate:allow == set")
        gate.set_event("allow", True)
        gate.suspend()
        tree = scheduler.core_backend.tree
        tree.flush()
        timing = tree.timing = ScheduleTiming()
        budget = shell_runner.command_budget()
        hooks = []

        def before():
            hooks.append("before")
            assert budget.pending == 1
            if guard == "ancestor":
                flow.suspend()
            if guard == "resource":
                pool.increment(1, "/external")
            if guard == "trigger":
                gate.set_event("allow", False)
            if guard == "error":
                raise RuntimeError("hook failure")

        def render():
            hooks.append("render")
            raise JobSubmissionError("cannot render")

        monkeypatch.setattr(shell, "before_run", before)
        monkeypatch.setattr(shell, "create_job_script", render)
        if guard == "error":
            with pytest.raises(RuntimeError, match="hook failure"):
                list(tree.steps(flow, 10, budget))
        else:
            list(tree.steps(flow, 10, budget))
        if guard == "render":
            assert shell.state.node_status is NodeStatus.aborted
            assert shell.try_no == 1 and hooks == ["before", "render"]
        else:
            assert hooks == ["before"]
            assert shell.state.node_status is NodeStatus.queued
            assert not shell.try_no and not shell.attempt_id
        assert not tree.core.pending() and not budget.pending
        assert timing.counts["reserved"] == timing.counts["slot_free"] == 1
        assert timing.counts["authorized"] == int(guard == "render")
        assert not timing.counts["enqueued"]
        assert shell.node_path not in pool.node_paths

    asyncio.run(scenario())


async def until(predicate):
    async with asyncio.timeout(5):
        while not predicate():
            await asyncio.sleep(0.001)


def queued_flows(monkeypatch):
    from takler._native.timing import ScheduleTiming

    bunch = Bunch()
    large = bunch.add_flow("big")
    small = bunch.add_flow("small")
    shells = []
    for flow, count in ((large, 9), (small, 2)):
        jobs = []
        for index in range(count):
            job = flow.add_task(ShellScriptTask("j" + str(index)))
            monkeypatch.setattr(job, "create_job_script", lambda n=job: n.node_path)
            jobs.append(job)
        shells.append(jobs)
    ordinary = large.add_task("ordinary")
    for flow in (large, small):
        flow.begin()
    small.suspend()
    scheduler = Scheduler(bunch, interval_main_loop=60)
    scheduler.slice_nodes = 3
    timing = scheduler.core_backend.tree.timing = ScheduleTiming()
    return scheduler, timing, *shells, ordinary


@pytest.mark.parametrize("cache", [0, 2, 256])
def test_small_flow_joins_a_saturated_fifo_and_every_tail_makes_progress(
    monkeypatch, cache
):
    from takler.server import shell_queue

    monkeypatch.setattr(shell_runner, "MAX_PENDING_COMMANDS", 1)
    monkeypatch.setattr(shell_runner, "MAX_RUNNING_COMMANDS", 1)
    monkeypatch.setattr(shell_queue, "MAX_WAITING_KEYS", cache)

    async def scenario():
        scheduler, timing, big, small, ordinary = queued_flows(monkeypatch)
        budget = shell_runner.command_budget()
        gates = asyncio.Semaphore(0)
        accepted = []

        async def process(cmd, **kwargs):
            accepted.append(cmd[-1])
            await gates.acquire()

        monkeypatch.setattr(shell_runner, "run_process", process)
        loop = asyncio.create_task(scheduler.run())
        try:
            await until(lambda: ordinary.try_no and len(accepted) == 1)
            queue = scheduler._shell_queue
            assert budget.pending == 1
            assert all(not node.try_no for node in big[1:] + small)
            assert queue.cached == min(cache, 8)
            assert timing.counts["overflows"] == int(cache < 8)
            assert timing.counts["waiting"] == 8
            # Let internal changes finish. Full queues add no self-notifications.
            await asyncio.sleep(0.12)
            before = timing.counts.copy()
            await asyncio.sleep(0.08)
            assert timing.counts == before
            assert len(budget.listeners) == 1
            small[0].get_flow().resume()
            await until(lambda: timing.counts["waiting"] == 10)
            assert len(queue.flows) == 2
            assert timing.counts["max_cached"] <= cache
            # The old head is now blocked. It cannot stall any other candidate.
            big[1].suspend()
            expected = [big[0], small[0], big[2], small[1], *big[3:]]
            for index in range(1, len(expected)):
                gates.release()
                await until(lambda: len(accepted) == index + 1)
                assert accepted[-1] == expected[index].node_path
            gates.release()
            await until(lambda: budget.pending == 0)
            assert accepted == [job.node_path for job in expected]
            assert not big[1].try_no and not big[1].attempt_id
            assert all(job.try_no == 1 for job in expected)
            assert queue.cached == 0 and not queue.flows and not budget.listeners
            assert timing.counts["reserved"] == timing.counts["slot_free"] == 10
            assert timing.counts["retry"] == 9
            assert timing.counts["overflow_checks"] == int(cache < 8)
            assert ordinary.try_no == 1
        finally:
            for _ in range(12):
                gates.release()
            await scheduler.stop()
            await loop

    asyncio.run(scenario())


def test_rebind_discards_cached_indexes_and_stop_unsubscribes(monkeypatch):
    from takler.core import Flow

    monkeypatch.setattr(shell_runner, "MAX_PENDING_COMMANDS", 1)

    async def scenario():
        scheduler, timing, big, small, ordinary = queued_flows(monkeypatch)
        budget = shell_runner.command_budget()
        held = budget.try_reserve()
        loop = asyncio.create_task(scheduler.run())
        try:
            await until(lambda: ordinary.try_no and timing.counts["waiting"] == 9)
            replacement = Flow("big")
            current = replacement.add_task(ShellScriptTask("j0"))
            replacement.begin()
            scheduler.core_backend.tree.attach([replacement])
            await until(lambda: timing.counts["waiting"] == 10)
            queue = scheduler._shell_queue
            assert queue.cached == 1
            assert budget.listeners
        finally:
            await scheduler.stop()
            await loop
        assert not queue.flows and not budget.listeners
        held.release()
        assert not budget.pending and not current.try_no
        assert all(not old.try_no for old in big)
        assert scheduler._requests is None

    asyncio.run(scenario())


def test_requeue_behind_an_overflow_cursor_never_rewinds_the_tail(monkeypatch):
    from takler.server import shell_queue

    monkeypatch.setattr(shell_runner, "MAX_PENDING_COMMANDS", 1)
    monkeypatch.setattr(shell_queue, "MAX_WAITING_KEYS", 1)

    async def scenario():
        scheduler, timing, big, small, ordinary = queued_flows(monkeypatch)
        budget = shell_runner.command_budget()
        gates = asyncio.Semaphore(0)
        accepted = []

        async def process(cmd, **kwargs):
            accepted.append(cmd[-1])
            await gates.acquire()

        monkeypatch.setattr(shell_runner, "run_process", process)
        loop = asyncio.create_task(scheduler.run())
        try:
            await until(lambda: ordinary.try_no and timing.counts["waiting"] == 8)
            gates.release()
            await until(lambda: len(accepted) == 2)
            big[0].requeue()
            await until(lambda: timing.counts["waiting"] == 9)
            assert scheduler._shell_queue.flows["big"].follow_up is not None
            for _ in range(9):
                gates.release()
            await until(lambda: not budget.pending and len(accepted) == 10)
            assert accepted == [job.node_path for job in [*big, big[0]]]
        finally:
            await scheduler.stop()
            await loop

    asyncio.run(scenario())


@pytest.mark.parametrize(
    "change",
    ["immediate", "cancel", "suspend", "requeue", "limit", "timeout", "replace"],
)
def test_delayed_shell_cannot_launch_after_a_definite_nonstart(monkeypatch, change):
    from takler.core import Flow

    monkeypatch.setattr(shell_runner, "MAX_RUNNING_COMMANDS", 1)

    async def scenario():
        scheduler, flow, pool, task = definition()
        tree = scheduler.core_backend.tree
        budget = shell_runner.command_budget()
        launched = []

        async def process(command, **kwargs):
            launched.append(command[-1])

        monkeypatch.setattr(shell_runner, "run_process", process)
        monkeypatch.setattr(task, "create_job_script", lambda: "old")
        flow.add_parameter("TAKLER_SHELL_JOB_CMD", "site-submit {{ TAKLER_JOB }}")
        if change == "timeout":
            monkeypatch.setattr(shell_runner, "QUEUE_WAIT_TIMEOUT_SECONDS", 0.01)
        await budget.processes.acquire()
        list(tree.steps(flow, 1, budget))
        assert budget.pending == pool.value == 1
        pending = next(iter(budget.waiting))
        previous = task.attempt_id
        if change != "immediate":
            await asyncio.sleep(0)
        if change in ("immediate", "cancel"):
            pending.cancel()
        elif change == "suspend":
            flow.suspend()
        elif change == "limit":
            pool.decrement(1, task.node_path)
        elif change == "requeue":
            task.requeue()
            monkeypatch.setattr(task, "create_job_script", lambda: "new")
            list(tree.steps(flow, 1, budget))
            assert task.attempt_id != previous
        elif change == "replace":
            replacement = Flow("large")
            fresh = replacement.add_task(ShellScriptTask("job"))
            replacement.begin()
            tree.attach([replacement])
        elif change == "timeout":
            await until(lambda: not budget.pending)
        budget.processes.release()
        await until(lambda: not budget.pending)
        assert not budget.waiting and budget.running == 0
        assert budget.processes._value == 1
        assert launched == (["new"] if change == "requeue" else [])
        if change == "requeue":
            assert task.state.node_status is NodeStatus.submitted and pool.value == 1
        elif change == "replace":
            assert not fresh.try_no and fresh.state.node_status is NodeStatus.queued
        else:
            assert task.state.node_status is NodeStatus.aborted
            assert task.attempt_id == previous and not task.submission_unknown_reason
            assert not pool.value and not pool.node_paths

    asyncio.run(scenario())


@pytest.mark.parametrize("result", ["cancel", "unknown", "reject", "active"])
def test_only_definite_failures_release_business_capacity(monkeypatch, result):
    from takler.exceptions import FlowStateError, JobSubmissionError

    async def scenario():
        scheduler, flow, pool, task = definition()
        tree = scheduler.core_backend.tree
        budget = shell_runner.command_budget()
        started = []

        async def process(command, **kwargs):
            started.append(asyncio.current_task())
            if result == "reject":
                raise JobSubmissionError("definitely rejected")
            if result == "unknown":
                raise TimeoutError("receipt lost")
            await asyncio.Event().wait()

        monkeypatch.setattr(shell_runner, "run_process", process)
        monkeypatch.setattr(task, "create_job_script", lambda: "submit")
        flow.add_parameter("TAKLER_SHELL_JOB_CMD", "site-submit {{ TAKLER_JOB }}")
        list(tree.steps(flow, 16, budget))
        attempt = task.attempt_id
        await until(lambda: started)
        if result == "active":
            task.init("confirmed")
        if result in ("cancel", "active"):
            started[0].cancel()
        await until(lambda: not budget.pending)
        assert not budget.waiting and not budget.running
        assert budget.processes._value == shell_runner.MAX_RUNNING_COMMANDS
        list(tree.steps(flow, 16, budget))
        assert task.try_no == 1 and task.attempt_id == attempt and len(started) == 1
        if result == "reject":
            assert task.state.node_status is NodeStatus.aborted
            assert not task.submission_unknown_reason and pool.value == 0
        elif result == "active":
            assert task.state.node_status is NodeStatus.active
            assert not task.submission_unknown_reason and pool.value == 1
        else:
            assert task.state.node_status is NodeStatus.submitted
            assert task.submission_unknown_reason and pool.value == 1
            with pytest.raises(FlowStateError, match="unknown"):
                task.requeue()
            task.init("confirmed")
            task.complete()
            assert not task.submission_unknown_reason and pool.value == 0

    asyncio.run(scenario())


def test_stopping_one_service_does_not_cancel_another_services_waiters(monkeypatch):
    monkeypatch.setattr(shell_runner, "MAX_RUNNING_COMMANDS", 1)

    async def scenario():
        budget = shell_runner.command_budget()
        await budget.processes.acquire()
        first, second = definition(), definition()
        launched = []

        async def process(cmd, **kwargs):
            launched.append(cmd[-1])

        monkeypatch.setattr(shell_runner, "run_process", process)
        for name, (scheduler, flow, pool, task) in zip(("a", "b"), (first, second)):
            monkeypatch.setattr(task, "create_job_script", lambda n=name: n)
            list(scheduler.core_backend.tree.steps(flow, 1, budget))
        assert len(budget.waiting) == 2
        first[0].begin_shutdown()
        assert first[3].state.node_status is NodeStatus.aborted
        assert second[3].state.node_status is NodeStatus.submitted
        budget.processes.release()
        await until(lambda: not budget.pending)
        assert launched == ["b"]

    asyncio.run(scenario())
