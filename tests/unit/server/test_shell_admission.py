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
        assert timing.counts["reserved"] == timing.counts["returned"] == 1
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
        assert timing.counts["reserved"] == timing.counts["returned"] == 1
        assert timing.counts["authorized"] == int(guard == "render")
        assert not timing.counts["enqueued"]
        assert shell.node_path not in pool.node_paths

    asyncio.run(scenario())
