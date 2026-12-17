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
