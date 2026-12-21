"""C01-C03 use the shared loop budget and a real process creation boundary."""

import asyncio
from contextlib import contextmanager
from pathlib import Path
import shlex

import pytest

from takler.core import Bunch, NodeStatus
from takler.exceptions import FlowStateError
from takler.server.scheduler import Scheduler
from takler.tasks.shell import ShellScriptTask, shell_runner as runner


@contextmanager
def tree(monkeypatch, root, command=None):
    bunch = Bunch()
    flow = bunch.add_flow("f")
    flow.add_parameter("TAKLER_HOME", str(root))
    quota = flow.add_limit("shared", 1)
    task = flow.add_task(ShellScriptTask("a"))
    task.add_in_limit("shared")
    other = flow.add_task("b")
    other.add_in_limit("shared")
    flow.begin()
    scheduler = Scheduler(bunch)
    marker = root / "birth"
    monkeypatch.setattr(
        task,
        "create_job_script",
        lambda: command or "echo $$ >> " + shlex.quote(str(marker)),
    )
    try:
        yield bunch, task, other, quota
    finally:
        scheduler.query_service.close()


def hold(owner, job):
    return runner.hold_start(owner, job, job.definition_generation, job.attempt_id)


async def wait_for(check):
    async with asyncio.timeout(5):
        while not check():
            await asyncio.sleep(0.005)


@pytest.mark.parametrize(
    "position", ["registered", "full", "acquired", "halt", "timeout"]
)
def test_c02_cancellation_controls_the_final_launch_check(
    tmp_path, monkeypatch, position
):
    async def drive():
        budget = runner.command_budget()
        budget.processes = asyncio.Semaphore(0)
        with tree(monkeypatch, tmp_path) as (owner, job, other, quota):
            assert hold(owner, job) is None
            if position == "timeout":
                monkeypatch.setattr(runner, "QUEUE_WAIT_TIMEOUT_SECONDS", 0.02)
            assert job.run() and budget.pending == 1 and quota.value == 1
            assert runner.hold_start(owner, job, "wrong", job.attempt_id) is None
            assert (
                runner.hold_start(owner, job, job.definition_generation, "wrong")
                is None
            )
            if position != "registered":
                await asyncio.sleep(0)
            decision = hold(owner, job)
            assert decision and hold(owner, job) is None
            if position == "acquired":
                budget.processes.release()
                await asyncio.sleep(0)
            if position == "halt":
                runner.skip_pending_commands(owner)
            if position == "timeout":
                await wait_for(lambda: not budget.pending)
            owner._cancellations[job.node_path] = (
                job.definition_generation,
                job.attempt_id,
            )
            assert await decision.withdraw()
            assert not budget.waiting and budget.pending == budget.running == 0
            assert not (tmp_path / "birth").exists() and not other.attempt_id
            assert job.state.node_status is NodeStatus.submitted and quota.value == 1
            assert hold(owner, job) is None
            if position == "acquired":
                assert not budget.processes.locked()
            with pytest.raises(FlowStateError, match="pending"):
                job.submit()
            owner._cancellations.clear()
            job.abort("verified non-start")
            assert quota.value == 0 and not quota.node_paths
            assert other.run() and quota.value == 1
            decision.release()
            assert quota.node_paths == {other.node_path}

    asyncio.run(drive())


@pytest.mark.parametrize("halt", [True, False])
def test_rejected_cancellation_returns_the_command_to_its_owner(
    tmp_path, monkeypatch, halt
):
    async def drive():
        with tree(monkeypatch, tmp_path) as (owner, job, _, quota):
            assert job.run()
            budget = runner.command_budget()
            held = hold(owner, job)
            await asyncio.sleep(0)
            assert not (tmp_path / "birth").exists()
            if halt:
                runner.skip_pending_commands(owner)
                await wait_for(lambda: not budget.pending)
            held.release()
            held.release()
            await wait_for(lambda: not budget.pending)
            assert not await held.withdraw()
            assert not budget.running and not budget.waiting
            if halt:
                assert job.state.node_status is NodeStatus.aborted and not quota.value
            else:
                assert len((tmp_path / "birth").read_text().splitlines()) == 1
                assert (
                    quota.value == 1 and job.state.node_status is NodeStatus.submitted
                )

    asyncio.run(drive())


@pytest.mark.parametrize("boundary", ["creating", "started", "uncertain"])
def test_c03_process_creation_wins_even_before_pid_returned(
    tmp_path, monkeypatch, boundary
):
    create = asyncio.create_subprocess_exec

    async def drive():
        entered = asyncio.Event()
        proceed = asyncio.Event()
        handles = []

        async def parked(*args, **options):
            if boundary != "started":
                entered.set()
                await proceed.wait()
            process = await create(*args, **options)
            handles.append(process)
            if boundary == "uncertain":
                await process.wait()
                raise OSError("launch result unavailable")
            if boundary == "started":
                entered.set()
                await proceed.wait()
            return process

        monkeypatch.setattr(asyncio, "create_subprocess_exec", parked)
        command = "echo $$ >> " + shlex.quote(str(tmp_path / "birth")) + "; exit 1"
        with tree(monkeypatch, tmp_path, command) as (owner, job, other, quota):
            assert job.run()
            budget = runner.command_budget()
            await asyncio.wait_for(entered.wait(), 5)
            assert budget.pending == budget.running == 1 and not budget.waiting
            assert hold(owner, job) is None
            owner._cancellations[job.node_path] = (
                job.definition_generation,
                job.attempt_id,
            )
            proceed.set()
            await wait_for(lambda: not budget.pending)
            assert len(handles) == 1 and handles[0].returncode == 1
            assert (tmp_path / "birth").read_text().strip() == str(handles[0].pid)
            assert not budget.running and not budget.waiting
            assert (
                job.state.node_status is NodeStatus.submitted and not other.attempt_id
            )
            assert quota.node_paths == {job.node_path} and quota.value == 1
            assert not Path(f"/proc/{handles[0].pid}").exists()

    asyncio.run(drive())


def test_only_exact_owner_can_revoke_the_shared_loop_slot(tmp_path, monkeypatch):
    async def drive():
        with (
            tree(monkeypatch, tmp_path) as (one, job, _, _),
            tree(monkeypatch, tmp_path) as (two, another, _, _),
        ):
            assert job.run() and another.run()
            assert (
                runner.hold_start(
                    one, another, another.definition_generation, another.attempt_id
                )
                is None
            )
            identity = (job, job.definition_generation, job.attempt_id)
            assert two._native_tree.hold_pending_start(*identity) is None
            held = one._native_tree.hold_pending_start(*identity)
            assert held and hold(one, job) is None
            assert await held.withdraw()
            await wait_for(lambda: not runner.command_budget().pending)
            assert len((tmp_path / "birth").read_text().splitlines()) == 1
            assert job.attempt_id != another.attempt_id

    asyncio.run(drive())
