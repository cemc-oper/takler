"""Shared pending reservations and their ownership transitions."""

import asyncio

import pytest

from takler.exceptions import JobSubmissionError
from takler.tasks.shell import shell_runner as runner


def test_reservation_is_shared_consumed_once_and_held_through_callback(monkeypatch):
    monkeypatch.setattr(runner, "MAX_PENDING_COMMANDS", 1)

    async def fail(command, **kwargs):
        raise OSError("failed")

    async def scenario():
        budget = runner.command_budget()
        first, nested = runner.ShellRunner(), runner.ShellRunner()
        slot = budget.try_reserve()
        assert budget.try_reserve() is None
        with pytest.raises(JobSubmissionError, match="capacity exhausted"):
            nested.spawn("not reached")

        observed = []

        def callback(error):
            observed.append((budget.pending, type(error)))
            assert budget.try_reserve() is None

        first._reservation = slot
        task = first.spawn("test", on_failure=callback)
        with pytest.raises(JobSubmissionError, match="invalid submit reservation"):
            slot.handoff()
        slot.release()
        assert budget.pending == 1
        await asyncio.gather(task, return_exceptions=True)
        assert observed == [(1, OSError)]
        assert budget.pending == 0
        replacement = budget.try_reserve()
        slot.release(completed=True)
        assert budget.pending == 1
        replacement.release()
        replacement.release()
        assert budget.pending == 0

    monkeypatch.setattr(runner, "run_process", fail)
    asyncio.run(scenario())


@pytest.mark.parametrize("error", [RuntimeError, ValueError])
def test_create_task_failure_closes_coroutine_and_returns_reservation(
    monkeypatch, error
):
    async def scenario():
        seen = []

        def reject(coro):
            seen.append(coro)
            raise error("rejected")

        budget = runner.command_budget()
        with monkeypatch.context() as patch:
            patch.setattr(asyncio.get_running_loop(), "create_task", reject)
            with pytest.raises(JobSubmissionError if error is RuntimeError else error):
                runner.ShellRunner().spawn("fail")
        assert not budget.pending
        assert len(seen) == 1 and seen[0].cr_frame is None

    asyncio.run(scenario())


@pytest.mark.skipif(runner.os.name != "posix", reason="POSIX process groups")
def test_cancellation_reaps_the_real_submit_process_before_returning_slots(tmp_path):
    import os
    import shlex

    async def scenario():
        marker = tmp_path / "pid"
        budget = runner.command_budget()
        command = f"printf %s $$ > {shlex.quote(str(marker))} && exec sleep 30"
        job = runner.ShellRunner().spawn(command)
        try:
            async with asyncio.timeout(5):
                while not marker.exists() or not marker.read_text():
                    await asyncio.sleep(0.005)
            pid = int(marker.read_text())
            assert budget.pending == budget.running == 1
        finally:
            job.cancel()
            await asyncio.gather(job, return_exceptions=True)
        assert budget.pending == budget.running == 0 and not budget.waiting
        with pytest.raises(ProcessLookupError):
            os.kill(pid, 0)

    asyncio.run(scenario())


@pytest.mark.skipif(not hasattr(asyncio, "eager_task_factory"), reason="Python 3.12+")
def test_eager_task_factory_still_checks_after_the_template_returns(monkeypatch):
    async def scenario():
        loop = asyncio.get_running_loop()
        seen = []

        async def process(command, **kwargs):
            seen.append("spawned")

        monkeypatch.setattr(runner, "run_process", process)
        factory = loop.get_task_factory()
        try:
            loop.set_task_factory(asyncio.eager_task_factory)
            task = runner.ShellRunner().spawn(
                "submit", before_start=lambda: seen.append("checked")
            )
            seen.append("returned")
            await task
            await asyncio.sleep(0)
            assert seen == ["returned", "checked", "checked", "spawned"]
            assert not runner.command_budget().pending
        finally:
            loop.set_task_factory(factory)

    asyncio.run(scenario())
