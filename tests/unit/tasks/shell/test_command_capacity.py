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
