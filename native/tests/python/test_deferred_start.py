"""Recheck a queued shell start against the current core at spawn time."""

import pytest

from takler.core import Bunch, NodeStatus
from takler.server.scheduler import Scheduler
from takler.tasks.shell import ShellScriptTask, shell_runner


@pytest.fixture
def submission(monkeypatch):
    monkeypatch.setenv("TAKLER_CORE_BACKEND", "rust")
    bunch = Bunch()
    flow = bunch.add_flow("f")
    limit = flow.add_limit("pool", 1)
    job = flow.add_task(ShellScriptTask("job"))
    job.add_in_limit("pool")
    flow.begin()
    scheduler = Scheduler(bunch)
    pending = []

    def queue(self, **callbacks):
        pending.append(callbacks)

    monkeypatch.setattr(shell_runner.ShellRunner, "spawn", queue)
    monkeypatch.setattr(job, "create_job_script", lambda: "orvix submit")
    monkeypatch.setattr(job, "_uses_orvix", lambda: True)
    assert job.run()
    assert limit.value == 1
    return scheduler, job, limit, pending


def test_unchanged_job_survives_load_but_missing_reservation_prevents_start(submission):
    scheduler, job, limit, pending = submission
    launch = pending[0]
    assert launch["before_start"]()
    scheduler.bunch.add_flow("unrelated")
    assert launch["before_start"]()
    limit.reset()
    assert not launch["before_start"]()
    launch["on_skipped"]()
    assert job.state.node_status is NodeStatus.aborted
    assert limit.value == 0 and not limit.node_paths


def test_old_callback_cannot_abort_new_attempt_and_uncertain_launch_remains_held(
    submission,
):
    scheduler, job, limit, pending = submission
    old = pending[0]
    job.requeue()
    assert job.run()
    assert not old["before_start"]()
    current = pending[1]
    old["on_failure"](TimeoutError("late"))
    old["on_skipped"]()
    assert job.try_no == 1 and current["before_start"]()
    assert job.submission_unknown_reason is None
    current["on_failure"](TimeoutError("acknowledgement missing"))
    assert not current["before_start"]()
    current["on_skipped"]()
    assert job.submission_unknown_reason and limit.value == 1
    job.init("worker")
    assert not job.submission_unknown_reason
    current["on_failure"](TimeoutError("late"))
    assert job.state.node_status is NodeStatus.active
    job.complete()
    assert limit.value == 0 and not scheduler.core_backend.tree.core.pending()
