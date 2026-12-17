"""Production command ceilings with a controlled submit-process boundary."""

import asyncio
from collections import Counter
from pathlib import Path

import pytest

from takler._native.timing import ScheduleTiming, token
from takler.core import Bunch, NodeStatus
from takler.server.scheduler import Scheduler
from takler.tasks.shell import ShellScriptTask, shell_runner


async def wait_until(condition):
    async with asyncio.timeout(90):
        while not condition():
            await asyncio.sleep(0.002)


@pytest.mark.parametrize("size", [16, 128, 129, 512, 1681])
def test_slow_acceptance_reaches_the_real_ceiling_and_drains(
    tmp_path, monkeypatch, size
):
    template = tmp_path / "test.sh"
    template.write_text("# {{ TAKLER_NAME }} {{ TAKLER_ATTEMPT_ID }}\n")
    bunch = Bunch()
    large = bunch.add_flow("burst")
    small = bunch.add_flow("small")
    for flow in (large, small):
        flow.add_parameter("TAKLER_HOME", str(tmp_path))
        flow.add_parameter(
            "TAKLER_SHELL_JOB_CMD", "accept {{ TAKLER_NAME }} {{ TAKLER_ATTEMPT_ID }}"
        )
    jobs = [large.add_task(ShellScriptTask(f"j{i}", template)) for i in range(size)]
    ordinary = large.add_task("ordinary")
    late = small.add_task(ShellScriptTask("late", template))
    large.begin()
    small.begin()
    small.suspend()
    scheduler = Scheduler(bunch, interval_main_loop=120)
    scheduler._event_driven = True
    timing = scheduler.core_backend.tree.timing = ScheduleTiming(200_000)

    async def scenario():
        budget = shell_runner.command_budget()
        gate = asyncio.Event()
        receipts = []
        errors = []

        async def process(cmd, **kwargs):
            try:
                assert cmd[:2] == ["/bin/sh", "-c"]
                _, path, attempt = cmd[-1].split()
                await gate.wait()
                receipts.append((path, attempt))
                node = bunch.find_node(path)
                assert node.attempt_id == attempt
                assert Path(node.job_path).read_text() == f"# {path} {attempt}"
                node.init("accepted")
                node.complete()
            except Exception as exc:
                errors.append(exc)
                raise

        monkeypatch.setattr(shell_runner, "run_process", process)
        loop = asyncio.create_task(scheduler.run())
        try:
            await wait_until(lambda: ordinary.try_no and budget.running == 16)
            peak = min(size, 128)
            assert budget.pending == peak and len(budget.waiting) == peak - 16
            assert timing.counts["waiting"] == size - peak
            assert all(job.try_no == 1 for job in jobs[:peak])
            assert all(
                not job.try_no
                and job.attempt_id is None
                and job.state.node_status is NodeStatus.queued
                and not job.job_path
                for job in jobs[peak:]
            )
            assert not receipts and not errors
            if size > 128:
                small.resume()
                await wait_until(lambda: "small" in scheduler._shell_queue.flows)
            gate.set()
            expected = [*jobs, late] if size > 128 else jobs
            await wait_until(
                lambda: not budget.pending and not scheduler._shell_queue.flows
            )
            assert not errors
            assert len(receipts) == len(expected)
            assert Counter(receipts) == Counter(
                (j.node_path, j.attempt_id) for j in expected
            )
            assert len({attempt for _, attempt in receipts}) == len(expected)
            assert all(
                j.try_no == 1 and j.state.node_status is NodeStatus.complete
                for j in expected
            )
            assert not timing.dropped
            authorized = [
                (s.node, s.attempt)
                for s in timing.samples
                if s.kind == "authorized" and s.node != token(ordinary.node_path)
            ]
            assert Counter(authorized) == Counter(
                (token(p), token(a)) for p, a in receipts
            )
            order = [key for key, _ in authorized]
            assert [key for key in order if key != token(late.node_path)] == [
                token(j.node_path) for j in jobs
            ]
            if size > 128:
                assert order.index(token(late.node_path)) == 129
            assert max(s.value for s in timing.samples if s.kind == "reserved") == peak
            assert max(s.value for s in timing.samples if s.kind == "spawned") == 16
            for kind in ("reserved", "slot_free", "enqueued", "spawned", "exited"):
                assert timing.counts[kind] == len(expected), kind
            assert not budget.listeners and not budget.waiting
            assert budget.running == 0 and budget.processes._value == 16
        finally:
            gate.set()
            await scheduler.stop()
            await loop

    asyncio.run(scenario())
