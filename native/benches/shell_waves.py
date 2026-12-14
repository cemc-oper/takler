"""Time ordered admission through real local shell entry and child reports."""

import argparse
import asyncio
from collections import Counter, defaultdict
from contextvars import ContextVar
import json
import os
from pathlib import Path
import shlex
import tempfile
from time import perf_counter_ns as now
from unittest.mock import patch

from native.benches.binding import Probe
from takler.core import Bunch, NodeStatus
from takler.logging import configure
from takler.protocol.commands import Command, CompleteCommand, ForceCommand, InitCommand
from takler.server.handlers import CommandHandlers
from takler.server.scheduler import Scheduler
from takler.tasks import ShellScriptTask


def fixture(folder, count, slots, background):
    marker = folder / "entered"
    script = folder / "entry.takler"
    script.write_text(
        "#!/bin/sh\nprintf '%s\\n' '{{ TASK }} {{ TAKLER_ATTEMPT_ID }}' >> "
        + shlex.quote(str(marker))
        + "\n"
    )
    bunch = Bunch()
    flow = bunch.add_flow("jobs")
    flow.add_parameter("TAKLER_HOME", str(folder))
    flow.add_limit("worker", slots)
    source = flow.add_task("gate")
    source.default_node_status = NodeStatus.complete
    jobs, targets = [], []
    for index in range(count):
        name = f"open{index}"
        source.add_event(name)
        targets.append(source.node_path + ":" + name)
        job = flow.add_task(ShellScriptTask(f"job{index:03d}", script))
        job.add_trigger(targets[-1] + " == set")
        job.add_in_limit("worker")
        jobs.append(job)
    for index in range(background):
        flow.add_task(f"idle{index}").default_node_status = NodeStatus.complete
    flow.begin()
    return Scheduler(bunch), flow, jobs, targets, marker


async def measure(folder, count=32, slots=4, background=1000):
    if count < 1 or not 1 <= slots <= 16 or count % slots or background < 0:
        raise ValueError("choose whole waves, 1 to 16 slots and nonnegative background")
    scheduler, flow, jobs, targets, marker = fixture(folder, count, slots, background)
    try:
        return await release(scheduler, flow, jobs, targets, slots, marker)
    finally:
        scheduler.query_service.close()


async def release(scheduler, flow, jobs, targets, slots, marker):
    tree = scheduler.core_backend.tree
    limit = flow.find_limit("worker")
    handler = CommandHandlers(scheduler)
    clock = defaultdict(list)
    current = ContextVar("submitting")
    hook = ShellScriptTask.do_run
    spawn = asyncio.create_subprocess_exec
    prepared, launched, processes, attempts = [], [], [], {}
    loop = asyncio.get_running_loop()

    def scan():
        scheduler.query_changes.begin()
        try:
            for _ in scheduler._flow_work(flow.name, flow, None):
                pass
        finally:
            scheduler.query_changes.end()

    def schedule(task):
        token = current.set(task.node_path)
        prepared.append(task.node_path)
        try:
            t = now()
            return hook(task)
        finally:
            clock["hook"].append(now() - t)
            current.reset(token)

    async def execute(*args, **kwargs):
        # The runner carries the hook's context into the deferred coroutine.
        launched.append(current.get())
        t = now()
        process = await spawn(*args, **kwargs)
        end = now()
        processes.append(process)
        clock["spawn"].append(end - t)
        clock["to_spawn"].append(end - start)
        return process

    async def report(command, payload):
        t = now()
        reply = await handler.handle(command, payload)
        clock["report"].append(now() - t)
        assert reply.flag == 0

    scan()
    assert not limit.value and not any(job.try_no for job in jobs)
    scheduler.version_store.pin()
    request = ForceCommand(paths=targets, state="set", recursive=False)
    start = now()
    reply = await handler.handle(Command.FORCE, request)
    clock["batch"].append(now() - start)
    assert [result.target for result in reply.results] == targets
    assert all(not r.flag and r.effect == "applied" for r in reply.results)
    paths = [task.node_path for task in jobs]
    with (
        patch.object(ShellScriptTask, "do_run", schedule),
        patch.object(asyncio, "create_subprocess_exec", execute),
    ):
        for end in range(slots, len(jobs) + 1, slots):
            wave = jobs[end - slots : end]
            probe = Probe(tree.core, timing=True)
            with patch.object(tree, "core", probe):
                t = now()
                scan()
                clock["scan"].append(now() - t)
            assert probe.calls["walk"] == 1
            assert probe.calls["prepare"] == probe.calls["authorize"] == slots
            clock["visit"].append(probe.durations["visit"])
            clock["admission"].append(
                probe.durations["prepare"] + probe.durations["authorize"]
            )
            assert prepared == paths[:end]
            assert limit.value == slots
            assert limit.node_paths == set(paths[end - slots : end])
            for task in wave:
                assert task.try_no == 1 and task.attempt_id
                assert task.definition_generation == flow.definition_generation
                attempts[task.name] = task.attempt_id
            assert len(set(attempts.values())) == end
            budget = loop._takler_command_budget
            async with asyncio.timeout(20):
                while budget.pending:
                    await asyncio.sleep(0.001)
            assert launched == paths[:end]
            assert not budget.waiting and len(processes) == end
            assert all(process.returncode == 0 for process in processes)
            assert Counter(marker.read_text().splitlines()) == Counter(
                f"{name} {attempt}" for name, attempt in attempts.items()
            )
            for task in wave:
                path = task.node_path
                identity = dict(node_path=path, attempt_id=attempts[task.name])
                assert task.state.node_status is NodeStatus.submitted
                await report(Command.INIT, InitCommand(task_id=task.name, **identity))
                assert task.state.node_status is NodeStatus.active
                assert task.task_id == task.name and path in limit.node_paths
                await report(Command.COMPLETE, CompleteCommand(**identity))
                assert task.state.node_status is NodeStatus.complete
                assert path not in limit.node_paths
            assert limit.value == 0 and not limit.node_paths
        elapsed = now() - start
        scan()
        assert prepared == launched == paths
        assert not tree.core.pending() and not loop._takler_command_budget.pending
    return dict(
        jobs=len(jobs),
        slots=slots,
        attempts=len(attempts),
        elapsed_ms=elapsed / 1_000_000,
        jobs_per_s=len(jobs) * 1e9 / elapsed,
        samples_ms={k: [v / 1_000_000 for v in values] for k, values in clock.items()},
    )


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.parse_args()
    if not __debug__:
        parser.error("enable assertions for measurements")
    configure(level="WARNING")
    os.umask(0o077)
    with tempfile.TemporaryDirectory() as folder:
        print(json.dumps(asyncio.run(measure(Path(folder)))))
