"""Measure one real scheduler wakeup per trial on a synthetic tree.

Run one layout per fresh Linux process. The only shell command is a local
no-op. Saturation, when requested, holds empty reservations for 25 ms after
the first blocked visit. Output contains durations and counts only.
"""

import argparse
import asyncio
import json
from pathlib import Path
import resource
import tempfile
import time

from takler._native.timing import ScheduleTiming, token
from takler.core import Bunch, NodeStatus
from takler.logging import configure
from takler.server.scheduler import Scheduler
from takler.tasks.shell import ShellScriptTask, shell_runner

LAYOUTS = ("front", "tail", "reverse", "cross", "shell", "full")


def fixture(size, layout, home):
    bunch = Bunch()
    main = bunch.add_flow("main")
    source = main.add_task("source")
    source.add_event("go")
    parent = bunch.add_flow("dest") if layout == "cross" else main
    shell = layout in ("shell", "full")
    if shell:
        parent.add_parameter("TAKLER_HOME", str(home))
        parent.add_parameter("TAKLER_SHELL_JOB_CMD", ": {{ TAKLER_TRY_NO }}")
        template = home / "empty.sh"
        template.write_text("# generated for {{ TAKLER_NAME }}\n")

    def add_target():
        if shell:
            return parent.add_task(ShellScriptTask("target", template))
        return parent.add_task("target")

    if layout in ("front", "reverse"):
        target = add_target()
    background = []
    for i in range(size - 2 - int(layout == "reverse")):
        if i % 100 == 0:
            group = parent.add_container(f"g{i // 100}")
        background.append(group.add_task(f"t{i}"))
    if layout not in ("front", "reverse"):
        target = add_target()
    reset = [target]
    trigger = source.node_path + ":go == set"
    if layout == "reverse":
        gate = main.add_task("gate")
        gate.add_complete_trigger(trigger, parse=True)
        gate.add_trigger("./source == complete", parse=True)
        target.add_trigger("./gate == complete", parse=True)
        reset.append(gate)
    else:
        target.add_trigger(trigger)
        target.trigger_expression.parse_expression()
        target.trigger_expression.ast.set_parent_node(target, bunch=bunch)
    for flow in bunch.flows.values():
        flow.begin()
    source.suspend()
    for task in background:
        task.suspend()
    scheduler = Scheduler(bunch, interval_main_loop=120)
    scheduler._event_driven = True
    scheduler.version_store.pin()
    return scheduler, source, reset


async def settle(scheduler, timing):
    # Wait through the last internal rescan, including any coalescing deadline.
    while True:
        previous = timing.counts["slices"]
        await asyncio.sleep(0.04)
        if (
            previous == timing.counts["slices"]
            and scheduler._requests is not None
            and scheduler._requests.deadline is None
            and not shell_runner.command_budget().pending
        ):
            return


async def heartbeat(lags):
    loop = asyncio.get_running_loop()
    while True:
        due = loop.time() + 0.005
        await asyncio.sleep(0.005)
        lags.append(max(0, loop.time() - due) * 1000)


def summary(timing, name, binding_calls, lag, release):
    def stamp(kind, node=""):
        return next(
            row.ns
            for row in timing.samples
            if row.kind == kind and (not node or row.node == node)
        )

    def duration(kind):
        return sum(row.value for row in timing.samples if row.kind == kind) / 1e6

    applied = stamp("applied", token("/main/source"))
    checked = stamp("checked", name)
    authorized = stamp("authorized", name)
    picked = stamp("picked")
    c = timing.counts
    assert c["authorized"] == c["submitted"] == 1 and not timing.dropped
    assert c["tick"] == 0 and applied <= picked <= checked <= authorized
    slices = [s for s in timing.samples if s.kind == "slice"]
    return dict(
        notify_ms=(stamp("notified") - applied) / 1e6,
        wait_ms=(picked - applied) / 1e6,
        cursor_ms=(checked - picked) / 1e6,
        permission_ms=(authorized - applied) / 1e6,
        capacity_ms=(release - stamp("waiting")) / 1e6 if release else 0,
        after_free_ms=(authorized - release) / 1e6 if release else 0,
        hooks_ms=duration("hooks"),
        render_ms=duration("render"),
        bindings=binding_calls,
        visits=c["visits"],
        visit_calls=c["bindings"],
        visit_ms=c["visit_ns"] / 1e6,
        host_calls=c["hooks"],
        slices=c["slices"],
        locked_ms=duration("slice"),
        max_lock_ms=c["max_locked_ns"] / 1e6,
        max_slice_gap_ms=max(
            ((b.ns - b.value - a.ns) / 1e6 for a, b in zip(slices, slices[1:])),
            default=0,
        ),
        lag_ms=max(lag, default=0),
        passes=c["picked"],
        slices_after_permission=sum(s.ns > authorized for s in slices),
    )


async def measure(args, home):
    scheduler, source, reset = fixture(args.leaves, args.layout, home)
    target = reset[0]
    tree = scheduler.core_backend.tree
    timing = tree.timing = ScheduleTiming(detail=True)
    budget = shell_runner.command_budget()
    runner = asyncio.create_task(scheduler.run())
    rows = []
    held = []
    try:
        await settle(scheduler, timing)
        assert timing.counts["tick"] == len(scheduler.bunch.flows)
        before = timing.counts["visits"]
        cpu = time.process_time()
        await asyncio.sleep(0.1)
        idle_cpu = (time.process_time() - cpu) * 1000
        assert timing.counts["visits"] == before
        for trial in range(args.repeats + 1):
            if trial:
                source.set_event("go", False)
                for node in reset:
                    node.requeue()
                await settle(scheduler, timing)
            if args.layout == "full":
                held = [
                    budget.try_reserve()
                    for _ in range(shell_runner.MAX_PENDING_COMMANDS)
                ]
                assert all(held) and not budget.available
            assert not target.try_no
            timing.drain()
            timing.counts.clear()
            lags = []
            monitor = asyncio.create_task(heartbeat(lags))
            start = tree.core.counts()[0]
            release = 0
            try:
                source.set_event("go", True)
                if held:
                    while not timing.counts["waiting"]:
                        await asyncio.sleep(0.001)
                    await asyncio.sleep(0.025)
                    release = timing.now()
                    for slot in held:
                        slot.release()
                    held.clear()
                await settle(scheduler, timing)
            finally:
                monitor.cancel()
                await asyncio.gather(monitor, return_exceptions=True)
            assert (
                target.try_no == 1 and target.state.node_status is NodeStatus.submitted
            )
            row = summary(
                timing,
                token(target.node_path),
                tree.core.counts()[0] - start,
                lags,
                release,
            )
            rows.append(dict(trial=trial, **row))
    finally:
        for slot in held:
            slot.release()
        await scheduler.stop()
        await runner
        scheduler.query_service.close()
    return dict(
        **vars(args),
        idle_cpu_ms_per_100ms=idle_cpu,
        warmup=0,
        samples=rows,
        clock="CLOCK_MONOTONIC_RAW",
        service_api=tree.native.SERVICE_API,
        peak_rss_kib=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss,
    )


async def compare_observer(args, home):
    """Use poll-to-submitted as a common independent clock with timing off/on."""
    scheduler, source, reset = fixture(args.leaves, args.layout, home)
    target = reset[0]
    tree = scheduler.core_backend.tree
    runner = asyncio.create_task(scheduler.run())
    rows = []
    try:
        await asyncio.sleep(0.25)
        for trial in range(args.repeats + 1):
            for enabled in (False, True) if trial % 2 == 0 else (True, False):
                source.set_event("go", False)
                for node in reset:
                    node.requeue()
                await asyncio.sleep(0.25)
                assert scheduler._requests.deadline is None and not target.try_no
                timing = ScheduleTiming() if enabled else None
                scheduler._requests.timing = tree.timing = timing
                start = time.clock_gettime_ns(time.CLOCK_MONOTONIC_RAW)
                source.set_event("go", True)
                while target.state.node_status is NodeStatus.queued:
                    await asyncio.sleep(0.001)
                elapsed = time.clock_gettime_ns(time.CLOCK_MONOTONIC_RAW) - start
                assert (
                    target.try_no == 1
                    and target.state.node_status is NodeStatus.submitted
                )
                if timing is not None:
                    assert timing.counts["authorized"] == 1 and not timing.dropped
                rows.append(
                    dict(trial=trial, enabled=enabled, observed_ms=elapsed / 1e6)
                )
                await asyncio.sleep(0.15)
    finally:
        await scheduler.stop()
        await runner
        scheduler.query_service.close()
    return dict(**vars(args), clock="CLOCK_MONOTONIC_RAW", samples=rows)


async def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--leaves", type=int, default=1000)
    parser.add_argument("--layout", choices=LAYOUTS, default="front")
    parser.add_argument("--repeats", type=int, default=3)
    parser.add_argument("--compare-observer", action="store_true")
    args = parser.parse_args()
    if args.compare_observer and args.layout != "tail":
        parser.error("use the unblocked tail layout to compare observers")
    if args.leaves < 4 or args.repeats < 1 or not __debug__:
        parser.error("use assertions, four or more leaves and a positive repeat count")
    configure(level="WARNING")
    async with asyncio.timeout(115):
        with tempfile.TemporaryDirectory() as folder:
            run = compare_observer if args.compare_observer else measure
            print(json.dumps(await run(args, Path(folder))))


if __name__ == "__main__":
    asyncio.run(main())
