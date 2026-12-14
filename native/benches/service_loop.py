"""Measure the live command handler and the event loop in a fresh process."""

import argparse
import asyncio
from collections import defaultdict
import json
import math
import resource
import time

from schedule import fixture

from takler.core import Bunch, NodeStatus
from takler.logging import configure
from takler.protocol.commands import Command, LoadCommand, BeginCommand
from takler.protocol.query_v1 import PageRequest
from takler.server.handlers import CommandHandlers
from takler.server.scheduler import Scheduler


def stats(samples):
    if not samples:
        return {"count": 0}
    values = sorted(samples)
    return dict(
        count=len(values),
        p99_ms=round(values[math.ceil(len(values) * 0.99) - 1] * 1000, 3),
        max_ms=round(values[-1] * 1000, 3),
    )


async def measure(request):
    scheduler = Scheduler(Bunch(), interval_main_loop=0.02)
    handlers = CommandHandlers(scheduler)
    service = scheduler.query_service
    tree = scheduler.core_backend.tree
    timings = {}
    lag, reads = defaultdict(list), defaultdict(list)
    phase = "start"
    now = time.perf_counter
    scans = []
    original = scheduler._flow_work

    def steps(name, flow, at):
        count = 0
        start = now()
        for visited in original(name, flow, at):
            assert scheduler.query_state_lock.locked()
            count += 1
            yield visited
        scans.append((count, round((now() - start) * 1000, 2)))

    scheduler._flow_work = steps

    async def heartbeat():
        while True:
            started = now()
            stage = phase
            await asyncio.sleep(0.005)
            lag[stage].append(now() - started - 0.005)

    async def reader():
        query = PageRequest(
            kind="page_request", schema_version=1, depth=0, field_groups=["summary"]
        )
        while True:
            stage = phase
            begin = now()
            page = await service.page(query)
            assert page.kind == "page" and page.nodes[0].path == "/", page.kind
            reads[stage].append(now() - begin)
            await asyncio.sleep(0.04)

    async def action(name, operation, req):
        nonlocal phase
        phase = name
        await asyncio.sleep(0.012)
        start = now()
        result = await handlers.handle(operation, req)
        timings[name] = round((now() - start) * 1000, 2)
        assert not result.flag, result.message
        await asyncio.sleep(0)

    pulse = asyncio.create_task(heartbeat())
    reader_task = asyncio.create_task(reader())
    scheduling = asyncio.create_task(scheduler.run())
    try:
        await action("load", Command.LOAD, request)
        assert tree is scheduler.core_backend.tree
        assert (
            scheduler.version_store.pin().state_version
            == scheduler.query_changes.revision
        )
        await action("begin", Command.BEGIN, BeginCommand(flow_name="f"))
        phase = "scan"
        while len(scans) < 4:
            await asyncio.sleep(0.01)
        source = scheduler.bunch.find_node("/f/source")
        assert source.try_no == 1 and source.state.node_status is NodeStatus.submitted
        assert not tree.core.pending()
        assert not scheduler.bunch.find_flow("f").find_limit("work").node_paths
    finally:
        await scheduler.stop()
        await scheduling
        for task in (pulse, reader_task):
            task.cancel()
            try:
                await task
            except asyncio.CancelledError:
                pass
        service.close()
    return dict(
        ms=timings,
        bytes=len(request.flow_bytes),
        nodes=len(tree.nodes),
        scans=scans[:4],
        lag={k: stats(v) for k, v in lag.items()},
        reads={k: stats(v) for k, v in reads.items()},
        peak_kib=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss,
    )


if __name__ == "__main__":
    args = argparse.ArgumentParser()
    args.add_argument("--size", type=int, default=10000)
    configure(level="WARNING")
    flow = json.loads(fixture(args.parse_args().size))
    flow["root"] = flow["root"]["flows"][0]
    request = LoadCommand(flow_bytes=json.dumps(flow, separators=(",", ":")).encode())
    del flow
    print(json.dumps(asyncio.run(measure(request))))
