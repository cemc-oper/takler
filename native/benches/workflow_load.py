"""Time equivalent local and client registrations without external jobs or transport."""

import argparse
import asyncio
from collections import Counter
from contextlib import ExitStack, contextmanager
import gc
import json
from time import perf_counter_ns
from unittest.mock import patch

import takler_core_native as native
from takler._native import loading, tree
from takler._native.builder import Layout
from takler.core import Bunch, NodeStatus
from takler.logging import configure
from takler.protocol.commands import BeginCommand, Command, LoadCommand
from takler.serialization import builder, export_definition
from takler.serialization.version import VersionStore
from takler.server import TaklerServer
from takler.server.handlers import CommandHandlers


def definition(count, size, triggers):
    bunch = Bunch()
    for i in range(count):
        flow = bunch.add_flow(f"f{i}")
        if not i:
            flow.add_limit("worker", 1)
        for j in range(size):
            task = flow.add_task(f"t{j}")
            task.add_parameter("label", "forecast-cycle-" + str(j).zfill(6))
            if not i and not j:
                task.add_event("ready")
            elif triggers and j % 2 == 0:
                task.add_trigger("/f0/t0:ready == set")
            if j == 2:
                task.add_in_limit("worker", "/f0")
    return bunch


@contextmanager
def phases(cost):
    """Record inclusive wall times in a single-writer run. Never sum nested spans."""
    with ExitStack() as stack:

        def watch(owner, method, key):
            original = getattr(owner, method)

            def measure(*args, **kwargs):
                start = perf_counter_ns()
                result = original(*args, **kwargs)
                cost[key] += perf_counter_ns() - start
                return result

            stack.enter_context(patch.object(owner, method, measure))

        watch(builder, "parse_definition", "schema")
        watch(loading, "_construct_document", "document")
        references = builder.reference_bindings
        prepare = VersionStore.prepare_bulk

        def resolve(*args, **kwargs):
            start = perf_counter_ns()
            yield from references(*args, **kwargs)
            cost["claims"] += perf_counter_ns() - start

        async def publish(*args, **kwargs):
            start = perf_counter_ns()
            await prepare(*args, **kwargs)
            cost["bulk"] += perf_counter_ns() - start

        stack.enter_context(patch.object(builder, "reference_bindings", resolve))
        stack.enter_context(patch.object(VersionStore, "prepare_bulk", publish))
        watch(Layout, "__init__", "projection")
        watch(Layout, "encode", "encode")
        watch(native.LiveCore, "append", "append")
        watch(native, "LiveCore", "register")
        watch(tree.LiveTree, "activate", "activate")
        watch(loading.Addition, "publish", "append_publish")
        watch(VersionStore, "rebuild", "version")
        yield


async def measure(operation, diagnostics=None):
    loop = asyncio.get_running_loop()
    lag = 0.0
    interval = 0.005
    peak = 0.0
    collections = []

    def collect(phase, info):
        collections.append((loop.time(), phase, info["generation"]))

    def observe(now):
        nonlocal lag, peak
        if now - due > lag:
            lag, peak = now - due, now

    def sample():
        nonlocal alarm, due
        now = loop.time()
        observe(now)
        due = now + interval
        alarm = loop.call_at(due, sample)

    start_time = loop.time()
    due = start_time + interval
    alarm = loop.call_at(due, sample)
    if diagnostics is not None:

        def first():
            diagnostics["first_yield"] = round((loop.time() - start_time) * 1000, 3)

        scheduled = loop.call_soon(first)
        gc.callbacks.append(collect)
    start = perf_counter_ns()
    try:
        await operation()
    finally:
        end = perf_counter_ns()
        alarm.cancel()
        observe(loop.time())
        if diagnostics is not None:
            scheduled.cancel()
            gc.callbacks.remove(collect)
            pauses = [
                (b - a, a, b)
                for (a, event, gen), (b, other, gen2) in zip(
                    collections, collections[1:]
                )
                if event == "start" and other == "stop" and gen == gen2
            ]
            diagnostics.update(
                peak_end=round((peak - start_time) * 1000, 3) if peak else None,
                gc_max=round(max((d for d, _, _ in pauses), default=0) * 1000, 3),
                gc_at_peak=round(
                    sum(max(0, min(b, peak) - max(a, peak - lag)) for _, a, b in pauses)
                    * 1000,
                    3,
                ),
            )
    return round((end - start) / 1e6, 3), round(lag * 1000, 3)


async def exercise(mode, count, size, triggers):
    gc.collect()
    server = TaklerServer()
    scheduler = server.scheduler
    handler = CommandHandlers(scheduler)
    store = scheduler.version_store
    original = store.pin()
    start = perf_counter_ns()
    source = definition(count, size, triggers)
    built = perf_counter_ns()
    flows = tuple(source.flows.values())
    requests = [
        LoadCommand(flow_bytes=export_definition(f).model_dump_json().encode())
        for f in flows
    ]
    exported = perf_counter_ns()
    cost = Counter()

    async def attach():
        if mode == "load":
            for request in requests:
                response = await handler.handle(Command.LOAD, request)
                assert response.flag == 0, response.flag
        elif mode == "batch":
            assert server.add_flows(flows) == flows
        else:
            # Unbound local triggers normally resolve within a single Flow.
            # Bind the complete definition before the first local registration.
            start = perf_counter_ns()
            builder.bind_expressions(source)
            cost["expressions"] = perf_counter_ns() - start
            builder.validate_references(source)
            for flow in flows:
                assert server.add_flow(flow) is flow
        start = perf_counter_ns()
        view = store.pin()
        cost["pin"] = perf_counter_ns() - start
        assert len(view.index) == 1 + count * (size + 1)
        assert len(original.index) == 1

    async def begin():
        result = await handler.handle(Command.BEGIN, BeginCommand(flow_name=""))
        assert not result.flag
        store.pin()

    with phases(cost):
        attach_ms, attach_lag = await measure(attach)
    assert tuple(server.bunch.flows) == tuple(f.name for f in flows)
    assert all(not flow.begun for flow in server.bunch.flows.values())
    begin_probe = {}
    begin_ms, begin_lag = await measure(begin, begin_probe)
    gate = server.bunch.find_node("/f0/t0")
    jobs = [server.bunch.find_node(f"/f{i}/t2") for i in range(count)]
    pool = server.bunch.find_flow("f0").find_limit("worker")
    for i, job in enumerate(jobs):
        assert (job is flows[i].children[2]) == (mode != "load")
        assert job.in_limit_manager.in_limit_list[0].limit is pool
        assert job.state.node_status is NodeStatus.queued and not job.try_no
        if triggers:
            assert not job.check_dependencies()
    gate.set_event("ready", True)
    assert all(t.check_dependencies() for t in jobs)
    jobs[0].run()
    assert pool.node_paths == {jobs[0].node_path}
    assert not jobs[1].check_in_limit_up()
    if mode == "load":
        pinned = store.pin()
        assert (await handler.handle(Command.LOAD, requests[-1])).flag
        assert len(store.pin().index) == len(pinned.index)
        assert pool.node_paths == {jobs[0].node_path}
    jobs[0].complete()
    assert jobs[1].check_in_limit_up() and not pool.value and not pool.node_paths
    server.bunch._native_tree.close()
    return dict(
        mode=mode,
        tasks=size * count,
        triggers=triggers,
        build=round((built - start) / 1e6, 3),
        export=round((exported - built) / 1e6, 3),
        bytes=sum(len(r.flow_bytes) for r in requests),
        attach=attach_ms,
        attach_lag=attach_lag,
        begin=begin_ms,
        begin_lag=begin_lag,
        begin_probe=begin_probe,
        stages={name: round(ns / 1e6, 3) for name, ns in cost.items()},
    )


async def main(args):
    configure(level="WARNING")
    for i in range(args.rounds):
        modes = args.modes[i % len(args.modes) :] + args.modes[: i % len(args.modes)]
        for mode in modes:
            result = await exercise(mode, args.flows, args.size, not args.plain)
            print("LOAD", json.dumps(result), flush=True)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--flows", type=int, default=10)
    parser.add_argument("--size", type=int, default=1000)
    parser.add_argument("--rounds", type=int, default=3)
    parser.add_argument("--plain", action="store_true")
    modes = ["single", "batch", "load"]
    parser.add_argument("--modes", nargs="+", choices=modes, default=modes)
    args = parser.parse_args()
    if not __debug__ or args.flows < 2 or args.size < 3 or args.rounds < 1:
        parser.error("enable assertions and use at least two flows of three tasks")
    asyncio.run(main(args))
