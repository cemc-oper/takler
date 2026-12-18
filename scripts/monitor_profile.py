"""Measure complete Monitor v1 batches and the scheduler on a fixed synthetic tree.

Run each size and diagnostic setting in a fresh process. The client uses the
actual wire codec and dispatch on a local event loop, without a network. The
final reference traversal and reader comparison are outside the sampled loops.
"""

from __future__ import annotations

import argparse
import asyncio
from collections import Counter
from hashlib import sha256
import json
import resource
import time

from takler._native.timing import ScheduleTiming
from takler.client.monitor_view import receive_batch
from takler.protocol import monitor_v1 as wire
from takler.server.monitor import dispatch
from takler.server.monitor_codec import build
from takler.server.schedule_work import Turn
from takler.server.scheduler import Scheduler
from takler.tui.monitor import MonitorTuiView

from query_a_matrix_100k import make_tree


def now():
    return time.clock_gettime_ns(time.CLOCK_MONOTONIC_RAW)


class Channel:
    """Keep the synchronous receiver on a separate thread from dispatch."""

    def __init__(self, scheduler):
        self.scheduler = scheduler
        self.loop = asyncio.get_running_loop()
        self.log = Counter()

    async def exchange(self, request):
        data = wire.encode(request)
        before = now()
        reply = await dispatch(self.scheduler, data)
        self.log["dispatch_ns"] += now() - before
        self.log["request_bytes"] += len(data)
        self.log["response_bytes"] += len(reply)
        self.log[request.op] += 1
        result = wire.decode(reply, request=False)
        if isinstance(result, wire.Error):
            raise RuntimeError(result.code)
        return result

    def call(self, request):
        before = now()
        result = asyncio.run_coroutine_threadsafe(
            self.exchange(request), self.loop
        ).result(timeout=20)
        self.log["page_wait_ns"] += now() - before
        return result


def opening(key):
    return wire.Open(
        version=1,
        op="open",
        request_id=key,
        selection=wire.Selection(
            scope_path="/", depth=None, field_groups=list(wire.FULL_DEFAULT_GROUPS)
        ),
    )


async def transfer(channel, request, selection, previous, display, index):
    start = now()
    channel.log.clear()
    header = await channel.exchange(request)
    fixed = now()
    view, ack = await asyncio.to_thread(
        receive_batch, header, selection, channel.call, previous
    )
    applied = now()
    if display is None or not display.consecutive(view, index):
        display = MonitorTuiView(view, index)
    else:
        display.advance(view, index)
    indexed = now()
    result = await channel.exchange(ack)
    stop = now()
    assert isinstance(result, wire.Acked) and result.position == view.position
    return (
        view,
        display,
        header,
        dict(
            header_ms=(fixed - start) / 1e6,
            page_wait_ms=channel.log["page_wait_ns"] / 1e6,
            apply_ms=(applied - fixed - channel.log["page_wait_ns"]) / 1e6,
            display_index_ms=(indexed - applied) / 1e6,
            ack_ms=(stop - indexed) / 1e6,
            dispatch_ms=channel.log["dispatch_ns"] / 1e6,
            total_ms=(stop - start) / 1e6,
            pages=channel.log["page"],
            records=ack.proof.count,
            content_bytes=ack.proof.size,
            request_bytes=channel.log["request_bytes"],
            response_bytes=channel.log["response_bytes"],
            estimated_bytes=view.estimated_bytes,
            rebuilt_order=previous is None
            or previous.ordered_paths is not view.ordered_paths,
            changed=len(view.changed_paths),
            removed=len(view.removed_paths),
        ),
    )


def change(server, tasks, kind, iteration):
    tree = server.core_backend.tree
    registration = tree.registration
    flow = server.bunch.flows["flow000"]
    parameter = flow.user_parameters["FLOW_LABEL"]
    before = now()
    server._begin_write()
    try:
        if kind == "value":
            parameter.value = f"update-{iteration:04}"
        elif kind == "inherited":
            flow.add_parameter("FLOW_LABEL", f"update-{iteration:04}")
        else:
            start = 1 if kind == "sparse" else 0
            count = 1 if kind == "sparse" else min(len(tasks), 2049)
            for task in tasks[start : start + count]:
                if task.state.suspended:
                    task.resume()
                else:
                    task.suspend()
    finally:
        mutated = now()
        server._end_write()
    end = now()
    rebound = tree.registration is not registration
    assert rebound == (kind == "inherited")
    if rebound:
        assert parameter is not flow.user_parameters["FLOW_LABEL"]
        assert "_native_ref" not in vars(parameter)
    return dict(
        rebound=rebound,
        mutate_ms=(mutated - before) / 1e6,
        commit_ms=(end - mutated) / 1e6,
        writer_ms=(end - before) / 1e6,
    )


async def scan(server):
    """Complete one rotation, yielding the writer lock after each bounded slice."""
    cpu = time.process_time_ns()
    before = now()
    longest = slices = 0
    for name, flow in server.bunch.flows.items():
        assert server.core_backend._can_scan(server.bunch, name, flow)
        turn = Turn(name, flow, None)
        while True:
            async with server.query_state_lock:
                start = now()
                done = server._scan_slice(turn)
                longest = max(longest, now() - start)
                slices += 1
            if done:
                break
            await asyncio.sleep(0)
    return dict(
        wall_ms=(now() - before) / 1e6,
        cpu_ms=(time.process_time_ns() - cpu) / 1e6,
        slices=slices,
        max_locked_ms=longest / 1e6,
    )


async def reference(server, view):
    """Compare the installed bytes to the Python projection of this exact root."""
    service = server.query_service.monitors
    start = now()
    header = service.open(opening("reference"))
    reader = service.find(header)
    pinned = now()
    assert header.target == view.position
    try:
        expected = await asyncio.to_thread(
            build, reader.current, reader.selection, native=False
        )
        encoded = now()
        digest = sha256()
        for record in view.iter_records():
            digest.update(record)
        assert expected.proof.count == len(view.nodes) + 1
        assert expected.proof.sha256 == digest.hexdigest()
        return dict(
            pin_ms=(pinned - start) / 1e6,
            python_ms=(encoded - pinned) / 1e6,
            hash_ms=(now() - encoded) / 1e6,
            exact=True,
        )
    finally:
        service.shutdown(wire.Close(**header.address(), op="close"))


async def profile(size, diagnostics, repetitions, *, retain=False):
    before = now()
    bunch, tasks = make_tree(size, False)
    server = Scheduler(bunch)
    server.version_store.pin()
    setup = now()
    timing = (
        None
        if diagnostics == "off"
        else ScheduleTiming(2 << 20, detail=diagnostics == "detail")
    )
    server.core_backend.tree.timing = timing
    service = server.query_service.monitors
    channel = Channel(server)
    pins = []
    pin_ns = 0

    def sample():
        nonlocal pin_ns
        if retain:
            start = now()
            pins.append((server.version_store.current, service.observations.current))
            pin_ns += now() - start

    try:
        request = opening("primary")
        view, display, header, baseline = await transfer(
            channel, request, request.selection, None, None, 1
        )
        assert len(view.nodes) == size + len(bunch.flows) + 1
        assert baseline["records"] == len(view.nodes) + 1
        sample()
        runs = []
        index = 1
        for kind, n in (
            ("sparse", repetitions * 5),
            ("value", repetitions),
            ("inherited", repetitions),
            ("wide", repetitions),
        ):
            for i in range(n + 1):
                cpu = time.process_time_ns()
                writer = change(server, tasks, kind, i)
                index += 1
                pending = len(service.find(header).pending)
                pull = wire.Poll(**header.address(), op="poll", position=header.target)
                view, display, header, update = await transfer(
                    channel, pull, request.selection, view, display, index
                )
                if (i == n and kind != "value") or (i == 0 and kind == "wide"):
                    sample()
                cost = time.process_time_ns() - cpu
                assert (
                    view.get(tasks[1].node_path).suspended == tasks[1].state.suspended
                )
                if kind in {"value", "inherited"}:
                    assert update["changed"] == (
                        1 if kind == "value" else min(size, 1000) + 1
                    )
                    assert (
                        view.parameters(tasks[1].node_path)["FLOW_LABEL"]["value"]
                        == f"update-{i:04}"
                    )
                if kind == "sparse":
                    assert update["changed"] == 1 and not update["rebuilt_order"]
                if kind == "wide":
                    assert update["changed"] == min(len(tasks), 2049)
                runs.append(
                    dict(
                        kind=kind,
                        warmup=i == 0,
                        cpu_ms=cost / 1e6,
                        pending=pending,
                        **writer,
                        **update,
                    )
                )
        peak_before_reference = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
        if retain:
            assert len(pins) == 5 and len({v.state_version for v, _ in pins}) == 5
            assert pins[0][0].state_version < view.position.tree
        checked = await reference(server, view)
        await channel.exchange(wire.Close(**header.address(), op="close"))
        assert not service.readers and service.budget.retained == 0
        scans = [await scan(server) for _ in range(repetitions + 1)]
        assert not timing or timing.dropped == 0
        return dict(
            leaves=size,
            nodes=len(view.nodes),
            diagnostics=diagnostics,
            setup_ms=(setup - before) / 1e6,
            base=baseline,
            updates=runs,
            reference=checked,
            retained_roots=len(pins),
            capture_ms=pin_ns / 1e6,
            peak_before_reference_kib=peak_before_reference,
            scan_warmup=scans[0],
            scans=scans[1:],
            samples=len(timing.samples) if timing else 0,
            visits=timing.counts["visits"] if timing else None,
            peak_kib=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss,
        )
    finally:
        server.query_service.close()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--leaves", type=int, default=1000)
    parser.add_argument(
        "--diagnostics", choices=("off", "normal", "detail"), default="off"
    )
    parser.add_argument("--repetitions", type=int, default=5)
    parser.add_argument(
        "--retain", action="store_true", help="retain five sampled roots during writes"
    )
    args = parser.parse_args()
    if not 2 <= args.leaves <= 106300 or not 1 <= args.repetitions <= 10:
        parser.error("use 2..106300 leaves and 1..10 repetitions")
    print(
        json.dumps(
            asyncio.run(
                profile(
                    args.leaves, args.diagnostics, args.repetitions, retain=args.retain
                )
            ),
            allow_nan=False,
        )
    )


if __name__ == "__main__":
    main()
