"""Exercise two real gRPC full readers, concurrent edits and a checkpoint.

The client barriers are after receipt of page 1. This is a retention,
consistency and overload check. Use full_service for ordinary read latency.
"""

import argparse
import asyncio
from contextlib import closing
import gc
import json
import os
from pathlib import Path
import resource
import tempfile
from threading import Event
from time import monotonic_ns
import weakref

from native.benches.full_service import Wire, full, inode
from native.benches.observe import PERIOD_NS
from native.benches.review import stats
from scripts.query_a_matrix_100k import make_tree
from takler.client.grpc_transport import GrpcTransport as Client
from takler.client.query_client import QueryClient
from takler.exceptions import QueryResponseError
from takler.protocol.commands import Command
from takler.serialization.checkpoint import restore_checkpoint
from takler.server import full_snapshot as limits
from takler.server.checkpoint import CheckpointManager
from takler.server.grpc_transport import GrpcTransport as Server
from takler.server.scheduler import Scheduler
from tests.integration.conftest import free_port


class PausedWire(Wire):
    """Keep the first reply on the client, outside the server's render lock."""

    def __init__(self, stub):
        super().__init__(stub)
        self.arrived = Event()
        self.release = Event()

    def ReadFullSnapshot(self, *args, **kwargs):
        reply = super().__getattr__("ReadFullSnapshot")(*args, **kwargs)
        if not self.arrived.is_set():
            self.arrived.set()
            if not self.release.wait(90):
                raise TimeoutError("client barrier")
        return reply


def read(host, port, mode, size, wide, ready):
    transport = Client(host=host, port=port, single_timeout=60, retry_window=0)
    transport.open()
    try:
        wire = transport.query_stub = PausedWire(transport.query_stub)
        ready[mode] = wire
        query = QueryClient(transport)
        start = monotonic_ns()
        if mode == "close":
            with closing(query.iter_full_snapshot()) as stream:
                assert next(stream)["path"] == "/"
            result = {"outcome": "closed_after_first_node"}
        else:
            result = full(query, mode, size, wide, last_suspended=mode == "assemble")
        assert not wire.failures and wire.calls["CancelFullSnapshot"] == 1
        return result | dict(
            elapsed_ms=(monotonic_ns() - start) / 1e6,
            calls=wire.calls,
            reply_bytes=wire.reply_bytes,
        )
    finally:
        transport.close()


def refused(query, expected):
    try:
        with closing(query.iter_full_snapshot()) as stream:
            next(stream)
    except QueryResponseError as exc:
        assert exc.code == "resource_exhausted" and exc.message == expected
        return exc.message
    raise AssertionError("unexpectedly accepted full reader")


def cancel_after_page(query):
    delivered = 0

    def cancelled():
        return delivered > 0

    try:
        for node in query.iter_full_snapshot(cancelled=cancelled):
            assert isinstance(node, dict)
            delivered += 1
    except QueryResponseError as exc:
        assert (
            exc.code == "resource_exhausted"
            and exc.message == "full snapshot cancelled"
        )
        assert delivered > 0
        return delivered
    raise AssertionError("expected more than one page")


async def pressure(service, query, version):
    """Hold two path selections in workers and two in the queue, then try RPC."""
    release = Event()
    entered = []

    def select():
        entered.append(True)
        if not release.wait(15):
            raise TimeoutError("selection barrier")
        return len(limits._paths(version, "/", None))

    total = limits.MAX_WORKERS + limits.MAX_WAITING
    work = [asyncio.create_task(service._bounded(select)) for _ in range(total)]
    try:
        async with asyncio.timeout(10):
            while service._waiting != total or len(entered) != limits.MAX_WORKERS:
                await asyncio.sleep(0.001)
        rejection = await asyncio.to_thread(
            refused, query, "full snapshot worker limit"
        )
        assert service._waiting == total and not service._leases
        assert len(entered) == limits.MAX_WORKERS
    finally:
        release.set()
        counts = await asyncio.gather(*work)
    assert counts == [len(version.index)] * total and service._waiting == 0
    return dict(workers=limits.MAX_WORKERS, queued=limits.MAX_WAITING, error=rejection)


class Observation:
    def __init__(self, service):
        self.service = service
        self.peak_bytes = 0
        self.peak_leases = 0
        self.peak_workers_and_waiters = 0
        self.lag = []
        self.collections = []
        self.gc_start = None
        self.timer = None

    def observe_gc(self, phase, info):
        if phase == "start":
            self.gc_start = monotonic_ns()
        elif self.gc_start is not None:
            self.collections.append((self.gc_start, monotonic_ns(), info["generation"]))
            self.gc_start = None

    def start(self):
        gc.callbacks.append(self.observe_gc)
        self.sample(monotonic_ns())

    def stop(self):
        if self.timer is not None:
            self.timer.cancel()
            self.timer = None
            gc.callbacks.remove(self.observe_gc)

    def sample(self, target):
        now = monotonic_ns()
        delay = max(0, now - target)
        self.lag.append((target, now))
        service = self.service
        charge = sum(v.reserved_bytes for v in service._leases.values())
        self.peak_bytes = max(
            self.peak_bytes, charge + service._node_cache.info()["bytes"]
        )
        self.peak_leases = max(self.peak_leases, len(service._leases))
        self.peak_workers_and_waiters = max(
            self.peak_workers_and_waiters, service._waiting
        )
        target += (delay // PERIOD_NS + 1) * PERIOD_NS
        self.timer = asyncio.get_running_loop().call_later(
            max(0, target - monotonic_ns()) / 1e9, self.sample, target
        )

    def report(self, overlap):
        assert self.peak_bytes <= limits.MAX_RETAINED_BYTES
        assert self.peak_workers_and_waiters <= limits.MAX_WORKERS + limits.MAX_WAITING
        worst = max(self.lag, key=lambda pair: pair[1] - pair[0])
        return dict(
            collections={
                generation: stats(
                    [(b - a) / 1e6 for a, b, g in self.collections if g == generation]
                )
                for generation in range(3)
            },
            collections_during_worst_delay=[
                g for a, b, g in self.collections if b >= worst[0] and a <= worst[1]
            ],
            sampled_peak_bytes=self.peak_bytes,
            sampled_leases=self.peak_leases,
            sampled_workers_and_waiters=self.peak_workers_and_waiters,
            lag=stats([(b - a) / 1e6 for a, b in self.lag]),
            lag_during_write=stats(
                [
                    (b - a) / 1e6
                    for a, b in self.lag
                    if overlap and b >= overlap[0] and a <= overlap[1]
                ]
            ),
        )


async def exercise(size, wide, directory, *, write_ms=200):
    if not __debug__:
        raise RuntimeError("enable assertions")
    bunch, tasks = make_tree(size, wide)
    target = tasks[-1].node_path
    for flow in bunch.flows.values():
        flow.begun = False
    scheduler = Scheduler(bunch)
    assert scheduler.core_backend.state_owner == "takler_core_native.LiveCore"
    store = scheduler.version_store
    assert store.pin().native is not None
    service = scheduler.query_service.full_snapshots
    host, port = "127.0.0.1", free_port()
    server = Server(scheduler, host=host, port=port)
    client = Client(host=host, port=port, single_timeout=60, retry_window=0)
    checkpoint = directory / "live.check"
    manager = CheckpointManager(bunch, checkpoint, interval=600)
    manager.query_scheduler = scheduler
    scheduler.checkpoint_manager = manager
    thresholds = gc.get_threshold()
    observed = Observation(service)
    ready, work, writes, roots = {}, {}, [], []

    async def start(mode):
        work[mode] = task = asyncio.create_task(
            asyncio.to_thread(read, host, port, mode, size, wide, ready)
        )
        async with asyncio.timeout(65):
            while mode not in ready or not ready[mode].arrived.is_set():
                if task.done():
                    await task
                    raise AssertionError("no first page")
                await asyncio.sleep(0.002)
        assert len(service._leases) == (1 if mode == "stream" else 2)
        return store.pin().state_version

    async def change(suspend):
        before = store.pin()
        roots.append(weakref.ref(before))
        command = Command.SUSPEND if suspend else Command.RESUME
        t = monotonic_ns()
        reply = await asyncio.to_thread(client.call, command, {"node_paths": [target]})
        writes.append((t, monotonic_ns()))
        assert reply.flag == 0 and reply.results[0].effect == "applied"
        current = store.pin()
        assert current.state_version > before.state_version
        assert current.native.state(target)[1] is suspend

    async def publish():
        if not await manager.write_checkpoint_async():
            raise RuntimeError("background checkpoint failed")
        return monotonic_ns()

    await server.start()
    client.open()
    observed.start()
    try:
        wire = client.query_stub = Wire(client.query_stub)
        query = QueryClient(client)
        saturation = await pressure(service, query, store.pin())
        first = await start("stream")
        assert await start("close") == first
        denied = await asyncio.to_thread(
            refused, query, "full snapshot retention limit"
        )
        ready["close"].release.set()
        cancelled = await work["close"]
        assert len(service._leases) == 1
        partial = await asyncio.to_thread(cancel_after_page, query)
        assert len(service._leases) == 1 and wire.calls["CancelFullSnapshot"] == 1
        await change(True)
        second = await start("assemble")
        assert first < second
        assert sorted(v.version.state_version for v in service._leases.values()) == [
            first,
            second,
        ]
        lower = monotonic_ns()
        save = asyncio.create_task(publish())
        temporary = None
        while not save.done():
            probe = monotonic_ns()
            temporary = next(directory.glob("live.check.tmp.*"), None)
            if temporary is not None:
                break
            lower = probe
            await asyncio.sleep(0.001)
        prepared = inode(temporary)
        ready["stream"].release.set()
        ready["assemble"].release.set()
        while True:
            await change(len(writes) % 2 == 0)
            if all(task.done() for task in work.values()):
                break
            await asyncio.sleep(write_ms / 1000)
        stream, assembly = await asyncio.gather(work["stream"], work["assemble"])
        assert stream["read_revision"] == first
        if assembly["outcome"] == "complete":
            assert assembly["read_revision"] == second
        upper = await save
        if prepared is not None:
            assert inode(checkpoint) == prepared
        interval = (lower, upper) if prepared is not None else None
        if tasks[-1].is_suspended():
            await change(False)
        latest = await asyncio.to_thread(query.read_full_snapshot, scope_path=target)
        assert latest.completion.state_version == store.pin().state_version
        assert latest.nodes_by_path[target]["summary"]["suspended"] is False
        await asyncio.sleep(0.05)
        assert not wire.failures and not service._leases and service._waiting == 0
        assert not manager._background_writes and not manager._background_reserved
        assert gc.get_threshold() == thresholds
        assert all(root() is None for root in roots)
        observed.stop()
        cache = service._node_cache.info()
        assert cache["bytes"] <= limits.MAX_NODE_CACHE_BYTES
        assert cache["entries"] <= limits.MAX_NODE_CACHE_ENTRIES
        saved = restore_checkpoint(checkpoint.read_bytes())
        assert saved.find_node(target).is_suspended()
        assert len(saved.flows) == len(bunch.flows)
        return dict(
            size=size,
            wide=wide,
            write_ms=write_ms,
            stream=stream,
            assembly=assembly,
            closed=cancelled,
            nodes_before_cancellation=partial,
            selection_pressure=saturation,
            owner_limit=denied,
            control_calls=wire.calls,
            control_reply_bytes=wire.reply_bytes,
            writes=stats([(b - a) / 1e6 for a, b in writes]),
            writes_during_save=stats(
                [
                    (b - a) / 1e6
                    for a, b in writes
                    if interval and b >= interval[0] and a <= interval[1]
                ]
            ),
            released_versions=len(roots),
            final_revision=latest.completion.state_version,
            checkpoint_bytes=checkpoint.stat().st_size,
            checkpoint_overlap=bool(interval),
            peak_kib=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss,
            cache=cache,
            **observed.report(interval),
        )
    finally:
        observed.stop()
        for wire in ready.values():
            wire.release.set()
        await asyncio.gather(*work.values(), return_exceptions=True)
        client.close()
        await server.stop()
        scheduler.query_service.close()
        assert not service._node_cache.info()["bytes"]
        if not await manager.stop():
            raise RuntimeError("final checkpoint failed")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--wide", action="store_true")
    parser.add_argument(
        "--write-ms", type=int, default=200, help="delay after a completed edit"
    )
    parser.add_argument("--size", default=100_000, type=int)
    args = parser.parse_args()
    if not __debug__ or not 500 <= args.size <= 100_000:
        parser.error("enable assertions and select 500 to 100000 tasks")
    if not 5 <= args.write_ms <= 5000:
        parser.error("use a write delay between 5 and 5000 milliseconds")
    os.umask(0o077)
    with tempfile.TemporaryDirectory() as directory:
        result = asyncio.run(
            exercise(args.size, args.wide, Path(directory), write_ms=args.write_ms)
        )
        print(json.dumps(result))


if __name__ == "__main__":
    main()
