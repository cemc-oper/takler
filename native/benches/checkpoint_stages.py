"""Measure fixed-version checkpoint stages and restart the same Python service."""

import argparse
import asyncio
from contextlib import ExitStack, asynccontextmanager, contextmanager
from datetime import datetime
import hashlib
import json
import multiprocessing
import os
from pathlib import Path
import shutil
import tempfile
from time import monotonic_ns as now
from unittest.mock import patch

from native.benches.review import stats
from takler.client.grpc_transport import GrpcTransport
from takler.core import Flow, HaltCause, NodeStatus
from takler.logging import configure
from takler.protocol.commands import Command, PingResponse
from takler.serialization.checkpoint import CheckpointDocument
from takler.server import TaklerServer, checkpoint
from takler.server.protocol.request import GRPC_METHOD_BY_COMMAND


HOST = "127.0.0.1"
PREPARE = checkpoint._prepare_fixed_version


def timed_prepare(version, saved_at, target):
    """Run in the actual spawned worker. Send only timings to the observer."""
    encoding = 0

    class TimedVersion:
        def checkpoint_stream(self, write, **kwargs):
            nonlocal encoding
            output = 0

            def emit(chunk):
                nonlocal output
                t = now()
                write(chunk)
                output += now() - t

            t = now()
            version.checkpoint_stream(emit, **kwargs)
            encoding = now() - t - output

    start = now()
    result = PREPARE(TimedVersion(), saved_at, target)
    end = now()
    metrics = dict(
        start=start, end=end, encoding=encoding, version=version.state_version
    )
    target.path.with_name("worker.json").write_text(json.dumps(metrics))
    return result


@contextmanager
def timed(owner, method, costs, key):
    original = getattr(owner, method)

    def call(*args, **kwargs):
        t = now()
        result = original(*args, **kwargs)
        assert key not in costs
        costs[key] = (now() - t) / 1e6
        return result

    with patch.object(owner, method, call):
        yield


def ping(port, ready, done, output):
    """Use a separate interpreter so the server cannot hold the sampler's GIL."""
    client = GrpcTransport(host=HOST, port=port, single_timeout=10, retry_window=0)
    client.open()
    try:
        samples = []
        attempts = 0
        method = GRPC_METHOD_BY_COMMAND[Command.PING]
        rpc = getattr(client.stub, method)

        def counted(*args, **kwargs):
            nonlocal attempts
            attempts += 1
            return rpc(*args, **kwargs)

        with patch.object(client.stub, method, counted):
            while not done.is_set() and multiprocessing.parent_process().is_alive():
                t = now()
                reply = client.call(Command.PING, {})
                samples.append((t, now()))
                assert isinstance(reply, PingResponse) and attempts == len(samples)
                if len(samples) == 25:
                    ready.set()
                done.wait(0.01)
        output.write_text(json.dumps(samples))
    finally:
        client.close()


@asynccontextmanager
async def observe(port, output):
    context = multiprocessing.get_context("spawn")
    ready, done = context.Event(), context.Event()
    observer = context.Process(target=ping, args=(port, ready, done, output))
    observer.start()
    try:
        async with asyncio.timeout(15):
            while not ready.is_set():
                if not observer.is_alive():
                    raise RuntimeError("Ping observer stopped before warmup")
                await asyncio.sleep(0.01)
        yield
    finally:
        done.set()
        await asyncio.to_thread(observer.join, 15)
        if observer.is_alive():
            observer.terminate()
            await asyncio.to_thread(observer.join)
        assert observer.exitcode == 0
        observer.close()


def pings(samples, start, end, *, inside=False):
    if inside:
        values = [b - a for a, b in samples if start <= a <= b <= end]
    else:
        values = [b - a for a, b in samples if a < end and b > start]
    result = stats([v / 1e6 for v in values])
    # Bound the time for which there is no request in flight. Include
    # both edges so a pause in the sampling thread cannot go unnoticed.
    cursor = start
    gap = 0
    for a, b in samples:
        if a < end and b > start:
            gap = max(gap, a - cursor)
            cursor = b
    result["gap_ms"] = round(max(gap, end - cursor) / 1e6, 3)
    return result


def make_service(path, port):
    return TaklerServer(
        host=HOST,
        bind_host=HOST,
        port=port,
        checkpoint_file=path,
        checkpoint_interval=3600,
        scheduler_interval=0.05,
    )


def digest(path):
    with path.open("rb") as source:
        return hashlib.file_digest(source, "sha256").digest()


def definitions(size):
    for offset in range(0, size, 1000):
        flow = Flow(f"flow{offset // 1000:03d}")
        flow.add_parameter("FLOW_LABEL", f"batch-{offset // 1000:03d}")
        for i in range(min(size - offset, 1000)):
            flow.add_task(f"task{i:04d}").state.node_status = NodeStatus.complete
        yield flow
    jobs = Flow("inflight")
    jobs.add_limit("slots", 2)
    for name in ("sent", "active"):
        jobs.add_task(name).add_in_limit("slots")
    yield jobs


async def save(manager):
    costs = {}
    path = manager.checkpoint_file
    sidecar = path.with_name("worker.json")
    sidecar.unlink(missing_ok=True)
    with (
        timed(manager, "_pin_fixed_for_write", costs, "pin_ms"),
        timed(manager, "_publish_prepared", costs, "publish_ms"),
        patch.object(checkpoint, "_prepare_fixed_version", timed_prepare),
    ):
        start = now()
        assert await manager.write_checkpoint_async()
        end = now()
    metrics = json.loads(sidecar.read_text())
    assert start < metrics["start"] < metrics["end"] < end
    worker = metrics["end"] - metrics["start"]
    costs["encode_ms"] = metrics["encoding"] / 1e6
    costs["output_ms"] = (worker - metrics["encoding"]) / 1e6
    costs["other_ms"] = (end - start) / 1e6 - sum(costs.values())
    costs["total_ms"] = (end - start) / 1e6
    assert min(costs.values()) >= 0
    assert manager._last_attempt_succeeded
    assert not manager._background_writes and manager._background_reserved == 0
    assert path.stat().st_mode & 0o777 == 0o600
    return (
        dict(**costs, bytes=path.stat().st_size, version=metrics["version"]),
        (start, end),
        (metrics["start"], metrics["end"]),
    )


async def source(size, path, retained, validation):
    server = make_service(path, 0)
    jobs = server.add_flows(definitions(size))[-1]
    jobs.begin()
    manager = server.checkpoint_manager
    manager.validation = checkpoint.CheckpointValidation(validation)
    output = path.with_name("ping.json")
    async with server:
        sent, active = jobs.children
        async with asyncio.timeout(10):
            while not all(job.attempt_id for job in jobs.children):
                await asyncio.sleep(0.005)
        client = GrpcTransport(
            host=HOST, port=server.port, single_timeout=10, retry_window=0
        )
        client.open()
        try:
            init = await asyncio.to_thread(
                client.call,
                Command.INIT,
                dict(
                    node_path=active.node_path,
                    task_id="running",
                    attempt_id=active.attempt_id,
                ),
            )
            assert not init.flag and active.state.node_status is NodeStatus.active
            assert sent.state.node_status is NodeStatus.submitted
            identities = [
                (t.attempt_id, t.definition_generation, t.job_password)
                for t in jobs.children
            ]
            assert sent.attempt_id != active.attempt_id
            async with observe(server.port, output):
                writes = []
                previous = None
                for _ in range(2):
                    # Read the revision without flushing the version store.
                    # The measured manager pin must include pending work.
                    revision = server.scheduler.query_changes.revision
                    result = await save(manager)
                    assert result[0]["version"] == revision
                    if previous is not None:
                        assert digest(manager.backup_file) == previous
                    # A second hard link would change the rotation algorithm.
                    previous = digest(path)
                    writes.append(result)
                workers = list(manager._background_pool._processes.values())
                assert len(workers) == 1 and workers[0].is_alive()
        finally:
            client.close()
        samples = json.loads(output.read_text())
        rest = pings(samples, samples[0][0], samples[24][1], inside=True)
        for costs, span, worker in writes:
            costs["ping"] = pings(samples, *span)
            costs["during_worker"] = pings(samples, *worker, inside=True)
        shutdown = now()
    closed = (now() - shutdown) / 1e6
    assert server.shutdown_checkpoint_ok and manager._background_pool is None
    assert not workers[0].is_alive() and workers[0].exitcode == 0
    # Restart from the second online save, independent of the shutdown write.
    assert digest(manager.backup_file) == previous
    shutil.copy(manager.backup_file, retained)
    return (
        server.port,
        identities,
        dict(
            rest=rest,
            cold=writes[0][0],
            warm=writes[1][0],
            shutdown_ms=closed,
            workers_reaped=len(workers),
        ),
    )


async def restore(size, path, port, identities):
    server = make_service(path, port)
    scheduler = server.scheduler
    manager = server.checkpoint_manager
    costs = {}
    validations = []
    validate = CheckpointDocument.model_validate

    def checked(*args, **kwargs):
        start = now()
        result = validate(*args, **kwargs)
        validations.append((now() - start) / 1e6)
        return result

    with ExitStack() as probes:
        probes.enter_context(
            patch.object(CheckpointDocument, "model_validate", staticmethod(checked))
        )
        for owner, method, label in (
            (manager, "_read_candidate", "load_ms"),
            (manager, "_restore_into_bunch", "reconstruct_ms"),
            (manager, "restore", "restore_ms"),
            (scheduler.version_store, "rebuild", "index_ms"),
        ):
            probes.enter_context(timed(owner, method, costs, label))
        start = now()
        async with server:
            costs["start_ms"] = (now() - start) / 1e6
            probes.close()
            costs["schema_ms"] = validations
            summary = manager.restore_summary
            assert summary["source"] == "primary" and summary["in_flight_count"] == 2
            assert HaltCause.recovery in server.bunch.server_state.halt_causes
            assert (
                len(scheduler.version_store.pin().index)
                == size + (size + 999) // 1000 + 4
            )
            jobs = server.bunch.find_flow("inflight")
            limit = jobs.find_limit("slots")
            sent, active = jobs.children

            def unchanged():
                assert limit.value == 2 and limit.node_paths == {
                    sent.node_path,
                    active.node_path,
                }
                assert sent.state.node_status is NodeStatus.submitted
                assert active.state.node_status is NodeStatus.active
                assert active.task_id == "running"
                for task, (attempt, generation, credential) in zip(
                    jobs.children, identities, strict=True
                ):
                    assert task.try_no == 1 and task.attempt_id == attempt
                    assert task.definition_generation == generation
                    if not credential or task.job_password != credential:
                        raise AssertionError("in-flight credential mismatch")

            unchanged()
            client = GrpcTransport(
                host=HOST, port=port, single_timeout=10, retry_window=0
            )
            client.open()
            try:

                async def request(operation, **payload):
                    return await asyncio.to_thread(client.call, operation, payload)

                # This benchmark has no independent submission history.
                assert (await request(Command.SERVER_RESUME)).flag == 33
                assert server.bunch.recovery_held
                scheduler._process_flow(jobs.name, jobs, datetime.now())
                unchanged()
                rejected = await request(
                    Command.COMPLETE,
                    node_path=sent.node_path,
                    attempt_id=active.attempt_id,
                )
                assert rejected.flag
                unchanged()
                for task in jobs.children:
                    identity = dict(
                        node_path=task.node_path, attempt_id=task.attempt_id
                    )
                    if task is sent:
                        assert not (
                            await request(Command.INIT, task_id="sent", **identity)
                        ).flag
                    assert not (await request(Command.COMPLETE, **identity)).flag
                    assert task.state.node_status is NodeStatus.complete
                assert not limit.value and not limit.node_paths
            finally:
                client.close()
    assert server.shutdown_checkpoint_ok
    return costs


async def measure(size, folder, *, validation="python"):
    retained = folder / "online.check"
    port, identities, results = await source(
        size, folder / "source.check", retained, validation
    )
    results["recovery"] = await restore(size, retained, port, identities)
    assert not list(folder.glob("*.tmp.*"))
    return dict(size=size, validation=validation, **results)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--size", type=int, default=10_000)
    parser.add_argument("--validation", choices=("python", "reuse"), default="python")
    args = parser.parse_args()
    if not __debug__ or not 1 <= args.size <= 100_000:
        parser.error("enable assertions and choose 1 to 100000 tasks")
    configure(level="WARNING")
    os.umask(0o077)
    with tempfile.TemporaryDirectory() as tmp:
        print(
            json.dumps(
                asyncio.run(measure(args.size, Path(tmp), validation=args.validation))
            )
        )
