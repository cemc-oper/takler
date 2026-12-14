"""Measure real loopback queries against a fixed Rust version on Linux.

Run from the repository root with the installed candidate and test dependencies.
Use a fresh process for each measurement so high-water marks stay independent.
"""

import argparse
import asyncio
from collections import Counter
import json
import os
from pathlib import Path
import resource
import tempfile
from time import monotonic_ns

from scripts.query_a_matrix_100k import make_tree, wide_value
from takler.client.full_snapshot import FullSnapshotComplete
from takler.client.grpc_transport import GrpcTransport as Client
from takler.client.query_client import QueryClient
from takler.exceptions import QueryResponseError
from takler.server.checkpoint import CheckpointManager
from takler.server.grpc_transport import GrpcTransport as Server
from takler.server.scheduler import Scheduler
from tests.integration.conftest import free_port


class Wire:
    """Count replies below retry and decoding, including cleanup."""

    def __init__(self, stub):
        self.stub = stub
        self.calls = Counter()
        self.reply_bytes = 0
        self.failures = 0

    def __getattr__(self, method):
        rpc = getattr(self.stub, method)

        def call(*args, **kwargs):
            self.calls[method] += 1
            try:
                reply = rpc(*args, **kwargs)
            except Exception:
                self.failures += 1
                raise
            self.reply_bytes += len(reply.json)
            return reply

        return call


def full(query, mode, size, wide, *, last_suspended=False):
    expected = 1 + (size + 999) // 1000 + size
    paths = {f"/flow{i // 1000:03d}/task{i % 1000:04d}": i for i in (0, size - 1)}
    try:
        if mode == "assemble":
            snapshot = query.read_full_snapshot()
            count = len(snapshot.nodes_by_path)
            completion = snapshot.completion
            endpoints = {p: snapshot.nodes_by_path[p] for p in paths}
        else:
            count = 0
            completion = None
            endpoints = {}
            for item in query.iter_full_snapshot():
                if isinstance(item, FullSnapshotComplete):
                    completion = item
                else:
                    count += 1
                    if item["path"] in paths:
                        endpoints[item["path"]] = item
    except QueryResponseError as exc:
        if (
            mode == "assemble"
            and wide
            and exc.code == "resource_exhausted"
            and exc.message == "full snapshot assembly budget; use iter_full_snapshot"
        ):
            return {"outcome": "assembly_limit"}
        raise

    assert completion is not None
    assert completion.total_nodes == count == expected
    for path, index in paths.items():
        row = endpoints[path]
        assert row["summary"]["status"] == "complete"
        assert row["summary"]["suspended"] is (last_suspended and index == size - 1)
        params = row["groups"]["parameters"]["user"]
        values = [p["value"] for p in params if p["name"] == "PAYLOAD"]
        assert values == ([wide_value(index)] if wide else [])
    return {
        "outcome": "complete",
        "nodes": count,
        "record_bytes": completion.total_bytes,
        "read_revision": completion.state_version,
    }


def inode(path):
    if path is not None:
        try:
            return path.stat().st_ino
        except FileNotFoundError:
            pass
    return None


def read(query, mode, size, wide, view, temporary):
    timings = []

    def measure(label, operation, *args):
        before = inode(temporary)
        start = monotonic_ns()
        observed = inode(temporary)
        result = operation(*args)
        elapsed = monotonic_ns() - start
        after = inode(temporary)
        timings.append(
            dict(
                operation=label,
                ms=elapsed / 1e6,
                overlap=observed is not None,
                inside=before is not None and before == after,
            )
        )
        return result

    if mode == "stable":
        for _ in range(10):
            previous = view.revision
            view = measure("same_revision", query.read_since, view)
            assert not view.stale_scopes and not view.removed_paths
            if view.revision == previous:
                assert not view.changed_paths
            else:
                # Publication updates the service timestamp, even in a static tree.
                assert view.revision > previous and set(view.changed_paths) <= {"/"}
                timings[-1]["operation"] = "service_update"
            path = "/flow000/task0000"
            detail = measure("detail", query.read_detail, view, path, ["parameters"])
            assert detail.path == path and detail.requested_groups == ["parameters"]
        result = {
            "outcome": "complete",
            "nodes": len(view.nodes),
            "read_revision": view.revision,
        }
    else:
        result = measure(mode, full, query, mode, size, wide)
    return result | {"timings": timings}


async def exercise(mode, size, wide, directory, during_save):
    bunch, _ = make_tree(size, wide)
    for flow in bunch.flows.values():
        flow.begun = False
    scheduler = Scheduler(bunch)
    assert scheduler.core_backend.name == "rust"
    assert scheduler.core_backend.state_owner == "takler_core_native.LiveCore"
    version = scheduler.version_store.pin()
    assert version.native is not None
    revision = version.state_version
    host, port = "127.0.0.1", free_port()
    server = Server(scheduler, host=host, port=port)
    transport = Client(host=host, port=port, single_timeout=60, retry_window=0)
    checkpoint = directory / "state.check"
    manager = None
    service = scheduler.query_service.full_snapshots
    await server.start()
    try:
        transport.open()
        query = QueryClient(transport)
        view = None
        if mode == "stable":
            view = await asyncio.to_thread(query.read_snapshot)
            assert (
                view.revision == revision
                and len(view.nodes) == 1 + (size + 999) // 1000 + size
            )
        wire = Wire(transport.query_stub)
        transport.query_stub = wire
        temporary = None
        save = None
        if during_save:
            manager = CheckpointManager(bunch, checkpoint, interval=600)
            scheduler.checkpoint_manager = manager
            manager.query_scheduler = scheduler
            save = asyncio.create_task(manager.write_checkpoint_async())
            while not save.done():
                temporary = next(directory.glob("state.check.tmp.*"), None)
                if temporary is not None:
                    break
                await asyncio.sleep(0.001)
        prepared = inode(temporary)
        if prepared is None:
            temporary = None
        prepared_peak = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
        result = await asyncio.to_thread(read, query, mode, size, wide, view, temporary)
        if save is not None:
            if not await save:
                raise RuntimeError("background checkpoint failed")
            assert checkpoint.is_file()
            if prepared is not None:
                assert inode(checkpoint) == prepared
            result["checkpoint_bytes"] = checkpoint.stat().st_size
        final = scheduler.version_store.pin().state_version
        assert final > revision if during_save else final == revision
        if result["outcome"] == "complete":
            assert result["read_revision"] in (revision, final)
        assert not wire.failures
        assert not service._leases and not service._waiting
        return result | dict(
            mode=mode,
            size=size,
            wide=wide,
            during_save=during_save,
            calls=wire.calls,
            reply_bytes=wire.reply_bytes,
            revision=revision,
            final_revision=final,
            prepared_peak_kib=prepared_peak,
            cache_peak_bytes=service._node_cache.info()["peak_bytes"],
            leases=len(service._leases),
            waiting=service._waiting,
            peak_kib=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss,
        )
    finally:
        transport.close()
        await server.stop()
        scheduler.query_service.close()
        cache = service._node_cache.info()
        assert cache["closed"] and not cache["bytes"] and not cache["entries"]
        if manager is not None and not await manager.stop():
            raise RuntimeError("final checkpoint failed")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--mode", choices=["stable", "stream", "assemble"], required=True
    )
    parser.add_argument("--wide", action="store_true")
    parser.add_argument("--during-save", action="store_true")
    parser.add_argument("--size", default=100_000, type=int)
    args = parser.parse_args()
    if not __debug__ or not 1 <= args.size <= 100_000:
        parser.error("enable assertions and select 1 to 100000 tasks")
    os.umask(0o077)
    with tempfile.TemporaryDirectory() as tmp:
        result = asyncio.run(
            exercise(args.mode, args.size, args.wide, Path(tmp), args.during_save)
        )
        print(json.dumps(result))


if __name__ == "__main__":
    main()
