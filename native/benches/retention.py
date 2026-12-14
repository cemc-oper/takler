"""Exercise actual retention timers in an isolated Linux process."""

import argparse
import asyncio
import gc
import json
from pathlib import Path
import time
import weakref

from takler.core import Bunch
from takler.protocol.query_v1 import (
    CancelFullSnapshotRequest,
    FullSnapshotRequest,
    PageRequest,
)
from takler.server import full_snapshot, query_service
from takler.server.scheduler import Scheduler


def rss():
    status = Path("/proc/self/status").read_text()
    return int(status.split("VmRSS:")[1].split()[0])


async def exercise(nodes, cycles):
    # Shorter durations only in this benchmark process. No direct purge calls.
    full_snapshot.IDLE_SECONDS = query_service.SNAPSHOT_SECONDS = 1.0
    query_service.QUERY_LEASE_SECONDS = 1.0
    bunch = Bunch("root")
    flow = bunch.add_flow("f")
    targets = [flow.add_task(f"t{i}") for i in range(nodes)]
    flow.begin()
    scheduler = Scheduler(bunch)
    store = scheduler.version_store
    query = scheduler.query_service
    full = query.full_snapshots
    request = FullSnapshotRequest(kind="full_snapshot_request", schema_version=1)
    summary = PageRequest(
        kind="page_request", schema_version=1, field_groups=["summary"]
    )
    held = weakref.WeakValueDictionary()
    start = time.monotonic()

    def observe(phase):
        gc.collect()
        cache = full._node_cache.info()
        print(
            json.dumps(
                dict(
                    phase=phase,
                    ms=round((time.monotonic() - start) * 1000),
                    old_roots=len(held),
                    full=len(full._leases),
                    captures=len(query._captures),
                    snapshots=len(query._snapshots),
                    query_leases=len(query._query_leases),
                    reserved=query._reserved,
                    cache_entries=cache["entries"],
                    cache_bytes=cache["bytes"],
                    lease_bytes=sum(v.reserved_bytes for v in full._leases.values()),
                    rss_kib=rss(),
                )
            ),
            flush=True,
        )

    def advance():
        current = store.pin()
        held[current.state_version] = current
        if targets[-1].state.suspended:
            targets[-1].resume()
        else:
            targets[-1].suspend()
        assert store.pin().state_version > current.state_version

    async def cancel(page):
        result = await full.cancel(
            CancelFullSnapshotRequest(
                kind="cancel_full_snapshot_request",
                schema_version=1,
                full_snapshot_id=page.full_snapshot_id,
                session_id=page.session_id,
            )
        )
        assert result.cancelled

    observe("start")
    try:
        for _ in range(cycles):
            first = await full.page(request)
            assert first.next_cursor
            assert (await query.page(summary)).base_revision == first.state_version
            advance()
            orphan = await full.page(request)
            assert orphan.state_version != first.state_version
            advance()
            denied = await full.page(request)
            assert denied.code == "resource_exhausted"
            observe("two_readers")
            assert len(held) == len(full._leases) == 2
            # A later writer and a different reader must not move our cursor.
            await asyncio.sleep(0.08)
            second = await full.page(
                request.model_copy(
                    update={
                        "cursor": first.next_cursor,
                        "full_snapshot_id": first.full_snapshot_id,
                    }
                )
            )
            assert (
                second.state_version == first.state_version and second.page_index == 1
            )
            await cancel(second)
            await asyncio.sleep(0)
            observe("cancel")
            assert len(held) == len(full._leases) == 1
            # Abandon the second reader. Let only the service's idle timers run.
            expiry = time.monotonic() + 3
            while full._leases or query._snapshots or query._query_leases:
                assert time.monotonic() < expiry
                await asyncio.sleep(0.01)
            observe("expired")
            assert not held and not query._captures and not query._reserved
            info = full._node_cache.info()
            assert info["bytes"] <= info["limit"]
            assert info["entries"] <= full_snapshot.MAX_NODE_CACHE_ENTRIES
    finally:
        query.close()
    observe("closed")
    assert not full._node_cache.info()["entries"] and not full._waiting


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--nodes", type=int, default=3000)
    parser.add_argument("--cycles", type=int, default=4)
    args = parser.parse_args()
    asyncio.run(exercise(args.nodes, args.cycles))
