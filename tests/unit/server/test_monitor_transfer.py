"""Exercise complete deliveries, hard expiry and resource ownership."""

import asyncio
from contextlib import contextmanager
import gc
import threading
import weakref

import pytest

from takler.protocol import monitor_v1 as wire
from takler.protocol.query_v1 import FullSnapshotRequest
from takler.server import monitor_codec
from takler.server.auth import (
    CallCredentials,
    reset_call_credentials,
    set_call_credentials,
)
from tests.full_snapshot_fixtures import _service
from tests.unit.server.test_monitor_pending import poll
from tests.unit.server.test_monitor_session import request


@contextmanager
def owner(user):
    token = set_call_credentials(CallCredentials(user=user, secret=f"value-{user}"))
    try:
        yield
    finally:
        reset_call_credentials(token)


def get(header, cursor=None):
    return wire.Page(
        **header.batch_address(), op="page", cursor=cursor or header.cursor
    )


def chunk(header, blob, offset):
    return wire.Chunk(
        **header.batch_address(), op="chunk", blob_id=blob.blob_id, offset=offset
    )


def confirm(header, proof):
    return wire.Ack(
        **header.batch_address(), op="ack", position=header.target, proof=proof
    )


def close(header):
    return wire.Close(**header.address(), op="close")


async def drained(service):
    async with asyncio.timeout(5):
        while service.builders.jobs:
            await asyncio.sleep(0.001)
        while any(t.name.startswith("takler-monitor") for t in threading.enumerate()):
            await asyncio.sleep(0.001)
    assert service.budget.retained == 0
    assert service.builders.pool is None
    assert not service.readers and not service.requests and service._timer is None
    assert service.published is None


def test_signed_sequential_pages_complete_chunks_and_lost_ack():
    async def exercise():
        server, flow = _service(3, payload="abc" * 180000)
        service = server.query_service.monitors
        start = service.open(request())
        reader = service.find(start)
        first, retry = await asyncio.gather(
            service.page(get(start)), service.page(get(start))
        )
        assert first == retry and first.next_cursor and not first.proof
        proof = reader.current.data.proof
        ack = confirm(start, proof)
        assert service.ack(ack).code == "conflict"
        assert (await service.page(get(start, "1.tampered"))).code == "conflict"
        alternate = service.open(request("other"))
        assert (
            await service.page(get(alternate, first.next_cursor))
        ).code == "conflict"
        assert service.shutdown(close(alternate)).op == "closed"
        second = await service.page(get(start, first.next_cursor))
        assert second.blob
        assert (await service.page(get(start, second.next_cursor))).code == "conflict"
        assert (
            service.chunk(chunk(start, second.blob, wire.MAX_CHUNK_BYTES)).code
            == "conflict"
        )
        assert service.chunk(chunk(start, second.blob, 1)).code == "conflict"
        for offset in range(0, second.blob.size, wire.MAX_CHUNK_BYTES):
            call = chunk(start, second.blob, offset)
            part = service.chunk(call)
            assert part.op == "part" and service.chunk(call) == part
            assert await service.page(get(start, first.next_cursor)) == second
        assert service.ack(ack).code == "conflict"
        third = await service.page(get(start, second.next_cursor))
        assert third.proof == proof
        assert (await service.page(get(start))) == first
        bad = confirm(start, proof.model_copy(update={"sha256": "a" * 64}))
        assert service.ack(bad).code == "conflict"
        good = service.ack(ack)
        assert good.op == "acked" and service.ack(ack) == good
        assert service.ack(bad).code == "conflict"
        assert not service.budget.retained and reader.current is None
        assert (await service.page(get(start))).code == "conflict"
        flow.children[1].suspend()
        delta = service.poll(poll(start))
        assert service.ack(ack) == good and reader.current.header == delta
        page = await service.page(get(delta))
        assert service.ack(confirm(delta, page.proof)).op == "acked"
        assert service.shutdown(close(start)).op == "closed"
        assert service.shutdown(close(start)).op == "closed"
        await drained(service)

    asyncio.run(exercise())


def test_single_blob_page_needs_all_chunks_even_with_correct_proof():
    async def exercise():
        server, flow = _service(1, payload="x" * 300000)
        service = server.query_service.monitors
        start = service.open(request(path="/f/t0000"))
        page = await service.page(get(start))
        last = await service.page(get(start, page.next_cursor))
        assert last.proof and last.blob
        assert service.ack(confirm(start, last.proof)).code == "conflict"
        service.shutdown(close(start))
        await drained(service)

    asyncio.run(exercise())


def test_budget_counts_shared_pins_once_and_charges_output_separately():
    async def exercise():
        server, _ = _service(2)
        service = server.query_service.monitors
        retained = server.version_store.pin().retained_bytes
        service.budget.limit = retained + wire.MAX_PAGE_BYTES - 1
        assert service.open(request()).code == "resource_exhausted"
        service.budget.limit += 1
        first = service.open(request())
        assert service.budget.retained == service.budget.limit
        service.budget.limit += wire.MAX_PAGE_BYTES
        second = service.open(request("two"))
        assert service.budget.retained == service.budget.limit
        assert (await service.page(get(first))).code == "resource_exhausted"
        assert service.find(first).code == "resource_exhausted"
        assert (await service.page(get(second))).proof
        assert service.budget.retained <= service.budget.limit
        export = await server.query_service.full_snapshots.page(
            FullSnapshotRequest(kind="full_snapshot_request", schema_version=1)
        )
        assert export.state_version == second.target.tree
        server.query_service.close()
        await drained(service)

    asyncio.run(exercise())


def test_four_readers_two_workers_two_waiters_and_cancel(monkeypatch):
    async def exercise():
        server, flow = _service(5)
        service = server.query_service.monitors
        both = threading.Event()
        release = threading.Event()
        lock = threading.Lock()
        active = peak = 0
        original = monitor_codec.build

        def blocked(*args, **kwargs):
            nonlocal active, peak
            with lock:
                active += 1
                peak = max(peak, active)
                if active == 2:
                    both.set()
            try:
                while not release.wait(0.005):
                    if kwargs["cancelled"].is_set():
                        raise monitor_codec.BuildFailure("cancelled")
                return original(*args, **kwargs)
            finally:
                with lock:
                    active -= 1

        monkeypatch.setattr(monitor_codec, "build", blocked)
        calls = []
        headers = []
        try:
            for user in ("a", "b"):
                with owner(user):
                    for index in range(2):
                        header = service.open(request(str(index)))
                        headers.append(header)
                        calls.append(asyncio.create_task(service.page(get(header))))
                    assert service.open(request("third")).code == "resource_exhausted"
            with owner("c"):
                assert service.open(request("fifth")).code == "resource_exhausted"
            assert await asyncio.to_thread(both.wait, 2)
            assert peak == 2 and len(service.builders.jobs) == 4
            flow.children[0].suspend()
            server.version_store.flush()
            assert all(len(r.pending) == 1 for r in service.readers.values())
            calls[0].cancel()
            with pytest.raises(asyncio.CancelledError):
                await calls[0]
            with owner("a"):
                assert service.find(headers[0]).code == "cancelled"
            release.set()
            responses = await asyncio.gather(*calls[1:])
            assert all(page.proof is not None for page in responses)
            assert peak == 2
        finally:
            release.set()
            server.query_service.close()
            await asyncio.gather(*calls, return_exceptions=True)
        await drained(service)

    asyncio.run(exercise())


@pytest.mark.parametrize("stop", [True, False])
def test_closing_during_build_releases_every_pin(monkeypatch, stop):
    async def exercise():
        server, flow = _service()
        service = server.query_service.monitors
        entered = threading.Event()

        def blocked(transfer, selection, *, cancelled, reserve):
            entered.set()
            assert cancelled.wait(4)
            raise monitor_codec.BuildFailure("cancelled")

        monkeypatch.setattr(monitor_codec, "build", blocked)
        header = service.open(request())
        pin = weakref.ref(service.find(header).current.version)
        task = asyncio.create_task(service.page(get(header)))
        assert await asyncio.to_thread(entered.wait, 2)
        flow.children[0].suspend()
        server.version_store.flush()
        if stop:
            server.query_service.close()
        else:
            assert service.shutdown(close(header)).op == "closed"
        assert (await task).code == ("stopped" if stop else "expired")
        await drained(service)
        gc.collect()
        assert pin() is None

    asyncio.run(exercise())


def test_batch_deadline_never_renews_and_idle_recovery_is_automatic(monkeypatch):
    async def exercise():
        server, flow = _service()
        service = server.query_service.monitors
        now = 0
        service.clock = lambda: now
        header = service.open(request())
        now = wire.BATCH_SECONDS - 1
        assert service.open(request()) == header
        now += 1
        assert service.find(header).code == "batch_expired"
        assert not service.budget.retained
        service.clock = asyncio.get_running_loop().time
        monkeypatch.setattr(wire, "IDLE_SECONDS", 0.1)
        recovered = service.open(request("recovered"))
        page = await service.page(get(recovered))
        assert service.ack(confirm(recovered, page.proof)).op == "acked"
        async with asyncio.timeout(2):
            while service.readers:
                await asyncio.sleep(0.01)
        assert service.find(recovered).code == "expired"
        await drained(service)

    asyncio.run(exercise())


def test_a_hundred_open_close_cycles_have_bounded_tombstones():
    async def exercise():
        server, flow = _service(4)
        service = server.query_service.monitors
        for index in range(100):
            header = service.open(request(str(index)))
            page = await service.page(get(header))
            if index % 2:
                assert service.ack(confirm(header, page.proof)).op == "acked"
            assert service.shutdown(close(header)).op == "closed"
            assert not service.budget.retained and service._timer is None
        assert len(service.retired) == 32
        await drained(service)
        server.query_service.close()
        assert not service.retired

    asyncio.run(exercise())


@pytest.mark.parametrize("release_first", [0, 1])
def test_same_baseline_shares_bytes_until_last_ack(release_first):
    async def exercise():
        server, flow = _service(3)
        service = server.query_service.monitors
        headers = [service.open(request(str(i))) for i in range(2)]
        pins = service.budget.retained
        service.budget.limit = pins + 65536
        pages = await asyncio.gather(*(service.page(get(h)) for h in headers))
        transfers = [service.find(h).current for h in headers]
        assert transfers[0].data is transfers[1].data
        assert transfers[1].reused_from == headers[0].batch_id
        assert service.budget.retained == service.budget.limit
        assert pages[0].batch_id != pages[1].batch_id
        assert pages[0].proof == pages[1].proof
        proofs = [confirm(h, p.proof) for h, p in zip(headers, pages)]
        assert service.ack(proofs[release_first]).op == "acked"
        assert service.budget.retained == pins + 65536 - wire.MAX_PAGE_BYTES
        other = 1 - release_first
        assert transfers[other].data is not None
        assert await service.page(get(headers[other])) == pages[other]
        assert service.ack(proofs[other]).op == "acked"
        assert service.budget.retained == 0
        # Two deltas with identical end positions still have independent histories.
        service.budget.limit += 1 << 20
        flow.children[0].suspend()
        server.version_store.flush()
        changes = [service.poll(poll(h)) for h in headers]
        await asyncio.gather(*(service.page(get(h)) for h in changes))
        a, b = [service.find(h).current for h in changes]
        assert a.data is not b.data and not a.reused_from and not b.reused_from
        server.query_service.close()
        await drained(service)

    asyncio.run(exercise())


@pytest.mark.parametrize(
    "kind", ["credentials", "selection", "version", "observation", "blob"]
)
def test_ineligible_baselines_are_independent(kind):
    async def exercise():
        server, flow = _service(1, payload="x" * 300000 if kind == "blob" else "")
        service = server.query_service.monitors
        with owner("a"):
            first = service.open(request("one", path="/f/t0000"))
            left = service.find(first).current
            page = await service.page(get(first))
            if kind == "version":
                flow.children[0].suspend()
                server.version_store.flush()
            if kind == "observation":
                service.record(flow.children[0].node_path, "local_capacity")
                service.finish()
        groups = ("summary",) if kind == "selection" else wire.FULL_DEFAULT_GROUPS
        with owner("b" if kind == "credentials" else "a"):
            second = service.open(request("two", path="/f/t0000", groups=groups))
            right = service.find(second).current
            reply = await service.page(get(second))
            assert isinstance(reply, wire.Data)
            assert not right.reused_from and left.data is not right.data
            if kind == "observation":
                assert first.target.tree == second.target.tree
                assert second.target.observation > first.target.observation
            if kind == "blob":
                other = await service.page(get(second, reply.next_cursor))
                with owner("a"):
                    original = await service.page(get(first, page.next_cursor))
                assert original.blob.blob_id != other.blob.blob_id
                assert service.chunk(chunk(second, original.blob, 0)).code == "conflict"
        server.query_service.close()
        await drained(service)

    asyncio.run(exercise())


def test_shared_content_keeps_independent_page_cursors(monkeypatch):
    async def exercise():
        monkeypatch.setattr(monitor_codec, "PAGE_PAYLOAD", 4096)
        server, _ = _service(24)
        service = server.query_service.monitors
        a, b = [service.open(request(str(i))) for i in range(2)]
        before, after = await asyncio.gather(service.page(get(a)), service.page(get(b)))
        assert service.find(a).current.data is service.find(b).current.data
        assert before.next_cursor and before.next_cursor != after.next_cursor
        assert (await service.page(get(b, before.next_cursor))).code == "conflict"
        assert service.shutdown(close(a)).op == "closed"
        assert (await service.page(get(b, after.next_cursor))).index == 1
        service.shutdown(close(b))
        await drained(service)

    asyncio.run(exercise())


def test_cancelling_a_follower_does_not_cancel_the_builder(monkeypatch):
    async def exercise():
        server, _ = _service(4)
        service = server.query_service.monitors
        entered = threading.Event()
        release = threading.Event()
        built = []
        original = monitor_codec.build

        def block(transfer, selection, **options):
            built.append(transfer.header.batch_id)
            entered.set()
            assert release.wait(5)
            return original(transfer, selection, **options)

        monkeypatch.setattr(monitor_codec, "build", block)
        a, b = [service.open(request(str(i))) for i in range(2)]
        tasks = [asyncio.create_task(service.page(get(h))) for h in (a, b)]
        try:
            assert await asyncio.to_thread(entered.wait, 2)
            assert len(service.builders.jobs) == 2
            tasks[1].cancel()
            with pytest.raises(asyncio.CancelledError):
                await tasks[1]
            assert service.find(b).code == "cancelled"
            release.set()
            assert (await tasks[0]).proof
            assert built == [a.batch_id]
        finally:
            release.set()
            server.query_service.close()
            await asyncio.gather(*tasks, return_exceptions=True)
        await drained(service)

    asyncio.run(exercise())
