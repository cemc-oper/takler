"""Inject failures at exact monitor protocol boundaries, without sleeping for leases."""

import asyncio
from contextlib import contextmanager
import threading
import time

import pytest

from takler.client import TaklerServiceClient
from takler.client._monitor_transport import (
    LegacyServer,
    MonitorConnection,
    _MissingMethod,
)
from takler.client.monitor import MonitorSession
from takler.exceptions import (
    PermissionDeniedError,
    QueryResponseError,
    ServerResponseError,
    TransportError,
)
from takler.protocol import monitor_v1 as w
from takler.server.monitor import dispatch
from tests.full_snapshot_fixtures import _service
from tests.unit.server.test_monitor_session import request


class Peer:
    """A transparent intercept on the same server path used by both transports."""

    def __init__(self, scheduler):
        self.scheduler = scheduler
        self.calls = []
        self.closed = 0
        self.before = None
        self.after = None

    async def request(self, doc, timeout):
        self.calls.append(doc)
        if self.before is not None:
            value = await self.before(doc)
            if value is not None:
                return value
        reply = w.decode(await dispatch(self.scheduler, w.encode(doc)), request=False)
        if self.after is not None:
            return await self.after(doc, reply)
        return reply

    async def close(self):
        self.closed += 1

    def count(self, op):
        return sum(req.op == op for req in self.calls)


@contextmanager
def peer():
    server, flow = _service(3)
    try:
        yield Peer(server), flow
    finally:
        server.query_service.close()


def until(condition):
    deadline = time.monotonic() + 3
    while not condition():
        assert time.monotonic() < deadline
        time.sleep(0.005)


@pytest.mark.parametrize("kind", ["open", "page", "ack", "poll"])
def test_lost_replies_replay_only_the_same_operation(kind):
    with peer() as (conn, flow):
        lost = []
        events = []

        async def inject(doc, reply):
            if doc.op == kind and not lost:
                lost.append(doc)
                raise TransportError("offline")
            return reply

        conn.after = inject
        reader = MonitorSession(
            conn,
            request().selection,
            interval=2,
            on_update=lambda status, view: events.append((status, view)),
        )
        with reader:
            initial = reader.wait_ready(3)
            until(
                lambda: (
                    reader.status.reconnects == 1
                    and reader.status.state == "current"
                    and conn.count("poll") >= 1
                )
            )
            assert reader.view is initial
            assert reader.status.installations == 1 and not reader.status.rebuilds
            calls = [req for req in conn.calls if req.op == kind]
            assert calls[:2] == [lost[0], lost[0]]
            assert sum(status.state == "confirming" for status, _ in events) == 1
            assert any(
                status.state == "disconnected" and status.stale for status, _ in events
            )
            assert reader.refresh(3) is initial
        assert conn.count("close") == 1 and conn.closed == 2
        assert reader.view is None and not conn.scheduler.query_service.monitors.readers
        reader.close()
        with pytest.raises(RuntimeError):
            reader.open()


def test_manual_requests_coalesce_and_valid_delta_notifies_once():
    with peer() as (conn, flow):
        gate = threading.Event()
        arrived = threading.Event()

        async def before(doc):
            if doc.op == "page" and not arrived.is_set():
                arrived.set()
                while not gate.is_set():
                    await asyncio.sleep(0.001)
                flow.children[0].suspend()
                conn.scheduler.version_store.flush()

        conn.before = before
        with MonitorSession(conn, request().selection, interval=20) as reader:
            assert arrived.wait(2)
            with pytest.raises(TimeoutError):
                reader.wait_ready(0)
            for _ in range(100):
                reader.request_refresh()
            gate.set()
            until(
                lambda: (
                    reader.status.installations == 2
                    and reader.status.state == "current"
                )
            )
            assert conn.count("poll") == 1
            assert reader.view.get("/f/t0000").suspended
            assert reader.status.pages == 1 and reader.status.bytes_received > 0
            assert reader.status.installed_at <= reader.status.checked_at
            with pytest.raises(TimeoutError):
                reader.wait_next(reader.view, 0)
            with pytest.raises(ValueError):
                reader.wait_ready(-1)


@pytest.mark.parametrize("outage", [False, True])
def test_worker_timers_survive_wall_clock_rollback(monkeypatch, outage):
    """Model a backward UTC step without changing the host clock or the caller."""
    with peer() as (conn, _):
        reader = MonitorSession(conn, request().selection, interval=0.02)
        delayed = threading.Event()
        original_wait = reader._condition.wait

        def wait(timeout=None):
            # sem_timedwait builds of Python arm the worker condition on
            # CLOCK_REALTIME. A clock step leaves that deadline far away.
            if threading.current_thread() is reader._thread and timeout:
                delayed.set()
                timeout += 10
            return original_wait(timeout)

        async def before(doc):
            if outage and doc.op == "open" and conn.count("open") == 1:
                raise TransportError("offline")

        monkeypatch.setattr(reader._condition, "wait", wait)
        conn.before = before
        with reader:
            until(lambda: delayed.is_set() or conn.count("poll") >= 2)
            assert not delayed.is_set()
            assert reader.wait_ready(1).position == reader.status.position
            assert reader.status.reconnects == int(outage)
        assert not conn.scheduler.query_service.monitors.readers


def test_refresh_during_an_outage_preserves_backoff_and_retries_the_same_request():
    with peer() as (conn, _):
        attempts = []

        async def before(doc):
            if doc.op == "open":
                attempts.append((doc, time.monotonic()))
                if len(attempts) == 1:
                    raise TransportError("offline")

        conn.before = before
        with MonitorSession(conn, request().selection, interval=60) as reader:
            until(lambda: reader.status.state == "disconnected")
            assert reader.refresh(3) is reader.view
            first, second = attempts
            assert first[0] == second[0]
            assert second[1] - first[1] >= 0.09
            assert reader.status.reconnects == 1


def test_refresh_and_pause_wake_a_dormant_reader():
    with peer() as (conn, _):
        with MonitorSession(conn, request().selection, interval=60) as reader:
            view = reader.wait_ready(3)
            until(lambda: conn.count("poll") == 1 and reader.status.state == "current")
            assert reader.refresh(2) is view
            assert conn.count("poll") == 2
            reader.pause()
            until(lambda: reader.status.state == "paused")
            assert not conn.scheduler.query_service.monitors.readers
            reader.refresh(2)
            until(lambda: reader.status.state == "paused")
            assert conn.count("open") == 2 and conn.count("close") == 2
            reader.resume()
            assert reader.wait_ready(2).monitor_id != view.monitor_id
            until(lambda: conn.count("poll") == 3)
        assert not conn.scheduler.query_service.monitors.readers


def test_cancel_inflight_page_closes_reader_without_late_installation():
    with peer() as (conn, flow):
        entered = threading.Event()

        async def before(doc):
            if doc.op == "page":
                entered.set()
                try:
                    await asyncio.sleep(30)
                except asyncio.CancelledError:
                    pass

        conn.before = before
        session = MonitorSession(conn, request().selection).open()
        assert entered.wait(3)
        session.close(timeout=3)
        assert not session.status.installations and session.view is None
        assert not conn.scheduler.query_service.monitors.readers
        assert not conn.scheduler.query_service.monitors.budget.retained
        with pytest.raises(QueryResponseError, match="closed"):
            session.request_refresh()


def test_request_deadline_and_close_interrupt_outage():
    with peer() as (conn, flow):

        async def hang(doc):
            await asyncio.sleep(30)

        conn.before = hang
        with MonitorSession(conn, request().selection, timeout=0.03) as session:
            until(lambda: session.status.reconnects > 0)
            assert (
                session.status.reason == "transport_error" and not session.status.legacy
            )
            with pytest.raises(TimeoutError):
                session.wait_ready(0.01)
        assert conn.closed >= 1


@pytest.mark.parametrize(
    "code", ["expired", "session_changed", "pending_bytes", "history_lost"]
)
def test_one_rebuild_and_next_change(code):
    with peer() as (conn, flow):
        seen = []

        async def before(doc):
            if doc.op == "poll" and conn.count("poll") == 1:
                return w.failure(code)
            if doc.op == "poll" and conn.count("poll") == 2:
                flow.children[1].suspend()
                conn.scheduler.version_store.flush()

        conn.before = before
        with MonitorSession(
            conn,
            request().selection,
            interval=1,
            on_update=lambda state, view: seen.append((state, view)),
        ) as reader:
            until(
                lambda: (
                    reader.status.installations == 3
                    and reader.status.state == "current"
                )
            )
            resets = [v for s, v in seen if s.state == "rebuilding"]
            assert len(resets) == 1 and (resets[0] is None) == (
                code == "session_changed"
            )
            assert conn.count("open") == 2 and reader.status.rebuilds == 1
            assert reader.view.get("/f/t0001").suspended
            assert reader.view.monitor_id != next(v.monitor_id for s, v in seen if v)
        assert not conn.scheduler.query_service.monitors.readers


def test_repeated_expiry_has_a_bounded_rebuild_budget():
    with peer() as (conn, flow):

        async def expire(doc):
            if doc.op == "poll":
                return w.failure("expired")

        conn.before = expire
        with MonitorSession(conn, request().selection, max_rebuilds=1) as reader:
            until(lambda: reader.status.state == "failed")
            assert (
                reader.status.rebuilds == 1
                and reader.status.stale
                and conn.count("open") == 2
            )
            with pytest.raises(QueryResponseError, match="expired"):
                reader.refresh(0)
        assert conn.count("close") == 2


@pytest.mark.parametrize(
    "fault",
    [
        "denied",
        "scope",
        "unsupported",
        "identity",
        "ack",
        "changed",
        "header",
        "capabilities",
        "bad_response",
    ],
)
def test_wrong_responses_never_enable_fallback(fault):
    with peer() as (conn, flow):

        async def inject(doc, reply):
            if doc.op == "capabilities" and fault == "capabilities":
                return w.Closed(
                    version=1,
                    op="closed",
                    session_id="s",
                    monitor_id="m",
                    selection_hash="a" * 64,
                )
            if doc.op == "open" and fault == "header":
                return reply.model_copy(update={"selection_hash": "a" * 64})
            if doc.op == "page" and fault == "bad_response":
                raise ServerResponseError("untrusted")
            if doc.op == "ack" and fault == "ack":
                return reply.model_copy(update={"batch_id": "wrong"})
            if doc.op == "poll":
                if fault == "identity":
                    return reply.model_copy(update={"monitor_id": "wrong"})
                if fault == "changed":
                    return reply.model_copy(
                        update={"position": w.Position(tree=42, observation=0)}
                    )
                return w.failure(
                    {
                        "denied": "permission_denied",
                        "scope": "scope_missing",
                        "unsupported": "unsupported_projection",
                    }[fault]
                )
            return reply

        conn.after = inject
        with MonitorSession(conn, request().selection) as reader:
            until(lambda: reader.status.state in ("denied", "unsupported", "failed"))
            assert reader.status.stale and not reader.status.legacy
            if fault in (
                "scope",
                "denied",
                "unsupported",
                "header",
                "capabilities",
                "bad_response",
            ):
                assert reader.view is None
            with pytest.raises(
                PermissionDeniedError if fault == "denied" else QueryResponseError
            ):
                reader.wait_ready(0)
            assert "untrusted" not in repr(reader.status)


@pytest.mark.parametrize(
    "option,value",
    [
        ("interval", 0),
        ("timeout", 30),
        ("timeout", float("nan")),
        ("max_rebuilds", True),
        ("max_rebuilds", -1),
    ],
)
def test_invalid_monitor_options(option, value):
    with pytest.raises(ValueError):
        TaklerServiceClient().open_monitor(**{option: value})


@pytest.mark.parametrize(
    "fault",
    ["legacy", "missing", "denied", "malformed", "version", "timeout", "unknown_field"],
)
def test_only_a_verified_missing_method_is_legacy(monkeypatch, fault):
    from takler.protocol.query_v1 import encode_query_document, CapabilitiesRequest

    server, flow = _service()
    try:
        legacy = encode_query_document(server.query_service.capabilities())
    finally:
        server.query_service.close()
    kinds = []

    async def endpoint(self, data, pairs, timeout, old):
        kinds.append(old)
        if fault == "denied":
            raise PermissionDeniedError("denied")
        if fault == "version":
            return b'{"version":2,"op":"supported"}'
        if fault == "timeout":
            raise TransportError("timeout")
        if not old or fault == "missing":
            raise _MissingMethod
        assert data == encode_query_document(
            CapabilitiesRequest(kind="capabilities_request", schema_version=1)
        )
        if fault == "malformed":
            return b"{}"
        if fault == "unknown_field":
            return legacy[:-1] + b',"extra":0}'
        return legacy

    monkeypatch.setattr(MonitorConnection, "_rpc", endpoint)
    with TaklerServiceClient().open_monitor() as reader:
        if fault == "timeout":
            until(lambda: reader.status.reconnects == 1)
        else:
            until(lambda: reader.status.state in ("unsupported", "failed", "denied"))
        assert reader.status.legacy == (fault == "legacy")
        assert kinds == (
            [False] if fault in ("version", "timeout", "denied") else [False, True]
        )
        if reader.status.legacy:
            with pytest.raises(LegacyServer):
                reader.wait_ready(0)
        assert reader.view is None


def test_wait_for_exact_service_position_and_failing_observer():
    with peer() as (conn, flow):
        with MonitorSession(conn, request().selection, interval=3) as reader:
            view = reader.wait_ready(3)
            assert reader.wait_until(view.session_id, view.position, 3) is view
            with pytest.raises(QueryResponseError, match="session_changed"):
                reader.wait_until("new-instance", view.position, 0)
            with pytest.raises(TimeoutError):
                reader.wait_until(
                    view.session_id, w.Position(tree=99, observation=0), 0
                )

    def broken_observer(status, view):
        raise RuntimeError("private error")

    with peer() as (conn, flow):
        with MonitorSession(
            conn, request().selection, on_update=broken_observer
        ) as reader:
            with pytest.raises(QueryResponseError, match="reader_error"):
                reader.wait_ready(3)
            assert "private" not in repr(reader.status)
