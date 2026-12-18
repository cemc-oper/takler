"""A real client worker must never wait on painting, tabs or a control call."""

import asyncio
from dataclasses import replace
import threading

import pytest
from textual.widgets import Switch

from takler.client._monitor_transport import MonitorConnection
from takler.client.monitor import MonitorStatus
from takler.tui.app import TaklerTuiApp
from takler.tui.monitor import MonitorTuiView
from takler.tui.service import TaklerTuiService
from tests.integration.server.test_monitor_client import endpoint
from tests.tui_fixtures import FakeTuiService, text_of, wait_until

pytestmark = pytest.mark.integration


class Observed(TaklerTuiService):
    def __init__(self, kind, client):
        super().__init__("127.0.0.1", client.port, transport_name=kind)
        self.sessions = []
        self.pinged = False

    def open_monitor(self, **kwargs):
        session = super().open_monitor(**kwargs)
        self.sessions.append(session)
        return session

    def read_snapshot(self, **kwargs):
        raise AssertionError("unexpected v1 query")

    def read_detail(self, *args, **kwargs):
        raise AssertionError("unexpected detail read")

    def ping(self):
        ok, message = super().ping()
        self.pinged = ok
        return ok, message


@pytest.mark.anyio
@pytest.mark.parametrize("kind", ["grpc", "http"])
async def test_live_refresh_scope_pause_and_control(tmp_path, monkeypatch, kind):
    entered, release = threading.Event(), threading.Event()
    calls = []
    original = MonitorConnection.request

    async def stall(self, doc, timeout):
        calls.append(doc.op)
        if doc.op == "chunk" and not entered.is_set():
            entered.set()
            while not release.is_set():
                await asyncio.sleep(0.005)
        return await original(self, doc, timeout)

    monkeypatch.setattr(MonitorConnection, "request", stall)
    async with endpoint(tmp_path, kind) as (server, flow, client, _, key):
        monkeypatch.setenv("TAKLER_SECRET_FILE", str(key))
        service = Observed(kind, client)
        app = TaklerTuiApp(service)
        readers = server.query_service.monitors
        async with app.run_test(size=(120, 36)) as pilot:
            await wait_until(
                lambda: (
                    entered.is_set()
                    and app._monitor_status is not None
                    and app._monitor_status.pages > 0
                ),
                pilot,
            )
            assert app._snapshot is None and app._status_bar._stale
            assert "pages" in text_of(app._monitor_line)
            assert not app.query_one("#toolbar-countdown").display
            for _ in range(40):
                app.action_refresh()
            app.action_ping()
            await wait_until(lambda: service.pinged, pilot)
            assert (await asyncio.to_thread(service.suspend, ["/f/t0002"])) is None
            assert (
                len(service.sessions)
                == calls.count("open")
                == len(readers.readers)
                == 1
            )
            release.set()
            await wait_until(
                lambda: (
                    app._snapshot is not None
                    and app._snapshot.get("/f/t0002").suspended
                ),
                pilot,
            )
            assert isinstance(app._snapshot, MonitorTuiView)
            assert app._snapshot.query.position.tree == server.query_changes.revision
            assert len(service.sessions) == calls.count("open") == 1
            assert not app._status_bar._stale
            before = app._snapshot
            old = before.query
            row = app._tree._path_nodes["/f"]
            reader = service.sessions[0]
            await wait_until(
                lambda: reader.status.state == "current" and "poll" in calls, pilot
            )
            checked = reader.status.checked_at
            polls = calls.count("poll")
            app.action_refresh()
            await wait_until(
                lambda: (
                    calls.count("poll") > polls and reader.status.checked_at > checked
                ),
                pilot,
            )
            assert app._snapshot is before and app._tree._path_nodes["/f"] is row
            toggle = app.query_one("#toolbar-auto-switch", Switch)
            toggle.value = False
            await wait_until(
                lambda: app._monitor_status.state == "paused" and not readers.readers,
                pilot,
            )
            assert app._status_bar._stale and "since" in text_of(app._monitor_line)
            flow.children[2].resume()
            server.version_store.flush()
            for _ in range(20):
                app.action_refresh()
            await wait_until(
                lambda: (
                    app._snapshot.query is not old
                    and app._snapshot.query.position.tree
                    == server.query_changes.revision
                    and not readers.readers
                    and app._monitor_status.state == "paused"
                ),
                pilot,
            )
            assert (
                not app._snapshot.get("/f/t0002").suspended
                and old.get("/f/t0002").suspended
            )
            assert calls.count("open") == 2
            toggle.value = True
            await wait_until(
                lambda: (
                    app._monitor_status.state == "current" and len(readers.readers) == 1
                ),
                pilot,
            )
            app._selected_path = "/f/t0001"
            app.action_scope_selected()
            await wait_until(
                lambda: (
                    app._snapshot is not None
                    and app._snapshot.query.scope_path == "/f/t0001"
                ),
                pilot,
            )
            assert len(app._snapshot.query.nodes) == 1
            app.action_scope_parent()
            await wait_until(
                lambda: (
                    app._snapshot is not None and app._snapshot.query.scope_path == "/f"
                ),
                pilot,
            )
            assert len(readers.readers) == 1
            assert all(s.status.state == "closed" for s in service.sessions[:-1])
        assert not readers.readers and not readers.budget.retained
        assert all(
            s.view is None and not s._thread.is_alive() for s in service.sessions
        )


@pytest.mark.anyio
async def test_scope_change_retires_stalled_worker_before_starting_latest(
    tmp_path, monkeypatch
):
    entered, interrupted = threading.Event(), threading.Event()
    original = MonitorConnection.request

    async def stall(self, doc, timeout):
        if doc.op == "chunk" and not entered.is_set():
            entered.set()
            try:
                await asyncio.Event().wait()
            finally:
                interrupted.set()
        return await original(self, doc, timeout)

    monkeypatch.setattr(MonitorConnection, "request", stall)
    async with endpoint(tmp_path, "grpc") as (server, flow, client, _, key):
        monkeypatch.setenv("TAKLER_SECRET_FILE", str(key))
        service = Observed("grpc", client)
        app = TaklerTuiApp(service)
        async with app.run_test(size=(100, 28)) as pilot:
            await wait_until(entered.is_set, pilot)
            for scope in ("/f", "/f/t0001", "/f/t0002"):
                app._scope_path = scope
                app.action_refresh()
            await wait_until(lambda: app._snapshot is not None, pilot)
            assert interrupted.is_set() and len(service.sessions) == 2
            assert service.sessions[0].status.state == "closed"
            assert app._snapshot.query.ordered_paths == ("/f/t0002",)
            assert len(server.query_service.monitors.readers) == 1
        assert not server.query_service.monitors.readers


@pytest.mark.anyio
@pytest.mark.parametrize("legacy", [True, False])
async def test_only_confirmed_legacy_service_enables_compatibility(
    rich_payload, legacy
):
    class Stub:
        status = MonitorStatus(
            state="unsupported",
            reason="unsupported_capability" if legacy else "unsupported_projection",
            legacy=legacy,
        )

        def snapshot(self):
            return self.status, None

        def close(self):
            self.status = replace(self.status, state="closed")

    service = FakeTuiService(rich_payload)
    reader = Stub()
    service.open_monitor = lambda **kwargs: reader
    app = TaklerTuiApp(service)
    async with app.run_test() as pilot:
        await wait_until(lambda: app._monitor_status is not None, pilot)
        if legacy:
            await wait_until(lambda: app._snapshot is not None, pilot)
            assert "Legacy" in text_of(app._monitor_line) and service.show_calls
        else:
            assert not service.show_calls and app._snapshot is None
            assert "unsupported_projection" in text_of(app._monitor_line)
    assert reader.status.state == "closed"
