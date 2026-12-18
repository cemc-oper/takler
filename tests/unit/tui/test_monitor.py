"""Deterministic monitor updates, independent of a server or a socket."""

import asyncio
from dataclasses import replace
from time import monotonic
from unittest.mock import Mock

import pytest
from textual.widgets import Input

from takler.client.monitor import MonitorSession, MonitorStatus
from takler.client.monitor_view import receive_batch
from takler.exceptions import PermissionDeniedError, QueryResponseError
from takler.server.monitor_codec import assemble
from takler.tui.app import TaklerTuiApp
from takler.tui.monitor import LiveReader, MonitorTuiView, describe
from tests.tui_fixtures import text_of, wait_until
from tests.unit.client.test_monitor_view import (
    FIRST,
    OTHER,
    SELECT,
    VECTORS,
    batch,
    data,
    exchange,
    first,
)


def update(view, name):
    case = next(c for c in VECTORS["cases"] if c["id"] == name)
    header = batch(False)
    call = exchange(header, assemble(data(case["records"])))
    return receive_batch(header, SELECT, call, view)[0]


def session(view):
    reader = Mock(spec=MonitorSession)
    reader.status = MonitorStatus(
        state="current", position=view.position, stale=False, installations=1
    )
    reader.view = view
    reader.snapshot.side_effect = lambda: (reader.status, reader.view)
    return reader


@pytest.mark.parametrize("case", ["empty", "clear", "attempt", "newFlow", "reorder"])
def test_index_after_installation_matches_a_fresh_view(case):
    base = first()
    display = MonitorTuiView(base, 1)
    assert not display._nodes  # Counting a collapsed task must not expand its details.
    assert display.alerts == {FIRST}
    assert display.identity("/absent") is None
    assert display.scheduling(FIRST)[0] == "External acceptance unknown"
    assert len(display.children) == 3
    assert list(display.children) == list(base.ordered_paths)
    a, b = display.get(FIRST), display.get(OTHER)
    target = update(base, case)
    fresh = MonitorTuiView(target, 2)
    assert not display.consecutive(target, 3)
    assert not display.consecutive(replace(target, session_id="next"), 2)
    assert not display.consecutive(replace(target, monitor_id="next"), 2)
    if case == "reorder":
        assert not display.consecutive(target, 2)
        assert fresh.search("预报/") == (OTHER, FIRST)
        return
    if case == "newFlow":
        assert not display.consecutive(target, 2)
        assert display.affected(OTHER, target)
        assert fresh.identity(OTHER) != display.identity(OTHER)
        assert not fresh.alerts and fresh.counts["queued"] == 2
        return
    assert display.consecutive(target, 2)
    assert not display.affected(OTHER, target)
    display.advance(target, 2)
    assert display.summary() == fresh.summary()
    assert display.alerts == fresh.alerts
    assert display.get("/missing") is None
    for path in target.ordered_paths:
        assert display.identity(path) == fresh.identity(path)
        assert display.resolved(path) == fresh.resolved(path)
        assert display.scheduling(path) == fresh.scheduling(path)
        assert display.inherited_parameters(path) == fresh.inherited_parameters(path)
    assert display.get(OTHER) is b
    assert (display.get(FIRST) is a) == (case == "empty")
    if case in {"attempt", "clear"}:
        assert not display.alerts
        assert display.resolve_parameter(FIRST, "TAKLER_JOB").value is None
        assert display.resolve_parameter(FIRST, "ROOT").text == "根"
        assert display.resolve_parameter(FIRST, "MISSING") is None
        assert a.job_path == "/old.job" and display.get(FIRST).job_path is None


def test_describe_does_not_confuse_receiving_with_current_or_paused():
    status = MonitorStatus(
        state="receiving",
        target=batch(False).target,
        position=batch().target,
        pages=15,
        records=1001,
        reason="reconnecting",
    )
    assert describe(status) == (
        "Monitor receiving  v7.0  to v8.0  pages 15 · records 1,001  reconnecting  stale"
    )
    paused = describe(replace(status, state="paused", paused_at=monotonic()))
    assert "since " in paused and "pages" not in paused and "stale" in paused


@pytest.mark.anyio
async def test_refreshes_coalesce_and_scope_waits_for_previous_close():
    reader = session(first())
    other = session(first())
    service = Mock()
    service.open_monitor.side_effect = [reader, other]
    live = LiveReader(service)
    assert live.poll() is None
    for _ in range(40):
        live.refresh("/f")
    assert live.poll() == reader.snapshot()
    service.open_monitor.assert_called_once_with(scope_path="/f")
    for _ in range(40):
        live.refresh("/f")
    assert live.poll() is None
    reader.request_refresh.assert_called_once_with()
    live.pause(True)
    reader.pause.assert_called_once_with()
    live.refresh("/g")
    assert live.poll() is None
    live.refresh("/newest")
    await live._retiring
    reader.close.assert_called_once_with()
    assert live.poll() == other.snapshot()
    service.open_monitor.assert_called_with(scope_path="/newest")
    assert service.open_monitor.call_count == 2
    other.pause.assert_called_once_with()
    other.request_refresh.assert_called_once_with()
    other.resume.side_effect = QueryResponseError("stopped")
    live.pause(False)
    assert live.poll() is None
    assert live.deny().state == "denied" and live.session is None
    await live.close()
    other.close.assert_called_once_with()


@pytest.mark.parametrize(
    ("failure", "reason"),
    [
        (PermissionDeniedError("denied"), "open_failed"),
        (QueryResponseError("stopped"), "open_failed"),
        (ValueError("scope"), "invalid_scope"),
    ],
)
def test_invalid_open_never_retries_on_a_timer(failure, reason):
    service = Mock()
    service.open_monitor.side_effect = failure
    live = LiveReader(service)
    live.refresh("/f")
    status, view = live.poll()
    assert status.reason == reason and status.stale and view is None
    assert live.poll() is None
    service.open_monitor.assert_called_once()


@pytest.mark.anyio
async def test_failed_retirement_prevents_opening_a_second_reader():
    reader = session(first())
    reader.close.side_effect = TimeoutError
    service = Mock()
    service.open_monitor.return_value = reader
    live = LiveReader(service)
    live.refresh("/first")
    live.poll()
    live.refresh("/second")
    await asyncio.wait({live._retiring})
    status, view = live.poll()
    assert status.reason == "close_timeout" and view is None
    assert live.poll() is None
    service.open_monitor.assert_called_once()
    await live.close()


@pytest.mark.anyio
async def test_delayed_draw_keeps_unaffected_file_and_rejects_old_control():
    base = first()
    reader = session(base)
    service = Mock(listen_address="fixture")
    service.open_monitor.return_value = reader
    app = TaklerTuiApp(service, scope_path=base.scope_path)
    async with app.run_test(size=(110, 34)) as pilot:
        await wait_until(lambda: app._snapshot is not None, pilot)
        initial = app._snapshot
        assert FIRST in text_of(app._monitor_alert)
        app.action_next_alert()
        assert app._selected_path == FIRST
        guarded = app._target_identity(FIRST)
        assert guarded is not None
        app.action_search()
        app.on_input_submitted(Input.Submitted(app._search, "预报/"))
        app.action_next_match()
        assert app._selected_path == OTHER
        # The worker is one installation ahead of the painter. The sibling
        # keeps its immutable row, but commands wait for the current display.
        reader.view = update(base, "attempt")
        reader.status = replace(
            reader.status, installations=2, position=reader.view.position
        )
        assert app.allow_file_read()
        assert app._target_identity(OTHER) is None
        app._reveal(FIRST)
        assert not app.allow_file_read()
        app._poll_monitor()
        assert app._snapshot is initial
        assert app._snapshot.query is reader.view
        assert app._current_node.attempt_id == "new" and not app._current_node.job_path
        assert not app._monitor_alert.display
        assert not app._same_target(FIRST, guarded)
        app.action_next_alert()
        # Missed notifications must trigger a fresh index, even with the
        # same paths. No selection may retain details from a skipped attempt.
        target = reader.view.position.model_copy(update={"tree": 10})
        reader.view = replace(update(base, "newFlow"), position=target)
        reader.status = replace(
            reader.status, installations=4, sequence=4, position=target
        )
        app._poll_monitor()
        assert app._snapshot is not initial
        assert app._matches == (FIRST, OTHER)
        assert app._current_node.attempt_id is None
        reader.status = replace(reader.status, state="paused", stale=True)
        app._poll_monitor()
        assert not app.allow_file_read() and app._snapshot is not None
        app._access_denied()
        assert not app._matches and not app._tree._path_nodes
        assert app._snapshot is None and app._selected_path is None
        assert "denied" in text_of(app._monitor_line)
    reader.close.assert_called_once()
    service.close.assert_called_once()
