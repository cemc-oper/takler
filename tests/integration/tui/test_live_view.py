"""Displayed selections and cached actions follow one installed version."""

import pytest
from textual.widgets import Switch, TabbedContent

from takler.core import NodeStatus, Task
from takler.exceptions import PermissionDeniedError
from takler.tui.app import TaklerTuiApp
from takler.tui.menu import ConfirmModal
from takler.tui.monitor import MonitorTuiView
from takler.tui.tabs import ParametersTab
from tests.integration.server.test_monitor_client import endpoint
from tests.integration.tui.test_monitor import Observed
from tests.tui_fixtures import TabHost, text_of, wait_until
from tests.unit.client.test_monitor_view import FIRST, OTHER, first

pytestmark = pytest.mark.integration


def table_rows(tab):
    return {
        str(name): (str(source), str(value))
        for source, name, value in (
            tab._table.get_row_at(i) for i in range(tab._table.row_count)
        )
    }


@pytest.mark.anyio
async def test_parameter_sources_and_public_evidence():
    view = MonitorTuiView(first(), 1)
    assert view.alerts == {FIRST}
    assert view.search("预报/") == (FIRST, OTHER)
    assert view.summary() == "3 nodes  submitted 1  queued 1"
    assert "External acceptance unknown" in view.scheduling(FIRST)
    assert "v7 · 2026-12-18T08:00:00Z" in view.scheduling(FIRST)[1]
    assert view.identity(FIRST)[-1] == "old"
    assert view.resolve_parameter(FIRST, "ROOT").value is None
    assert view.resolve_parameter(FIRST, "SECRET").redacted
    assert view.lookup_parameter(FIRST, "TAKLER_JOB") == "/old.job"
    assert view.get(FIRST).try_no == 1
    app = TabHost(ParametersTab())
    async with app.run_test():
        app.tab.show_node(view.get(FIRST), view)
        rows = table_rows(app.tab)
        assert rows["SECRET"] == ("local · user", "<redacted>")
        assert rows["ZERO"] == ("local · user", "False")
        assert rows["ROOT"] == ("local · user", "<null>")
        assert rows["BIG"][1] == "9007199254740993"
        assert "南京" in rows["CITY"][1]
        app.tab.show_node(view.get(OTHER), view)
        assert table_rows(app.tab)["ROOT"] == ("/ · user", "根")


@pytest.mark.anyio
@pytest.mark.parametrize("kind", ["grpc", "http"])
async def test_folded_alert_search_detail_pause_and_revoke(tmp_path, monkeypatch, kind):
    path = "/f/t0001"
    async with endpoint(tmp_path, kind) as (server, flow, client, store, key):
        monkeypatch.setenv("TAKLER_SECRET_FILE", str(key))
        service = Observed(kind, client)
        calls = []
        service.suspend = calls.append
        app = TaklerTuiApp(service)
        async with app.run_test(size=(120, 36)) as pilot:
            await wait_until(lambda: app._snapshot is not None, pilot)
            assert path not in app._tree._path_nodes
            server._begin_write()
            flow.add_parameter("REGION", "south")
            flow.children[1].abort("failed check")
            server._end_write()
            server.query_service.monitors.record(path, "limit", False)
            await wait_until(lambda: app._snapshot.query.get(path).last_check, pilot)
            assert app._snapshot.alerts == {path}
            assert "aborted 1" in text_of(app._monitor_summary)
            assert path in text_of(app._monitor_alert)
            assert path not in app._tree._path_nodes
            await pilot.press("exclamation_mark")
            await wait_until(lambda: app._selected_path == path, pilot)
            assert app._tree.cursor_node.data == path
            assert app._current_node is app._snapshot.get(path)
            detail = text_of(app._info_tab._body)
            assert "failed check" in detail
            assert "Waiting for workflow limit" in detail
            assert "does not block execution" in detail
            assert "Flow has not begun" in detail
            assert app._snapshot.query.position.tree == server.query_changes.revision
            tabs = app.query_one(TabbedContent)
            tabs.active = "tab-params-pane"
            await wait_until(lambda: "REGION" in table_rows(app._params_tab), pilot)
            assert table_rows(app._params_tab)["REGION"] == ("/f · user", "south")
            flow.add_parameter("ZONE", "east")
            server.version_store.flush()
            await wait_until(lambda: "ZONE" in table_rows(app._params_tab), pilot)
            assert table_rows(app._params_tab)["ZONE"] == ("/f · user", "east")
            await pilot.press("slash", "T", "0", "0", "0", "enter")
            assert not app._search.display and len(app._matches) == 4
            assert app._selected_path == "/f/t0000"
            await pilot.press("f3")
            assert app._selected_path == path
            toggle = app.query_one("#toolbar-auto-switch", Switch)
            toggle.value = False
            await wait_until(lambda: app._monitor_status.state == "paused", pilot)
            assert not app.allow_file_read()
            app.action_suspend()
            app.action_open_menu()
            assert len(app.screen_stack) == 1 and not calls
            assert app._snapshot.get(path).state == "aborted"
            toggle.value = True
            await wait_until(lambda: app._monitor_status.state == "current", pilot)
            await pilot.press("exclamation_mark")
            app.action_force_complete()
            await wait_until(lambda: isinstance(app.screen, ConfirmModal), pilot)
            store.write_text("replacement\n")
            await wait_until(lambda: app._monitor_status.state == "denied", pilot)
            await wait_until(lambda: len(app.screen_stack) == 1, pilot)
            assert not calls
            assert app._snapshot is app._current_node is app._selected_path is None
            assert not app._matches and not app._search.value
            assert not app._tree._path_nodes and not app._tree._query_view
            assert not app._monitor_alert.display and not text_of(app._monitor_alert)
            assert not app._monitor_summary.display and not text_of(
                app._monitor_summary
            )
            assert not table_rows(app._params_tab)
            assert path not in text_of(app._info_tab._body)
            assert not app.allow_file_read()
            assert not service.sessions[-1].view
            key.write_bytes(store.read_bytes())
            app.action_refresh()
            await wait_until(lambda: app._snapshot is not None, pilot)
            assert app._snapshot.alerts == {path} and len(service.sessions) == 2
            assert not app._status_bar._stale


@pytest.mark.anyio
async def test_replaced_attempt_and_removal_cannot_inherit_a_confirmation(
    tmp_path, monkeypatch
):
    path = "/f/t0001"
    async with endpoint(tmp_path, "grpc") as (server, flow, client, _, key):
        monkeypatch.setenv("TAKLER_SECRET_FILE", str(key))
        task = flow.children[1]
        server._begin_write()
        task.increment_try_no()
        task.abort("first failure")
        server._end_write()
        service = Observed("grpc", client)
        forced = []
        service.force_state = lambda paths, **kwargs: forced.append(paths)
        app = TaklerTuiApp(service)
        async with app.run_test(size=(120, 36)) as pilot:
            await wait_until(lambda: app._snapshot is not None, pilot)
            await pilot.press("exclamation_mark")
            old = app._current_node
            assert old.path == path and old.attempt_id
            assert old.attempt_id in text_of(app._info_tab._body)
            app.action_force_complete()
            await wait_until(lambda: isinstance(app.screen, ConfirmModal), pilot)
            server._begin_write()
            task.requeue()
            task.increment_try_no()
            task.set_node_status_only(NodeStatus.submitted)
            server._end_write()
            await wait_until(
                lambda: app._current_node.attempt_id != old.attempt_id, pilot
            )
            await pilot.press("y")
            assert app._current_node.path == path
            assert app._current_node.attempt_id == task.attempt_id
            assert not forced and not app._snapshot.alerts
            assert "first failure" not in text_of(app._info_tab._body)
            assert old.attempt_id not in text_of(app._info_tab._body)
            assert app._tree.cursor_node.data == path
            server._begin_write()
            replacement = Task("t0001")
            replacement.add_parameter("LABEL", "new row")
            flow.update_child("t0001", replacement)
            server._end_write()
            await wait_until(lambda: "new row" in text_of(app._info_tab._body), pilot)
            assert (
                app._current_node.path == path and app._current_node.attempt_id is None
            )
            await pilot.press("slash", "t", "0", "0", "0", "1", "enter")
            assert app._matches == (path,)
            flow.delete_child("t0001")
            server.version_store.flush()
            await wait_until(lambda: path not in app._snapshot.query.nodes, pilot)
            assert path not in app._tree._path_nodes and not app._matches
            assert "new row" not in text_of(app._info_tab._body)
            assert app._selected_path != path and not forced


@pytest.mark.anyio
async def test_local_samples_cannot_outlive_pause_or_control_denial(
    tmp_path, monkeypatch
):
    async with endpoint(tmp_path, "grpc") as (server, flow, client, _, key):
        monkeypatch.setenv("TAKLER_SECRET_FILE", str(key))
        task = flow.children[2]
        local = tmp_path / "public.takler"
        local.write_text("echo public\n")
        task.add_parameter("TAKLER_SCRIPT", str(local))
        task.add_parameter("TAKLER_JOB", str(local))
        task.add_parameter("TAKLER_JOBOUT", str(local))
        server.version_store.flush()
        service = Observed("grpc", client)
        app = TaklerTuiApp(service)
        async with app.run_test(size=(120, 36)) as pilot:
            await wait_until(lambda: app._snapshot is not None, pilot)
            await pilot.press("slash", "t", "0", "0", "0", "2", "enter")
            tabs = app.query_one(TabbedContent)
            script, job, output = app._script_tab, app._job_tab, app._output_tab
            for pane, tab in (("script", script), ("job", job), ("output", output)):
                tabs.active = f"tab-{pane}-pane"
                await wait_until(lambda: "sampled" in text_of(tab._sample), pilot)
                assert "Local file" in text_of(tab._sample)
                assert str(local) in text_of(tab._title)
            assert output._rows
            a, b, c = script._epoch, job._epoch, output._epoch
            switch = app.query_one("#toolbar-auto-switch", Switch)
            switch.value = False
            await wait_until(lambda: app._monitor_status.state == "paused", pilot)
            # An old worker's terminal message can still arrive after cancellation.
            script._apply_file(a, task.node_path, local, "late", None)
            job._apply_job(b, task.node_path, local, "late", None)
            output._apply_output(c, task.node_path, [], local, ["late"], None)
            output._apply_tail(c, local, ["late"], None)
            for tab in (script, job, output):
                assert not text_of(tab._sample)
                assert str(local) not in text_of(tab._title)
            assert not output._rows and not output._log.lines
            switch.value = True
            await wait_until(
                lambda: app._monitor_status.state == "current" and output._rows, pilot
            )

            def denied(paths):
                raise PermissionDeniedError("refused")

            service.suspend = denied
            app.action_suspend()
            await wait_until(lambda: app._monitor_status.state == "denied", pilot)
            assert app._snapshot is None and not output._rows
            await wait_until(lambda: not server.query_service.monitors.readers, pilot)
            assert len(service.sessions) == 1
