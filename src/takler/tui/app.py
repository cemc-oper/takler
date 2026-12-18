"""Main Textual application for the takler TUI.

The app owns :class:`~takler.tui.service.TaklerTuiService`, runs background
monitoring or compatibility reads, and projects each installed view into
the tree, tabs, and toolbar. It also dispatches
server control actions.

The visible pieces live in dedicated widgets:

* :class:`~takler.tui.widgets.Toolbar` — refresh button + auto-refresh
  countdown + bunch / last-refresh labels.
* :class:`~takler.tui.widgets.NodeTree` — bunch hierarchy + inline
  attribute rows.
* :class:`~takler.tui.widgets.StatusBar` — selected node + status line.
* :mod:`takler.tui.tabs` — the right-hand info / parameters / script /
  job / output panes.
"""

from __future__ import annotations

from datetime import datetime
from typing import Callable, Dict, Optional

from rich.markup import escape
from rich.text import Text
from textual import events, work
from textual.app import App, ComposeResult
from textual.binding import Binding
from textual.containers import Horizontal, Vertical
from textual.geometry import Offset
from textual.widgets import (
    Footer,
    Header,
    Input,
    Static,
    TabbedContent,
    TabPane,
)
from takler.exceptions import PermissionDeniedError, QueryResponseError

from .menu import (
    NODE_ACTIONS,
    NodeAction,
    NodeActionMenu,
    ForceStateMenu,
    ConfirmModal,
    applicable_actions,
    confirm,
    find_action,
)
from .monitor import LiveReader, MonitorTuiView, describe
from .query_view import QueryTuiView
from .service import TaklerTuiService
from .show_parser import NodeInfo, ShowSnapshot
from .tabs import InfoTab, JobTab, OutputTab, ParametersTab, ScriptTab
from .widgets import NodeTree, StatusBar, Toolbar


def _build_bindings() -> list[Binding]:
    """Bindings derived from :data:`NODE_ACTIONS` plus a few extras.

    Actions whose ``key`` is ``None`` (right-click only) are skipped so
    they don't show up in the footer or claim a global hotkey.
    """
    bindings = [
        Binding(action.key, action.action, action.label)
        for action in NODE_ACTIONS
        if action.key is not None
    ]
    bindings.append(Binding("m", "open_menu", "Menu"))
    bindings.append(Binding("space", "toggle_node", "Expand/Collapse"))
    bindings.append(Binding("s", "scope_selected", "Open subtree"))
    bindings.append(Binding("b", "scope_parent", "Parent scope"))
    bindings.append(Binding("slash", "search", "Find"))
    bindings.append(Binding("f3", "next_match", "Next match"))
    bindings.append(Binding("exclamation_mark", "next_alert", "Alerts"))
    bindings.append(Binding("escape", "hide_search", "Close search", show=False))
    bindings.append(Binding("q", "quit", "Quit"))
    return bindings


class TaklerTuiApp(App):
    """A read-only-by-default TUI client for a takler server.

    The monitor runs continuously unless paused. For an extra check
    press ``r`` or trigger a control action (which also
    refreshes after success). Right-click a tree node (or press ``m``)
    for the per-node menu.

    Bindings
    --------
    Query / navigation: ``r`` refresh, ``p`` ping, ``m`` menu, ``q`` quit.
    Control (require a selected node): ``Ctrl+R`` run, ``Ctrl+Q`` requeue,
    ``Ctrl+S`` suspend, ``Ctrl+U`` resume, ``Ctrl+F`` force complete
    (with confirm), ``Ctrl+D`` free dependencies.

    Notes
    -----
    On terminals where XON/XOFF flow control is enabled, ``Ctrl+S`` /
    ``Ctrl+Q`` may be intercepted by the TTY before reaching the app.
    Run ``stty -ixon`` (or use a terminal that disables flow control by
    default) if those keys appear unresponsive.
    """

    AUTO_FOCUS = "#node-tree"

    CSS = """
    Screen { layout: vertical; }

    #main {
        height: 1fr;
    }

    #tree-pane {
        width: 40%;
        min-width: 36;
        border-right: tall $primary;
    }

    #monitor-line, #monitor-summary, #monitor-alert {
        height: 1;
        padding: 0 1;
        background: $panel;
    }

    #monitor-summary {
        color: $text-muted;
    }

    #monitor-alert {
        background: $error 20%;
        color: $error-lighten-2;
        text-style: bold;
    }

    #monitor-search {
        height: 3;
        margin: 0 1;
    }

    .file-sample {
        height: auto;
    }

    #tabs-pane {
        width: 1fr;
    }
    """

    BINDINGS = _build_bindings()

    # Seconds between automatic refreshes; the toolbar countdown bar
    # fills over this interval and triggers a refresh when full.
    AUTO_REFRESH_SECONDS: int = 60

    def __init__(self, service: TaklerTuiService, scope_path: str = "/") -> None:
        super().__init__()
        self.service = service
        self._scope_path = scope_path
        self._live = (
            LiveReader(service)
            if callable(getattr(service, "open_monitor", None))
            else None
        )
        self._monitor_line = Static("Monitor opening", id="monitor-line", markup=False)
        self._monitor_summary = Static("", id="monitor-summary", markup=False)
        self._monitor_alert = Static("", id="monitor-alert", markup=False)
        self._search = Input(
            placeholder="Find path in this view · Enter to select · Esc to close",
            id="monitor-search",
        )
        self._matches = ()
        self._match_index = -1
        self._search_term = ""
        self._target_epoch = 0
        self._monitor_status = None
        self._legacy = False
        self._exiting = False
        self._snapshot: Optional[ShowSnapshot | QueryTuiView] = None
        self._refresh_seq = 0
        self._detail_seq = 0
        self._tree = NodeTree()
        self._info_tab = InfoTab()
        self._params_tab = ParametersTab()
        self._script_tab = ScriptTab()
        self._job_tab = JobTab()
        self._output_tab = OutputTab()
        # Lazy-tab rendering state: the node currently shown in the tab
        # pane and the set of panes not yet rendered for it.
        self._current_node: Optional[NodeInfo] = None
        self._dirty_panes: set[str] = set()
        self._tab_by_pane = {
            "tab-info-pane": self._info_tab,
            "tab-params-pane": self._params_tab,
            "tab-script-pane": self._script_tab,
            "tab-job-pane": self._job_tab,
            "tab-output-pane": self._output_tab,
        }
        self._toolbar = Toolbar(
            host=self.service.listen_address,
            auto_refresh_seconds=self.AUTO_REFRESH_SECONDS,
        )
        self._status_bar = StatusBar()
        self._selected_path: Optional[str] = None

    # -- Layout ------------------------------------------------------

    def compose(self) -> ComposeResult:
        yield Header(show_clock=True)
        yield self._toolbar
        yield self._monitor_line
        yield self._monitor_summary
        yield self._monitor_alert
        yield self._search
        with Horizontal(id="main"):
            with Vertical(id="tree-pane"):
                yield self._tree
            with Vertical(id="tabs-pane"):
                with TabbedContent(initial="tab-info-pane"):
                    with TabPane("info", id="tab-info-pane"):
                        yield self._info_tab
                    with TabPane("parameters", id="tab-params-pane"):
                        yield self._params_tab
                    with TabPane("script", id="tab-script-pane"):
                        yield self._script_tab
                    with TabPane("job", id="tab-job-pane"):
                        yield self._job_tab
                    with TabPane("output", id="tab-output-pane"):
                        yield self._output_tab
        yield self._status_bar
        yield Footer()

    def on_mount(self) -> None:
        # Task-only tabs start hidden until a Task is selected.
        self._update_tab_visibility(None)
        self._search.display = False
        self._monitor_alert.display = False
        self._monitor_summary.display = False
        self._monitor_line.display = self._live is not None
        if self._live:
            self._toolbar.set_continuous(True)
            self.set_interval(0.05, self._poll_monitor)
        self.title = "takler tui"
        self.sub_title = self.service.listen_address
        # Defer the first refresh so the screen finishes mounting before
        # the gRPC call. Errors will be reflected in toasts and toolbar.
        self.call_after_refresh(self.action_refresh)

    # -- Status helpers ---------------------------------------------

    _STATUS_SEVERITY: Dict[str, str] = {
        "green": "information",
        "yellow": "warning",
        "bold red": "error",
        "red": "error",
    }

    def _set_status(self, message: str, style: str = "") -> None:
        """Surface short status updates as both a toast and a status-bar line.

        ``style`` follows the legacy palette (``green`` / ``yellow`` /
        ``bold red``); we map it to Textual's severity levels for the
        toast and hand the raw style to the status bar for the
        persistent right-side label.
        """
        if self._exiting:
            return
        if (
            self._live
            and self._monitor_status
            and self._monitor_status.state == "denied"
        ):
            message, style = "Monitor access denied", "bold red"
        severity = self._STATUS_SEVERITY.get(style, "information")
        self.notify(message, severity=severity, markup=False)
        self._status_bar.set_message(message, style)

    # -- Toolbar messages -------------------------------------------

    def on_toolbar_refresh_requested(self, event: Toolbar.RefreshRequested) -> None:
        event.stop()
        self.action_refresh()

    def on_toolbar_auto_refresh_toggled(
        self, event: Toolbar.AutoRefreshToggled
    ) -> None:
        event.stop()
        if self._live and not self._legacy:
            self._live.pause(not event.enabled)
            self._clear_files()
            self._status_bar.set_stale(True)
            return
        if event.enabled:
            self._set_status("auto-refresh on", style="green")
        else:
            self._set_status("auto-refresh off", style="yellow")

    # -- Refresh / tree ---------------------------------------------

    def action_refresh(self, *, force_snapshot: bool = False) -> None:
        """Kick off a background refresh.

        The live reader coalesces requests. For a legacy service, background
        pagination returns the compact view to the main thread via :meth:`_apply_snapshot`.

        Resets the auto-refresh countdown so a manual refresh also
        restarts the timer.
        """
        if self._exiting:
            return
        self._toolbar.reset_countdown()
        if self._live and not self._legacy:
            if self._live.scope != self._scope_path:
                selected = self._selected_path
                self._clear_monitor()
                self._selected_path = selected
                self._monitor_line.update("Monitor opening")
            self._live.refresh(self._scope_path)
            return
        self._refresh_seq += 1
        self._refresh_worker(self._refresh_seq, self._scope_path, force_snapshot)

    def _access_denied(self):
        """Do not wait for the next poll when a separate channel rejects us."""
        if self._live is None or self._exiting:
            return
        self._legacy = False
        self._toolbar.set_continuous(True)
        self._monitor_status = self._live.deny()
        self._clear_monitor()
        self._monitor_line.update(describe(self._monitor_status))

    def _clear_monitor(self) -> None:
        self._target_epoch += 1
        if self._live and hasattr(self.service, "forget_queries"):
            self.service.forget_queries()
        self._refresh_seq += 1
        self._detail_seq += 1
        self._snapshot = self._selected_path = None
        self._search.value = self._search_term = ""
        self._matches = ()
        self._match_index = -1
        self._search.display = False
        self._monitor_alert.display = False
        self._monitor_summary.display = False
        self._monitor_alert.update("")
        self._monitor_summary.update("")
        if isinstance(self.screen, (NodeActionMenu, ForceStateMenu, ConfirmModal)):
            self.screen.dismiss(None)
        self.clear_notifications()
        self._tree.clear_query()
        self._toolbar.set_bunch(None)
        self._toolbar.set_refreshed(None)
        self._status_bar.set_service(None)
        self._status_bar.set_stale(True)
        self._status_bar.set_message("")
        self._render_tabs(None)
        for tab in self._tab_by_pane.values():
            tab.show_node(None, None)

    def _poll_monitor(self) -> None:
        """Sample one status/view pair. Network pagination never waits for drawing."""
        if self._exiting or self._legacy:
            return
        update = self._live.poll()
        if update is None:
            return
        status, view = update
        self._monitor_status = status
        if status.legacy:
            self._legacy = True
            self._clear_monitor()
            self._monitor_line.update(
                Text(
                    "Legacy service · summary and selected detail only", style="yellow"
                )
            )
            self._toolbar.set_continuous(False)
            self.action_refresh()
            return
        was_stale = self._status_bar._stale
        if view is None and (self._snapshot is not None or status.state == "denied"):
            self._clear_monitor()
        elif view is not None and view.scope_path == self._scope_path:
            current = self._snapshot
            if not isinstance(current, MonitorTuiView) or current.query is not view:
                self._install_monitor(view, status.installations)
                self._update_overview()
        self._monitor_line.update(
            Text(describe(status), style="yellow" if status.stale else "")
        )
        stale = status.stale or self._live.paused
        if self._status_bar._stale != stale:
            self._status_bar.set_stale(stale)
        if stale != was_stale:
            if stale:
                self._clear_files()
            else:
                self._render_active_tab()

    def _update_overview(self):
        view = self._snapshot
        self._monitor_summary.update(view.summary() + "  ·  / find  F3 next  ! alerts")
        self._monitor_summary.display = True
        self._monitor_alert.display = bool(view.alerts)
        if view.alerts:
            path = min(view.alerts)
            row = view.query.nodes[path]
            reason = "submission unknown" if row.submission_unknown else "aborted"
            self._monitor_alert.update(
                f"Alerts {len(view.alerts)}  ·  {reason}  {path}"
            )
        else:
            self._monitor_alert.update("")

    def _install_monitor(self, view, installation: int) -> None:
        current = self._snapshot
        if not isinstance(current, MonitorTuiView) or not current.consecutive(
            view, installation
        ):
            self._apply_snapshot(MonitorTuiView(view, installation))
            if self._search_term:
                self._matches = self._snapshot.search(self._search_term)
                self._match_index = -1
            return
        if self._selected_path in view.removed_paths:
            self._target_epoch += 1
        selected_changed = self._selected_path and current.affected(
            self._selected_path, view
        )
        old_service = current.service
        current.advance(view, installation)
        self._tree.apply_query_delta(current, view.changed_paths, ())
        if old_service != current.service:
            self._status_bar.set_service(current.service)
        if selected_changed:
            self._render_tabs(current.get(self._selected_path))
            self._request_detail(self._selected_path)
        self._render_active_tab()
        self._toolbar.set_refreshed(datetime.now())

    @work(thread=True, exclusive=True, group="refresh")
    def _refresh_worker(
        self, sequence: int, scope_path: str, force_snapshot: bool = False
    ) -> None:
        try:
            current = self._snapshot
            if (
                not force_snapshot
                and isinstance(current, QueryTuiView)
                and current.query.scope_path == scope_path
                and current.query.revision is not None
            ):
                try:
                    updated = self.service.read_since(
                        current.query,
                        cancelled=lambda: sequence != self._refresh_seq,
                    )
                except QueryResponseError as exc:
                    if exc.code not in {
                        "reset_required",
                        "stale_identity",
                        "unsupported_capability",
                    }:
                        raise
                else:
                    if updated is current.query:
                        self.call_from_thread(self._apply_unchanged, current, sequence)
                        return
                    if not updated.stale_scopes:
                        root_reply = (
                            self.service.read_detail(
                                updated,
                                "/",
                                ["service", "parameters"],
                                current=lambda: sequence == self._refresh_seq,
                            )
                            if scope_path == "/" and "/" in updated.changed_paths
                            else None
                        )
                        self.call_from_thread(
                            self._apply_delta, current, updated, root_reply, sequence
                        )
                        return
            compact = self.service.read_snapshot(
                scope_path=None if scope_path == "/" else scope_path,
                cancelled=lambda: sequence != self._refresh_seq,
            )
            if isinstance(compact, ShowSnapshot):
                # Older widget test doubles return an already parsed view.
                snapshot = compact
            else:
                snapshot = QueryTuiView(compact)
                root = (
                    self.service.read_detail(
                        compact,
                        "/",
                        ["service", "parameters"],
                        current=lambda: sequence == self._refresh_seq,
                    )
                    if scope_path == "/"
                    else self.service.read_root_detail(
                        cancelled=lambda: sequence != self._refresh_seq
                    )
                )
                if root is None:
                    return
                snapshot.apply_root_detail(root)
        except Exception as exc:  # pragma: no cover - network errors
            if isinstance(exc, QueryResponseError) and exc.code == "cancelled":
                return
            if self._legacy and (
                isinstance(exc, PermissionDeniedError)
                or isinstance(exc, QueryResponseError)
                and exc.code == "permission_denied"
            ):
                self.call_from_thread(self._access_denied)
                return
            self.call_from_thread(self._refresh_failed, sequence, str(exc))
            return
        self.call_from_thread(self._apply_snapshot, snapshot, sequence)

    def _apply_unchanged(self, view: QueryTuiView, sequence: int) -> None:
        if sequence != self._refresh_seq or view is not self._snapshot:
            return
        self._status_bar.set_stale(False)
        if self._legacy:
            self._mark_legacy("summary")
        self._toolbar.set_refreshed(datetime.now())

    def _apply_delta(
        self, view: QueryTuiView, updated, root_reply, sequence: int
    ) -> None:
        if sequence != self._refresh_seq or view is not self._snapshot:
            return
        changed = updated.changed_paths
        removed = updated.removed_paths
        selected_changed = (
            self._selected_path in changed or self._selected_path in removed
        )
        if selected_changed or root_reply is not None:
            self._detail_seq += 1
        view.apply_delta(updated)
        self._tree.apply_query_delta(view, changed, removed)
        if root_reply is not None:
            view.apply_root_detail(root_reply)
            self._status_bar.set_service(view.service)
        node = view.get(self._selected_path) if self._selected_path else None
        if node is None and self._selected_path is not None:
            self._selected_path = None
            self._render_tabs(None)
        elif node is not None and (selected_changed or root_reply is not None):
            self._render_tabs(node)
            self._request_detail(node.path)
        self._status_bar.set_stale(False)
        if self._legacy:
            self._mark_legacy("summary")
        self._toolbar.set_refreshed(datetime.now())

    def _refresh_failed(self, sequence: int, message: str) -> None:
        if sequence == self._refresh_seq:
            self._status_bar.set_stale(True)
            if self._legacy:
                self._clear_files()
            self._set_status(f"refresh failed: {message}", "bold red")

    def _apply_snapshot(
        self, snapshot: ShowSnapshot | QueryTuiView, sequence: int | None = None
    ) -> None:
        """Apply a freshly-fetched snapshot to the UI (main thread)."""
        if sequence is not None and sequence != self._refresh_seq:
            return
        self._detail_seq += 1
        self._snapshot = snapshot
        self._target_epoch += 1
        self._status_bar.set_stale(False)
        self._status_bar.set_service(snapshot.service)
        if isinstance(snapshot, QueryTuiView):
            self._tree.rebuild_query(snapshot)
        else:
            self._tree.rebuild(snapshot)
        node = snapshot.get(self._selected_path) if self._selected_path else None
        if node is None:
            self._selected_path = None
        elif isinstance(snapshot, QueryTuiView):
            self._tree.reveal_query_path(node.path)
        self._render_tabs(node)
        if node is not None and isinstance(snapshot, QueryTuiView):
            self._request_detail(node.path)
        if self._legacy:
            self._mark_legacy("summary")
        self._toolbar.set_bunch(snapshot.name)
        self._toolbar.set_refreshed(datetime.now())

    def _mark_legacy(self, sample):
        self._monitor_line.update(
            Text(
                f"Legacy service · summary and selected detail only · {sample} sampled {datetime.now():%H:%M:%S}",
                style="yellow",
            )
        )

    def action_search(self) -> None:
        if isinstance(self._snapshot, MonitorTuiView):
            self._search.display = True
            self._search.focus()

    def action_hide_search(self) -> None:
        if self._search.display:
            self._search.display = False
            self._tree.focus()

    def on_input_submitted(self, event: Input.Submitted) -> None:
        if event.input is self._search and isinstance(self._snapshot, MonitorTuiView):
            event.stop()
            self._search_term = event.value.strip()
            self._matches = (
                self._snapshot.search(self._search_term) if self._search_term else ()
            )
            self._match_index = -1
            self.action_hide_search()
            self.action_next_match()

    def _reveal(self, path):
        self._tree.reveal_query_path(path)
        self._selected_path = path
        self._render_tabs(self._snapshot.get(path))
        self._tree.update_query_detail(path)
        self._tree.focus()
        self.call_after_refresh(self._focus_visible, path)

    def _focus_visible(self, path):
        if self._selected_path == path and path in self._tree._path_nodes:
            self._tree.select_path(path)
            self._tree.scroll_to_node(self._tree._path_nodes[path], animate=False)

    def action_next_match(self) -> None:
        if not self._matches:
            self._status_bar.set_message("No matching paths", "yellow")
            return
        self._match_index = (self._match_index + 1) % len(self._matches)
        self._reveal(self._matches[self._match_index])
        self._status_bar.set_message(
            f"Match {self._match_index + 1}/{len(self._matches)}"
        )

    def action_next_alert(self) -> None:
        view = self._snapshot
        if isinstance(view, MonitorTuiView) and view.alerts:
            paths = sorted(view.alerts)
            current = self._selected_path
            pos = (paths.index(current) + 1) % len(paths) if current in paths else 0
            self._reveal(paths[pos])
            self._status_bar.set_message(f"Alert {pos + 1}/{len(paths)}", "bold red")
        else:
            self._status_bar.set_message("No current alerts")

    # -- Selection --------------------------------------------------

    def on_tree_node_selected(self, event: NodeTree.NodeSelected) -> None:
        path = event.node.data
        if not isinstance(path, str):
            return
        if self._snapshot is None or not self._valid_row(event.node):
            return
        self._selected_path = path
        node = self._snapshot.get(path)
        self._render_tabs(node)
        if isinstance(self._snapshot, QueryTuiView):
            self._request_detail(path)

    def _request_detail(self, path: str) -> None:
        view = self._snapshot
        if not isinstance(view, QueryTuiView):
            return
        self._detail_seq += 1
        if isinstance(view, MonitorTuiView):
            self._tree.update_query_detail(path)
            return
        self._detail_worker(view, path, self._detail_seq)

    @work(thread=True, exclusive=True, group="detail")
    def _detail_worker(self, view: QueryTuiView, path: str, sequence: int) -> None:
        try:
            reply = self.service.read_detail(
                view.query,
                path,
                ["parameters", "definition", "runtime", "artifacts"],
                current=lambda: (
                    view is self._snapshot
                    and path == self._selected_path
                    and sequence == self._detail_seq
                ),
            )
            if reply is None:
                return
        except QueryResponseError as exc:
            if self._legacy and exc.code == "permission_denied":
                self.call_from_thread(self._access_denied)
            elif exc.code == "snapshot_expired":
                self.call_from_thread(self._detail_lease_expired, view, path, sequence)
            else:
                self.call_from_thread(
                    self._detail_failed, view, path, sequence, str(exc)
                )
            return
        except Exception as exc:  # pragma: no cover - network errors
            if self._legacy and isinstance(exc, PermissionDeniedError):
                self.call_from_thread(self._access_denied)
                return
            self.call_from_thread(self._detail_failed, view, path, sequence, str(exc))
            return
        self.call_from_thread(self._apply_detail, view, path, sequence, reply)

    def _detail_lease_expired(
        self, view: QueryTuiView, path: str, sequence: int
    ) -> None:
        if (
            view is self._snapshot
            and path == self._selected_path
            and sequence == self._detail_seq
        ):
            self._status_bar.set_stale(True)
            self.action_refresh(force_snapshot=True)

    def _detail_failed(
        self, view: QueryTuiView, path: str, sequence: int, message: str
    ) -> None:
        if (
            view is self._snapshot
            and path == self._selected_path
            and sequence == self._detail_seq
        ):
            self._set_status(f"detail failed: {message}", "bold red")

    def _apply_detail(
        self, view: QueryTuiView, path: str, sequence: int, reply
    ) -> None:
        if (
            view is not self._snapshot
            or path != self._selected_path
            or sequence != self._detail_seq
        ):
            return
        if self._legacy:
            self._mark_legacy("detail")
        node = view.apply_detail(path, reply)
        self._tree.update_query_detail(path)
        self._render_tabs(node)

    def _valid_row(self, row):
        if self._live is None:
            return True
        return row is self._tree._path_nodes.get(
            row.data
        ) or row in self._tree._query_attr_nodes.get(row.data, ())

    def on_tree_node_highlighted(self, event: NodeTree.NodeHighlighted) -> None:
        path = event.node.data
        if isinstance(path, str) and self._valid_row(event.node):
            self._selected_path = path
            if isinstance(self._snapshot, MonitorTuiView) and (
                self._current_node is None or self._current_node.path != path
            ):
                self._render_tabs(self._snapshot.get(path))

    _TASK_ONLY_TAB_IDS = ("tab-script-pane", "tab-job-pane", "tab-output-pane")

    def _clear_files(self):
        for pane in self._TASK_ONLY_TAB_IDS:
            self._tab_by_pane[pane].show_node(None, None)
            self._dirty_panes.add(pane)

    def allow_file_read(self):
        if self._live is None:
            return True
        if self._legacy:
            return not self._status_bar._stale
        return self._current_monitor() is not None

    def _current_monitor(self):
        session = self._live.session
        if session is None or self._live.paused:
            return None
        status, view = session.snapshot()
        if (
            status.stale
            or view is None
            or not isinstance(self._snapshot, MonitorTuiView)
        ):
            return None
        if view is not self._snapshot.query:
            # A Meter on a different branch must not invalidate a file being
            # read for an unchanged selection. Reconnects always invalidate it.
            if (
                not self._selected_path
                or not self._snapshot.consecutive(view, status.installations)
                or self._selected_path in view.removed_paths
                or self._snapshot.affected(self._selected_path, view)
            ):
                return None
        return view

    def _render_tabs(self, node: Optional[NodeInfo]) -> None:
        """Render the visible tab now; defer the rest until activated.

        Several tabs (``script`` / ``job`` / ``output``) touch the
        filesystem in ``show_node``; rendering all five on every
        selection wastes work on panes the user can't see. We remember
        the current node, render only the active pane, and mark the
        others dirty so :meth:`on_tabbed_content_tab_activated` can
        render them on demand.
        """
        if (
            self._live
            and self._current_node is not None
            and node is not self._current_node
        ):
            self._clear_files()
            self._params_tab.show_node(None, None)
            self._info_tab.show_node(None, None)
        self._current_node = node
        # Every pane other than the active one becomes stale.
        self._dirty_panes = set(self._tab_by_pane)
        self._update_tab_visibility(node)
        self._render_active_tab()
        self._status_bar.set_selection(node)

    def _render_active_tab(self) -> None:
        """Render whichever tab is currently active, if it's stale."""
        try:
            tabs = self.query_one(TabbedContent)
        except Exception:
            return  # before mount
        active = tabs.active
        if not active or active not in self._dirty_panes:
            return
        tab = self._tab_by_pane.get(active)
        if tab is None:
            return
        if active in self._TASK_ONLY_TAB_IDS and not self.allow_file_read():
            return
        tab.show_node(self._current_node, self._snapshot)
        self._dirty_panes.discard(active)

    def on_tabbed_content_tab_activated(
        self, event: TabbedContent.TabActivated
    ) -> None:
        # Render the newly-activated pane lazily if it hasn't been
        # rendered for the current node yet.
        self._render_active_tab()

    def _update_tab_visibility(self, node: Optional[NodeInfo]) -> None:
        """Show ``script`` / ``output`` only when the selected node is a task."""
        try:
            tabs = self.query_one(TabbedContent)
        except Exception:
            return  # called before mount completes

        is_task = node is not None and node.node_kind == "task"

        # If we're about to hide the active tab, switch to ``info`` first
        # so Textual doesn't pick an arbitrary sibling on hide.
        if not is_task and tabs.active in self._TASK_ONLY_TAB_IDS:
            tabs.active = "tab-info-pane"

        for tab_id in self._TASK_ONLY_TAB_IDS:
            try:
                if is_task:
                    tabs.show_tab(tab_id)
                else:
                    tabs.hide_tab(tab_id)
            except Exception:
                # Older / newer Textual may raise if tab is unknown.
                continue

    # -- Right-click / menu -----------------------------------------

    def on_click(self, event: events.Click) -> None:
        if not self._is_inside_tree(event):
            return

        # Double-click on a non-leaf node toggles expand / collapse.
        if event.button == 1 and event.chain == 2:
            tree_node = self._tree.node_at_hover()
            if tree_node is None or tree_node.allow_expand is False:
                return
            # Avoid acting through a synthetic attribute leaf (its data
            # is the owning node's path but it isn't the node itself).
            if not self._tree.is_real_node(tree_node):
                return
            event.stop()
            tree_node.toggle()
            return

        # Right-click opens the per-node action menu.
        if event.button != 3:
            return

        path = self._tree.path_at_hover()
        if path is None:
            return

        self._tree.select_path(path)
        self._selected_path = path
        event.stop()
        anchor = Offset(event.screen_x, event.screen_y)
        self._show_target_menu(
            path,
            NodeActionMenu(
                node_path=path,
                actions=self._actions_for_path(path),
                anchor=anchor,
            ),
            self._on_menu_dismissed,
        )

    def action_open_menu(self) -> None:
        path = self._selected_or_warn()
        if path is None:
            return
        anchor = self._tree.anchor_for_cursor()
        self._show_target_menu(
            path,
            NodeActionMenu(
                node_path=path,
                actions=self._actions_for_path(path),
                anchor=anchor,
            ),
            self._on_menu_dismissed,
        )

    def action_toggle_node(self) -> None:
        """Expand / collapse the node under the tree cursor."""
        if self._snapshot is None:
            return
        # The cursor may be sitting on a synthetic attribute leaf; only
        # toggle if it's a real node row.
        tree_node = self._tree.node_at_line(self._tree.cursor_line)
        if tree_node is None or tree_node.allow_expand is False:
            return
        if not self._tree.is_real_node(tree_node):
            return
        tree_node.toggle()

    def action_scope_selected(self) -> None:
        """Replace the current view with the selected subtree."""
        if not isinstance(self._snapshot, QueryTuiView):
            return
        path = self._selected_or_warn()
        if path is not None and path in self._snapshot.query.nodes:
            self._scope_path = path
            self.action_refresh()

    def action_scope_parent(self) -> None:
        if self._scope_path == "/":
            return
        previous = self._scope_path
        self._scope_path = previous.rsplit("/", 1)[0] or "/"
        self._selected_path = previous
        self.action_refresh()

    def _on_menu_dismissed(self, action_id: Optional[str]) -> None:
        if action_id is None:
            return
        action = find_action(action_id)
        if action is None:
            return
        method = getattr(self, f"action_{action.action}", None)
        if callable(method):
            method()

    # -- Click → node lookup helpers --------------------------------

    def _is_inside_tree(self, event: events.Click) -> bool:
        widget = event.widget
        while widget is not None:
            if widget is self._tree:
                return True
            widget = getattr(widget, "parent", None)
        return False

    def _node_for_path(self, path: str) -> Optional[NodeInfo]:
        if self._snapshot is None:
            return None
        return self._snapshot.get(path)

    def _actions_for_path(self, path: str) -> list[NodeAction]:
        """Per-node actions filtered by the concrete node type."""
        info = self._node_for_path(path)
        return applicable_actions(info)

    # -- Server actions ---------------------------------------------

    def _target_identity(self, path: str):
        if self._exiting:
            return None
        if self._live is None:
            return (path,)
        view = self._snapshot
        if view is None or self._status_bar._stale:
            return None
        if isinstance(view, MonitorTuiView):
            if self._current_monitor() is not view.query:
                return None
            identity = view.identity(path)
            return (self._target_epoch, identity) if identity is not None else None
        node = view.get(path)
        if node is None:
            return None
        return (self._target_epoch, path, node.definition_generation, node.attempt_id)

    def _same_target(self, path, identity):
        if (
            identity is None
            or self._selected_path != path
            or self._target_identity(path) != identity
        ):
            if not self._exiting:
                self._status_bar.set_message(
                    "Selection changed or stale · review before acting", "yellow"
                )
            return False
        return True

    def _show_target_menu(self, path, menu, callback):
        identity = self._target_identity(path)
        if not self._same_target(path, identity):
            return

        def choose(value):
            if value is not None and self._same_target(path, identity):
                callback(value)

        self.push_screen(menu, choose)

    def _selected_or_warn(self) -> Optional[str]:
        if not self._selected_path:
            self._set_status("no node selected", style="yellow")
            return None
        if self._target_identity(self._selected_path) is None:
            self._set_status("Selection unavailable or stale · refresh first", "yellow")
            return None
        return self._selected_path

    def _run_control(
        self,
        action_id: str,
        op: Callable[[str], None],
        *,
        success_style: str = "green",
        success_message: Optional[str] = None,
    ) -> None:
        """Invoke a control op, handling confirm + post-refresh policy.

        The actual ``op`` (a blocking gRPC call) runs on a worker thread
        so the UI stays responsive; status updates and the optional
        post-refresh are marshalled back to the main thread.
        """
        path = self._selected_or_warn()
        if path is None:
            return
        action = find_action(action_id)
        identity = self._target_identity(path)

        def _do() -> None:
            self._control_worker(
                action,
                action_id,
                path,
                identity,
                op,
                success_style,
                success_message,
            )

        if action and action.confirm:
            confirm(
                self,
                prompt=(
                    f"{action.label} on [b]{escape(path)}[/b]?\n\n"
                    f"This is a destructive operation."
                ),
                on_yes=_do,
                title=f"{action.label}?",
            )
            return

        _do()

    @work(thread=True, group="control")
    def _control_worker(
        self,
        action: Optional[NodeAction],
        action_id: str,
        path: str,
        identity: tuple,
        op: Callable[[str], None],
        success_style: str,
        success_message: Optional[str],
    ) -> None:
        # The server still makes the final authorization decision. This
        # local check cannot make an unconditional command a conditional write.
        if not self.call_from_thread(self._same_target, path, identity):
            return
        try:
            op(path)
        except PermissionDeniedError:
            self.call_from_thread(self._access_denied)
            return
        except Exception as exc:  # pragma: no cover - network errors
            self.call_from_thread(
                self._set_status,
                f"{action.label if action else action_id} failed: {exc}",
                "bold red",
            )
            return
        self.call_from_thread(
            self._set_status,
            success_message or f"{action.label if action else action_id}: {path}",
            success_style,
        )
        if action and action.refresh_after:
            self.call_from_thread(self._refresh_after_control)

    def _refresh_after_control(self):
        if (
            self._live
            and self._live.session
            and self._live.session.status.state
            in {"failed", "unsupported", "denied", "closed"}
            and not self._legacy
        ):
            return
        self.action_refresh()

    @work(thread=True, group="control")
    def action_ping(self) -> None:
        ok, msg = self.service.ping()
        self.call_from_thread(self._set_status, msg, "green" if ok else "bold red")

    def action_requeue(self) -> None:
        self._run_control("requeue", lambda p: self.service.requeue([p]))

    def action_suspend(self) -> None:
        self._run_control("suspend", lambda p: self.service.suspend([p]))

    def action_resume(self) -> None:
        self._run_control("resume", lambda p: self.service.resume([p]))

    def action_run_now(self) -> None:
        path = self._selected_or_warn()
        if path is None:
            return
        info = self._node_for_path(path)
        if info is not None and info.node_kind != "task":
            self._set_status(
                f"Run is only available on Task nodes ({info.class_name})",
                style="yellow",
            )
            return
        self._run_control("run", lambda p: self.service.run([p], force=False))

    def action_force_menu(self) -> None:
        """Open the per-state submenu under the selected node.

        The ``Force…`` entry in the right-click menu lands here.
        ``Ctrl+F`` is reserved for the more common ``Force complete``
        path (``action_force_complete``). The submenu disables the
        option matching the node's current state so users can't
        redundantly force the same state.
        """
        path = self._selected_or_warn()
        if path is None:
            return
        info = self._node_for_path(path)
        current_state = info.state if info is not None else None
        anchor = self._tree.anchor_for_cursor()
        self._show_target_menu(
            path,
            ForceStateMenu(
                node_path=path,
                current_state=current_state,
                anchor=anchor,
            ),
            self._on_force_menu_dismissed,
        )

    def action_force_complete(self) -> None:
        """Shortcut for the most common ``Force complete`` operation.

        Bound to ``Ctrl+F`` and exposed at the top level of the menu so
        users can mark a stuck task as done without going through the
        ``Force…`` submenu.
        """
        self._run_control(
            "force_complete",
            lambda p: self.service.force_state([p], state="complete", recursive=False),
        )

    def _on_force_menu_dismissed(self, state: Optional[str]) -> None:
        if state is None:
            return
        path = self._selected_path
        if path is None:
            return

        identity = self._target_identity(path)

        def _do() -> None:
            self._control_worker(
                find_action("force_complete"),
                "force",
                path,
                identity,
                lambda p: self.service.force_state([p], state=state, recursive=False),
                "green",
                f"Force {state}: {path}",
            )

        confirm(
            self,
            prompt=(
                f"Force [b]{state}[/b] on [b]{escape(path)}[/b]?\n\n"
                f"This is a destructive operation."
            ),
            on_yes=_do,
            title=f"Force {state}?",
        )

    def action_free_dep(self) -> None:
        self._run_control(
            "free_dep",
            lambda p: self.service.free_dep([p], dep_type="all"),
        )

    # -- Lifecycle --------------------------------------------------

    async def on_unmount(self) -> None:
        self._exiting = True
        self._refresh_seq += 1
        self._detail_seq += 1
        try:
            if self._live:
                await self._live.close()
        finally:
            self._snapshot = self._current_node = None
            self.service.close()
