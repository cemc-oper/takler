"""Bridge a single client session to Textual without queuing old views."""

from __future__ import annotations

import asyncio
from collections.abc import Mapping
from datetime import datetime
from time import monotonic

from takler.client.monitor import MonitorSession, MonitorStatus
from takler.client.monitor_view import MonitorView
from takler.exceptions import PermissionDeniedError, QueryResponseError
from takler.query import ServiceInfo
from .query_view import QueryTuiView


class LiveReader:
    """Drive scope changes on the UI loop. Only the client worker performs I/O."""

    def __init__(self, service):
        self.service = service
        self.session: MonitorSession | None = None
        self.scope: str | None = None
        self.paused = False
        self._pending = False
        self._retiring: asyncio.Task | None = None
        self._last = None
        self._failure = None

    def refresh(self, scope: str):
        reader = self.session
        if reader and (
            self.scope != scope
            or reader.status.state in {"closed", "denied", "unsupported", "failed"}
        ):
            self.session = None
            self._retiring = asyncio.create_task(asyncio.to_thread(reader.close))
            self._last = None
        self.scope = scope
        self._pending = True
        self._failure = None

    def pause(self, paused: bool):
        self.paused = paused
        if self.session:
            try:
                if paused:
                    self.session.pause()
                else:
                    self.session.resume()
            except (PermissionDeniedError, QueryResponseError):
                # Never let an automatic timer retry a terminal failure.
                pass

    def poll(self) -> tuple[MonitorStatus, MonitorView | None] | None:
        if self._retiring:
            if not self._retiring.done():
                return None
            task, self._retiring = self._retiring, None
            try:
                task.result()
            except TimeoutError:
                self._pending = False
                self._failure = MonitorStatus(state="failed", reason="close_timeout")
        if self._pending:
            self._pending = False
            try:
                if self.session:
                    self.session.request_refresh()
                else:
                    self.session = self.service.open_monitor(scope_path=self.scope)
                    if self.paused:
                        self.session.pause()
                        self.session.request_refresh()
            except (PermissionDeniedError, QueryResponseError):
                if self.session is None:
                    self._failure = MonitorStatus(state="failed", reason="open_failed")
            except ValueError:
                self._failure = MonitorStatus(state="failed", reason="invalid_scope")
        if self.session:
            status, view = self.session.snapshot()
        elif self._failure:
            status, view = self._failure, None
        else:
            return None
        if status == self._last:
            return None
        self._last = status
        return status, view

    async def close(self):
        self._pending = False
        if self._retiring:
            await self._retiring
            self._retiring = None
        if self.session:
            reader, self.session = self.session, None
            await asyncio.to_thread(reader.close)


class _Children(Mapping):
    """Use the installed order and links directly without building another tree."""

    def __init__(self, view: MonitorView):
        self.rows = view.nodes

    def __getitem__(self, path):
        return self.rows[path].child_paths

    def __iter__(self):
        return iter(self.rows)

    def __len__(self):
        return len(self.rows)


class MonitorTuiView(QueryTuiView):
    """The UI projection belongs to one installed version at a time."""

    def __init__(self, view: MonitorView, installation: int):
        self._nodes = {}
        self._ancestors = {}
        self.root_parameters = {}
        self.server_generated = {}
        self._bind(view, installation)

    def _bind(self, view, installation):
        self.query = view
        self.installation = installation
        self.children = _Children(view)
        root = view.nodes[view.scope_path]
        self.name = root.name if view.scope_path == "/" else view.scope_path
        self.roots = root.child_paths if view.scope_path == "/" else (root.path,)
        service = view.service
        self.service = ServiceInfo(
            service["status"],
            service["status_reason"],
            tuple(service["halt_causes"]),
            service["last_checkpoint_at"],
            service["restore_summary"],
            service["message"] or "",
        )

    def consecutive(self, view: MonitorView, installation: int) -> bool:
        return (
            self.installation + 1 == installation
            and self.query.monitor_id == view.monitor_id
            and self.query.session_id == view.session_id
            and self.query.ordered_paths is view.ordered_paths
        )

    def advance(self, view, installation):
        # A remove followed by a replacement may keep the path and its rank.
        for path in view.changed_paths:
            self._nodes.pop(path, None)
            self._ancestors.pop(path, None)
        self._bind(view, installation)


def describe(status: MonitorStatus) -> str:
    current, target = status.position, status.target
    parts = []
    if current is not None:
        parts.append(f"v{current.tree}.{current.observation}")
    if status.state == "receiving":
        if target:
            parts.append(f"to v{target.tree}.{target.observation}")
        parts.append(f"{status.pages} pages · {status.records:,} records")
    if status.state == "paused" and status.paused_at is not None:
        when = datetime.fromtimestamp(
            datetime.now().timestamp() - (monotonic() - status.paused_at)
        )
        parts.append(f"since {when:%H:%M:%S}")
    if status.reason:
        parts.append(status.reason)
    if status.stale and current is not None:
        parts.append("stale")
    return "  ".join([f"Monitor {status.state}", *parts])
