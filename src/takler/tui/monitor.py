"""Bridge a single client session to Textual without queuing old views."""

from __future__ import annotations

import asyncio
from collections import Counter
from collections.abc import Mapping
from datetime import datetime
from time import monotonic

from takler.client.monitor import MonitorSession, MonitorStatus
from takler.client.monitor_view import MonitorView
from takler.exceptions import PermissionDeniedError, QueryResponseError
from takler.query import ParameterValue, ServiceInfo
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

    def deny(self):
        self._pending = False
        if self.session is not None:
            reader, self.session = self.session, None
            self._retiring = asyncio.create_task(asyncio.to_thread(reader.close))
        self._failure = self._last = MonitorStatus(
            state="denied", reason="permission_denied"
        )
        return self._failure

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


_GUARDS = {
    "not_begun": "Flow has not begun",
    "service_halt": "Service halted",
    "recovery_halt": "Service halted for recovery",
    "ancestor_suspended": "Ancestor suspended",
}
_CHECKS = {
    "time": "Waiting for scheduled time",
    "dependency": "Waiting for dependency",
    "limit": "Waiting for workflow limit",
    "completion": "Completion condition met",
    "checked": "Eligibility checked",
    "local_capacity": "Waiting for local submission capacity",
    "registered": "Registered for submission, not yet spawned",
    "spawned": "Submission process started, acceptance unconfirmed",
    "command_succeeded": "Submission command succeeded, awaiting Init",
    "not_started": "Submission did not start",
    "submission_unknown": "External acceptance unknown",
    "init": "Job reported Init",
    "failed": "Submission failed",
}


def _parameters(items):
    return {
        item["name"]: ParameterValue(item.get("value"), item["redacted"])
        for item in items
    }


class MonitorTuiView(QueryTuiView):
    """Lazy display data and exact task counts from the same installation."""

    def __init__(self, view: MonitorView, installation: int):
        self._nodes = {}
        self.counts = Counter()
        self.alerts = set()
        self._bind(view, installation)
        for row in view.nodes.values():
            self._count(row, 1)

    def _count(self, row, sign):
        if row.node_kind != "task":
            return
        self.counts[row.status] += sign
        self.counts["suspended"] += sign * row.suspended
        if row.status == "aborted" or row.submission_unknown:
            if sign > 0:
                self.alerts.add(row.path)
            else:
                self.alerts.discard(row.path)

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
        self._outside = [
            (
                entry["source_path"],
                _parameters(entry["user"]),
                _parameters(entry["generated"]),
            )
            for entry in view.ancestor_context
        ]
        self.server_generated = _parameters(service["generated_defaults"])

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
            self._count(self.query.nodes[path], -1)
            self._count(view.nodes[path], 1)
            self._nodes.pop(path, None)
        self._bind(view, installation)

    def get(self, path):
        if path in self._nodes:
            return self._nodes[path]
        node = super().get(path)
        if node is None:
            return None
        row = self.query.nodes[path]
        groups = row.groups
        node.name = row.name
        node.definition_generation = row.definition_generation
        node.parameters = _parameters(groups["parameters"]["user"])
        node.generated = _parameters(groups["parameters"]["generated"])
        definition, runtime = groups["definition"], groups["runtime"]
        for key in ("trigger", "complete_trigger", "script_path"):
            setattr(node, key, definition[key])
        for key in (
            "task_id",
            "try_no",
            "submitted_at",
            "started_at",
            "ended_at",
            "aborted_reason",
            "submission_unknown_reason",
        ):
            setattr(node, key, runtime[key])
        node.times = [item["time"] for item in definition["times"] or ()]
        node.in_limits = [
            (item["limit_name"], item["tokens"], item["node_path"])
            for item in definition["in_limits"] or ()
        ]
        node.events = [
            (item["name"], "set" if item["value"] else "unset")
            for item in runtime["events"]
        ]
        node.meters = [
            (
                item["name"],
                str(item["min_value"]),
                str(item["max_value"]),
                str(item["value"]),
            )
            for item in runtime["meters"]
        ]
        node.limits = [
            (item["name"], f"{item['value']}/{item['limit']}")
            for item in runtime["limits"]
        ]
        repeat = definition["repeat"]
        if repeat:
            value = runtime["repeat_value"]
            suffix = "" if value is None else f" {value}"
            node.repeat = f"{repeat['name']}{suffix} [{repeat['start_date']}, {repeat['end_date']}]"
        refs = groups["artifacts"]
        node.job_path = refs["job_ref"]["path"] if refs["job_ref"] else None
        node.jobout_path = refs["jobout_ref"]["path"] if refs["jobout_ref"] else None
        node.orvix_info_path = refs["orvix_info_path"]
        return node

    def _sources(self, path):
        while path in self.query.nodes:
            node = self.get(path)
            yield path, node.parameters, node.generated
            if path == self.query.scope_path:
                break
            path = self.query.nodes[path].parent_path
        yield from self._outside

    def resolved(self, path):
        """Keep even a redacted or null value as the nearest binding."""
        result = {}
        if path in self.query.nodes:
            for source, user, generated in self._sources(path):
                for kind, values in (("user", user), ("generated", generated)):
                    for name, value in values.items():
                        result.setdefault(name, (source, kind, value))
        return result

    def resolve_parameter(self, path, name):
        binding = self.resolved(path).get(name)
        if binding:
            return binding[2]
        # Only use an explicit public artifact when the name is absent.
        node = self.get(path)
        if node and name in ("TAKLER_JOB", "TAKLER_JOBOUT"):
            # An absent public reference is not permission to auto-select a
            # previous attempt's file from a directory listing.
            return ParameterValue(
                node.job_path if name == "TAKLER_JOB" else node.jobout_path
            )
        if node and name == "TAKLER_SCRIPT" and node.script_path:
            return ParameterValue(node.script_path)
        return None

    def inherited_parameters(self, path):
        return {
            name: value.text
            for name, (source, _, value) in self.resolved(path).items()
            if source != path
        }

    def scheduling(self, path):
        """Current guards and historical evidence. No predicate is run here."""
        row = self.query.nodes[path]
        notes = []
        guard = self.query.scope_guard
        if guard:
            notes.append(_GUARDS[guard])
        cursor = row
        while cursor:
            if cursor.suspended:
                notes.append(
                    "Node suspended" if cursor is row else "Ancestor suspended"
                )
            if (
                cursor.node_kind == "flow"
                and cursor.groups["runtime"]["begun"] is False
            ):
                notes.append(_GUARDS["not_begun"])
            cursor = self.query.get(cursor.parent_path)
        fact = row.last_check
        if row.submission_unknown:
            notes.append(_CHECKS["submission_unknown"])
        if fact is None:
            notes.append("No check recorded for this identity")
        else:
            notes.append(
                f"Last check  {_CHECKS[fact.reason]} · v{fact.tree} · {fact.checked_at}"
            )
            if fact.completion is not None:
                notes.append(
                    "Completion condition met"
                    if fact.completion
                    else "Completion condition false (does not block execution)"
                )
        return tuple(dict.fromkeys(notes))

    def affected(self, path, view):
        if (
            self.query.service != view.service
            or self.query.ancestor_context != view.ancestor_context
            or self.query.scope_guard != view.scope_guard
        ):
            return True
        while path in self.query.nodes:
            row = self.query.nodes[path]
            if view.get(path) is not row:
                return True
            path = row.parent_path
        return False

    def identity(self, path):
        row = self.query.get(path)
        if row is None:
            return None
        flow = "/" + row.path.split("/", 2)[1]
        return (
            self.query.session_id,
            self.query.monitor_id,
            path,
            row.type_id,
            self.query.flow_generations.get(flow),
            row.definition_generation,
            row.attempt_id,
        )

    def search(self, text):
        match = text.casefold()
        return tuple(
            path
            for path in self.query.ordered_paths
            if path != "/" and match in path.casefold()
        )

    def summary(self):
        counts = "  ".join(
            f"{key} {self.counts[key]:,}"
            for key in (
                "active",
                "submitted",
                "queued",
                "complete",
                "aborted",
                "unknown",
                "suspended",
            )
            if self.counts[key]
        )
        return f"{len(self.query.nodes):,} nodes  {counts}".rstrip()


def describe(status: MonitorStatus) -> str:
    current, target = status.position, status.target
    parts = []
    if current is not None:
        parts.append(f"v{current.tree}.{current.observation}")
    if status.state == "receiving":
        if target:
            parts.append(f"to v{target.tree}.{target.observation}")
        parts.append(f"pages {status.pages} · records {status.records:,}")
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
