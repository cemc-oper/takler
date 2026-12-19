"""Deadline-bound result observation using a dedicated read-only monitor."""

from __future__ import annotations

from collections.abc import Callable, Mapping
from dataclasses import dataclass, field
from datetime import datetime
import math
from threading import Lock
import time
from typing import Literal, TYPE_CHECKING

from takler.protocol.monitor_v1 import Position
from takler.protocol.query_v1 import valid_path

from .monitor import MonitorStatus
from .monitor_view import MonitorCheck, MonitorNode, MonitorView

if TYPE_CHECKING:
    from .service_client import TaklerServiceClient

__all__ = [
    "ResultTarget",
    "TaskEvidence",
    "ResultSample",
    "WaitResult",
    "wait_for_result",
]


def _text(value):
    return type(value) is str and bool(value.strip())


@dataclass(frozen=True, slots=True)
class ResultTarget:
    """One Flow or subtree with explicit exit tasks and required branches.

    All paths are absolute. Optional attempt pins bind a later observation
    to a particular execution. The first observed attempt of each task is
    pinned for the remainder of this call, even without explicit pins.
    """

    scope_path: str
    definition_generation: str
    exits: tuple[str, ...]
    required: tuple[str, ...] = ()
    attempts: tuple[tuple[str, str], ...] = ()
    session_id: str | None = field(default=None, repr=False)

    def __post_init__(self):
        if (
            not _text(self.scope_path)
            or valid_path(self.scope_path) == "/"
            or not _text(self.definition_generation)
            or self.session_id is not None
            and not _text(self.session_id)
        ):
            raise ValueError("a scope and definition generation are required")
        for key in ("exits", "required"):
            paths = getattr(self, key)
            if not isinstance(paths, (tuple, list)):
                raise ValueError("expected a list or tuple of task paths")
            object.__setattr__(self, key, tuple(paths))
        if not self.exits:
            raise ValueError("at least one exit task is required")
        checked = set()
        for path in self.paths:
            if (
                not _text(path)
                or path in checked
                or valid_path(path) != self.scope_path
                and not path.startswith(self.scope_path + "/")
            ):
                raise ValueError("invalid or duplicate task path")
            checked.add(path)
        pins = self.attempts
        if isinstance(pins, Mapping):
            pins = tuple(pins.items())
        if not isinstance(pins, (tuple, list)):
            raise ValueError("expected attempt pins")
        bound = {}
        for pair in pins:
            if (
                not isinstance(pair, (tuple, list))
                or len(pair) != 2
                or not _text(pair[0])
                or pair[0] not in checked
                or pair[0] in bound
                or not _text(pair[1])
            ):
                raise ValueError("invalid attempt pin")
            bound[pair[0]] = pair[1]
        object.__setattr__(self, "attempts", tuple(bound.items()))

    @property
    def paths(self):
        return self.required + self.exits


@dataclass(frozen=True, slots=True)
class TaskEvidence:
    path: str
    status: str
    attempt_id: str | None
    try_no: int
    reason: str
    last_check: MonitorCheck | None
    started_at: str | None
    ended_at: str | None


@dataclass(frozen=True, slots=True)
class ResultSample:
    """An authorized, confirmed observation. Never retain a full view or free text."""

    status: Literal["waiting", "retrying", "success", "failed"]
    reason: str
    sampled_at: float
    session_id: str = field(repr=False)
    position: Position
    as_of: str
    tasks: tuple[TaskEvidence, ...]


@dataclass(frozen=True, slots=True)
class WaitResult:
    """Local times are monotonic seconds. Only the sample carries server time."""

    target: ResultTarget
    status: Literal[
        "success",
        "failed",
        "timeout",
        "denied",
        "stopped",
        "disconnected",
        "definition_changed",
        "attempt_changed",
        "session_changed",
        "unavailable",
    ]
    reason: str
    started_at: float
    deadline: float
    finished_at: float
    last: ResultSample | None


def _timestamp(value):
    if value:
        try:
            if datetime.fromisoformat(value).tzinfo is not None:
                return value
        except ValueError:
            pass
    return None


def _task(node: MonitorNode) -> TaskEvidence:
    runtime = node.groups["runtime"]
    tried = runtime["try_no"]
    if type(tried) is not int:
        raise _End("unavailable", "missing_execution")
    identity = (
        node.attempt_id and tried > 0 and node.attempt_id == runtime["attempt_id"]
    )
    started = _timestamp(runtime["started_at"])
    ended = _timestamp(runtime["ended_at"])
    check = node.last_check
    if node.submission_unknown:
        reason = "submission_unknown"
    elif node.status == "complete":
        # Force, default completion and completion expressions need no child.
        # A force after Abort can even retain a real attempt and end stamp.
        reason = (
            "reported_complete"
            if (identity and started and ended and runtime["aborted_reason"] is None)
            else "unverified_completion"
        )
    elif node.status == "aborted":
        if identity and runtime["aborted_reason"] is not None and ended:
            reason = "reported_abort"
        elif identity and check and check.reason in {"not_started", "failed"}:
            reason = check.reason
        else:
            reason = "unverified_failure"
    elif node.status == "active":
        reason = "init" if identity and started else "unverified_identity"
    else:
        reason = check.reason if check is not None else "not_checked"
    return TaskEvidence(
        node.path, node.status, node.attempt_id, tried, reason, check, started, ended
    )


class _End(Exception):
    def __init__(self, status, reason):
        self.status = status
        self.reason = reason


def _assess(view: MonitorView, target: ResultTarget, pins):
    """All fields used for a decision come from this one checked version."""
    service = view.service
    if (
        view.scope_path != target.scope_path
        or view.depth is not None
        or not {"summary", "runtime", "service"}.issubset(view.field_groups)
        or service is None
    ):
        raise _End("unavailable", "incomplete_scope")
    flow = "/" + target.scope_path.split("/", 2)[1]
    if view.flow_generations.get(flow) != target.definition_generation:
        raise _End("definition_changed", "generation_mismatch")
    guard = view.scope_guard
    if service["status"] == "halted":
        guard = (
            "recovery_halt" if "recovery" in service["halt_causes"] else "service_halt"
        )
    tasks = []
    ancestors = set()
    for path in target.paths:
        node = view.get(path)
        if node is None or node.node_kind != "task":
            raise _End("unavailable", "missing_task")
        if node.type_id not in {"takler.task", "takler.shell"}:
            raise _End("unavailable", "unsupported_task")
        if node.definition_generation != target.definition_generation:
            raise _End("definition_changed", "generation_mismatch")
        if path in pins and node.attempt_id != pins[path]:
            raise _End("attempt_changed", "attempt_mismatch")
        tasks.append(_task(node))
        ancestor = node
        while ancestor is not None and ancestor.path not in ancestors:
            ancestors.add(ancestor.path)
            if ancestor.suspended:
                guard = guard or "suspended"
            if ancestor.node_kind == "flow" and not ancestor.groups["runtime"]["begun"]:
                guard = guard or "not_begun"
            if ancestor.path == view.scope_path:
                break
            ancestor = view.get(ancestor.parent_path)
    items = tuple(tasks)
    if guard:
        return "waiting", guard, items
    if any(
        t.status == "aborted"
        and t.reason in {"reported_abort", "not_started", "failed"}
        for t in items
    ):
        return "failed", "required_failed", items
    if all(t.reason == "reported_complete" for t in items):
        return "success", "required_complete", items
    if any(t.reason == "submission_unknown" for t in items):
        return "waiting", "submission_unknown", items
    # This scheduler never schedules an automatic retry just because a
    # parameter contains a larger number. Require an observed new run or queue.
    if any(
        (t.status in {"submitted", "active"} and t.try_no > 1 and t.attempt_id)
        or (t.status == "queued" and t.try_no > 0 and t.attempt_id is None)
        for t in items
    ):
        return "retrying", "retry_observed", items
    return "waiting", "incomplete", items


def _interruption(status):
    if status.state == "denied":
        return "denied", "permission_denied"
    if status.state == "disconnected":
        return "disconnected", "transport_error"
    if status.state in {"failed", "unsupported", "closed", "rebuilding", "paused"}:
        reason = status.reason or "reader_closed"
        result = {
            "stopped": "stopped",
            "session_changed": "session_changed",
            "scope_missing": "definition_changed",
        }.get(reason, "unavailable")
        return result, reason
    return None


class _Observation:
    """Serialize deadline decisions with monitor publications, keeping one sample."""

    def __init__(self, target, timeout, *, clock=time.monotonic):
        self.target = target
        self.clock = clock
        self.start = clock()
        self.deadline = self.start + timeout
        self.pins = dict(target.attempts)
        self.session = target.session_id
        self.lock = Lock()
        self.last = None
        self.result = None

    def _end(self, now, status, reason):
        self.result = WaitResult(
            self.target, status, reason, self.start, self.deadline, now, self.last
        )

    def update(self, status: MonitorStatus, view: MonitorView | None):
        # Called serially on the MonitorSession worker. Only an acknowledged
        # installation is eligible. Decoding and assessment count against time.
        stop = _interruption(status)
        if not stop:
            if status.state != "current" or status.stale:
                return
            if (
                view is None
                or view.position != status.position
                or status.checked_at is None
            ):
                stop = "unavailable", "invalid_view"
            elif self.session is not None and self.session != view.session_id:
                stop = "session_changed", "session_changed"
            else:
                try:
                    assessment = _assess(view, self.target, self.pins)
                except _End as exc:
                    stop = exc.status, exc.reason
        with self.lock:
            if self.result is not None:
                return
            if stop and stop[0] == "denied":
                self.last = None
            now = self.clock()
            if now >= self.deadline:
                self._end(now, "timeout", "deadline")
            elif stop:
                self._end(now, *stop)
            else:
                state, reason, tasks = assessment
                self.session = view.session_id
                self.pins.update(
                    (t.path, t.attempt_id) for t in tasks if t.attempt_id is not None
                )
                self.last = ResultSample(
                    state,
                    reason,
                    now,
                    view.session_id,
                    view.position,
                    view.as_of,
                    tasks,
                )
                if state in {"success", "failed"}:
                    self._end(now, state, reason)

    def poll(self):
        with self.lock:
            now = self.clock()
            if self.result is None and now >= self.deadline:
                self._end(now, "timeout", "deadline")
            return self.result, self.last, self.deadline - now


def wait_for_result(
    client: TaklerServiceClient,
    target: ResultTarget,
    *,
    timeout: float,
    interval: float = 0.25,
    on_progress: Callable[[ResultSample], None] | None = None,
) -> WaitResult:
    """Observe explicit tasks until a decision, interruption or exclusive deadline.

    Each call opens and releases just its own reader. No mutation, resubmission,
    shutdown, implicit recovery or fallback to summaries occurs. A short optional
    callback runs on the caller thread for new nonterminal versions. Server-side
    completion evidence does not attest to artifact contents.
    """
    if type(timeout) not in (float, int) or not 0 < timeout < math.inf:
        raise ValueError("a positive finite timeout is required")
    if not isinstance(target, ResultTarget):
        raise ValueError("expected a result target")
    observation = _Observation(target, timeout)
    with client.open_monitor(
        scope_path=target.scope_path,
        interval=interval,
        max_rebuilds=0,
        on_update=observation.update,
    ):
        delivered = None
        while True:
            result, last, remaining = observation.poll()
            if result is not None:
                return result
            if on_progress and last is not None and last.position != delivered:
                delivered = last.position
                on_progress(last)
                continue
            # On some platforms timed Condition waits follow wall clock steps.
            # Sleep only on our local monotonic deadline. The worker performs
            # network polls and timestamps decisions even if the caller is busy.
            time.sleep(min(0.02, remaining))
