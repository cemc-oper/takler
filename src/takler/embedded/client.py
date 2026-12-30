"""Control operations shared by the local handle and the loopback client."""

from __future__ import annotations

import asyncio
from collections.abc import Iterable
from dataclasses import dataclass, field
from itertools import islice
import math
from time import monotonic

from .definition import Flow, Node, TaskRef, validate_parameter
from .export import Export
from .snapshot import Snapshot
from .watch import Watch

_FINISHED = frozenset({"complete", "cancelled", "failed", "replaced"})
_FLOW_BATCH_LIMIT = 1024


def _parameters(names):
    if isinstance(names, (str, bytes)):
        raise TypeError("pass an iterable of public parameter names")
    selected = tuple(islice(names, 257))
    if len(selected) > 256 or any(
        not isinstance(name, str)
        or not 1 <= len(name.encode()) <= 256
        or name.startswith("TAKLER_")
        for name in selected
    ):
        raise ValueError("expected at most 256 public parameter names")
    return selected


def _batch(items, expected):
    batch = tuple(islice(items, _FLOW_BATCH_LIMIT + 1))
    if not 1 <= len(batch) <= _FLOW_BATCH_LIMIT:
        raise ValueError(f"expected 1 to {_FLOW_BATCH_LIMIT} flows in a batch")
    if not all(isinstance(item, expected) for item in batch):
        raise TypeError(f"expected {expected.__name__} objects")
    return batch


@dataclass(frozen=True, slots=True)
class Handle:
    """An immutable service, definition and run identity."""

    path: str
    generation: str
    run: int

    def document(self):
        return {"path": self.path, "generation": self.generation, "run": self.run}


class RunError(RuntimeError):
    def __init__(self, result: RunResult):
        self.result = result
        text = f"{result.handle.path} run {result.handle.run} is {result.state}"
        if result.failure:
            text += f" ({result.failure['path']}, {result.failure['reason']})"
        super().__init__(text)


class WaitTimeout(TimeoutError):
    """Only the wait timed out. The caller can continue using the run."""

    def __init__(self, run: Run):
        self.run = run
        super().__init__(f"timed out waiting for {run.handle.path}")


@dataclass(frozen=True, slots=True)
class RunResult:
    """A detached view. A pending outcome retains a handle for reconciliation."""

    handle: Handle
    state: str
    revision: int
    outputs: dict
    failure: dict | None
    pending: tuple[dict, ...]
    pending_run: Run | None = field(default=None, repr=False)

    @property
    def done(self):
        return self.state in _FINISHED

    def raise_for_status(self):
        if self.state != "complete":
            raise RunError(self)


def _seconds(delay: float):
    if not math.isfinite(delay) or delay < 0:
        raise ValueError("expected a finite nonnegative duration")
    return delay


@dataclass(frozen=True, slots=True)
class Run:
    client: Client = field(repr=False)
    handle: Handle

    def cancel(self):
        """Request cooperative cancellation. The worker still owns its attempt."""
        self.client._command("cancel", run=self.handle.document())

    def _read(self):
        reply = self.client._request({"op": "result", "run": self.handle.document()})
        data = reply["value"]
        failure = data.get("failure")
        if error := data.get("scheduler_error"):
            failure = {"path": self.handle.path, "reason": error}
        state = data["state"]
        if failure and state not in _FINISHED:
            state = "scheduler_error"
        result = RunResult(
            self.handle,
            state,
            data.get("revision", 0),
            data.get("outputs") or {},
            failure,
            tuple(data.get("pending", ())),
            self if state not in _FINISHED else None,
        )
        return result, reply["epoch"]

    def result(self) -> RunResult:
        """Return the current result, including any outstanding attempt."""
        return self._read()[0]

    def _step(self, deadline):
        result, epoch = self._read()
        if result.done or result.state in ("uncertain", "scheduler_error"):
            return result
        remaining = 0.25 if deadline is None else min(0.25, deadline - monotonic())
        if remaining <= 0:
            raise WaitTimeout(self)
        self.client._wait(epoch, math.ceil(remaining * 1000))
        return None

    def wait(self, timeout: float | None = None) -> RunResult:
        """Wait for this run. Return immediately if intervention is needed."""
        deadline = None if timeout is None else monotonic() + _seconds(timeout)
        while (result := self._step(deadline)) is None:
            pass
        return result

    async def wait_async(self, timeout: float | None = None) -> RunResult:
        """Cancelling this await leaves the business task and service running."""
        deadline = None if timeout is None else monotonic() + _seconds(timeout)
        while (result := await asyncio.to_thread(self._step, deadline)) is None:
            pass
        return result


def _path(node):
    return node.path if isinstance(node, (Node, Handle)) else node


def _target(node, expected):
    if isinstance(node, Handle):
        if expected is not None and node != expected:
            raise ValueError("conflicting flow handles")
        expected = node
    data = {"path": _path(node)}
    if expected is not None:
        if not isinstance(expected, Handle):
            raise TypeError("expected a definition or run handle")
        data["expected"] = expected.document()
    return data


class Client:
    """Management interface. Every request returns a detached snapshot."""

    def _request(self, command):
        raise NotImplementedError

    def _wait(self, epoch, timeout_ms):
        raise NotImplementedError

    def _command(self, op, **payload):
        return self._request({"op": op, **payload})["value"]

    def load(self, flow: Flow, *, replace: Handle | None = None) -> Handle:
        """Load data against server-installed code. A replacement needs its current handle."""
        return self._load(flow._document(local=False), replace)

    def _load(self, document, replace):
        previous = None if replace is None else replace.document()
        return Handle(**self._command("load", document=document, replace=previous))

    def load_many(self, flows: Iterable[Flow]) -> tuple[Handle, ...]:
        """Load new, possibly interdependent flows together. Return handles in input order."""
        return self._load_many(_batch(flows, Flow), local=False)

    def _load_many(self, flows, *, local):
        documents = [flow._document(local=local) for flow in flows]
        handles = self._command("load_many", documents=documents)
        return tuple(Handle(**item) for item in handles)

    def begin(
        self, definition: Handle, *, delay: float = 0, force: bool = False
    ) -> Run:
        handle = self._command(
            "begin",
            definition=definition.document(),
            delay_ms=math.ceil(1000 * _seconds(delay)),
            force=force,
        )
        return Run(self, Handle(**handle))

    def begin_many(
        self, definitions: Iterable[Handle], *, delay: float = 0, force: bool = False
    ) -> tuple[Run, ...]:
        """Start selected flows together. Each returned run keeps its own lifecycle."""
        group = _batch(definitions, Handle)
        handles = self._command(
            "begin_many",
            definitions=[item.document() for item in group],
            delay_ms=math.ceil(1000 * _seconds(delay)),
            force=force,
        )
        return tuple(Run(self, Handle(**item)) for item in handles)

    def attach(self, handle: Handle) -> Run:
        """Observe an existing run after reconnecting. Never start another attempt."""
        return Run(self, handle)

    def capabilities(self, *tasks: TaskRef) -> dict:
        """Check configured slots, data limits and specific stable task versions.

        Each requested key maps to "python", "shell" or None. The server
        checks the registrations again when it loads the definition.
        """
        if len(tasks) > 256:
            raise ValueError("query at most 256 task references at once")
        if not all(isinstance(task, TaskRef) for task in tasks):
            raise TypeError("expected TaskRef objects")
        return self._command("capabilities", tasks=[task.document() for task in tasks])

    def ping(self) -> dict:
        """Reach the writer without walking the flow or attempt inventory."""
        return self._command("ping")

    def diagnostics(self, *, after: int = 0, limit: int = 64) -> dict:
        """Inspect live executors and queues. Use next as the following after key."""
        if (
            type(after) is not int
            or not 0 <= after < 2**64
            or type(limit) is not int
            or not 1 <= limit <= 256
        ):
            raise ValueError("expected an unsigned cursor and 1 to 256 attempts")
        return self._command("diagnostics", after=after, limit=limit)

    def status(self):
        return self._command("status")

    def inspect(self, node: str | Node):
        return self._command("inspect", path=_path(node))

    def get_parameter(
        self,
        node: str | Node,
        name: str,
        *,
        inherit: bool = True,
        expected: Handle | None = None,
    ):
        """Read a declared user parameter. An absent name raises even if None is a valid value."""
        return self._command(
            "get_parameter",
            name=name,
            inherit=inherit,
            **_target(node, expected),
        )

    def set_parameter(self, node: str | Node, name: str, value, *, expected: Handle):
        """Change a local declaration on the specified current definition or run."""
        validate_parameter(value)
        if not isinstance(expected, Handle):
            raise TypeError("expected a definition or run handle")
        self._command(
            "set_parameter",
            name=name,
            value=value,
            **_target(node, expected),
        )

    def _pin(
        self, kind: str, scope: Handle | None, ttl: float, parameters: Iterable[str]
    ) -> dict:
        if type(ttl) not in (int, float) or not 0 < ttl <= 60:
            raise ValueError(f"{kind} lifetime must be positive and at most 60 seconds")
        if scope is not None and not isinstance(scope, Handle):
            raise TypeError("expected a current definition or run handle")
        return self._command(
            f"open_{kind}",
            parameters=_parameters(parameters),
            scope=scope.document() if scope is not None else None,
            ttl_ms=math.ceil(1000 * ttl),
        )

    def export(
        self,
        scope: Handle | None = None,
        *,
        ttl: float = 30,
        parameters: Iterable[str] = (),
    ) -> Export:
        """Pin a public JSON Lines export for up to 60 seconds."""
        lease = self._pin("export", scope, ttl, parameters)

        def read(token, start):
            return self._command("export_chunk", token=token, start=start)

        def release(token):
            self._command("cancel_export", token=token)

        return Export(lease["token"], lease["stamp"], read, release)

    def snapshot(
        self,
        scope: Handle | None = None,
        *,
        ttl: float = 30,
        parameters: Iterable[str] = (),
    ) -> Snapshot:
        """Pin the whole forest or one current flow for up to 60 seconds."""
        lease = self._pin("snapshot", scope, ttl, parameters)

        def read(token, start, limit):
            return self._command("snapshot_page", token=token, start=start, limit=limit)

        def release(token):
            self._command("close_snapshot", token=token)

        def detail(token, path, start, limit):
            return self._command(
                "snapshot_detail", token=token, path=path, start=start, limit=limit
            )

        return Snapshot(lease["token"], lease["stamp"], read, release, detail=detail)

    def watch(
        self,
        scope: Handle | None = None,
        *,
        ttl: float = 300,
        parameters: Iterable[str] = (),
        max_paths: int = 32768,
    ) -> Watch:
        """Issue a single-reader change feed with a pinned initial version."""
        if scope is not None and not isinstance(scope, Handle):
            raise TypeError("expected a current definition or run handle")
        if (
            type(ttl) not in (int, float)
            or not 0 < ttl <= 3600
            or type(max_paths) is not int
            or not 1 <= max_paths <= 32768
        ):
            raise ValueError(
                "expected a lifetime up to 3600 seconds and 1 to 32768 changed paths"
            )
        lease = self._command(
            "open_watch",
            scope=scope.document() if scope else None,
            ttl_ms=math.ceil(ttl * 1000),
            parameters=_parameters(parameters),
            max_paths=max_paths,
        )

        def read(token, request):
            return self._command("watch", token=token, read=request)

        def release(token):
            self._command("close_watch", token=token)

        return Watch(lease["token"], read, release)

    def suspend(self, node: str | Node, *, expected: Handle | None = None):
        self._command("suspend", **_target(node, expected))

    def resume(self, node: str | Node, *, expected: Handle | None = None):
        self._command("resume", **_target(node, expected))

    def event(
        self,
        node: str | Node,
        name: str,
        value: bool = True,
        *,
        expected: Handle | None = None,
    ):
        self._command("set_event", name=name, value=value, **_target(node, expected))

    def meter(
        self, node: str | Node, name: str, value: int, *, expected: Handle | None = None
    ):
        self._command("set_meter", name=name, value=value, **_target(node, expected))

    def _control(self, op, node, expected, **payload):
        if not isinstance(expected, Handle):
            raise TypeError("expected the current run handle")
        return self._command(op, **_target(node, expected), **payload)

    def requeue(self, node: str | Node, *, expected: Handle) -> dict:
        """Reset an idle subtree, preserving manual holds and declared parameters."""
        return self._control("requeue", node, expected)

    def force(
        self, node: str | Node, state: str, *, expected: Handle, recursive: bool = False
    ) -> dict:
        """Set a state without starting work. Groups require recursive=True."""
        if state not in ("queued", "complete", "aborted"):
            raise ValueError("expected queued, complete or aborted")
        if not isinstance(recursive, bool):
            raise TypeError("recursive must be a boolean")
        return self._control("force", node, expected, state=state, recursive=recursive)

    def free_dep(
        self, node: str | Node, dependency: str = "all", *, expected: Handle
    ) -> dict:
        """Release the selected node's time or trigger gates until reset."""
        if dependency not in ("all", "trigger", "time"):
            raise ValueError("expected all, trigger or time")
        return self._control("free_dep", node, expected, dependency=dependency)

    def run_task(self, node: str | Node, *, expected: Handle) -> dict:
        """Reserve a queued task once, ignoring ordinary trigger and time gates."""
        return self._control("run_task", node, expected)

    def halt(self):
        self._command("halt")

    def restart(self):
        self._command("restart")
