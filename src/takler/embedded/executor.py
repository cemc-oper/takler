"""Execute trusted callbacks on bounded worker threads outside the scheduling loop."""

from __future__ import annotations

import asyncio
import inspect
import json
import logging
from threading import Lock, Thread, current_thread
from types import MappingProxyType

from .definition import Binding, encode, validate_data

_logger = logging.getLogger(__name__)


class TaskCancelled(Exception):
    """A task has observed the cancellation request and stopped."""


class TaskContext:
    """The attempt's identity, cancellation signal and scoped progress operations."""

    __slots__ = (
        "_host",
        "_attempt",
        "_password",
        "path",
        "attempt_id",
        "generation",
        "try_no",
        "repeats",
    )

    def __init__(self, host, grant):
        self._host = host
        self._attempt = grant["attempt"]
        self._password = grant["password"]
        self.path = grant["path"]
        self.attempt_id = grant["attempt_id"]
        self.generation = grant["generation"]
        self.try_no = grant["try_no"]
        self.repeats = MappingProxyType(grant["repeats"])

    def log(self, message: str):
        _logger.info("%s (%s) %s", self.path, self.try_no, message)

    def cancelled(self) -> bool:
        return self._host.cancelled(self._attempt)

    def raise_if_cancelled(self):
        if self.cancelled():
            raise TaskCancelled("cancellation acknowledged")

    def _send(self, kind, **fields):
        payload = encode({"kind": kind, **fields})
        self._host.progress(self._attempt, self._password, payload)

    def event(self, name: str, value: bool = True):
        self._send("event", name=name, value=value)

    def meter(self, name: str, value: int):
        self._send("meter", name=name, value=value)


def _reason(exc):
    # Neither a broken __str__ nor an oversized diagnostic may strand a slot.
    try:
        text = f"{type(exc).__name__}: {exc}"
    except BaseException:
        text = type(exc).__name__
    return text.encode(errors="replace")[:4096].decode(errors="ignore")


async def _resolve(awaitable):
    return await awaitable


def _invoke(target, ctx, inputs):
    if isinstance(target, type):
        result = target(**inputs).execute(ctx)
    else:
        result = target(ctx, **inputs)
    if inspect.isawaitable(result):
        # Finish pending tasks and async generators before returning this slot.
        return asyncio.run(_resolve(result))
    return result


class Workers:
    def __init__(self, host, size):
        self._host = host
        self._size = size
        self._lock = Lock()
        self._bindings: dict[str, Binding] = {}
        self._threads: list[Thread] = []

    def start(self):
        for n in range(self._size):
            thread = Thread(target=self._worker, name=f"takler-python-{n}", daemon=True)
            thread.start()
            self._threads.append(thread)

    def register(self, impl: Binding):
        with self._lock:
            ref = impl.ref
            if known := self._bindings.get(ref.key):
                if known.target is not impl.target:
                    raise ValueError(f"conflicting implementation for {ref.key}")
                return
            self._host.register_python(ref.type_id, ref.version, impl.ephemeral)
            self._bindings[ref.key] = impl

    def prune(self, pinned):
        with self._lock:
            names = self._host.prune_tasks(pinned)
            # Drop the final references after unlocking. A captured object
            # can have a destructor that calls back into the host.
            retired = [self._bindings.pop(name, None) for name in names]
        return len(retired)

    def join(self):
        for thread in self._threads:
            if thread is not current_thread():
                thread.join()
        with self._lock:
            retired, self._bindings = self._bindings, {}
        # Dropping a callback can run arbitrary user finalizers.
        retired.clear()

    def _worker(self):
        while True:
            try:
                data = self._host.take(1000)
            except RuntimeError:
                # Closing the native mailbox wakes every blocked worker.
                return
            if data is not None:
                self._execute(json.loads(data))

    def _execute(self, grant):
        ctx = TaskContext(self._host, grant)
        failure = "invalid_input"
        try:
            with self._lock:
                impl = self._bindings[grant["key"]]
            impl.bind_inputs(grant["inputs"])
            ctx.raise_if_cancelled()
            failure = "abort"
            result = _invoke(impl.target, ctx, grant["inputs"])
            failure = "invalid_result"
            validate_data(result)
            ctx._send("complete", result=result)
        except BaseException as exc:
            # A callback may raise CancelledError or SystemExit. Neither should
            # silently retire an executor or leave a business Limit occupied.
            try:
                ctx._send(failure, reason=_reason(exc))
            except RuntimeError:
                _logger.exception("cannot finish %s attempt %s", ctx.path, ctx.try_no)
