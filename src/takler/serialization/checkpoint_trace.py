"""Opt-in, bounded in-memory measurements for one checkpoint manager.

Every point is on the host monotonic clock. CPU and block counters are
cumulative. Compare thread counters only within one PID/TID. No paths,
payloads, exception text or credentials are passed to this module.
"""

from __future__ import annotations

import asyncio
from contextlib import contextmanager
from contextvars import ContextVar
from dataclasses import dataclass
from functools import wraps
import inspect
import os
import sys
import threading
import time

try:
    import resource
except ImportError:
    resource = None


def _sample():
    point = dict(
        monotonic_ns=time.monotonic_ns(),
        pid=os.getpid(),
        tid=threading.get_native_id(),
        process_cpu_ns=time.process_time_ns(),
        thread_cpu_ns=time.thread_time_ns(),
    )
    if hasattr(time, "CLOCK_MONOTONIC_RAW"):
        point["raw_ns"] = time.clock_gettime_ns(time.CLOCK_MONOTONIC_RAW)
    if hasattr(time, "CLOCK_BOOTTIME"):
        point["boot_ns"] = time.clock_gettime_ns(time.CLOCK_BOOTTIME)
    if resource is not None:
        usage = resource.getrusage(resource.RUSAGE_SELF)
        point.update(
            peak_rss_bytes=usage.ru_maxrss * (1 if sys.platform == "darwin" else 1024),
            input_blocks=usage.ru_inblock,
            output_blocks=usage.ru_oublock,
        )
    return point


class CheckpointTrace:
    """Retain points until the owner exports them outside the writer loop."""

    def __init__(self, run_id: str, *, limit: int = 100_000):
        if not isinstance(run_id, str) or not 0 < len(run_id) <= 128 or limit < 1:
            raise ValueError("invalid trace run or limit")
        self.run_id = run_id
        self.limit = limit
        self.events = []
        self.dropped = 0
        self._lock = threading.Lock()

    def append(self, row):
        with self._lock:
            if len(self.events) < self.limit:
                self.events.append(row)
            else:
                self.dropped += 1

    def snapshot(self):
        """Order cross-process points by observation, not IPC delivery."""
        with self._lock:
            events = self.events.copy()
            dropped = self.dropped
        return dict(
            run=self.run_id,
            clock="monotonic_ns",
            dropped=dropped,
            events=sorted(events, key=lambda r: r["monotonic_ns"]),
        )


@dataclass
class Observation:
    trace: CheckpointTrace
    entry: str
    sequence: int = 0
    _request: dict | None = None

    def mark(self, stage, **fields):
        if stage == "request" and self.entry != "restore":
            self._request = dict(**_sample(), **fields)
            return
        if self._request is not None:
            self.trace.append(
                dict(
                    run=self.trace.run_id,
                    sequence=self.sequence,
                    entry=self.entry,
                    stage="request",
                    **self._request,
                )
            )
            self._request = None
        self.trace.append(
            dict(
                run=self.trace.run_id,
                sequence=self.sequence,
                entry=self.entry,
                stage=stage,
                **_sample(),
                **fields,
            )
        )


_active: ContextVar[Observation | None] = ContextVar("checkpoint", default=None)


@contextmanager
def recording(observation):
    token = _active.set(observation)
    try:
        yield
    finally:
        _active.reset(token)


def current():
    return _active.get()


def mark(stage, **fields):
    if obs := current():
        obs.mark(stage, **fields)


def reserve(sequence):
    if obs := current():
        obs.sequence = sequence
        obs.mark("reserved")


def sample_loop(worker):
    """Sample scheduling gaps during a save, even after caller cancellation."""
    if not (obs := current()):
        return
    loop = asyncio.get_running_loop()
    previous = time.monotonic_ns()

    def tick():
        nonlocal previous, handle
        now = time.monotonic_ns()
        obs.mark("loop", gap_ns=now - previous)
        previous = now
        handle = loop.call_later(0.05, tick)

    def done(_):
        handle.cancel()
        obs.mark("loop_done", gap_ns=time.monotonic_ns() - previous)

    handle = loop.call_later(0.05, tick)
    worker.add_done_callback(done)


def observed(entry):
    """Scope a request to the caller, its tasks, callbacks and to_thread calls."""

    def decorate(function):
        @wraps(function)
        def sync(manager, *args, **kwargs):
            if manager.trace is None:
                return function(manager, *args, **kwargs)
            with recording(Observation(manager.trace, entry)):
                mark("request", final=manager._stopping)
                try:
                    ok = function(manager, *args, **kwargs)
                except BaseException:
                    mark("raised")
                    raise
                mark("returned", success=bool(ok))
                return ok

        @wraps(function)
        async def asynchronous(manager, *args, **kwargs):
            if manager.trace is None:
                return await function(manager, *args, **kwargs)
            with recording(Observation(manager.trace, entry)):
                mark("request", final=manager._stopping)
                try:
                    ok = await function(manager, *args, **kwargs)
                except asyncio.CancelledError:
                    mark("caller_cancelled")
                    raise
                except BaseException:
                    mark("raised")
                    raise
                mark("returned", success=bool(ok))
                return ok

        return asynchronous if inspect.iscoroutinefunction(function) else sync

    return decorate


@dataclass
class MeasuredTransfer:
    """Use the production reducer on the queue feeder, never on the writer."""

    transfer: object
    observation: Observation

    def __reduce__(self):
        obs = self.observation
        obs.mark("pack")
        rebuild, args = self.transfer.__reduce__()
        obs.mark("packed", compressed_bytes=sum(map(len, args[2])))
        return _unpack, (obs.trace.run_id, obs.entry, obs.sequence, rebuild, args)


def _unpack(run, entry, sequence, rebuild, args):
    worker = Observation(CheckpointTrace(run), entry, sequence)
    worker.mark("unpack")
    version = rebuild(*args)
    worker.mark("unpacked")
    return worker, version
