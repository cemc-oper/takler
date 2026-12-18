"""One explicit, independently cancellable, continuously updated public view."""

from __future__ import annotations

import asyncio
from collections.abc import Callable
from dataclasses import dataclass, replace
import math
import secrets
import threading
import time

from takler.exceptions import (
    PermissionDeniedError,
    QueryResponseError,
    ServerResponseError,
    TransportError,
)
from takler.protocol import monitor_v1 as wire
from ._monitor_transport import LegacyServer
from .monitor_view import MonitorView, receive_batch

_TERMINAL = {"denied", "unsupported", "failed", "closed"}
_RESET = {
    "expired",
    "batch_expired",
    "history_lost",
    "session_changed",
    "pending_keys",
    "pending_bytes",
    "cancelled",
    "stopped",
    "not_ready",
}
_KEEP = object()


@dataclass(frozen=True, slots=True)
class MonitorStatus:
    """Monotonic local times. A position is never a server identity by itself."""

    state: str = "opening"
    reason: str | None = None
    legacy: bool = False
    stale: bool = True
    position: wire.Position | None = None
    target: wire.Position | None = None
    installed_at: float | None = None
    checked_at: float | None = None
    paused_at: float | None = None
    pages: int = 0
    records: int = 0
    bytes_received: int = 0
    installations: int = 0
    reconnects: int = 0
    rebuilds: int = 0
    sequence: int = 0


class _Interrupted(Exception):
    pass


class MonitorSession:
    """A reader owns a single worker and a separate network connection.

    Callbacks receive a status and its matching immutable view on the worker.
    They should post a notice and return promptly. Long-lived consumers should
    fetch the latest pair via snapshot() instead of enqueuing old views.
    """

    def __init__(
        self,
        connection,
        selection: wire.Selection,
        *,
        interval: float = wire.POLL_MS / 1000,
        timeout: float = wire.REQUEST_SECONDS,
        max_rebuilds: int = 2,
        on_update: Callable[[MonitorStatus, MonitorView | None], None] | None = None,
    ):
        if not math.isfinite(interval) or not 0 < interval < wire.IDLE_SECONDS:
            raise ValueError("invalid poll interval")
        if not math.isfinite(timeout) or not 0 < timeout <= wire.REQUEST_SECONDS:
            raise ValueError("invalid request timeout")
        if type(max_rebuilds) is not int or max_rebuilds < 0:
            raise ValueError("invalid rebuild limit")
        self._selection = selection.model_copy(deep=True)
        self._connection = connection
        self._interval = interval
        self._timeout = timeout
        self._max_rebuilds = max_rebuilds
        self._notify = on_update
        self._condition = threading.Condition()
        self._status = MonitorStatus()
        self._view = None
        self._thread = None
        self._active = None
        self._sleeper: tuple[asyncio.Event, bool] | None = None
        self._address = None
        self._stop = False
        self._paused = False
        self._epoch = self._reading = 0
        self._wanted = self._handled = 0

    def open(self) -> MonitorSession:
        with self._condition:
            if self._stop:
                raise RuntimeError("monitor closed")
            if self._thread is None:
                self._thread = threading.Thread(
                    target=self._worker, name="takler-monitor-client", daemon=True
                )
                self._thread.start()
        return self

    def __enter__(self):
        return self.open()

    def __exit__(self, *exc):
        self.close()

    @property
    def status(self) -> MonitorStatus:
        return self.snapshot()[0]

    @property
    def view(self) -> MonitorView | None:
        return self.snapshot()[1]

    def snapshot(self) -> tuple[MonitorStatus, MonitorView | None]:
        with self._condition:
            return self._status, self._view

    def _ensure_running(self):
        state = self._status
        if state.state == "denied":
            raise PermissionDeniedError("monitor access denied")
        if state.legacy:
            raise LegacyServer
        if state.state in _TERMINAL or self._stop:
            raise QueryResponseError(state.reason or "closed")

    def _wait(self, predicate, timeout):
        if timeout is not None and (not math.isfinite(timeout) or timeout < 0):
            raise ValueError("invalid monitor wait timeout")
        with self._condition:

            def satisfied():
                self._ensure_running()
                return self._view is not None and predicate()

            if not self._condition.wait_for(satisfied, timeout):
                raise TimeoutError("monitor wait timed out")
            return self._view

    def wait_ready(self, timeout: float | None = None) -> MonitorView:
        return self._wait(lambda: not self._status.stale, timeout)

    def wait_next(
        self, previous: MonitorView, timeout: float | None = None
    ) -> MonitorView:
        """Wait for a new installation, including a replacement service instance."""
        return self._wait(
            lambda: not self._status.stale and self._view is not previous, timeout
        )

    def wait_until(
        self, session_id: str, position: wire.Position, timeout: float | None = None
    ) -> MonitorView:
        """Wait for a confirmed lower bound in a specific service instance."""

        def covered():
            if self._view.session_id != session_id:
                raise QueryResponseError("session_changed")
            return (
                not self._status.stale
                and self._status.state == "current"
                and self._view.position.covers(position)
            )

        return self._wait(covered, timeout)

    def request_refresh(self) -> None:
        """Coalesce manual, post-command and automatic refresh requests."""
        with self._condition:
            self._ensure_running()
            self._wanted += 1
            self._wake(refresh=True)

    def refresh(self, timeout: float | None = None) -> MonitorView:
        """Wait for a check started after this request, even when unchanged."""
        with self._condition:
            self.request_refresh()
            ticket = self._wanted
        return self._wait(lambda: self._handled >= ticket, timeout)

    def _wake(self, *, refresh=False):
        # Called under the same lock that checks the ticket and arms the timer.
        if self._sleeper is not None:
            signal, polling = self._sleeper
            if polling or not refresh:
                self._sleeper = None
                self._runner.get_loop().call_soon_threadsafe(signal.set)

    def _delay(self, seconds: float | None, *, polling: bool):
        # A timed Condition can use sem_timedwait on CLOCK_REALTIME. A UTC
        # rollback would then postpone polls and reconnects for the full step.
        # The worker's event loop uses a monotonic deadline. A fresh event
        # ensures a late wake cannot shorten the next interval.
        if seconds == 0:
            return
        with self._condition:
            self._check()
            if polling and self._wanted != self._handled:
                return
            signal = asyncio.Event()
            self._sleeper = signal, polling
        try:
            self._runner.run(asyncio.wait_for(signal.wait(), timeout=seconds))
        except TimeoutError:
            pass
        finally:
            with self._condition:
                self._sleeper = None

    def _interrupt(self):
        self._epoch += 1
        self._wake()
        if self._active is not None:
            task = self._active
            task.get_loop().call_soon_threadsafe(task.cancel)
        self._condition.notify_all()

    def pause(self):
        """Release the server reader. A manual refresh while paused is one-shot."""
        with self._condition:
            self._ensure_running()
            if not self._paused:
                self._paused = True
                self._interrupt()

    def resume(self):
        with self._condition:
            self._ensure_running()
            if self._paused:
                self._paused = False
                self._interrupt()

    def close(self, timeout: float = 5.0) -> None:
        with self._condition:
            self._stop = True
            self._interrupt()
            self._view = None
            self._status = replace(
                self._status, state="closed", stale=True, position=None, target=None
            )
            thread = self._thread
        if thread is not None and thread is not threading.current_thread():
            thread.join(timeout)
            if thread.is_alive():
                raise TimeoutError("monitor close timed out")

    def _check(self):
        if self._stop or self._reading != self._epoch:
            raise _Interrupted

    def _publish(self, *, view=_KEEP, **fields):
        with self._condition:
            if fields.get("state") in _TERMINAL:
                if self._stop:
                    return
            else:
                self._check()
            if view is not _KEEP:
                self._view = view
                fields["position"] = view.position if view is not None else None
                if view is None:
                    fields.update(
                        target=None,
                        installed_at=None,
                        checked_at=None,
                        pages=0,
                        records=0,
                        bytes_received=0,
                    )
            status = replace(self._status, **fields, sequence=self._status.sequence + 1)
            self._status = status
            current = self._view
            self._condition.notify_all()
        if self._notify:
            try:
                self._notify(status, current)
            except Exception:
                self._notify = None
                raise

    async def _request(self, document):
        with self._condition:
            self._check()
            self._active = asyncio.current_task()
        try:
            async with asyncio.timeout(self._timeout):
                return await self._connection.request(document, self._timeout)
        finally:
            with self._condition:
                self._active = None

    def _call(self, document):
        # Every operation is idempotent for its address and request/batch ID.
        # Retry exactly the same page, chunk or proof. No command uses this path.
        delay = 0.1
        while True:
            try:
                response = self._runner.run(self._request(document))
                if isinstance(response, wire.Error):
                    raise QueryResponseError(response.code)
                self._check()
                return response
            except asyncio.CancelledError:
                raise _Interrupted from None
            except (TransportError, TimeoutError):
                self._publish(
                    state="disconnected",
                    stale=True,
                    reason="transport_error",
                    reconnects=self._status.reconnects + 1,
                )
                self._runner.run(self._connection.close())
                self._delay(delay, polling=False)
                delay = min(delay * 2, 5)

    def _progress(self, pages, records, size):
        self._publish(pages=pages, records=records, bytes_received=size)

    def _sync(self):
        previous = None
        if self._address is None:
            supported = self._call(wire.Capabilities(version=1, op="capabilities"))
            if not isinstance(supported, wire.Supported):
                raise ServerResponseError("monitor probe mismatch")
            request = wire.Open(
                version=1,
                op="open",
                selection=self._selection,
                request_id=secrets.token_urlsafe(24),
            )
        else:
            previous = self._view
            request = wire.Poll(**self._address, op="poll", position=previous.position)
        header = self._call(request)
        if isinstance(header, wire.Unchanged) and previous is not None:
            if (
                header.address() != self._address
                or header.position != previous.position
            ):
                raise ServerResponseError("monitor watermark mismatch")
        else:
            if (
                not isinstance(header, wire.Batch)
                or header.selection_hash != self._selection.digest()
            ):
                raise ServerResponseError("monitor batch mismatch")
            if self._address is None:
                self._address = header.address()
            self._publish(
                state="receiving",
                target=header.target,
                pages=0,
                records=0,
                bytes_received=0,
            )
            view, ack = receive_batch(
                header, self._selection, self._call, previous, progress=self._progress
            )
            self._publish(
                view=view,
                state="confirming",
                stale=False,
                reason=None,
                installed_at=time.monotonic(),
                installations=self._status.installations + 1,
            )
            result = self._call(ack)
            if (
                not isinstance(result, wire.Acked)
                or result.batch_address() != ack.batch_address()
                or result.position != view.position
            ):
                raise ServerResponseError("monitor acknowledgement mismatch")
        self._publish(
            state="current",
            reason=None,
            stale=False,
            checked_at=time.monotonic(),
            paused_at=None,
        )
        return previous is None

    async def _release(self):
        address, self._address = self._address, None
        if address:
            try:
                async with asyncio.timeout(min(2, self._timeout)):
                    await self._connection.request(
                        wire.Close(**address, op="close"), min(2, self._timeout)
                    )
            except (Exception, asyncio.CancelledError):
                # Disconnected or revoked readers also expire at the server.
                pass
        await self._connection.close()

    def _loop(self):
        failures = 0
        delay = 0.0
        while not self._stop:
            with self._condition:
                self._reading = self._epoch
                paused = self._paused
            try:
                if paused:
                    if self._address:
                        self._runner.run(self._release())
                    if self._status.state != "paused":
                        self._publish(
                            state="paused", stale=True, paused_at=time.monotonic()
                        )
                elif self._status.state == "paused":
                    self._publish(state="opening", stale=True)
                    delay = 0
                self._delay(None if paused else delay, polling=True)
                with self._condition:
                    self._check()
                    ticket = self._wanted
                try:
                    started = time.monotonic()
                    opened = self._sync()
                except QueryResponseError as exc:
                    if exc.code not in _RESET or failures >= self._max_rebuilds:
                        raise
                    failures += 1
                    self._publish(
                        state="rebuilding",
                        reason=exc.code,
                        stale=True,
                        view=None if exc.code == "session_changed" else _KEEP,
                        rebuilds=self._status.rebuilds + 1,
                    )
                    self._runner.run(self._release())
                    delay = 0.1 * 2 ** min(failures - 1, 4)
                    continue
                if not opened:
                    failures = 0
                with self._condition:
                    self._check()
                    self._handled = ticket
                    self._condition.notify_all()
                # Drain changes collected during initial transfer immediately.
                delay = (
                    0 if opened else max(0, started + self._interval - time.monotonic())
                )
            except _Interrupted:
                if self._stop:
                    return
                self._runner.run(self._release())
                delay = 0

    def _worker(self):
        with asyncio.Runner() as runner:
            self._runner = runner
            try:
                self._loop()
            except LegacyServer:
                self._fail("unsupported", "unsupported_capability", legacy=True)
            except PermissionDeniedError:
                self._fail("denied", "permission_denied")
            except QueryResponseError as exc:
                self._fail(
                    "denied"
                    if exc.code == "permission_denied"
                    else "unsupported"
                    if exc.code.startswith("unsupported_")
                    else "failed",
                    exc.code,
                )
            except ServerResponseError:
                self._fail("failed", "invalid_response")
            except Exception:
                self._fail("failed", "reader_error")
            finally:
                runner.run(self._release())

    def _fail(self, state, reason, legacy=False):
        self._publish(
            state=state,
            reason=reason,
            legacy=legacy,
            stale=True,
            view=None
            if state in ("denied", "unsupported")
            or reason in ("scope_missing", "session_changed", "selection_changed")
            else _KEEP,
        )
