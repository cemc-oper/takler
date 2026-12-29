"""In-process service lifetime and convenience entry points."""

from __future__ import annotations

import asyncio
import json
import secrets
from threading import Lock

from takler._native.binding import load_core
from takler._native.capabilities import supports_embedded

from .client import Client, Handle, RunResult, _seconds
from .definition import Flow, binding, encode
from .executor import Workers


def _binding():
    try:
        native = load_core()
    except ImportError as exc:
        raise RuntimeError("install takler[server] to run an embedded service") from exc
    if not supports_embedded(native):
        raise RuntimeError("install matching takler[server] with EMBEDDED_API=1")
    return native.EmbeddedServer


class Server(Client):
    """A Rust service with optional loopback access and bounded Python workers."""

    def __init__(
        self,
        *,
        workers: int = 4,
        listen: str | None = None,
        token: str | None = None,
    ):
        if type(workers) is not int or not 0 <= workers <= 64:
            raise ValueError("workers must be an integer between 0 and 64")
        if token is None and listen is not None:
            token = secrets.token_hex(32)
        self._token = token
        self._host = _binding()(workers, listen, token)
        self._workers = Workers(self._host, workers)
        self._lock = Lock()
        self._closed = False
        try:
            self._workers.start()
        except BaseException:
            self.close()
            raise

    @property
    def address(self) -> str | None:
        return self._host.address

    @property
    def token(self) -> str | None:
        """The management secret. Keep it separate from all job environments."""
        return self._token

    def __enter__(self):
        if self._closed:
            raise RuntimeError("service is closed")
        return self

    def __exit__(self, *exc):
        self.close()

    async def __aenter__(self):
        return self.__enter__()

    async def __aexit__(self, *exc):
        await asyncio.to_thread(self.close)

    def listen(self, address: str = "127.0.0.1:0", *, token: str | None = None):
        """Open the native loopback listener on this service."""
        with self._lock:
            if token is None:
                token = secrets.token_hex(32)
            self._host.listen(address, token)
            self._token = token
        return self.address

    def connect(self):
        """Create a management client using the same network endpoint as other callers."""
        from .remote import connect

        if self.address is None:
            raise RuntimeError("service is not listening")
        return connect(self.address, token=self.token)

    def serve(self, *, stop=None):
        """Listen in the foreground until SIGINT, SIGTERM or a supplied event."""
        from .bootstrap import foreground

        foreground(self, stop)

    def register(self, *tasks):
        """Install trusted local functions or classes under their declared identities."""
        for target in tasks:
            self._workers.register(binding(target))

    def _request(self, command):
        return json.loads(self._host.request(encode(command)))

    def _wait(self, epoch, timeout_ms):
        self._host.wait(epoch, timeout_ms)

    def load(self, flow: Flow, *, replace: Handle | None = None) -> Handle:
        for impl in flow._bindings.values():
            self._workers.register(impl)
        return self._load(flow._document(local=True), replace)

    def close(self):
        """Close an idle service. An outstanding attempt leaves it available."""
        with self._lock:
            if not self._closed:
                self._host.close()
                self._workers.join()
                self._closed = True


def _start(flow, workers):
    server = Server(workers=workers)
    try:
        return server.begin(server.load(flow))
    except BaseException:
        server.close()
        raise


def run(flow: Flow, *, workers: int = 4, timeout: float | None = None) -> RunResult:
    """Run one local workflow to completion. A timeout exception carries its live run."""
    if timeout is not None:
        _seconds(timeout)
    active = _start(flow, workers)
    try:
        result = active.wait(timeout)
    except KeyboardInterrupt as exc:
        exc.run = active
        raise
    if result.done:
        active.client.close()
    return result


async def run_async(
    flow: Flow, *, workers: int = 4, timeout: float | None = None
) -> RunResult:
    """Asynchronous run. Cancelling the waiter preserves access via exc.run."""
    if timeout is not None:
        _seconds(timeout)
    startup = asyncio.create_task(asyncio.to_thread(_start, flow, workers))
    try:
        active = await asyncio.shield(startup)
        result = await active.wait_async(timeout)
    except asyncio.CancelledError as exc:
        exc.run = await startup
        raise
    if result.done:
        await asyncio.to_thread(active.client.close)
    return result
