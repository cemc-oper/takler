"""Foreground lifetime and private credentials for the empty service."""

from contextlib import contextmanager
import os
from pathlib import Path
import signal
from tempfile import TemporaryDirectory
from threading import Event, current_thread, main_thread


@contextmanager
def _shutdown(stop):
    if stop is not None:
        yield stop
        return
    if current_thread() is not main_thread():
        raise RuntimeError("provide a stop event when serving outside the main thread")
    stop = Event()
    handlers = {}
    try:
        for signum in (signal.SIGINT, signal.SIGTERM):
            handlers[signum] = signal.signal(signum, lambda *_: stop.set())
        yield stop
    finally:
        for signum, handler in handlers.items():
            signal.signal(signum, handler)


def foreground(server, stop=None):
    """Expose only the path of an owner-only credential. Drain outstanding work on stop."""
    with _shutdown(stop) as stop, TemporaryDirectory(prefix="takler-") as directory:
        if server.address is None:
            server.listen()
        file = Path(directory) / "token"
        fd = os.open(file, os.O_WRONLY | os.O_EXCL | os.O_CREAT, 0o600)
        with os.fdopen(fd, "w", encoding="ascii") as stream:
            stream.write(server.token + "\n")
        print(f"Takler listening at {server.address}", flush=True)
        print(f"Management token file {file}", flush=True)
        stop.wait()
        server.halt()
        while (status := server.status())["inflight"]:
            server._wait(status["epoch"], 250)
        server.close()
