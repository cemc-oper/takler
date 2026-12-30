"""In-process service lifetime and convenience entry points."""

from __future__ import annotations

import asyncio
from collections.abc import Iterable
from contextlib import contextmanager
from contextvars import copy_context
import json
import math
from pathlib import Path
import secrets
import sys
from tempfile import TemporaryDirectory
from threading import RLock
from time import monotonic, sleep

from takler._native.binding import load_core
from takler._native.capabilities import supports_embedded

from .client import Client, Handle, RunResult, _batch, _seconds
from .definition import Flow, binding, encode
from .executor import Workers
from .recovery import Recovery, _UNSET, terminal
from .shell import Shell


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
        shell_workers: int = 2,
        job_root: Path | str | None = None,
        journal: Path | str | None = None,
        recover: bool = False,
        checkpoint_bytes: int | None = None,
        expected_journal: dict | None = None,
    ):
        if type(workers) is not int or not 0 <= workers <= 64:
            raise ValueError("workers must be an integer between 0 and 64")
        if token is None and listen is not None:
            token = secrets.token_hex(32)
        self._token = token
        self._token_file = None
        if type(shell_workers) is not int or not 0 <= shell_workers <= 64:
            raise ValueError("shell_workers must be an integer between 0 and 64")
        self._job_root = None if job_root is None else Path(job_root)
        self._temporary = None
        self._shell_running = False
        self._journal = Path(journal) if journal is not None else None
        if checkpoint_bytes is not None:
            if journal is None:
                raise ValueError("checkpoint_bytes requires a journal")
            if (
                type(checkpoint_bytes) is not int
                or not 4096 <= checkpoint_bytes <= 256 * 1024**2
            ):
                raise ValueError(
                    "checkpoint_bytes must be an integer from 4096 to 268435456"
                )
        expected = None
        if expected_journal is not None:
            if not recover or journal is None:
                raise ValueError("expected_journal requires recovery from a journal")
            if not isinstance(expected_journal, dict):
                raise TypeError("expected a journal status")
            expected = tuple(
                expected_journal.get(k) for k in ("instance", "generation", "position")
            )
            if (
                not isinstance(expected[0], str)
                or len(expected[0]) != 64
                or not all(type(n) is int and 0 <= n < 2**64 for n in expected[1:])
            ):
                raise ValueError(
                    "expected a journal status with instance, generation and position"
                )
        self._host = _binding()(
            workers,
            listen,
            token,
            shell_workers,
            self._journal,
            recover,
            checkpoint_bytes,
            expected,
        )
        self._workers = Workers(self._host, workers)
        self._pinned = set()
        self._temporary_tasks = False
        self._lock = RLock()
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

    def _require_open(self):
        if self._closed:
            raise RuntimeError("service is closed")

    def __enter__(self):
        self._require_open()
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
            self._require_open()
            if token is None:
                token = secrets.token_hex(32)
            self._host.listen(address, token)
            self._token = token
        return self.address

    def rotate_token(self) -> str:
        """Replace the management key and revoke all public reader leases.

        The listener address and the authority of individual jobs stay unchanged.
        """
        from .bootstrap import publish_token

        with self._lock:
            self._require_open()
            token = secrets.token_hex(32)
            self._host.rotate_token(token)
            self._token = token
            if self._token_file is not None:
                publish_token(self._token_file, token)
            return token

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
        """Install trusted local callbacks or shell templates under versioned names."""
        with self._lock:
            self._require_open()
            for target in tasks:
                impl = (
                    target._binding() if isinstance(target, Shell) else binding(target)
                )
                self._register(impl)
                if impl.ephemeral:
                    self._pinned.add((impl.ref.type_id, impl.ref.version))

    def _register(self, impl):
        template = impl.target
        if not isinstance(template, Shell):
            self._workers.register(impl)
            return
        with self._lock:
            if not self._shell_running:
                if self.address is None:
                    self.listen()
                if self._job_root is None and self._journal is not None:
                    directory = self._journal / "jobs"
                    directory.mkdir(mode=0o700, exist_ok=True)
                    self._job_root = directory
                if self._job_root is None:
                    self._temporary = TemporaryDirectory(prefix="takler-jobs-")
                    self._job_root = Path(self._temporary.name)
                self._host.configure_shell(self._job_root, sys.executable)
                self._shell_running = True
            data = encode(
                dict(
                    script=template.script,
                    job_cmd=template.job_cmd,
                    environment=dict(template.environment),
                    timeout_ms=math.ceil(template.timeout * 1000),
                )
            )
            self._host.register_shell(
                impl.ref.type_id, impl.ref.version, impl.ephemeral, data
            )

    def _request(self, command):
        return json.loads(self._host.request(encode(command)))

    def _wait(self, epoch, timeout_ms):
        self._host.wait(epoch, timeout_ms)

    def load(self, flow: Flow, *, replace: Handle | None = None) -> Handle:
        with self._loading((flow,)):
            handle = self._load(flow._document(local=True), replace)
            if replace is not None:
                self.prune_tasks()
            return handle

    def load_many(self, flows: Iterable[Flow]) -> tuple[Handle, ...]:
        """Install local implementations and load the whole group without starting it."""
        group = _batch(flows, Flow)
        with self._loading(group):
            return self._load_many(group, local=True)

    @contextmanager
    def _loading(self, flows):
        # Serialize the local registration, load and cleanup sequence. The
        # native writer checks its current definitions, including remote edits.
        with self._lock:
            self._require_open()
            bindings = {}
            for flow in flows:
                for key, impl in flow._bindings.items():
                    if bindings.setdefault(key, impl).target is not impl.target:
                        raise ValueError(f"conflicting implementation for {key}")
            try:
                for impl in bindings.values():
                    self._register(impl)
                    self._temporary_tasks |= impl.ephemeral
                yield
            except BaseException as exc:
                try:
                    self.prune_tasks()
                except RuntimeError as error:
                    exc.add_note(
                        f"task registry cleanup failed ({type(error).__name__})"
                    )
                raise

    def prune_tasks(self) -> int:
        """Release implicit local callbacks and templates after remote replacement.

        Local replacement and failed loads do this automatically. Implementations
        with explicit type IDs or explicit registration stay installed.
        """
        with self._lock:
            if not self._temporary_tasks or self._closed:
                return 0
            return self._workers.prune(list(self._pinned))

    def reconcile(
        self,
        handle: Handle,
        pending: dict,
        *,
        evidence: str,
        result=_UNSET,
        abort: str | None = None,
    ):
        """Resolve one uncertain attempt from independent evidence, without resubmitting it."""
        self._command(
            "reconcile",
            run=handle.document(),
            attempt=pending["attempt"],
            attempt_id=pending["attempt_id"],
            evidence=evidence,
            outcome=terminal(result, abort),
        )

    @property
    def recovery(self) -> Recovery:
        """Access recovery operations as the local owner."""
        return Recovery(self)

    def finish_recovery(self, *, confirmation: str | None = None) -> dict:
        """Release a confirmed review or verify an empty one now. Restart separately."""
        return self._command("finish_recovery", confirmation=confirmation)

    def checkpoint(self, *, wait: bool = True, timeout: float | None = None) -> dict:
        """Start or join one private save. Return the cut's generation and log position.

        A timeout ends only this wait. Check the journal status before retrying.
        """
        if type(wait) is not bool or (not wait and timeout is not None):
            raise ValueError("a checkpoint timeout requires wait=True")
        if timeout is not None:
            _seconds(timeout)
        pending = self._command("checkpoint")
        if wait:
            self.wait_checkpoint(pending["generation"], timeout=timeout)
        return pending

    def wait_checkpoint(self, generation: int, *, timeout: float | None = None) -> dict:
        """Wait for a generation of this owner's journal, including a joined save."""
        if type(generation) is not int or generation < 1:
            raise ValueError("expected a positive checkpoint generation")
        deadline = None if timeout is None else monotonic() + _seconds(timeout)
        while True:
            journal = self.status().get("journal")
            if journal is None:
                raise RuntimeError("checkpoint requires a durable owner")
            if journal["generation"] >= generation:
                return journal
            pending = journal["pending"]
            if pending is None or pending["generation"] < generation:
                raise ValueError("unknown checkpoint generation")
            if deadline is not None and monotonic() >= deadline:
                raise TimeoutError(f"checkpoint {generation} is still pending")
            sleep(
                0.01 if deadline is None else min(0.01, max(0, deadline - monotonic()))
            )

    def park(self):
        """Close a halted durable owner with unresolved jobs but no live executors."""
        self._shutdown(park=True)

    def close(self):
        """Close an idle service. An outstanding attempt leaves it available."""
        self._shutdown(park=False)

    def _shutdown(self, *, park):
        with self._lock:
            if self._closed:
                return
            self._host.close(park=park)
            self._closed = True
            self._pinned.clear()
        # A worker can still be releasing a callback result after reporting
        # completion. Its finalizers may need the host lock to finish.
        self._workers.join()
        if self._temporary is not None:
            self._temporary.cleanup()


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
    # The thread may already have begun a run. Keep its receipt independent
    # of cancelled tasks, including during event loop shutdown.
    startup = asyncio.get_running_loop().run_in_executor(
        None, copy_context().run, _start, flow, workers
    )
    try:
        active = await asyncio.shield(startup)
        result = await active.wait_async(timeout)
    except asyncio.CancelledError as exc:
        # A second cancellation must not discard the eventual run handle.
        while not startup.done():
            try:
                await asyncio.shield(startup)
            except asyncio.CancelledError:
                continue
        exc.run = startup.result()
        raise
    if result.done:
        await asyncio.to_thread(active.client.close)
    return result
