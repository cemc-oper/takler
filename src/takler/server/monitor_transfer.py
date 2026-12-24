"""One bounded, replayable delivery per reader."""

from __future__ import annotations

import asyncio
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass, field
from functools import partial
import hmac
from threading import Event, Lock

from takler.protocol import monitor_v1 as wire
from takler.serialization.version import StateVersion
from takler.server import monitor_codec
from takler.server.full_snapshot import _ShellRows
from takler.server.monitor_changes import Pending
from takler.server.monitor_codec import BuildFailure, Encoded
from takler.server.monitor_facts import Evidence

MAX_RETAINED_BYTES = 1536 * 1024 * 1024
MAX_BUILDERS = 2
MAX_QUEUED = 2
MAX_PINS = 4


class Budget:
    """Charge each pin and encoding once, with independent per-reader overhead."""

    def __init__(self):
        self.limit = MAX_RETAINED_BYTES
        self.lock = Lock()
        self._pins = {}
        # Use a distinct token for each output, independent of which transfer
        # finishes first. Keeping the token must not keep the builder alive.
        self._bytes: dict[int, tuple[int, object, int]] = {}
        self.pending = 0

    def _total(self):
        pins = {}
        for version, evidence in self._pins.values():
            pins.update((version, evidence))
        outputs = {}
        total = sum(pins.values()) + self.pending
        for overhead, token, size in self._bytes.values():
            total += overhead
            outputs[token] = size
        return total + sum(outputs.values())

    @property
    def retained(self):
        with self.lock:
            return self._total()

    def pin(self, transfer):
        version, evidence = transfer.version, transfer.evidence
        with self.lock:
            if len(self._pins) >= MAX_PINS:
                raise BuildFailure("resource_exhausted")
            self._pins[id(transfer)] = (
                (id(version), version.retained_bytes),
                (id(evidence), evidence.size),
            )
            self._bytes[id(transfer)] = transfer.overhead, object(), 0
            if self._total() > self.limit:
                del self._pins[id(transfer)]
                del self._bytes[id(transfer)]
                raise BuildFailure("resource_exhausted")

    def grow(self, transfer, amount):
        with self.lock:
            key = id(transfer)
            if key not in self._bytes or transfer.cancelled.is_set():
                raise BuildFailure("cancelled")
            overhead, token, previous = self._bytes[key]
            if self._total() - previous + amount > self.limit:
                raise BuildFailure("resource_exhausted")
            self._bytes[key] = overhead, token, amount

    def share(self, transfer, source):
        """Join a completed output. Neither reader can grow it after this point."""
        with self.lock:
            _, token, size = self._bytes[id(source)]
            self._bytes[id(transfer)] = transfer.overhead, token, size

    def set_pending(self, size):
        with self.lock:
            if size > self.pending and self._total() - self.pending + size > self.limit:
                raise BuildFailure("resource_exhausted")
            self.pending = size

    def release(self, transfer):
        with self.lock:
            self._pins.pop(id(transfer), None)
            self._bytes.pop(id(transfer), None)


@dataclass(slots=True, eq=False)
class Transfer:
    header: wire.Batch
    version: StateVersion = field(repr=False)
    evidence: Evidence = field(repr=False)
    budget: Budget
    started: float
    delta: Pending | None = None
    data: Encoded | None = field(default=None, repr=False)
    worker: asyncio.Task | None = None
    running: bool = False
    cancelled: Event = field(default_factory=Event)
    delivered: int = 0
    waiting: str | None = None
    blobs: dict[str, tuple[int, int]] = field(default_factory=dict)
    reserved: int = 0
    reused_from: str | None = field(default=None, repr=False)
    shell_rows: _ShellRows | None = field(default=None, repr=False)

    def __post_init__(self):
        self.budget.pin(self)

    @property
    def overhead(self):
        return wire.MAX_PAGE_BYTES + (self.delta.size if self.delta else 0)

    def reserve(self, total):
        if total > self.reserved:
            size = min(wire.MAX_BATCH_BYTES, ((total - 1) // 65536 + 1) * 65536)
            self.budget.grow(self, size)
            self.reserved = size

    def reuse(self, source):
        # Wide rows carry a random blob ID. Do not expose the same ID on
        # separate transfers. Cursors for inline pages are always bound anew.
        data = source.data
        if data is None or any(page.blob is not None for page in data.pages):
            return False
        self.budget.share(self, source)
        self.reserved = source.reserved
        self.reused_from = source.header.batch_id
        self.data = data
        return True

    def release(self):
        self.cancelled.set()
        self.data = None
        self.blobs.clear()
        if self.worker is None or self.worker.done():
            self.budget.release(self)
        elif not self.running:
            self.worker.cancel()

    def cursor(self, key: bytes, index: int):
        if index == 0:
            return self.header.cursor
        scope = f"{self.header.monitor_id}.{self.header.batch_id}.{index}"
        return f"{index}." + hmac.digest(key, scope.encode(), "sha256").hex()

    def index(self, key, cursor):
        if cursor == self.header.cursor:
            return 0
        prefix = cursor.partition(".")[0]
        if prefix.isdecimal() and len(prefix) <= 10:
            index = int(prefix)
            if 0 < index <= self.delivered and hmac.compare_digest(
                cursor, self.cursor(key, index)
            ):
                return index
        raise BuildFailure("conflict")

    def page(self, key, index):
        if index == self.delivered and self.waiting is not None:
            raise BuildFailure("conflict")
        page = self.data.page(self.header, index, self.cursor(key, index + 1))
        if index == self.delivered:
            self.delivered += 1
            if page.blob:
                self.waiting = page.blob.blob_id
                self.blobs[self.waiting] = index, 0
        return page

    def chunk(self, request):
        previous = self.blobs.get(request.blob_id)
        if previous is None or request.offset > previous[1]:
            raise BuildFailure("conflict")
        index, expected = previous
        part = self.data.chunk(self.header, index, request.offset)
        if request.offset == expected:
            end = min(expected + wire.MAX_CHUNK_BYTES, part.blob.size)
            self.blobs[request.blob_id] = index, end
            if end == part.blob.size:
                self.waiting = None
        return part

    def accepts(self, ack):
        return (
            self.header.batch_id == ack.batch_id
            and self.header.target == ack.position
            and self.data is not None
            and self.delivered == len(self.data.pages)
            and self.waiting is None
            and self.data.proof == ack.proof
        )


class Builders:
    """Bound both executor submissions and waiters. Drain cancelled pins."""

    def __init__(self):
        self.slots = asyncio.Semaphore(MAX_BUILDERS)
        self.jobs = set()
        self.pool = None
        self.retiring = False

    async def _encode(self, transfer, selection, source, worker):
        if source is not None:
            # Sharing never consumes the second executor slot. If the original
            # reader leaves or fails, the other reader can build independently.
            if worker is not None:
                try:
                    await asyncio.shield(worker)
                except asyncio.CancelledError:
                    if asyncio.current_task().cancelling():
                        raise
            if transfer.cancelled.is_set():
                return "cancelled"
            if transfer.reuse(source):
                return None
        async with self.slots:
            if transfer.cancelled.is_set():
                return "cancelled"
            transfer.running = True
            if self.pool is None:
                self.pool = ThreadPoolExecutor(
                    max_workers=MAX_BUILDERS, thread_name_prefix="takler-monitor"
                )
            work = partial(
                monitor_codec.build,
                transfer,
                selection,
                cancelled=transfer.cancelled,
                reserve=transfer.reserve,
            )
            try:
                result = await asyncio.get_running_loop().run_in_executor(
                    self.pool, work
                )
                if transfer.cancelled.is_set():
                    return "cancelled"
                transfer.data = result
                return None
            except BuildFailure as exc:
                return str(exc)
            except Exception:
                return "internal_error"
            finally:
                transfer.running = False

    def _done(self, transfer, task):
        self.jobs.discard(task)
        transfer.worker = None
        if transfer.cancelled.is_set():
            transfer.budget.release(transfer)
        if self.retiring and not self.jobs:
            self.close()

    async def prepare(self, transfer, selection, source=None):
        if transfer.data is not None:
            return None
        if transfer.worker is None:
            if len(self.jobs) >= MAX_BUILDERS + MAX_QUEUED:
                return "resource_exhausted"
            self.retiring = False
            task = transfer.worker = asyncio.create_task(
                # Wait for the existing task only. A retry on the source must
                # not introduce a cycle with this task.
                self._encode(
                    transfer, selection, source, source.worker if source else None
                )
            )
            self.jobs.add(task)
            task.add_done_callback(partial(self._done, transfer))
        try:
            return await asyncio.shield(transfer.worker)
        except asyncio.CancelledError:
            if not asyncio.current_task().cancelling() and transfer.cancelled.is_set():
                return "cancelled"
            raise

    def close(self):
        self.retiring = True
        if not self.jobs and self.pool is not None:
            self.pool.shutdown(wait=False, cancel_futures=True)
            self.pool = None
