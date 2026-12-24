"""Shared entry point for authenticated monitor requests."""

from __future__ import annotations

import asyncio
import hmac
import secrets
import time
from dataclasses import dataclass, field

from takler.protocol import monitor_v1 as wire
from takler.protocol.monitor_v1 import decode, encode, failure
from takler.protocol.wire import WireError
from takler.serialization.version import StateVersion, VersionUnavailable
from takler.server.audit import (
    AuditRecord,
    EVENT_MONITOR,
    OUTCOME_ERROR,
    OUTCOME_SUCCESS,
    audit_timestamp,
    audit_peer,
)
from takler.server.auth import (
    QUERY_METHOD_PREFIX,
    get_call_credentials,
    sanitize_echoed_value,
)
from takler.server.monitor_facts import REASONS, Observations
from takler.server.monitor_transfer import Budget, Builders, Transfer
from takler.server.monitor_codec import BuildFailure
from takler.server.monitor_changes import (
    MAX_TOTAL_PENDING_BYTES,
    Pending,
    PendingOverflow,
)


MAX_READERS = 4
MAX_PER_OWNER = 2


@dataclass(frozen=True, slots=True)
class Retired:
    owner: str
    selection_hash: str
    request_id: str
    reason: str


@dataclass(slots=True)
class Reader:
    owner: str = field(repr=False)
    request_id: str
    selection: wire.Selection
    latest: wire.Position
    current: Transfer | None
    active: float
    pending: Pending = field(default_factory=Pending)
    installed: wire.Position | None = None
    failure: str | None = None
    last_ack: wire.Ack | None = None

    def invalidate(self, reason):
        self.failure = reason
        if self.current is not None:
            self.current.release()
        self.current = None
        self.pending.clear()

    def advance(self):
        self.installed = self.current.header.target
        self.current.release()
        self.current = None


class MonitorService:
    """All registrations and publications run on the scheduler's single writer."""

    def __init__(self, query):
        self.query = query
        self.readers: dict[str, Reader] = {}
        self.requests: dict[tuple[str, str], str] = {}
        self.observations = Observations()
        self.budget = Budget()
        self.builders = Builders()
        self.retired: dict[str, Retired] = {}
        self.clock = time.monotonic
        self._timer: asyncio.TimerHandle | None = None
        self.published: StateVersion | None = None

    @property
    def store(self):
        return self.query.scheduler.version_store

    def _schedule(self):
        if self._timer is not None or not self.readers:
            return
        try:
            loop = asyncio.get_running_loop()
        except RuntimeError:
            # Synchronous embedders also run expiry at every entry point.
            return
        due = min(reader.active + wire.IDLE_SECONDS for reader in self.readers.values())
        for reader in self.readers.values():
            if reader.current is not None:
                due = min(due, reader.current.started + wire.BATCH_SECONDS)
        self._timer = loop.call_later(max(0, due - self.clock()), self._timeout)

    def _timeout(self):
        self._timer = None
        self.expire()

    def expire(self):
        now = self.clock()
        for key, reader in tuple(self.readers.items()):
            if reader.failure:
                self.discard(key, reader.failure)
            elif (
                reader.current is not None
                and now >= reader.current.started + wire.BATCH_SECONDS
            ):
                self.discard(key, "batch_expired")
            elif now >= reader.active + wire.IDLE_SECONDS:
                self.discard(key, "expired")
        self._schedule()

    def _account(self, exclude=None):
        self.budget.set_pending(
            sum(r.pending.size for r in self.readers.values() if r is not exclude)
        )

    def _position(self, version):
        return wire.Position(
            tree=version.state_version, observation=self.observations.sequence
        )

    def record(self, path, reason, completion=None, identity=None):
        if not self.query._closed:
            current = self.store.current
            if identity is None and current is not None and path in current.index:
                node = current.node(path)
                identity = (node.identity, *node.public_identity)
            self.observations.note(path, reason, completion, identity)
            if (
                not self.query.scheduler._writing
                and not self.query.scheduler.core_backend.tree.core.pending()
            ):
                self.finish()

    def finish(self):
        """A capacity or executor fact can change without a tree transaction."""
        if not self.observations.staged or not self.store.ready:
            return
        version = self.store.current
        if (
            self.store.transaction_open()
            or version.state_version != self.query.scheduler.query_changes.revision
        ):
            return
        hints = self.observations.commit(version)
        if hints and self.readers:
            position = self._position(version)
            for reader in self.readers.values():
                if not reader.failure:
                    self._collect(reader, version, version, hints, position)

    def open(self, request: wire.Open) -> wire.Batch | wire.Error:
        """Reserve V and subscribe to its successor without yielding to a write."""
        if self.query._closed:
            return wire.failure("stopped")
        self.expire()
        owner = self.query._owner()
        if (
            self.store.redacted_parameters
            != self.query.scheduler.query_redacted_parameters
        ):
            return wire.failure("permission_denied")
        key = owner, request.request_id
        if key in self.requests:
            reader = self.readers[self.requests[key]]
            if reader.failure:
                return wire.failure(reader.failure)
            if (
                reader.selection != request.selection
                or reader.current is None
                or reader.current.header.source is not None
            ):
                return wire.failure("conflict")
            reader.active = self.clock()
            return reader.current.header
        for dead in self.retired.values():
            if (dead.owner, dead.request_id) == key:
                return wire.failure(dead.reason)
        if (
            len(self.readers) >= MAX_READERS
            or sum(r.owner == owner for r in self.readers.values()) >= MAX_PER_OWNER
        ):
            return wire.failure("resource_exhausted")
        try:
            version = self.store.pin_query()
        except VersionUnavailable:
            return wire.failure("not_ready")
        if version.state_version != self.query.scheduler.query_changes.revision:
            return wire.failure("history_lost")
        self.finish()
        selection = request.selection.model_copy(deep=True)
        if selection.scope_path not in version.index:
            return wire.failure("scope_missing")
        session = secrets.token_urlsafe(24)
        header = wire.Batch(
            version=1,
            op="batch",
            session_id=self.query.session_id,
            monitor_id=session,
            selection_hash=selection.digest(),
            batch_id=secrets.token_urlsafe(24),
            cursor=secrets.token_urlsafe(24),
            source=None,
            target=self._position(version),
            as_of=version.as_of.replace("+00:00", "Z"),
        )
        now = self.clock()
        try:
            transfer = Transfer(
                header, version, self.observations.current, self.budget, now
            )
        except BuildFailure as exc:
            return wire.failure(str(exc))
        self.readers[session] = Reader(
            owner,
            request.request_id,
            selection,
            header.target,
            transfer,
            now,
        )
        self.requests[key] = session
        self.published = version
        self.store.on_publish = self.publish
        self._schedule()
        return header

    def find(self, request: wire.Identity) -> Reader | wire.Error:
        if self.query._closed:
            return wire.failure("stopped")
        if request.session_id != self.query.session_id:
            return wire.failure("session_changed")
        self.expire()
        reader = self.readers.get(request.monitor_id)
        if reader is None:
            dead = self.retired.get(request.monitor_id)
            if dead is None:
                return wire.failure("expired")
            if not hmac.compare_digest(dead.owner, self.query._owner()):
                return wire.failure("permission_denied")
            if dead.selection_hash != request.selection_hash:
                return wire.failure("selection_changed")
            return wire.failure(dead.reason)
        if not hmac.compare_digest(reader.owner, self.query._owner()):
            return wire.failure("permission_denied")
        if reader.selection.digest() != request.selection_hash:
            return wire.failure("selection_changed")
        if reader.failure:
            return wire.failure(reader.failure)
        reader.active = self.clock()
        return reader

    def publish(self, version, hints):
        """Never publish a proposed root, or the old root under a new number."""
        previous, self.published = self.published, version
        if version is not None and (facts := self.observations.commit(version)):
            hints = {**facts, **hints}
        for reader in self.readers.values():
            if reader.failure:
                continue
            if (
                version is None
                or previous is None
                or previous.state_version != reader.latest.tree
                or version.state_version != self.query.scheduler.query_changes.revision
                or version.state_version <= reader.latest.tree
            ):
                reader.invalidate("history_lost")
                continue
            if reader.selection.scope_path not in version.index:
                reader.invalidate("scope_missing")
                continue
            self._collect(reader, previous, version, hints)

    def _collect(self, reader, previous, version, hints, position=None):
        available = MAX_TOTAL_PENDING_BYTES - sum(
            r.pending.size for r in self.readers.values() if r is not reader
        )
        try:
            reader.pending.collect(
                reader.selection, previous, version, hints, available
            )
            self._account()
            reader.latest = (
                position if position is not None else self._position(version)
            )
        except (PendingOverflow, BuildFailure) as exc:
            reader.invalidate(str(exc))
            self._account()

    def poll(self, request: wire.Poll) -> wire.Batch | wire.Unchanged | wire.Error:
        """Swap the collection at W. No writer can add X to a frozen batch."""
        reader = self.find(request)
        if isinstance(reader, wire.Error):
            return reader
        if request.position != reader.installed:
            return wire.failure("conflict")
        if reader.current is not None:
            return reader.current.header
        try:
            version = self.store.pin_query()
        except VersionUnavailable:
            return wire.failure(reader.failure or "not_ready")
        if reader.failure:
            return wire.failure(reader.failure)
        self.finish()
        if reader.failure:
            return wire.failure(reader.failure)
        if version is not self.published or reader.latest != self._position(version):
            reader.invalidate("history_lost")
            return wire.failure("history_lost")
        if reader.latest == request.position:
            return wire.Unchanged(
                **request.address(), op="unchanged", position=reader.latest
            )
        header = wire.Batch(
            **request.address(),
            op="batch",
            batch_id=secrets.token_urlsafe(24),
            cursor=secrets.token_urlsafe(24),
            source=request.position,
            target=reader.latest,
            as_of=version.as_of.replace("+00:00", "Z"),
        )
        self._account(exclude=reader)
        try:
            reader.current = Transfer(
                header,
                version,
                self.observations.current,
                self.budget,
                self.clock(),
                reader.pending,
                shell_rows=self.query.full_snapshots.shell_rows(
                    reader.owner, header.selection_hash, version.cwd
                ),
            )
        except BuildFailure as exc:
            self.discard(request.monitor_id, str(exc))
            return wire.failure(str(exc))
        reader.pending = reader.pending.successor()
        return header

    def _same_baseline(self, reader: Reader, transfer: Transfer) -> Transfer | None:
        """Find a live, identical base without retaining any cache after ACK."""
        if transfer.delta is not None or transfer.data is not None or transfer.worker:
            return None
        for other in self.readers.values():
            candidate = other.current
            if (
                other is not reader
                and not other.failure
                and candidate is not None
                and candidate.delta is None
                and not candidate.cancelled.is_set()
                and (candidate.worker is not None or candidate.data is not None)
                # The owner HMAC binds credentials and the redaction policy.
                and hmac.compare_digest(reader.owner, other.owner)
                and candidate.header.selection_hash == transfer.header.selection_hash
                and candidate.version is transfer.version
                and candidate.evidence is transfer.evidence
            ):
                return candidate
        return None

    async def page(self, request: wire.Page) -> wire.Data | wire.Error:
        reader = self.find(request)
        if isinstance(reader, wire.Error):
            return reader
        transfer = reader.current
        if transfer is None or transfer.header.batch_id != request.batch_id:
            return wire.failure("conflict")
        try:
            index = transfer.index(self.query._key, request.cursor)
            reason = await self.builders.prepare(
                transfer, reader.selection, self._same_baseline(reader, transfer)
            )
            # Revalidate lease, authorization and identity after every await.
            after = self.find(request)
            if isinstance(after, wire.Error):
                return after
            if reader is not after or reader.current is not transfer:
                return wire.failure("conflict")
            if reason:
                self.discard(request.monitor_id, reason)
                return wire.failure(reason)
            return transfer.page(self.query._key, index)
        except asyncio.CancelledError:
            if reader.current is transfer:
                self.discard(request.monitor_id, "cancelled")
            raise
        except BuildFailure as exc:
            return wire.failure(str(exc))

    def chunk(self, request: wire.Chunk) -> wire.Part | wire.Error:
        reader = self.find(request)
        if isinstance(reader, wire.Error):
            return reader
        transfer = reader.current
        if transfer is None or transfer.header.batch_id != request.batch_id:
            return wire.failure("conflict")
        try:
            return transfer.chunk(request)
        except BuildFailure as exc:
            return wire.failure(str(exc))

    def ack(self, request: wire.Ack) -> wire.Acked | wire.Error:
        reader = self.find(request)
        if isinstance(reader, wire.Error):
            return reader
        if reader.last_ack != request:
            if reader.current is None or not reader.current.accepts(request):
                return wire.failure("conflict")
            reader.last_ack = request
            reader.advance()
        return wire.Acked(
            **request.batch_address(), op="acked", position=request.position
        )

    def shutdown(self, request: wire.Close) -> wire.Closed | wire.Error:
        reader = self.find(request)
        if isinstance(reader, wire.Error) and reader.code not in (
            "expired",
            "history_lost",
            "cancelled",
            "batch_expired",
            "pending_keys",
            "pending_bytes",
            "scope_missing",
            "resource_exhausted",
            "unsupported_projection",
        ):
            return reader
        self.discard(request.monitor_id)
        return wire.Closed(**request.address(), op="closed")

    def discard(self, monitor_id, reason="expired"):
        reader = self.readers.pop(monitor_id, None)
        if reader is None:
            return
        self.requests.pop((reader.owner, reader.request_id))
        self.retired[monitor_id] = Retired(
            reader.owner, reader.selection.digest(), reader.request_id, reason
        )
        if len(self.retired) > 32:
            del self.retired[next(iter(self.retired))]
        reader.invalidate(reason)
        self._account()
        if not self.readers:
            self.store.on_publish = None
            self.published = None
            self.builders.close()
            if self._timer is not None:
                self._timer.cancel()
                self._timer = None

    def close(self):
        for monitor_id in tuple(self.readers):
            self.discard(monitor_id)
        if self.query._closed:
            self.retired.clear()
            self.observations = Observations()


def capabilities() -> wire.Supported:
    return wire.Supported(
        version=1,
        op="supported",
        field_groups=list(wire.FULL_DEFAULT_GROUPS),
        explanations=list(REASONS),
        page_bytes=wire.MAX_PAGE_BYTES,
        page_nodes=wire.MAX_PAGE_NODES,
        chunk_bytes=wire.MAX_CHUNK_BYTES,
        field_bytes=wire.MAX_FIELD_BYTES,
        batch_bytes=wire.MAX_BATCH_BYTES,
        idle_seconds=wire.IDLE_SECONDS,
        batch_seconds=wire.BATCH_SECONDS,
    )


def _audit(logger, peer, op, code):
    if logger is None:
        return
    try:
        credentials = get_call_credentials()
        logger.record(
            AuditRecord(
                timestamp=audit_timestamp(),
                event=EVENT_MONITOR,
                command="monitor_" + op,
                user=sanitize_echoed_value(credentials.audit_user(), credentials),
                peer=audit_peer(peer),
                target=[],
                outcome=OUTCOME_ERROR if code else OUTCOME_SUCCESS,
                reason=code,
                error_code=int(bool(code)),
            )
        )
    except Exception:
        # Audit failures must not expose request values or change the reply.
        pass


async def _respond(service, request, gate, metadata, peer):
    if service.query._closed:
        return failure("stopped")
    if isinstance(request, wire.Capabilities):
        return capabilities()
    if isinstance(request, wire.Open):
        return service.open(request)
    if isinstance(request, wire.Poll):
        return service.poll(request)
    if isinstance(request, wire.Chunk):
        return service.chunk(request)
    if isinstance(request, wire.Ack):
        return service.ack(request)
    if isinstance(request, wire.Close):
        return service.shutdown(request)
    if isinstance(request, wire.Page):
        reply = await service.page(request)
        if gate is not None and isinstance(reply, wire.Data):
            # Credentials may have been revoked while the worker was busy.
            method = QUERY_METHOD_PREFIX + "Monitor"
            outcome = gate.authorize(method, metadata, peer=peer)
            if outcome.rejection is not None:
                service.discard(request.monitor_id, "permission_denied")
                gate.refuse(method, outcome.credentials, outcome.rejection)
                return failure("permission_denied")
        return reply
    return failure("invalid_request")


async def dispatch(
    scheduler, raw: bytes, *, gate=None, metadata=None, peer=None, audit=None
) -> bytes:
    """Both transports apply their operator gate before entering this method."""
    op = "invalid"
    code = "internal_error"
    try:
        try:
            request = decode(raw, request=True)
        except WireError as exc:
            code = (
                "unsupported_version"
                if str(exc) == "unsupported_version"
                else "invalid_request"
            )
            return encode(failure(code))
        op = request.op
        async with asyncio.timeout(wire.REQUEST_SECONDS):
            reply = await _respond(
                scheduler.query_service.monitors, request, gate, metadata, peer
            )
        data = encode(reply)
        code = reply.code if isinstance(reply, wire.Error) else None
        return data
    except asyncio.CancelledError:
        code = "cancelled"
        raise
    except TimeoutError:
        code = "cancelled"
        return encode(failure(code))
    except Exception:
        return encode(failure("internal_error"))
    finally:
        _audit(audit, peer, op, code)
