"""Shared entry point for authenticated monitor requests."""

from __future__ import annotations

import hmac
import secrets
from dataclasses import dataclass, field

from takler.protocol import monitor_v1 as wire
from takler.protocol.monitor_v1 import decode, encode, failure
from takler.protocol.wire import WireError
from takler.serialization.version import StateVersion, VersionUnavailable
from takler.server.monitor_facts import Evidence, Observations
from takler.server.monitor_changes import (
    MAX_TOTAL_PENDING_BYTES,
    Pending,
    PendingOverflow,
)


@dataclass(slots=True)
class Transfer:
    header: wire.Batch
    version: StateVersion = field(repr=False)
    evidence: Evidence = field(repr=False)
    delta: Pending | None = None


@dataclass(slots=True)
class Reader:
    owner: str = field(repr=False)
    request_id: str
    selection: wire.Selection
    latest: wire.Position
    current: Transfer | None
    pending: Pending = field(default_factory=Pending)
    installed: wire.Position | None = None
    failure: str | None = None

    def invalidate(self, reason):
        self.failure = reason
        self.current = None
        self.pending.clear()

    def advance(self):
        self.installed = self.current.header.target
        self.current = None


class MonitorService:
    """All registrations and publications run on the scheduler's single writer."""

    def __init__(self, query):
        self.query = query
        self.readers: dict[str, Reader] = {}
        self.requests: dict[tuple[str, str], str] = {}
        self.observations = Observations()
        self.published: StateVersion | None = None

    @property
    def store(self):
        return self.query.scheduler.version_store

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
        if hints:
            for reader in self.readers.values():
                if not reader.failure:
                    self._collect(reader, version, version, hints)

    def open(self, request: wire.Open) -> wire.Batch | wire.Error:
        """Reserve V and subscribe to its successor without yielding to a write."""
        if self.query._closed:
            return wire.failure("stopped")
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
            return reader.current.header
        if (
            len(self.readers) >= 4
            or sum(r.owner == owner for r in self.readers.values()) >= 2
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
        self.readers[session] = Reader(
            owner,
            request.request_id,
            selection,
            header.target,
            Transfer(header, version, self.observations.current),
        )
        self.requests[key] = session
        self.published = version
        self.store.on_publish = self.publish
        return header

    def find(self, request: wire.Identity) -> Reader | wire.Error:
        if self.query._closed:
            return wire.failure("stopped")
        if request.session_id != self.query.session_id:
            return wire.failure("session_changed")
        reader = self.readers.get(request.monitor_id)
        if reader is None:
            return wire.failure("expired")
        if not hmac.compare_digest(reader.owner, self.query._owner()):
            return wire.failure("permission_denied")
        if reader.selection.digest() != request.selection_hash:
            return wire.failure("selection_changed")
        if reader.failure:
            return wire.failure(reader.failure)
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

    def _collect(self, reader, previous, version, hints):
        available = MAX_TOTAL_PENDING_BYTES - sum(
            r.pending.size for r in self.readers.values() if r is not reader
        )
        try:
            reader.pending.collect(
                reader.selection, previous, version, hints, available
            )
            reader.latest = self._position(version)
        except PendingOverflow as exc:
            reader.invalidate(str(exc))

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
        reader.current = Transfer(
            header, version, self.observations.current, reader.pending
        )
        reader.pending = reader.pending.successor()
        return header

    def discard(self, monitor_id):
        reader = self.readers.pop(monitor_id, None)
        if reader is None:
            return
        self.requests.pop((reader.owner, reader.request_id))
        reader.current = None
        reader.pending.clear()
        if not self.readers:
            self.store.on_publish = None
            self.published = None

    def close(self):
        for monitor_id in tuple(self.readers):
            self.discard(monitor_id)
        if self.query._closed:
            self.observations = Observations()


async def dispatch(scheduler, raw: bytes) -> bytes:
    try:
        decode(raw, request=True)
    except WireError as exc:
        code = (
            "unsupported_version"
            if str(exc) == "unsupported_version"
            else "invalid_request"
        )
        return encode(failure(code))
    return encode(failure("unsupported_capability"))
