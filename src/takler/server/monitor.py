"""Shared entry point for authenticated monitor requests."""

from __future__ import annotations

import hmac
import secrets
from dataclasses import dataclass, field

from takler.protocol import monitor_v1 as wire
from takler.protocol.monitor_v1 import decode, encode, failure
from takler.protocol.wire import WireError
from takler.serialization.version import StateVersion, VersionUnavailable
from takler.server.monitor_changes import Change, collect


@dataclass(slots=True)
class Transfer:
    header: wire.Batch
    version: StateVersion = field(repr=False)


@dataclass(slots=True)
class Reader:
    owner: str = field(repr=False)
    request_id: str
    selection: wire.Selection
    latest: wire.Position
    current: Transfer | None
    pending: dict[str, Change] = field(default_factory=dict)
    failure: str | None = None


class MonitorService:
    """All registrations and publications run on the scheduler's single writer."""

    def __init__(self, query):
        self.query = query
        self.readers: dict[str, Reader] = {}
        self.requests: dict[tuple[str, str], str] = {}
        self.observation = 0
        self.published: StateVersion | None = None

    @property
    def store(self):
        return self.query.scheduler.version_store

    def _position(self, version):
        return wire.Position(tree=version.state_version, observation=self.observation)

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
            Transfer(header, version),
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
                reader.failure = "history_lost"
                reader.current = None
                reader.pending.clear()
                continue
            if reader.selection.scope_path not in version.index:
                reader.failure = "scope_missing"
                reader.current = None
                reader.pending.clear()
                continue
            collect(reader.pending, reader.selection, previous, version, hints)
            reader.latest = self._position(version)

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
