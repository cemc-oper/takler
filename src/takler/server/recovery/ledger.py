"""Private operation references. This never supplies a credential, task or approval."""

from __future__ import annotations

import asyncio
from datetime import datetime
from hashlib import sha256
from pathlib import Path
from typing import Annotated, Literal

from pydantic import BaseModel, Field

from ..connect_config import RecoverySettings
from .evidence import History, TERMINAL
from .reconcile import Manifest, _item
from .storage import (
    EvidenceError,
    decode,
    digest,
    encode,
    private_parent,
    read_at,
    replace_at,
    require,
)

MAX_OPERATIONS = 4096
MAX_BYTES = 8 * 1024 * 1024
Hash = Annotated[str, Field(pattern=r"^[a-f0-9]{64}$")]
Identity = Annotated[str, Field(pattern=r"^[a-f0-9]{8}(-[a-f0-9]{4}){3}-[a-f0-9]{12}$")]
Label = Annotated[str, Field(pattern=r"^[a-z_]{1,64}$")]
Target = Annotated[str, Field(min_length=1, max_length=1024, pattern=r"^/")]


class Model(BaseModel, extra="forbid", frozen=True, strict=True):
    pass


class Operation(Model):
    """Only fixed actions and opaque references, never request bodies or job secrets."""

    id: Identity
    kind: Literal["resolve", "confirm", "cancel"]
    session: Identity
    owner: Hash
    request: Hash
    revision: Hash
    item: Hash | None = None
    proof: Hash | None = None
    action: Label | None = None
    path: Target | None = None
    generation: Identity | None = None
    attempt: Identity | None = None
    before: Label | None = None
    after: Label | None = None
    snapshot: Hash | None = None
    phase: Label = "pending"
    flag: int = Field(default=33, ge=0, le=65535)
    child: Literal["complete", "abort"] | None = None


class Boundary(Model):
    sha256: Hash
    saved_at: str = Field(max_length=64)

    def instant(self):
        at = datetime.fromisoformat(self.saved_at)
        require(at.tzinfo is not None, "record_corrupt")
        return at


class Pending(Model):
    item: Hash
    path: Target
    generation: Identity
    attempt: Identity
    reason: Label


class Record(Model):
    version: Literal[1] = 1
    serial: int = Field(ge=1)
    session: Identity
    scope: Hash
    first: Literal[1] = 1
    through: int = Field(default=0, ge=0)
    prefix: Hash | None = None
    origin: Boundary | None = None
    earliest: Boundary | None = None
    selected: Boundary | None = None
    revision: Hash | None = None
    pending: list[Pending] = Field(default_factory=list)
    operations: dict[Identity, Operation] = Field(default_factory=dict)


def _load(directory, name) -> tuple[Record | None, str | None]:
    data, marker = None, None
    try:
        data = read_at(directory, name, MAX_BYTES)
    except FileNotFoundError:
        pass
    try:
        marker = read_at(directory, name + ".pending", 64)
    except FileNotFoundError:
        pass
    if data is None and marker is None:
        return None, None
    require(data is not None and marker is not None, "record_incomplete")
    checksum = sha256(data).hexdigest()
    require(marker == checksum.encode("ascii"), "record_mismatch")
    try:
        raw = decode(data)
        obj = Record.model_validate(raw)
        require(encode(obj.model_dump()) == data, "record_corrupt")
        require(not obj.through or obj.prefix is not None, "record_corrupt")
        require(len(obj.operations) <= MAX_OPERATIONS, "record_full")
        require(all(k == op.id for k, op in obj.operations.items()), "record_corrupt")
        if obj.origin or obj.earliest or obj.selected:
            require(obj.origin and obj.earliest and obj.selected, "record_corrupt")
            require(
                obj.earliest.instant()
                <= min(obj.origin.instant(), obj.selected.instant()),
                "record_corrupt",
            )
        return obj, checksum
    except EvidenceError:
        raise
    except (ValueError, RecursionError):
        raise EvidenceError("record_corrupt") from None


def _anchor(record):
    """Commit cancellation state independently of the rotating checkpoint pair."""
    cancellations = (
        {
            key: op.model_dump()
            for key, op in record.operations.items()
            if op.kind == "cancel"
        }
        if record
        else {}
    )
    return digest(cancellations).encode("ascii") if cancellations else None


def _check_anchor(path, record):
    if path is None:
        return
    with private_parent(path) as directory:
        try:
            actual = read_at(directory, path.name, 64)
        except FileNotFoundError:
            actual = None
        require(actual == _anchor(record), "cancel_record_mismatch")


def _publish(
    path: Path, previous: str | None, record: Record, anchor: Path | None = None
) -> str:
    """Compare and replace under a directory lock. Both files must agree on restart."""
    data = encode(record.model_dump())
    require(
        len(data) <= MAX_BYTES and len(record.operations) <= MAX_OPERATIONS,
        "record_full",
    )
    checksum = sha256(data).hexdigest()
    with private_parent(path) as directory:
        import fcntl

        fcntl.flock(directory, fcntl.LOCK_EX | fcntl.LOCK_NB)
        old, current = _load(directory, path.name)
        require(previous == current, "record_changed")
        _check_anchor(anchor, old)
        if (
            anchor is not None
            and (next_anchor := _anchor(record))
            and next_anchor != _anchor(old)
        ):
            # A crash anywhere after the independent witness changes leaves a
            # detectable mismatch. Never repair it from a shorter record.
            with private_parent(anchor) as out:
                replace_at(out, anchor.name, next_anchor)
        # The marker goes first. An interrupted pair cannot look like a
        # completed operation or silently revert to the older record.
        replace_at(directory, path.name + ".pending", checksum.encode("ascii"))
        replace_at(directory, path.name, data)
    return checksum


class Ledger:
    def __init__(self, path: Path, config: RecoverySettings, session: str):
        self.path = path.absolute()
        self.scope = digest(["local", config.scope, config.submitter])
        self.session = session
        self.anchor = (
            Path(config.cancel_directory) / (self.scope + ".cancellations")
            if config.cancel_directory
            else None
        )
        self.issue = ""
        self.record = Record(serial=1, session=session, scope=self.scope)
        self.checksum: str | None = None
        self._writing = False

    def load(self) -> None:
        try:
            with private_parent(self.path) as directory:
                record, self.checksum = _load(directory, self.path.name)
            if record is not None:
                require(record.scope == self.scope, "scope_mismatch")
                self.record = record
            _check_anchor(self.anchor, record)
        except EvidenceError as exc:
            self.issue = exc.code
        except OSError:
            self.issue = "record_unavailable"

    def verify(self) -> str:
        """Background recheck before acting. A read never creates or repairs data."""
        if self.issue:
            return self.issue
        try:
            with private_parent(self.path) as directory:
                _, checksum = _load(directory, self.path.name)
            require(checksum == self.checksum, "record_changed")
            _check_anchor(self.anchor, self.record)
        except EvidenceError as exc:
            return exc.code
        except OSError:
            return "record_unavailable"
        return ""

    def issues(self, history: History) -> tuple[str, ...]:
        if self.issue:
            return (self.issue,)
        result = []
        if self.record.prefix and not history.includes(
            self.record.through, self.record.prefix
        ):
            result.append("history_rollback")
        from .cancellation import pending

        if self.anchor is None and any(
            op.kind == "cancel" for op in self.record.operations.values()
        ):
            result.append("cancel_anchor_required")
        if any(pending(op) for op in self.record.operations.values()):
            result.append("cancel_pending")
        return tuple(result)

    def resolution_intents(self):
        # This set can only explain a matching terminal value already in
        # the tree. It never settles a difference without fresh verification.
        return {
            (op.item, op.proof, op.action)
            for op in self.record.operations.values()
            if op.kind == "resolve" and not op.snapshot
        }

    def settled(self):
        return {
            (op.path, op.generation, op.attempt, op.proof, op.action)
            for op in self.record.operations.values()
            if op.snapshot
            and (op.kind, op.phase) in {("cancel", "settled"), ("resolve", "resolved")}
            and op.action in ("complete", "terminate", "abort", "not_started")
        }

    def withdrawals(self):
        return {
            (op.path, op.generation, op.attempt): op.proof
            for op in self.record.operations.values()
            if op.kind == "cancel"
            and op.phase == "settled"
            and op.snapshot
            and op.action == "not_started"
            and op.proof == digest(["runner-withdrawal", op.session, op.request])
        }

    def resolved(self, history=None):
        resolved = {
            (op.item, op.proof)
            for op in self.record.operations.values()
            if op.kind == "resolve" and op.phase == "resolved" and op.snapshot
        }
        if history:
            settled = self.settled()
            resolved.update(
                (_item(r), r.proof)
                for r in history.executions
                if (
                    r.path,
                    r.generation,
                    r.attempt,
                    r.proof,
                    TERMINAL.get(r.event, r.event),
                )
                in settled
            )
        return resolved

    def _updated(
        self,
        history: History | None,
        manifest: Manifest | None,
        operation: Operation | None,
    ) -> Record:
        require(not self.issue, self.issue)
        old = self.record
        fields = {
            "serial": old.serial + int(bool(self.checksum)),
            "session": self.session,
        }
        if history is not None and history.hashes and not history.issue:
            require("history_rollback" not in self.issues(history), "history_rollback")
            fields.update(through=history.through, prefix=history.hashes[-1])
        if manifest is not None:
            require(manifest.source.session == self.session, "stale_session")
            current = Boundary(
                sha256=manifest.source.sha256, saved_at=manifest.source.saved_at
            )
            pending = [
                Pending(
                    item=e.item,
                    path=e.path,
                    generation=e.generation,
                    attempt=e.attempt,
                    reason=e.reason,
                )
                for e in manifest.entries
                if e.unresolved
            ]
            fields.update(
                origin=old.origin or current,
                earliest=min(old.earliest or current, current, key=Boundary.instant),
                selected=current,
                revision=manifest.revision,
                pending=pending,
            )
        if operation is not None:
            original = old.operations.get(operation.id)
            if original is not None:
                require(
                    all(
                        getattr(original, field) == getattr(operation, field)
                        for field in (
                            "owner",
                            "session",
                            "kind",
                            "request",
                            "revision",
                            "attempt",
                            "generation",
                            "path",
                            "before",
                        )
                    ),
                    "operation_conflict",
                )
                require(
                    not original.snapshot or original == operation, "operation_final"
                )
                if original.kind == "cancel":
                    from .cancellation import check_transition

                    check_transition(original, operation)
                else:
                    require(
                        (original.item, original.proof, original.action)
                        == (operation.item, operation.proof, operation.action),
                        "operation_conflict",
                    )
            else:
                require(operation.session == self.session, "stale_session")
            fields["operations"] = {**old.operations, operation.id: operation}
        return Record.model_validate({**old.model_dump(), **fields})

    def begin(self, history: History, manifest: Manifest) -> None:
        """Called before scheduler startup and before accepting commands."""
        if self.issue:
            return
        try:
            if "history_rollback" in self.issues(history):
                # Never replace an independent witness with a shorter history.
                return
            record = self._updated(history, manifest, None)
            self.checksum = _publish(self.path, self.checksum, record, self.anchor)
            self.record = record
        except EvidenceError as exc:
            self.issue = exc.code
        except (OSError, ValueError):
            self.issue = "record_unavailable"

    async def persist(
        self,
        operation: Operation,
        *,
        history: History | None = None,
        manifest: Manifest | None = None,
    ) -> None:
        """Reserve a single writer on the loop, perform slow I/O off the loop."""
        require(not self._writing, "record_busy")
        record = self._updated(history, manifest, operation)
        self._writing = True
        try:
            self.checksum = await asyncio.to_thread(
                _publish, self.path, self.checksum, record, self.anchor
            )
            self.record = record
        except asyncio.CancelledError:
            self.issue = "record_unknown"
            raise
        except EvidenceError as exc:
            if exc.code != "record_full":
                self.issue = exc.code
            raise
        except OSError:
            self.issue = "record_unavailable"
            raise EvidenceError(self.issue) from None
        finally:
            self._writing = False
