"""The complete operator contract. No imports of the scheduler or native engine."""

from __future__ import annotations

from typing import Annotated, Literal

from pydantic import BaseModel, Field, field_validator, model_validator

from .query_v1 import valid_path, valid_utc
from .wire import WireError, strict_json

MAX_REQUEST = 16 * 1024
MAX_PAGE = 256 * 1024
MAX_ITEMS = 256
METHODS = {
    "capabilities": "GetCapabilities",
    "inspect": "Inspect",
    "resolve": "Resolve",
    "confirm": "Confirm",
    "cancel": "Cancel",
    "operation": "GetOperation",
}
WRITES = frozenset(("resolve", "confirm", "cancel"))
BASE_OPERATIONS = ("capabilities", "inspect", "resolve", "confirm", "operation")
PREFIX = "/v1/recovery/"
UUID_PATTERN = r"[a-f0-9]{8}(-[a-f0-9]{4}){3}-[a-f0-9]{12}"
Identity = Annotated[str, Field(pattern=f"^{UUID_PATTERN}$")]
OptionalID = Annotated[str, Field(pattern=f"^({UUID_PATTERN})?$")]
Hash = Annotated[str, Field(pattern=r"^[a-f0-9]{64}$")]
Reference = Annotated[str, Field(pattern=r"^([a-f0-9]{64})?$")]
Label = Annotated[str, Field(pattern=r"^[a-z][a-z0-9_]{0,63}$")]
Cursor = Annotated[str, Field(pattern=r"^[a-zA-Z0-9_.-]{0,192}$")]
Count = Annotated[int, Field(ge=0, le=2**31 - 1)]
Action = Literal["not_started", "complete", "abort", "terminate"]
Kind = Literal["resolve", "confirm", "cancel"]
Name = Literal["capabilities", "inspect", "resolve", "confirm", "operation", "cancel"]
Status = Literal[
    "absent",
    "unknown",
    "queued",
    "active",
    "submitted",
    "aborted",
    "complete",
    "unverified",
]
Backend = Literal[
    "none",
    "not_sent",
    "unknown",
    "accepted",
    "rejected",
    "not_started",
    "exited",
    "terminated",
]


class Model(BaseModel, extra="forbid", strict=True, frozen=True):
    pass


class Document(Model):
    version: int = Field(ge=1, le=1)


class Capabilities(Document):
    op: Literal["capabilities"]
    versions: list[Annotated[int, Field(ge=1, le=65535)]] = Field(
        min_length=1, max_length=16
    )

    @field_validator("versions")
    @classmethod
    def supported(cls, values):
        if len(values) != len(set(values)) or 1 not in values:
            raise ValueError("no common version")
        return values


class Inspect(Document):
    op: Literal["inspect"]
    cursor: Cursor = ""


class Decision(Document):
    session: Identity
    revision: Hash
    operation: Identity


class Resolve(Decision):
    op: Literal["resolve"]
    item: Hash
    proof: Hash
    action: Action


class Confirm(Decision):
    op: Literal["confirm"]
    manifest: Hash
    evidence: Hash


def _target(value):
    if (
        len(value.encode()) > 1024
        or value.count("/") < 2
        or not value.isprintable()
        or "\\" in value
        or any(c in value for c in "*?[]:")
    ):
        raise ValueError("invalid target")
    return valid_path(value)


class Cancel(Document):
    op: Literal["cancel"]
    instance: Identity
    generation: Identity
    attempt: Identity
    operation: Identity
    path: str
    reason: str

    @field_validator("path")
    @classmethod
    def target(cls, value):
        return _target(value)

    @field_validator("reason")
    @classmethod
    def explanation(cls, value):
        if not value.strip() or not value.isprintable() or len(value.encode()) > 256:
            raise ValueError("invalid reason")
        return value


class GetOperation(Document):
    op: Literal["operation"]
    operation: Identity


class Supported(Document):
    op: Literal["supported"]
    instance: Identity
    operations: list[Name]
    access: Literal["disabled", "operator", "local"]
    backend: Literal["none", "local"]
    request_bytes: int = Field(ge=1, le=MAX_REQUEST)
    page_bytes: int = Field(ge=1, le=MAX_PAGE)
    page_items: int = Field(ge=1, le=MAX_ITEMS)

    @model_validator(mode="after")
    def advertised(self):
        if (
            not self.operations
            or self.operations[0] != "capabilities"
            or len(self.operations) != len(set(self.operations))
            or (self.backend == "local") != ("cancel" in self.operations)
            or (self.access == "disabled" and len(self.operations) > 1)
        ):
            raise ValueError("inconsistent capabilities")
        return self


class Selection(Model):
    source: Literal["primary", "backup"]
    reason: Literal["primary", "primary_absent", "primary_invalid", "primary_mismatch"]
    sha256: Hash
    saved_at: str

    @model_validator(mode="after")
    def selected(self):
        valid_utc(self.saved_at)
        if (self.source == "primary") != (self.reason == "primary"):
            raise ValueError("invalid source")
        return self


class Item(Model):
    item: Hash
    path: str
    generation: Identity
    attempt: Identity
    state: Status
    reason: Label
    evidence: Reference
    action: Literal["", "not_started", "complete", "abort", "terminate"]

    @model_validator(mode="after")
    def bound(self):
        _target(self.path)
        if self.action and not self.evidence:
            raise ValueError("missing proof")
        return self


class Inventory(Document):
    op: Literal["inventory"]
    session: Identity
    revision: Hash
    manifest: Hash
    evidence: Reference
    selected: Selection
    scope: Reference
    earliest: Reference
    first: int = Field(ge=1, le=1)
    through: Count
    approved: bool
    unresolved: Count
    issues: list[Label] = Field(max_length=64)
    total: Count
    offset: Count
    entries: list[Item] = Field(max_length=MAX_ITEMS)
    next_cursor: Cursor

    @model_validator(mode="after")
    def page(self):
        end = self.offset + len(self.entries)
        if (
            end > self.total
            or bool(self.next_cursor) != (end < self.total)
            or (self.total and not self.entries)
            or self.unresolved < len(self.issues)
            or self.unresolved > self.total + len(self.issues)
            or (self.approved and self.unresolved)
            or (not self.unresolved and (not self.evidence or not self.scope))
            or (not self.unresolved and any(entry.action for entry in self.entries))
            or len(set(self.issues)) != len(self.issues)
            or len({entry.item for entry in self.entries}) != len(self.entries)
        ):
            raise ValueError("inconsistent inventory")
        return self


class Result(Document):
    op: Literal["result"]
    session: Identity
    operation: Identity
    kind: Kind
    flag: Count
    phase: Literal[
        "pending",
        "resolved",
        "approved",
        "registered",
        "unknown",
        "accepted",
        "rejected",
        "settled",
        "conflict",
    ]
    backend: Backend
    state: Literal[
        "",
        "held",
        "unknown",
        "queued",
        "active",
        "submitted",
        "aborted",
        "complete",
        "absent",
    ]
    verified: bool
    snapshot: Reference
    code: Label

    @model_validator(mode="after")
    def outcome(self):
        expected = {"confirm": "approved", "resolve": "resolved", "cancel": "settled"}[
            self.kind
        ]
        if (
            self.flag not in (0, 14, 32, 33)
            or self.verified != (self.phase == expected)
            or (self.verified and (self.flag or not self.snapshot))
            or (
                self.kind != "cancel"
                and (self.backend != "none" or self.phase not in ("pending", expected))
            )
            or (self.kind != "cancel" and not self.flag and not self.verified)
            or (self.kind == "cancel" and self.phase in ("resolved", "approved"))
            or (
                self.phase == "settled"
                and self.backend not in ("exited", "terminated", "not_started")
            )
            or (self.phase == "accepted" and self.backend != "accepted")
            or (self.phase == "approved" and self.state != "held")
            or (
                self.phase in ("settled", "resolved")
                and self.state not in ("aborted", "complete")
            )
        ):
            raise ValueError("inconsistent decision")
        return self


class Failure(Document):
    op: Literal["error"]
    flag: int
    code: Label
    operation: OptionalID

    @model_validator(mode="after")
    def category(self):
        if self.flag != recovery_flag(self.code):
            raise ValueError("wrong error classification")
        return self


def recovery_flag(code: str) -> int:
    if code in ("not_found", "unknown_operation"):
        return 10
    if code in ("unsupported", "unsupported_backend", "unsupported_version"):
        return 13
    if code in (
        "operation_conflict",
        "operation_final",
        "target_changed",
        "item_changed",
        "not_recovering",
        "not_verifiable",
        "already_pending",
    ):
        return 14
    if code in ("invalid_request", "invalid_operation", "oversize", "invalid_cursor"):
        return 15
    if code in ("attempt_mismatch", "generation_conflict"):
        return 32
    if code in ("forbidden", "unauthorized"):
        return 43
    if code == "internal_error":
        return 99
    return 33


REQUESTS = dict(
    capabilities=Capabilities,
    inspect=Inspect,
    resolve=Resolve,
    confirm=Confirm,
    cancel=Cancel,
    operation=GetOperation,
)
REPLIES = dict(supported=Supported, inventory=Inventory, result=Result, error=Failure)


def contract():
    return {
        side: {name: model.model_json_schema() for name, model in models.items()}
        for side, models in (("requests", REQUESTS), ("replies", REPLIES))
    }


def decode(raw: bytes, *, request: bool, expected: str | None = None) -> Document:
    if type(raw) is not bytes or len(raw) > (MAX_REQUEST if request else MAX_PAGE):
        raise WireError("oversize")
    try:
        obj = strict_json(raw)
    except WireError:
        raise WireError("invalid_request" if request else "invalid_reply") from None
    if type(obj) is dict and type(obj.get("version")) is int and obj["version"] != 1:
        raise WireError("unsupported_version")
    op = obj.get("op") if type(obj) is dict else None
    models = REQUESTS if request else REPLIES
    if type(op) is str and op in models and expected in (None, op):
        try:
            return models[op].model_validate(obj)
        except (ValueError, TypeError, RecursionError):
            pass
    raise WireError("invalid_request" if request else "invalid_reply")


def encode(document: Document) -> bytes:
    request = type(document) in REQUESTS.values()
    if not request and type(document) not in REPLIES.values():
        raise WireError("invalid_document")
    raw = document.model_dump_json().encode()
    # Lists and model_copy updates are still mutable in a frozen DTO.
    decode(raw, request=request)
    return raw


def failure(code: str, operation: str = "") -> Failure:
    return Failure(
        version=1, op="error", code=code, flag=recovery_flag(code), operation=operation
    )


def insist_supported(reply: Supported, command: str):
    if command not in reply.operations:
        raise WireError("unsupported")


def response_to(command: Document, raw: bytes) -> Document:
    reply = decode(raw, request=False)
    if isinstance(reply, Failure):
        if reply.operation and reply.operation != getattr(command, "operation", None):
            raise WireError("unrelated_reply")
        return reply
    if (
        isinstance(command, Capabilities)
        and isinstance(reply, Supported)
        or isinstance(command, Inspect)
        and isinstance(reply, Inventory)
    ):
        return reply
    if isinstance(reply, Result) and reply.operation == getattr(
        command, "operation", None
    ):
        if isinstance(command, GetOperation):
            return reply
        session = getattr(command, "session", getattr(command, "instance", None))
        if session == reply.session and reply.kind == command.op:
            return reply
    raise WireError("unrelated_reply")
