"""Independent operator monitoring documents carried by HTTP and gRPC.

Each data page carries exact bytes of newline-delimited records. This keeps the
proof independent of the receiving language's JSON re-encoding of numbers.
"""

from __future__ import annotations

import base64
from dataclasses import dataclass
import hashlib
import json
from typing import Annotated, Literal

from pydantic import (
    Field,
    PrivateAttr,
    StrictInt,
    StrictStr,
    ValidationInfo,
    field_validator,
    model_validator,
)

from .query_v1 import (
    FULL_DEFAULT_GROUPS,
    GROUPS,
    MAX_CHUNK_BYTES,
    MAX_PAGE_BYTES,
    MAX_PAGE_NODES,
    MAX_REVISION,
    QueryModel,
    valid_path,
    valid_utc,
)
from .wire import WireError, strict_json

MAX_BATCH_BYTES = 512 * 1024 * 1024
MAX_ASSEMBLED_BYTES = 640 * 1024 * 1024
MAX_FIELD_BYTES = 16 * 1024 * 1024
MAX_RECORD_BYTES = 64 * 1024 * 1024
MAX_PENDING_KEYS = 16_384
IDLE_SECONDS = 120
BATCH_SECONDS = 120
POLL_MS = 250
REQUEST_SECONDS = 15

Token = Annotated[StrictStr, Field(pattern=r"^[A-Za-z0-9_.-]{1,128}$")]
Digest = Annotated[StrictStr, Field(pattern=r"^[0-9a-f]{64}$")]
Index = Annotated[StrictInt, Field(ge=0, le=MAX_REVISION)]


class Position(QueryModel, frozen=True):
    tree: StrictInt = Field(ge=1, le=MAX_REVISION)
    observation: Index

    def covers(self, other: Position) -> bool:
        return self.tree >= other.tree and self.observation >= other.observation


class Selection(QueryModel, frozen=True):
    scope_path: StrictStr
    depth: StrictInt | None = Field(ge=0, le=2**31 - 1)
    field_groups: list[StrictStr]

    @field_validator("scope_path")
    @classmethod
    def scope(cls, value):
        if len(value.encode()) > 4096:
            raise ValueError("scope too long")
        return valid_path(value)

    @field_validator("field_groups")
    @classmethod
    def groups(cls, values):
        if (
            not values
            or values[0] != "summary"
            or len(set(values)) != len(values)
            or set(values) - GROUPS
        ):
            raise ValueError("invalid groups")
        return values

    def digest(self) -> str:
        # Canonical order and UTF-8 text, without ASCII-only escaping.
        raw = json.dumps(
            [1, self.scope_path, self.depth, self.field_groups],
            separators=(",", ":"),
            ensure_ascii=False,
        ).encode()
        return hashlib.sha256(raw).hexdigest()


class Proof(QueryModel, frozen=True):
    count: StrictInt = Field(ge=1, le=MAX_BATCH_BYTES)
    size: StrictInt = Field(ge=1, le=MAX_BATCH_BYTES)
    sha256: Digest


class Blob(QueryModel, frozen=True):
    blob_id: Token
    size: StrictInt = Field(ge=1, le=MAX_RECORD_BYTES)
    sha256: Digest


class Document(QueryModel, frozen=True):
    version: Literal[1]

    @field_validator("version", mode="before")
    @classmethod
    def integer_version(cls, value):
        if type(value) is not int:
            raise ValueError("invalid monitor version")
        return value


class Capabilities(Document):
    op: Literal["capabilities"]


class Supported(Document):
    op: Literal["supported"]
    field_groups: list[StrictStr]
    explanations: list[StrictStr]
    page_bytes: StrictInt = Field(gt=0, le=MAX_PAGE_BYTES)
    page_nodes: StrictInt = Field(gt=0, le=MAX_PAGE_NODES)
    chunk_bytes: StrictInt = Field(gt=0, le=MAX_CHUNK_BYTES)
    field_bytes: StrictInt = Field(gt=0, le=MAX_FIELD_BYTES)
    batch_bytes: StrictInt = Field(gt=0, le=MAX_BATCH_BYTES)
    idle_seconds: StrictInt = Field(gt=0, le=86400)
    batch_seconds: StrictInt = Field(gt=0, le=86400)

    @model_validator(mode="after")
    def advertised(self):
        if (
            self.field_groups != list(FULL_DEFAULT_GROUPS)
            or not self.explanations
            or len(set(self.explanations)) != len(self.explanations)
        ):
            raise ValueError("invalid capabilities")
        return self


class Open(Document):
    op: Literal["open"]
    request_id: Token
    selection: Selection


class Identity(Document):
    session_id: Token
    monitor_id: Token
    selection_hash: Digest

    def address(self) -> dict:
        return dict(
            version=1,
            session_id=self.session_id,
            monitor_id=self.monitor_id,
            selection_hash=self.selection_hash,
        )


class BatchIdentity(Identity):
    batch_id: Token

    def batch_address(self) -> dict:
        return dict(self.address(), batch_id=self.batch_id)


class Poll(Identity):
    op: Literal["poll"]
    position: Position


class Unchanged(Identity):
    op: Literal["unchanged"]
    position: Position


class Batch(BatchIdentity):
    op: Literal["batch"]
    source: Position | None
    target: Position
    cursor: Token
    as_of: StrictStr

    @model_validator(mode="after")
    def bounds(self):
        valid_utc(self.as_of)
        if self.source is not None and (
            self.target == self.source or not self.target.covers(self.source)
        ):
            raise ValueError("invalid version range")
        return self


class Page(BatchIdentity):
    op: Literal["page"]
    cursor: Token


def payload_bytes(text: str, limit: int) -> bytes:
    if len(text) > 4 * ((limit + 2) // 3):
        raise ValueError("payload too large")
    data = base64.b64decode(text, validate=True)
    if not data or len(data) > limit or base64.b64encode(data).decode() != text:
        raise ValueError("invalid payload")
    return data


@dataclass(frozen=True, slots=True, init=False)
class _Inline:
    """A page encoded here from immutable bytes, never from a wire field."""

    raw: bytes
    text: str

    def __init__(self, raw: bytes):
        if type(raw) is not bytes or not 0 < len(raw) <= MAX_PAGE_BYTES:
            raise ValueError("invalid payload")
        object.__setattr__(self, "raw", raw)
        object.__setattr__(self, "text", base64.b64encode(raw).decode("ascii"))


class Data(BatchIdentity):
    op: Literal["data"]
    index: Index
    count: StrictInt = Field(ge=1, le=MAX_PAGE_NODES)
    payload: StrictStr | None
    blob: Blob | None
    next_cursor: Token | None
    proof: Proof | None

    _inline_body: tuple[str, bytes] | None = PrivateAttr(default=None)

    def inline_bytes(self) -> bytes:
        """Reuse this page's validated bytes only while it has the same payload."""
        if self.payload is None:
            raise ValueError("missing inline payload")
        if self._inline_body is not None and self._inline_body[0] is self.payload:
            return self._inline_body[1]
        return payload_bytes(self.payload, MAX_PAGE_BYTES)

    @classmethod
    def inline(cls, raw: bytes, **fields):
        body = _Inline(raw)
        return cls.model_validate(
            dict(fields, payload=body.text, blob=None), context=body
        )

    @model_validator(mode="after")
    def page(self, info: ValidationInfo):
        if (self.next_cursor is None) != (self.proof is not None):
            raise ValueError("missing or premature proof")
        if (self.blob is None) == (self.payload is None):
            raise ValueError("need one page body")
        if self.payload is not None:
            # Validate counts using the original bytes only for this exact
            # local encoding. Received documents always take the strict path.
            body = info.context
            data = (
                body.raw
                if type(body) is _Inline and body.text is self.payload
                else payload_bytes(self.payload, MAX_PAGE_BYTES)
            )
            if not data.endswith(b"\n") or data.count(b"\n") != self.count:
                raise ValueError("incorrect page count")
            self._inline_body = self.payload, data
        elif self.count != 1:
            raise ValueError("wide records use a dedicated page")
        return self


class Chunk(BatchIdentity):
    op: Literal["chunk"]
    blob_id: Token
    offset: StrictInt = Field(ge=0, lt=MAX_RECORD_BYTES)


class Part(BatchIdentity):
    op: Literal["part"]
    blob: Blob
    offset: StrictInt = Field(ge=0, lt=MAX_RECORD_BYTES)
    payload: StrictStr

    @model_validator(mode="after")
    def bounds(self):
        if (
            self.offset + len(payload_bytes(self.payload, MAX_CHUNK_BYTES))
            > self.blob.size
        ):
            raise ValueError("chunk exceeds blob")
        return self


class Ack(BatchIdentity):
    op: Literal["ack"]
    position: Position
    proof: Proof


class Acked(BatchIdentity):
    op: Literal["acked"]
    position: Position


class Close(Identity):
    op: Literal["close"]


class Closed(Identity):
    op: Literal["closed"]


class Error(Document):
    op: Literal["error"]
    code: Literal[
        "invalid_request",
        "unsupported_version",
        "unsupported_capability",
        "unsupported_projection",
        "permission_denied",
        "session_changed",
        "selection_changed",
        "scope_missing",
        "expired",
        "not_ready",
        "history_lost",
        "pending_keys",
        "pending_bytes",
        "batch_expired",
        "resource_exhausted",
        "field_too_large",
        "conflict",
        "cancelled",
        "stopped",
        "internal_error",
    ]


def failure(code: str) -> Error:
    return Error(version=1, op="error", code=code)


REQUESTS = {
    c.model_fields["op"].annotation.__args__[0]: c
    for c in (Capabilities, Open, Page, Chunk, Poll, Ack, Close)
}
REPLIES = {
    c.model_fields["op"].annotation.__args__[0]: c
    for c in (Supported, Batch, Data, Part, Unchanged, Acked, Closed, Error)
}


def decode(raw: bytes, *, request: bool) -> Document:
    if len(raw) > MAX_PAGE_BYTES:
        raise WireError("monitor document too large")
    value = strict_json(raw)
    models = REQUESTS if request else REPLIES
    if (
        type(value) is not dict
        or type(value.get("op")) is not str
        or value["op"] not in models
    ):
        raise WireError("invalid monitor operation")
    if type(value.get("version")) is int and value["version"] != 1:
        raise WireError("unsupported_version")
    try:
        return models[value["op"]].model_validate(value)
    except ValueError:
        raise WireError("invalid monitor document") from None


def encode(document: Document) -> bytes:
    raw = document.model_dump_json().encode()
    if len(raw) > MAX_PAGE_BYTES:
        raise WireError("monitor document too large")
    return raw


def schema():
    return {
        "requests": {key: model.model_json_schema() for key, model in REQUESTS.items()},
        "replies": {key: model.model_json_schema() for key, model in REPLIES.items()},
    }


if __name__ == "__main__":
    print(json.dumps(schema(), indent=2, sort_keys=True))
