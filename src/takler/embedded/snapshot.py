"""Pinned public summaries. A page belongs to a single immutable lease."""

from __future__ import annotations

from copy import deepcopy
from hashlib import sha256
import json
from typing import Callable, Iterator

from .definition import Node

_DETAIL_LIMIT = 16 * 1024 * 1024
_CHUNK_SIZE = 64 * 1024


class Snapshot:
    """Read a fixed summary at one tree revision and observation sequence.

    Use a context manager for prompt release. A management client owns its
    lease. A read-only connection only discards its own copy of the token.
    """

    def __init__(
        self,
        token: str,
        stamp: dict,
        read: Callable[[str, int, int], dict],
        release: Callable[[str], None] | None = None,
        *,
        detail: Callable[[str, str, int, int], dict] | None = None,
    ):
        self._token: str | None = token
        self._stamp = deepcopy(stamp)
        self._read = read
        self._release = release
        self._read_detail = detail

    @property
    def token(self) -> str:
        """Short-lived read access to these rows. Keep this value private."""
        if self._token is None:
            raise RuntimeError("snapshot is closed")
        return self._token

    @property
    def stamp(self) -> dict:
        """The scope, revision, observation sequence and service epoch."""
        return deepcopy(self._stamp)

    def __enter__(self):
        if self._token is None:
            raise RuntimeError("snapshot is closed")
        return self

    def __exit__(self, exc_type, exc, traceback):
        try:
            self.close()
        except Exception as error:
            if exc is None:
                raise
            exc.add_note(f"snapshot release also failed ({type(error).__name__})")

    def close(self):
        """Revoke future reads if this client owns the lease."""
        if self._token is not None and self._release is not None:
            self._release(self._token)
        self._token = None

    def page(self, start: int = 0, limit: int = 256) -> dict:
        """Read up to 256 nodes at a relative preorder position."""
        if (
            type(start) is not int
            or start < 0
            or type(limit) is not int
            or not 1 <= limit <= 256
        ):
            raise ValueError("expected a nonnegative start and a page size of 1 to 256")
        data = self._read(self.token, start, limit)
        rows = data["rows"]
        if (
            data["stamp"] != self._stamp
            or data["start"] != start
            or not isinstance(rows, list)
            or len(rows) > limit
            or (
                data["next"] is not None
                and (len(rows) != limit or data["next"] != start + limit)
            )
        ):
            raise RuntimeError("inconsistent snapshot page")
        return data

    def detail_chunk(
        self, node: Node | str, *, start: int = 0, limit: int = _CHUNK_SIZE
    ) -> dict:
        """Fetch part of the UTF-8 JSON document at a previously returned byte offset."""
        path = node.path if isinstance(node, Node) else node
        if (
            not isinstance(path, str)
            or not path.startswith("/")
            or len(path.encode()) > 4096
            or type(start) is not int
            or not 0 <= start < _DETAIL_LIMIT
            or type(limit) is not int
            or not 4 <= limit <= _CHUNK_SIZE
        ):
            raise ValueError("expected a node path, byte offset and 4 to 65536 bytes")
        if self._read_detail is None:
            raise RuntimeError("detail unavailable")
        item = self._read_detail(self.token, path, start, limit)
        data = item.get("data")
        total = item.get("total_bytes")
        if (
            item.get("stamp") != self._stamp
            or item.get("path") != path
            or item.get("start") != start
            or type(total) is not int
            or not start < total <= _DETAIL_LIMIT
            or not isinstance(data, str)
            or not data
            or not isinstance(item.get("sha256"), str)
            or len(item["sha256"]) != 64
        ):
            raise RuntimeError("inconsistent detail chunk")
        size = len(data.encode())
        end = start + size
        if (
            size > limit
            or end > total
            or "next" not in item
            or item["next"] != (end if end < total else None)
        ):
            raise RuntimeError("inconsistent detail offsets")
        return item

    def detail(self, node: Node | str) -> dict:
        """Verify and assemble a bounded detail document at this snapshot's version."""
        start = 0
        identity = None
        data = bytearray()
        while True:
            part = self.detail_chunk(node, start=start)
            actual = (part["total_bytes"], part["sha256"])
            if identity is not None and identity != actual:
                raise RuntimeError("inconsistent detail identity")
            identity = actual
            data.extend(part["data"].encode())
            if part["next"] is None:
                break
            start = part["next"]
        if sha256(data).hexdigest() != identity[1]:
            raise RuntimeError("invalid detail digest")
        detail = json.loads(data)
        if not isinstance(detail, dict) or detail.get("path") != part["path"]:
            raise RuntimeError("wrong detail path")
        return detail

    def pages(self, *, start: int = 0, limit: int = 256) -> Iterator[dict]:
        """Yield complete pages. Expiry always requires an explicit new capture."""
        while True:
            page = self.page(start, limit)
            following = page["next"]
            yield page
            if following is None:
                return
            start = following

    def __iter__(self) -> Iterator[dict]:
        for page in self.pages():
            yield from page["rows"]
