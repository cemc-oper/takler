"""Pinned public summaries. A page belongs to a single immutable lease."""

from __future__ import annotations

from copy import deepcopy
from typing import Callable, Iterator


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
    ):
        self._token: str | None = token
        self._stamp = deepcopy(stamp)
        self._read = read
        self._release = release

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
