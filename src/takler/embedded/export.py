"""Sequential, verifiable JSON Lines for a single pinned public view."""

from __future__ import annotations

from collections.abc import Callable, Iterator
from copy import deepcopy
from hashlib import sha256
import re
from typing import BinaryIO

_CHUNK_SIZE = 64 * 1024
_MAX_BYTES = 1024**3


class Export:
    """One credential authorizes one sequential reader for a fixed scope."""

    def __init__(
        self,
        token: str,
        stamp: dict,
        read: Callable[[str, int], dict],
        release: Callable[[str], None] | None = None,
    ):
        self._token: str | None = token
        self._stamp = deepcopy(stamp)
        self._read = read
        self._release = release

    @property
    def token(self) -> str:
        """Private bearer credential. Only the manager can cancel the lease."""
        if self._token is None:
            raise RuntimeError("export is closed")
        return self._token

    @property
    def stamp(self) -> dict:
        return deepcopy(self._stamp)

    def __enter__(self):
        if self._token is None:
            raise RuntimeError("export is closed")
        return self

    def __exit__(self, exc_type, exc, traceback):
        try:
            self.close()
        except Exception as error:
            if exc is None:
                raise
            exc.add_note(f"export release also failed ({type(error).__name__})")

    def cancel(self):
        """Revoke future reads. Requires the original management client."""
        if self._release is None:
            raise PermissionError("only the owner can cancel an export")
        self.close()

    def close(self):
        """Cancel an owned lease or discard this reader's local credential."""
        if self._token is not None and self._release is not None:
            self._release(self._token)
        self._token = None

    def chunk(self, start: int = 0) -> dict:
        """Read the next byte offset or retry the last reply after disconnect."""
        if type(start) is not int or not 0 <= start < _MAX_BYTES:
            raise ValueError("invalid export offset")
        part = self._read(self.token, start)
        data = part.get("data")
        if (
            part.get("stamp") != self._stamp
            or type(part.get("start")) is not int
            or part["start"] != start
            or not isinstance(data, str)
            or not data
            or "next" not in part
        ):
            raise RuntimeError("inconsistent export chunk")
        size = len(data.encode())
        end = start + size
        if size > _CHUNK_SIZE or end > _MAX_BYTES:
            raise RuntimeError("invalid export size")
        if part["next"] is None:
            if (
                not data.endswith("\n")
                or type(part.get("total_bytes")) is not int
                or part["total_bytes"] != end
                or type(part.get("rows")) is not int
                or part["rows"] < 0
                or not isinstance(part.get("sha256"), str)
                or not re.fullmatch("[0-9a-f]{64}", part["sha256"])
            ):
                raise RuntimeError("inconsistent export trailer")
        elif type(part["next"]) is not int or part["next"] != end or end >= _MAX_BYTES:
            raise RuntimeError("inconsistent export offset")
        return part

    def chunks(self, *, start: int = 0) -> Iterator[dict]:
        """Check the whole stream when starting at byte zero.

        After resuming, verify the final digest and row count against the
        complete saved file, including any prefix already written.
        """
        verify = start == 0
        digest = sha256()
        lines = 0
        while True:
            part = self.chunk(start)
            following = part["next"]
            if verify:
                data = part["data"].encode()
                digest.update(data)
                lines += data.count(b"\n")
                if following is None and (
                    digest.hexdigest() != part["sha256"] or lines != part["rows"] + 1
                ):
                    raise RuntimeError("invalid export digest or row count")
            yield part
            if following is None:
                return
            start = following

    def write_to(self, file: BinaryIO) -> dict:
        """Write one complete export to a binary stream and return its receipt."""
        for part in self.chunks():
            data = part["data"].encode()
            if file.write(data) != len(data):
                raise OSError("short export write")
        return {name: part[name] for name in ("stamp", "total_bytes", "rows", "sha256")}
