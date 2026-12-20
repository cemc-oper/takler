"""Private, bounded JSON input. Errors crossing the service boundary carry codes only."""

from __future__ import annotations

from contextlib import contextmanager
from hashlib import sha256
import json
import os
from pathlib import Path
import stat


class EvidenceError(ValueError):
    def __init__(self, code: str):
        self.code = code
        super().__init__(code)


def require(condition, code="malformed"):
    if not condition:
        raise EvidenceError(code)


def encode(document) -> bytes:
    return json.dumps(
        document, sort_keys=True, separators=(",", ":"), allow_nan=False
    ).encode("ascii")


def digest(document) -> str:
    return sha256(encode(document)).hexdigest()


def decode(data: bytes) -> dict:
    def distinct(fields):
        obj = dict(fields)
        require(len(fields) == len(obj), "duplicate_field")
        return obj

    try:
        obj = json.loads(data.decode("utf-8"), object_pairs_hook=distinct)
        require(type(obj) is dict)
        return obj
    except EvidenceError:
        raise
    except (ValueError, RecursionError):
        raise EvidenceError("malformed") from None


@contextmanager
def private_parent(path: Path):
    """Pin the preconfigured directory for all file operations."""
    require(
        path.is_absolute()
        and ".." not in path.parts
        and bool(path.name)
        and hasattr(os, "O_NOFOLLOW")
        and hasattr(os, "O_DIRECTORY"),
        "unsafe_source",
    )
    directory = os.open(path.parent, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
    try:
        meta = os.fstat(directory)
        require(
            meta.st_uid == os.geteuid() and not meta.st_mode & 0o077, "unsafe_source"
        )
        yield directory
    finally:
        os.close(directory)


def private_read(path: Path, maximum: int) -> bytes:
    with private_parent(path) as directory:
        flags = os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK
        with os.fdopen(os.open(path.name, flags, dir_fd=directory), "rb") as stream:
            meta = os.fstat(stream.fileno())
            require(
                stat.S_ISREG(meta.st_mode)
                and meta.st_uid == os.geteuid()
                and meta.st_nlink == 1
                and not meta.st_mode & 0o077,
                "unsafe_source",
            )
            require(meta.st_size <= maximum, "oversize")
            data = stream.read(maximum + 1)
            current = os.stat(path.name, dir_fd=directory, follow_symlinks=False)
            require(
                len(data) == meta.st_size == current.st_size
                and os.path.samestat(current, meta)
                and current.st_ctime_ns == meta.st_ctime_ns,
                "source_changed",
            )
            return data
