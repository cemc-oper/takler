"""One authenticated request per loopback connection. No implicit retries."""

from __future__ import annotations

from ipaddress import ip_address
import json
import os
from pathlib import Path
import re
import socket
import stat
import struct
from time import monotonic

from .client import Client
from .definition import encode
from .export import Export
from .snapshot import Snapshot
from .watch import Watch

_MAX_FRAME = 32 * 1024 * 1024
_DEADLINE = 4.0


class ResultRejected(RuntimeError):
    """The server explicitly refused a child result before applying it."""


def _target(address):
    host, sep, port = address.rpartition(":")
    if (
        not sep
        or not port.isascii()
        or not port.isdigit()
        or not 0 < int(port) <= 65535
    ):
        raise ValueError("expected a numeric loopback address and port")
    ip = ip_address(host.removeprefix("[").removesuffix("]"))
    if not ip.is_loopback or "%" in host:
        raise ValueError("only loopback connections are supported")
    return str(ip), int(port)


def _key(value):
    if not isinstance(value, str) or re.fullmatch("[A-Fa-f0-9]{64}", value) is None:
        raise ValueError("expected 64 hexadecimal token characters")
    return value.encode("ascii")


def read_token(path: Path | str):
    """Read a private, user-owned regular file without following the final symlink."""
    fd = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
    with os.fdopen(fd, "rb") as stream:
        info = os.fstat(fd)
        if (
            not stat.S_ISREG(info.st_mode)
            or info.st_nlink != 1
            or info.st_mode & 0o077
            or info.st_uid != os.geteuid()
            or info.st_size not in (64, 65)
        ):
            raise ValueError("expected a private token file owned by this user")
        return _key(stream.read(66).removesuffix(b"\n").decode("ascii"))


def _read(sock, size, deadline):
    data = bytearray(size)
    view = memoryview(data)
    while view:
        left = deadline - monotonic()
        if left <= 0:
            raise TimeoutError("service response timed out")
        sock.settimeout(left)
        count = sock.recv_into(view)
        if not count:
            raise ConnectionError(
                "incomplete service reply, check status before retrying"
            )
        view = view[count:]
    return data


def exchange(target, role, key, message):
    data = encode(message)
    if len(data) > (_MAX_FRAME if role == b"M" else 64 * 1024 + 4096):
        raise ValueError("request is too large")
    header = b"TK01" + role + key + struct.pack("!I", len(data))
    deadline = monotonic() + _DEADLINE
    with socket.create_connection(target, timeout=_DEADLINE) as sock:
        sock.sendall(header)
        sock.sendall(data)
        (size,) = struct.unpack("!I", _read(sock, 4, deadline))
        if not 0 < size <= _MAX_FRAME:
            raise ConnectionError("invalid reply size")
        reply = json.loads(_read(sock, size, deadline))
    if "error" in reply:
        if role == b"C" and reply.get("code") == "result_rejected":
            raise ResultRejected(reply["error"])
        raise RuntimeError(reply["error"])
    return reply


class Remote(Client):
    def __init__(self, address, key):
        self._target = _target(address)
        self._key = key

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        self.close()

    def close(self):
        self._key = None

    def _send(self, role, data):
        if self._key is None:
            raise RuntimeError("client is closed")
        return exchange(self._target, role, self._key, data)

    def _request(self, command):
        return self._send(b"M", command)

    def _wait(self, epoch, timeout_ms):
        self._send(b"W", {"epoch": epoch, "timeout_ms": timeout_ms})


def connect(
    address: str, *, token: str | None = None, token_file: Path | str | None = None
) -> Remote:
    """Connect to an embedded service using exactly one management credential."""
    if (token is None) == (token_file is None):
        raise ValueError("provide exactly one of token and token_file")
    key = read_token(token_file) if token_file is not None else _key(token)
    return Remote(address, key)


def read_export(address: str, *, token: str) -> Export:
    """Attach to a public export without advancing its byte cursor."""
    target = _target(address)

    def read(key, start):
        return exchange(target, b"E", _key(key), {"start": start})["value"]

    return Export(token, read(token, None)["stamp"], read)


def read_watch(address: str, *, token: str, after: str | None = None) -> Watch:
    """Reconnect to one authorized stream using its last installed cursor."""
    target = _target(address)
    _key(token)

    def read(key, request):
        return exchange(target, b"R", _key(key), request)["value"]

    return Watch(token, read, after=after)


def read_snapshot(address: str, *, token: str) -> Snapshot:
    """Connect to an existing public snapshot with only its read credential."""
    target = _target(address)

    def read(key, start, limit):
        return exchange(target, b"V", _key(key), {"start": start, "limit": limit})[
            "value"
        ]

    def detail(key, path, start, limit):
        return exchange(
            target, b"D", _key(key), {"path": path, "start": start, "limit": limit}
        )["value"]

    first = read(token, 0, 1)
    return Snapshot(token, first["stamp"], read, detail=detail)
