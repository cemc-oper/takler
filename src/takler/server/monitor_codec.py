"""Bounded, deterministic monitoring records assembled on a worker thread."""

from __future__ import annotations

import base64
from dataclasses import dataclass
import hashlib
import json
import secrets

from takler.protocol import monitor_v1 as wire
from takler.protocol.full_snapshot_codec import pack_node
from takler.serialization.version import VersionUnavailable
from takler.server.full_snapshot import (
    BLOB_THRESHOLD,
    _ShellHomes,
    _ancestor_context,
    _full_node,
    _service_context,
)
from takler.server.monitor_changes import operations, visible
from takler.server.monitor_facts import scope_guard

# Leave room for the largest legal envelope, including its completion proof.
PAGE_PAYLOAD = (wire.MAX_PAGE_BYTES - 1536) // 4 * 3
NATIVE_ROWS = 256


class BuildFailure(RuntimeError):
    """Safe protocol error code. Never carry the rejected record."""


@dataclass(frozen=True, slots=True)
class Body:
    data: bytes
    count: int
    blob: wire.Blob | None


@dataclass(frozen=True, slots=True)
class Encoded:
    pages: tuple[Body, ...]
    proof: wire.Proof

    def page(self, header, index, next_cursor):
        if not 0 <= index < len(self.pages):
            raise BuildFailure("conflict")
        page = self.pages[index]
        final = index + 1 == len(self.pages)
        return wire.Data(
            **header.batch_address(),
            op="data",
            index=index,
            count=page.count,
            payload=None if page.blob else base64.b64encode(page.data).decode("ascii"),
            blob=page.blob,
            next_cursor=None if final else next_cursor,
            proof=self.proof if final else None,
        )

    def chunk(self, header, index, offset):
        if not 0 <= index < len(self.pages):
            raise BuildFailure("conflict")
        page = self.pages[index]
        if (
            page.blob is None
            or not 0 <= offset < len(page.data)
            or offset % wire.MAX_CHUNK_BYTES
        ):
            raise BuildFailure("conflict")
        part = page.data[offset : offset + wire.MAX_CHUNK_BYTES]
        return wire.Part(
            **header.batch_address(),
            op="part",
            blob=page.blob,
            offset=offset,
            payload=base64.b64encode(part).decode("ascii"),
        )


def _line(record):
    data = (
        json.dumps(
            record, ensure_ascii=False, separators=(",", ":"), allow_nan=False
        ).encode()
        + b"\n"
    )
    if len(data) > wire.MAX_RECORD_BYTES:
        raise BuildFailure("field_too_large")
    if len(data) > wire.MAX_FIELD_BYTES:
        stack = [record]
        while stack:
            item = stack.pop()
            if isinstance(item, dict):
                stack.extend(item.keys())
                stack.extend(item.values())
            elif isinstance(item, (tuple, list)):
                stack.extend(item)
            elif isinstance(item, str) and len(item.encode()) > wire.MAX_FIELD_BYTES:
                raise BuildFailure("field_too_large")
    return data


def _checked_shell(shells, version, row, groups, homes, fact):
    """Reuse only the compact node. Emit each fresh scheduling check in full."""
    key = shells.key(version, row, homes)
    if key is None:
        return None
    packed = shells.cache.get(key)
    if packed is None:
        node = _full_node(version, row.path, groups, monitor=True, homes=homes)
        packed = _line(pack_node(node, groups))[:-1]
        if len(packed) > BLOB_THRESHOLD:
            return None
        shells.cache.put(key, packed)
    # The cache excludes extensions, child lists and active attempts. Keep
    # envelopes, timestamps and cursors out of the cache even across retries.
    observed = _line(fact.record())[:-1]
    data = b'["put",' + packed + b"," + observed + b",null]\n"
    if len(data) <= min(wire.MAX_FIELD_BYTES, wire.MAX_RECORD_BYTES):
        return data
    return None


def _baseline(version, selection):
    stack = [selection.scope_path]
    while stack:
        path = stack.pop()
        yield "put", path, None
        children = version.node(path).children
        if children and (selection.depth is None or visible(selection, children[0])):
            stack.extend(reversed(children))


def records(transfer, selection, *, native=True, cancelled=None):
    """Stream an exact selection from a single pin, including empty deltas."""
    version = transfer.version
    scope = selection.scope_path
    groups = tuple(selection.field_groups)
    yield _line(
        [
            "context",
            _ancestor_context(version, scope) if "parameters" in groups else [],
            _service_context(version) if "service" in groups else None,
            scope_guard(version, scope),
        ]
    )
    changes = (
        _baseline(version, selection)
        if transfer.delta is None
        else operations(transfer.delta, selection, version)
    )
    view = version.native if native else None
    block = []
    held = 0

    def flush():
        nonlocal held
        held = 0
        result = view.monitor_rows(scope, selection.depth, groups, block)
        # Only literal LF is a delimiter. Parameter values may contain other
        # line separators, including U+2028.
        parts = result.split(b"\n")
        if parts[-1] or len(parts) != len(block) + 1:
            raise BuildFailure("internal_error")
        block.clear()
        for item in parts[:-1]:
            yield item + b"\n"

    homes = _ShellHomes(version)
    shells = getattr(transfer, "shell_rows", None) if native else None
    if shells is not None and shells.selection_hash != selection.digest():
        shells = None
    for op, path, before in changes:
        if cancelled is not None and cancelled.is_set():
            raise BuildFailure("cancelled")
        if len(path.encode()) > 4096:
            raise BuildFailure("field_too_large")
        if op == "remove":
            if block:
                yield from flush()
            yield _line(["remove", path, *before])
            continue
        row = version.node(path)
        fact = transfer.evidence.get(row)
        children = row.children
        if (
            children
            and selection.depth is not None
            and not visible(selection, children[0])
        ):
            children = ()
        if (
            view is not None
            and row.simple
            and fact is None
            and len(children) <= NATIVE_ROWS
        ):
            held += len(path) + sum(map(len, children))
            block.append((path, children, row.public_identity[0]))
            if len(block) >= NATIVE_ROWS or held >= PAGE_PAYLOAD:
                yield from flush()
            continue
        if block:
            yield from flush()
        if shells is not None and fact is not None:
            data = _checked_shell(shells, version, row, groups, homes, fact)
            if data is not None:
                yield data
                continue
        record = _full_node(version, path, groups, monitor=True, homes=homes)
        if not children:
            record["child_paths"] = []
        extension = (
            json.loads(row.extension)
            if row.extension is not None and "runtime" in groups
            else None
        )
        yield _line(
            [
                "put",
                pack_node(record, groups),
                fact.record() if fact else None,
                extension,
            ]
        )
    if block:
        yield from flush()


def assemble(lines, *, reserve=None):
    pages = []
    buffer = bytearray()
    digest = hashlib.sha256()
    total = count = items = 0

    def flush():
        nonlocal items
        if buffer:
            pages.append(Body(bytes(buffer), items, None))
            buffer.clear()
            items = 0

    for line in lines:
        size = len(line)
        if size > wire.MAX_RECORD_BYTES:
            raise BuildFailure("field_too_large")
        total += size
        count += 1
        if total > wire.MAX_BATCH_BYTES:
            raise BuildFailure("resource_exhausted")
        if reserve is not None:
            reserve(total)
        digest.update(line)
        if len(buffer) + size > PAGE_PAYLOAD or items == wire.MAX_PAGE_NODES:
            flush()
        if size > PAGE_PAYLOAD:
            pages.append(
                Body(
                    line,
                    1,
                    wire.Blob(
                        blob_id=secrets.token_urlsafe(24),
                        size=size,
                        sha256=hashlib.sha256(line).hexdigest(),
                    ),
                )
            )
        else:
            buffer.extend(line)
            items += 1
    flush()
    return Encoded(
        tuple(pages), wire.Proof(count=count, size=total, sha256=digest.hexdigest())
    )


def build(transfer, selection, *, native=True, cancelled=None, reserve=None):
    try:
        return assemble(
            records(transfer, selection, native=native, cancelled=cancelled),
            reserve=reserve,
        )
    except VersionUnavailable as exc:
        raise BuildFailure("unsupported_projection") from exc
