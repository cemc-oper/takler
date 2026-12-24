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
    _update_digest,
)
from takler.server.monitor_changes import operations, visible
from takler.server.monitor_facts import scope_guard

# Leave room for the largest legal envelope, including its completion proof.
PAGE_PAYLOAD = (wire.MAX_PAGE_BYTES - 1536) // 4 * 3
# Bound projection work separately from wire page packing. The existing
# payload bound still applies to paths and intervening Python records.
NATIVE_ROWS = wire.MAX_PAGE_NODES
NATIVE_CHILDREN = 256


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
        fields = dict(
            **header.batch_address(),
            op="data",
            index=index,
            count=page.count,
            next_cursor=None if final else next_cursor,
            proof=self.proof if final else None,
        )
        if page.blob is None:
            return wire.Data.inline(page.data, **fields)
        return wire.Data(**fields, payload=None, blob=page.blob)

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


def _selected_rows(version, selection, delta):
    if delta is not None:
        for op, path, before in operations(delta, selection, version):
            yield path, None if op == "remove" else version.node(path), before
        return
    if selection.scope_path == "/" and selection.depth is None:
        # The fixed version already stores its shards in tree preorder.
        for row in version.iter_nodes():
            yield row.path, row, None
        return
    stack = [selection.scope_path]
    while stack:
        path = stack.pop()
        row = version.node(path)
        yield path, row, None
        if row.children and (
            selection.depth is None or visible(selection, row.children[0])
        ):
            stack.extend(reversed(row.children))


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
    changes = _selected_rows(version, selection, transfer.delta)
    view = version.native if native else None
    # One None slot per native row. Keep intervening Python records in
    # place so short runs can share a native call without changing order.
    block = []
    slots: list[bytes | None] = []
    held = 0

    def flush():
        nonlocal held
        held = 0
        result = view.monitor_rows(scope, selection.depth, groups, block)
        if cancelled is not None and cancelled.is_set():
            raise BuildFailure("cancelled")
        # Only literal LF is a delimiter. Parameter values may contain other
        # line separators, including U+2028.
        parts = result.split(b"\n")
        if parts[-1] or len(parts) != len(block) + 1:
            raise BuildFailure("internal_error")
        block.clear()
        rows = iter(parts)
        for line in slots:
            yield next(rows) + b"\n" if line is None else line
        slots.clear()

    homes = _ShellHomes(version)
    shells = getattr(transfer, "shell_rows", None) if native else None
    if shells is not None and shells.selection_hash != selection.digest():
        shells = None
    for path, row, before in changes:
        if cancelled is not None and cancelled.is_set():
            raise BuildFailure("cancelled")
        path_bytes = len(path.encode())
        if path_bytes > 4096:
            raise BuildFailure("field_too_large")
        if row is None:
            if block:
                yield from flush()
            yield _line(["remove", path, *before])
            continue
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
            and len(children) <= NATIVE_CHILDREN
        ):
            weight = path_bytes + sum(len(child.encode()) for child in children)
            if block and held + weight > PAGE_PAYLOAD:
                yield from flush()
            held += weight
            block.append((path, children, row.public_identity[0]))
            slots.append(None)
            if len(slots) >= NATIVE_ROWS or held >= PAGE_PAYLOAD:
                yield from flush()
            continue
        data = None
        if shells is not None and fact is not None:
            data = _checked_shell(shells, version, row, groups, homes, fact)
        if data is None:
            record = _full_node(version, path, groups, monitor=True, homes=homes)
            if not children:
                record["child_paths"] = []
            extension = (
                json.loads(row.extension)
                if row.extension is not None and "runtime" in groups
                else None
            )
            data = _line(
                [
                    "put",
                    pack_node(record, groups),
                    fact.record() if fact else None,
                    extension,
                ]
            )
        if block and held + len(data) > PAGE_PAYLOAD:
            yield from flush()
        if not block:
            yield data
        else:
            slots.append(data)
            held += len(data)
            if len(slots) >= NATIVE_ROWS:
                yield from flush()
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
        _update_digest(digest, line)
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
