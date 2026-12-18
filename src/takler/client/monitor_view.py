"""Immutable views of Monitor v1, independent of the live scheduling core."""

from __future__ import annotations

from collections.abc import Callable, Iterator, Mapping
from dataclasses import dataclass, field
from hashlib import sha256
import json
from types import MappingProxyType

from takler.exceptions import QueryResponseError, ServerResponseError
from takler.protocol import monitor_v1 as wire
from takler.protocol.full_snapshot_codec import unpack_node
from . import _monitor_records as records
from ._monitor_records import check


@dataclass(frozen=True, slots=True)
class MonitorCheck:
    reason: str
    tree: int
    checked_at: str
    completion: bool | None


@dataclass(frozen=True, slots=True)
class MonitorNode:
    """One immutable row. Materialized dictionaries are detached copies."""

    path: str
    parent_path: str | None
    child_paths: tuple[str, ...]
    name: str
    node_kind: str
    type_id: str
    status: str
    suspended: bool
    definition_generation: str | None
    attempt_id: str | None
    submission_unknown: bool
    last_check: MonitorCheck | None
    _groups: tuple[str, ...] = field(repr=False)
    _data: bytes = field(repr=False)
    _size: int = field(repr=False)

    def record(self) -> dict:
        return unpack_node(json.loads(self._data)[1], self._groups)

    @property
    def groups(self) -> dict:
        return self.record()["groups"]

    @property
    def extension(self) -> dict | None:
        return json.loads(self._data)[3]


# A change to a single leaf copies one bucket and the small tuple of buckets.
# No overlay chains retain retired versions. Structural edits rebuild ranks.
_BUCKETS = 512
_EMPTY = MappingProxyType({})


@dataclass(frozen=True, slots=True)
class _Nodes(Mapping[str, MonitorNode]):
    shards: tuple[Mapping[str, MonitorNode], ...]
    order: tuple[str, ...]

    def __getitem__(self, path):
        return self.shards[hash(path) % _BUCKETS][path]

    def __iter__(self):
        return iter(self.order)

    def __len__(self):
        return len(self.order)


@dataclass(frozen=True, slots=True)
class MonitorView:
    """An installed selection. All local lookups use this exact version."""

    session_id: str = field(repr=False)
    monitor_id: str = field(repr=False)
    selection_hash: str
    scope_path: str
    depth: int | None
    field_groups: tuple[str, ...]
    position: wire.Position
    as_of: str
    nodes: _Nodes = field(repr=False)
    flow_generations: Mapping[str, str] = field(repr=False)
    estimated_bytes: int
    changed_paths: tuple[str, ...] = field(repr=False)
    removed_paths: tuple[str, ...] = field(repr=False)
    _ranks: Mapping[str, int] = field(repr=False)
    _context: bytes = field(repr=False)

    @property
    def ordered_paths(self) -> tuple[str, ...]:
        return self.nodes.order

    def get(self, path: str) -> MonitorNode | None:
        return self.nodes.get(path)

    @property
    def service(self) -> dict | None:
        return json.loads(self._context)[2]

    @property
    def scope_guard(self) -> str | None:
        return json.loads(self._context)[3]

    @property
    def ancestor_context(self) -> list[dict]:
        return json.loads(self._context)[1]

    def parameter_sources(self, path: str) -> Iterator[dict]:
        """Yield every visible parameter source, nearest first."""
        if "parameters" not in self.field_groups:
            raise QueryResponseError("unsupported_capability")
        node = self.nodes[path]
        while True:
            yield dict(source_path=node.path, **node.groups["parameters"])
            if node.path == self.scope_path:
                break
            node = self.nodes[node.parent_path]
        yield from self.ancestor_context

    def parameters(self, path: str) -> dict[str, dict]:
        """Resolve a name once. Even null and redacted entries shadow parents."""
        result = {}
        for source in self.parameter_sources(path):
            for group in ("user", "generated"):
                for item in source[group]:
                    result.setdefault(item["name"], item)
        return result

    def iter_records(self) -> Iterator[bytes]:
        """Emit this public view in preorder, without session or paging data."""
        yield self._context
        for path in self.ordered_paths:
            yield self.nodes[path]._data


def _budget(ok):
    if not ok:
        raise QueryResponseError("resource_exhausted", "monitor view exceeds budget")


class _Draft:
    def __init__(self, selection, header, previous):
        self.scope = selection.scope_path
        self.depth = selection.depth
        self.groups = tuple(selection.field_groups)
        self.columns = tuple(g for g in self.groups if g not in ("summary", "service"))
        self.header = header
        self.previous = previous
        self.removed = set()
        self.updated = {}
        self.context = None
        self.dirty = {}
        self.structural = previous is None
        self.shards = previous.nodes.shards if previous else (_EMPTY,) * _BUCKETS
        self.count = len(previous.nodes) if previous else 0
        self.size = previous.estimated_bytes - len(previous._context) if previous else 0
        self.held = previous.estimated_bytes if previous else 0
        check(header.selection_hash == selection.digest(), "selection mismatch")
        if previous is None:
            check(header.source is None, "missing baseline")
        else:
            check(
                (
                    header.session_id,
                    header.monitor_id,
                    header.selection_hash,
                    header.source,
                )
                == (
                    previous.session_id,
                    previous.monitor_id,
                    previous.selection_hash,
                    previous.position,
                ),
                "nonconsecutive monitor batch",
            )

    def _get(self, path):
        index = hash(path) % _BUCKETS
        return self.dirty.get(index, self.shards[index]).get(path)

    def _bucket(self, path):
        index = hash(path) % _BUCKETS
        if index not in self.dirty:
            self.dirty[index] = dict(self.shards[index])
        return self.dirty[index]

    def _remove(self, path, generation, attempt):
        check(self.previous is not None and not self.updated, "late removal")
        records.path_in(path, self.scope, self.depth)
        node = self._get(path)
        check(
            node
            and (node.definition_generation, node.attempt_id) == (generation, attempt),
            "wrong removal identity",
        )
        stack = [node]
        while stack:
            old = stack.pop()
            self.removed.add(old.path)
            self.size -= old._size
            self.count -= 1
            del self._bucket(old.path)[old.path]
            for child in old.child_paths:
                value = self._get(child)
                check(value is not None, "overlapping removals")
                stack.append(value)

    def _put(self, packed, fact, extension, data):
        check(type(packed) is list and len(packed) == 5)
        path, parent, children, summary, _ = packed
        records.path_in(path, self.scope, self.depth)
        check(path not in self.updated, "duplicate path")
        unknown = records.validate(
            packed, fact, extension, self.columns, self.header.target.tree
        )
        check(path == self.scope or self._get(parent) is not None, "missing parent")
        if children:
            check(len(set(children)) == len(children), "duplicate child")
            for child in children:
                records.path_in(child, self.scope, self.depth)
                check(records.parent(child) == path, "wrong child")
        own = self._get(path)
        if own is not None:
            check(
                (own.definition_generation, own.attempt_id, own.node_kind, own.type_id)
                == (summary[5], summary[6], summary[1], summary[2]),
                "missing removal",
            )
            self.size -= own._size
        else:
            self.count += 1
        children = tuple(children)
        if not self.structural:
            before = own or self.previous.get(path)
            if (
                before is None
                or before.child_paths != children
                or before.node_kind != summary[1]
                or before.definition_generation != summary[5]
            ):
                self.structural = True
        # Bound both decoded records and the temporary coexistence of old and new views.
        size = (
            len(data)
            + 512
            + len(path.encode())
            + sum(len(p.encode()) for p in children)
        )
        self.size += size
        self.held += size
        _budget(self.held <= wire.MAX_ASSEMBLED_BYTES)
        node = MonitorNode(
            path,
            parent,
            children,
            *summary,
            unknown,
            MonitorCheck(*fact) if fact is not None else None,
            self.groups,
            data,
            size,
        )
        self._bucket(path)[path] = node
        self.updated[path] = None

    def consume(self, line):
        op, value, a, b = records.parse(line)
        if self.context is None:
            check(op == "context", "missing context")
            records.context(value, a, b, self.groups, self.scope)
            self.context = line
            self.size += len(line)
            self.held += len(line)
            _budget(self.held <= wire.MAX_ASSEMBLED_BYTES)
        elif op == "remove":
            self._remove(value, a, b)
        elif op == "put":
            self._put(value, a, b, line)
        else:
            check(False, "unknown monitor operation")

    def _index(self):
        if not self.structural and self.removed.issubset(self.updated):
            last = -1
            for path in self.updated:
                rank = self.previous._ranks[path]
                check(rank > last, "out of order update")
                last = rank
            return (
                self.previous.ordered_paths,
                self.previous._ranks,
                self.previous.flow_generations,
            )
        # Canonical parent links and sibling uniqueness make cycles impossible.
        ranks = {}
        generations = {}
        stack = [self.scope]
        updates = iter(self.updated)
        while stack:
            path = stack.pop()
            node = self._get(path)
            check(node is not None, "missing child")
            if node.definition_generation is not None:
                flow = "/" + path.split("/", 2)[1]
                generation = generations.setdefault(flow, node.definition_generation)
                check(generation == node.definition_generation, "wrong flow generation")
            if path in self.updated:
                check(next(updates, None) == path, "target preorder mismatch")
            ranks[path] = len(ranks)
            stack.extend(reversed(node.child_paths))
        check(
            len(ranks) == self.count and next(updates, None) is None,
            "unlinked monitor node",
        )
        return tuple(ranks), MappingProxyType(ranks), MappingProxyType(generations)

    def finish(self):
        order, ranks, generations = self._index()
        buckets = list(self.shards)
        for index, bucket in self.dirty.items():
            buckets[index] = MappingProxyType(bucket)
        header = self.header
        return MonitorView(
            header.session_id,
            header.monitor_id,
            header.selection_hash,
            self.scope,
            self.depth,
            self.groups,
            header.target,
            header.as_of,
            _Nodes(tuple(buckets), order),
            generations,
            self.size,
            tuple(self.updated) if self.previous else order,
            tuple(sorted(self.removed)),
            ranks,
            self.context,
        )


def _reply(call, request, expected):
    reply = call(request)
    if isinstance(reply, wire.Error):
        raise QueryResponseError(reply.code)
    check(
        isinstance(reply, expected)
        and request.batch_address() == reply.batch_address(),
        "wrong monitor batch",
    )
    return reply


def _blob(call, address, blob):
    result = bytearray()
    while len(result) < blob.size:
        req = wire.Chunk(
            **address, op="chunk", blob_id=blob.blob_id, offset=len(result)
        )
        reply = _reply(call, req, wire.Part)
        check(reply.blob == blob and reply.offset == len(result), "wrong chunk offset")
        part = wire.payload_bytes(reply.payload, wire.MAX_CHUNK_BYTES)
        check(
            len(part) == min(wire.MAX_CHUNK_BYTES, blob.size - len(result)),
            "truncated chunk",
        )
        result.extend(part)
    check(
        len(result) == blob.size and sha256(result).hexdigest() == blob.sha256,
        "wrong blob proof",
    )
    return bytes(result)


def receive_batch(
    header: wire.Batch,
    selection: wire.Selection,
    call: Callable[[wire.Document], wire.Document],
    previous: MonitorView | None = None,
    *,
    progress: Callable[[int, int, int], None] | None = None,
) -> tuple[MonitorView, wire.Ack]:
    """Return a fully validated view and its unsent acknowledgement together.

    The caller must publish the view before sending the acknowledgement.
    Failed pages never mutate the installed view or retain an overlay.
    """
    try:
        draft = _Draft(selection, header, previous)
        address = header.batch_address()
        cursor = header.cursor
        digest = sha256()
        index = count = size = 0
        while True:
            request = wire.Page(**address, op="page", cursor=cursor)
            page = _reply(call, request, wire.Data)
            check(page.index == index, "wrong page number")
            if page.blob:
                _budget(size + page.blob.size <= wire.MAX_BATCH_BYTES)
                _budget(draft.held + page.blob.size <= wire.MAX_ASSEMBLED_BYTES)
                data = _blob(call, address, page.blob)
            else:
                data = wire.payload_bytes(page.payload, wire.MAX_PAGE_BYTES)
            size += len(data)
            _budget(size <= wire.MAX_BATCH_BYTES)
            digest.update(data)
            check(
                data.endswith(b"\n") and data.count(b"\n") == page.count,
                "page line count",
            )
            for line in data.split(b"\n")[:-1]:
                draft.consume(line + b"\n")
            count += page.count
            index += 1
            if progress:
                progress(index, count, size)
            if page.next_cursor is None:
                break
            check(page.next_cursor != cursor, "repeated cursor")
            cursor = page.next_cursor
        proof = wire.Proof(count=count, size=size, sha256=digest.hexdigest())
        check(proof == page.proof, "wrong batch proof")
        view = draft.finish()
        return view, wire.Ack(**address, op="ack", position=header.target, proof=proof)
    except (ValueError, TypeError, KeyError, IndexError, OverflowError, RecursionError):
        raise ServerResponseError("invalid monitor batch") from None
