"""Bounded, fixed-version full detail snapshots for QueryDocument v1."""

from __future__ import annotations

import asyncio
import base64
from collections import OrderedDict
import gc
import hashlib
import hmac
import json
import secrets
import struct
import sys
import threading
import time
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Any

from takler.core.state import NodeStatus
from takler.protocol.query_v1 import (
    GROUPS,
    CancelFullSnapshotReply,
    CancelFullSnapshotRequest,
    FailureReply,
    FullSnapshotChunk,
    FullSnapshotChunkRequest,
    FullSnapshotPage,
    FullSnapshotRequest,
    decode_query_document,
    encode_query_document,
)
from takler.protocol.full_snapshot_codec import pack_node
from takler.serialization.version import StateVersion, VersionUnavailable
from takler.server.query_service import _utc

IDLE_SECONDS = 300
ABSOLUTE_SECONDS = 900
MAX_LEASES = 4
MAX_OWNER_LEASES = 2
MAX_WORKERS = 2
MAX_WAITING = 2
MAX_RETAINED_BYTES = 1536 * 1024 * 1024
MAX_NODE_CACHE_BYTES = 192 * 1024 * 1024
MAX_NODE_CACHE_ENTRIES = 131_072
MAX_ENCODED_BYTES = 512 * 1024 * 1024
MAX_PAGE_BYTES = 262_144
PAGE_TARGET_BYTES = 230_000
COMPACT_PAGE_TARGET_BYTES = 160_000
NATIVE_MIN_PATHS = 4096
NATIVE_BLOCK = 128
COMPACT_PUBLIC_MEDIAN_BYTES = 1600
MAX_FIELD_BYTES = 16 * 1024 * 1024
BLOB_THRESHOLD = 32_768
CHUNK_BYTES = 65_536
_HASH_UPDATE_BYTES = 2047
GC_TUNE_MIN_PATHS = 50_000
GC_TUNE_ALLOCATIONS = 16_000
GC_TUNE_OLD_SCAN = 1000

_gc_tune_lock = threading.Lock()
_gc_tune_users = 0
_gc_tune_previous: tuple[int, int, int] | None = None
_gc_tune_applied: tuple[int, int, int] | None = None


def _has_incremental_gc() -> bool:
    # CPython 3.14.0-3.14.4 uses an incremental old-generation collector.
    # Later 3.14 releases restored the earlier generational collector.
    return sys.implementation.name == "cpython" and (3, 14, 0) <= sys.version_info[
        :3
    ] < (3, 14, 5)


def _acquire_large_snapshot_gc() -> bool:
    """Limit automatic scans between explicit young collections on large pages."""
    global _gc_tune_users, _gc_tune_previous, _gc_tune_applied
    if not _has_incremental_gc() or not gc.isenabled():
        return False
    with _gc_tune_lock:
        if _gc_tune_users:
            _gc_tune_users += 1
            return True
        previous = gc.get_threshold()
        if previous[0] == 0 or previous[1] >= GC_TUNE_OLD_SCAN:
            return False
        # Building and decoding a page in one interpreter can trigger several
        # incremental scans before the worker's next young collection. Leave
        # room for both readers without lowering a larger host threshold.
        applied = (max(previous[0], GC_TUNE_ALLOCATIONS), GC_TUNE_OLD_SCAN, previous[2])
        gc.set_threshold(*applied)
        _gc_tune_previous = previous
        _gc_tune_applied = applied
        _gc_tune_users = 1
        return True


def _release_large_snapshot_gc() -> None:
    global _gc_tune_users, _gc_tune_previous, _gc_tune_applied
    with _gc_tune_lock:
        _gc_tune_users -= 1
        if _gc_tune_users:
            return
        if gc.get_threshold() == _gc_tune_applied:
            gc.set_threshold(*_gc_tune_previous)
        _gc_tune_previous = None
        _gc_tune_applied = None


def _error(code: str, message: str) -> FailureReply:
    return FailureReply(kind="error", schema_version=1, code=code, message=message)


def _canonical(record: dict) -> bytes:
    return json.dumps(
        record,
        ensure_ascii=False,
        separators=(",", ":"),
        sort_keys=True,
        allow_nan=False,
    ).encode("utf-8")


def _parameter_items(items: list[dict], source: str) -> list[dict]:
    result = []
    for item in items:
        value = item.get("value")
        record = {"name": item["name"], "source_path": source}
        if value == "<redacted>":
            record["redacted"] = True
        else:
            record["value"] = value
            record["redacted"] = False
        result.append(record)
    return result


def _ancestor_context(version: StateVersion, scope: str) -> list[dict]:
    return [
        {
            "source_path": item["source_path"],
            "user": _parameter_items(item["user"], item["source_path"]),
            "generated": _parameter_items(item["generated"], item["source_path"]),
        }
        for item in version.public_node(scope)["ancestor_context"]
    ]


def _service_context(version: StateVersion) -> dict:
    root = version.public_node("/")
    return {
        **root["server_status"],
        "generated_defaults": _parameter_items(root["generated_parameters"], "/"),
    }


class _ShellHomes:
    """Memoize the nearest public TAKLER_HOME for one pinned projection."""

    def __init__(self, version: StateVersion):
        self.version = version
        self.values = {}

    def inherited(self, version, parent):
        if version is not self.version:
            raise ValueError("different shell projection version")
        # Walk even beyond an explicit home. An unavailable ancestor must
        # still reject the projection, as it does for public_node().
        lineage = []
        while parent is not None and parent not in self.values:
            row = version.node(parent)
            if row.public is None:
                raise VersionUnavailable("unsupported_plugin_detail")
            # The native plain-row capture excludes user parameters.
            # Still traverse every ancestor and reject unavailable records.
            item = None
            if not row.simple:
                source = json.loads(row.public)
                item = next(
                    (
                        p
                        for p in source["user_parameters"]
                        if p["name"] == "TAKLER_HOME"
                    ),
                    None,
                )
            lineage.append((parent, item))
            parent = row.parent
        home = self.values.get(parent)
        for path, item in reversed(lineage):
            if item is not None:
                home = item["value"]
            # Bound temporary references. Never retain decoded parent records
            # or a giant parameter from a plugin in the worker.
            if len(self.values) >= 1024:
                self.values.clear()
            if home is None or isinstance(home, str) and len(home) <= 1024:
                self.values[path] = home
        return home


def _full_node(
    version: StateVersion,
    path: str,
    groups: tuple[str, ...],
    *,
    monitor=False,
    homes: _ShellHomes | None = None,
) -> dict:
    row = version.node(path)
    if row.definition == b"{}" and row.runtime == b"{}":
        raise VersionUnavailable("unsupported_plugin_detail")
    # Built-in non-shell records already contain every field this projection
    # reads. Walking and decoding ancestors for each of 100k nodes repeats the
    # same work; only shell paths need the inherited TAKLER_HOME derivation.
    own_public = json.loads(row.public) if row.public is not None else None
    if own_public is None:
        raise VersionUnavailable("unsupported_plugin_detail")
    if own_public["type_id"] in {
        "takler.bunch",
        "takler.flow",
        "takler.container",
        "takler.task",
    }:
        public = own_public
        public["generated_parameters"] = [
            value
            for value in public.get("generated_parameters", [])
            if value["name"] not in {"TAKLER_JOB", "TAKLER_JOBOUT"}
        ]
    elif own_public["type_id"] == "takler.shell" and homes is not None:
        public = own_public
        public["generated_parameters"] = version.generated_parameters(
            path, public, homes.inherited(version, row.parent)
        )
    else:
        public = version.public_node(path)
    if not public["type_id"].startswith("takler.") and not (
        monitor and row.extension is not None
    ):
        raise VersionUnavailable("unsupported_plugin_detail")
    state = public["state"]
    status = NodeStatus(state["status"]).name
    record = {
        "path": path,
        "parent_path": row.parent,
        "child_paths": list(row.children),
        "summary": {
            "name": public["name"],
            "node_kind": public["node_kind"],
            "type_id": public["type_id"],
            "status": status,
            "suspended": state["suspended"],
            "definition_generation": public.get("definition_generation"),
            "attempt_id": public.get("attempt_id"),
        },
        "groups": {},
    }
    result = record["groups"]
    if "definition" in groups:
        definition = json.loads(row.definition)
        result["definition"] = {
            key: (
                public.get("script_path")
                if key == "script_path"
                else definition.get(key)
            )
            for key in (
                "trigger",
                "complete_trigger",
                "script_path",
                "times",
                "repeat",
                "events",
                "meters",
                "limits",
                "in_limits",
            )
        }
    if "parameters" in groups:
        result["parameters"] = {
            "user": _parameter_items(public["user_parameters"], path),
            "generated": _parameter_items(public["generated_parameters"], path),
        }
    if "runtime" in groups:
        runtime = json.loads(row.runtime)
        result["runtime"] = {
            key: public.get(key)
            for key in (
                "begun",
                "calendar",
                "task_id",
                "try_no",
                "attempt_id",
                "submitted_at",
                "started_at",
                "ended_at",
                "aborted_reason",
                "submission_unknown_reason",
                "events",
                "meters",
                "limits",
                "repeat",
            )
        }
        result["runtime"]["status"] = status
        result["runtime"]["event_values"] = runtime.get("event_values", {})
        result["runtime"]["meter_values"] = runtime.get("meter_values", {})
        result["runtime"]["limit_usage"] = runtime.get("limit_usage", {})
        result["runtime"]["time_free"] = runtime.get("time_free", {})
        result["runtime"]["repeat_value"] = runtime.get("repeat_value")
        result["runtime"]["trigger_free"] = runtime.get("trigger_free")
        result["runtime"]["complete_trigger_free"] = runtime.get(
            "complete_trigger_free"
        )
    if "artifacts" in groups:
        current = public.get("attempt_id") is not None
        result["artifacts"] = {
            "job_ref": {"path": public["job_path"], "origin": "current"}
            if public.get("job_path")
            else None,
            "jobout_ref": {"path": public["jobout_path"], "origin": "current"}
            if public.get("jobout_path")
            else None,
            "orvix_info_path": public.get("orvix_info_path"),
            "not_applicable": public["node_kind"] != "task",
        }
        for name, ref in (("TAKLER_JOB", "job_ref"), ("TAKLER_JOBOUT", "jobout_ref")):
            if result["artifacts"][ref] is None:
                candidate = next(
                    (
                        p["value"]
                        for p in public["generated_parameters"]
                        if p["name"] == name
                    ),
                    None,
                )
                if candidate and candidate != "<redacted>":
                    result["artifacts"][ref] = {
                        "path": candidate,
                        "origin": "current" if current else "anticipated",
                    }
    return record


def _paths(version: StateVersion, scope: str, depth: int | None) -> tuple[str, ...]:
    version.node(scope)
    level = 0 if scope == "/" else scope.count("/")
    prefix = scope.rstrip("/") + "/"
    return tuple(
        row.path
        for row in version.iter_nodes()
        if (row.path == scope or scope == "/" or row.path.startswith(prefix))
        and (
            depth is None
            or (0 if row.path == "/" else row.path.count("/")) - level <= depth
        )
    )


def _page_target(version: StateVersion, paths: tuple[str, ...]) -> int:
    """Use smaller pages when public records are compact enough to stay within
    the 100k standard-tree request budget. Wide records keep full-size pages.
    """
    sizes = sorted(len(version.node(path).public or b"") for path in paths[:64])
    if sizes and sizes[len(sizes) // 2] <= COMPACT_PUBLIC_MEDIAN_BYTES:
        return COMPACT_PAGE_TARGET_BYTES
    return PAGE_TARGET_BYTES


def _pointer_value(value: Any, pointer: str):
    for part in pointer.split("/")[1:]:
        part = part.replace("~1", "/").replace("~0", "~")
        value = value[int(part)] if isinstance(value, list) else value[part]
    return value


class _NodeCache:
    """Optional byte-only LRU; never retain a version or decoded object.

    Keep both keys and values atomic. Per-row metadata/value tuples turn a
    large warm cache into a long-lived graph that the collector must traverse
    while full workers and the event loop share the interpreter.
    """

    def __init__(self):
        self.entries = OrderedDict()
        self.bytes = self.peak_bytes = 0
        self.limit = MAX_NODE_CACHE_BYTES
        self.closed = False
        self.lock = threading.Lock()

    def resize(self, available):
        with self.lock:
            self.limit = (
                0 if self.closed else min(MAX_NODE_CACHE_BYTES, max(0, available))
            )
            self._trim()

    def _trim(self):
        while self.entries and (
            self.bytes > self.limit or len(self.entries) > MAX_NODE_CACHE_ENTRIES
        ):
            key, raw = self.entries.popitem(last=False)
            self.bytes -= self._size(key, raw)

    @staticmethod
    def _size(key, raw):
        # Include an allowance for the dictionary and linked LRU entry.
        return sys.getsizeof(key) + sys.getsizeof(raw) + 256

    def get(self, key):
        with self.lock:
            entry = self.entries.get(key)
            if entry is not None:
                self.entries.move_to_end(key)
                return entry
        return None

    def put(self, key, raw):
        size = self._size(key, raw)
        with self.lock:
            if (
                self.closed
                or size > self.limit
                or key in self.entries
                or MAX_NODE_CACHE_ENTRIES <= 0
            ):
                return
            while self.entries and (
                self.bytes + size > self.limit
                or len(self.entries) >= MAX_NODE_CACHE_ENTRIES
            ):
                old_key, old_raw = self.entries.popitem(last=False)
                self.bytes -= self._size(old_key, old_raw)
            self.entries[key] = raw
            self.bytes += size
            self.peak_bytes = max(self.peak_bytes, self.bytes)

    def close(self):
        with self.lock:
            self.closed = True
            self.entries.clear()
            self.bytes = self.limit = 0

    def info(self):
        with self.lock:
            return dict(
                bytes=self.bytes,
                peak_bytes=self.peak_bytes,
                entries=len(self.entries),
                limit=self.limit,
                closed=self.closed,
            )


def _update_digest(digest, data: bytes) -> None:
    """Feed identical bytes while avoiding a lock handoff for each wide row.

    CPython can release the GIL on a 2048-byte hashlib update. Repeated
    handoffs from a projection worker to a busy scheduler can stall a first
    page. Keep ordinary updates allocation-free and slice wide rows in place.
    """
    if len(data) <= _HASH_UPDATE_BYTES:
        digest.update(data)
        return
    view = memoryview(data)
    for offset in range(0, len(view), _HASH_UPDATE_BYTES):
        digest.update(view[offset : offset + _HASH_UPDATE_BYTES])


def _node_cache_key(lease, row):
    if (
        type(row.public) is not bytes
        or type(row.definition) is not bytes
        or type(row.runtime) is not bytes
        or type(row.path) is not str
        or (row.parent is not None and type(row.parent) is not str)
        or type(row.children) is not tuple
        or row.children
        or len(row.public) + len(row.definition) + len(row.runtime) > BLOB_THRESHOLD
    ):
        return None
    # The lease prefix binds owner and ordered field groups once per stream.
    # Lengths and the parent-presence flag keep all content boundaries distinct.
    prefix = getattr(lease, "node_cache_prefix", None)
    if prefix is None:
        prefix = hashlib.sha256(_canonical([lease.owner, lease.groups])).digest()
    path = row.path.encode("utf-8")
    parent = row.parent.encode("utf-8") if row.parent is not None else b""
    digest = hashlib.sha256(prefix)
    digest.update(
        struct.pack(
            "!BIIIII",
            row.parent is not None,
            len(path),
            len(parent),
            len(row.public),
            len(row.definition),
            len(row.runtime),
        )
    )
    _update_digest(digest, path)
    _update_digest(digest, parent)
    _update_digest(digest, row.public)
    _update_digest(digest, row.definition)
    _update_digest(digest, row.runtime)
    return digest.digest()


class _ShellRows:
    """Bind immutable shell projections to one monitor selection and owner."""

    def __init__(self, cache, owner, selection_hash, cwd):
        self.cache = cache
        self.selection_hash = selection_hash
        self.node_cache_prefix = hashlib.sha256(
            _canonical(["monitor.shell", owner, selection_hash, cwd])
        ).digest()

    def key(self, version, row, homes):
        if (
            not self.cache.limit
            or row.extension is not None
            or row.public_identity[1] is not None
            or row.summary_encoding is None
            or row.summary_encoding.type_id != "takler.shell"
        ):
            return None
        key = _node_cache_key(self, row)
        if key is None:
            return None
        home = homes.inherited(version, row.parent)
        if home is not None and (not isinstance(home, str) or len(home) > 1024):
            return None
        return hashlib.sha256(
            key + (b"null" if home is None else _canonical(home))
        ).digest()


def _plain_task(row):
    return (
        row.simple
        and not row.children
        and row.public is not None
        and row.summary_encoding is not None
        and row.summary_encoding.type_id == "takler.task"
        and row.summary_encoding.path == row.path
        and row.summary_encoding.data is row.summary
        and row.parent == (row.path.rpartition("/")[0] or "/")
        and not (row.definition == b"{}" and row.runtime == b"{}")
        and row.public_identity[1] is None
        and row.extension is None
    )


def _compact_tasks(lease, start, native):
    """Project a bounded block of plain leaves with the pinned Core encoder.

    The monitor and full-snapshot protocols use the same compact node row.
    Strip only the monitor envelope, checking the path and the absence of
    scheduling observations and extensions. The snapshot still owns page
    boundaries, canonical serialization, content keys and completion proofs.
    """
    block = []
    for path in lease.paths[start : start + NATIVE_BLOCK]:
        source = lease.version.node(path)
        if _plain_task(source) and len(path.encode()) <= 4096:
            block.append((path, (), source.public_identity[0]))
    if not block:
        return {}
    encoded = native.monitor_rows(lease.scope, lease.depth, lease.groups, block)
    lines = encoded.split(b"\n")
    if lines.pop() or len(lines) != len(block):
        raise ValueError("invalid native snapshot row count")
    result = {}
    for (path, _, _), line in zip(block, lines, strict=True):
        kind, row, fact, extra = json.loads(line)
        if (
            kind != "put"
            or not isinstance(row, list)
            or len(row) != 5
            or row[0] != path
            or fact is not None
            or extra is not None
        ):
            raise ValueError("invalid native snapshot row")
        raw = _canonical(row)
        if len(raw) <= BLOB_THRESHOLD:
            result[path] = raw
    return result


def _encode_full_page(page: FullSnapshotPage, rows: list[bytes]) -> bytes:
    """Join internally encoded rows without decoding their nested containers.

    The page validates the envelope and every row path using lightweight path
    rows. Canonical compact rows come from pack_node, validated native leaf
    blocks, or the immutable cache they populate. Public page() still decodes
    the complete wire document into an independent, fully populated model.
    """
    if len(rows) != len(page.nodes):
        raise ValueError("full snapshot row count mismatch")
    values = page.model_dump(mode="json", exclude_unset=True, exclude={"nodes"})
    parts = []
    for name in type(page).model_fields:
        if name == "nodes":
            value = b"[" + b",".join(rows) + b"]"
        elif name in values:
            value = json.dumps(
                values[name], ensure_ascii=False, separators=(",", ":"), allow_nan=False
            ).encode("utf-8")
        else:
            continue
        parts.append(json.dumps(name).encode("ascii") + b":" + value)
    return b"{" + b",".join(parts) + b"}"


@dataclass
class _Lease:
    owner: str
    snapshot_id: str
    selection_hash: str
    version: StateVersion
    scope: str
    depth: int | None
    groups: tuple[str, ...]
    paths: tuple[str, ...]
    created: float
    used: float
    reserved_bytes: int
    page_target_bytes: int = PAGE_TARGET_BYTES
    next_offset: int = 0
    next_page: int = 0
    total_bytes: int = 0
    payload_bytes: int = 0
    digest: Any = field(default_factory=hashlib.sha256)
    last_page: bytes | None = None
    blobs: dict[str, tuple[str, str, int, str]] = field(default_factory=dict)
    lock: asyncio.Lock = field(default_factory=asyncio.Lock)
    expiry_handle: asyncio.TimerHandle | None = None
    gc_tuned: bool = False
    node_cache_prefix: bytes = field(init=False)

    def __post_init__(self):
        self.node_cache_prefix = hashlib.sha256(
            _canonical([self.owner, self.groups])
        ).digest()


class FullSnapshotService:
    """Retain one immutable root and emit bounded, digest-checked pages."""

    def __init__(self, query_service):
        self.parent = query_service
        self._leases: dict[str, _Lease] = {}
        self._lock = asyncio.Lock()
        self._workers = asyncio.Semaphore(MAX_WORKERS)
        self._waiting = 0
        self._node_cache = _NodeCache()

    def shell_rows(self, owner, selection_hash, cwd):
        # Deltas and snapshots share the existing optional LRU and its byte cap.
        return _ShellRows(self._node_cache, owner, selection_hash, cwd)

    def _cache_budget(self, additional=0):
        self._node_cache.resize(
            MAX_RETAINED_BYTES
            - additional
            - sum(lease.reserved_bytes for lease in self._leases.values())
        )

    def _purge(self):
        now = time.monotonic()
        for key, lease in list(self._leases.items()):
            if (
                now - lease.used >= IDLE_SECONDS
                or now - lease.created >= ABSOLUTE_SECONDS
            ):
                self._drop(key)
            else:
                self._schedule_expiry(lease)

    def _drop(self, key: str) -> None:
        lease = self._leases.pop(key, None)
        if lease is not None and lease.expiry_handle is not None:
            lease.expiry_handle.cancel()
        if lease is not None and lease.gc_tuned:
            lease.gc_tuned = False
            _release_large_snapshot_gc()
        self._cache_budget()

    def close(self) -> None:
        """Release retained leases and process-wide GC tuning at shutdown."""
        for key in tuple(self._leases):
            self._drop(key)
        self._node_cache.close()

    def _schedule_expiry(self, lease: _Lease) -> None:
        if lease.expiry_handle is not None:
            lease.expiry_handle.cancel()
        deadline = min(lease.used + IDLE_SECONDS, lease.created + ABSOLUTE_SECONDS)
        lease.expiry_handle = asyncio.get_running_loop().call_later(
            max(0.001, deadline - time.monotonic()), self._purge
        )

    def _selection_hash(self, owner: str, request: FullSnapshotRequest) -> str:
        selection = [owner, request.scope_path, request.depth, request.field_groups]
        return hashlib.sha256(
            json.dumps(selection, separators=(",", ":")).encode()
        ).hexdigest()

    def _cursor(self, lease: _Lease, page: int) -> str:
        data = f"{lease.snapshot_id}.{page}".encode()
        mac = hmac.new(
            self.parent._key, data + lease.owner.encode(), hashlib.sha256
        ).digest()
        return base64.urlsafe_b64encode(data + b"." + mac).decode().rstrip("=")

    def _check_cursor(self, lease: _Lease, cursor: str, page: int) -> bool:
        return hmac.compare_digest(cursor, self._cursor(lease, page))

    async def _bounded(self, fn, *args):
        async with self._lock:
            if self._waiting >= MAX_WORKERS + MAX_WAITING:
                raise MemoryError("snapshot worker queue is full")
            self._waiting += 1
        try:
            async with self._workers:
                task = asyncio.create_task(asyncio.to_thread(fn, *args))
                try:
                    return await asyncio.shield(task)
                except asyncio.CancelledError:
                    await task  # worker completion and cleanup precede cancellation
                    raise
        finally:
            async with self._lock:
                self._waiting -= 1

    async def page(self, request: FullSnapshotRequest):
        reply = await self._page(request)
        return (
            decode_query_document(reply, expected="full_snapshot_page")
            if isinstance(reply, bytes)
            else reply
        )

    async def page_encoded(self, request: FullSnapshotRequest) -> bytes:
        """Reuse the worker's validated wire page, including cursor replays."""
        reply = await self._page(request)
        return reply if isinstance(reply, bytes) else encode_query_document(reply)

    async def _page(self, request: FullSnapshotRequest):
        if set(request.field_groups) - GROUPS:
            return _error("unsupported_capability", "unknown full snapshot field group")
        owner = self.parent._owner()
        selection_hash = self._selection_hash(owner, request)
        if request.full_snapshot_id is None:
            try:
                version = self.parent.scheduler.version_store.pin_query()
            except VersionUnavailable as exc:
                return _error("resource_exhausted", str(exc))
            reserve = version.retained_bytes + 4 * 1024 * 1024
            async with self._lock:
                self._purge()
                owned = [v for v in self._leases.values() if v.owner == owner]
                if len(owned) >= MAX_OWNER_LEASES or len(self._leases) >= MAX_LEASES:
                    candidates = [v for v in self._leases.values() if v.next_page == 0]
                    if candidates:
                        self._drop(min(candidates, key=lambda v: v.used).snapshot_id)
                if (
                    sum(v.owner == owner for v in self._leases.values())
                    >= MAX_OWNER_LEASES
                    or len(self._leases) >= MAX_LEASES
                    or reserve > 768 * 1024 * 1024
                    or sum(v.reserved_bytes for v in self._leases.values()) + reserve
                    > MAX_RETAINED_BYTES
                ):
                    return _error("resource_exhausted", "full snapshot retention limit")
            try:
                paths = await self._bounded(
                    _paths, version, request.scope_path, request.depth
                )
            except KeyError:
                return _error("invalid_request", "scope unavailable")
            except MemoryError:
                return _error("resource_exhausted", "full snapshot worker limit")
            now = time.monotonic()
            lease = _Lease(
                owner,
                secrets.token_urlsafe(24),
                selection_hash,
                version,
                request.scope_path,
                request.depth,
                tuple(request.field_groups),
                paths,
                now,
                now,
                reserve,
                _page_target(version, paths),
            )
            async with self._lock:
                self._purge()
                if (
                    sum(v.owner == owner for v in self._leases.values())
                    >= MAX_OWNER_LEASES
                    or len(self._leases) >= MAX_LEASES
                    or sum(v.reserved_bytes for v in self._leases.values()) + reserve
                    > MAX_RETAINED_BYTES
                ):
                    return _error("resource_exhausted", "full snapshot retention limit")
                self._cache_budget(reserve)
                self._leases[lease.snapshot_id] = lease
                if len(paths) >= GC_TUNE_MIN_PATHS:
                    lease.gc_tuned = _acquire_large_snapshot_gc()
                self._schedule_expiry(lease)
        else:
            async with self._lock:
                self._purge()
                lease = self._leases.get(request.full_snapshot_id)
                if lease is None:
                    return _error("snapshot_expired", "full snapshot unavailable")
                if lease.owner != owner or lease.selection_hash != selection_hash:
                    return _error(
                        "permission_denied", "full snapshot selection changed"
                    )
        async with lease.lock:
            if self._leases.get(lease.snapshot_id) is not lease:
                return _error("snapshot_expired", "full snapshot unavailable")
            if request.full_snapshot_id is not None:
                index = lease.next_page
                if not self._check_cursor(lease, request.cursor, index):
                    if lease.last_page is not None and self._check_cursor(
                        lease, request.cursor, index - 1
                    ):
                        return lease.last_page
                    return _error("invalid_request", "full snapshot cursor mismatch")
            try:
                page, raw = await self._bounded(self._render_page, lease)
            except asyncio.CancelledError:
                async with self._lock:
                    self._drop(lease.snapshot_id)
                raise
            except VersionUnavailable as exc:
                async with self._lock:
                    self._drop(lease.snapshot_id)
                code = (
                    "unsupported_capability"
                    if str(exc) == "unsupported_plugin_detail"
                    else "resource_exhausted"
                )
                return _error(code, str(exc))
            except (ValueError, KeyError, TypeError, OverflowError) as exc:
                async with self._lock:
                    self._drop(lease.snapshot_id)
                return _error("field_too_large", str(exc))
            except MemoryError:
                async with self._lock:
                    self._drop(lease.snapshot_id)
                return _error("resource_exhausted", "full snapshot budget exceeded")
            except Exception:
                async with self._lock:
                    self._drop(lease.snapshot_id)
                return _error("internal_error", "full snapshot worker failed")
            async with self._lock:
                if self._leases.get(lease.snapshot_id) is not lease:
                    return _error("snapshot_expired", "full snapshot cancelled")
                lease.last_page = raw
                lease.used = time.monotonic()
                if page.complete and lease.gc_tuned:
                    lease.gc_tuned = False
                    _release_large_snapshot_gc()
                self._schedule_expiry(lease)
                return raw

    def _render_page(self, lease: _Lease) -> tuple[FullSnapshotPage, bytes]:
        version = lease.version
        nodes: list[list] = []
        rows: list[bytes] = []
        page_bytes = 0
        digest = lease.digest.copy()
        total_bytes = lease.total_bytes
        payload_bytes = lease.payload_bytes
        position = lease.next_offset
        context = (
            _ancestor_context(version, lease.scope) if lease.next_page == 0 else None
        )
        service = (
            _service_context(version)
            if lease.next_page == 0 and "service" in lease.groups
            else None
        )
        native = (
            version.native
            if len(lease.paths) >= NATIVE_MIN_PATHS
            and lease.scope == "/"
            and lease.depth is None
            else None
        )
        projected = {}
        through = position
        while position < len(lease.paths) and len(nodes) < 2048:
            path = lease.paths[position]
            source = version.node(path)
            cache_key = (
                _node_cache_key(lease, source)
                if self._node_cache.limit
                and not (lease.next_page == 0 and position == 0)
                else None
            )
            cached = self._node_cache.get(cache_key) if cache_key is not None else None
            if (
                cached is None
                and native is not None
                and cache_key is not None
                and _plain_task(source)
            ):
                if position >= through:
                    projected = _compact_tasks(lease, position, native)
                    through = position + NATIVE_BLOCK
                cached = projected.get(path)
                if cached is not None:
                    self._node_cache.put(cache_key, cached)
            if cached is not None:
                raw = cached
                record = {}
                candidate_context = candidate_service = None
            else:
                record = _full_node(version, path, lease.groups)
                if context is not None and position == 0:
                    record["ancestor_context"] = context
                if service is not None and position == 0:
                    record["service"] = service
                needs_blob_scan = (
                    len(source.public or b"")
                    + len(source.definition)
                    + len(source.runtime)
                    > BLOB_THRESHOLD
                    or "ancestor_context" in record
                    or "service" in record
                )
                # The compact row contains every exported group value. If its
                # entire encoding is below the blob threshold, no group string
                # can require a chunk. Metadata is separate from that row, so
                # the first page still checks it below.
                if not needs_blob_scan:
                    packed = pack_node(record, lease.groups)
                    raw = _canonical(packed)
                    needs_blob_scan = len(raw) > BLOB_THRESHOLD
                if needs_blob_scan:
                    record = self._blobify(lease, record, BLOB_THRESHOLD)
                    packed = pack_node(record, lease.groups)
                    raw = _canonical(packed)
                candidate_context = record.pop("ancestor_context", None)
                candidate_service = record.pop("service", None)
            if len(raw) > lease.page_target_bytes - 4096:
                record = _full_node(version, path, lease.groups)
                if context is not None and position == 0:
                    record["ancestor_context"] = context
                if service is not None and position == 0:
                    record["service"] = service
                record = self._blobify(lease, record, 1024)
                candidate_context = record.pop("ancestor_context", None)
                candidate_service = record.pop("service", None)
                packed = pack_node(record, lease.groups)
                raw = _canonical(packed)
            if cached is None and (
                not isinstance(packed, list) or not packed or packed[0] != path
            ):
                raise ValueError(f"invalid compact row: {path}")
            if len(raw) > lease.page_target_bytes - 4096:
                raise ValueError(f"record exceeds page budget: {path}")
            if (
                cache_key is not None
                and cached is None
                and len(raw) <= BLOB_THRESHOLD
                and not record.get("blob_refs")
                and record["summary"]["type_id"] == "takler.task"
            ):
                self._node_cache.put(cache_key, raw)
            if nodes and page_bytes + len(raw) > lease.page_target_bytes - 4096:
                break
            if lease.next_page == 0 and position == 0:
                metadata = _canonical(
                    {
                        "ancestor_context": candidate_context,
                        "service": candidate_service,
                    }
                )
                _update_digest(digest, metadata)
                digest.update(b"\n")
                total_bytes += len(metadata)
                payload_bytes += len(metadata)
            # FullSnapshotPage validates the same path/count/envelope rules;
            # the canonical row bytes already contain the complete JSON value.
            nodes.append([path])
            rows.append(raw)
            if candidate_context is not None:
                context = candidate_context
            if candidate_service is not None:
                service = candidate_service
            page_bytes += len(raw)
            _update_digest(digest, raw)
            digest.update(b"\n")
            total_bytes += len(raw)
            payload_bytes += len(raw) + sum(
                ref["total_bytes"] for ref in record.get("blob_refs", ())
            )
            if payload_bytes > MAX_ENCODED_BYTES:
                raise MemoryError("full snapshot encoded budget")
            position += 1
        complete = position == len(lease.paths)
        observed = datetime.fromisoformat(version.as_of)
        as_of = _utc(observed.astimezone(timezone.utc))
        page = FullSnapshotPage(
            kind="full_snapshot_page",
            schema_version=1,
            session_id=self.parent.session_id,
            full_snapshot_id=lease.snapshot_id,
            state_version=version.state_version,
            as_of=as_of,
            scope_path=lease.scope,
            depth=lease.depth,
            field_groups=list(lease.groups),
            selection_hash=lease.selection_hash,
            encoding="compact_v1",
            page_index=lease.next_page,
            complete=complete,
            next_cursor=None if complete else self._cursor(lease, lease.next_page + 1),
            nodes=nodes,
            ancestor_context=context,
            service=service,
            total_nodes=len(lease.paths) if complete else None,
            total_bytes=total_bytes if complete else None,
            sha256=digest.hexdigest() if complete else None,
        )
        raw = _encode_full_page(page, rows)
        if len(raw) > MAX_PAGE_BYTES:
            raise ValueError("page exceeds wire budget")
        lease.next_offset = position
        lease.next_page += 1
        lease.total_bytes = total_bytes
        lease.payload_bytes = payload_bytes
        lease.digest = digest
        # Large page streams create many short-lived container objects. A small
        # collection per page avoids rare whole-generation pauses on the event
        # loop while preserving normal GC for the rest of the process.
        if gc.isenabled():
            gc.collect(0)
        return page, raw

    def _blobify(self, lease: _Lease, record: dict, threshold: int) -> dict:
        refs = []

        def visit(value, pointer):
            if isinstance(value, str):
                data = value.encode("utf-8")
                if len(data) > MAX_FIELD_BYTES:
                    raise ValueError(f"field exceeds limit: {record['path']} {pointer}")
                if len(data) <= threshold:
                    return value
                digest = hashlib.sha256(data).hexdigest()
                ident = hmac.new(
                    self.parent._key,
                    f"{lease.snapshot_id}:{record['path']}:{pointer}:{digest}".encode(),
                    hashlib.sha256,
                ).hexdigest()
                lease.blobs[ident] = (record["path"], pointer, len(data), digest)
                refs.append(
                    {
                        "pointer": pointer,
                        "blob_id": ident,
                        "total_bytes": len(data),
                        "sha256": digest,
                    }
                )
                return {"blob_id": ident}
            if isinstance(value, list):
                return [
                    visit(item, f"{pointer}/{index}")
                    for index, item in enumerate(value)
                ]
            if isinstance(value, dict):
                return {
                    key: visit(
                        item, f"{pointer}/{key.replace('~', '~0').replace('/', '~1')}"
                    )
                    for key, item in value.items()
                }
            return value

        record["groups"] = visit(record["groups"], "/groups")
        if "ancestor_context" in record:
            record["ancestor_context"] = visit(
                record["ancestor_context"], "/ancestor_context"
            )
        if "service" in record:
            record["service"] = visit(record["service"], "/service")
        if refs:
            record["blob_refs"] = refs
        return record

    async def chunk(self, request: FullSnapshotChunkRequest):
        owner = self.parent._owner()
        async with self._lock:
            self._purge()
            lease = self._leases.get(request.full_snapshot_id)
            if lease is None or request.session_id != self.parent.session_id:
                return _error("snapshot_expired", "full snapshot unavailable")
            if lease.owner != owner:
                return _error("permission_denied", "full snapshot owner changed")
            ref = lease.blobs.get(request.blob_id)
            if ref is None:
                return _error("invalid_request", "unknown full snapshot blob")
        path, pointer, size, digest = ref
        if request.offset >= size and size:
            return _error("invalid_request", "chunk offset out of range")
        try:
            if pointer.startswith("/ancestor_context/"):
                context = await self._bounded(
                    _ancestor_context, lease.version, lease.scope
                )
                record = {"ancestor_context": context}
            elif pointer.startswith("/service/"):
                service = await self._bounded(_service_context, lease.version)
                record = {"service": service}
            else:
                record = await self._bounded(
                    _full_node, lease.version, path, lease.groups
                )
            data = _pointer_value(record, pointer).encode("utf-8")
        except MemoryError:
            return _error("resource_exhausted", "full snapshot worker limit")
        except VersionUnavailable:
            return _error("snapshot_expired", "fixed blob unavailable")
        except (KeyError, TypeError, ValueError):
            return _error("internal_error", "fixed blob unavailable")
        if len(data) != size or hashlib.sha256(data).hexdigest() != digest:
            return _error("internal_error", "fixed blob changed")
        part = data[request.offset : request.offset + CHUNK_BYTES]
        async with self._lock:
            self._purge()
            if self._leases.get(lease.snapshot_id) is not lease:
                return _error("snapshot_expired", "full snapshot unavailable")
            lease.used = time.monotonic()
            self._schedule_expiry(lease)
        return FullSnapshotChunk(
            kind="full_snapshot_chunk",
            schema_version=1,
            session_id=self.parent.session_id,
            full_snapshot_id=lease.snapshot_id,
            state_version=lease.version.state_version,
            as_of=_utc(
                datetime.fromisoformat(lease.version.as_of).astimezone(timezone.utc)
            ),
            blob_id=request.blob_id,
            offset=request.offset,
            total_bytes=size,
            sha256=digest,
            data_base64=base64.b64encode(part).decode(),
            complete=request.offset + len(part) == size,
        )

    async def cancel(self, request: CancelFullSnapshotRequest):
        owner = self.parent._owner()
        async with self._lock:
            lease = self._leases.get(request.full_snapshot_id)
            cancelled = bool(
                lease
                and lease.owner == owner
                and request.session_id == self.parent.session_id
            )
            if cancelled:
                self._drop(request.full_snapshot_id)
        return CancelFullSnapshotReply(
            kind="cancel_full_snapshot_reply", schema_version=1, cancelled=cancelled
        )
