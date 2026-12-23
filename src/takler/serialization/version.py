"""Immutable, bounded state versions built on the scheduler's single writer.

A version owns only primitive JSON bytes and immutable path/shard tables. Readers
may retain an old root while later transactions replace touched records. This
module neither reads files nor constructs execution nodes from frozen data.
"""

from __future__ import annotations

import asyncio
import time
import json
import os
import pickle
import zlib
from collections import OrderedDict
from enum import StrEnum
from types import SimpleNamespace
from dataclasses import dataclass, field, replace
from datetime import datetime, timezone
from types import MappingProxyType
from typing import TYPE_CHECKING, Callable, Mapping

from takler.core import Bunch, Flow, NodeContainer, Task, RepeatDate
from takler.core._fixed import fixed_fields, reader
from takler.core._run_effect import fingerprint as _run_effect_fingerprint
from takler.core.state import NodeStatus
from takler.protocol.query_v1 import SummaryNode
from takler.schema.definition import DefinitionError
from takler.serialization.checkpoint import (
    CheckpointDocument,
    JobSecret,
    NodeRuntime,
    RuntimeDocument,
    SecretsDocument,
    SourceAddress,
    _capture_calendar,
    _capture_node,
    _validate_checkpoint_nodes,
    _validate_checkpoint_view,
)
from takler.serialization.definition import _project
from takler.serialization.query import project_show, query_hidden_parameters
from takler.serialization.registry import (
    TypeRegistry,
    _snapshot_type_checks,
    get_registry,
    require_codec,
    using_registry,
)
from takler.serialization.runtime import RuntimeServerState
from takler.tasks.shell.shell_script_task import ShellScriptTask

if TYPE_CHECKING:
    from takler.server.query_changes import ChangeBatch


_BUILTIN_TYPES = {
    Task: "takler.task",
    NodeContainer: "takler.container",
    Flow: "takler.flow",
    ShellScriptTask: "takler.shell",
}
_PROJECT_SHOW = project_show
SHARD_NODES = 256
MAX_VERSION_BYTES = 768 * 1024 * 1024
MAX_FIELD_BYTES = 16 * 1024 * 1024
MAX_RECORD_BYTES = 64 * 1024 * 1024
MAX_PENDING_BYTES = 32 * 1024 * 1024
_IN_FLIGHT = (NodeStatus.submitted, NodeStatus.active)


_RUNTIME_REUSE_SLOTS = 128
_RUNTIME_REUSE_BYTES = 4096


class CheckpointValidation(StrEnum):
    """Preparation policy for immutable private records only."""

    PYTHON = "python"
    REUSE = "reuse"


class VersionUnavailable(RuntimeError):
    """A complete, supported version could not be fixed for a new reader."""


def _encode(value: object) -> bytes:
    pending = [value]
    while pending:
        item = pending.pop()
        if isinstance(item, str) and len(item.encode("utf-8")) > MAX_FIELD_BYTES:
            raise VersionUnavailable("field_too_large")
        if isinstance(item, dict):
            pending.extend(item.keys())
            pending.extend(item.values())
        elif isinstance(item, (list, tuple)):
            pending.extend(item)
    return json.dumps(
        value, ensure_ascii=False, separators=(",", ":"), allow_nan=False
    ).encode("utf-8")


def _utc_now() -> str:
    return datetime.now(timezone.utc).isoformat()


def _parent(path: str) -> str | None:
    return None if path == "/" else path.rsplit("/", 1)[0] or "/"


def _children(node, path: str) -> tuple[str, ...]:
    children = node.flows.values() if isinstance(node, Bunch) else node.children
    return tuple(
        "/" + child.name if path == "/" else path + "/" + child.name
        for child in children
    )


def _walk_nodes(root: Bunch):
    pending = [root]
    while pending:
        node = pending.pop()
        yield node
        children = node.flows.values() if isinstance(node, Bunch) else node.children
        pending.extend(reversed(tuple(children)))


def _row_bytes(row: FrozenNode, secret: bytes | None) -> int:
    return (
        len(row.path)
        + sum(map(len, row.children))
        + len(row.definition)
        + len(row.runtime)
        + len(row.public or b"")
        + len(row.summary or b"")
        + (64 if row.summary_encoding is not None else 0)
        + len(secret or b"")
        + 240
        + len(row.extension or b"")
        + sum(len(v) for v in row.public_identity if v)
    )


@dataclass(frozen=True, slots=True, init=False)
class _SummaryEncoding:
    """Canonical bytes bound to the validated summary that produced them."""

    path: str
    data: bytes
    type_id: str

    def __init__(self, fields):
        node = (
            SummaryNode.model_validate_json(fields)
            if type(fields) is bytes
            else SummaryNode.model_validate(fields)
        )
        object.__setattr__(self, "path", node.path)
        object.__setattr__(self, "type_id", node.type_id)
        object.__setattr__(
            self, "data", node.model_dump_json(exclude_unset=True).encode("utf-8")
        )


@dataclass(frozen=True, slots=True)
class FrozenNode:
    path: str
    parent: str | None
    children: tuple[str, ...]
    identity: int
    definition: bytes = field(repr=False)
    runtime: bytes = field(repr=False)
    public: bytes | None
    summary: bytes | None = None
    summary_encoding: _SummaryEncoding | None = None
    public_identity: tuple[str | None, str | None] = (None, None)
    simple: bool = False
    extension: bytes | None = None


@dataclass(frozen=True, slots=True, weakref_slot=True)
class StateVersion:
    state_version: int
    as_of: str
    nodes: tuple[tuple[FrozenNode, ...], ...]
    secrets: tuple[tuple[bytes | None, ...], ...] = field(repr=False)
    index: Mapping[str, tuple[int, int]]
    server_state: bytes
    source_address: bytes
    cwd: str
    retained_bytes: int
    _projection: tuple | None = None
    _native_checkpoint: bool = False

    @property
    def native(self):
        # A replacement root or revision cannot reuse another root's proof.
        if self._projection is not None:
            source, view = self._projection
            if source is self.nodes and view.revision == self.state_version:
                return view
        return None

    def _slot(self, path: str) -> tuple[int, int]:
        try:
            return self.index[path]
        except KeyError:
            raise KeyError(f"path absent from fixed version: {path}") from None

    def node(self, path: str) -> FrozenNode:
        shard, offset = self._slot(path)
        return self.nodes[shard][offset]

    def iter_nodes(self):
        for shard in self.nodes:
            yield from shard

    def public_node(self, path: str) -> dict:
        """Return a detached public record and its fixed ancestor context."""
        item = self.node(path)
        if item.public is None:
            raise VersionUnavailable("unsupported_plugin_detail")
        result = json.loads(item.public)
        ancestors = []
        parent = item.parent
        while parent is not None:
            ancestor = self.node(parent)
            if ancestor.public is None:
                raise VersionUnavailable("unsupported_plugin_detail")
            source = json.loads(ancestor.public)
            ancestors.append(
                {
                    "source_path": parent,
                    "user": source["user_parameters"],
                    "generated": source["generated_parameters"],
                }
            )
            parent = ancestor.parent
        result["ancestor_context"] = ancestors
        result["path"] = path
        result["parent_path"] = item.parent
        result["child_paths"] = list(item.children)
        result["state_version"] = self.state_version
        result["as_of"] = self.as_of
        if path != "/":
            root = self.node("/")
            if root.public is None:
                raise VersionUnavailable("unsupported_plugin_detail")
            result["service_context"] = json.loads(root.public)["server_status"]
        inherited = None
        if result.get("type_id") == "takler.shell":
            inherited = next(
                (
                    v["value"]
                    for a in ancestors
                    for v in a["user"]
                    if v["name"] == "TAKLER_HOME"
                ),
                None,
            )
        result["generated_parameters"] = self.generated_parameters(
            path, result, inherited
        )
        return result

    def generated_parameters(
        self, path: str, result: dict, inherited_home
    ) -> list[dict]:
        """Rebuild anticipated shell paths from frozen, already redacted fields."""
        generated = result.get("generated_parameters", [])
        generated = [
            value
            for value in generated
            if value["name"] not in {"TAKLER_JOB", "TAKLER_JOBOUT"}
        ]
        if result.get("type_id") == "takler.shell":
            hidden = query_hidden_parameters(result.get("redacted_parameters", ()))
            home = next(
                (
                    v["value"]
                    for v in result["user_parameters"]
                    if v["name"] == "TAKLER_HOME"
                ),
                inherited_home,
            )
            if home is not None:
                suffix = result.get("attempt_id") or str(result.get("try_no"))
                for name, explicit, extension in (
                    ("TAKLER_JOB", result.get("job_path"), ".job"),
                    ("TAKLER_JOBOUT", result.get("jobout_path"), "."),
                ):
                    value = (
                        "<redacted>"
                        if home == "<redacted>" or name.lower() in hidden
                        else explicit
                        or os.path.abspath(
                            os.path.join(self.cwd, f"{home}{path}{extension}{suffix}")
                        )
                    )
                    generated.append({"name": name, "value": value})
        return generated

    def checkpoint_document(
        self, *, saved_at: str | None = None, registry: TypeRegistry | None = None
    ) -> CheckpointDocument:
        """Materialize and validate v3 solely from this fixed version."""
        definitions = {}
        runtime = {}
        passwords = {}
        for row in self.iter_nodes():
            definitions[row.path] = json.loads(row.definition)
            runtime[row.path] = NodeRuntime.model_validate_json(row.runtime)
            shard, offset = self.index[row.path]
            secret = self.secrets[shard][offset]
            if secret is not None:
                passwords[row.path] = JobSecret.model_validate_json(secret)
        for row in self.iter_nodes():
            key = "flows" if row.path == "/" else "children"
            definitions[row.path][key] = [definitions[child] for child in row.children]
        from takler.schema.definition import parse_definition

        registry = registry or get_registry()
        root = definitions["/"]
        del definitions
        definition = parse_definition(
            {
                "kind": "takler.definition",
                "schema_version": 1,
                "root": root,
            },
            model=registry.document_model(),
        )
        del root
        document = CheckpointDocument(
            format_version=3,
            saved_at=saved_at or self.as_of,
            definition=definition.model_dump(mode="json"),
            runtime=RuntimeDocument(
                server_state=RuntimeServerState.model_validate_json(self.server_state),
                nodes=runtime,
            ),
            secrets=SecretsDocument(job_passwords=passwords),
            source_address=SourceAddress.model_validate_json(self.source_address),
        )
        _validate_checkpoint_view(
            document, definition, registry, native=self._native_checkpoint
        )
        return document

    def checkpoint_stream(
        self,
        write: Callable[[str], object],
        *,
        saved_at: str | None = None,
        registry: TypeRegistry | None = None,
        validation: str = "python",
    ) -> None:
        """Validate and emit v3 incrementally without a full document copy."""
        from takler.schema.definition import parse_definition

        from .checkpoint_trace import mark

        if not self.index:
            mark("index")
            indexed = replace(
                self,
                index=MappingProxyType(
                    {
                        row.path: (shard_no, offset)
                        for shard_no, shard in enumerate(self.nodes)
                        for offset, row in enumerate(shard)
                    }
                ),
            )
            return indexed.checkpoint_stream(
                write, saved_at=saved_at, registry=registry, validation=validation
            )
        registry = registry or get_registry()
        policy = CheckpointValidation(validation)
        if not registry.builtin_only:
            policy = CheckpointValidation.PYTHON
        saved_at = saved_at or self.as_of
        if datetime.fromisoformat(saved_at).tzinfo is None:
            raise VersionUnavailable("invalid_saved_at")
        mark("definitions")
        RuntimeServerState.model_validate_json(self.server_state)
        SourceAddress.model_validate_json(self.source_address)

        def subtree_data(path: str) -> dict:
            built = {}
            stack = [(path, False)]
            while stack:
                current, complete = stack.pop()
                row = self.node(current)
                if not complete:
                    stack.append((current, True))
                    stack.extend((child, False) for child in reversed(row.children))
                    continue
                item = json.loads(row.definition)
                key = "flows" if current == "/" else "children"
                item[key] = [built.pop(child) for child in row.children]
                built[current] = item
            return built[path]

        def summarize(model, path: str, definitions: dict):
            pending = [(model, path)]
            while pending:
                item, current = pending.pop()
                if current in definitions:
                    raise DefinitionError("invalid_structure")
                definitions[current] = SimpleNamespace(
                    name=item.name,
                    type_id=item.type_id,
                    events=getattr(item, "events", ()),
                    meters=getattr(item, "meters", ()),
                    limits=getattr(item, "limits", ()),
                    in_limits=getattr(item, "in_limits", ()),
                    times=getattr(item, "times", ()),
                    repeat=getattr(item, "repeat", None),
                    trigger=getattr(item, "trigger", None),
                    complete_trigger=getattr(item, "complete_trigger", None),
                )
                children = getattr(item, "flows", None)
                if children is None:
                    children = getattr(item, "children", ())
                for child in reversed(children):
                    child_path = (
                        "/" + child.name
                        if current == "/"
                        else current + "/" + child.name
                    )
                    pending.append((child, child_path))

        definitions = {}
        root_data = json.loads(self.node("/").definition)
        root_data["flows"] = []
        root_model = parse_definition(
            {"kind": "takler.definition", "schema_version": 1, "root": root_data},
            model=registry.document_model(),
        ).root
        summarize(root_model, "/", definitions)
        for flow_path in self.node("/").children:
            flow_model = parse_definition(
                {
                    "kind": "takler.definition",
                    "schema_version": 1,
                    "root": subtree_data(flow_path),
                },
                model=registry.document_model(),
            ).root
            # The tree validator derives flow paths from names. Preserve that
            # check when using the flat index directly.
            if flow_path != f"/{flow_model.name}":
                raise DefinitionError("invalid_runtime")
            summarize(flow_model, flow_path, definitions)

        runtime = {}
        passwords = {}
        checked_entries = {}
        # A hit reuses only the read-only projection of a validated builtin
        # record. Never share a table across saves, registries or workers.
        recent: OrderedDict[bytes, SimpleNamespace] = OrderedDict()
        reused = validated = 0
        mark("runtime")
        for row in self.iter_nodes():
            shard, offset = self.index[row.path]
            secret = self.secrets[shard][offset]
            type_id = definitions[row.path].type_id
            if type_id not in checked_entries:
                checked_entries[type_id] = registry.by_id(type_id)
            entry = checked_entries[type_id]
            eligible = (
                policy is CheckpointValidation.REUSE
                and secret is None
                and type(row.runtime) is bytes
                and len(row.runtime) <= _RUNTIME_REUSE_BYTES
            )
            if eligible and row.runtime in recent:
                runtime[row.path] = recent[row.runtime]
                recent.move_to_end(row.runtime)
                reused += 1
                continue

            item = NodeRuntime.model_validate_json(row.runtime)
            validated += 1
            if entry.type_id.startswith("takler."):
                if item.runtime_data:
                    raise DefinitionError("invalid_runtime")
            else:
                require_codec(entry, "runtime_schema", "restore_runtime")
                if entry.secret_fields & item.runtime_data.keys():
                    raise DefinitionError("invalid_secret")
                entry.runtime_schema.model_validate(item.runtime_data)
            runtime[row.path] = SimpleNamespace(
                kind=item.kind,
                state=item.state,
                root_attributes=item.root_attributes,
                event_values=item.event_values,
                meter_values=item.meter_values,
                limit_usage=item.limit_usage,
                time_free=item.time_free,
                repeat_value=item.repeat_value,
                trigger_free=item.trigger_free,
                complete_trigger_free=item.complete_trigger_free,
                definition_generation=item.definition_generation,
                attempt_id=item.attempt_id,
                try_no=item.try_no,
            )
            if eligible and item.attempt_id is None:
                recent[row.runtime] = runtime[row.path]
                if len(recent) > _RUNTIME_REUSE_SLOTS:
                    recent.popitem(last=False)
            if secret is not None:
                passwords[row.path] = JobSecret.model_validate_json(secret)
        del recent
        # All paths, including hits, must still match this version's complete
        # definitions, references, generations, credentials and Limit usage.
        view = SimpleNamespace(
            runtime=SimpleNamespace(nodes=runtime),
            secrets=SimpleNamespace(job_passwords=passwords),
        )
        mark("cross_check")
        _validate_checkpoint_nodes(
            view, definitions, registry, native=self._native_checkpoint
        )
        mark(
            "validated",
            validation=policy.value,
            validated_rows=validated,
            reused_rows=reused,
        )
        del view, runtime, passwords, definitions

        def compact(value):
            return json.dumps(
                value, ensure_ascii=False, separators=(",", ":"), allow_nan=False
            )

        mark("encode_definitions")
        write('{"format_version":3,"saved_at":')
        write(compact(saved_at))
        write(',"definition":{"kind":"takler.definition","schema_version":1,"root":')
        stack = [("node", "/")]
        while stack:
            kind, value = stack.pop()
            if kind == "text":
                write(value)
                continue
            row = self.node(value)
            child_key = "flows" if value == "/" else "children"
            # Built-in shallow definitions were encoded and validated when
            # captured. Most task nodes are leaves, so decoding and encoding
            # every field again would repeat millions of JSON operations.
            if row.definition.startswith(b'{"type_id":"takler.'):
                encoded = row.definition.decode("utf-8")
                if not row.children:
                    write(encoded)
                    continue
                marker = f'"{child_key}":[]'
                if encoded.count(marker) == 1:
                    before, _, after = encoded.partition(marker)
                    write(before + f'"{child_key}":[')
                    stack.append(("text", "]" + after))
                    for index in range(len(row.children) - 1, -1, -1):
                        stack.append(("node", row.children[index]))
                        if index:
                            stack.append(("text", ","))
                    continue
            data = json.loads(row.definition)
            write("{")
            fields = list(data.items())
            for position, (name, item) in enumerate(fields):
                if position:
                    write(",")
                write(compact(name))
                write(":")
                if name != child_key:
                    write(compact(item))
                    continue
                write("[")
                trailing = "".join(
                    "," + compact(key) + ":" + compact(content)
                    for key, content in fields[position + 1 :]
                )
                stack.append(("text", "]" + trailing + "}"))
                for index in range(len(row.children) - 1, -1, -1):
                    stack.append(("node", row.children[index]))
                    if index:
                        stack.append(("text", ","))
                break
            else:
                raise VersionUnavailable("invalid_structure")
        write('},"runtime":{"server_state":')
        write(self.server_state.decode("utf-8"))
        write(',"nodes":{')
        mark("encode_runtime")
        for position, row in enumerate(self.iter_nodes()):
            if position:
                write(",")
            write(compact(row.path))
            write(":")
            write(row.runtime.decode("utf-8"))
        mark("encode_secrets")
        write('}},"secrets":{"job_passwords":{')
        first = True
        for row in self.iter_nodes():
            shard, offset = self.index[row.path]
            secret = self.secrets[shard][offset]
            if secret is None:
                continue
            if not first:
                write(",")
            first = False
            write(compact(row.path))
            write(":")
            write(secret.decode("utf-8"))
        write('}},"source_address":')
        write(self.source_address.decode("utf-8"))
        write("}")


def _unpickle_checkpoint_shards(
    state_version,
    as_of,
    compressed,
    server_state,
    source_address,
    cwd,
    retained_bytes,
    native_checkpoint=False,
) -> StateVersion:
    nodes = []
    secrets = []
    for shard in compressed:
        records = pickle.loads(zlib.decompress(shard))
        nodes.append(
            tuple(
                FrozenNode(path, parent, children, identity, definition, runtime, None)
                for path, parent, children, identity, definition, runtime, _ in records
            )
        )
        secrets.append(tuple(record[-1] for record in records))
    return StateVersion(
        state_version,
        as_of,
        tuple(nodes),
        tuple(secrets),
        MappingProxyType({}),
        server_state,
        source_address,
        cwd,
        retained_bytes,
        _native_checkpoint=native_checkpoint,
    )


@dataclass(frozen=True, slots=True)
class CheckpointTransfer:
    """Pickle only private checkpoint records for an isolated worker."""

    version: StateVersion

    def __reduce__(self):
        version = self.version
        compressed = tuple(
            zlib.compress(
                pickle.dumps(
                    tuple(
                        (
                            row.path,
                            row.parent,
                            row.children,
                            row.identity,
                            row.definition,
                            row.runtime,
                            secret,
                        )
                        for row, secret in zip(shard, private, strict=True)
                    ),
                    protocol=5,
                ),
                level=1,
            )
            for shard, private in zip(version.nodes, version.secrets, strict=True)
        )
        return (
            _unpickle_checkpoint_shards,
            (
                version.state_version,
                version.as_of,
                compressed,
                version.server_state,
                version.source_address,
                version.cwd,
                version.retained_bytes,
                version._native_checkpoint,
            ),
        )


@dataclass(slots=True)
class _Delta:
    """Rows captured from one pin, for synchronous or sliced publication."""

    updates: dict[str, tuple[FrozenNode, bytes | None]] = field(default_factory=dict)
    removed: set[str] = field(default_factory=set)
    structural: bool = False


class VersionStore:
    """Publish one COW root after each complete writer transaction."""

    def __init__(
        self,
        bunch: Bunch,
        *,
        status_provider: Callable[[], dict],
        redacted_parameters: tuple[str, ...] = (),
        registry: TypeRegistry | None = None,
        max_bytes: int = MAX_VERSION_BYTES,
        state_version: int = 1,
        transaction_open: Callable[[], bool] = lambda: False,
        native_version=None,
    ) -> None:
        self.native_version = native_version
        self._tree = getattr(bunch, "_native_tree", None)
        self.bunch = bunch
        self.registry = registry or get_registry()
        self.status_provider = status_provider
        self.redacted_parameters = redacted_parameters
        self.max_bytes = max_bytes
        self.transaction_open = transaction_open
        self.current: StateVersion | None = None
        self.error: str | None = "not_ready"
        # A subscriber sees only completed versions. These hints precede
        # the legacy summary journal's wide-transaction collapse.
        self.on_publish: (
            Callable[[StateVersion | None, Mapping[str, bool]], None] | None
        ) = None
        self._prepared_hints: dict[str, bool] | None = None
        self._pending: dict[str, bool] = {}
        self._pending_bytes = 0
        self._needs_rebuild = False
        self._pending_revision = state_version
        self._mark_serial = 0
        self._assembling = False
        self._refresh_root = False
        self.rebuild(state_version=state_version)

    @property
    def ready(self) -> bool:
        return self.current is not None and self.error is None

    def note(self, path: str, invalidate: bool) -> None:
        if self._assembling and path == "/" and not invalidate:
            # Checkpoint outcomes can arrive between projection slices.
            # Refresh this one row and its metadata on a fresh pin at
            # commit. Structural and descendant edits still abort the build.
            self._refresh_root = True
            return
        self._mark_serial += 1
        if self._needs_rebuild:
            return
        encoded = len(path.encode("utf-8"))
        if encoded > 4096 or (path == "/" and invalidate):
            self._needs_rebuild = True
            self._pending.clear()
            return
        if path not in self._pending:
            self._pending_bytes += encoded + 64
        self._pending[path] = invalidate or self._pending.get(path, False)
        if self._pending_bytes > MAX_PENDING_BYTES:
            self._needs_rebuild = True
            self._pending.clear()

    def enqueue(self, batch: ChangeBatch) -> None:
        """Record the revision after every marked mutation has committed."""
        self._pending_revision = batch.revision

    def _builtin(self, node, path, entry):
        # Leaf and container records do not cross the binding one field at
        # a time. Keep the Python timezone adapter and registry validation.
        require_codec(entry, "definition_schema", "export_definition")
        for time_attr in node.times:
            t = time_attr.time
            if t.second or t.microsecond or t.tzinfo is not None:
                raise DefinitionError("invalid_field", "$.root.times")
        if node.repeat is not None and type(node.repeat.r) is not RepeatDate:
            raise DefinitionError("unregistered_type", "$.root.repeat")
        calendar = (
            _encode(_capture_calendar(node.calendar)) if type(node) is Flow else None
        )
        script = (
            str(node.script_path)
            if type(node) is ShellScriptTask and node.script_path is not None
            else None
        )
        source = reader(self._tree.core)
        data = source.capture(
            node._native_ref.index,
            path,
            not self.redacted_parameters and project_show is _PROJECT_SHOW,
            calendar,
            script,
        )
        definition, runtime, secret, plain = data
        item = NodeRuntime.model_validate_json(runtime)
        if item.kind == "task" and NodeStatus(item.state.status) in _IN_FLIGHT:
            if not secret:
                raise DefinitionError("incomplete_checkpoint")
            if JobSecret.model_validate_json(secret).attempt_id != item.attempt_id:
                raise DefinitionError("invalid_secret")
        for encoded in (definition, runtime, secret, *(plain[:2] if plain else ())):
            if encoded is not None and len(encoded) > MAX_FIELD_BYTES:
                _encode(json.loads(encoded))
        return *data, (item.definition_generation, item.attempt_id)

    def _public_extension(self, entry, node):
        if entry is None or not entry.monitor_fields or not callable(entry.query):
            return None
        hidden = query_hidden_parameters(self.redacted_parameters)
        hidden = (
            hidden
            | {name.lower() for name in entry.secret_fields}
            | {
                "auth",
                "secret",
                "password",
                "runtime_data",
                "type_data",
            }
        )
        try:
            values = entry.query(node)
            if type(values) is not dict:
                return None
            result = {}
            password = node.job_password if isinstance(node, Task) else None
            for name in sorted(entry.monitor_fields):
                if not name.isidentifier() or name.lower() in hidden:
                    return None
                value = values[name]
                if value is not None and type(value) not in (int, float, str, bool):
                    return None
                if password and isinstance(value, str) and password in value:
                    return None
                result[name] = value
            data = _encode(result)
            return data if len(data) <= MAX_RECORD_BYTES else None
        except Exception:
            # A defective optional projection cannot break legacy queries,
            # scheduling, or private checkpoint publication.
            return None

    def _capture(self, node, path: str) -> tuple[FrozenNode, bytes | None]:
        try:
            entry = self.registry.by_type(type(node))
        except DefinitionError as exc:
            if exc.code != "unregistered_type":
                raise
            entry = None
        plain = None
        secret = None
        builtin = (
            self._tree is not None
            and entry is not None
            and _BUILTIN_TYPES.get(type(node)) == entry.type_id
        )
        if builtin:
            definition, runtime, secret, plain, public_identity = self._builtin(
                node, path, entry
            )
        elif entry is None:
            # Public queries have always supported safe base fields on an
            # unregistered subclass. Keep that view fixed while making the
            # private checkpoint view explicitly unusable.
            definition = b"{}"
            runtime = b"{}"
        else:
            definition = _encode(
                _project(node, "$.root", checkpoint_root=True, recurse=False)
            )
            runtime = _encode(
                _capture_node(node, self.registry).model_dump(
                    mode="json", exclude_unset=True
                )
            )
        simple = False
        if plain is not None:
            public, summary, simple = plain
            summary_fields = None
        else:
            status = self.status_provider() if path == "/" else None
            value = project_show(
                node,
                self.redacted_parameters,
                server_status=status,
                shallow=True,
            )
            # Shell job paths are rederived from fixed ancestors at read time.
            if entry is not None and entry.type_id == "takler.shell":
                value["generated_parameters"] = [
                    item
                    for item in value["generated_parameters"]
                    if item["name"] not in {"TAKLER_JOB", "TAKLER_JOBOUT"}
                ]
            public_identity = (
                value.get("definition_generation"),
                value.get("attempt_id"),
            )
            public = _encode(value)
            summary_fields = {
                "path": path,
                "node_kind": value["node_kind"],
                "type_id": value["type_id"],
                "status": NodeStatus(value["state"]["status"]).name,
                "suspended": value["state"]["suspended"],
            }
            if value["node_kind"] == "task" and value.get("attempt_id") is not None:
                summary_fields["attempt_id"] = value["attempt_id"]
                if value.get("submission_unknown_reason") is not None:
                    summary_fields["submission_unknown"] = True
            summary = _encode(summary_fields)
        previous = (
            self.current.node(path)
            if self.current is not None and path in self.current.index
            else None
        )
        proof = previous.summary_encoding if type(previous) is FrozenNode else None
        if (
            type(proof) is _SummaryEncoding
            and proof.data is previous.summary
            and proof.path == path
            and proof.data == summary
        ):
            # METER-only updates need no new summary validation or allocation.
            summary_encoding = proof
            summary = proof.data
        else:
            try:
                summary_encoding = _SummaryEncoding(
                    summary if summary_fields is None else summary_fields
                )
                summary = summary_encoding.data
            except ValueError:
                # Keep unsupported/custom projections available to their
                # existing consumers; queries retain their legacy validation.
                summary_encoding = None
        if (
            not builtin
            and isinstance(node, Task)
            and node.state.node_status in _IN_FLIGHT
        ):
            if not node.attempt_id or not node.job_password:
                raise DefinitionError("incomplete_checkpoint")
            secret = _encode(
                {"attempt_id": node.attempt_id, "password": node.job_password}
            )
        if (
            max(
                len(definition),
                len(runtime),
                len(public or b""),
                len(summary),
                len(secret or b""),
            )
            > MAX_RECORD_BYTES
        ):
            raise VersionUnavailable("field_too_large")
        return (
            FrozenNode(
                path,
                _parent(path),
                _children(node, path),
                node._version_identity,
                definition,
                runtime,
                public,
                summary,
                summary_encoding,
                public_identity,
                simple,
                None if builtin else self._public_extension(entry, node),
            ),
            secret,
        )

    def _root_metadata(self) -> tuple[bytes, bytes]:
        return (
            _encode(self.bunch.server_state.to_dict()),
            _encode(self.bunch.server_config.to_dict()),
        )

    @staticmethod
    def _label(row):
        # The Bunch has no arena slot. All other Summary fields except
        # the registry's type label are read directly from the Rust pin.
        return (
            row.path,
            row.summary_encoding.type_id,
            row.summary if row.path == "/" else None,
        )

    @staticmethod
    def _append_cost(old, rows, secrets, metadata):
        # The Bunch and the new suffix are the only new rows. The previous
        # native charge is replaced by _make_version after projection.
        retained = (
            old.retained_bytes
            + len(metadata[0])
            - len(old.server_state)
            + len(metadata[1])
            - len(old.source_address)
            - _row_bytes(old.nodes[0][0], old.secrets[0][0])
            + _row_bytes(rows[0][0], secrets[0][0])
        )
        candidates = [rows[0][0]]
        start, offset = divmod(len(old.index), SHARD_NODES)
        for i in range(start, len(rows)):
            for j in range(offset, len(rows[i])):
                row = rows[i][j]
                retained += _row_bytes(row, secrets[i][j])
                candidates.append(row)
            offset = 0
        return retained, candidates

    def _make_version(
        self,
        rows: tuple[tuple[FrozenNode, ...], ...],
        secrets: tuple[tuple[bytes | None, ...], ...],
        index: Mapping[str, tuple[int, int]],
        state_version: int,
        retained_bytes: int | None = None,
        updates=None,
        metadata=None,
        appended_from: StateVersion | None = None,
    ) -> StateVersion:
        server_state, source_address = (
            metadata if metadata is not None else self._root_metadata()
        )
        retained = retained_bytes
        extension = None
        if appended_from is not None and appended_from.native is not None:
            # API 3 wheels predating append_public rebuild the public index.
            extension = getattr(reader(self._tree.core), "append_public", None)
            if extension is not None:
                retained, candidates = self._append_cost(
                    appended_from, rows, secrets, (server_state, source_address)
                )
        if retained is None:
            retained = len(server_state) + len(source_address)
            for shard, private in zip(rows, secrets, strict=True):
                retained += sum(
                    _row_bytes(row, secret)
                    for row, secret in zip(shard, private, strict=True)
                )
        native = None
        if self.native_version is not None:
            previous = self.current.native if updates is not None else None
            if extension is not None:
                previous = appended_from.native
                retained -= previous.retained
            elif previous is not None:
                retained -= previous.retained
                candidates = [
                    row
                    for row, _ in updates.values()
                    if row.parent == "/"
                    or row.summary_encoding
                    is not self.current.node(row.path).summary_encoding
                ]
            else:
                candidates = [row for shard in rows for row in shard]
            # Custom rows without a validated projection still support
            # private checkpoints and retain the original query validation.
            if all(row.summary_encoding is not None for row in candidates):
                project = extension or reader(self._tree.core).public
                native = project(
                    state_version, [self._label(row) for row in candidates], previous
                )
                retained += native.retained
        if retained > self.max_bytes:
            raise VersionUnavailable("version_memory_limit")
        return StateVersion(
            state_version,
            _utc_now(),
            rows,
            secrets,
            index
            if isinstance(index, MappingProxyType)
            else MappingProxyType(dict(index)),
            server_state,
            source_address,
            os.getcwd(),
            retained,
            (rows, native) if native is not None else None,
            self.native_version is not None,
        )

    def rebuild(self, *, state_version: int) -> None:
        """Build a candidate off-root; publish only when complete and bounded."""
        self.error = "building"
        serial = self._mark_serial
        try:
            with (
                using_registry(self.registry),
                fixed_fields(self._tree),
                _snapshot_type_checks(),
            ):
                pairs = []
                for node in _walk_nodes(self.bunch):
                    path = "/" if node is self.bunch else node.node_path
                    pairs.append(self._capture(node, path))
                rows = tuple(
                    tuple(pair[0] for pair in pairs[index : index + SHARD_NODES])
                    for index in range(0, len(pairs), SHARD_NODES)
                )
                secrets = tuple(
                    tuple(pair[1] for pair in pairs[index : index + SHARD_NODES])
                    for index in range(0, len(pairs), SHARD_NODES)
                )
                index = {
                    row.path: (shard_no, offset)
                    for shard_no, shard in enumerate(rows)
                    for offset, row in enumerate(shard)
                }
                if len(index) != len(pairs) or "/" not in index:
                    raise VersionUnavailable("invalid_structure")
                candidate = self._make_version(rows, secrets, index, state_version)
                if serial != self._mark_serial:
                    raise VersionUnavailable("state_changing")
            self.current = candidate
            self.error = None
            self._pending.clear()
            self._pending_bytes = 0
            self._needs_rebuild = False
            self._pending_revision = state_version
        except Exception as exc:
            self.error = (
                str(exc)
                if isinstance(exc, VersionUnavailable)
                else getattr(exc, "code", "capture_failed")
            )

        if self.on_publish is not None and not self.transaction_open():
            self.on_publish(self.current if self.ready else None, {"/": True})

    async def prepare_bulk(
        self, revision: int, *, appended: Flow | None = None
    ) -> None:
        """Budget a large command's projection under the existing writer lock.

        Only the already published root is visible to query readers during
        the build. A reentrant local edit invalidates the provisional copy.
        The normal transaction flush remains responsible for errors.
        """
        if self.native_version is None or not self.ready:
            return
        old = self.current
        append_only = (
            appended is not None
            and not self._needs_rebuild
            and self._pending == {appended.node_path: True}
            and old.node("/").children + (appended.node_path,)
            == _children(self.bunch, "/")
        )
        if not append_only and not (
            len(old.index) >= 512
            and (
                self._needs_rebuild
                or any(self._pending.values())
                or len(self._pending) >= 512
            )
        ):
            return
        serial = self._mark_serial
        # Narrow Begins and replacements can share the rest of the registry.
        # A collapsed journal or widespread changes still use one preorder walk.
        delta = (
            _Delta()
            if not append_only
            and not self._needs_rebuild
            and len(self._pending) * 2 < len(old.index)
            else None
        )
        rows, secrets, index = [], [], {}
        shard, private = [], []
        self._assembling = True
        try:
            with (
                using_registry(self.registry),
                fixed_fields(self._tree),
                _snapshot_type_checks(),
            ):
                root = self.bunch
                if append_only:
                    # A new last Flow preserves every old preorder index.
                    # Copy only the root and the final partial shard.
                    root = appended
                    rows, secrets = list(old.nodes), list(old.secrets)
                    index = dict(old.index)
                    row, secret = self._capture(self.bunch, "/")
                    rows[0] = (row,) + rows[0][1:]
                    secrets[0] = (secret,) + secrets[0][1:]
                    if len(rows[-1]) < SHARD_NODES:
                        shard, private = list(rows.pop()), list(secrets.pop())
                until = time.monotonic() + 0.003
                next_poll = until + 0.009
                targets = (
                    self._changed_rows(old, delta)
                    if delta is not None
                    else (
                        (n, "/" if n is self.bunch else n.node_path)
                        for n in _walk_nodes(root)
                    )
                )
                for node, path in targets:
                    if delta is not None:
                        delta.updates[path] = self._capture(node, path)
                    else:
                        if path in index:
                            raise VersionUnavailable("invalid_structure")
                        index[path] = len(rows), len(shard)
                        row, secret = self._capture(node, path)
                        shard.append(row)
                        private.append(secret)
                        if len(shard) == SHARD_NODES:
                            rows.append(tuple(shard))
                            secrets.append(tuple(private))
                            shard, private = [], []
                    if time.monotonic() >= until:
                        # sleep(0) alone may keep CPython continuously ready,
                        # starving the summary worker that reserves page bytes.
                        # Periodically let the selector wait for a real event.
                        poll = time.monotonic() >= next_poll
                        await asyncio.sleep(0.0001 if poll else 0)
                        if poll:
                            next_poll = time.monotonic() + 0.012
                        if serial != self._mark_serial:
                            return
                        until = time.monotonic() + 0.003
                if shard:
                    rows.append(tuple(shard))
                    secrets.append(tuple(private))
                if serial != self._mark_serial:
                    return
                # No callback or lookup against the live tree in the worker.
                metadata = self._root_metadata()
                if delta is not None:
                    work = asyncio.to_thread(
                        self._merge, old, delta, revision, metadata
                    )
                else:
                    work = asyncio.to_thread(
                        self._make_version,
                        tuple(rows),
                        tuple(secrets),
                        MappingProxyType(index),
                        revision,
                        metadata=metadata,
                        appended_from=old if append_only else None,
                    )
                # A copied fixed_fields context expires on exit. Keep the pin
                # alive until the worker stops using it even on cancellation.
                worker = asyncio.create_task(work)
                try:
                    prepared = await asyncio.shield(worker)
                except asyncio.CancelledError:
                    await asyncio.gather(worker, return_exceptions=True)
                    raise
                if serial == self._mark_serial:
                    self.install_prepared(prepared)
        except Exception as exc:
            self.error = (
                str(exc)
                if isinstance(exc, VersionUnavailable)
                else getattr(exc, "code", "capture_failed")
            )
        finally:
            self._assembling = False
            if self._refresh_root:
                self._refresh_root = False
                self.note("/", False)

    def pin_query(self) -> StateVersion:
        """Read the last published revision while its successor is assembled.

        The writer advances the query journal only after bulk assembly. Never
        pair an older root with a newer committed journal entry, even if a
        local edit is awaiting flush. Checkpoints continue to use pin().
        """
        current = self.current
        if (
            self._assembling
            and current is not None
            and self.error is None
            and current.state_version == self._pending_revision
        ):
            return current
        return self.pin()

    # Retain the original summary lookup for callers of the Python store.
    pin_summary = pin_query

    def install_prepared(self, version: StateVersion) -> None:
        """Publish an initial detached snapshot before ending its transaction."""
        self.current = version
        if self.on_publish is not None:
            # install_prepared runs under the writer. Preserve the hints until
            # its outer transaction (and any final root refresh) completes.
            self._prepared_hints = (
                {"/": True}
                if self._needs_rebuild or self._prepared_hints is not None
                else self._pending
            )
        self._pending = {}
        self._pending_bytes = 0
        self._needs_rebuild = False
        self.error = None
        self._pending_revision = version.state_version

    def flush(self) -> None:
        """Apply coalesced hints after mutation has finished, including failures."""
        if (
            not self._pending
            and not self._needs_rebuild
            and self._prepared_hints is None
        ):
            return
        if self.transaction_open():
            raise VersionUnavailable("state_changing")
        prepared, self._prepared_hints = self._prepared_hints, None
        if not self.ready:
            if self.on_publish is not None:
                self.on_publish(None, {})
            return
        if self._needs_rebuild:
            self.rebuild(state_version=self._pending_revision)
            return
        hints = self._pending
        if hints:
            self._flush_incremental()
        if self.on_publish is not None:
            if prepared is not None:
                for path, invalidated in hints.items():
                    prepared[path] = invalidated or prepared.get(path, False)
                hints = prepared
            self.on_publish(self.current if self.ready else None, hints)

    def _flush_incremental(self) -> None:
        try:
            with (
                using_registry(self.registry),
                fixed_fields(self._tree),
                _snapshot_type_checks(),
            ):
                serial = self._mark_serial
                candidate = self._incremental()
                if serial != self._mark_serial:
                    raise VersionUnavailable("state_changing")
            self.current = candidate
            self.error = None
            self._pending = {}
            self._pending_bytes = 0
        except Exception as exc:
            # The old root remains valid for already pinned readers, but a new
            # reader must never mistake it for the current live state.
            self.error = (
                str(exc)
                if isinstance(exc, VersionUnavailable)
                else getattr(exc, "code", "capture_failed")
            )

    def _incremental(self) -> StateVersion:
        old = self.current
        assert old is not None
        delta = _Delta()
        for node, path in self._changed_rows(old, delta):
            delta.updates[path] = self._capture(node, path)
        return self._merge(old, delta, self._pending_revision, self._root_metadata())

    def _changed_rows(self, old: StateVersion, delta: _Delta):
        """Yield captures on the writer and record subtree invalidations."""
        removed = delta.removed

        def add_subtree(node, path):
            stack = [(node, path)]
            while stack:
                current, current_path = stack.pop()
                yield current, current_path
                children = (
                    current.flows.values()
                    if isinstance(current, Bunch)
                    else current.children
                )
                for child in reversed(tuple(children)):
                    child_path = (
                        "/" + child.name
                        if current_path == "/"
                        else current_path + "/" + child.name
                    )
                    stack.append((child, child_path))

        def refresh_parent(path):
            parent_path = _parent(path)
            if parent_path is None:
                return
            parent_node = (
                self.bunch if parent_path == "/" else self.bunch.find_node(parent_path)
            )
            if parent_node is not None:
                yield parent_node, parent_path

        for path, invalidate in tuple(self._pending.items()):
            node = self.bunch if path == "/" else self.bunch.find_node(path)
            prior = old.node(path) if path in old.index else None
            if node is None:
                if prior is not None:
                    delta.structural = True
                    removed.update(
                        name
                        for name in old.index
                        if name == path or name.startswith(path + "/")
                    )
                    yield from refresh_parent(path)
                continue
            children = _children(node, path)
            if prior is None or prior.identity != node._version_identity:
                delta.structural = True
                removed.update(
                    name
                    for name in old.index
                    if name == path or name.startswith(path + "/")
                )
                yield from add_subtree(node, path)
                if prior is None:
                    yield from refresh_parent(path)
            else:
                yield node, path
                if children != prior.children:
                    delta.structural = True
                    old_children = set(prior.children)
                    new_children = set(children)
                    for child in old_children - new_children:
                        removed.update(
                            name
                            for name in old.index
                            if name == child or name.startswith(child + "/")
                        )
                    for child in new_children - old_children:
                        target = self.bunch.find_node(child)
                        if target is None:
                            raise VersionUnavailable("invalid_structure")
                        yield from add_subtree(target, child)
                if invalidate:
                    # update_child can replace an object at the same path.
                    # This can coincide with a sibling insertion/deletion.
                    for child in children:
                        if child not in old.index:
                            continue
                        target = self.bunch.find_node(child)
                        previous = old.node(child) if child in old.index else None
                        if target is None or previous is None:
                            raise VersionUnavailable("invalid_structure")
                        if previous.identity != target._version_identity:
                            delta.structural = True
                            removed.update(
                                name
                                for name in old.index
                                if name == child or name.startswith(child + "/")
                            )
                            yield from add_subtree(target, child)

    def _merge(
        self, old: StateVersion, delta: _Delta, revision, metadata
    ) -> StateVersion:
        updates = delta.updates
        retained = None
        if delta.structural:
            kept = {
                row.path: (
                    row,
                    old.secrets[shard_no][offset],
                )
                for shard_no, shard in enumerate(old.nodes)
                for offset, row in enumerate(shard)
                if row.path not in delta.removed
            }
            kept.update(updates)
            # Preorder is stable for readers and checkpoint assembly.
            ordered = []
            stack = ["/"]
            while stack:
                path = stack.pop()
                row = kept.get(path)
                if row is None:
                    raise VersionUnavailable("invalid_structure")
                ordered.append(row)
                stack.extend(reversed(row[0].children))
            if len(ordered) != len(kept):
                raise VersionUnavailable("invalid_structure")
            rows = tuple(
                tuple(item[0] for item in ordered[index : index + SHARD_NODES])
                for index in range(0, len(ordered), SHARD_NODES)
            )
            secrets = tuple(
                tuple(item[1] for item in ordered[index : index + SHARD_NODES])
                for index in range(0, len(ordered), SHARD_NODES)
            )
            index = {
                row.path: (shard_no, offset)
                for shard_no, shard in enumerate(rows)
                for offset, row in enumerate(shard)
            }
        else:
            rows = list(old.nodes)
            secrets = list(old.secrets)
            changed_nodes = {}
            changed_secrets = {}
            for path, (row, secret) in updates.items():
                shard_no, offset = old.index[path]
                if shard_no not in changed_nodes:
                    changed_nodes[shard_no] = list(rows[shard_no])
                    changed_secrets[shard_no] = list(secrets[shard_no])
                changed_nodes[shard_no][offset] = row
                changed_secrets[shard_no][offset] = secret
            for shard_no, shard in changed_nodes.items():
                rows[shard_no] = tuple(shard)
                secrets[shard_no] = tuple(changed_secrets[shard_no])
            rows = tuple(rows)
            secrets = tuple(secrets)
            index = old.index
            server_state, source_address = metadata
            retained = (
                old.retained_bytes
                + len(server_state)
                - len(old.server_state)
                + len(source_address)
                - len(old.source_address)
            )
            for path, (row, secret) in updates.items():
                shard_no, offset = old.index[path]
                retained += _row_bytes(row, secret) - _row_bytes(
                    old.nodes[shard_no][offset], old.secrets[shard_no][offset]
                )
        return self._make_version(
            rows,
            secrets,
            index,
            revision,
            retained_bytes=retained,
            updates=None if delta.structural else updates,
            metadata=metadata,
        )

    def pin(self) -> StateVersion:
        if self.transaction_open():
            raise VersionUnavailable("state_changing")
        self.flush()
        if not self.ready:
            raise VersionUnavailable(self.error or "not_ready")
        assert self.current is not None
        return self.current


# Preserve the builtin callbacks even when customized before Scheduler import.
_RUN_EFFECT_BASELINE = _run_effect_fingerprint(VersionStore)
