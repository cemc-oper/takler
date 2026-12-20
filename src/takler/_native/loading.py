"""Stage built-in definitions and publish only under the service writer lock."""

import asyncio
import json
from dataclasses import dataclass

from takler.core import Bunch, Flow
from takler.exceptions import FlowStateError, InvalidRequestError
from takler.schema.definition import DefinitionDocument, DefinitionError
from takler.serialization.builder import _construct_document, validate_references, walk
from takler.serialization.registry import get_registry, safe_codec, using_registry
from takler.serialization.version import VersionStore

from .builder import Layout
from .fields import bind, components
from .tree import LiveTree, Reference

MIN_BACKGROUND_BYTES = 128 * 1024


@dataclass(slots=True)
class InitialLoad:
    revision: int
    serial: int
    root: Bunch
    status: dict
    version: object = None

    def current(self, scheduler):
        bunch = scheduler.bunch
        tree = scheduler.core_backend.tree
        return (
            not bunch.flows
            and not tree.closed
            and not tree.dirty
            and tree.serial == self.serial
            and not bunch._service_stopping
            and scheduler.query_changes.revision == self.revision
            and scheduler.version_store.status_provider() == self.status
            and bunch.server_config == self.root.server_config
            and bunch.name == self.root.name
        )

    def publish(self, scheduler):
        scheduler.bunch._require_control()
        # Called synchronously under the normal writer lock and transaction.
        tree = scheduler.core_backend.tree
        bunch = scheduler.bunch
        flow = next(iter(self.root.flows.values()))
        tree.adopt_initial(self.root._native_tree)
        flow.bunch = bunch
        bunch.flows[flow.name] = flow
        bunch._artifact_path_index = None
        scheduler.notify_query_change(flow.node_path, invalidate=True)
        scheduler.version_store.install_prepared(self.version)
        return True


@dataclass(slots=True)
class Addition:
    """A detached Flow. No prior runtime or reservations are copied."""

    offset: int
    owner: object
    flow: Flow
    nodes: list
    handles: list
    raw: bytes
    generation: str
    has_claims: bool

    def current(self, scheduler):
        tree = scheduler.core_backend.tree
        return (
            tree.owner is self.owner
            and len(tree.nodes) == self.offset
            and not tree.closed
            and not tree.dirty
            and not tree.bunch.limits
            and not tree.core.pending()
            and scheduler.version_store.ready
        )

    def publish(self, scheduler):
        scheduler.bunch._require_control()
        tree = scheduler.core_backend.tree
        bunch = scheduler.bunch
        flow = self.flow
        if flow.name in bunch.flows:
            raise FlowStateError("flow already exists", flow_name=flow.name)
        if self.has_claims:
            # Resolve Python references against the *current* old flows. Rust
            # independently verifies and binds the same claims on insertion.
            validate_references(flow, bunch)
            _bind(self.handles)
        try:
            added = tree.core.append(
                self.raw, self.generation, self.offset, len(self.nodes)
            )
        except (ValueError, LookupError) as exc:
            raise _definition_error(exc) from None
        if not added:
            return False
        # The validated Rust suffix and Python handles have identical
        # preorder. No yields between adding it and publishing the journal.
        tree.nodes.extend(self.nodes)
        tree.components.extend(self.handles)
        flow.bunch = bunch
        bunch.flows[flow.name] = flow
        bunch._artifact_path_index = None
        tree.publish()
        return True


def _definition_error(exc):
    code = str(exc).partition(" at ")[0]
    if code not in {"expression_syntax", "unresolved_reference", "invalid_reference"}:
        code = "invalid_field"
    return DefinitionError(code)


def _construct_flow(document, registry):
    flow = _construct_document(document, registry)
    if type(flow) is not Flow:
        raise DefinitionError("invalid_structure")
    for node in walk(flow):
        for expr in (node.trigger_expression, node.complete_trigger_expression):
            if expr is not None:
                # Defer Python AST materialization. Native validation still
                # happens before either kind of Load can become visible.
                expr._validated_in_core(node)
    return flow


def _bind(handles):
    for obj, fields, ref in handles:
        bind(obj, fields, ref)


@safe_codec
def _addition(document, registry, offset, owner):
    # owner is a weak indirection used only to construct references. Never
    # follow it to the live tree from the worker.
    with using_registry(registry):
        flow = _construct_flow(document, registry)
        flow.ensure_definition_generation()
        generation = flow.definition_generation
        layout = Layout(Bunch(), {flow.name: flow})
        if (
            not layout.builtin_nodes
            or layout.flat
            or layout.hooks
            or layout.calendar_hooks
            or layout.deferred
        ):
            return None
        raw = json.dumps(
            layout.definition["root"]["flows"][0],
            separators=(",", ":"),
            ensure_ascii=False,
            allow_nan=False,
        ).encode()
        handles = []
        has_claims = False
        for index, node in enumerate(layout.nodes, start=offset):
            if node.in_limit_manager.in_limit_list:
                has_claims = True
            main = Reference(owner, index)
            for obj, fields, pos in components(node):
                handles.append(
                    (obj, fields, main if not pos else Reference(owner, index, pos))
                )
        if not has_claims:
            _bind(handles)
        return Addition(
            offset, owner, flow, layout.nodes, handles, raw, generation, has_claims
        )


@safe_codec
def _build(stage, document, native, registry, redacted, max_bytes):
    """Only built-ins, detached handles and a new registry are used here."""
    with using_registry(registry):
        flow = _construct_flow(document, registry)
        validate_references(flow)
        stage.root.add_flow(flow)
        try:
            LiveTree(stage.root, native)
        except (ValueError, LookupError) as exc:
            raise _definition_error(exc) from None
        store = VersionStore(
            stage.root,
            status_provider=lambda: stage.status,
            redacted_parameters=redacted,
            registry=registry,
            max_bytes=max_bytes,
            state_version=stage.revision + 1,
            native_version=native.PublicVersion,
        )
        stage.version = store.pin()
        return stage


async def prepare(scheduler, request):
    if request.flow_type != "json":
        return None
    scheduler.bunch._require_control()
    async with scheduler._initial_load:
        tree = scheduler.core_backend.tree
        store = scheduler.version_store
        bunch = scheduler.bunch
        if (
            (len(request.flow_bytes) < MIN_BACKGROUND_BYTES and len(tree.nodes) < 512)
            or bunch.children
            or tree.dirty
            or tree.closed
            or not store.ready
            or store.registry.document_model() is not DefinitionDocument
        ):
            return None
        if bunch.flows:
            # Existing local root pools use a trailing arena slot. Keep
            # the full registration path when this sentinel has to move.
            if bunch.limits or not hasattr(tree.core, "append"):
                return None
            work = asyncio.to_thread(
                _addition,
                request.flow_bytes,
                store.registry,
                len(tree.nodes),
                tree.owner,
            )
        else:
            if tree.components:
                return None
            root = Bunch(name=bunch.name)
            root.server_config = bunch.server_config.model_copy()
            root.server_state = bunch.server_state
            if root.to_dict() != bunch.to_dict():
                return None
            root._version_identity = bunch._version_identity
            stage = InitialLoad(
                scheduler.query_changes.revision,
                tree.serial,
                root,
                store.status_provider(),
            )
            work = asyncio.to_thread(
                _build,
                stage,
                request.flow_bytes,
                tree.native,
                store.registry,
                store.redacted_parameters,
                store.max_bytes,
            )
        try:
            return await _drain(work)
        except DefinitionError as exc:
            raise InvalidRequestError(
                f"invalid flow definition: {exc}. {exc.hint}"
            ) from None


async def _drain(work):
    # A retry must not accumulate worker-owned trees behind an abandoned request.
    worker = asyncio.create_task(work)
    try:
        return await asyncio.shield(worker)
    except asyncio.CancelledError:
        await asyncio.gather(worker, return_exceptions=True)
        raise


async def prepare_replacement(scheduler, request):
    """Prepare an isolated built-in Flow while the writer holds its queue slot.

    The published tree stays readable until the returned commit is called.
    Only detached values are sent to the worker. The original path handles
    definitions which need external bindings during construction.
    """
    scheduler.bunch._require_control()
    from takler.server import flow_replace

    tree = scheduler.core_backend.tree
    bunch = scheduler.bunch
    if (
        len(request.flow_bytes) < MIN_BACKGROUND_BYTES
        or not tree.builtin_nodes
        or tree.closed
        or tree.dirty
        or bunch.children
        or tree.core.pending()
        or get_registry() is not scheduler.version_store.registry
        or scheduler.version_store.registry.document_model() is not DefinitionDocument
    ):
        return None
    old = flow_replace._target(bunch, request.target_path)
    async with scheduler._initial_load:
        try:
            candidate = await _drain(
                asyncio.to_thread(flow_replace._candidate, request, old.name, None)
            )
        except InvalidRequestError:
            # An absolute reference may bind to a different live Flow.
            return None
    if bunch.flows.get(old.name) is not old or tree.dirty or tree.closed:
        raise FlowStateError("replace target changed during preparation")
    commit = flow_replace._prepare(bunch, old, candidate)
    # Let pending loop callbacks run after registry validation. The gate
    # rechecks running tasks, claims, target identity and the registry serial.
    await asyncio.sleep(0.0001)
    if tree.closed or tree.dirty or bunch._service_stopping:
        raise FlowStateError("registration changed during preparation")
    return commit


def apply(scheduler, stage, request):
    scheduler.bunch._require_control()
    if scheduler.bunch._service_stopping:
        raise FlowStateError("service is stopping")
    if stage is not None and stage.current(scheduler):
        try:
            if stage.publish(scheduler):
                return stage.flow if isinstance(stage, Addition) else None
        except DefinitionError as exc:
            raise InvalidRequestError(
                f"invalid flow definition: {exc}. {exc.hint}"
            ) from None
    # A conflicting edit or a local unresolved claim requires revalidation.
    scheduler.run_command_load(request)
    return None
