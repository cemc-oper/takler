"""Stage a large first Load without lending live Python objects to workers."""

import asyncio
from dataclasses import dataclass

from takler.core import Bunch, Flow
from takler.exceptions import FlowStateError, InvalidRequestError
from takler.schema.definition import DefinitionDocument, DefinitionError
from takler.serialization.builder import _construct_document, validate_references, walk
from takler.serialization.registry import safe_codec, using_registry
from takler.serialization.version import VersionStore

from .tree import LiveTree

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


@safe_codec
def _build(stage, document, native, registry, redacted, max_bytes):
    """Only built-ins, detached handles and a new registry are used here."""
    with using_registry(registry):
        flow = _construct_document(document, registry)
        if type(flow) is not Flow:
            raise DefinitionError("invalid_structure")
        validate_references(flow)
        for node in walk(flow):
            for expr in (node.trigger_expression, node.complete_trigger_expression):
                if expr is not None:
                    expr._validated_in_core(node)
        stage.root.add_flow(flow)
        try:
            LiveTree(stage.root, native)
        except (ValueError, LookupError) as exc:
            code = str(exc).partition(" at ")[0]
            raise DefinitionError(
                code
                if code
                in {"expression_syntax", "unresolved_reference", "invalid_reference"}
                else "invalid_field"
            ) from None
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
    if request.flow_type != "json" or len(request.flow_bytes) < MIN_BACKGROUND_BYTES:
        return None
    async with scheduler._initial_load:
        tree = scheduler.core_backend.tree
        store = scheduler.version_store
        bunch = scheduler.bunch
        if (
            bunch.flows
            or bunch.children
            or tree.components
            or tree.dirty
            or tree.closed
            or not store.ready
            or store.registry.document_model() is not DefinitionDocument
        ):
            return None
        root = Bunch(name=bunch.name)
        root.server_config = bunch.server_config.model_copy()
        root.server_state = bunch.server_state
        if root.to_dict() != bunch.to_dict():
            return None
        root._version_identity = bunch._version_identity
        stage = InitialLoad(
            scheduler.query_changes.revision, tree.serial, root, store.status_provider()
        )
        # Shield and drain on cancellation. A retry cannot accumulate large
        # worker-owned trees behind an abandoned request.
        worker = asyncio.create_task(
            asyncio.to_thread(
                _build,
                stage,
                request.flow_bytes,
                tree.native,
                store.registry,
                store.redacted_parameters,
                store.max_bytes,
            )
        )
        try:
            return await asyncio.shield(worker)
        except asyncio.CancelledError:
            await asyncio.gather(worker, return_exceptions=True)
            raise
        except DefinitionError as exc:
            raise InvalidRequestError(f"invalid flow definition: {exc.code}") from None


def apply(scheduler, stage, request):
    if scheduler.bunch._service_stopping:
        raise FlowStateError("service is stopping")
    if stage is not None and stage.current(scheduler):
        stage.publish(scheduler)
    else:
        # A concurrent local edit or Load won. Revalidate against the current
        # registry, preserving duplicate-name and cross-flow behaviour.
        scheduler.run_command_load(request)
