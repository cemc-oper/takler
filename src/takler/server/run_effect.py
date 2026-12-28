"""Bounded effect evidence for conservatively checked builtin operations.

RUN qualification walks the live tree on each target. Extensions can
replace hooks/serializers without notifying the query journal; a cached query
revision or a Task type check cannot certify this operation.
"""

from types import MethodType
import sys
import inspect
import weakref

from takler.core import Bunch, Flow, NodeContainer, Task
from takler.core._fields import Field
from takler.core import _fixed
from takler._native.binding import is_current
from takler._native.fields import EVENT_TASKS, event_serializers_intact
from takler._native.tree import LiveTree, Reference, RegistryOwner
from takler.logging.backends import stdlib_backend
from takler.core._run_effect import CONTROL_FIELDS, CORE_CLASSES, CORE_HELPERS
from takler._run_effect import (
    class_members as _methods,
    stamp as _stamp,
    fingerprint,
    matches_class,
)
from takler.core.bunch import ServerState, ServerConfig
from takler.core.calendar import Calendar
from takler.core.state import State, NodeStatus
from takler.core.limit import InLimitManager
from takler.core.parameter import Parameter
from takler.core.meter import Meter
from takler.core.event import Event
from takler.core.task_node import TaskNodeGeneratedParameters
from takler.core import task_node
from takler.serialization.version import VersionStore, _RUN_EFFECT_BASELINE
from takler.serialization import registry as registry_module
from takler.server.query_changes import QueryChanges

try:
    from takler.logging.backends.loguru_backend import (
        LoguruNamedLogger,
        LoguruBackend,
        _controlled_console,
    )
    from loguru._logger import Logger as LoguruLogger, Core as LoguruCore
except ImportError:
    LoguruNamedLogger = LoguruBackend = LoguruLogger = LoguruCore = None


_RUNTIME = (
    "task_id",
    "aborted_reason",
    "try_no",
    "definition_generation",
    "attempt_id",
    "submission_unknown_reason",
    "submitted_at",
    "started_at",
    "ended_at",
    "job_path",
    "jobout_path",
    "orvix_info_path",
)
_NODE_TYPES = (Bunch, Flow, NodeContainer, Task)
_CLASSES = {**CORE_CLASSES, **registry_module._RUN_EFFECT_CLASSES}
# Builder data slots live in instance dictionaries until registration.
# They are data descriptors and cannot be overridden by an instance value.
_OVERRIDES = {
    cls: frozenset(
        name
        for name in members
        if type(inspect.getattr_static(cls, name, None)) is not Field
    )
    for cls, members in {**_CLASSES, **EVENT_TASKS}.items()
}
_SCHEDULER = None
_HELPERS = ()
_TREE_METHODS = {
    cls: fingerprint(cls) for cls in (LiveTree, Reference, RegistryOwner, Field)
}
_TREE_METHODS.update(CONTROL_FIELDS)


def initialize(scheduler_type):
    """Capture shipped implementations at scheduler module load, before hooks."""
    global _SCHEDULER, _HELPERS
    _SCHEDULER = scheduler_type
    classes = (QueryChanges, scheduler_type)
    _CLASSES[VersionStore] = _RUN_EFFECT_BASELINE
    _OVERRIDES[VersionStore] = frozenset(_RUN_EFFECT_BASELINE)
    for cls in classes:
        methods = _methods(cls)
        _CLASSES[cls] = {name: _stamp(value) for name, value in methods.items()}
        _OVERRIDES[cls] = frozenset(methods)
    module = sys.modules[scheduler_type.__module__]
    _HELPERS = (
        CORE_HELPERS
        + registry_module._RUN_EFFECT_HELPERS
        + ((module, "ensure_synchronous_task", _stamp(module.ensure_synchronous_task)),)
    )


def _plain(value, cls):
    return type(value) is cls and vars(value).keys().isdisjoint(_OVERRIDES[cls])


def _control_logger(value):
    """Single reset/event commands only emit scheduler INFO, never RUN hooks."""
    if type(value) is stdlib_backend._StdlibNamedLogger:
        return stdlib_backend._controlled_info(value)
    return _loguru_info(value, console=True)


def _quiet_logger(value):
    return _loguru_info(value, console=False)


def _loguru_info(value, *, console):
    if LoguruNamedLogger is None or not _plain(value, LoguruNamedLogger):
        return False
    backend, logger = value._backend, value._logger
    return (
        _plain(backend, LoguruBackend)
        and _plain(logger, LoguruLogger)
        and _plain(logger._core, LoguruCore)
        and type(logger._core.min_level) is int
        and type(logger._core.levels_lookup) is dict
        and type(logger._core.levels_lookup.get("INFO")) is tuple
        and type(logger._core.levels_lookup["INFO"][2]) is int
        and logger._core.levels_lookup["INFO"][2] == 20
        and (logger._core.min_level > 20 or (console and _controlled_console(value)))
    )


def _builtin_registry(registry):
    """Builtin classes can still have extension registrations; reject those."""
    if not _plain(registry, registry_module.TypeRegistry):
        return False
    if type(registry._ids) is not dict or type(registry._types) is not dict:
        return False
    builtin_types = registry_module._builtin_node_types()
    if (
        any(type(key) is not str for key in registry._ids)
        or set(registry._ids) != {type_id for _, type_id, _ in builtin_types}
        or len(registry._types) != len(builtin_types)
    ):
        return False

    fields = {
        "type_id",
        "python_type",
        "kind",
        "definition_schema",
        "export_definition",
        "construct",
        "runtime_schema",
        "export_runtime",
        "restore_runtime",
        "query",
        "secret_fields",
        "monitor_fields",
    }
    # Exact default registrations have no user code or mutable type-data aliases.
    for cls, type_id, kind in builtin_types:
        entries = [entry for key, entry in registry._types.items() if key is cls]
        if (
            len(entries) != 1
            or type(entries[0]) is not registry_module.NodeRegistration
        ):
            return False
        entry = entries[0]
        data = vars(entry)
        if any(type(name) is not str for name in data) or set(data) != fields:
            return False
        if (
            type(data["type_id"]) is not str
            or data["type_id"] != type_id
            or type(data["kind"]) is not str
            or data["kind"] != kind
            or data["python_type"] is not cls
            or registry._ids[type_id] is not entry
        ):
            return False
        if any(
            data[name] is not None
            for name in fields
            - {"type_id", "python_type", "kind", "secret_fields", "monitor_fields"}
        ):
            return False
        if any(
            type(data[k]) is not frozenset or data[k]
            for k in ("secret_fields", "monitor_fields")
        ):
            return False
    return True


class RunEffect:
    def __init__(self, target, ancestors):
        self.target = target
        self.ancestors = ancestors
        self.parameters = tuple(
            value
            for name, value in vars(target.generated_parameters).items()
            if name != "node"
        )
        self.before = self.current()

    def current(self):
        # Immutable values of the ENTIRE serialized write set. No query hints,
        # serializers, mutable aliases or revision counters are used as evidence.
        return (
            tuple(getattr(self.target, name) for name in _RUNTIME),
            tuple(node.state.node_status for node in (self.target, *self.ancestors)),
            # Generated parameters can also be aliased from public parameters
            # on unrelated nodes. Track their values even across those aliases.
            tuple(parameter.value for parameter in self.parameters),
        )

    def effect(self):
        return "none" if self.current() == self.before else "partial"


class NativeEffect:
    """A builtin control executes one native command with a change journal."""

    def __init__(self, tree):
        self.tree = tree
        self.serial = tree.serial

    def effect(self):
        return "none" if self.tree.serial == self.serial else "partial"


class RequeueEffect:
    """Compare the visible write set of a single native leaf reset."""

    def __init__(self, tree, node, owner):
        self.core = tree.core
        self.index = owner.index
        self.events = range(len(node.events))
        self.meters = range(len(node.meters))
        self.before = self.current()

    def current(self):
        # reset_node uses set_only. It never swims, and can change limit
        # holders only on a visible status transition. Compare raw scalars
        # so optional empty attempt details equal absent details. Neither a
        # private password nor the existence of a journal entry is evidence.
        read = self.core.read
        i = self.index
        return (
            read(i, "node_status", 0),
            read(i, "is_complete_triggered", 0),
            tuple(read(i, name, 0) for name in _RUNTIME),
            tuple(read(i, "event", pos) for pos in self.events),
            tuple(read(i, "meter", pos) for pos in self.meters),
        )

    def effect(self):
        return "none" if self.current() == self.before else "partial"


def controlled_native(scheduler, target, operation):
    if type(scheduler) is not _SCHEDULER or type(target) is not str:
        return None
    tree = getattr(scheduler.bunch, "_native_tree", None)
    if tree is None or tree.dirty or tree.closed or tree.quarantined:
        return None
    # Restrict the proof to commands that never delegate to descendant
    # methods. In particular RUN, recursive requeue and node FORCE still have
    # their existing extension and partial-effect semantics.
    for cls in (
        Bunch,
        Flow,
        NodeContainer,
        Task,
        QueryChanges,
        VersionStore,
        _SCHEDULER,
    ):
        actual = {name: _stamp(value) for name, value in _methods(cls).items()}
        expected = _CLASSES[cls]
        if cls is _SCHEDULER:
            # Begin, Suspend and Resume never enter the scheduling loop
            # or scan work. Observers of those methods cannot affect this
            # synchronous command. RUN still uses the full fingerprint.
            expected = expected.copy()
            for name in ("run", "_flow_work"):
                actual.pop(name, None)
                expected.pop(name, None)
            if not vars(scheduler).keys().isdisjoint(expected):
                return None
        if actual != expected:
            return None
    if not _plain(scheduler.bunch, Bunch) or not _builtin_registry(
        scheduler.version_store.registry
    ):
        return None
    tracker, store = scheduler.query_changes, scheduler.version_store
    if (
        tracker is not scheduler.bunch._query_tracker
        or not _plain(tracker, QueryChanges)
        or not _plain(store, VersionStore)
    ):
        return None
    for callback, function in (
        (tracker.on_mark, VersionStore.note),
        (tracker.on_commit, VersionStore.enqueue),
    ):
        if (
            type(callback) is not MethodType
            or callback.__self__ is not store
            or callback.__func__ is not function
        ):
            return None
    node = scheduler.bunch.find_node(target)
    if type(node) not in (Flow, NodeContainer, Task) or not _plain(node, type(node)):
        return None
    if operation == "run_command_begin" and type(node) is not Flow:
        return None
    ref = vars(node).get("_native_ref")
    if ref is None or ref.tree is not tree or ref.resolve() is not node:
        return None
    return NativeEffect(tree)


def _controlled_bunch(scheduler, target):
    """Check shared dispatch, registration and tracking assumptions."""
    if (
        _SCHEDULER is None
        or type(scheduler) is not _SCHEDULER
        or type(target) is not str
    ):
        return None
    for cls, expected in _CLASSES.items():
        if not matches_class(cls, expected):
            return None
    if not _plain(scheduler, _SCHEDULER):
        return None
    if any(_stamp(getattr(module, name)) != stamp for module, name, stamp in _HELPERS):
        return None
    bunch = scheduler.bunch
    if not _plain(bunch, Bunch) or type(bunch.flows) is not dict:
        return None
    tracker, store = scheduler.query_changes, scheduler.version_store
    if not _plain(tracker, QueryChanges) or not _plain(store, VersionStore):
        return None
    if bunch._query_tracker is not tracker or store.bunch is not bunch:
        return None
    # Inspect the current context without calling a potentially lazy factory.
    # An unbuilt/default or extension registry retains legacy serialization.
    current_registry = registry_module._current.get()
    if current_registry is None:
        current_registry = registry_module._default
    if not _builtin_registry(current_registry) or not _builtin_registry(store.registry):
        return None
    for callback, function in (
        (tracker.on_mark, VersionStore.note),
        (tracker.on_commit, VersionStore.enqueue),
    ):
        if (
            type(callback) is not MethodType
            or callback.__self__ is not store
            or callback.__func__ is not function
        ):
            return None
    if any(
        type(name) is not str or type(flow) is not Flow or flow.parent is not None
        for name, flow in bunch.flows.items()
    ):
        return None
    return bunch


def _node_owner(tree, node):
    owner = vars(node).get("_native_ref")
    if (
        type(owner) is Reference
        and owner.owner is tree.owner
        and type(owner.index) is int
        and 0 <= owner.index < len(tree.nodes)
        and tree.nodes[owner.index] is node
        and type(owner.pos) is int
        and owner.pos == 0
        and "_native_generated" not in vars(node)
    ):
        return owner
    return None


def _bound_field(value, cls, owner, pos):
    if not _plain(value, cls):
        return False
    ref = vars(value).get("_native_ref")
    return (
        type(ref) is Reference
        and ref.owner is owner.owner
        and type(ref.index) is int
        and ref.index == owner.index
        and type(ref.pos) is int
        and ref.pos == pos
        and "_native_generated" not in vars(value)
    )


def _plain_root(bunch):
    """Bunch fields outside the native registration still appear in snapshots."""
    return (
        _plain(bunch.server_config, ServerConfig)
        and _plain(bunch.state, State)
        and type(bunch.user_parameters) is dict
        and all(_plain(value, Parameter) for value in bunch.user_parameters.values())
        and _plain(bunch.in_limit_manager, InLimitManager)
        and type(bunch.in_limit_manager.in_limit_list) is list
        and not bunch.in_limit_manager.in_limit_list
        and bunch.repeat is None
        and bunch.trigger_expression is None
        and bunch.complete_trigger_expression is None
        and all(
            type(items) is list and not items
            for items in (bunch.children, bunch.events, bunch.meters, bunch.times)
        )
    )


def _plain_child(child, owner):
    if type(child) is NodeContainer or type(child) is Task:
        return _plain(child, type(child))
    return owner.has_shell and any(_plain(child, cls) for cls in EVENT_TASKS)


def _control_target(scheduler, target, *, event=False):
    """Resolve an ordinary registered path without calling custom lookups."""
    from takler.server import scheduler as scheduler_module

    bunch = _controlled_bunch(scheduler, target)
    if (
        bunch is None
        or not _plain_root(bunch)
        or not _control_logger(scheduler_module.logger)
    ):
        return None
    tree = vars(bunch).get("_native_tree")
    if (
        type(tree) is not LiveTree
        or any(
            not matches_class(cls, expected) for cls, expected in _TREE_METHODS.items()
        )
        or not vars(tree).keys().isdisjoint(_TREE_METHODS[LiveTree])
        or tree.bunch is not bunch
        or tree.builtin_nodes is not True
        or tree.dirty is not False
        or tree.closed is not False
        or tree.quarantined is not False
        or type(tree.nodes) is not list
        or type(tree.owner) is not RegistryOwner
        or tree.owner.custom_serializers is not False
        or type(tree.owner.target) is not weakref.ReferenceType
        or tree.owner.target() is not tree
        or type(tree.serial) is not int
        or not is_current(tree.native)
        or type(tree.core) is not tree.native.LiveCore
        or _fixed._source.get() is not None
    ):
        return None
    # Shell registration proves only the serializer and event lookup.
    # Reset and RUN retain their original write-set requirements.
    if tree.owner.has_shell and (not event or not event_serializers_intact()):
        return None
    # The batch adapter has already checked path syntax. Check every
    # object the builtin find_node / find_event loops can encounter.
    path = target.partition(":")[0]
    root, *parts = path[1:].split("/")
    node = bunch.flows.get(root)
    if (
        not _plain(node, Flow)
        or node.bunch is not bunch
        or type(node.name) is not str
        or node.name != root
        or "_begun_hook" in vars(node)
    ):
        return None
    for part in parts:
        if _node_owner(tree, node) is None or type(node.children) is not list:
            return None
        for child in node.children:
            if (
                not _plain_child(child, tree.owner)
                or type(child.name) is not str
                or child.parent is not node
            ):
                return None
            if child.name == part:
                node = child
                break
        else:
            return None
    owner = _node_owner(tree, node)
    if owner is None:
        return None
    return tree, node, owner


def _requeue_target(scheduler, target):
    """Limit native reset to a single registered Task with known scalar slots."""
    resolved = _control_target(scheduler, target)
    if resolved is None:
        return None
    tree, node, owner = resolved
    if (
        type(node) is not Task
        or type(node.children) is not list
        or node.children
        or tree.bunch._artifact_path_index is not None
        or not _bound_field(node.state, State, owner, 0)
        or type(node.times) is not list
        or node.times
        or node.repeat is not None
        or node.trigger_expression is not None
        or node.complete_trigger_expression is not None
    ):
        return None
    for values, cls in ((node.events, Event), (node.meters, Meter)):
        if type(values) is not list or any(
            not _bound_field(value, cls, owner, pos) for pos, value in enumerate(values)
        ):
            return None
    return resolved


def controlled_requeue(scheduler, target):
    resolved = _requeue_target(scheduler, target)
    if resolved is None:
        return None
    tree, node, owner = resolved
    # Extensions can alias generated Parameters into another node's public
    # fields. When there is an attempt, clearing it is already visible.
    # Without one, use snapshots for orphaned bindings whose visibility is
    # impossible to establish locally. Never retain credentials as evidence.
    if node.attempt_id is None and any(
        tree.core.read(owner.index, name, 0) is not None
        for name in ("TAKLER_RID", "TAKLER_ATTEMPT_ID", "job_password")
    ):
        return None
    return RequeueEffect(tree, node, owner)


def controlled_event(scheduler, target):
    """Prove a single native event write without calling a custom lookup."""
    resolved = _control_target(scheduler, target, event=True)
    if resolved is None:
        return None
    tree, node, owner = resolved
    name = target.partition(":")[2]
    if not name or type(node.events) is not list:
        return None
    # Node.find_variable tries events before meters and parameters. Stop
    # at the same first match, including on a container or a flow.
    for pos, event in enumerate(node.events):
        if not _bound_field(event, Event, owner, pos) or type(event.name) is not str:
            return None
        if event.name == name:
            # Field skips identical values. A real write publishes the
            # native journal before the next item, including duplicates.
            return NativeEffect(tree)
    return None


def controlled_run(scheduler, target):
    """Return complete evidence, or None to retain the original full snapshots.

    No extension callable is invoked during qualification. A prepared generation
    and absent limits/repeats bound the write set to target runtime and ancestor
    statuses. Builtin tracking changes only ephemeral query/version metadata.
    """
    from takler.server import scheduler as scheduler_module

    bunch = _controlled_bunch(scheduler, target)
    # Only RUN depends on task logging and the service state. Check the
    # registration before accessing any descriptors backed by the core.
    if (
        bunch is None
        or not _quiet_logger(task_node.logger)
        or not _quiet_logger(scheduler_module.logger)
        or not _plain(bunch.server_state, ServerState)
        or not _plain(bunch.server_config, ServerConfig)
        or type(bunch._service_stopping) is not bool
    ):
        return None
    pending = [bunch, *bunch.flows.values()]
    seen = set()
    while pending:
        node = pending.pop()
        if id(node) in seen:
            return None
        seen.add(id(node))
        cls = type(node)
        if cls not in _NODE_TYPES or not _plain(node, cls):
            return None
        if (
            type(node.name) is not str
            or not _plain(node.state, State)
            or type(node.state.node_status) is not NodeStatus
            or type(node.children) is not list
            or not _plain(node.in_limit_manager, InLimitManager)
            or node.in_limit_manager.node is not node
            or type(node.in_limit_manager.in_limit_list) is not list
            or node.in_limit_manager.in_limit_list
            or type(node.limits) is not list
            or node.limits
            or node.repeat is not None
            or type(node.times) is not list
            or node.times
            or node.trigger_expression is not None
            or node.complete_trigger_expression is not None
            or type(node.user_parameters) is not dict
            or type(node.events) is not list
            or type(node.meters) is not list
        ):
            return None
        # Most tasks have no values here. Avoid allocating three generator
        # objects per node merely to certify empty builtin collections.
        if node.user_parameters and any(
            not _plain(value, Parameter) for value in node.user_parameters.values()
        ):
            return None
        if node.events and any(not _plain(value, Event) for value in node.events):
            return None
        if node.meters and any(not _plain(value, Meter) for value in node.meters):
            return None
        if cls in (Bunch, Flow, NodeContainer):
            counts = node._status_counts
            if counts is not None and (
                type(counts) is not dict
                or any(type(key) is not NodeStatus for key in counts)
                or len(counts) != len(NodeStatus)
                or any(type(value) is not int for value in counts.values())
            ):
                return None
            if type(node._status_child_count) is not int:
                return None
        if cls is Task:
            if node.children:
                return None
        elif cls is Flow and (
            not _plain(node.calendar, Calendar)
            or type(node.begun) is not bool
            or node.bunch is not bunch
            or type(node.definition_generation) is not str
        ):
            return None
        if any(
            type(child) not in _NODE_TYPES or child.parent is not node
            for child in node.children
        ):
            return None
        pending.extend(node.children)
        # Comparing the ordinary builtin path is safe only after its ancestors
        # have been checked; locate the target after the complete qualification.
    found = bunch.find_node(target)
    if type(found) is not Task:
        return None
    ancestors = []
    node = found.parent
    while node is not None:
        ancestors.append(node)
        node = node.parent
    if not ancestors or type(ancestors[-1]) is not Flow:
        return None
    if any(
        type(getattr(found, name)) not in (str, int, type(None)) for name in _RUNTIME
    ):
        return None
    generated = found.generated_parameters
    if (
        not _plain(generated, TaskNodeGeneratedParameters)
        or generated.node is not found
    ):
        return None
    if any(
        not _plain(value, Parameter) or type(value.value) not in (str, int, type(None))
        for name, value in vars(generated).items()
        if name != "node"
    ):
        return None
    return RunEffect(found, ancestors)
