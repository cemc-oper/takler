"""Instance-local registration and publication of Python object handles."""

from __future__ import annotations

import asyncio
from dataclasses import dataclass
import weakref

from takler.core import HaltCause, NodeStatus
from takler.core import task_node as hooks
from takler.core._fields import LIMIT
from takler.exceptions import FlowStateError, UnsupportedValueError
from takler.tasks.shell.shell_runner import command_budget, hold_start
from takler.tasks.shell.shell_script_task import uses_builtin_submit

from .builder import Layout
from .fields import bind, capture, components, detach


class _Withdrawn(FlowStateError):
    """An automatic candidate lost a dependency inside a synchronous hook."""


@dataclass(slots=True)
class _Automatic:
    ref: Reference
    caller: asyncio.Task
    slot: object
    generation: str | None = None
    attempt: str | None = None
    claimed: bool = False


class RegistryOwner:
    """A prepared, unpublished set of handles can move as one unit."""

    __slots__ = ("target", "custom_serializers", "has_shell")

    def __init__(self, tree):
        self.target = weakref.ref(tree)
        self.custom_serializers = False
        self.has_shell = False

    def __call__(self):
        return self.target()


@dataclass(frozen=True, slots=True)
class Reference:
    owner: RegistryOwner
    index: int
    pos: int = 0

    @property
    def tree(self):
        tree = self.owner()
        if tree is None or tree.closed:
            raise RuntimeError("detached node")
        return tree

    def command(self, operation, **args):
        self.resolve()
        try:
            return self.tree.core.command(self.index, operation, **args)
        except RuntimeError as exc:
            if str(exc) == "unresolved submission":
                raise FlowStateError(
                    "unknown external submission requires operator verification"
                ) from None
            raise FlowStateError(str(exc)) from None
        finally:
            self.tree.publish()

    def take_reservation(self, generation, attempt):
        invocation = self.tree._automatic
        if (
            invocation is None
            or invocation.ref is not self
            or invocation.claimed
            or not attempt
            or invocation.attempt != attempt
            or invocation.generation != generation
            or invocation.caller is not asyncio.current_task()
        ):
            return None
        invocation.claimed = True
        return invocation.slot

    def run(self):
        task = self.resolve()
        tree = self.tree
        core = tree.core

        def blocked(error):
            # Prepare and authorize already check the complete claim set. Only
            # inspect a refused request to retain the public error distinction.
            if not core.ready(self.index):
                if task.unresolved_limits_up():
                    raise FlowStateError(
                        "task has unresolved in-limit reference"
                    ) from None
                raise FlowStateError("task limit has no capacity") from None
            raise FlowStateError(str(error)) from None

        flow = task.get_flow()
        if flow.definition_generation is None:
            flow.ensure_definition_generation()
        generation = flow.definition_generation
        try:
            serial = core.prepare(
                self.index,
                generation,
                str(hooks.uuid4()),
                hooks.secrets.token_urlsafe(32),
            )
        except RuntimeError as exc:
            blocked(exc)

        rollback = False

        def authorize():
            invocation = tree._automatic
            automatic = invocation is not None and invocation.ref is self
            try:
                if automatic and (
                    tree.dirty
                    or tree.core is not core
                    or not uses_builtin_submit(task)
                    or not core.candidate_ready(self.index)
                ):
                    raise _Withdrawn("automatic submission no longer eligible")
                core.authorize(self.index, serial)
                if automatic:
                    invocation.generation = generation
                    invocation.attempt = task.attempt_id
                if tree.timing is not None:
                    tree.timing.mark(
                        "authorized",
                        task.node_path,
                        task.attempt_id,
                        generation,
                        task.try_no,
                    )
            except RuntimeError as exc:
                blocked(exc)

        def reject():
            nonlocal rollback
            rollback = True

        try:
            # Rust has already installed the provisional identity. Extension
            # hooks execute without an outstanding borrow of the engine.
            index = tree.bunch._artifact_path_index
            if index is not None and not index.matches(task):
                tree.bunch._artifact_path_index = None
            try:
                hooks._refresh_prepared(task)
            except UnsupportedValueError:
                reject()
                raise
            timing = tree.timing
            if timing is None or not timing.detail:
                return hooks.Task._run_hooks(task, authorize, reject)
            start = timing.now()
            try:
                return hooks.Task._run_hooks(task, authorize, reject)
            finally:
                timing.mark("hooks", task.node_path, value=timing.now() - start)
        finally:
            # An inline completion may already have settled this ticket and
            # started another task. Never cancel a different preparation.
            invocation = tree._automatic
            if (
                invocation is not None
                and invocation.ref is self
                and not invocation.attempt
            ):
                rollback = True
            core.release(self.index, serial, rollback)
            if rollback:
                tree.bunch._artifact_path_index = None
            tree.publish()

    def report(self, kind, detail="", *, permit=None):
        task = self.resolve()
        tree = self.tree
        if (
            kind != "init"
            and permit is None
            and tree.bunch._cancellations
            and task.node_path in tree.bunch._cancellations
        ):
            raise FlowStateError("cancellation pending")
        now = hooks.datetime.now(hooks.timezone.utc).isoformat()
        if kind == "abort" and tree.core.pending():
            task.ended_at = now
            if tree.core.settled(self.index, detail):
                tree.publish()
                return True
        if (
            task.state.node_status not in (NodeStatus.submitted, NodeStatus.active)
            or not task.attempt_id
            or not task.definition_generation
        ):
            return False
        tree.core.report(
            self.index,
            task.definition_generation,
            task.attempt_id,
            kind,
            detail,
            now,
            permit,
        )
        if tree.timing is not None:
            tree.timing.mark(
                kind, task.node_path, task.attempt_id, task.definition_generation
            )
        if "_submission_token" in vars(task) and kind != "init":
            task._submission_token = None
        tree.publish()
        if kind == "init" and tree.observe is not None:
            tree.observe(
                task.node_path,
                "init",
                identity=(
                    task._version_identity,
                    task.definition_generation,
                    task.attempt_id,
                ),
            )
        return True

    def resolve(self):
        tree = self.tree
        if self.index >= len(tree.nodes):
            raise RuntimeError("detached node")
        node = tree.nodes[self.index]
        if vars(node).get("_native_ref") is not self:
            raise RuntimeError("detached node")
        return node


@dataclass(slots=True)
class Registration:
    prior: object
    serial: int
    core: object
    layout: Layout
    components: list
    seen: set


class LiveTree:
    """Stage every fallible operation before publishing a complete registry.

    Layout is temporary. The registry holds only original objects in native
    preorder. A chain of edits after add_flow(name) is batched until the
    next operation that needs the updated definition.
    """

    def __init__(self, bunch, native):
        if getattr(bunch, "_native_tree", None) is not None:
            raise ValueError("Bunch already has an owner")
        self.bunch = bunch
        self.timing = None
        self.observe = None
        self._automatic = None
        self.on_schedule = None
        self.closed = False
        self.serial = 0
        self.owner = RegistryOwner(self)
        self.native = native
        self.nodes = []
        self.components = []
        self.dirty = False
        self.core = None
        self.quarantined = False
        try:
            self.install(bunch.flows)
        except (RuntimeError, ValueError) as exc:
            # A scheduler can be constructed for diagnostics *after* a
            # checkpoint validation failure. Keep the rejected builder out
            # of the engine. Resuming must revalidate the full registration.
            if (
                HaltCause.checkpoint_failure not in bunch.server_state.halt_causes
                or not (
                    str(exc).startswith("duplicate_name at ")
                    or str(exc) == "capacity unavailable"
                )
            ):
                raise
            self.install({})
            self.quarantined = self.dirty = True
        bunch._native_tree = self
        vars(bunch).pop("_host_service", None)
        vars(bunch).pop("_host_stopping", None)

    def install(self, flows):
        self.activate(self.prepare(flows))

    def prepare(self, flows, root=None, *, bind_flows=()):
        if self.closed:
            raise RuntimeError("detached Bunch")
        if self.core is not None and self.core.pending():
            raise FlowStateError("cannot replace a tree during submission")
        previous_core, serial = self.core, self.serial
        root = self.bunch if root is None else root
        layout = Layout(root, flows, bind_flows=bind_flows)
        staged = []
        seen = set()
        for index, node in enumerate(layout.nodes):
            ref = vars(node).get("_native_ref")
            if ref is not None:
                if ref.tree is not self:
                    raise ValueError("node belongs to another Bunch")
                layout.previous.append((index, ref.index))
            main = Reference(self.owner, index)
            for obj, fields, pos in components(node):
                prior = vars(obj).get("_native_ref")
                if id(obj) in seen or (prior is not None and prior.tree is not self):
                    raise ValueError("a mutable field cannot belong to two nodes")
                seen.add(id(obj))
                capture(layout, node, index, obj, fields, pos)
                staged.append(
                    (
                        obj,
                        fields,
                        main if not pos else Reference(self.owner, index, pos),
                    )
                )
        for pos, pool in enumerate(root.limits):
            prior = vars(pool).get("_native_ref")
            if id(pool) in seen or (prior is not None and prior.tree is not self):
                raise ValueError("a mutable field cannot belong to two nodes")
            seen.add(id(pool))
            staged.append((pool, LIMIT, Reference(self.owner, len(layout.nodes), pos)))
        for obj, fields, ref in staged:
            if fields is LIMIT:
                owner = None if ref.index == len(layout.nodes) else ref.index
                if obj.value or obj.node_paths:
                    layout.usage.append(
                        (owner, obj.name, obj.value, sorted(obj.node_paths))
                    )
        candidate = self.native.LiveCore(layout.encode(), previous_core)
        if root.recovery_held:
            candidate.protect_recovery(root._recovery_permit)
        return Registration(previous_core, serial, candidate, layout, staged, seen)

    def activate(self, plan):
        if self.core is not plan.prior or self.serial != plan.serial or self.closed:
            raise FlowStateError("registration changed during preparation")
        layout, staged, seen = plan.layout, plan.components, plan.seen
        if self.bunch._cancellation_permits:
            indexes = {id(n): i for i, n in enumerate(layout.nodes)}
            for path, (task, permit) in self.bunch._cancellation_permits.items():
                if id(task) not in indexes or task.node_path != path:
                    raise FlowStateError("cancellation pending")
                plan.core.protect_attempt(
                    indexes[id(task)], *self.bunch._cancellations[path], permit
                )
        for obj, fields, _ in self.components:
            if id(obj) not in seen:
                detach(obj, fields)
        # A full rebind is the only point at which every possible old
        # instance override has either been detached or checked again.
        self.owner.custom_serializers = False
        self.owner.has_shell = False
        for obj, fields, ref in staged:
            bind(obj, fields, ref)
        for expr, node in layout.validated_expressions:
            expr._validated_in_core(node)
        self.components = staged
        self.nodes = layout.nodes
        self.calendar_hooks = layout.calendar_hooks
        self.builtin_nodes = layout.builtin_nodes
        self.core = plan.core
        self.registration = object()
        if self.bunch.recovery_held:
            self.bunch._recovery_revision += 1
        for parameter in self.bunch.user_parameters.values():
            vars(parameter)["_root_owner"] = self.owner
        self.serial += 1
        self.quarantined = self.dirty = False

    def adopt_initial(self, candidate):
        """Publish one detached, fully bound registry into an empty server."""
        self.bunch._require_control()
        if self.closed or self.components or self.bunch.flows or self.dirty:
            raise FlowStateError("initial registration is stale")
        self.core, self.owner = candidate.core, candidate.owner
        self.registration = object()
        self.owner.target = weakref.ref(self)
        self.nodes, self.components = candidate.nodes, candidate.components
        self.calendar_hooks = candidate.calendar_hooks
        self.builtin_nodes = candidate.builtin_nodes
        self.serial += 1
        candidate.closed = True
        candidate.nodes, candidate.components = [], []
        candidate.core = candidate.bunch = None

    def artifact_owners(self):
        """Return a sparse view for an exact built-in registration, else walk."""
        if (
            self.closed
            or self.dirty
            or not self.builtin_nodes
            or self.bunch.children
            or not hasattr(self.core, "artifact_owners")
        ):
            return None
        return [self.nodes[i] for i in self.core.artifact_owners()]

    def _check_artifacts(self, changes):
        index = self.bunch._artifact_path_index
        if index is None:
            return
        # Rust can clear a whole attempt without going through Task.__setattr__.
        # Keep normal host edits and receipts incremental. Rebuild lazily
        # after any reset that changed file ownership or registry layout.
        for path, groups, invalidate in changes:
            if invalidate or ("artifacts" in groups and not self.builtin_nodes):
                self.bunch._artifact_path_index = None
                return
            if "artifacts" in groups:
                task = self.bunch.find_node(path)
                if isinstance(task, hooks.Task) and not index.matches(task):
                    self.bunch._artifact_path_index = None
                    return

    def publish(self):
        changes, scheduling = self.core.commit_schedule()
        if not changes:
            return
        try:
            self.serial += 1
            if self.bunch.recovery_held and any(
                invalidate or path != "/" or set(groups) - {"service"}
                for path, groups, invalidate in changes
            ):
                self.bunch._recovery_revision += 1
            if self.timing is not None:
                for path, _, _ in changes:
                    self.timing.mark("applied", path)
            self._check_artifacts(changes)
            tracker = getattr(self.bunch, "_query_tracker", None)
            if tracker is not None:
                tracker.begin()
                try:
                    for path, groups, invalidate in changes:
                        tracker.mark(path, *groups, invalidate=invalidate)
                finally:
                    tracker.end()
        finally:
            if scheduling:
                path = changes[0][0] if len(changes) == 1 else "/"
                if self.timing is not None and "limit_free" in scheduling:
                    self.timing.mark("limit_free", path)
                if self.on_schedule is not None:
                    self.on_schedule(path, scheduling)

    def flush(self):
        if self.closed:
            raise RuntimeError("detached Bunch")
        if self.dirty:
            self.install(self.bunch.flows)
        return self.core

    @staticmethod
    def shell_budget():
        """Resolve the executor's shared budget in the scheduler's running loop."""
        return command_budget()

    def hold_pending_start(self, node, generation: str, attempt: str):
        """Suspend a pending launch only if this tree owns the exact attempt."""
        return hold_start(self.bunch, node, generation, attempt)

    def retry_shell(self, index, budget):
        """Revalidate one registered candidate, including compact range entries."""
        if self.bunch.recovery_held:
            return
        node = self.nodes[index]
        if self.timing is not None:
            self.timing.counts["retry_visits"] += 1
        if not uses_builtin_submit(node):
            return
        if self.observe is not None:
            self.observe(node.node_path, None)
        ready = self.core.candidate_ready(index)
        self._checks(self.core)
        if ready:
            if self.timing is not None:
                self.timing.mark("retry", node.node_path)
            self._submit(self.core, node, False, budget)

    def _submit(self, core, node, prepared, capacity):
        if self.bunch.recovery_held or core is not self.core:
            return
        ref = node._native_ref
        outer = self._automatic
        slot = None
        try:
            if capacity is not None and uses_builtin_submit(node):
                slot = capacity.try_reserve()
                if slot is None:
                    if self.observe is not None:
                        self.observe(node.node_path, "local_capacity")
                    if (defer := getattr(capacity, "defer", None)) is not None:
                        defer(node)
                    elif self.timing is not None:
                        self.timing.mark("waiting", node.node_path)
                    return
                self._automatic = _Automatic(ref, asyncio.current_task(), slot)
                if self.timing is not None:
                    slot.observe(self.timing, node.node_path)
            if not prepared:
                # The native hint also covers an unrecognized Python override.
                # Restore the ordinary non-forced preparation in that case.
                core.prepare_candidate(ref.index)
            hooks.ensure_synchronous_task(node)
            try:
                hooks._synchronous_result(node.run())
            except _Withdrawn:
                # The hook changed a guard. A later write can make it ready again.
                return
        finally:
            self._automatic = outer
            if slot is not None:
                slot.release()
            # A stale hint may have consumed a serial but never an identity.
            core.release(ref.index, 0, True)
            self.publish()

    def _checks(self, core):
        if self.observe is not None:
            for path, reason, completion in core.observations():
                self.observe(path, reason or "checked", completion)

    def steps(self, flow, budget, capacity=None):
        """Yield consumed child slots, stopping at each synchronous host effect."""
        core = self.flush()
        walk = core.walk(flow._native_ref.index)
        while self.core is core and not self.closed:
            timing = self.timing
            detail = timing is not None and timing.detail
            if detail:
                start = timing.now()
            try:
                visited, action, path = core.visit(
                    walk,
                    budget() if callable(budget) else budget,
                    capacity is None or capacity.available,
                )
            finally:
                self._checks(core)
                if detail:
                    timing.counts["visit_ns"] += timing.now() - start
                self.publish()
            if self.timing is not None:
                self.timing.counts["visits"] += visited
                self.timing.counts["bindings"] += 1
                if action in {"submit", "wait", "host"}:
                    self.timing.mark("checked", path, value=visited)
            if action in {"submit", "wait", "host"}:
                node = self.bunch.find_node(path)
                if node is None:
                    raise RuntimeError("detached scheduling target")
                if action == "host":
                    hooks._synchronous_result(node.resolve_dependencies())
                else:
                    self._submit(core, node, action == "submit", capacity)
            if visited:
                yield visited
            if action == "done" or self.dirty:
                return

    def prepare_restore(self, candidate, runtime, attempts):
        """Require a complete, already halted registry before revoking any handle."""
        plan = self.prepare(candidate.flows, candidate)
        if len(plan.layout.paths) + 1 != len(runtime) or any(
            path not in runtime for path in plan.layout.paths
        ):
            raise FlowStateError("incomplete recovery layout")
        plan.core.audit_recovery(
            {
                path: state["definition_generation"]
                for path, state in runtime.items()
                if state["kind"] == "flow"
            },
            {
                path: (secret["attempt_id"], secret["password"])
                for path, secret in attempts.items()
            },
        )
        return plan

    def restore(self, plan):
        self.activate(plan)
        for flow in self.bunch.flows.values():
            vars(flow)["bunch"] = None

    def close(self):
        if self.closed:
            return
        for obj, fields, _ in self.components:
            detach(obj, fields)
        self.bunch._host_service = self.bunch.server_state
        self.bunch._host_stopping = self.bunch._service_stopping
        vars(self.bunch).pop("_native_tree", None)
        self.components.clear()
        self.nodes.clear()
        self.bunch = self.core = None
        self.closed = True

    def attach(self, additions, *, complete=False):
        """Register the joint candidate before moving any builder-owned Flow."""
        self.bunch._require_control()
        flows = self.bunch.flows.copy()
        sources = {}
        for flow in additions:
            source = flow.bunch
            if source is not None and source is not self.bunch:
                if (
                    getattr(source, "_native_tree", None) is not None
                    or getattr(source, "_query_tracker", None) is not None
                    or source.flows.get(flow.name) is not flow
                ):
                    raise ValueError("Flow already belongs to another Bunch")
                if id(source) not in sources:
                    sources[id(source)] = source, source.flows.copy()
                del sources[id(source)][1][flow.name]
            flows[flow.name] = flow

        if complete:
            self._install_batch(flows, additions)
        else:
            for flow in additions:
                flow.ensure_definition_generation()
            self.install(flows)

        # Replacing the source map preserves any active builder iterator.
        for source, remaining in sources.values():
            source.flows = remaining
            source._artifact_path_index = None
        for flow in additions:
            previous = self.bunch.flows.get(flow.name)
            if previous is not None and previous is not flow:
                previous.bunch = None
            self.bunch.flows[flow.name] = flow
            flow.bunch = self.bunch
        self.bunch._artifact_path_index = None
        if self.on_schedule is not None:
            self.on_schedule("/", ("definition",))
        tracker = getattr(self.bunch, "_query_tracker", None)
        if tracker is not None:
            tracker.begin()
            try:
                for flow in additions:
                    tracker.mark("/" + flow.name, invalidate=True)
            finally:
                tracker.end()

    def _install_batch(self, flows, additions):
        from takler.core import Bunch, Flow, Task
        from takler.serialization.builder import reference_bindings, walk

        candidate = Bunch()
        candidate.flows = {flow.name: flow for flow in additions}
        claims = list(reference_bindings(candidate, self.bunch))
        # Until activation these fields belong to the caller's detached objects.
        # Keep retries after malformed definitions indistinguishable from fresh input.
        fresh = [
            node
            for node in walk(candidate)
            if isinstance(node, (Flow, Task)) and node.definition_generation is None
        ]
        try:
            for flow in additions:
                flow.ensure_definition_generation()
            plan = self.prepare(flows, bind_flows=candidate.flows.keys())
        except BaseException:
            for node in fresh:
                node.definition_generation = None
            raise
        self.activate(plan)
        for item, target in claims:
            item.limit = target

    def detach(self, name):
        self.bunch._require_control()
        flows = self.bunch.flows.copy()
        del flows[name]
        self.install(flows)
