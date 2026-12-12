"""Instance-local registration and publication of Python object handles."""

from __future__ import annotations

from dataclasses import dataclass

from takler.exceptions import FlowStateError

from .builder import Layout
from .fields import bind, capture, components, detach


@dataclass(frozen=True, slots=True)
class Reference:
    tree: LiveTree
    index: int
    pos: int = 0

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

    def resolve(self):
        tree = self.tree
        if self.index >= len(tree.nodes):
            raise RuntimeError("detached node")
        node = tree.nodes[self.index]
        if vars(node).get("_native_ref") is not self:
            raise RuntimeError("detached node")
        return node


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
        self.native = native
        self.nodes = []
        self.components = []
        self.dirty = False
        self.core = None
        self.install(bunch.flows)
        bunch._native_tree = self

    def install(self, flows):
        layout = Layout(self.bunch, flows)
        staged = []
        seen = set()
        for index, node in enumerate(layout.nodes):
            ref = vars(node).get("_native_ref")
            if ref is not None:
                if ref.tree is not self:
                    raise ValueError("node belongs to another Bunch")
                layout.previous.append((index, ref.index))
            main = Reference(self, index)
            for obj, fields, pos in components(node):
                prior = vars(obj).get("_native_ref")
                if id(obj) in seen or (prior is not None and prior.tree is not self):
                    raise ValueError("a mutable field cannot belong to two nodes")
                seen.add(id(obj))
                capture(layout, node, index, obj, fields, pos)
                staged.append(
                    (obj, fields, main if not pos else Reference(self, index, pos))
                )
        candidate = self.native.LiveCore(layout.encode(), self.core)
        for obj, fields, _ in self.components:
            if id(obj) not in seen:
                detach(obj, fields)
        for obj, fields, ref in staged:
            bind(obj, fields, ref)
        self.components = staged
        self.nodes = layout.nodes
        self.calendar_hooks = layout.calendar_hooks
        self.core = candidate
        self.dirty = False

    def publish(self):
        changes = self.core.commit()
        tracker = getattr(self.bunch, "_query_tracker", None)
        if tracker is None or not changes:
            return
        tracker.begin()
        try:
            for path, groups, invalidate in changes:
                tracker.mark(path, *groups, invalidate=invalidate)
        finally:
            tracker.end()

    def flush(self):
        if self.dirty:
            self.install(self.bunch.flows)
        return self.core

    def attach(self, flow):
        if flow.bunch is not None and flow.bunch is not self.bunch:
            raise ValueError("Flow already belongs to another Bunch")
        flows = self.bunch.flows.copy()
        previous = flows.get(flow.name)
        flows[flow.name] = flow
        self.install(flows)
        if previous is not None and previous is not flow:
            previous.bunch = None

    def detach(self, name):
        flows = self.bunch.flows.copy()
        del flows[name]
        self.install(flows)
