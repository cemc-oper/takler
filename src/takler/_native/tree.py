"""Instance-local registration and publication of Python object handles."""

from __future__ import annotations

from dataclasses import dataclass

from .builder import Layout


@dataclass(frozen=True, slots=True)
class Reference:
    tree: LiveTree
    index: int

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
        self.dirty = False
        self.core = None
        self.install(bunch.flows)
        bunch._native_tree = self

    def install(self, flows):
        layout = Layout(self.bunch, flows)
        refs = []
        for index, node in enumerate(layout.nodes):
            ref = vars(node).get("_native_ref")
            if ref is not None and ref.tree is not self:
                raise ValueError("node belongs to another Bunch")
            refs.append(Reference(self, index))
        candidate = self.native.LiveCore(layout.encode())
        for node in self.nodes:
            vars(node).pop("_native_ref", None)
        for node, ref in zip(layout.nodes, refs, strict=True):
            vars(node)["_native_ref"] = ref
        self.nodes = layout.nodes
        self.core = candidate
        self.dirty = False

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
