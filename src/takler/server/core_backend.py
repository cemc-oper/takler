"""Select one live decision engine before attaching a scheduler to a Bunch."""

from importlib import import_module
import os

from takler.core import NodeContainer, NodeStatus, ServerStatus, Task
from takler.core.task_node import ensure_synchronous_task


def select_backend():
    backend = os.environ.get("TAKLER_CORE_BACKEND", "python")
    if backend == "python":
        return PythonBackend()
    if backend != "rust":
        raise ValueError("TAKLER_CORE_BACKEND must be python or rust")
    try:
        native = import_module("takler_core_native")
    except (ImportError, OSError) as exc:
        raise RuntimeError("Rust backend requires takler-core-native") from exc
    if getattr(native, "SERVICE_API", None) != 1 or not all(
        callable(getattr(native, name, None))
        for name in (
            "select",
            "accepts_report",
            "launch_allowed",
            "PublicVersion",
            "delta_paths",
            "validate_recovery",
        )
    ):
        raise RuntimeError("incompatible takler-core-native service API")
    return RustBackend(native)


class PythonBackend:
    name = "python"
    native = None
    budget = 1

    def flow_work(self, scheduler, name, flow, now):
        return scheduler._python_flow_work(name, flow, now)


class RustBackend:
    """Keep one mutable host tree. Resolve lazy extension predicates on demand.

    Rust owns admission and identifies the first effect. Apply it synchronously
    before observing later dependencies. No borrowed node survives a yield.
    """

    name = "rust"

    def __init__(self, native):
        self.native = native
        self.calls = 0
        self.budget = 1

    @staticmethod
    def _host_hook(node):
        expected = Task if isinstance(node, Task) else NodeContainer
        return not isinstance(node, expected) or any(
            name in vars(node)
            or getattr(type(node), name) is not getattr(expected, name)
            for name in ("resolve_dependencies", "check_dependencies")
        )

    @staticmethod
    def _observation(node):
        task = isinstance(node, Task)
        if task:
            ensure_synchronous_task(node)
        return [
            task,
            node.state.node_status.value,
            node.is_suspended(),
            None if node.times else True,
            None if node.complete_trigger_expression is not None else False,
            None if node.trigger_expression is not None else True,
            None,
        ]

    def _select(self, nodes, offset):
        # Speculate only over inert built-in tasks. Never evaluate a later
        # expression or extension in advance of a possible earlier effect.
        if self._host_hook(nodes[offset]):
            return 1, "extension", nodes[offset]
        candidates = [tuple(self._observation(nodes[offset]))]
        for i in range(offset + 1, min(len(nodes), offset + self.budget)):
            node = nodes[i]
            if (
                type(node) is not Task
                or self._host_hook(node)
                or node.state.node_status
                in (
                    NodeStatus.queued,
                    NodeStatus.aborted,
                )
            ):
                break
            candidates.append(
                (True, node.state.node_status.value, False, None, None, None, None)
            )
        self.calls += 1
        consumed, action = self.native.select(candidates)
        node = nodes[offset + consumed - 1]
        while action in ("time", "completion", "trigger", "capacity"):
            row = list(candidates[consumed - 1])
            if action == "time":
                row[3] = bool(node.resolve_time_dependencies())
            elif action == "completion":
                row[4] = bool(node.evaluate_complete_trigger())
            elif action == "trigger":
                row[5] = bool(node.evaluate_trigger())
            else:
                row[6] = bool(node.check_in_limit_up())
            candidates[consumed - 1] = tuple(row)
            self.calls += 1
            _, action = self.native.select([tuple(row)])
        return consumed, action, node

    def flow_work(self, scheduler, name, flow, now):
        bunch = scheduler.bunch

        def running():
            return (
                not bunch._service_stopping
                and bunch.server_state.status is ServerStatus.running
                and flow.begun
                and bunch.flows.get(name) is flow
            )

        if not running():
            return
        flow.update_calendar(now)
        stack = [([flow], 0)]
        while stack and running():
            nodes, index = stack[-1]
            if index >= len(nodes):
                stack.pop()
                continue
            consumed, action, node = self._select(nodes, index)
            stack[-1] = (nodes, index + consumed)
            if action == "descend":
                stack.append((node.children, 0))
            elif action == "complete":
                if not node.is_complete_triggered:
                    node.is_complete_triggered = True
                    node.notify_query_change("runtime")
                node.set_node_status(NodeStatus.complete)
            elif action == "extension":
                # Trusted extension resolution is one indivisible host effect.
                # Its own implementation controls traversal of its subtree.
                node.resolve_dependencies()
            elif action == "submit":
                node.run()
            elif action != "skip":
                raise RuntimeError("unexpected native scheduling decision")
            if node is not flow:
                yield consumed
