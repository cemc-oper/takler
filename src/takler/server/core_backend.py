"""Choose one state owner before installing any service observers."""

from importlib import import_module
import os

from takler.core import Flow, ServerStatus


def select_backend(bunch):
    backend = os.environ.get("TAKLER_CORE_BACKEND", "python")
    tree = getattr(bunch, "_native_tree", None)
    if backend == "python":
        if tree is not None:
            raise RuntimeError("a live Rust Bunch cannot change backend")
        return PythonBackend()
    if backend != "rust":
        raise ValueError("TAKLER_CORE_BACKEND must be python or rust")
    try:
        native = import_module("takler_core_native")
    except (ImportError, OSError) as exc:
        raise RuntimeError("Rust backend requires takler-core-native") from exc
    if getattr(native, "SERVICE_API", None) != 2 or not all(
        callable(getattr(native, name, None))
        for name in (
            "LiveCore",
            "accepts_report",
            "launch_allowed",
            "PublicVersion",
            "delta_paths",
            "validate_recovery",
        )
    ):
        raise RuntimeError("incompatible takler-core-native service API")
    for method in (
        "read",
        "edit_limit",
        "write",
        "service",
        "set_service",
        "commit",
        "command",
        "prepare",
        "authorize",
        "settled",
        "release",
        "report",
        "accepts",
        "pending",
        "ready",
        "evaluate",
        "walk",
        "visit",
    ):
        if not callable(getattr(native.LiveCore, method, None)):
            raise RuntimeError("incompatible takler-core-native service API")
    if tree is None:
        if getattr(bunch, "_query_tracker", None) is not None:
            raise RuntimeError("a live Python Bunch cannot change backend")
        from takler._native.tree import LiveTree

        tree = LiveTree(bunch, native)
    elif tree.native is not native:
        raise RuntimeError("cannot change takler-core-native during service")
    return RustBackend(native, tree)


class PythonBackend:
    name = "python"
    state_owner = "takler.core.Bunch"
    native = None
    budget = 1

    def flow_work(self, scheduler, name, flow, now):
        return scheduler._python_flow_work(name, flow, now)


class RustBackend:
    """The service owns one registry, even when it starts without flows."""

    name = "rust"
    state_owner = "takler_core_native.LiveCore"

    def __init__(self, native, tree):
        self.native = native
        self.tree = tree
        self.calls = 0
        self.budget = 16

    def flow_work(self, scheduler, name, flow, now):
        bunch = scheduler.bunch
        if (
            self.tree.closed
            or bunch.flows.get(name) is not flow
            or bunch._service_stopping
            or bunch.server_state.status is ServerStatus.halted
            or not flow.begun
        ):
            return
        self.calls += 1
        flow.update_calendar(now)
        if not isinstance(flow, Flow):
            flow.resolve_dependencies()
            yield 1
            return
        for visited in self.tree.steps(flow, lambda: self.budget):
            self.calls += 1
            yield visited
