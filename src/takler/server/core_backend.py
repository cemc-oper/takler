"""Choose one state owner before installing any service observers."""

from importlib import import_module
import os

from takler.core import Flow, ServerStatus


def select_backend(bunch):
    backend = os.environ.get("TAKLER_CORE_BACKEND", "rust")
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
    if getattr(native, "SERVICE_API", None) != 3 or not all(
        callable(getattr(native, name, None))
        for name in (
            "LiveCore",
            "accepts_report",
            "PublicVersion",
            "delta_paths",
            "validate_recovery",
        )
    ):
        raise RuntimeError("incompatible takler-core-native service API")
    for method in (
        "read",
        "pin",
        "audit_recovery",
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
        "can_launch",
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


# Pure scans can visit more waiting nodes than the per-slice host action
# budget. Rust stops at every executable task, extension or budget boundary.
NATIVE_VISITS_PER_SLICE = 256


class RustBackend:
    """The service owns one registry, even when it starts without flows."""

    name = "rust"
    state_owner = "takler_core_native.LiveCore"

    def __init__(self, native, tree):
        self.native = native
        self.tree = tree
        self.calls = 0
        self.budget = 16

    def _can_scan(self, bunch, name, flow):
        return not (
            self.tree.closed
            or bunch.flows.get(name) is not flow
            or bunch._service_stopping
            or bunch.server_state.status is ServerStatus.halted
            or not flow.begun
        )

    def flow_work(self, scheduler, name, flow, now):
        """Visit one flow. Manual visits retain the current calendar."""
        if not self._can_scan(scheduler.bunch, name, flow):
            return
        if now is not None:
            self.calls += 1
            flow.update_calendar(now)
            # A calendar callback can halt the service or replace this flow.
            if not self._can_scan(scheduler.bunch, name, flow):
                return

        if not isinstance(flow, Flow) or "resolve_dependencies" in vars(flow):
            flow.resolve_dependencies()
            yield 1
            return

        def scan_budget():
            # Once a callback consumed part of the slice, keep the remaining
            # host budget. The scheduler also applies its wall-clock limit.
            if (
                self.budget == scheduler.slice_nodes
                and scheduler.query_state_lock.locked()
            ):
                return NATIVE_VISITS_PER_SLICE
            return self.budget

        for visited in self.tree.steps(flow, scan_budget):
            self.calls += 1
            yield visited
