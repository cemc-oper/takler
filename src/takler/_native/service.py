"""Validate the service binding and host the Rust scheduling cursor."""

from datetime import datetime
from importlib import import_module
import os

from takler.core import Flow, ServerStatus
from takler.exceptions import CoreBindingError


_INCOMPATIBLE = (
    "Cannot start server with incompatible takler-core-native service API. "
    "Reinstall takler[server] for this interpreter with service API 10."
)


def _service_module():
    # Historical launch scripts may still explicitly name the only engine.
    setting = os.environ.get("TAKLER_CORE_BACKEND")
    if setting == "python":
        raise ValueError(
            "TAKLER_CORE_BACKEND=python is no longer supported. "
            "Unset TAKLER_CORE_BACKEND and install takler[server]."
        )
    if setting not in (None, "rust"):
        raise ValueError("Unset TAKLER_CORE_BACKEND or use rust")
    try:
        native = import_module("takler_core_native")
    except (ImportError, OSError):
        import sys
        import sysconfig

        raise CoreBindingError(
            "Cannot start server. Rust backend requires takler-core-native. "
            "Install takler[server] for this interpreter. "
            f"Select a matching wheel for {sys.implementation.name} "
            f"{sys.version_info.major}.{sys.version_info.minor} "
            f"on {sysconfig.get_platform()}."
        ) from None
    if getattr(native, "SERVICE_API", None) != 10 or not all(
        callable(getattr(native, name, None))
        for name in (
            "LiveCore",
            "accepts_report",
            "PublicVersion",
            "delta_paths",
            "validate_recovery",
        )
    ):
        raise CoreBindingError(_INCOMPATIBLE)
    if not callable(getattr(native.PublicVersion, "monitor_rows", None)):
        raise CoreBindingError(_INCOMPATIBLE)
    for method in (
        "read",
        "pin",
        "audit_recovery",
        "edit_limit",
        "write",
        "service",
        "set_service",
        "protect_attempt",
        "release_attempt",
        "protect_recovery",
        "release_recovery",
        "resolve_missing",
        "commit",
        "commit_schedule",
        "command",
        "candidate_ready",
        "observations",
        "prepare_candidate",
        "prepare",
        "authorize",
        "settled",
        "release",
        "report",
        "child_attribute",
        "accepts",
        "can_launch",
        "pending",
        "ready",
        "evaluate",
        "next_boundary",
        "walk",
        "visit",
    ):
        if not callable(getattr(native.LiveCore, method, None)):
            raise CoreBindingError(_INCOMPATIBLE)
    return native


# Pure scans can visit more waiting nodes than the per-slice host action
# budget. Rust stops at every executable task, extension or budget boundary.
NATIVE_VISITS_PER_SLICE = 256


class ServiceCore:
    """The service owns one registry, even when it starts without flows."""

    name = "rust"
    state_owner = "takler_core_native.LiveCore"

    def __init__(self, bunch):
        native = _service_module()
        tree = getattr(bunch, "_native_tree", None)
        if tree is None:
            if getattr(bunch, "_query_tracker", None) is not None:
                raise RuntimeError("the Bunch already has a service observer")
            from takler._native.tree import LiveTree

            tree = LiveTree(bunch, native)
        elif tree.native is not native:
            raise RuntimeError("cannot change takler-core-native during service")
        self.native = native
        self.tree = tree
        self.calls = 0
        self.budget = 16

    def _can_scan(self, bunch, name, flow):
        return not (
            self.tree.closed
            or bunch.flows.get(name) is not flow
            or bunch.recovery_held
            or bunch._service_stopping
            or bunch.server_state.status is ServerStatus.halted
            or not flow.begun
        )

    def boundary(self, flow):
        if (
            type(flow) is not Flow
            or flow.name in self.tree.calendar_hooks
            or "update_calendar" in vars(flow)
            or "calendar_changed" in vars(flow)
            or not flow.begun
        ):
            return None
        value = self.tree.flush().next_boundary(flow._native_ref.index)
        return datetime.fromisoformat(value) if value is not None else None

    def tick(self, name, flow, now):
        self.calls += 1
        flow.update_calendar(now)
        if self.tree.timing is not None:
            self.tree.timing.mark("tick", "/" + name, value=int(now.timestamp() * 1e6))

    def flow_work(self, scheduler, name, flow, now):
        """Visit one flow. Manual visits retain the current calendar."""
        if not self._can_scan(scheduler.bunch, name, flow):
            return
        if now is not None:
            self.tick(name, flow, now)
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

        capacity = scheduler._shell_queue if scheduler._scanning else None
        for visited in self.tree.steps(flow, scan_budget, capacity):
            self.calls += 1
            yield visited
