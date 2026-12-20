"""Pure, attempt-scoped cancellation decisions. No transport or process access.

A registered intent can become sendable exactly once in its original service.
Persist the unknown result *before* making that call. A restarted service may
observe evidence and finish a settlement but cannot claim the call again.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Mapping

from takler.protocol.recovery_v1 import Cancel

from .ledger import Operation
from .storage import EvidenceError, digest, require

OUTCOMES = {
    "not_started": "aborted",
    "terminate": "aborted",
    "abort": "aborted",
    "complete": "complete",
}
IN_FLIGHT = ("submitted", "active")


@dataclass(frozen=True, slots=True)
class Target:
    path: str
    generation: str
    attempt: str

    @classmethod
    def of(cls, value):
        return cls(value.path, value.generation, value.attempt)


def pending(op: Operation) -> bool:
    return (
        op.kind == "cancel"
        and not op.snapshot
        and (op.phase != "rejected" or op.child is not None)
    )


def register(
    cmd: Cancel,
    *,
    session: str,
    owner: str,
    operations: Mapping[str, Operation],
    current: Target | None,
    state: str,
) -> Operation:
    """Bind the first request, including the reason, without retaining its text."""
    request = digest(cmd.model_dump())
    if old := operations.get(cmd.operation):
        require(
            old.kind == "cancel" and old.owner == owner and old.request == request,
            "operation_conflict",
        )
        return old
    require(cmd.instance == session, "stale_session")
    require(current is not None and current.path == cmd.path, "target_changed")
    require(current.generation == cmd.generation, "generation_conflict")
    require(
        bool(current.attempt) and current.attempt == cmd.attempt, "attempt_mismatch"
    )
    require(state in IN_FLIGHT, "target_changed")
    for old in operations.values():
        if old.kind == "cancel" and Target.of(old) == current:
            raise EvidenceError(
                "already_pending" if pending(old) else "operation_final"
            )
    return Operation(
        id=cmd.operation,
        kind="cancel",
        session=session,
        owner=owner,
        request=request,
        revision=digest(
            [session, request, current.path, current.generation, current.attempt, state]
        ),
        path=current.path,
        generation=current.generation,
        attempt=current.attempt,
        before=state,
        after=state,
        phase="registered",
        flag=0,
    )


def claim(op: Operation, session: str, binding: str) -> Operation:
    """Consume send permission. Only this transition can cause an external call."""
    require(op.session == session, "stale_session")
    require(
        pending(op)
        and op.phase == "registered"
        and not op.item
        and not op.child
        and binding,
        "not_verifiable",
    )
    return op.model_copy(update={"phase": "unknown", "item": binding})


def acknowledge(op: Operation, binding: str, reply: str) -> Operation:
    require(op.kind == "cancel" and binding and op.item == binding, "target_changed")
    require(reply in ("unknown", "accepted", "rejected"), "invalid_request")
    if op.phase != "unknown" or reply == "unknown":
        # An old transport reply can never replace a newer terminal fact.
        return op
    return op.model_copy(
        update={"phase": reply, "flag": 33 if reply == "rejected" else 0}
    )


def report(op: Operation, target: Target, child: str) -> Operation:
    """A synchronous child may exit as soon as its report has been persisted."""
    require(pending(op) and Target.of(op) == target, "target_changed")
    require(child in ("complete", "abort"), "invalid_request")
    require(not op.child or op.child == child, "operation_conflict")
    if op.phase == "pending" and op.action:
        require(consistent(child, op.action), "operation_conflict")
    return op.model_copy(update={"child": child})


def consistent(child, action):
    return not child or child == action or (child == "abort" and action == "terminate")


def conflict(op: Operation) -> Operation:
    require(pending(op), "operation_final")
    return op.model_copy(update={"phase": "conflict", "flag": 33})


def observe(
    op: Operation,
    target: Target,
    *,
    action: str,
    proof: str,
    binding: str | None = None,
) -> Operation:
    """Record a verified non-start or whole-unit exit, never just a command reply."""
    require(pending(op) and Target.of(op) == target, "target_changed")
    require(action in OUTCOMES and proof, "not_verifiable")
    if op.phase == "conflict":
        return op
    if op.item and op.item != binding:
        return conflict(op)
    if action == "not_started":
        if op.item or binding or op.after != "submitted":
            return conflict(op)
    else:
        require(binding, "not_verifiable")
    if not consistent(op.child, action) or (
        op.proof and (op.proof != proof or op.action != action)
    ):
        return conflict(op)
    return op.model_copy(
        update=dict(phase="pending", action=action, proof=proof, item=binding, flag=0)
    )


def settle(op: Operation, target: Target, *, state: str, snapshot: str) -> Operation:
    """Seal only the exact verified terminal state in a durable publication."""
    require(op.kind == "cancel" and Target.of(op) == target, "target_changed")
    if op.phase == "settled":
        require(op.after == state and op.snapshot == snapshot, "operation_final")
        return op
    require(
        op.phase == "pending"
        and op.proof
        and snapshot
        and op.action in OUTCOMES
        and state == OUTCOMES[op.action],
        "not_verifiable",
    )
    return op.model_copy(
        update=dict(phase="settled", flag=0, after=state, snapshot=snapshot)
    )


def disposition(op: Operation) -> tuple[str, str]:
    """Return public backend evidence and a bounded explanation."""
    if op.phase in ("pending", "settled") and op.action in OUTCOMES:
        backend = {"not_started": "not_started", "terminate": "terminated"}.get(
            op.action, "exited"
        )
        return backend, "awaiting_publication" if not op.snapshot else op.action
    return {
        "registered": ("not_sent", "awaiting_binding"),
        "unknown": ("unknown", "reply_unknown"),
        "accepted": ("accepted", "awaiting_exit"),
        "rejected": ("rejected", "backend_rejected"),
        "conflict": ("unknown", "evidence_conflict"),
    }.get(op.phase, ("unknown", "unverified"))


def check_transition(old: Operation, new: Operation) -> None:
    """Reject late writes that could reopen a call or replace a recorded fact."""
    if old == new:
        return
    require(pending(old), "operation_final")
    for key in ("item", "child", "action", "proof"):
        value = getattr(old, key)
        require(value is None or value == getattr(new, key), "operation_conflict")
    if old.phase == new.phase:
        # A matching child can arrive even while the backend is still responding.
        current = old if not new.child else report(old, Target.of(old), new.child)
        require(
            new == current.model_copy(update=dict(after=new.after))
            and new.after in IN_FLIGHT
            and (old.after != "active" or new.after == "active"),
            "operation_conflict",
        )
    elif new.phase == "unknown":
        require(new == claim(old, old.session, new.item), "operation_conflict")
    elif new.phase in ("accepted", "rejected"):
        require(new == acknowledge(old, new.item, new.phase), "operation_conflict")
    elif new.phase == "conflict":
        require(new == conflict(old), "operation_conflict")
    elif new.phase == "pending":
        require(
            new
            == observe(
                old,
                Target.of(old),
                action=new.action,
                proof=new.proof,
                binding=new.item,
            ),
            "operation_conflict",
        )
    elif new.phase == "settled":
        require(
            new == settle(old, Target.of(old), state=new.after, snapshot=new.snapshot),
            "operation_conflict",
        )
    else:
        raise EvidenceError("operation_conflict")
