"""Single-owner review of a protected journal after an interruption."""

from __future__ import annotations

from collections.abc import Callable
import inspect

from .definition import validate_data

_UNSET = object()


def terminal(result, abort):
    if (abort is None) == (result is _UNSET):
        raise ValueError("provide exactly one of result and abort")
    if abort is not None:
        return {"kind": "abort", "reason": abort}
    validate_data(result)
    return {"kind": "complete", "result": result}


class Recovery:
    """Review one owner session. Save an operation ID before each request."""

    def __init__(self, owner):
        self._owner = owner

    def capabilities(self) -> dict:
        info = self._owner._command("recovery_capabilities")
        info["durable"] = self._owner._journal is not None
        if not info["durable"]:
            info.update(resolve=False, confirm=False, cancel=False)
        return info

    def inspect(
        self, *, start: int = 0, limit: int = 64, manifest: str | None = None
    ) -> dict:
        """Read a page of unresolved attempts and missing registrations.

        Pass the first page's manifest with every subsequent start offset.
        Re-read from zero after a registration, report or intervention.
        """
        return self._owner._command(
            "recovery_inspect", start=start, limit=limit, manifest=manifest
        )

    def operation(self, operation: str) -> dict | None:
        """Check a durable receipt by ID, also after another handoff."""
        return self._owner._command("recovery_operation", operation=operation)

    def _apply(self, review, operation, **decision):
        return self._owner._command(
            "recovery_apply",
            change={
                "operation": operation,
                "manifest": review["manifest"],
                "decision": decision,
            },
        )

    def resolve(
        self,
        item: dict,
        *,
        operation: str,
        evidence: str,
        result=_UNSET,
        abort: str | None = None,
    ) -> dict:
        """Settle only the reviewed attempt on independent terminal evidence."""
        return self._apply(
            item,
            operation,
            kind="resolve",
            target=item["target"],
            evidence=evidence,
            outcome=terminal(result, abort),
        )

    def confirm(self, review: dict, *, operation: str) -> dict:
        """Confirm an empty, current review. The recovery barrier stays closed."""
        return self._apply(review, operation, kind="confirm")

    def cancel(
        self,
        item: dict,
        *,
        operation: str,
        reason: str,
        send: Callable[[dict], object] | None = None,
    ) -> dict:
        """Record intent first. Offer it to a synchronous site adapter at most once.

        The adapter receives the committed receipt with the original target.
        On any exception, query the operation and independent job evidence.
        A returned adapter does not prove that a job has stopped.
        """
        if send is not None and (
            not callable(send)
            or inspect.iscoroutinefunction(send)
            or inspect.iscoroutinefunction(getattr(send, "__call__", None))
        ):
            raise TypeError("expected a synchronous cancellation adapter")
        receipt = self._apply(
            item,
            operation,
            kind="cancel",
            target=item["target"],
            reason=reason,
            dispatch=send is not None,
        )
        if send is None or not receipt["fresh"]:
            return receipt
        value = send(receipt)
        if inspect.isawaitable(value):
            if inspect.iscoroutine(value):
                value.close()
            raise TypeError("expected a synchronous cancellation adapter")
        delivered = self._owner._command("recovery_delivered", operation=operation)
        return {**delivered, "fresh": True}
