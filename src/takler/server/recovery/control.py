"""Single-writer decisions backed by independent evidence and durable receipts."""

from __future__ import annotations

import asyncio
from collections.abc import Callable
from contextlib import contextmanager
from dataclasses import dataclass
from typing import TYPE_CHECKING
from uuid import UUID

from takler.core import HaltCause, NodeStatus, Task

from .ledger import Operation
from .reconcile import Difference, Manifest
from .storage import EvidenceError, digest, require

if TYPE_CHECKING:
    from ..checkpoint import CheckpointManager


@dataclass(frozen=True, slots=True)
class Authority:
    """An authenticated principal and the host's current in-memory policy check."""

    principal: str
    allowed: Callable[[], bool]
    policy: str = ""
    current: Callable[[], bool] | None = None

    async def refresh(self):
        if self.current is not None:
            require(await asyncio.to_thread(self.current), "forbidden")
        self.check()

    @property
    def owner(self):
        return digest(self.principal)

    def check(self):
        require(self.principal and self.allowed(), "forbidden")


def _entry(manifest: Manifest, item: str) -> Difference:
    found = [entry for entry in manifest.entries if entry.item == item]
    require(len(found) == 1, "item_changed")
    return found[0]


def _request_id(operation):
    try:
        require(str(UUID(operation)) == operation, "invalid_operation")
    except (ValueError, TypeError, AttributeError):
        raise EvidenceError("invalid_operation") from None


class RecoveryControl:
    """Only immutable evidence goes to workers. The writer selects and edits the leaf."""

    def __init__(self, manager: CheckpointManager):
        self.manager = manager
        self._busy = False
        self._approval: tuple[Operation, Authority] | None = None

    @property
    def revision(self):
        # A periodic checkpoint updates the service timestamp in the query
        # index. It must not expire a decision about an unchanged task tree.
        return self.manager.bunch._recovery_revision

    def _current(self, auth: Authority, session: str):
        auth.check()
        m = self.manager
        require(m.recovery is self and m.instance == session, "stale_session")
        require(
            m.bunch.recovery_held and m.reconciliation is not None, "not_recovering"
        )
        require(not m._stopping and not m.bunch._service_stopping, "stopping")
        require(m.ledger is not None, "source_missing")
        require(not m.ledger.issue, m.ledger.issue)
        return m.ledger

    @contextmanager
    def _claim(self):
        require(not self._busy, "operation_busy")
        self._busy = True
        try:
            yield
        finally:
            self._busy = False

    def operation(self, auth: Authority, operation: str) -> Operation:
        """A lookup can cross sessions. It cannot replay a prior action."""
        auth.check()
        _request_id(operation)
        ledger = self.manager.ledger
        require(ledger is not None and not ledger.issue, "record_unavailable")
        old = ledger.record.operations.get(operation)
        require(old and old.owner == auth.owner, "unknown_operation")
        return old

    def _prior(self, auth, session, operation, request):
        _request_id(operation)
        ledger = self._current(auth, session)
        old = ledger.record.operations.get(operation)
        if old:
            require(
                old.owner == auth.owner and old.request == request, "operation_conflict"
            )
        return old

    def _view(self, auth, session, history, expected=None, *, verified=()):
        self._current(auth, session)
        manifest = self.manager._manifest(history, verified=verified)
        if manifest.issues:
            raise EvidenceError(manifest.issues[0])
        if expected is not None:
            require(manifest.revision == expected, "stale_revision")
        return manifest

    def observe(self, manifest: Manifest) -> bool:
        """Approval is volatile and cannot become valid again after an observed change."""
        if self._approval is None or "source_busy" in manifest.issues:
            # A competing read produced no new observation. Never advertise
            # approval on this page, or revoke it just because another reader ran.
            return False
        op, auth = self._approval
        if (
            op.revision != manifest.revision
            or manifest.unresolved
            or self.manager.checkpoint_failure_reason
            or not auth.allowed()
            or not self.manager.bunch.recovery_held
        ):
            self._approval = None
            return False
        return True

    async def _history(self, auth):
        history = await self.manager.receipt_history()
        await auth.refresh()
        return history

    def _clear_view(self, auth, session, history, revision):
        view = self._view(auth, session, history, revision)
        require(not view.unresolved, "unresolved")
        require(
            self.manager.checkpoint_failure_reason is None
            and HaltCause.checkpoint_failure
            not in self.manager.bunch.server_state.halt_causes,
            "checkpoint_failed",
        )
        return view

    async def confirm(
        self,
        auth: Authority,
        *,
        session: str,
        operation: str,
        revision: str,
        manifest: str,
        evidence: str,
    ) -> Operation:
        """Durably verify one inventory. No execution permission survives a restart."""
        m = self.manager
        scheduler = m.query_scheduler
        request = digest(["confirm", session, revision, manifest, evidence])
        if old := self._prior(auth, session, operation, request):
            return old
        with self._claim():
            history = await self._history(auth)
            async with scheduler.query_state_lock:
                view = self._clear_view(auth, session, history, revision)
                require(
                    manifest == view.identifier and evidence == view.evidence,
                    "incomplete_inventory",
                )
                self._approval = None
                op = Operation(
                    id=operation,
                    kind="confirm",
                    session=session,
                    owner=auth.owner,
                    request=request,
                    revision=revision,
                    item=manifest,
                    proof=evidence,
                    before="held",
                )
                ledger = m.ledger
            await ledger.persist(op, history=history, manifest=view)
            history = await self._history(auth)
            async with scheduler.query_state_lock:
                self._clear_view(auth, session, history, revision)
            snapshot = await m.publish_reconciled()
            require(snapshot, "checkpoint_failed")
            history = await self._history(auth)
            async with scheduler.query_state_lock:
                view = self._clear_view(auth, session, history, revision)
                op = op.model_copy(
                    update=dict(
                        phase="approved",
                        flag=0,
                        snapshot=snapshot,
                        after="held",
                    )
                )
            await ledger.persist(op, history=history, manifest=view)
            history = await self._history(auth)
            async with scheduler.query_state_lock:
                self._clear_view(auth, session, history, revision)
                self._approval = (op, auth)
                return op

    async def resume(self, auth: Authority):
        """Legacy server-resume with a new authority and evidence check on the writer."""
        m = self.manager
        scheduler = m.query_scheduler
        approval = self._approval
        try:
            auth.check()
            require(approval is not None and not self._busy, "approval_required")
            op, approver = approval
            with self._claim():
                history = await self._history(auth)
                await approver.refresh()
                async with scheduler.query_state_lock:
                    require(self._approval is approval, "approval_expired")
                    approver.check()
                    self._clear_view(auth, op.session, history, op.revision)
                    require(
                        m.ledger.record.operations.get(op.id) == op, "record_changed"
                    )
                    scheduler._begin_write()
                    try:
                        self._approval = None
                        m.bunch._release_recovery(m._permit)
                        m._permit = None
                        scheduler.notify_query_change("/", "service")
                    finally:
                        scheduler._end_write()
                    return scheduler.server_status_response(
                        message="service running in memory"
                    )
        except EvidenceError as exc:
            if self._approval is approval and exc.code != "approval_required":
                self._approval = None
            return scheduler.server_status_response(flag=33, message=exc.code)

    async def resolve(
        self,
        auth: Authority,
        *,
        session: str,
        operation: str,
        revision: str,
        item: str,
        proof: str,
        action: str,
    ) -> Operation:
        m = self.manager
        scheduler = m.query_scheduler
        request = digest(["resolve", session, revision, item, proof, action])
        if old := self._prior(auth, session, operation, request):
            return old
        with self._claim():
            history = await self._history(auth)
            async with scheduler.query_state_lock:
                view = self._view(auth, session, history, revision)
                entry = _entry(view, item)
                require(
                    entry.action and entry.action == action and entry.evidence == proof,
                    "not_verifiable",
                )
                op = Operation(
                    id=operation,
                    kind="resolve",
                    session=session,
                    owner=auth.owner,
                    revision=revision,
                    request=request,
                    item=item,
                    proof=proof,
                    action=action,
                    path=entry.path,
                    generation=entry.generation,
                    attempt=entry.attempt,
                    before=entry.state,
                )
                ledger = m.ledger
            await ledger.persist(op, history=history, manifest=view)
            # Any child report, source change or loss of authority while the
            # intent was being fsynced must invalidate the pending mutation.
            history = await self._history(auth)
            async with scheduler.query_state_lock:
                self._view(auth, session, history, revision)
                scheduler._begin_write()
                try:
                    self._apply(entry)
                finally:
                    scheduler._end_write()
                verified = {(item, proof)}
                after = self._view(auth, session, history, verified=verified)
                result = _entry(after, item)
                require(not result.unresolved, "result_unverified")

            snapshot = await m.publish_reconciled()
            require(snapshot, "checkpoint_failed")
            latest = await self._history(auth)
            async with scheduler.query_state_lock:
                final = self._view(
                    auth, session, latest, after.revision, verified=verified
                )
                op = op.model_copy(
                    update=dict(
                        phase="resolved",
                        flag=0,
                        after=result.state,
                        snapshot=snapshot,
                    )
                )
            await ledger.persist(op, history=latest, manifest=final)
            return op

    def _apply(self, entry):
        m = self.manager
        task = m.bunch.find_node(entry.path)
        require(
            isinstance(task, Task) and task.definition_generation == entry.generation,
            "target_changed",
        )
        if entry.reason == "verify_result":
            # An interruption left the terminal value visible. The caller
            # still has to publish and attest it under this session.
            return
        node = task
        while node is not None:
            require(node.repeat is None, "ambiguous_iteration")
            node = node.parent
        complete = entry.action == "complete"
        if entry.reason == "missing_terminal":
            ref = task._native()
            ref.tree.core.resolve_missing(
                m._permit,
                ref.index,
                entry.generation,
                (NodeStatus.complete if complete else NodeStatus.aborted).value,
            )
            ref.tree.publish()
            return
        require(entry.reason in ("terminal", "not_started"), "not_verifiable")
        m.query_scheduler._guard_attempt(task, entry.attempt)
        ref = task._native()
        if complete:
            accepted = ref.report("complete")
        else:
            accepted = ref.report("abort", "verified " + entry.action)
        require(accepted, "target_changed")
