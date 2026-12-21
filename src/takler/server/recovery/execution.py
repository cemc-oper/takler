"""Single-writer coordination of protected attempts and external observations."""

from __future__ import annotations

import asyncio
import secrets
import sys

from takler.core import Task
from takler.exceptions import FlowStateError
from takler.logging import get_logger

from ..zombie import ChildAction
from . import cancellation as state
from .local import LocalBackend, Observation
from .storage import EvidenceError, digest, require

logger = get_logger("server.cancellation")
POLL_SECONDS = 0.25


def _identity(task):
    if isinstance(task, Task) and task.attempt_id and task.definition_generation:
        return state.Target(task.node_path, task.definition_generation, task.attempt_id)
    return None


def _status(task):
    return task.state.node_status.name if isinstance(task, Task) else "absent"


def _local_proof(op):
    return digest(["runner-withdrawal", op.session, op.request])


class Cancellations:
    def __init__(self, manager):
        self.manager = manager
        config = manager.recovery_config
        self.backend = (
            LocalBackend(config)
            if config and config.cancel_directory and sys.platform.startswith("linux")
            else None
        )
        self._serial = asyncio.Lock()
        self._worker = None
        self._stopping = False
        self._active = {}
        self._authorities = {}
        self.problems = {}

    def _protect(self, op, task):
        """The native permit is never derived from a request or written to disk."""
        bunch = self.manager.bunch
        require(op.path not in self._active, "already_pending")
        if _identity(task) == state.Target.of(op) and _status(task) in state.IN_FLIGHT:
            permit = secrets.randbits(128) or 1
            ref = task._native()
            ref.tree.core.protect_attempt(ref.index, op.generation, op.attempt, permit)
            bunch._cancellation_permits[op.path] = (task, permit)
            bunch._cancellations[op.path] = (op.generation, op.attempt)
        self._active[op.path] = op.id

    def _release(self, op):
        bunch = self.manager.bunch
        require(self._active.get(op.path) == op.id, "operation_conflict")
        if guard := bunch._cancellation_permits.get(op.path):
            task, permit = guard
            ref = task._native()
            ref.tree.core.release_attempt(ref.index, permit)
            del bunch._cancellation_permits[op.path]
            del bunch._cancellations[op.path]
        del self._active[op.path]
        self.problems.pop(op.id, None)
        self._authorities.pop(op.id, None)

    def restore(self):
        """Rebuild observation rights only. No sender authority survives a crash."""
        m = self.manager
        if m.ledger is None or m.ledger.issue:
            return
        for op in m.ledger.record.operations.values():
            if state.pending(op) and op.path:
                if op.path in self._active:
                    m.ledger.issue = "operation_conflict"
                    return
                self._protect(op, m.bunch.find_node(op.path))
                self.problems[op.id] = "recheck_required"

    def start(self):
        if (
            self.backend
            and self._active
            and not self._stopping
            and (self._worker is None or self._worker.done())
        ):
            self._worker = asyncio.create_task(
                self._monitor(), name="takler.cancel.observe"
            )

    async def stop(self):
        self._stopping = True
        if self._worker is not None:
            await asyncio.shield(self._worker)

    async def lookup(self, auth, operation):
        """Read between publications so a paired write cannot look torn."""
        m = self.manager
        async with self._serial:
            if m.ledger:
                issue = await asyncio.to_thread(m.ledger.verify)
                require(not issue, issue)
            await auth.refresh()
            return m.recovery.operation(auth, operation)

    async def cancel(self, auth, cmd):
        m = self.manager
        require(self.backend is not None, "unsupported_backend")
        ledger = m.ledger
        require(ledger is not None and not ledger.issue, "record_unavailable")
        await auth.refresh()
        async with self._serial:
            require(not await asyncio.to_thread(ledger.verify), "record_changed")
            if cmd.operation not in ledger.record.operations:
                history = await m.receipt_history(require_fence=m.bunch.recovery_held)
                if not history.issue:
                    require(
                        "history_rollback" not in ledger.issues(history),
                        "history_rollback",
                    )
                    await asyncio.to_thread(
                        self.backend.check_offer, state.Target.of(cmd), history
                    )
                await auth.refresh()
            async with m.query_scheduler.query_state_lock:
                auth.check()
                require(
                    not self._stopping
                    and not m.bunch._service_stopping
                    and ledger is m.ledger,
                    "stopping",
                )
                task = m.bunch.find_node(cmd.path)
                op = state.register(
                    cmd,
                    session=m.instance,
                    owner=auth.owner,
                    operations=ledger.record.operations,
                    current=_identity(task),
                    state=_status(task),
                )
                if op.id in ledger.record.operations:
                    return op
                # The executor must have the only path to start this attempt.
                # Local removal is possible only for a registered shell command.
                tree = m.query_scheduler.core_backend.tree
                gate = tree.hold_pending_start(task, op.generation, op.attempt)
                try:
                    self._protect(op, task)
                except BaseException:
                    if gate:
                        gate.release()
                    raise
            try:
                await ledger.persist(op)
            except BaseException:
                self._release(op)
                if gate:
                    gate.release()
                raise
            self._authorities[op.id] = auth
            try:
                if gate is not None and await gate.withdraw():
                    op = state.observe(
                        op,
                        state.Target.of(op),
                        action="not_started",
                        proof=_local_proof(op),
                    )
                    await ledger.persist(op)
            finally:
                self.start()
            return op

    async def child(self, request, kind):
        """Acknowledge recording, not exit. Never wait for the reporting job."""
        m = self.manager
        scheduler = m.query_scheduler
        async with self._serial:
            async with scheduler.query_state_lock:
                token = self._active.get(request.node_path)
                if token is None:
                    return False
                task = scheduler._find_task_or_raise(request.node_path)
                scheduler._guard_attempt(task, request.attempt_id)
                if scheduler._guard_child_command(task, kind) is ChildAction.SKIP:
                    return True
                ledger = m.ledger
                op = ledger.record.operations[token]
                try:
                    updated = state.report(op, _identity(task), kind)
                except EvidenceError as exc:
                    raise FlowStateError(exc.code) from None
            try:
                if updated != op:
                    # A disconnected job must not interrupt a publication halfway
                    # through the operation, marker and independent anchor.
                    write = asyncio.create_task(ledger.persist(updated))
                    try:
                        await asyncio.shield(write)
                    except asyncio.CancelledError:
                        await asyncio.gather(write, return_exceptions=True)
                        raise
                elif await asyncio.to_thread(ledger.verify):
                    raise EvidenceError("record_changed")
            except EvidenceError as exc:
                raise FlowStateError(exc.code) from None
            return True

    def _current(self, op, task, job):
        m = self.manager
        return (
            m.instance == op.session
            and not self._stopping
            and not m.bunch._service_stopping
            and m.bunch.find_node(op.path) is task
            and _identity(task) == state.Target.of(op)
            and _status(task) in state.IN_FLIGHT
            and task.task_id == job
            and self._active.get(op.path) == op.id
        )

    async def _monitor(self):
        while self._active and not self._stopping:
            for token in list(self._active.values()):
                if self._stopping:
                    break
                try:
                    await self.review(token)
                except EvidenceError as exc:
                    self.problems[token] = exc.code
                except (ValueError, OSError, RuntimeError, FlowStateError):
                    self.problems[token] = "source_unavailable"
                except Exception as exc:
                    self.problems[token] = "observation_failed"
                    logger.error(
                        f"cancellation observation failed ({type(exc).__name__})"
                    )
            if self._active:
                await asyncio.sleep(POLL_SECONDS)

    async def review(self, token):
        """Poll immutable external facts. Never replay an old send on restart."""
        m = self.manager
        history = await m.receipt_history(require_fence=m.bunch.recovery_held)
        require(not history.issue, history.issue)
        async with self._serial:
            ledger = m.ledger
            op = ledger.record.operations[token]
            if not state.pending(op) or op.phase == "conflict" or self._stopping:
                return
            require(
                not ledger.issue and "history_rollback" not in ledger.issues(history),
                "record_changed",
            )
            scheduler = m.query_scheduler
            async with scheduler.query_state_lock:
                task = m.bunch.find_node(op.path)
                job = task.task_id if isinstance(task, Task) else None
                status = _status(task)
                same = state.Target.of(op) == _identity(task)
            if same and status == "active" and op.after == "submitted":
                op = op.model_copy(update={"after": "active"})
                await ledger.persist(op)
            observed = await self._observe(op, history, job)
            if observed.reply != "unknown":
                updated = state.acknowledge(op, observed.binding, observed.reply)
                if updated != op:
                    await ledger.persist(updated, history=history)
                    op = updated
                if not state.pending(op):
                    self._release(op)
                    return
            self.problems.pop(op.id, None)
            if observed.action:
                updated = state.observe(
                    op,
                    state.Target.of(op),
                    action=observed.action,
                    proof=observed.proof,
                    binding=observed.binding,
                )
                if updated != op:
                    await ledger.persist(updated, history=history)
                    op = updated
                if op.phase == "pending":
                    await self._settle(op, history)
                return
            if op.phase == "registered" and observed.binding and not op.child:
                auth = self._authorities.get(token)
                require(
                    auth is not None and op.session == m.instance, "recheck_required"
                )
                await self.backend.send(
                    ledger,
                    op,
                    history,
                    task_id=job,
                    authority=auth,
                    current=lambda: self._current(op, task, job),
                )
            elif op.phase == "registered" and op.session != m.instance:
                self.problems[token] = "recheck_required"

    async def _observe(self, op, history, job):
        if op.action == "not_started" and op.proof == _local_proof(op):
            require(
                not any(
                    state.Target.of(op) == state.Target.of(item)
                    for item in history.executions
                ),
                "receipt_conflict",
            )
            return Observation(action=op.action, proof=op.proof)
        observation = await asyncio.to_thread(self.backend.observe, op, history, job)
        if not observation.binding and not observation.action:
            await asyncio.to_thread(
                self.backend.check_offer, state.Target.of(op), history
            )
        return observation

    async def _settle(self, op, history):
        m = self.manager
        ledger = m.ledger
        scheduler = m.query_scheduler
        expected = state.OUTCOMES[op.action]
        # A durable intent is only a reference. Recheck the full history and
        # the independent exit witness after writing it, before releasing a token.
        latest = await m.receipt_history(require_fence=m.bunch.recovery_held)
        require(not latest.issue, latest.issue)
        require(
            latest.includes(history.through, history.hashes[-1]), "history_rollback"
        )
        task = m.bunch.find_node(op.path)
        job = task.task_id if isinstance(task, Task) else None
        proof = await self._observe(op, latest, job)
        require(
            (proof.action, proof.proof, proof.binding)
            == (op.action, op.proof, op.item),
            "receipt_conflict",
        )
        require(not await asyncio.to_thread(ledger.verify), "record_changed")
        async with scheduler.query_state_lock:
            require(
                not m._stopping
                and not m.bunch._service_stopping
                and ledger.record.operations.get(op.id) == op,
                "stopping",
            )
            require(
                isinstance(task, Task)
                and m.bunch.find_node(op.path) is task
                and task.task_id == job
                and task.definition_generation == op.generation,
                "target_changed",
            )
            previous = _status(task)
            # An older file may contain no attempt at all. A withdrawn
            # registration does not manufacture a try number or an abort there.
            untouched = (
                m.bunch.recovery_held
                and op.action == "not_started"
                and previous == "queued"
                and not task.attempt_id
                and not task.try_no
                and not job
            )
            published = previous if untouched else expected
            scheduler._begin_write()
            try:
                if task.attempt_id is None and m.bunch.recovery_held:
                    if not untouched:
                        self._missing(op, latest, task, expected)
                else:
                    require(_identity(task) == state.Target.of(op), "target_changed")
                    if previous != expected:
                        require(previous in state.IN_FLIGHT, "receipt_conflict")
                        require(
                            op.action != "not_started" or previous == "submitted",
                            "receipt_conflict",
                        )
                        target, permit = m.bunch._cancellation_permits[op.path]
                        require(task is target, "target_changed")
                        scheduler._guard_attempt(task, op.attempt)
                        accepted = task._native().report(
                            "complete" if expected == "complete" else "abort",
                            ""
                            if expected == "complete"
                            else "verified cancellation: " + op.action,
                            permit=permit,
                        )
                        require(accepted, "target_changed")
                require(_status(task) == published, "result_unverified")
            finally:
                scheduler._end_write()
        snapshot = await m.publish_reconciled()
        require(snapshot, "checkpoint_failed")
        async with scheduler.query_state_lock:
            require(
                m.bunch.find_node(op.path) is task
                and _status(task) == published
                and task.task_id == job,
                "target_changed",
            )
            settled = state.settle(
                op, state.Target.of(op), state=expected, snapshot=snapshot
            )
        await ledger.persist(settled, history=latest)
        self._release(settled)

    def _missing(self, op, history, task, expected):
        m = self.manager
        require(not task.try_no and not task.task_id, "target_changed")
        if _status(task) == expected:
            return
        entries = [
            item
            for item in m._manifest(history).entries
            if state.Target.of(item) == state.Target.of(op)
            and item.evidence == op.proof
        ]
        require(
            len(entries) == 1
            and entries[0].reason == "missing_terminal"
            and entries[0].action == op.action,
            "not_verifiable",
        )
        m.recovery._apply(entries[0])
