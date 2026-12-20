"""Compare immutable submission facts with the protected live tree. No I/O here."""

from __future__ import annotations

from collections import defaultdict
from dataclasses import asdict, dataclass
from typing import TYPE_CHECKING, Collection

from takler.core.state import NodeStatus
from takler.core.task_node import Task

from .evidence import Execution, History, TERMINAL
from .storage import digest

if TYPE_CHECKING:
    from takler.core.bunch import Bunch
    from ..checkpoint import RecoverySource
    from .ledger import Pending

IN_FLIGHT = (NodeStatus.active, NodeStatus.submitted)
CLEAR = frozenset(("live", "settled", "never_started"))


@dataclass(frozen=True, slots=True)
class Difference:
    item: str
    path: str
    generation: str
    attempt: str
    state: str
    reason: str
    evidence: str
    action: str = ""

    @property
    def unresolved(self):
        return self.reason not in CLEAR


@dataclass(frozen=True, slots=True)
class Manifest:
    source: RecoverySource
    revision: str
    evidence: str
    through: int
    issues: tuple[str, ...]
    entries: tuple[Difference, ...]

    @property
    def identifier(self) -> str:
        """Bind a confirmation to the complete comparison, independent of paging."""
        return digest(
            [
                "inventory",
                self.source.session,
                self.revision,
                self.through,
                len(self.entries),
            ]
        )

    @property
    def unresolved(self) -> int:
        return len(self.issues) + sum(entry.unresolved for entry in self.entries)


def _ancestors(task):
    node = task
    while node is not None:
        yield node
        node = node.parent


def _usage(checked):
    """Rebuild distinct nearest-token expectations, including other flows."""
    expected = defaultdict(dict)
    limits = {}
    for path, task in checked.items():
        if task is None:
            continue
        for node in _ancestors(task):
            for ref in node.in_limit_manager.in_limit_list:
                limit = ref.limit
                if limit is None:
                    return False
                key = id(limit)
                limits[key] = limit
                if task.state.node_status in IN_FLIGHT:
                    expected[key].setdefault(path, ref.tokens)
    return all(
        limit.node_paths == expected[key].keys()
        and limit.value == sum(expected[key].values())
        for key, limit in limits.items()
    )


def _compare(task, receipt, item, resolved, intents):
    if receipt.issue:
        return receipt.issue, ""
    if task is None:
        return "missing_definition", ""
    if task.definition_generation != receipt.generation:
        return "generation_conflict", ""
    status = task.state.node_status
    action = TERMINAL.get(receipt.event, receipt.event)
    prior = (item, receipt.proof, action) in intents
    if not task.attempt_id:
        if any(n.repeat is not None for n in _ancestors(task)):
            return "ambiguous_iteration", ""
        if status == NodeStatus.queued and not task.try_no:
            if receipt.event == "not_started":
                return "never_started", ""
            if receipt.event in TERMINAL:
                return "missing_terminal", TERMINAL[receipt.event]
            return "missing_attempt", ""
        if (item, receipt.proof) not in resolved:
            expected = (
                NodeStatus.complete if action == "complete" else NodeStatus.aborted
            )
            if (
                prior
                and receipt.event in TERMINAL
                and status == expected
                and not task.try_no
            ):
                return "verify_result", action
            return "missing_attempt", ""
    elif task.attempt_id != receipt.attempt:
        return "attempt_conflict", ""
    if receipt.event == "intent":
        return "unknown_submission", ""
    if task.task_id and task.task_id != receipt.job:
        return "job_conflict", ""
    if receipt.event == "not_started":
        if status == NodeStatus.submitted:
            return "not_started", "not_started"
        if status == NodeStatus.aborted:
            if (item, receipt.proof) in resolved:
                return "never_started", ""
            if prior:
                return "verify_result", "not_started"
        return "state_conflict", ""
    if receipt.event == "accepted":
        return "start_unverified", ""
    if status in IN_FLIGHT:
        if receipt.event == "started":
            return "live", ""
        return "terminal", TERMINAL[receipt.event]
    if receipt.event in TERMINAL:
        expected = (
            NodeStatus.complete if receipt.event == "completed" else NodeStatus.aborted
        )
        if status == expected:
            return "settled", ""
    return "state_conflict", ""


def _item(receipt: Execution) -> str:
    return digest([receipt.path, receipt.generation, receipt.attempt, receipt.ticket])


class Reconciliation:
    """Keep all original in-flight paths, even if a child reports during inspection."""

    def __init__(self, bunch: Bunch, source: RecoverySource, originals: dict):
        self.bunch = bunch
        self.source = source
        # Never project credentials, even in a private manifest.
        self._originals = {
            path: (binding["attempt_id"], digest(binding["password"]))
            for path, binding in originals.items()
        }

    def compare(
        self,
        history: History,
        *,
        revision: int = 0,
        issues: tuple[str, ...] = (),
        resolved: Collection[tuple[str, str]] = (),
        intents: Collection[tuple[str, str, str]] = (),
        pending: Collection[Pending] = (),
        withdrawals=None,
    ) -> Manifest:
        problems = list(issues)
        if history.issue:
            problems.append(history.issue)
        elif not history.revision or not history.hashes:
            problems.append("incomplete")
        checked = {}
        entries = []
        paths = self._originals.keys() | {x.path for x in history.executions}
        for path in paths:
            task = self.bunch.find_node(path)
            checked[path] = task if isinstance(task, Task) else None
        if not _usage(checked):
            problems.append("resource_conflict")
        seen = set()
        for receipt in history.executions:
            task = checked[receipt.path]
            item = _item(receipt)
            reason, action = _compare(task, receipt, item, resolved, intents)
            entries.append(
                Difference(
                    item,
                    receipt.path,
                    receipt.generation,
                    receipt.attempt,
                    task.state.node_status.name if task else "absent",
                    reason,
                    receipt.proof,
                    action,
                )
            )
            seen.add((receipt.path, receipt.attempt))
        for path, (attempt, secret) in self._originals.items():
            task = checked[path]
            if task is None or task.attempt_id != attempt:
                problems.append("binding_lost")
            elif task.state.node_status in IN_FLIGHT and (
                not task.job_password or digest(task.job_password) != secret
            ):
                problems.append("credential_conflict")
            if (path, attempt) not in seen:
                proof = (
                    (withdrawals or {}).get((path, task.definition_generation, attempt))
                    if task
                    else None
                )
                withdrawn = proof and task.state.node_status == NodeStatus.aborted
                can_resolve = (
                    proof
                    and task.state.node_status == NodeStatus.submitted
                    and not task.task_id
                    and task.attempt_id == attempt
                )
                entries.append(
                    Difference(
                        digest([path, attempt]),
                        path,
                        task.definition_generation if task else "",
                        attempt,
                        task.state.node_status.name if task else "absent",
                        "never_started"
                        if withdrawn
                        else "not_started"
                        if can_resolve
                        else "no_receipt",
                        proof or "",
                        "not_started" if can_resolve else "",
                    )
                )
        known = {(x.path, x.generation, x.attempt) for x in entries}
        known.update((e.path, e.generation, e.attempt) for e in history.retired)
        for old in pending:
            identity = old.path, old.generation, old.attempt
            if identity not in known:
                entries.append(
                    Difference(
                        old.item, *identity, "unverified", "earlier_unverified", ""
                    )
                )
                known.add(identity)
        entries.sort(key=lambda x: (x.path, x.item))
        problems = tuple(sorted(set(problems)))
        marker = digest(
            [
                self.source.session,
                self.source.sha256,
                revision,
                history.revision,
                problems,
                [asdict(entry) for entry in entries],
            ]
        )
        return Manifest(
            self.source,
            marker,
            history.revision,
            history.through,
            problems,
            tuple(entries),
        )
