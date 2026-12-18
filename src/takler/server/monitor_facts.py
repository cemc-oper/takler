"""Last checked scheduling facts, separate from the tree mutation journal.

No predicates are evaluated here. A fact is tied to the public identity and
status which survived the writer boundary. Changes use copy-on-write buckets
so pinning the evidence for a batch never walks the live tree.
"""

from __future__ import annotations

from dataclasses import dataclass
import json
from datetime import datetime, timezone

from takler.serialization.version import FrozenNode, StateVersion

BUCKETS = 256
REASONS = (
    "time",
    "dependency",
    "limit",
    "completion",
    "checked",
    "local_capacity",
    "registered",
    "spawned",
    "command_succeeded",
    "not_started",
    "submission_unknown",
    "init",
    "failed",
)


@dataclass(frozen=True, slots=True)
class Fact:
    identity: int
    generation: str | None
    attempt: str | None
    summary: bytes | None
    reason: str
    completion: bool | None
    checked_at: str
    tree: int

    def applies(self, node: FrozenNode):
        return (
            node.identity == self.identity
            and node.public_identity == (self.generation, self.attempt)
            and node.summary is self.summary
        )

    def record(self):
        # Path, generation and attempt are supplied by the enclosing put.
        return [self.reason, self.tree, self.checked_at, self.completion]


@dataclass(frozen=True, slots=True)
class Evidence:
    buckets: tuple[dict[str, Fact], ...]
    size: int = 0

    def get(self, node: FrozenNode) -> Fact | None:
        fact = self.buckets[hash(node.path) % BUCKETS].get(node.path)
        return fact if fact is not None and fact.applies(node) else None


class Observations:
    """Single writer, immutable readers. Never store hook values or exceptions."""

    def __init__(self):
        self.current = Evidence(tuple({} for _ in range(BUCKETS)))
        self.staged = {}
        self.sequence = 0
        self._vacuum = 0

    def note(self, path, reason, completion=None, identity=None):
        if reason == "local_capacity" and (prior := self.staged.get(path)):
            completion = prior[1]
        self.staged[path] = (reason, completion, identity)

    def commit(self, version: StateVersion):
        if not self.staged:
            return {}
        staged, self.staged = self.staged, {}
        changed = {}
        buckets = list(self.current.buckets)
        size = self.current.size
        stamp = datetime.now(timezone.utc).isoformat().replace("+00:00", "Z")
        for path, (reason, completion, identity) in staged.items():
            index = hash(path) % BUCKETS
            bucket = buckets[index]
            old = bucket.get(path)
            node = version.node(path) if path in version.index else None
            if (
                node is not None
                and identity is not None
                and identity != (node.identity, *node.public_identity)
            ):
                continue
            if reason is None or node is None:
                if old is None:
                    continue
                fact = None
            else:
                if (
                    old is not None
                    and old.applies(node)
                    and old.reason == reason
                    and old.completion is completion
                    and (
                        old.tree == version.state_version or reason == "local_capacity"
                    )
                ):
                    continue
                fact = Fact(
                    node.identity,
                    *node.public_identity,
                    node.summary,
                    reason,
                    completion,
                    stamp,
                    version.state_version,
                )
            if bucket is self.current.buckets[index]:
                bucket = buckets[index] = bucket.copy()
            if old is not None:
                size -= 384 + len(path.encode()) + len(old.summary or b"")
            if fact is None:
                del bucket[path]
            else:
                size += 384 + len(path.encode()) + len(fact.summary or b"")
                bucket[path] = fact
            changed[path] = False
        # Drop unreachable checks incrementally, even after repeated reloads
        # of disjoint flows. Invalid checks are already invisible via get().
        index = self._vacuum
        self._vacuum = (index + 1) % BUCKETS
        for path, fact in tuple(buckets[index].items()):
            if path not in version.index or not fact.applies(version.node(path)):
                if buckets[index] is self.current.buckets[index]:
                    buckets[index] = buckets[index].copy()
                del buckets[index][path]
                size -= 384 + len(path.encode()) + len(fact.summary or b"")
        if changed or size != self.current.size:
            self.current = Evidence(tuple(buckets), size)
        if changed:
            self.sequence += 1
        return changed


def scope_guard(version, scope):
    """Explain an external gate without disclosing an ancestor's name or inputs."""
    service = json.loads(version.node("/").public)["server_status"]
    if service["status"] == "halted":
        return (
            "recovery_halt" if "recovery" in service["halt_causes"] else "service_halt"
        )
    parent = version.node(scope).parent
    guard = None
    while parent and parent != "/":
        row = version.node(parent)
        value = json.loads(row.public)
        if value.get("begun") is False:
            return "not_begun"
        if value["state"]["suspended"]:
            guard = "ancestor_suspended"
        parent = row.parent
    return guard
