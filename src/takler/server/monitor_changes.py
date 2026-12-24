"""Project committed writer hints into a reader's visible subtree.

The writer only visits hints and their immediate parents. Expanding a subtree,
including inherited paths, is deferred to the transfer worker.
"""

from __future__ import annotations

from dataclasses import dataclass, field
import json

from takler.protocol.monitor_v1 import MAX_PENDING_KEYS, Selection
from takler.serialization.version import StateVersion


@dataclass(frozen=True, slots=True)
class Change:
    # None means the path was absent. (None, None) is e.g. a real Bunch.
    before: tuple[str | None, str | None] | None
    subtree: bool


def contains(root: str, path: str) -> bool:
    return root == "/" or path == root or path.startswith(root + "/")


def visible(selection: Selection, path: str) -> bool:
    root = selection.scope_path
    if not contains(root, path):
        return False
    return (
        selection.depth is None
        or path.rstrip("/").count("/") - root.rstrip("/").count("/") <= selection.depth
    )


def _home(row):
    # Compare only the public value used for anticipated job paths. Preserve
    # absence, an explicit null and values such as 1 and True separately.
    if row.public is not None:
        for item in json.loads(row.public)["user_parameters"]:
            if item["name"] == "TAKLER_HOME":
                value = item["value"]
                return type(value), value
    return None


def affected(selection, old, version, hints):
    """Yield local changes plus affected child lists and inherited paths."""
    scope = selection.scope_path
    paths = (
        "parameters" in selection.field_groups or "artifacts" in selection.field_groups
    )
    for path, invalidate in hints.items():
        # An observation-only commit has not changed any node identity,
        # child list or inherited path. Keep selection filtering on each reader.
        if old is version and not invalidate:
            if path in version.index and visible(selection, path):
                yield path, False
            continue
        ancestor = path != scope and contains(path, scope)
        if not ancestor and not visible(selection, path):
            continue
        prior = old.node(path) if path in old.index else None
        next_row = version.node(path) if path in version.index else None
        # In-place edits on a registered Parameter update its definition but
        # do not replace any handles. Ordinary values use the new ancestor
        # context. A home change also alters records below the owning node.
        if (
            paths
            and not invalidate
            and prior is not None
            and next_row is not None
            and next_row.children
            and prior.definition != next_row.definition
            and _home(prior) != _home(next_row)
        ):
            invalidate = True
        if ancestor:
            if invalidate:
                yield scope, True
            continue
        if prior is None and next_row is None:
            continue
        if (prior is None or next_row is None) and path != scope:
            yield (prior or next_row).parent, False
        yield (
            path,
            (
                invalidate
                or prior is None
                or next_row is None
                or prior.identity != next_row.identity
                or prior.public_identity != next_row.public_identity
            ),
        )


MAX_PENDING_BYTES = 16 * 1024 * 1024
MAX_TOTAL_PENDING_BYTES = 64 * 1024 * 1024


class PendingOverflow(RuntimeError):
    """This reader must obtain a new baseline."""


@dataclass(slots=True)
class Pending:
    max_keys: int = MAX_PENDING_KEYS
    max_bytes: int = MAX_PENDING_BYTES
    size: int = 0
    changes: dict[str, Change] = field(default_factory=dict)

    def __contains__(self, path):
        return path in self.changes

    def __len__(self):
        return len(self.changes)

    def clear(self):
        self.changes.clear()
        self.size = 0

    def successor(self):
        return Pending(self.max_keys, self.max_bytes)

    def collect(
        self, selection, old: StateVersion, version: StateVersion, hints, available
    ):
        for path, subtree in affected(selection, old, version, hints):
            existing = self.changes.get(path)
            if existing is not None:
                if subtree and not existing.subtree:
                    self.changes[path] = Change(existing.before, True)
                continue
            if len(self.changes) >= self.max_keys:
                raise PendingOverflow("pending_keys")
            before = old.node(path).public_identity if path in old.index else None
            # Include a per-key allowance for the mapping, object and strings.
            cost = 384 + len(path.encode())
            if before:
                cost += sum(len(value.encode()) for value in before if value)
            if self.size + cost > min(available, self.max_bytes):
                raise PendingOverflow("pending_bytes")
            self.changes[path] = Change(before, subtree)
            self.size += cost


def operations(pending, selection: Selection, version: StateVersion):
    """Return deletion roots first and replacement rows in target preorder."""
    if not any(change.subtree for change in pending.changes.values()):
        # The common delta contains independent changes and no deletions.
        paths = (p for p in pending.changes if p in version.index)
        for path in sorted(paths, key=version.index.__getitem__):
            yield "put", path, None
        return
    roots = set()
    paths = set()
    for path, change in sorted(pending.changes.items(), key=lambda item: len(item[0])):
        parent = path
        while parent != "/":
            parent = parent.rsplit("/", 1)[0] or "/"
            if parent in roots:
                break
        else:
            if change.subtree:
                roots.add(path)
                if change.before is not None:
                    yield "remove", path, change.before
            if path in version.index:
                paths.add(path)
    for path in sorted(paths, key=version.index.__getitem__):
        stack = [path]
        while stack:
            current = stack.pop()
            yield "put", current, None
            if path in roots:
                stack.extend(
                    child
                    for child in reversed(version.node(current).children)
                    if visible(selection, child)
                )
