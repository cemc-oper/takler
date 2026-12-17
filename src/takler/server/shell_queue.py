"""A bounded set of ready shells. Every retry still needs native admission."""

from collections import OrderedDict
from dataclasses import dataclass, field

from takler.tasks.shell.shell_runner import command_budget
from takler.tasks.shell.shell_script_task import uses_builtin_submit

from .schedule_work import Reason, Turn

MAX_WAITING_KEYS = 256


@dataclass(slots=True)
class _Waiting:
    # Preorder indexes are valid only within one immutable registration.
    keys: OrderedDict = field(default_factory=OrderedDict)
    cursor: int | None = None
    end: int = 0
    follow_up: tuple[int, int] | None = None

    def __bool__(self):
        return bool(self.keys) or self.cursor is not None


class ShellQueue:
    """Round robin across Flows, FIFO within each Flow, no waiting coroutines.

    Once the cache fills, retain an inclusive range per Flow. Expanding that
    range can visit other nodes too. Always retest their entire ancestor path
    and skip delegated subtrees. A rebind invalidates all indexes together.
    """

    def __init__(self, tree, requests):
        self.tree = tree
        self.requests = requests
        self.budget = command_budget()
        self.registration = tree.registration
        self.flows = OrderedDict()
        self.cached = 0
        self.overflow = False

    def close(self):
        self.budget.listeners.discard(self._wake)
        self.flows.clear()
        self.cached = 0
        self.overflow = False

    def _refresh(self):
        if self.registration is not self.tree.registration:
            self.registration = self.tree.registration
            if self.flows:
                self.close()
                self.requests.request(Reason.DEFINITION)

    def _wake(self):
        if self.flows and not self.requests.reasons & Reason.CAPACITY:
            self.requests.request(Reason.CAPACITY)

    @property
    def available(self):
        self._refresh()
        return not self.flows and self.budget.available

    def try_reserve(self):
        if self.available:
            return self.budget.try_reserve()
        return None

    def defer(self, node):
        self._refresh()
        flow = node.get_flow()
        waiting = self.flows.get(flow.name)
        if waiting is None:
            self.flows[flow.name] = waiting = _Waiting()
        self.budget.listeners.add(self._wake)
        index = node._native_ref.index
        if index in waiting.keys:
            return
        timing = self.tree.timing
        if waiting.cursor is not None:
            if waiting.cursor <= index <= waiting.end:
                return
            if index > waiting.end:
                waiting.end = index
            elif waiting.follow_up is None:
                # Requeues behind a live cursor must not rewind it.
                waiting.follow_up = (index, index)
            else:
                lo, hi = waiting.follow_up
                if lo <= index <= hi:
                    return
                waiting.follow_up = min(lo, index), max(hi, index)
        elif self.cached < MAX_WAITING_KEYS:
            waiting.keys[index] = None
            self.cached += 1
        else:
            waiting.cursor = waiting.end = index
            self.overflow = True
            if timing is not None:
                timing.counts["overflows"] += 1
        if timing is not None:
            timing.counts["max_cached"] = max(timing.counts["max_cached"], self.cached)
            timing.mark("waiting", node.node_path, value=self.budget.pending)

    @property
    def ready(self):
        self._refresh()
        return bool(self.flows) and self.budget.available

    def turn(self):
        """Called under the writer lock, after flushing any pending rebind."""
        if not self.ready:
            return None
        name = next(iter(self.flows))
        flow = self.tree.bunch.flows.get(name)
        if flow is None or not flow.begun:
            self.cached -= len(self.flows.pop(name).keys)
            if not self.flows:
                self.close()
            return None
        return Turn(name, flow, None, self._retry(name), self.tree.core)

    def _retry(self, name):
        # Stop after one opportunity when another Flow is waiting. Otherwise
        # this generator gets the same time and node budget as an ordinary slice.
        while self.ready and next(iter(self.flows)) == name:
            waiting = self.flows.pop(name)
            if waiting.keys:
                index, _ = waiting.keys.popitem(last=False)
                self.cached -= 1
            else:
                index = waiting.cursor
                waiting.cursor = index + 1 if index < waiting.end else None
                if waiting.cursor is None and waiting.follow_up is not None:
                    waiting.cursor, waiting.end = waiting.follow_up
                    waiting.follow_up = None
            if waiting:
                self.flows[name] = waiting
            if not self.flows:
                self.budget.listeners.discard(self._wake)
                if self.overflow:
                    # A compact range is only a hint. Reconcile once from the
                    # roots even when every candidate in it has been withdrawn.
                    self.overflow = False
                    self.requests.request(Reason.INTERNAL)
                    if self.tree.timing is not None:
                        self.tree.timing.counts["overflow_checks"] += 1

            tree = self.tree
            node = tree.nodes[index]
            if tree.timing is not None:
                tree.timing.counts["retry_visits"] += 1
            if uses_builtin_submit(node) and tree.core.candidate_ready(index):
                if tree.timing is not None:
                    tree.timing.mark("retry", node.node_path)
                tree._submit(tree.core, node, False, self.budget)
            yield 1
            if tree.dirty or tree.closed:
                return
