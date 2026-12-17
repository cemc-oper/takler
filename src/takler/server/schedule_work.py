"""Single-writer coordination for the scheduler. No workflow state lives here."""

import asyncio
from collections import OrderedDict
from collections.abc import Iterator
from datetime import datetime
from dataclasses import dataclass
from enum import IntFlag, auto

from takler.core import Flow
from takler.core.calendar import Calendar

COALESCE_SECONDS = 0.025
MAX_INTERNAL_PASSES = 8
INTERNAL_BACKOFF_SECONDS = 0.2
MAX_PATHS = 128
MAX_FLOWS = 64
MAX_PATH_LENGTH = 4096


class Reason(IntFlag):
    STATE = auto()
    DEFINITION = auto()
    SERVICE = auto()
    CAPACITY = auto()
    INTERNAL = auto()


@dataclass(frozen=True, slots=True)
class Batch:
    sequence: int
    first: float
    deadline: float
    reasons: Reason
    # None means full coverage. Path hints describe writers, not a guarantee
    # that all dependents are in the same subtree.
    paths: frozenset[str] | None


class Requests:
    """Coalesce work between two cursor passes on the owning event loop."""

    def __init__(self, signal: asyncio.Event, timing=None):
        self.loop = asyncio.get_running_loop()
        self.signal = signal
        self.timing = timing
        self.closed = False
        self.internal_passes = 0
        self._last_pass = -float("inf")
        self.sequence = 0
        self.deadline = None
        self.first = None
        self.reasons = Reason(0)
        self._paths = set()
        self._flows_only = False

    def request(self, reason=Reason.STATE, path="/"):
        if self.closed:
            return
        if asyncio.get_running_loop() is not self.loop:
            raise RuntimeError("schedule requests require the service event loop")
        self.sequence += 1
        now = self.loop.time()
        if now - self._last_pass > 1.0:
            self.internal_passes = 0
        if self.deadline is None:
            self.first = now
            self.deadline = now + COALESCE_SECONDS
            if reason & Reason.INTERNAL and self.internal_passes >= MAX_INTERNAL_PASSES:
                self.deadline = now + INTERNAL_BACKOFF_SECONDS
                if self.timing is not None:
                    self.timing.counts["backoffs"] += 1
            self.signal.set()
        elif not reason & Reason.INTERNAL and now + COALESCE_SECONDS < self.deadline:
            # External work must not inherit a noisy hook's backoff.
            self.deadline = now + COALESCE_SECONDS
            self.signal.set()
        self.reasons |= reason
        if reason & Reason.SERVICE:
            self.deadline = min(self.deadline, self.loop.time())
            self.signal.set()
        if self._paths is not None:
            if (
                not path
                or path == "/"
                or len(path) > MAX_PATH_LENGTH
                or not path.startswith("/")
            ):
                self._paths = None
            else:
                self._paths.add(self._flow(path) if self._flows_only else path)
                if not self._flows_only and len(self._paths) > MAX_PATHS:
                    self._paths = {self._flow(p) for p in self._paths}
                    self._flows_only = True
                if self._flows_only and len(self._paths) > MAX_FLOWS:
                    self._paths = None
        if self.timing is not None:
            self.timing.mark("notified", value=self.sequence)

    @staticmethod
    def _flow(path):
        return "/" + path.split("/", 2)[1]

    def take(self):
        if self.deadline is None:
            return None
        self._last_pass = self.loop.time()
        if self.reasons & Reason.INTERNAL and not self.reasons & (
            Reason.STATE | Reason.CAPACITY | Reason.SERVICE
        ):
            self.internal_passes += 1
        else:
            self.internal_passes = 0
        if self.timing is not None:
            self.timing.counts["max_internal_passes"] = max(
                self.internal_passes, self.timing.counts["max_internal_passes"]
            )
        paths = None if self._paths is None else frozenset(self._paths)
        batch = Batch(self.sequence, self.first, self.deadline, self.reasons, paths)
        self.deadline = self.first = None
        self.reasons = Reason(0)
        self._paths = set()
        self._flows_only = False
        if self.timing is not None:
            self.timing.mark("picked", value=self.sequence)
        return batch


@dataclass(slots=True)
class Turn:
    name: str
    flow: object
    tick: datetime | None
    steps: Iterator | None = None
    core: object = None
    again: bool = False
    observed: datetime | None = None

    def queue_tick(self, tick):
        self.tick = tick
        if type(self.flow) is Flow and type(self.flow.calendar) is Calendar:
            self.observed = self.flow.calendar.last_real_time

    def discard_stale_tick(self):
        # A Begin or explicit calendar update can overtake a queued sample
        # while waiting for the writer lock. A genuine backwards wall-clock
        # jump is still observed if nobody advanced this Flow in between.
        if (
            self.tick is not None
            and type(self.flow) is Flow
            and type(self.flow.calendar) is Calendar
        ):
            last = self.flow.calendar.last_real_time
            if last is not None and last != self.observed and last > self.tick:
                self.tick = None


class Rotation:
    """One cursor and one follow-up bit per Flow in scheduling order."""

    def __init__(self):
        self.pending: OrderedDict[str, Turn] = OrderedDict()

    def __bool__(self):
        return bool(self.pending)

    def include_batch(self, flows, batch, tick=None):
        """A writer path cannot bound ancestor, resource or extension effects.

        Keep full coverage for every state batch. Only a pure command-slot
        notification has an independent queue with its own admission checks.
        """
        if tick is None and (batch is None or batch.reasons == Reason.CAPACITY):
            return
        for name, turn in list(self.pending.items()):
            if flows.get(name) is not turn.flow:
                del self.pending[name]
        for name, flow in list(flows.items()):
            self.schedule(name, flow, tick)

    def schedule(self, name, flow, tick=None):
        turn = self.pending.get(name)
        if turn is None or turn.flow is not flow:
            turn = self.pending[name] = Turn(name, flow, None)
        elif turn.steps is not None:
            turn.again = True
        if tick is not None:
            turn.queue_tick(tick)

    def take(self):
        return self.pending.popitem(last=False)[1]

    def rotate(self, turn, complete):
        if not complete:
            self.pending[turn.name] = turn
        elif turn.again:
            self.schedule(turn.name, turn.flow)


class Boundaries:
    """Wall-clock targets with a cached nearest event-loop deadline."""

    def __init__(self):
        self.entries = {}
        self.deadline = float("inf")

    def arm(self, flow, due, wall, now):
        when = now + max(0.0, (due - wall).total_seconds())
        self.entries[flow.name] = (flow, due, when)
        self.deadline = min(self.deadline, when)

    def due(self, flows, wall, now):
        result = []
        self.deadline = float("inf")
        for name, (flow, due, when) in list(self.entries.items()):
            if flows.get(name) is not flow:
                del self.entries[name]
            elif wall >= due:
                del self.entries[name]
                result.append(flow)
            else:
                # The event-loop clock may run ahead of local time.
                self.arm(flow, due, wall, now)
        return result
