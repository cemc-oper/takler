"""Single-writer coordination for the scheduler. No workflow state lives here."""

import asyncio
from dataclasses import dataclass
from enum import IntFlag, auto

COALESCE_SECONDS = 0.025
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
        self.sequence = 0
        self.deadline = None
        self.first = None
        self.reasons = Reason(0)
        self._paths = set()
        self._flows_only = False

    def request(self, reason=Reason.STATE, path="/"):
        if asyncio.get_running_loop() is not self.loop:
            raise RuntimeError("schedule requests require the service event loop")
        self.sequence += 1
        self.reasons |= reason
        if self.deadline is None:
            self.first = self.loop.time()
            self.deadline = self.first + COALESCE_SECONDS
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
        paths = None if self._paths is None else frozenset(self._paths)
        batch = Batch(self.sequence, self.first, self.deadline, self.reasons, paths)
        self.deadline = self.first = None
        self.reasons = Reason(0)
        self._paths = set()
        self._flows_only = False
        if self.timing is not None:
            self.timing.mark("picked", value=self.sequence)
        return batch
