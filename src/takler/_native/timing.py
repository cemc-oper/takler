"""Opt-in in-memory scheduler diagnostics. Never retain paths or job arguments."""

import hashlib
import time
from collections import Counter
from typing import NamedTuple


def token(value: str | None) -> str:
    if not value:
        return ""
    return hashlib.blake2s(
        value.encode("utf-8", "surrogatepass"), digest_size=16
    ).hexdigest()


class Sample(NamedTuple):
    ns: int
    kind: str
    node: str
    attempt: str
    generation: str
    value: int


class ScheduleTiming:
    """One writer, fixed event vocabulary, bounded samples and aggregate costs."""

    def __init__(self, capacity=65536, *, detail=False):
        if capacity < 0:
            raise ValueError("negative sample capacity")
        self.capacity = capacity
        self.detail = detail
        self.samples: list[Sample] = []
        self.dropped = 0
        self.counts = Counter()
        self.clock = getattr(time, "CLOCK_MONOTONIC_RAW", None)

    def now(self):
        if self.clock is None:
            return time.monotonic_ns()
        return time.clock_gettime_ns(self.clock)

    def mark(self, kind, path="", attempt=None, generation=None, value=0):
        self.counts[kind] += 1
        if len(self.samples) >= self.capacity:
            self.dropped += 1
            return
        self.samples.append(
            Sample(
                self.now(), kind, token(path), token(attempt), token(generation), value
            )
        )

    def drain(self):
        samples, self.samples = self.samples, []
        return samples
