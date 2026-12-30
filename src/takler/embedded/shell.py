"""Trusted command templates and per-attempt child reports."""

from __future__ import annotations

from dataclasses import dataclass, field
import math
import os
from types import MappingProxyType
from typing import Mapping
from uuid import uuid4

from .definition import Binding, TaskRef, encode, validate_data
from .executor import _reason
from .remote import ResultRejected, _key, _target, exchange


@dataclass(frozen=True, slots=True, kw_only=True)
class Shell:
    """One locally installed script and its TAKLER_SHELL_JOB_CMD."""

    script: str
    type_id: str | None = None
    version: int = 1
    job_cmd: str = 'exec "$TAKLER_JOB"'
    timeout: float = 300
    environment: Mapping[str, str] = field(default_factory=dict, repr=False)
    _ref: TaskRef = field(init=False, repr=False)

    def __post_init__(self):
        if not self.script.strip() or not self.job_cmd.strip():
            raise ValueError("expected a script and a job command")
        if not math.isfinite(self.timeout) or not 0 < self.timeout <= 86400:
            raise ValueError("command timeout must be in (0, 86400] seconds")
        ref = TaskRef(
            f"local.{uuid4().hex}" if self.type_id is None else self.type_id,
            self.version,
        )
        object.__setattr__(self, "_ref", ref)
        object.__setattr__(
            self, "environment", MappingProxyType(dict(self.environment))
        )

    def _binding(self):
        return Binding(self._ref, self, self.type_id is None)


class Child:
    """A child credential can only report progress on its own attempt."""

    def __init__(self, environment: Mapping[str, str]):
        self._target = _target(environment["TAKLER_ADDRESS"])
        self._key = _key(environment["TAKLER_JOB_PASSWORD"])
        self._attempt = int(environment["TAKLER_ATTEMPT"])
        self.attempt_id = environment["TAKLER_ATTEMPT_ID"]
        self.path = environment["TAKLER_PATH"]
        self.try_no = int(environment["TAKLER_TRY_NO"])
        if self._attempt < 1 or self.try_no < 1 or not self.attempt_id or not self.path:
            raise ValueError("missing attempt identity")
        self._terminal_sent = False

    def _report(self, kind, **fields):
        if self._terminal_sent:
            raise RuntimeError("a terminal report has already been attempted")
        if kind in ("complete", "abort"):
            # Validate locally before handing the message to the transport.
            # A lost reply may follow an accepted terminal report. Never
            # turn that ambiguity into the opposite report in __exit__.
            if kind == "complete" and len(encode(fields["result"])) > 64 * 1024:
                raise ValueError("child result exceeds 64 KiB")
            if kind == "abort":
                reason = fields["reason"]
                if not isinstance(reason, str) or not 0 < len(reason.encode()) <= 4096:
                    raise ValueError("expected a reason of 1 to 4096 UTF-8 bytes")
            self._terminal_sent = True
        try:
            exchange(
                self._target,
                b"C",
                self._key,
                {"attempt": self._attempt, "progress": {"kind": kind, **fields}},
            )
        except ResultRejected:
            # The owner confirmed that it has not recorded this result.
            self._terminal_sent = False
            raise

    def init(self, task_id: str | None = None):
        self._report("init", task_id=self.attempt_id if task_id is None else task_id)

    def event(self, name: str, value: bool = True):
        self._report("event", name=name, value=value)

    def meter(self, name: str, value: int):
        self._report("meter", name=name, value=value)

    def complete(self, result=None):
        validate_data(result)
        self._report("complete", result=result)

    def abort(self, reason: str):
        self._report("abort", reason=reason)

    def __enter__(self):
        self.init()
        return self

    def __exit__(self, kind, value, tb):
        if not self._terminal_sent:
            if kind is None:
                self.complete()
            else:
                self.abort(_reason(value))


def child(*, environment: Mapping[str, str] | None = None) -> Child:
    """Bind one job's original environment without changing process-wide variables."""
    return Child(os.environ if environment is None else environment)
