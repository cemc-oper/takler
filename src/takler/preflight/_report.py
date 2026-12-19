"""Value-only reports. Never retain a node, environment, exception or rendered text."""

from dataclasses import dataclass
from typing import Literal


@dataclass(frozen=True, slots=True)
class Finding:
    """Location in the workflow, field, stable rule and optional template line."""

    node: str
    field: str
    code: str
    line: int | None = None


@dataclass(frozen=True, slots=True)
class JobCheck:
    """Sizes and names of assumptions used to preview one Shell job."""

    node: str
    script_bytes: int
    command_bytes: int
    assumptions: tuple[str, ...]


@dataclass(frozen=True, slots=True)
class PreflightReport:
    """Only a report with neither problems nor unverified checks passes."""

    definition_sha256: str | None
    input_sha256: str | None
    node_count: int
    jobs: tuple[JobCheck, ...]
    problems: tuple[Finding, ...]
    unverified: tuple[Finding, ...]

    @property
    def status(self) -> Literal["passed", "failed", "unverified"]:
        if self.problems:
            return "failed"
        return "unverified" if self.unverified else "passed"

    @property
    def ok(self) -> bool:
        return self.status == "passed"


class Issue(Exception):
    """Carry a closed diagnostic across an internal validation boundary."""

    def __init__(self, code: str, line: int | None = None, *, unverified: bool = False):
        self.code = code
        self.line = line
        self.unverified = unverified


class Findings:
    def __init__(self):
        self.problems: list[Finding] = []
        self.unverified: list[Finding] = []

    def add(self, node: str, field: str, issue: Issue) -> None:
        result = self.unverified if issue.unverified else self.problems
        item = Finding(node, field, issue.code, issue.line)
        if item not in result:
            result.append(item)
