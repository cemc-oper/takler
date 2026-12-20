"""Read one fenced, whole-window receipt revision from a trusted local executor."""

from __future__ import annotations

from collections import Counter
from dataclasses import dataclass, replace
from pathlib import Path
import re
import time
from uuid import UUID

from ..connect_config import RecoverySettings
from .storage import EvidenceError, decode, digest, encode, private_read, require

BOOT_ID = Path("/proc/sys/kernel/random/boot_id")
MAX_BYTES = 16 * 1024 * 1024
MAX_ROWS = 32768
MAX_AGE_NS = 300 * 10**9
MAX_PAGE_BYTES = 256 * 1024
TERMINAL = {"completed": "complete", "failed": "abort", "terminated": "terminate"}
FIELDS = frozenset(
    "format source boot_id submitter scope fenced first through pages revision observed_ns utc_ns".split()
)
ROW_FIELDS = frozenset(
    "seq event path generation attempt ticket job unit proof operation".split()
)


@dataclass(frozen=True, slots=True)
class Execution:
    path: str
    generation: str
    attempt: str
    ticket: str
    event: str
    job: str
    unit: str
    proof: str
    issue: str = ""


@dataclass(frozen=True, slots=True)
class History:
    revision: str = ""
    through: int = 0
    executions: tuple[Execution, ...] = ()
    issue: str = ""
    # Prefix commitments are local and private. Page boundaries may move.
    hashes: tuple[str, ...] = ()
    observed_ns: int = 0
    retired: tuple[Execution, ...] = ()

    def includes(self, through: int, prefix: str) -> bool:
        return 0 <= through < len(self.hashes) and self.hashes[through] == prefix


def now_ns() -> int:
    return time.clock_gettime_ns(time.CLOCK_BOOTTIME)


def _number(value, minimum=1):
    return type(value) is int and minimum <= value < 2**63


def _process_state(job: str, unit: str) -> str:
    """Check Linux identity, including a replaced PID or a zombie, without signalling."""
    try:
        raw = Path("/proc", job, "stat").read_bytes()
    except FileNotFoundError:
        return "gone"
    rest = raw[raw.rfind(b")") + 2 :].split()
    require(len(rest) > 19, "process_unknown")
    if rest[19] != unit.rsplit(":", 1)[1].encode():
        return "reused"
    return "gone" if rest[0] in (b"Z", b"X") else "live"


def _receipt(row: dict, boot: str) -> Execution:
    require(all(isinstance(row[k], str) for k in ROW_FIELDS - {"seq"}))
    path = row["path"]
    require(
        path.startswith("/")
        and len(path.encode()) <= 1024
        and len(path.split("/")) >= 3
        and all(p not in ("", ".", "..") for p in path.split("/")[1:])
        and path.isprintable()
        and not any(c in path for c in "\\*?[]:")
    )
    for key in ("ticket", "generation", "attempt"):
        require(str(UUID(row[key])) == row[key], "invalid_identity")
    require(re.fullmatch("[a-f0-9]{64}", row["proof"]) and not row["operation"])
    job, unit, event = row["job"], row["unit"], row["event"]
    if event in ("intent", "not_started"):
        require(not job and not unit, "invalid_binding")
    else:
        require(
            re.fullmatch("[1-9][0-9]{0,9}", job)
            and re.fullmatch(f"{re.escape(boot)}:{job}:[1-9][0-9]{{0,19}}", unit),
            "invalid_binding",
        )
    return Execution(
        path,
        row["generation"],
        row["attempt"],
        row["ticket"],
        event,
        job,
        unit,
        row["proof"],
    )


def _advance(previous: Execution | None, item: Execution) -> None:
    if previous is None:
        require(item.event == "intent", "missing_intent")
        return
    require(
        (previous.path, previous.generation, previous.attempt)
        == (item.path, item.generation, item.attempt),
        "identity_conflict",
    )
    if previous.event == "intent":
        require(item.event in ("accepted", "not_started"), "receipt_conflict")
    else:
        require(
            (previous.job, previous.unit) == (item.job, item.unit),
            "job_conflict",
        )
        require(
            previous.event == "accepted"
            and item.event == "started"
            or previous.event == "started"
            and item.event in TERMINAL,
            "receipt_conflict",
        )


def _check_executions(executions):
    """Any double acceptance for the same business work blocks both attempts."""
    attempts = Counter(x.attempt for x in executions)
    jobs = Counter(x.job for x in executions if x.job)
    paths = Counter(x.path for x in executions if x.event != "not_started")
    for entry in executions:
        problem = ""
        if attempts[entry.attempt] > 1:
            problem = "attempt_conflict"
        elif jobs[entry.job] > 1:
            problem = "job_reused"
        elif paths[entry.path] > 1:
            problem = "multiple_executions"
        elif entry.job:
            state = _process_state(entry.job, entry.unit)
            if state == "reused":
                problem = "job_reused"
            elif entry.event in TERMINAL and state != "gone":
                problem = "still_running"
            elif entry.event not in TERMINAL and state != "live":
                problem = "missing_exit"
        yield replace(entry, issue=problem)


def _separate_retries(executions, first, last, settled):
    """Keep every overlapping, repeated or unverified acceptance visible.

    A durable resolution can explain an earlier attempt only when the
    receipt window also proves the next intent followed its terminal row.
    Retired rows stay in the prefix commitments and are never deleted.
    """
    previous = {}
    retired = set()
    duplicates = Counter(e.attempt for e in executions.values())
    jobs = Counter(e.job for e in executions.values() if e.job)
    for item in executions.values():
        old = previous.get(item.path)
        previous[item.path] = item
        if (
            old
            and old.generation == item.generation
            and last[old.ticket] < first[item.ticket]
            and duplicates[old.attempt] == 1
            and jobs[old.job] <= 1
            and (
                old.path,
                old.generation,
                old.attempt,
                old.proof,
                TERMINAL.get(old.event, old.event),
            )
            in settled
        ):
            retired.add(old.ticket)
    return (
        tuple(e for e in executions.values() if e.ticket not in retired),
        tuple(e for e in executions.values() if e.ticket in retired),
    )


def _history(
    config: RecoverySettings, data: dict, *, require_fence: bool, settled=()
) -> History:
    require(data.keys() == FIELDS, "incomplete")
    require(
        type(data["format"]) is int
        and data["format"] == 1
        and data["source"] == "local"
        and data["scope"] == config.scope
        and data["submitter"] == config.submitter,
        "wrong_source",
    )
    require(type(data["fenced"]) is bool)
    require(_number(data["first"]) and data["first"] == 1, "missing_prefix")
    require(_number(data["through"], 0) and data["through"] <= MAX_ROWS, "range")
    boot = BOOT_ID.read_text().strip()
    observed = data.pop("observed_ns")
    require(data["boot_id"] == boot and _number(data.pop("utc_ns")), "wrong_boot")
    require(_number(observed) and 0 <= now_ns() - observed <= MAX_AGE_NS, "stale")
    revision = data.pop("revision")
    require(digest(data) == revision, "changed")
    pages = data["pages"]
    require(type(pages) is list and 1 <= len(pages) <= MAX_ROWS, "missing_page")
    executions = {}
    first, last = {}, {}
    hashes = [digest(["local", config.scope, config.submitter, boot])]
    for i, page in enumerate(pages, 1):
        require(
            type(page) is dict
            and page.keys() == {"number", "last", "rows"}
            and _number(page["number"])
            and page["number"] == i
            and page["last"] is (i == len(pages)),
            "missing_page",
        )
        rows = page["rows"]
        require(
            type(rows) is list
            and (rows or len(pages) == 1)
            and len(rows) <= 256
            and len(encode(page)) <= MAX_PAGE_BYTES,
            "invalid_page",
        )
        for row in rows:
            require(type(row) is dict and row.keys() == ROW_FIELDS)
            require(
                _number(row["seq"]) and row["seq"] == len(hashes) <= data["through"],
                "sequence_gap",
            )
            item = _receipt(row, boot)
            _advance(executions.get(item.ticket), item)
            executions[item.ticket] = item
            first.setdefault(item.ticket, row["seq"])
            last[item.ticket] = row["seq"]
            hashes.append(digest([hashes[-1], row]))
    require(len(hashes) == data["through"] + 1, "sequence_gap")
    visible, retired = _separate_retries(executions, first, last, settled)
    return History(
        revision,
        data["through"],
        tuple(_check_executions(visible)),
        "submitter_unfenced" if require_fence and not data["fenced"] else "",
        tuple(hashes),
        observed,
        retired,
    )


def read_history(
    config: RecoverySettings | None, *, require_fence: bool = True, settled=()
) -> History:
    """Read the configured history outside the writer. Never expose parser details."""
    if config is None:
        return History(issue="not_configured")
    try:
        data = decode(private_read(Path(config.receipt_file), MAX_BYTES))
        return _history(config, data, require_fence=require_fence, settled=settled)
    except EvidenceError as exc:
        return History(issue=exc.code)
    except FileNotFoundError:
        return History(issue="missing_source")
    except (OSError, AttributeError):
        return History(issue="source_unavailable")
    except (RecursionError, ValueError, TypeError, OverflowError):
        return History(issue="malformed")
