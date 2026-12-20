"""Controlled Linux cancellation. Only the original submitter owns a pidfd.

Each binding names one attempt and one process born as a session leader.
The server can post one immutable request and read observations. It has no
signal operation. The local executor may reject or accept, then separately
signal its own handle and attest that the entire managed group has exited.
"""

from __future__ import annotations

import asyncio
from contextlib import contextmanager
import ctypes
from dataclasses import dataclass
import os
from pathlib import Path
import re
import signal
import subprocess
from uuid import UUID

from . import cancellation as state
from .evidence import (
    TERMINAL,
    Execution,
    History,
    BOOT_ID,
    now_ns,
    MAX_AGE_NS,
    read_history,
)
from .ledger import Operation
from .storage import (
    EvidenceError,
    decode,
    digest,
    encode,
    private_parent,
    private_read,
    read_at,
    replace_at,
    require,
)


def binding(settings, target, ticket, job, unit):
    return digest(
        [
            "controlled-v1",
            settings.scope,
            settings.submitter,
            target.path,
            target.generation,
            target.attempt,
            ticket,
            job,
            unit,
        ]
    )


def _document(root, key, suffix):
    try:
        return decode(private_read(root / (key + "." + suffix), 4096))
    except FileNotFoundError:
        return None


def _once(root, key, suffix, data):
    """Publish a whole file under the trusted writers' local directory lock."""
    import fcntl

    path = root / (key + "." + suffix)
    with private_parent(path) as directory:
        fcntl.flock(directory, fcntl.LOCK_EX | fcntl.LOCK_NB)
        try:
            os.stat(path.name, dir_fd=directory, follow_symlinks=False)
        except FileNotFoundError:
            replace_at(directory, path.name, encode(data))
        else:
            raise EvidenceError("operation_conflict")


def _group_gone(pid):
    # Signal zero only probes the group. It never acts on its members.
    try:
        os.killpg(pid, 0)
    except ProcessLookupError:
        return True
    return False


def _pidfd(pid):
    if hasattr(os, "pidfd_open"):
        return os.pidfd_open(pid)
    # Some standalone Linux Python builds omit the two glibc wrappers.
    call = ctypes.CDLL(None, use_errno=True).pidfd_open
    call.argtypes = (ctypes.c_int, ctypes.c_uint)
    call.restype = ctypes.c_int
    fd = call(pid, 0)
    if fd < 0:
        raise OSError(ctypes.get_errno(), "pidfd unavailable")
    return fd


def _terminate(fd):
    if hasattr(signal, "pidfd_send_signal"):
        return signal.pidfd_send_signal(fd, signal.SIGTERM)
    call = ctypes.CDLL(None, use_errno=True).pidfd_send_signal
    call.argtypes = (ctypes.c_int, ctypes.c_int, ctypes.c_void_p, ctypes.c_uint)
    call.restype = ctypes.c_int
    if call(fd, signal.SIGTERM, None, 0) < 0:
        raise OSError(ctypes.get_errno(), "pidfd signal failed")


@dataclass(frozen=True, slots=True)
class Notice:
    operation: str
    binding: str

    def fields(self):
        return dict(version=1, operation=self.operation, binding=self.binding)


def _notice(data, key):
    require(
        type(data) is dict and isinstance(data.get("operation"), str), "invalid_request"
    )
    result = Notice(data["operation"], key)
    require(
        data == result.fields()
        and type(data["version"]) is int
        and str(UUID(result.operation)) == result.operation,
        "invalid_request",
    )
    return result


@contextmanager
def manage(settings, target: state.Target, ticket: str, process: subprocess.Popen):
    """Register the submitter's own Popen handle before acknowledging acceptance.

    The controlled program must keep all its children in the original process
    group. Detached jobs and arbitrary wrappers are outside this contract.
    """
    require(
        settings.cancel_directory and isinstance(process, subprocess.Popen),
        "unsupported_backend",
    )
    pid = process.pid
    require(
        process.poll() is None and os.getsid(pid) == os.getpgid(pid) == pid,
        "invalid_binding",
    )
    fd = _pidfd(pid)
    try:
        raw = Path(f"/proc/{pid}/stat").read_bytes()
        fields = raw[raw.rfind(b")") + 2 :].split()
        require(
            int(fields[1]) == os.getpid() and process.poll() is None, "invalid_binding"
        )
        unit = f"{BOOT_ID.read_text().strip()}:{pid}:{int(fields[19])}"
        key = binding(settings, target, ticket, str(pid), unit)
        root = Path(settings.cancel_directory)
        _once(root, key, "offer", dict(version=1, binding=key))
        handle = ManagedJob(root, process, unit, key, fd)
        try:
            yield handle
        finally:
            handle._fd = None
    finally:
        os.close(fd)


class ManagedJob:
    """Methods for an independent, trusted, single-owner executor."""

    def __init__(self, root, process, unit, key, fd):
        self.root = root
        self.process = process
        self.unit = unit
        self.key = key
        self._fd = fd

    def request(self) -> Notice | None:
        import fcntl

        path = self.root / (self.key + ".request")
        with private_parent(path) as directory:
            # Poll without competing with an initial post. Once the immutable
            # request appears, wait for its publisher to finish the directory
            # sync before attempting an immediate reply or signal.
            try:
                data = read_at(directory, path.name, 4096)
            except FileNotFoundError:
                return None
            try:
                fcntl.flock(directory, fcntl.LOCK_SH | fcntl.LOCK_NB)
            except BlockingIOError:
                return None
        return _notice(decode(data), self.key)

    def reply(self, notice: Notice, verdict: str):
        require(
            verdict in ("accepted", "rejected") and notice == self.request(),
            "target_changed",
        )
        _once(self.root, self.key, "reply", dict(**notice.fields(), verdict=verdict))

    def terminate(self, notice: Notice, *, reply_lost=False):
        """Signal only this live original handle, never a looked-up numeric PID."""
        require(self._fd is not None and notice == self.request(), "target_changed")
        expected = dict(**notice.fields(), verdict="accepted")
        actual = _document(self.root, self.key, "reply")
        require(actual == expected or (reply_lost and actual is None), "not_verifiable")
        require(self.process.poll() is None, "target_changed")
        _once(self.root, self.key, "signal", notice.fields())
        _terminate(self._fd)
        _once(self.root, self.key, "delivered", notice.fields())

    def exited(self):
        """Witness the real return code and absence of every managed child."""
        code = self.process.poll()
        require(code is not None and _group_gone(self.process.pid), "still_running")
        sent = _document(self.root, self.key, "signal")
        if code == 0:
            event = "completed"
        elif code == -signal.SIGTERM and sent is not None:
            require(
                _document(self.root, self.key, "delivered") == sent,
                "unconfirmed_signal",
            )
            event = "terminated"
        else:
            event = "failed"
        _once(
            self.root,
            self.key,
            "exit",
            dict(version=1, binding=self.key, event=event, code=code),
        )
        return event


@dataclass(frozen=True, slots=True)
class Observation:
    binding: str | None = None
    reply: str = "unknown"
    action: str = ""
    proof: str = ""


class LocalBackend:
    def __init__(self, settings):
        require(settings and settings.cancel_directory, "unsupported_backend")
        self.settings = settings
        self.root = Path(settings.cancel_directory)

    def check_offer(self, target, history):
        """An accepted job outside the controlled executor cannot be cancelled."""
        for item in history.executions:
            if state.Target.of(item) == target and item.job:
                require(not item.issue, item.issue)
                key = binding(self.settings, item, item.ticket, item.job, item.unit)
                require(
                    _document(self.root, key, "offer") == dict(version=1, binding=key),
                    "unsupported_backend",
                )

    def _evidence(self, op: Operation, receipt: Execution, task_id: str | None):
        require(not receipt.issue, receipt.issue)
        if receipt.event == "intent":
            return Observation()
        if receipt.event == "not_started":
            require(not task_id and not op.item, "job_conflict")
            return Observation(action="not_started", proof=receipt.proof)
        require(not task_id or receipt.job == task_id, "job_conflict")
        key = binding(self.settings, receipt, receipt.ticket, receipt.job, receipt.unit)
        require(not op.item or key == op.item, "target_changed")
        offer = _document(self.root, key, "offer")
        if offer is None and op.item is None:
            return Observation()
        require(offer == dict(version=1, binding=key), "invalid_binding")
        expected = Notice(op.id, key).fields()
        request = _document(self.root, key, "request")
        reply = _document(self.root, key, "reply")
        if request is not None:
            require(op.item == key and request == expected, "operation_conflict")
        verdict = "unknown"
        if reply is not None:
            verdict = reply.get("verdict")
            require(
                request == expected
                and verdict in ("accepted", "rejected")
                and reply == dict(**expected, verdict=verdict),
                "receipt_conflict",
            )
        if receipt.event not in TERMINAL:
            return Observation(key, verdict)
        exit_record = _document(self.root, key, "exit")
        require(
            exit_record is not None and _group_gone(int(receipt.job)), "still_running"
        )
        code = exit_record.get("code")
        require(
            type(code) is int
            and exit_record
            == dict(version=1, binding=key, event=receipt.event, code=code),
            "receipt_conflict",
        )
        require((code == 0) == (receipt.event == "completed"), "receipt_conflict")
        if receipt.event == "terminated":
            require(
                code == -signal.SIGTERM
                and verdict != "rejected"
                and request == expected
                and _document(self.root, key, "signal") == expected
                and _document(self.root, key, "delivered") == expected,
                "receipt_conflict",
            )
        return Observation(key, verdict, TERMINAL[receipt.event], receipt.proof)

    def observe(self, op: Operation, history: History, task_id: str | None):
        require(not history.issue, history.issue)
        require(
            history.hashes
            and history.revision
            and 0 <= now_ns() - history.observed_ns <= MAX_AGE_NS,
            "stale",
        )
        matches = [
            x for x in history.executions if state.Target.of(x) == state.Target.of(op)
        ]
        if not matches:
            return Observation()
        require(len(matches) == 1, "attempt_conflict")
        return self._evidence(op, matches[0], task_id)

    def _post(self, op):
        require(
            op.phase == "unknown" and op.item and re.fullmatch("[0-9a-f]{64}", op.item),
            "not_verifiable",
        )
        _once(self.root, op.item, "request", Notice(op.id, op.item).fields())

    async def send(self, ledger, op, history, *, task_id, authority, current):
        """Recheck the target and authority after both durable intent barriers."""
        require(
            ledger.record.operations.get(op.id) == op and not ledger.issue,
            "operation_conflict",
        )
        observation = await asyncio.to_thread(self.observe, op, history, task_id)
        require(observation.binding and not observation.action, "not_verifiable")
        await authority.refresh()
        require(authority.owner == op.owner and current(), "target_changed")
        sent = state.claim(op, ledger.session, observation.binding)
        await ledger.persist(sent, history=history)
        latest = await asyncio.to_thread(
            read_history, self.settings, require_fence=False, settled=ledger.settled()
        )
        require(
            latest.includes(history.through, history.hashes[-1]), "history_rollback"
        )
        checked = await asyncio.to_thread(self.observe, sent, latest, task_id)
        require(checked == observation, "target_changed")
        await authority.refresh()
        require(not await asyncio.to_thread(ledger.verify), "record_changed")
        authority.check()
        require(
            current()
            and ledger.record.operations.get(op.id) == sent
            and 0 <= now_ns() - history.observed_ns <= MAX_AGE_NS,
            "target_changed",
        )
        await asyncio.to_thread(self._post, sent)
        return sent
