"""Checkpoint snapshot writing and restoring for the Takler server.

The :class:`CheckpointManager` owns the Checkpoint_File: configuration,
ordered publication, periodic writes, and startup recovery. A running server
pins a state version before background validation and writing; standalone
managers retain the original live capture path for compatibility.

It deliberately depends only on ``takler.core`` and
:mod:`takler.server.connect_config`, never on ``Scheduler`` or the gRPC
``GrpcTransport``, so snapshot behaviour can be tested without standing up a
server.

This module holds the configuration layer (constants, path and interval
resolution), the snapshot write path (payload building plus the atomic
temporary-file dance), the periodic snapshot task and the startup restore with
its Checkpoint_File -> Checkpoint_Backup_File recovery chain.

Requirements: 5.x, 6.x, 7.2, 7.3, 7.4, 7.5, 7.6, 12.5.
"""

from __future__ import annotations

import asyncio
from concurrent.futures import ProcessPoolExecutor
from concurrent.futures.process import BrokenProcessPool
from dataclasses import dataclass, replace
import errno
from hashlib import file_digest, sha256
import multiprocessing
import os
import re
import shutil
import stat
import threading
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Callable, Dict, Iterator, List, Optional, Tuple, Union
from uuid import uuid4

import takler
from takler.core.bunch import Bunch, ServerState
from takler.core.node import Node
from takler.core.state import HaltCause, NodeStatus
from takler.core.task_node import Task
from takler.serialization import checkpoint_trace as measurement
from takler.serialization.checkpoint_trace import CheckpointTrace, mark
from takler.serialization.checkpoint import (
    FORMAT_VERSION,
    capture_checkpoint,
    restore_checkpoint,
)
from takler.serialization.version import (
    CheckpointTransfer,
    CheckpointValidation,
    StateVersion,
    VersionUnavailable,
)
from takler.schema.definition import DefinitionError, _decode_json
from takler.logging import get_logger
from takler.server.connect_config import AuthMode, ConnectConfig, resolve_auth_mode
from takler.server.recovery.evidence import History, read_history
from takler.server.recovery.reconcile import Manifest, Reconciliation
from takler.server.recovery.ledger import Ledger
from takler.server.recovery.control import RecoveryControl
from takler.server.recovery.execution import Cancellations

__all__ = [
    "CHECKPOINT_FORMAT_VERSION",
    "EARLIEST_SUPPORTED_FORMAT_VERSION",
    "DEFAULT_CHECKPOINT_INTERVAL",
    "MIN_CHECKPOINT_INTERVAL",
    "DEFAULT_CHECKPOINT_FILE",
    "BACKUP_SUFFIX",
    "TEMP_SUFFIX",
    "CHECKPOINT_FILE_MODE",
    "JOB_PASSWORDS_KEY",
    "UNKNOWN_VERSION",
    "CheckpointManager",
    "CheckpointTrace",
    "RecoverySource",
    "CheckpointRestoreError",
]

logger = get_logger("server.checkpoint")


@dataclass(frozen=True, slots=True)
class RecoverySource:
    """Private startup identity. A later rotation never changes this selection."""

    session: str
    source: str
    reason: str
    sha256: str
    saved_at: str


class CheckpointRestoreError(RuntimeError):
    """A checkpoint is required, but no acceptable candidate exists."""


class CheckpointResourceError(RuntimeError):
    """A fixed snapshot exceeds the bounded background work budget."""


MAX_BACKGROUND_WRITES = 3  # one worker and at most two waiting versions
MAX_BACKGROUND_BYTES = 1536 * 1024 * 1024
MAX_CHECKPOINT_OUTPUT_BYTES = 768 * 1024 * 1024
MAX_BACKGROUND_SECONDS = 120


def _watch_checkpoint_owner() -> None:
    """Stop a spawned encoder even if a crashed server cannot close its pool."""
    owner = multiprocessing.parent_process()
    if owner is None:
        raise RuntimeError("checkpoint worker requires a parent process")

    def wait_for_exit() -> None:
        # An idle pool worker holds both ends of its queue. The parent's
        # sentinel still closes on SIGKILL. Only the parent can publish.
        owner.join()
        os._exit(1)

    threading.Thread(target=wait_for_exit, daemon=True).start()


@dataclass(frozen=True, slots=True)
class _Destination:
    path: Path
    identity: os.stat_result
    limit: int
    validation: CheckpointValidation = CheckpointValidation.PYTHON


def _prepare_fixed_version(
    version: StateVersion,
    saved_at: str,
    target: _Destination,
    registry=None,
) -> None:
    """Write only to the empty inode reserved by the publishing process."""
    mark("prepare")
    fd = os.open(
        target.path,
        os.O_WRONLY | getattr(os, "O_NOFOLLOW", 0) | getattr(os, "O_NONBLOCK", 0),
    )
    with os.fdopen(fd, "wb") as stream:
        meta = os.fstat(fd)
        if (
            not os.path.samestat(meta, target.identity)
            or meta.st_size
            or meta.st_nlink != 1
        ):
            raise OSError("checkpoint temporary file changed")
        written = 0

        def bounded_write(chunk: str) -> None:
            nonlocal written
            encoded = chunk.encode("utf-8")
            written += len(encoded)
            if written > target.limit:
                raise CheckpointResourceError("checkpoint output limit")
            if stream.write(encoded) != len(encoded):
                raise OSError("short checkpoint write")

        mark("stream")
        version.checkpoint_stream(
            bounded_write,
            saved_at=saved_at,
            registry=registry,
            validation=target.validation,
        )
        mark("flush", output_bytes=written)
        stream.flush()
        mark("file_sync")
        os.fsync(stream.fileno())
        mark("file_synced")
    mark("prepared")


def _terminate_pool(pool: ProcessPoolExecutor) -> None:
    if hasattr(pool, "terminate_workers"):
        pool.terminate_workers()
    else:
        # Python 3.11–3.13 have no public pool termination method. The pool
        # has one dedicated child and no other submissions in this slot.
        for process in tuple(pool._processes.values()):
            if process.is_alive():
                process.terminate()
        pool.shutdown(wait=True, cancel_futures=True)


def _prepare_observed(bundle, saved_at, path):
    # Return a bounded set of points on the existing result channel. A dead
    # worker yields no fabricated timing for its incomplete preparation.
    worker, version = bundle
    with measurement.recording(worker):
        try:
            _prepare_fixed_version(version, saved_at, path)
        except Exception as exc:
            mark("prepare_failed")
            return worker.trace.events, exc
    return worker.trace.events, None


def _snapshot_path_present(path: Path) -> bool:
    """Treat broken links and inaccessible paths as recovery candidates."""
    try:
        path.lstat()
    except FileNotFoundError:
        return False
    except OSError:
        return True
    return True


#: Format version stamped into every snapshot this implementation writes
#: (requirement 6.14).
CHECKPOINT_FORMAT_VERSION: int = FORMAT_VERSION

#: Oldest readable version; currently only the exact current integer version
#: is accepted. Missing versions are rejected (R0, no historical compatibility).
EARLIEST_SUPPORTED_FORMAT_VERSION: int = FORMAT_VERSION

#: Snapshot period used when nothing is configured, in seconds
#: (requirement 7.2). Also the fallback for a rejected period
#: (requirement 7.6).
DEFAULT_CHECKPOINT_INTERVAL: float = 120.0

#: Smallest accepted snapshot period, in seconds (requirement 7.6). Shorter
#: periods would spend more time serializing the bunch than running flows.
MIN_CHECKPOINT_INTERVAL: float = 10.0

#: Checkpoint_File name used when no path is configured, relative to the
#: current working directory (requirement 7.3).
DEFAULT_CHECKPOINT_FILE: str = "takler.check"

#: Suffix appended to the Checkpoint_File path to derive the
#: Checkpoint_Backup_File path (requirement 7.4).
BACKUP_SUFFIX: str = ".b"

#: Suffix template of the temporary files a snapshot is written through. The pid
#: keeps two server processes that share a Checkpoint_File path from writing
#: into the same temporary file, and keeps a stale temporary file recognizable.
TEMP_SUFFIX: str = ".tmp"

#: Permissions of the Checkpoint_File, the Checkpoint_Backup_File and the
#: temporary files they are written through: owner read/write only
#: (requirement 12.5). A snapshot carries the Job_Passwords of every in-flight
#: job, so it must not be readable by other users on a shared login node.
CHECKPOINT_FILE_MODE: int = 0o600

#: Key inside ``secrets`` for path-keyed, attempt-bound in-flight passwords.
JOB_PASSWORDS_KEY: str = "job_passwords"

#: The only node statuses whose Job_Password is worth persisting
#: (requirements 5.2, 5.3). A non-empty password is equivalent to
#: ``try_no > 0``, so persisting every non-empty one would also carry the
#: passwords of complete and aborted tasks -- passwords that can never be
#: accepted, since a Child_Command against a task in those statuses hits
#: Zombie_Condition ``Z2`` whether or not it matches. Narrowing the scope keeps
#: the payload small and the number of live secrets on disk down.
_PERSISTED_STATUSES: Tuple[NodeStatus, ...] = (NodeStatus.submitted, NodeStatus.active)

#: ``takler_version`` value used when the running package exposes no version,
#: which happens when takler is imported from a source tree without being
#: installed. The field is diagnostic only, so a placeholder is better than
#: failing the snapshot.
UNKNOWN_VERSION: str = "unknown"


def _is_blank(value: Optional[str]) -> bool:
    """Return ``True`` when a configured path counts as "not provided".

    Empty and whitespace-only strings are treated as absent, so a
    ``connect.yaml`` holding ``file: ""`` falls through to the next precedence
    source instead of resolving to a nameless path. This mirrors the same
    helper in :mod:`takler.server.connect_config`.
    """
    return value is None or value.strip() == ""


def _takler_version() -> str:
    """Return the running takler version for the snapshot's diagnostic field.

    ``takler/__init__.py`` derives ``__version__`` from the installed package
    metadata and leaves the attribute unset when the package is not installed,
    so the attribute is read defensively rather than imported directly.
    """
    version = getattr(takler, "__version__", None)
    if version is None:
        return UNKNOWN_VERSION
    return str(version)


def _count_nodes(node: Node) -> int:
    """Return the number of nodes in the tree rooted at ``node``.

    The root counts as one node, so a flow holding a single task counts as two.
    Used for the "restored N flows / M nodes" INFO of requirement 6.10, where the
    point is to give the operator a number they can compare against what they
    expect to be loaded, not to match any particular definition of "node".
    """
    return 1 + sum(_count_nodes(child) for child in node.children)


def _resolve_interval(
    explicit: Optional[float] = None,
    connect_config: Optional[ConnectConfig] = None,
) -> float:
    """Resolve the effective snapshot period in seconds.

    Applies the per-source precedence ``explicit argument > Connect_Config
    file > built-in default`` (requirements 7.2, 7.5): a missing explicit
    argument (``None``) lets the configuration file value take effect, and a
    missing file value falls back to :data:`DEFAULT_CHECKPOINT_INTERVAL`.

    Whichever source wins is then validated: a value that is not positive, or
    positive but below :data:`MIN_CHECKPOINT_INTERVAL`, is rejected with a
    single WARNING naming the offending value and replaced by
    :data:`DEFAULT_CHECKPOINT_INTERVAL` (requirement 7.6). Validation happens
    once on the winning value only, so a rejected file value cannot produce a
    warning when an explicit argument overrides it anyway.

    This function is pure apart from the WARNING it may log, which keeps it
    directly unit testable without constructing a manager.

    Args:
        explicit: Period passed as a constructor argument, in seconds.
            ``None`` means "not provided".
        connect_config: Loaded configuration file, or ``None`` when the server
            runs without one. Only ``checkpoint.interval`` is consulted.

    Returns:
        The snapshot period in seconds, always positive and never below
        :data:`MIN_CHECKPOINT_INTERVAL`.
    """
    value = explicit
    if value is None and connect_config is not None:
        value = connect_config.checkpoint.interval

    if value is None:
        return DEFAULT_CHECKPOINT_INTERVAL

    # ``not (value > 0)`` rather than ``value <= 0`` so that a NaN period is
    # rejected as well instead of slipping through every comparison.
    if not (value > 0) or value < MIN_CHECKPOINT_INTERVAL:
        logger.warning(
            f"invalid checkpoint interval {value!r}; it must be at least "
            f"{MIN_CHECKPOINT_INTERVAL:g} seconds, "
            f"falling back to {DEFAULT_CHECKPOINT_INTERVAL:g} seconds."
        )
        return DEFAULT_CHECKPOINT_INTERVAL

    return float(value)


def _resolve_path(
    explicit: Optional[Union[str, Path]] = None,
    connect_config: Optional[ConnectConfig] = None,
) -> Path:
    """Resolve the effective Checkpoint_File path.

    Applies the same precedence as :func:`_resolve_interval` -- explicit
    argument > ``checkpoint.file`` in the Connect_Config file > built-in
    default (requirements 7.3, 7.5). The default
    :data:`DEFAULT_CHECKPOINT_FILE` is returned as a relative path, so it
    resolves against the current working directory at write time.

    The path is not made absolute: keeping it exactly as configured makes the
    Checkpoint_Backup_File path a literal ``+ ".b"`` of it and keeps log
    messages recognizable against what the operator wrote down.

    Args:
        explicit: Path passed as a constructor argument. ``None`` means "not
            provided".
        connect_config: Loaded configuration file, or ``None``. Only
            ``checkpoint.file`` is consulted; a blank value counts as absent.

    Returns:
        The Checkpoint_File path.
    """
    if explicit is not None and not (isinstance(explicit, str) and _is_blank(explicit)):
        return Path(explicit)

    if connect_config is not None:
        configured = connect_config.checkpoint.file
        if not _is_blank(configured):
            return Path(configured)

    return Path(DEFAULT_CHECKPOINT_FILE)


class CheckpointManager:
    """Owns the Checkpoint_File of one server process.

    The manager retains the live :class:`~takler.core.bunch.Bunch` for restore
    and service outcomes. Production writes pin the scheduler's immutable
    version root; the Bunch itself is never sent to a background worker.

    Attributes:
        bunch: The live bunch that snapshots are built from and restored into.
        interval: The resolved snapshot period in seconds.
    """

    def __init__(
        self,
        bunch: Bunch,
        checkpoint_file: Optional[Union[str, Path]] = None,
        interval: Optional[float] = None,
        connect_config: Optional[ConnectConfig] = None,
        auth_mode: Optional[Union[str, AuthMode]] = None,
        *,
        expect_recovery: Optional[bool] = None,
        expected_sha256: Optional[str] = None,
        trace: CheckpointTrace | None = None,
        validation: str = "python",
    ):
        """Resolve the snapshot configuration for ``bunch``.

        Configuration is resolved once, here, so that every later snapshot and
        every log message refers to the same path and period. Both resolvers
        follow the precedence ``explicit argument > connect_config > built-in
        default`` (requirement 7.5).

        The Auth_Mode is resolved the same way, through
        :func:`~takler.server.connect_config.resolve_auth_mode`, because the
        restore self-check of requirement 5.9 only applies when authentication
        is enabled. Resolving it here rather than reading it off a server object
        keeps this module's dependency on ``takler.server`` limited to
        :mod:`takler.server.connect_config`, so the self-check stays testable
        without standing up a server.

        Args:
            bunch: The bunch to snapshot and to restore into.
            checkpoint_file: Explicit Checkpoint_File path, highest precedence.
            interval: Explicit snapshot period in seconds, highest precedence.
            connect_config: Loaded ``connect.yaml``, consulted when an explicit
                argument is not provided.
            expect_recovery: Require a valid file even on an empty mount.
            expected_sha256: Exact file identity supplied by the operator.
            trace: Optional bounded host-clock measurements for this manager.
            validation: Use full Python validation or request within-snapshot
                reuse for builtin-only scheduler versions. Standalone captures
                always use the full document codec.
            auth_mode: Explicit Auth_Mode, highest precedence. ``None`` lets
                ``TAKLER_AUTH_MODE``, then ``connect_config``, then the
                built-in default decide.
        """
        self.trace = trace
        self.validation = CheckpointValidation(validation)
        self.bunch: Bunch = bunch
        self._checkpoint_file: Path = _resolve_path(checkpoint_file, connect_config)
        self.interval: float = _resolve_interval(interval, connect_config)
        if connect_config is not None:
            if expect_recovery is None:
                expect_recovery = connect_config.checkpoint.expect_recovery
            if expected_sha256 is None:
                expected_sha256 = connect_config.checkpoint.expected_sha256
        if expect_recovery is not None and type(expect_recovery) is not bool:
            raise ValueError("expect_recovery must be a boolean")
        if expected_sha256 is not None and (
            not isinstance(expected_sha256, str)
            or not re.fullmatch("[a-f0-9]{64}", expected_sha256)
        ):
            raise ValueError("expected_sha256 must be a lowercase SHA-256 digest")
        self.expected_sha256 = expected_sha256
        self.expect_recovery = bool(expect_recovery or expected_sha256)
        self.recovery_source: RecoverySource | None = None
        self.recovery_config = connect_config.recovery if connect_config else None
        self.reconciliation: Reconciliation | None = None
        self._receipt_read: asyncio.Task | None = None
        self.instance = str(uuid4())
        self._permit: int | None = None
        self.ledger: Ledger | None = None
        self.recovery = RecoveryControl(self)
        self.cancellations = Cancellations(self)
        self._auth_mode: AuthMode = resolve_auth_mode(
            auth_mode, connect_config=connect_config
        )
        self.last_checkpoint_at: Optional[str] = None
        self.restore_summary: Optional[dict] = None
        self.checkpoint_failure_reason: Optional[str] = None
        self._captured_at: Optional[str] = None
        self._capture_lock = threading.Lock()
        self._publish_lock = threading.Lock()
        self._temporary_fds: dict[Path, int] = {}
        self._next_sequence = 0
        self._last_attempted_sequence = 0
        self._last_attempt_succeeded = False
        self._can_link_backup = False
        self._preserve_recovered_backup = False
        self._last_outcome_sequence = 0
        self._last_success_sequence = 0
        self._write_error_kind: Optional[str] = None
        self._newer_failed_sequence = 0
        self._background_pool: ProcessPoolExecutor | None = None
        self._background_slots: asyncio.Semaphore | None = None
        self._background_writes: set[asyncio.Task] = set()
        self._background_reserved = 0
        self._stopping = False

        # Set once the periodic snapshot task is running, and cancelled on
        # stop; ``None`` means "no periodic task in flight".
        self._snapshot_task: Optional[asyncio.Task] = None

        # The snapshot write the periodic task is currently awaiting, kept so
        # that ``stop`` can drain it instead of racing it.
        self._write_task: Optional[asyncio.Future] = None

    # Paths -----------------------------------------------

    @property
    def checkpoint_file(self) -> Path:
        """The Checkpoint_File path (requirements 7.3, 7.5)."""
        return self._checkpoint_file

    @property
    def operations_file(self) -> Path:
        """Private operation records are separate from the v3 document."""
        return Path(f"{self._checkpoint_file}.ops")

    @property
    def backup_file(self) -> Path:
        """Return the Checkpoint_Backup_File path (Checkpoint_File plus ``.b``).

        Derived rather than configured, so the pair can never drift apart
        (requirement 7.4).
        """
        return Path(f"{self._checkpoint_file}{BACKUP_SUFFIX}")

    # Snapshot writing ------------------------------------

    def build_payload(self) -> str:
        """Build one standalone snapshot and serialize it to JSON.

        A server-linked manager uses the fixed version path instead. This
        compatibility path runs on its caller's thread and is only suitable
        for standalone/quiescent use.

        Format v3 stores one trusted definition, path-keyed runtime, and
        attempt-bound credentials in separate ``secrets``.

        Returns:
            The snapshot as a JSON string.

        Raises:
            Exception: Anything raised while serializing the bunch. Callers
                (:meth:`write_checkpoint`, :meth:`write_checkpoint_async`) turn
                that into an ERROR log and a ``False`` result.
        """
        document = capture_checkpoint(self.bunch)
        mark("encode_document")
        self._captured_at = document.saved_at
        return document.model_dump_json(exclude_unset=True)

    def _capture_for_write(self) -> tuple[int, Optional[str], str, Optional[Exception]]:
        """Order views at capture time, before any file I/O starts."""
        with self._capture_lock:
            self._next_sequence += 1
            sequence = self._next_sequence
            measurement.reserve(sequence)
            mark("capture")
            self._captured_at = None
            try:
                payload = self.build_payload()
            except Exception as exc:
                # A failed newer view must also supersede any older worker
                # that has not entered the publication lock yet.
                with self._publish_lock:
                    if sequence > self._last_attempted_sequence:
                        self._last_attempted_sequence = sequence
                        self._last_attempt_succeeded = False
                return sequence, None, "", exc
            saved_at = self._captured_at or datetime.now().astimezone().isoformat()
            mark("captured")
            return sequence, payload, saved_at, None

    def _pin_fixed_for_write(self) -> tuple[int, StateVersion | None, str]:
        """Reserve publication order and pin a complete root on the writer."""
        with self._capture_lock:
            self._next_sequence += 1
            sequence = self._next_sequence
        measurement.reserve(sequence)
        scheduler = self.query_scheduler
        try:
            mark("pin")
            version = scheduler.version_store.pin()
        except VersionUnavailable as exc:
            if str(exc) == "state_changing":
                mark("state_changing")
                return sequence, None, ""
            self._fixed_failure(sequence, exc)
            return sequence, None, ""
        except Exception as exc:
            self._fixed_failure(sequence, exc)
            return sequence, None, ""
        saved_at = datetime.now(timezone.utc).isoformat()
        if measurement.current():
            tree = getattr(self.bunch, "_native_tree", None)
            mark(
                "pinned",
                state_version=version.state_version,
                saved_at=saved_at,
                retained_bytes=version.retained_bytes,
                core_serial=getattr(tree, "serial", None),
                public_revision=getattr(
                    getattr(scheduler, "query_changes", None), "revision", None
                ),
            )
        return sequence, version, saved_at

    def _fixed_failure(self, sequence: int, exc: Exception) -> None:
        self._newer_failed_sequence = max(self._newer_failed_sequence, sequence)
        category = self._failure_category(exc)
        logger.error(
            f"failed to build checkpoint snapshot for "
            f"{self.checkpoint_file}: {category}"
        )
        self._record_outcome(sequence, False, False, "", category)

    @staticmethod
    def _failure_category(exc: Exception) -> str:
        """Expose a stable diagnosis without paths or raw exception text."""
        if isinstance(exc, CheckpointResourceError) or (
            isinstance(exc, VersionUnavailable)
            and str(exc) in {"version_memory_limit", "field_too_large"}
        ):
            return "resource exhausted"
        if isinstance(exc, OSError):
            if exc.errno in (errno.EACCES, errno.EPERM, errno.EROFS):
                return "permission denied"
            if exc.errno in (errno.ENOSPC, errno.EDQUOT):
                return "storage full"
            return "storage I/O error"
        return "snapshot validation error"

    def _record_outcome(
        self,
        sequence: int,
        success: bool,
        published: bool,
        saved_at: str,
        reason: Optional[str],
    ) -> None:
        """Apply only the newest resolved write to the live service state."""
        scheduler = getattr(self, "query_scheduler", None)
        before = (
            self.last_checkpoint_at,
            self.checkpoint_failure_reason,
            self.bunch.server_state,
        )
        if scheduler is not None:
            scheduler.query_revision += 1
        try:
            self._apply_outcome(sequence, success, published, saved_at, reason)
        finally:
            if scheduler is not None:
                if before != (
                    self.last_checkpoint_at,
                    self.checkpoint_failure_reason,
                    self.bunch.server_state,
                ):
                    scheduler.notify_query_change("/", "service")
                    # A background write may finish while a bulk command is
                    # yielding. Its enclosing transaction owns the flush.
                    if not scheduler.version_store.transaction_open():
                        scheduler.version_store.flush()
                scheduler.query_revision += 1
            mark(
                "outcome",
                success=success,
                published=published,
                last_success=self._last_success_sequence,
                last_outcome=self._last_outcome_sequence,
            )

    def _apply_outcome(
        self,
        sequence: int,
        success: bool,
        published: bool,
        saved_at: str,
        reason: Optional[str],
    ) -> None:
        if success and published and sequence > self._last_success_sequence:
            self.last_checkpoint_at = saved_at
            self._last_success_sequence = sequence
        if sequence < self._last_outcome_sequence:
            return
        if not published and success:
            return  # A newer view is already on disk and will report its result.
        self._last_outcome_sequence = sequence
        causes = list(self.bunch.server_state.halt_causes)
        if success:
            self.checkpoint_failure_reason = None
            causes = [
                cause for cause in causes if cause is not HaltCause.checkpoint_failure
            ]
        else:
            self.checkpoint_failure_reason = reason or "storage I/O error"
            if HaltCause.checkpoint_failure not in causes:
                causes.append(HaltCause.checkpoint_failure)
        if causes != self.bunch.server_state.halt_causes:
            self.bunch.server_state = ServerState.from_causes(causes)

    def _publish_captured(
        self, sequence: int, payload: str
    ) -> tuple[bool, bool, Optional[str]]:
        """Serialize disk publication and discard a view older than disk."""
        mark("publish_wait")
        with self._publish_lock:
            mark("publish_locked")
            if (
                sequence <= self._newer_failed_sequence
                and self._newer_failed_sequence > self._last_attempted_sequence
            ):
                return False, False, None
            if sequence <= self._last_attempted_sequence:
                return self._last_attempt_succeeded, False, None
            self._last_attempted_sequence = sequence
            self._write_error_kind = None
            try:
                success = self._write_payload(payload)
            except Exception as exc:
                logger.error(
                    f"failed to write checkpoint to {self.checkpoint_file}: "
                    f"{self._failure_category(exc)}"
                )
                self._write_error_kind = self._failure_category(exc)
                success = False
            self._last_attempt_succeeded = success
            return success, success, self._write_error_kind

    def _prepared_path(self, sequence: int) -> Path:
        return Path(
            f"{self.checkpoint_file}{TEMP_SUFFIX}.{os.getpid()}."
            f"{sequence}.{uuid4().hex}"
        )

    def _publish_prepared(
        self, sequence: int, prepared: Path
    ) -> tuple[bool, bool, Optional[str]]:
        """Rotate a validated, fsynced temp file under publication order."""
        backup_temp = self._temp_path(self.backup_file)
        mark("publish_wait")
        with self._publish_lock:
            mark("publish_locked")
            if (
                sequence <= self._newer_failed_sequence
                and self._newer_failed_sequence > self._last_attempted_sequence
            ):
                self._cleanup_temp_files(prepared)
                return False, False, None
            if sequence <= self._last_attempted_sequence:
                self._cleanup_temp_files(prepared)
                return self._last_attempt_succeeded, False, None
            self._last_attempted_sequence = sequence
            self._write_error_kind = None
            try:
                self._ensure_parent_directory()
                mark("backup")
                self._copy_to_backup_temp(backup_temp)
                mark("backup_replace")
                self._replace_backup(backup_temp)
                mark("primary_replace")
                self._replace_checkpoint(prepared)
                self._sync_directory()
                mark("published")
            except Exception as exc:
                self._write_error_kind = self._failure_category(exc)
                logger.error(
                    f"failed to write checkpoint to {self.checkpoint_file}: "
                    f"{self._write_error_kind}"
                )
                self._last_attempt_succeeded = False
                return False, False, self._write_error_kind
            finally:
                self._cleanup_temp_files(prepared, backup_temp)
            self._last_attempt_succeeded = True
            self._can_link_backup = True
            self._preserve_recovered_backup = False
            return True, True, None

    def _finish_async_write(
        self, task: asyncio.Task, sequence: int, saved_at: str
    ) -> None:
        """Apply the result on the loop even if the caller was cancelled."""
        try:
            success, published, reason = task.result()
        except asyncio.CancelledError:
            self._newer_failed_sequence = max(self._newer_failed_sequence, sequence)
            self._record_outcome(sequence, False, False, "", "storage I/O error")
        except Exception as exc:
            self._newer_failed_sequence = max(self._newer_failed_sequence, sequence)
            category = self._failure_category(exc)
            logger.error(f"checkpoint worker failed: {category}")
            self._record_outcome(sequence, False, False, "", category)
        else:
            self._record_outcome(sequence, success, published, saved_at, reason)

    async def _write_fixed_background(
        self,
        sequence: int,
        version: StateVersion,
        saved_at: str,
        witness: list[str] | None = None,
    ) -> tuple[bool, bool, Optional[str]]:
        """Validate and encode away from the loop, then publish in order."""
        assert self._background_slots is not None
        mark("queue")
        async with self._background_slots:
            mark("slot")
            prepared = self._prepared_path(sequence)
            try:
                registry = self.query_scheduler.version_store.registry
                destination = await asyncio.to_thread(
                    self._reserve_destination, prepared
                )
                if registry.builtin_only:
                    mark("process_pool", cold=self._background_pool is None)
                    if self._background_pool is None:
                        self._background_pool = ProcessPoolExecutor(
                            max_workers=1,
                            mp_context=multiprocessing.get_context("spawn"),
                            initializer=_watch_checkpoint_owner,
                        )
                    transfer = CheckpointTransfer(version)
                    observation = measurement.current()
                    if observation:
                        transfer = measurement.MeasuredTransfer(transfer, observation)
                    mark("process_submit")
                    try:
                        preparation = asyncio.get_running_loop().run_in_executor(
                            self._background_pool,
                            _prepare_observed
                            if observation
                            else _prepare_fixed_version,
                            transfer,
                            saved_at,
                            destination,
                        )
                        result = await asyncio.wait_for(
                            preparation, timeout=MAX_BACKGROUND_SECONDS
                        )
                        if observation:
                            mark("process_result")
                            events, failure = result
                            for event in events:
                                observation.trace.append(event)
                            if failure is not None:
                                raise failure
                    except TimeoutError:
                        pool = self._background_pool
                        self._background_pool = None
                        await asyncio.to_thread(_terminate_pool, pool)
                        raise CheckpointResourceError("checkpoint timeout") from None
                    except BrokenProcessPool:
                        pool = self._background_pool
                        self._background_pool = None
                        await asyncio.to_thread(
                            pool.shutdown, wait=True, cancel_futures=True
                        )
                        raise OSError("checkpoint worker exited") from None
                else:
                    # Trusted plugin codecs can be local classes and cannot be
                    # imported in a spawn worker. Keep the same fixed-root
                    # semantics, with a single bounded thread worker.
                    mark("thread_submit")
                    started = time.monotonic()
                    await asyncio.to_thread(
                        _prepare_fixed_version,
                        version,
                        saved_at,
                        destination,
                        registry,
                    )
                    # A running extension cannot be killed safely. Keep its
                    # reservation until it returns, then discard a late result.
                    if time.monotonic() - started > MAX_BACKGROUND_SECONDS:
                        raise CheckpointResourceError("checkpoint timeout")
                mark("ready_to_publish")
                if witness is not None:
                    return await asyncio.to_thread(
                        self._publish_verified, sequence, prepared, witness
                    )
                return await asyncio.to_thread(
                    self._publish_prepared, sequence, prepared
                )
            except Exception as exc:
                self._cleanup_temp_files(prepared)
                self._newer_failed_sequence = max(self._newer_failed_sequence, sequence)
                category = self._failure_category(exc)
                logger.error(f"checkpoint worker failed: {category}")
                return False, False, category

    def _publish_verified(self, sequence: int, prepared: Path, witness: list[str]):
        # Bind the receipt to the *published* inode. A skipped write has no
        # witness even if a different, newer version was saved successfully.
        with prepared.open("rb") as stream:
            checksum = file_digest(stream, "sha256").hexdigest()
            result = self._publish_prepared(sequence, prepared)
            if result[0] and result[1]:
                if not os.path.samestat(
                    self.checkpoint_file.lstat(), os.fstat(stream.fileno())
                ):
                    return False, False, "storage I/O error"
                witness.append(checksum)
            return result

    @measurement.observed("reconcile")
    async def publish_reconciled(self) -> str:
        """Return the SHA-256 of this durable write or no decision witness."""
        witness = []
        if await self._write_fixed_async(witness) and witness:
            return witness[0]
        return ""

    async def _write_fixed_async(self, witness: list[str] | None = None) -> bool:
        if self._stopping:
            return False
        sequence, version, saved_at = self._pin_fixed_for_write()
        if version is None:
            return False
        reservation = (version.retained_bytes * 5 + 1) // 2
        if (
            len(self._background_writes) >= MAX_BACKGROUND_WRITES
            or self._background_reserved + reservation > MAX_BACKGROUND_BYTES
        ):
            self._fixed_failure(sequence, CheckpointResourceError())
            return False
        self._background_reserved += reservation
        mark(
            "admitted",
            reserved_bytes=reservation,
            total_reserved_bytes=self._background_reserved,
        )
        if self._background_slots is None:
            self._background_slots = asyncio.Semaphore(1)
        args = (sequence, version, saved_at)
        if witness is not None:
            args += (witness,)
        worker = asyncio.create_task(self._write_fixed_background(*args))
        self._background_writes.add(worker)

        def finish(task):
            self._background_writes.discard(task)
            self._background_reserved -= reservation
            self._finish_async_write(task, sequence, saved_at)

        worker.add_done_callback(finish)
        measurement.sample_loop(worker)
        try:
            success, _, _ = await asyncio.shield(worker)
        except asyncio.CancelledError:
            raise
        except Exception:
            return False  # the completion callback records the worker fault
        return success

    def _collect_job_passwords(self) -> Dict[str, str]:
        """Collect the Job_Passwords of the in-flight tasks, keyed by node path.

        Only tasks whose password is non-empty *and* whose status is submitted
        or active are collected (requirements 5.2, 5.3); see
        :data:`_PERSISTED_STATUSES` for why the other statuses are dropped
        rather than carried along.

        The path of each node is built by passing the already joined parent
        prefix down the recursion, and ``node.node_path`` is deliberately **not
        used** (requirement 5.11): it is a property that walks up the parent
        chain and rebuilds the string on every evaluation, which measured 13~16x
        slower over a whole tree. That matters here more than on the restore
        side, because this runs on the event loop thread on every snapshot
        period, where it is 13.8ms rather than 182.5ms of blocking at 50k tasks.

        Returns:
            A ``{node path: Job_Password}`` mapping, empty when nothing is in
            flight. Node paths are absolute and formatted like
            :attr:`Node.node_path`, e.g. ``/flow1/family1/task1``.
        """
        result: Dict[str, str] = {}

        def walk(node: Node, prefix: str) -> None:
            path = f"{prefix}/{node.name}"
            if (
                isinstance(node, Task)
                and node.job_password
                and node.state.node_status in _PERSISTED_STATUSES
            ):
                result[path] = node.job_password
            for child in node.children:
                walk(child, path)

        for flow in self.bunch.flows.values():
            walk(flow, "")

        return result

    @measurement.observed("sync")
    def write_checkpoint(self) -> bool:
        """Write one snapshot synchronously.

        Used by the shutdown path and by tests, where there is no benefit in
        moving the IO off the calling thread. Never raises: a failure is an
        ERROR log plus a ``False`` result, because a server that cannot write
        its snapshot must keep running (requirement 5.8).

        Returns:
            ``True`` when the Checkpoint_File now holds the new snapshot.
        """
        if getattr(self, "query_scheduler", None) is not None:
            sequence, version, saved_at = self._pin_fixed_for_write()
            if version is None:
                return False
            prepared = self._prepared_path(sequence)
            try:
                mark("inline")
                _prepare_fixed_version(
                    version,
                    saved_at,
                    self._reserve_destination(prepared),
                    self.query_scheduler.version_store.registry,
                )
            except Exception as exc:
                self._cleanup_temp_files(prepared)
                self._fixed_failure(sequence, exc)
                return False
            success, published, reason = self._publish_prepared(sequence, prepared)
            self._record_outcome(sequence, success, published, saved_at, reason)
            return success
        sequence, payload, saved_at, error = self._capture_for_write()
        if error is not None:
            logger.error(
                f"failed to build checkpoint snapshot for "
                f"{self.checkpoint_file}: {self._failure_category(error)}"
            )
            self._record_outcome(
                sequence, False, False, "", self._failure_category(error)
            )
            return False
        assert payload is not None
        success, published, reason = self._publish_captured(sequence, payload)
        self._record_outcome(sequence, success, published, saved_at, reason)
        return success

    @measurement.observed("async")
    async def write_checkpoint_async(self) -> bool:
        """Write a fixed state version with background validation and encoding.

        A server with a scheduler pins on the loop, then sends only immutable
        records to a spawned process. Standalone manager use retains the old
        capture path for callers that have no version store.

        Returns:
            ``True`` when the Checkpoint_File now holds the new snapshot.
        """
        if self._stopping:
            return False
        if getattr(self, "query_scheduler", None) is not None:
            return await self._write_fixed_async()
        sequence, payload, saved_at, error = self._capture_for_write()
        if error is not None:
            logger.error(
                f"failed to build checkpoint snapshot for "
                f"{self.checkpoint_file}: {self._failure_category(error)}"
            )
            self._record_outcome(
                sequence, False, False, "", self._failure_category(error)
            )
            return False
        assert payload is not None
        worker = asyncio.create_task(
            asyncio.to_thread(self._publish_captured, sequence, payload)
        )
        self._background_writes.add(worker)
        worker.add_done_callback(self._background_writes.discard)
        worker.add_done_callback(
            lambda task: self._finish_async_write(task, sequence, saved_at)
        )
        measurement.sample_loop(worker)
        try:
            success, _, _ = await asyncio.shield(worker)
        except asyncio.CancelledError:
            raise
        except Exception:
            return False  # _finish_async_write reports and pauses the service.
        return success

    # Snapshot writing: file operations -------------------

    def _temp_path(self, path: Path) -> Path:
        """Return the temporary file a write to ``path`` goes through.

        The temporary file is a sibling of its target so that the final
        :func:`os.replace` stays within one file system, which is what makes it
        atomic (requirement 5.2).
        """
        return Path(f"{path}{TEMP_SUFFIX}.{os.getpid()}")

    def _ensure_parent_directory(self) -> None:
        """Create the Checkpoint_File's parent directory when it is missing.

        Requirement 7.7 only asks for this before the first snapshot, but the
        check is a single ``stat`` per write and re-checking survives the
        directory being removed while the server runs, so it is not cached.
        """
        parent = self.checkpoint_file.parent
        if not parent.exists():
            parent.mkdir(parents=True, exist_ok=True)

    def _create_temp(self, path: Path) -> int:
        """Keep the creating descriptor until publication or cleanup."""
        fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, CHECKPOINT_FILE_MODE)
        self._temporary_fds[path] = fd
        os.fchmod(fd, CHECKPOINT_FILE_MODE)
        return fd

    def _reserve_destination(self, path: Path) -> _Destination:
        self._ensure_parent_directory()
        return _Destination(
            path,
            os.fstat(self._create_temp(path)),
            MAX_CHECKPOINT_OUTPUT_BYTES,
            self.validation,
        )

    def _open_restricted(self, path: Path, mode: str, encoding: Optional[str] = None):
        return os.fdopen(
            self._create_temp(path), mode, encoding=encoding, closefd=False
        )

    def _require_owned(self, path: Path) -> None:
        # Preparation of a later sequence can fail while this writer is
        # copying a large backup. Recheck eligibility at each rename.
        if self._last_attempted_sequence < self._newer_failed_sequence:
            raise OSError("checkpoint publication superseded")
        fd = self._temporary_fds.get(path)
        if fd is None or not os.path.samestat(path.lstat(), os.fstat(fd)):
            raise OSError("checkpoint temporary file changed")

    def _sync_directory(self) -> None:
        mark("directory_sync")
        fd = os.open(
            self.checkpoint_file.parent, os.O_RDONLY | getattr(os, "O_DIRECTORY", 0)
        )
        try:
            os.fsync(fd)
        finally:
            os.close(fd)

    def _write_temp_file(self, path: Path, payload: str) -> None:
        """Write ``payload`` to ``path`` and force it out to the device.

        ``flush`` + :func:`os.fsync` before the file is renamed into place is
        what makes requirement 5.2 hold across a machine crash rather than only
        across a process kill: without it the rename could reach the disk ahead
        of the file contents.

        The file is created owner-read-write only, so the snapshot is never
        readable by anyone else, not even between its creation and the rename
        (requirement 12.5).
        """
        if len(payload.encode("utf-8")) > MAX_CHECKPOINT_OUTPUT_BYTES:
            raise CheckpointResourceError("checkpoint output limit")
        with self._open_restricted(path, "w", encoding="utf-8") as f:
            if f.write(payload) != len(payload):
                raise OSError("short checkpoint write")
            f.flush()
            if measurement.current():
                mark("file_sync", output_bytes=f.tell())
            os.fsync(f.fileno())
            mark("file_synced")

    def _copy_to_backup_temp(self, backup_temp: Path) -> None:
        """Copy the current Checkpoint_File aside as the next backup.

        Preserve the live file until the new one is ready (requirement 5.3):
        renaming it first would leave a window with no Checkpoint_File.
        Nothing to do on the very first snapshot, when no Checkpoint_File
        exists yet.

        Only the bytes are copied, not the source file's mode: the destination
        is created owner-read-write only so that a Checkpoint_Backup_File
        rotated out of a pre-M2 snapshot with wider permissions still ends up at
        0600 (requirement 12.5).
        """
        # After fallback the rejected primary must never replace the one
        # known-good file, even if installing the new primary fails or is
        # interrupted. Resume normal rotation after a successful publication.
        if self._preserve_recovered_backup or not self.checkpoint_file.exists():
            return

        if self._can_link_backup:
            try:
                source = self.checkpoint_file.lstat()
                if (
                    stat.S_ISREG(source.st_mode)
                    and stat.S_IMODE(source.st_mode) == CHECKPOINT_FILE_MODE
                    and source.st_nlink == 1
                ):
                    # The old primary was fsynced by this process and is never
                    # modified in place. The link becomes the previous version
                    # after the new primary is atomically installed.
                    fd = os.open(
                        self.checkpoint_file, os.O_RDONLY | getattr(os, "O_NOFOLLOW", 0)
                    )
                    try:
                        os.link(
                            self.checkpoint_file, backup_temp, follow_symlinks=False
                        )
                    except BaseException:
                        os.close(fd)
                        raise
                    self._temporary_fds[backup_temp] = fd
                    mark("backup_linked")
                    return
            except (OSError, NotImplementedError):
                # Filesystems without hard links retain the copy path.
                pass

        with open(self.checkpoint_file, "rb") as source:
            with self._open_restricted(backup_temp, "wb") as target:
                shutil.copyfileobj(source, target)
                target.flush()
                mark("backup_file_sync")
                os.fsync(target.fileno())

    def _replace_backup(self, backup_temp: Path) -> None:
        """Move the copied snapshot onto the Checkpoint_Backup_File path."""
        if not self._preserve_recovered_backup and backup_temp in self._temporary_fds:
            self._require_owned(backup_temp)
            os.replace(backup_temp, self.backup_file)

    def _replace_checkpoint(self, main_temp: Path) -> None:
        """Move the new snapshot onto the Checkpoint_File path.

        The last step on purpose: until it runs, the Checkpoint_File still holds
        the previous complete snapshot, and after it runs it holds the new
        complete one. There is no state in between (requirement 5.2).
        """
        self._require_owned(main_temp)
        os.replace(main_temp, self.checkpoint_file)

    def _write_steps(
        self,
        payload: str,
        main_temp: Path,
        backup_temp: Path,
    ) -> List[Tuple[str, Callable[[], None]]]:
        """Return the ordered file operations of one snapshot write.

        The write is expressed as an explicit sequence of named steps rather
        than straight-line code so that the atomicity property test can stop it
        after step *k* and inspect what is on disk. Order matters and is the
        contract: parent directory, new snapshot into a temporary file, backup
        copy, backup into place, snapshot into place.
        """
        return [
            ("ensure_parent_directory", self._ensure_parent_directory),
            ("write_temp_file", lambda: self._write_temp_file(main_temp, payload)),
            ("copy_to_backup_temp", lambda: self._copy_to_backup_temp(backup_temp)),
            ("replace_backup", lambda: self._replace_backup(backup_temp)),
            ("replace_checkpoint", lambda: self._replace_checkpoint(main_temp)),
        ]

    def _after_write_step(self, index: int, name: str) -> None:
        """Hook called after each step of :meth:`_write_payload` succeeds.

        A no-op in production. It exists as the injection seam for the
        atomicity property test, which overrides it to raise ``OSError`` after
        a chosen step and then asserts that the Checkpoint_File on disk is
        either absent or a complete snapshot.

        Args:
            index: Zero-based position of the step that just completed.
            name: Name of that step, as listed in :meth:`_write_steps`.
        """

    def _cleanup_temp_files(self, *paths: Path) -> None:
        """Remove leftover temporary files, best effort.

        Failures here are swallowed: the snapshot outcome has already been
        decided, and a temporary file that cannot be removed is a nuisance
        rather than a reason to report a second error.
        """
        for path in paths:
            fd = self._temporary_fds.pop(path, None)
            if fd is None:
                continue
            try:
                if os.path.samestat(path.lstat(), os.fstat(fd)):
                    path.unlink()
            except OSError:
                pass
            finally:
                try:
                    os.close(fd)
                except OSError:
                    pass

    def _write_payload(self, payload: str) -> bool:
        """Put ``payload`` on disk as the Checkpoint_File, atomically.

        Return success only after the directory sync. A late failure can
        leave either complete candidate installed, so recovery reads disk.
        """
        main_temp = self._temp_path(self.checkpoint_file)
        backup_temp = self._temp_path(self.backup_file)
        name = "prepare"
        try:
            for index, (name, action) in enumerate(
                self._write_steps(payload, main_temp, backup_temp)
            ):
                mark(name)
                action()
                self._after_write_step(index, name)
            name = "directory_sync"
            self._sync_directory()
        except Exception as exc:
            self._write_error_kind = self._failure_category(exc)
            logger.error(
                f"failed to write checkpoint to {self.checkpoint_file} "
                f"at step {name!r}: {self._write_error_kind}"
            )
            return False
        finally:
            self._cleanup_temp_files(main_temp, backup_temp)
        self._preserve_recovered_backup = False
        mark("published")
        return True

    # Periodic snapshot task ------------------------------

    async def start(self) -> None:
        """Create and hold the periodic snapshot task (requirement 5.1).

        Called last in ``TaklerServer.start``, after the scheduler and the
        network service are up, so the first snapshot cannot race the startup
        restore. The task reference is kept on the manager because a task that
        nobody holds may be garbage collected mid-run.

        Calling it twice is a no-op with a WARNING rather than a second task:
        two loops writing the same Checkpoint_File through the same temporary
        file paths would fight over them.
        """
        if self._snapshot_task is not None and not self._snapshot_task.done():
            logger.warning(
                f"periodic checkpoint task is already running for "
                f"{self.checkpoint_file}; ignoring this start request."
            )
            return

        self._stopping = False
        self._snapshot_task = asyncio.create_task(self._snapshot_loop())
        logger.info(
            f"periodic checkpoint task started: file={self.checkpoint_file}, "
            f"interval={self.interval:g} seconds."
        )

    async def stop(self) -> bool:
        """Cancel the periodic task, then write one last snapshot.

        The order is the contract (requirement 5.9): the periodic task is
        cancelled first so that the final snapshot is the only writer left, and
        the snapshot is written before this coroutine returns so a clean
        shutdown never loses the state accumulated since the last period.
        ``TaklerServer._shutdown`` stops the network service and the scheduler
        before calling this, so the bunch is already quiesced by the time the
        snapshot is built.

        Cancelling the periodic task is not enough on its own: a write it had
        already handed to a worker thread keeps running, so
        :meth:`_drain_in_flight_write` waits for it before the final snapshot is
        built.

        The final write goes through the synchronous :meth:`write_checkpoint`
        on purpose: during shutdown there is nothing left to keep the event loop
        responsive for, and not depending on a worker thread removes the risk of
        the loop closing while the write is still in flight.

        Returns whether the final snapshot reached disk. Callers can make a
        failed final write visible in their process exit status.
        """
        self._stopping = True
        task = self._snapshot_task
        self._snapshot_task = None
        if task is not None and not task.done():
            task.cancel()
            try:
                await task
            except asyncio.CancelledError:
                # Expected: this is our own cancellation being acknowledged.
                pass
            except Exception as exc:  # noqa: BLE001 - boundary is intentional
                logger.error(
                    f"periodic checkpoint task for {self.checkpoint_file} "
                    f"ended with an unexpected exception: {self._failure_category(exc)}"
                )

        await self._drain_in_flight_write()

        if self._background_pool is not None:
            pool = self._background_pool
            self._background_pool = None
            await asyncio.to_thread(pool.shutdown, wait=True, cancel_futures=True)

        logger.info(
            f"writing final checkpoint to {self.checkpoint_file} before shutdown."
        )
        success = self.write_checkpoint()
        if not success:
            logger.error("final checkpoint failed; shutdown state may be lost")
        return success

    async def _snapshot_loop(self) -> None:
        """Write one snapshot per configured period until cancelled.

        Sleeps first, so ``start`` does not immediately rewrite the snapshot the
        server has just restored from.

        Each iteration is wrapped in its own exception boundary (requirements
        5.1, 5.8): a single failing write logs one ERROR and the loop goes on to
        the next period, because the alternative -- a dead loop -- silently
        stops all snapshots after one transient disk error.
        ``asyncio.CancelledError`` is re-raised before that boundary so
        :meth:`stop` can still shut the loop down.

        The duration of each write is measured and compared against the
        configured period (requirement 5.10). An overrun only produces a
        WARNING: no catch-up write is issued, since writing more often is
        exactly what a manager that cannot keep up should not do.
        """
        while True:
            try:
                await asyncio.sleep(self.interval)
            except asyncio.CancelledError:
                raise

            started_at = time.monotonic()
            write_task = asyncio.ensure_future(self.write_checkpoint_async())
            self._write_task = write_task
            try:
                # Shielded so that a cancellation arriving mid-write does not
                # abandon a write that is already touching the temporary files:
                # the write runs to the end and :meth:`stop` drains it before
                # writing the final snapshot.
                await asyncio.shield(write_task)
                elapsed = time.monotonic() - started_at
            except asyncio.CancelledError:
                raise
            except Exception as exc:  # noqa: BLE001 - boundary is intentional
                with self._capture_lock:
                    self._next_sequence += 1
                    sequence = self._next_sequence
                self._record_outcome(
                    sequence, False, False, "", self._failure_category(exc)
                )
                logger.error(
                    f"periodic checkpoint write to {self.checkpoint_file} "
                    f"failed: {self._failure_category(exc)}; keeping the periodic task running."
                )
                continue
            finally:
                if write_task.done():
                    self._write_task = None

            if elapsed > self.interval:
                logger.warning(
                    f"checkpoint write to {self.checkpoint_file} took "
                    f"{elapsed:.3f} seconds, which is longer than the "
                    f"configured interval of {self.interval:g} seconds; "
                    f"no extra write is issued for this period."
                )

    async def _drain_in_flight_write(self) -> None:
        """Wait for every snapshot write left by a cancelled caller or loop.

        A caller cancellation is shielded from its process or thread worker.
        Draining before the final write prevents an older worker from touching
        the checkpoint files after shutdown completes.

        Never raises: the drained write's own failure is reported as an ERROR
        (requirement 5.8), and the final snapshot is written either way.
        """
        write_task = self._write_task
        self._write_task = None
        pending = set(self._background_writes)
        if write_task is not None:
            pending.add(write_task)
        if pending:
            await asyncio.gather(
                *(asyncio.shield(task) for task in pending), return_exceptions=True
            )
            await asyncio.sleep(0)  # let outcome callbacks run before final write

    # Restoring -------------------------------------------

    def _read_history(self, require_fence: bool) -> History:
        history = read_history(
            self.recovery_config,
            require_fence=require_fence,
            settled=self.ledger.settled() if self.ledger else (),
        )
        if self.ledger and (issue := self.ledger.verify()):
            return replace(history, issue=issue)
        return history

    async def receipt_history(self, *, require_fence=True) -> History:
        """Bound reads, including a worker left behind after a timeout."""
        if self._receipt_read is not None and not self._receipt_read.done():
            return History(issue="source_busy")
        self._receipt_read = asyncio.create_task(
            asyncio.to_thread(self._read_history, require_fence)
        )
        try:
            return await asyncio.wait_for(asyncio.shield(self._receipt_read), timeout=5)
        except TimeoutError:
            return History(issue="source_timeout")

    async def inspect_recovery(self) -> Manifest:
        """Compare fresh independent observations on the scheduler's writer."""
        session = self.reconciliation
        if session is None:
            raise RuntimeError("no recovery session")
        history = await self.receipt_history()
        if session is not self.reconciliation:
            raise RuntimeError("recovery session changed")
        manifest = self._manifest(history)
        self.recovery.observe(manifest)
        return manifest

    def _manifest(self, history: History, *, verified=()) -> Manifest:
        assert self.reconciliation is not None
        scheduler = getattr(self, "query_scheduler", None)
        ledger = self.ledger
        return self.reconciliation.compare(
            history,
            revision=self.recovery.revision if scheduler else 0,
            issues=ledger.issues(history) if ledger else (),
            resolved=ledger.resolved(history).union(verified) if ledger else (),
            withdrawals=ledger.withdrawals() if ledger else None,
            intents=ledger.resolution_intents() if ledger else (),
            pending=ledger.record.pending if ledger else (),
        )

    def _start_records(self):
        if self.recovery_config is None:
            return
        self.ledger = Ledger(self.operations_file, self.recovery_config, self.instance)
        self.ledger.load()
        # Rebuild facts from the entire independent history. A record from
        # another service lifetime never authorizes this one to run.
        history = read_history(self.recovery_config, settled=self.ledger.settled())
        self.ledger.begin(history, self._manifest(history))
        self.cancellations.restore()

    @measurement.observed("restore")
    def restore(self) -> bool:
        """Restore one complete snapshot or refuse to start in recovery mode.

        Only a fresh deployment with no recovery traces can return ``False``.
        Once either file exists, failure of both candidates raises before any
        scheduler or transport starts. Only a validated candidate is published.
        """
        self.restore_summary = None
        self.last_checkpoint_at = None
        self.checkpoint_failure_reason = None
        self.recovery_source = None
        self.reconciliation = None
        self.ledger = None
        recovery_mode = self.expect_recovery or any(
            _snapshot_path_present(path)
            for path in (self.operations_file, Path(f"{self.operations_file}.pending"))
        )
        reason = "primary"
        for path in (self.checkpoint_file, self.backup_file):
            if not _snapshot_path_present(path):
                reason = "primary_absent"
                logger.info(f"checkpoint file does not exist: {path}.")
                continue

            recovery_mode = True
            mark(
                "read_candidate",
                source="primary" if path == self.checkpoint_file else "backup",
            )
            candidate = self._read_candidate(path)
            if candidate is None:
                reason = "primary_invalid"
                continue
            snapshot, digest = candidate
            if self.expected_sha256 and self.expected_sha256 != digest:
                reason = "primary_mismatch"
                logger.error(
                    f"checkpoint file {path} differs from the expected digest."
                )
                continue

            try:
                mark("reconstruct")
                flow_count, node_count = self._restore_into_bunch(snapshot)
                mark("reconstructed", nodes=node_count)
            except Exception as exc:  # noqa: BLE001 - boundary is intentional
                reason = "primary_invalid"
                # DefinitionError carries a safe rule and document path. Other
                # exceptions may include raw checkpoint data or codec input.
                if (
                    isinstance(exc, DefinitionError)
                    and exc.code == "invalid_checkpoint"
                ):
                    logger.error(f"checkpoint file {path} has an invalid v3 document.")
                    continue
                detail = (
                    str(exc) if isinstance(exc, DefinitionError) else type(exc).__name__
                )
                logger.error(
                    f"failed to restore the bunch from checkpoint file {path}: {detail}"
                )
                continue

            self._can_link_backup = False
            self._preserve_recovered_backup = path == self.backup_file
            snapshot_state = snapshot["runtime"]["server_state"]
            causes = list(self.bunch.server_state.halt_causes)
            if HaltCause.recovery not in causes:
                causes.append(HaltCause.recovery)
            if self.bunch.server_state.halt_causes != causes:
                self.bunch.server_state = ServerState.from_causes(causes)
            if HaltCause.checkpoint_failure in causes:
                self.checkpoint_failure_reason = "previous checkpoint failure"
            in_flight_count = sum(
                task.state.node_status in _PERSISTED_STATUSES
                for task in self._iter_restored_tasks()
            )
            saved_at = datetime.fromisoformat(snapshot["saved_at"]).isoformat()
            self.last_checkpoint_at = saved_at
            self.instance = str(uuid4())
            self.recovery = RecoveryControl(self)
            mark(
                "selected",
                source="primary" if path == self.checkpoint_file else "backup",
            )
            self.recovery_source = RecoverySource(
                session=self.instance,
                source="primary" if path == self.checkpoint_file else "backup",
                reason=reason,
                sha256=digest,
                saved_at=saved_at,
            )
            self.reconciliation = Reconciliation(
                self.bunch, self.recovery_source, snapshot["secrets"][JOB_PASSWORDS_KEY]
            )
            self.restore_summary = {
                "source": self.recovery_source.source,
                "saved_at": saved_at,
                "fallback": path == self.backup_file,
                "flow_count": flow_count,
                "node_count": node_count,
                "in_flight_count": in_flight_count,
                "snapshot_status": snapshot_state["status"],
                "snapshot_status_reason": snapshot_state["status_reason"],
                "effective_status": self.bunch.server_state.status.value,
                "effective_status_reason": self.bunch.server_state.status_reason,
            }
            logger.info(  # requirement 6.10
                f"restored {flow_count} flow(s) and {node_count} node(s) "
                f"from checkpoint file {path}."
            )
            self._verify_server_address(snapshot)
            self._start_records()
            scheduler = getattr(self, "query_scheduler", None)
            if scheduler is not None:
                # A restored tree supersedes the entire preloaded definition,
                # including paths missing from the file. Invalidate the old
                # root even when a caller restores outside TaklerServer.start.
                scheduler.last_checkpoint_at = saved_at
                scheduler.restore_summary = self.restore_summary
                scheduler.notify_query_change("/", invalidate=True)
            return True

        if (
            not recovery_mode
            and self.recovery_config
            and self.recovery_config.cancel_directory
        ):
            self.ledger = Ledger(
                self.operations_file, self.recovery_config, self.instance
            )
            self.ledger.load()
            recovery_mode = bool(self.ledger.issue or self.ledger.checksum)

        if recovery_mode:
            logger.error(  # requirement 6.8
                f"could not restore from the checkpoint file "
                f"{self.checkpoint_file} nor from the backup file "
                f"{self.backup_file}; refusing to start."
            )
            raise CheckpointRestoreError(
                "Cannot start server. Found no valid primary or backup checkpoint. "
                "Keep both files and restore a verified format 3 copy before retrying."
            )
        else:
            logger.info(  # requirement 6.9
                f"no checkpoint to restore from ({self.checkpoint_file}, "
                f"{self.backup_file}); keeping the current bunch."
            )
        return False

    def _load_snapshot(self, path: Path) -> Optional[dict]:
        """Read the parsed v3 envelope for offline inspection."""
        candidate = self._read_candidate(path)
        return candidate[0] if candidate else None

    def _read_candidate(self, path: Path) -> tuple[dict, str] | None:
        """Decode one file and check its envelope before restoring the tree.

        Read, JSON and envelope failures log the path and return ``None``.
        The recovery codec validates the remaining fields before constructing
        a tree. Both stages let :meth:`restore` try the backup (requirement 6.7).

        Only the current integer format version is accepted. Missing versions,
        older/newer formats, booleans and floats are unusable; v3 does not
        provide historical format migration.

        Args:
            path: The file to read, either the Checkpoint_File or the
                Checkpoint_Backup_File.

        Returns:
            The parsed envelope and digest of those same bytes, or ``None``.
        """
        try:
            # A wrong mount can expose a directory, pipe or broken link. Never
            # block waiting for a writer or follow a substituted final link.
            flags = (
                os.O_RDONLY
                | getattr(os, "O_NONBLOCK", 0)
                | getattr(os, "O_NOFOLLOW", 0)
            )
            with os.fdopen(os.open(path, flags), "rb") as stream:
                if not stat.S_ISREG(os.fstat(stream.fileno()).st_mode):
                    raise ValueError("not a regular checkpoint")
                raw = stream.read()
            mark("read", input_bytes=len(raw))
            digest = sha256(raw).hexdigest()
            mark("decode")
            content = raw.decode("utf-8")
            del raw
            snapshot = _decode_json(content)
            mark("decoded")
        except Exception as exc:  # noqa: BLE001 - boundary is intentional
            logger.error(
                f"failed to parse checkpoint file {path}: {type(exc).__name__}"
            )
            return None

        if not isinstance(snapshot, dict):
            logger.error(
                f"failed to parse checkpoint file {path}: expected a snapshot "
                f"object, found {type(snapshot).__name__}."
            )
            return None

        version = snapshot.get("format_version")
        if type(version) is not int or version != CHECKPOINT_FORMAT_VERSION:
            logger.error(
                f"checkpoint file {path} has unsupported format version "
                f"{version if type(version) is int else type(version).__name__}; "
                f"expected integer {CHECKPOINT_FORMAT_VERSION}; this file cannot be used."
            )
            return None

        if not isinstance(snapshot.get("definition"), dict):
            logger.error(
                f"failed to parse checkpoint file {path}: the 'definition' key is "
                f"missing or is not an object."
            )
            return None

        # The recovery codec validates the complete v3 schema before building
        # any node. Avoid constructing and discarding a second runtime model.
        return snapshot, digest

    def _restore_into_bunch(self, snapshot: dict) -> Tuple[int, int]:
        """Validate an entire temporary tree and credentials, then publish once.

        Unknown types or invalid runtime reject the complete snapshot, allowing
        restore() to try the backup without any changes to the live tree.
        """
        tree = getattr(self.bunch, "_native_tree", None)
        if tree is not None:
            from takler._native.binding import is_current
            from takler.serialization.checkpoint import _restore_checkpoint

            if not is_current(tree.native):
                raise CheckpointRestoreError("Core binding changed during recovery")
            candidate = _restore_checkpoint(snapshot, native=True)
        else:
            candidate = restore_checkpoint(snapshot)
        if not isinstance(candidate, Bunch):
            raise DefinitionError("invalid_structure")
        # Rebuild before publishing the candidate. A bad retained path must
        # reject this snapshot without partly replacing the live bunch, and
        # the first post-recovery submission must not scan the full tree.
        from takler.serialization.artifact_path_index import ArtifactPathIndex

        mark("restore_index")
        candidate._artifact_path_index = ArtifactPathIndex(candidate)
        mapping = snapshot["secrets"][JOB_PASSWORDS_KEY]
        candidate.server_config = self.bunch.server_config
        counts = (
            len(candidate.flows),
            sum(_count_nodes(flow) for flow in candidate.flows.values()),
        )
        causes = list(candidate.server_state.halt_causes)
        if HaltCause.recovery not in causes:
            causes.append(HaltCause.recovery)
        candidate.server_state = ServerState.from_causes(causes)
        candidate._recovery_permit = uuid4().int
        if tree is not None:
            plan = tree.prepare_restore(
                candidate, snapshot["runtime"]["nodes"], mapping
            )

        # Reparent on the detached candidate. Bad extension attributes and
        # expression rebinding must fail before the first old handle is revoked.
        candidate.in_limit_manager.node = self.bunch
        for limit in candidate.limits:
            limit.node = self.bunch
        for child in candidate.children:
            child.parent = self.bunch
        for expression in (
            candidate.trigger_expression,
            candidate.complete_trigger_expression,
        ):
            if expression is not None:
                expression.ast.set_parent_node(self.bunch)
        for flow in candidate.flows.values():
            flow.bunch = self.bunch
        displaced = tuple(self.bunch.flows.values())
        if tree is not None:
            tree.restore(plan)
        for old in displaced:
            old._recovery_displaced = True
            old.bunch = None
        self._permit = candidate._recovery_permit
        self.bunch.__dict__.update(vars(candidate))
        if tree is not None:
            vars(self.bunch).pop("_host_service", None)
            vars(self.bunch).pop("_host_stopping", None)
        logger.info(
            f"recovered the job password of {len(mapping)} task(s) from checkpoint file {self.checkpoint_file}."
        )
        return counts

    def _iter_restored_tasks(self) -> Iterator[Task]:
        """Yield every Task_Node of the restored node tree.

        :meth:`restore` runs before the scheduler loop and before any RPC can
        add a flow, so every flow the bunch holds at this point is one
        :meth:`_restore_into_bunch` has just added; walking the bunch is
        therefore the same as walking what was restored, and it stays correct
        after the complete temporary tree has been committed.

        Yields:
            Each :class:`~takler.core.task_node.Task` in the tree, containers
            and flows excluded: only tasks carry a job, so only they can be
            submitted or active in the sense of requirements 6.19 and 6.20.
        """

        def walk(node: Node) -> Iterator[Task]:
            if isinstance(node, Task):
                yield node
            for child in node.children:
                yield from walk(child)

        for flow in self.bunch.flows.values():
            yield from walk(flow)

    def _verify_server_address(self, snapshot: dict) -> None:
        """Compare the snapshot's host / port against the current process.

        Called right after :meth:`_restore_into_bunch`, because the graded
        outcome depends on which restored tasks are submitted or active, and
        that is only knowable once the node tree exists.

        The three outcomes (requirements 6.18 - 6.20) are graded by how much
        damage a changed address does:

        * Same address: one INFO naming the host and port, so the operator can
          see in the log that the announced address survived the restart.
        * Different address, nothing in flight: one WARNING with both
          addresses. Harmless in itself -- jobs submitted from now on inherit
          the new ``TAKLER_HOST`` / ``TAKLER_PORT`` -- so making this an ERROR
          would cry wolf on the routine "move an idle server to another host".
        * Different address with submitted / active tasks: one ERROR with both
          addresses, the number of affected tasks and all of their paths.
          Those jobs already have the old address baked into the job scripts on
          disk, so their child commands will retry against nobody for the whole
          Retry_Window and then fail. The paths are listed in full because they
          are exactly what the operator needs in order to decide between
          restarting on the old address and writing those jobs off.

        All three branches only log and return: no exception, no status change,
        and the snapshot's host / port are never written back into the bunch, so
        ``TAKLER_HOST`` / ``TAKLER_PORT`` keep announcing this process
        (requirements 6.21, 6.22). Exactly one record is emitted per call.

        Args:
            snapshot: The snapshot dictionary that was just restored from.
        """
        server_config = snapshot.get("source_address") or {}
        snapshot_host = server_config.get("host")
        snapshot_port = server_config.get("port")
        current_host = self.bunch.server_config.host
        current_port = self.bunch.server_config.port

        if snapshot_host == current_host and snapshot_port == current_port:
            logger.info(  # requirement 6.18
                f"checkpoint server address matches current process: "
                f"host={current_host}, port={current_port}"
            )
            return

        in_flight = [
            node.node_path
            for node in self._iter_restored_tasks()
            if node.state.node_status in (NodeStatus.submitted, NodeStatus.active)
        ]
        address_text = (
            f"checkpoint host={snapshot_host}, port={snapshot_port}; "
            f"current host={current_host}, port={current_port}"
        )

        if not in_flight:
            logger.warning(  # requirement 6.19
                f"checkpoint server address differs from current process, "
                f"no submitted/active task affected: {address_text}"
            )
            return

        logger.error(  # requirement 6.20
            f"checkpoint server address differs from current process while "
            f"{len(in_flight)} task(s) are submitted/active; their child "
            f"commands will keep connecting to the old address: "
            f"{address_text}; affected tasks: {', '.join(in_flight)}"
        )
