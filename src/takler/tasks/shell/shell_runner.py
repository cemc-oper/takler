"""Spawn shell jobs from the running event loop.

``ShellRunner`` is the single place where takler derives a job process. It keeps
a strong reference to every spawned :class:`asyncio.Task` until that task
finishes, so the loop cannot garbage collect a running job and silently drop its
exception. Every task gets a done callback which logs the failure first and only
then triggers the caller supplied state change.
"""

from __future__ import annotations

import asyncio
from contextvars import ContextVar
import os
import signal
import warnings
from subprocess import CalledProcessError, DEVNULL
from typing import Callable, Dict, Optional, Set, Tuple

from takler._diagnostics import redact_credentials, trace_locations
from takler.exceptions import JobSubmissionError
from takler.logging import get_logger


logger = get_logger("tasks.shell")


OnFailure = Callable[[BaseException], None]
OnSkipped = Callable[[], None]

# Keep run_process's existing call signature for custom process adapters.
# Only an actual process handle constitutes evidence of a successful spawn.
_process_started = ContextVar("takler_process_started", default=None)

# These limits cover all ShellRunner instances on one event loop. A submitted
# command owns one pending slot until its callback has run, including time spent
# waiting for a process slot. Rejecting a new slot is a definite non-start.
MAX_PENDING_COMMANDS = 128
MAX_RUNNING_COMMANDS = 16
COMMAND_TIMEOUT_SECONDS = 60.0
QUEUE_WAIT_TIMEOUT_SECONDS = 60.0


class _Reservation:
    """A slot belongs to one synchronous caller, then one completion callback."""

    def __init__(self, budget):
        self.budget = budget
        self.transferred = False
        self.released = False
        self.timing = None
        self.owner = None
        self.registered = False
        self.started = False
        self.source = None
        self.identity = (None, None)
        self.gate = None
        self.on_skipped = None

    def skip(self):
        if self.gate is not None:
            # The cancellation writer owns the decision until it commits or
            # returns this reservation. Keep the callback for the latter case.
            return
        notify, self.on_skipped = self.on_skipped, None
        if notify is not None:
            notify()

    def observe(self, timing, path):
        self.timing = timing
        self.path = path
        timing.mark("reserved", path, value=self.budget.pending)

    def handoff(self):
        if self.released or self.transferred or self.budget is not command_budget():
            raise JobSubmissionError("invalid submit reservation")
        self.transferred = True

    def release(self, *, completed=False):
        if self.released or completed != self.transferred:
            return
        self.released = True
        self.budget.pending -= 1
        if self.timing is not None:
            self.timing.mark("slot_free", self.path, value=self.budget.pending)
        for notify in tuple(self.budget.listeners):
            notify()


class _CommandBudget:
    def __init__(self):
        self.pending = 0
        self.running = 0
        self.listeners = set()
        self.processes = asyncio.Semaphore(MAX_RUNNING_COMMANDS)
        self.waiting: Dict[asyncio.Task, _Reservation] = {}

    @property
    def available(self):
        return self.pending < MAX_PENDING_COMMANDS

    def try_reserve(self):
        if not self.available:
            return None
        slot = _Reservation(self)
        self.pending += 1
        return slot


def command_budget() -> _CommandBudget:
    loop = asyncio.get_running_loop()
    budget = getattr(loop, "_takler_command_budget", None)
    if budget is None:
        budget = loop._takler_command_budget = _CommandBudget()
    return budget


class StartDecision:
    """Pause one command before launch while its intent is made durable."""

    def __init__(self, task, slot):
        self._task, self._slot = task, slot
        self._gate = slot.gate = asyncio.get_running_loop().create_future()

    def release(self) -> None:
        """Leave the original command eligible after a rejected request."""
        slot = self._slot
        if slot.gate is not self._gate:
            return
        slot.gate = None
        if not self._gate.done():
            self._gate.set_result(None)
        if slot.released:
            slot.skip()

    async def withdraw(self) -> bool:
        """Prove removal only after the runner has returned the local slot."""
        task, slot = self._task, self._slot
        if slot.gate is not self._gate or slot.started:
            return False
        slot.on_skipped = None
        slot.budget.waiting.pop(task, None)
        task.cancel()
        await asyncio.wait({task})
        return slot.released and not slot.started and task not in slot.budget.waiting


def hold_start(owner, node, generation: str, attempt: str) -> StartDecision | None:
    """Run synchronously on the owner loop. Absence never proves non-start."""
    if (
        not generation
        or not attempt
        or owner.find_node(node.node_path) is not node
        or (node.definition_generation, node.attempt_id) != (generation, attempt)
    ):
        return None
    matches = [
        (task, slot)
        for task, slot in command_budget().waiting.items()
        if slot.owner is owner
        and slot.source is node
        and slot.identity == (attempt, generation)
    ]
    if len(matches) != 1:
        return None
    task, slot = matches[0]
    if task.done() or slot.started or not slot.registered or slot.gate is not None:
        return None
    return StartDecision(task, slot)


def skip_pending_commands(owner=None) -> None:
    """Discard definite non-start work when the service halts or stops."""
    try:
        budget = getattr(asyncio.get_running_loop(), "_takler_command_budget", None)
    except RuntimeError:
        return
    if budget is None:
        return
    for task, slot in list(budget.waiting.items()):
        if owner is not None and slot.owner is not owner:
            continue
        budget.waiting.pop(task, None)
        try:
            slot.skip()
        except Exception as exc:  # noqa: BLE001 - still cancel every pending start
            logger.error(
                f"pending submit skip callback failed ({type(exc).__name__})\n"
                f"{trace_locations(exc)}"
            )
        finally:
            task.cancel()


async def run_process(command, *, stdout=DEVNULL, stderr=DEVNULL):
    """Run one submit command and reap its process group on cancellation."""
    try:
        process = await asyncio.create_subprocess_exec(
            *command, stdout=stdout, stderr=stderr, start_new_session=True
        )
    except (FileNotFoundError, PermissionError) as exc:
        # The OS rejected the local shell itself. Once it has started, even
        # exit 126/127 cannot rule out a previous handoff in a compound command.
        raise JobSubmissionError(f"cannot launch submit shell: {exc}") from exc
    try:
        if (started := _process_started.get()) is not None:
            started()
        returncode = await process.wait()
    except BaseException:
        # A timeout only says the reply is unknown. Kill the local wrapper and
        # descendants so timed-out submissions cannot consume process slots.
        try:
            os.killpg(process.pid, signal.SIGKILL)
        except ProcessLookupError:
            pass
        await process.wait()
        raise
    if returncode:
        raise CalledProcessError(returncode, command)


def redact_job_password(message: str, password: Optional[str]) -> str:
    """Remove this submission's credential and labelled secrets from diagnostics."""
    return redact_credentials(message, password)


class ShellRunner:
    """Run job commands in subprocesses derived from the running event loop."""

    def __init__(self, job_password: Optional[str] = None):
        self._timing = None
        self._owner = None
        self._source = None
        self._identity = (None, None)
        self._observe = None
        self._job_password = job_password
        # Strong references to the in-flight job tasks. Without this set the
        # event loop only keeps a weak reference, and a task may be collected
        # before it completes.
        self._job_tasks: Set[asyncio.Task] = set()
        # Per task submit context, used by the done callback to build the log
        # message and to trigger the state change.
        self._job_context: Dict[asyncio.Task, Tuple[str, str, Optional[OnFailure]]] = {}
        self._reservation: _Reservation | None = None
        self._slots: Dict[asyncio.Task, _Reservation] = {}

    def spawn(
        self,
        command: str,
        node_path: str = "",
        on_failure: Optional[OnFailure] = None,
        before_start: Optional[Callable[[], bool | None]] = None,
        on_skipped: Optional[OnSkipped] = None,
    ) -> asyncio.Task:
        """
        Run a bounded submit command in its own subprocess session.

        The task is created from the current running loop, and the runner keeps
        a reference to it until it finishes.

        The command will be run as follows:

            /bin/sh -c command_string

        Parameters
        ----------
        command
            The submit command, run by ``/bin/sh -c``.
        node_path
            Path of the node this job belongs to, used in failure logs.
        on_failure
            Called with the exception when the job task ends with an exception,
            after the ERROR log has been recorded.
        before_start
            Final submission check immediately before starting the process.
            Returning ``False`` skips a stale, not-yet-started command without
            treating it as an external submission failure.
        on_skipped
            Called when ``before_start`` returns ``False`` or a service
            halt/stop discards a command still waiting for a process slot.
            The caller must recheck identity before changing task state.

        Returns
        -------
        asyncio.Task
            The created job task.

        Raises
        ------
        JobSubmissionError
            When the job task cannot be created, for example when there is no
            running event loop or the system refuses the call.
        """

        try:
            loop = asyncio.get_running_loop()
            budget = command_budget()
            slot, self._reservation = self._reservation, None
            if slot is None:
                slot = budget.try_reserve()
            if slot is None:
                raise JobSubmissionError(
                    f"submit command capacity exhausted ({MAX_PENDING_COMMANDS} pending)"
                )
            slot.handoff()
            slot.owner = self._owner
            slot.identity = self._identity
            slot.source = self._source
            slot.on_skipped = on_skipped

            async def run_shell_command():
                # An eager task factory can start before after_run settles the
                # native attempt. Give the synchronous template time to finish.
                if not slot.registered:
                    await asyncio.sleep(0)
                current_task = asyncio.current_task()
                try:
                    if slot.gate is not None:
                        await slot.gate
                    if before_start is not None and before_start() is False:
                        slot.skip()
                        return
                    async with asyncio.timeout(QUEUE_WAIT_TIMEOUT_SECONDS):
                        await budget.processes.acquire()
                except TimeoutError as exc:
                    raise JobSubmissionError(
                        f"submit command queue wait exceeded {QUEUE_WAIT_TIMEOUT_SECONDS} seconds"
                    ) from exc
                finally:
                    budget.waiting.pop(current_task, None)
                try:
                    if slot.gate is not None:
                        await slot.gate
                    if before_start is not None and before_start() is False:
                        slot.skip()
                        return
                    # Keep the check and process entry in the same coroutine.
                    # No separate wait_for task may slip a requeue between them.
                    slot.started = True
                    budget.running += 1
                    try:
                        if self._timing is not None:
                            self._timing.mark(
                                "spawned",
                                node_path,
                                *self._identity,
                                value=budget.running,
                            )

                        def started():
                            if self._observe is not None:
                                self._observe("spawned")

                        marker = _process_started.set(started)
                        try:
                            async with asyncio.timeout(COMMAND_TIMEOUT_SECONDS):
                                await run_process(
                                    ["/bin/sh", "-c", command],
                                    stdout=DEVNULL,
                                    stderr=DEVNULL,
                                )
                        finally:
                            _process_started.reset(marker)
                        if self._observe is not None:
                            self._observe("command_succeeded")
                    finally:
                        budget.running -= 1
                        if self._timing is not None:
                            self._timing.mark(
                                "exited",
                                node_path,
                                *self._identity,
                                value=budget.running,
                            )
                finally:
                    budget.processes.release()

            coroutine = None
            try:
                coroutine = run_shell_command()
                task = loop.create_task(coroutine)
            except BaseException:
                if coroutine is not None:
                    coroutine.close()
                slot.release(completed=True)
                raise
        except (RuntimeError, OSError) as exc:
            raise JobSubmissionError(
                redact_job_password(
                    f"spawn job failed: command={command!r}: {exc}", self._job_password
                )
            ) from None

        if self._timing is not None:
            self._timing.mark(
                "enqueued", node_path, *self._identity, value=budget.pending
            )
        slot.registered = True
        budget.waiting[task] = slot
        self._job_tasks.add(task)
        self._slots[task] = slot
        self._job_context[task] = (command, node_path, on_failure)
        task.add_done_callback(self._on_job_done)
        return task

    def spwan(
        self,
        command: str,
        node_path: str = "",
        on_failure: Optional[OnFailure] = None,
    ) -> asyncio.Task:
        """Deprecated misspelling of :meth:`spawn`, kept as an alias.

        Emits a :class:`DeprecationWarning` and delegates to :meth:`spawn`
        unchanged. The alias exists so existing flows and tooling calling the
        old name keep working while they migrate; it will be removed in a
        future release.
        """
        warnings.warn(
            "ShellRunner.spwan is deprecated, use ShellRunner.spawn instead",
            DeprecationWarning,
            stacklevel=2,
        )
        return self.spawn(command, node_path=node_path, on_failure=on_failure)

    def _on_job_done(
        self,
        task: asyncio.Task,
        command: Optional[str] = None,
        node_path: Optional[str] = None,
        on_failure: Optional[OnFailure] = None,
    ) -> None:
        """
        Done callback of a job task: log the failure first, then trigger the
        state change.

        The submit context is taken from the context recorded by ``spawn``;
        the keyword arguments override it when the callback is invoked directly.
        """
        context_command, context_node_path, context_on_failure = self._job_context.pop(
            task, ("", "", None)
        )
        if command is None:
            command = context_command
        if node_path is None:
            node_path = context_node_path
        if on_failure is None:
            on_failure = context_on_failure

        self._job_tasks.discard(task)
        slot = self._slots.pop(task, None)
        try:
            if slot is not None:
                slot.budget.waiting.pop(task, None)
                if slot.gate is not None and not slot.started:
                    if not task.cancelled():
                        task.exception()
                    return
                if task.cancelled():
                    if not slot.started:
                        slot.skip()
                    elif slot.owner is not None and on_failure is not None:
                        on_failure(asyncio.CancelledError("submit wrapper cancelled"))
                    return
            self._report_result(task, command, node_path, on_failure)
        finally:
            if slot is not None:
                slot.release(completed=True)

    def _report_result(self, task, command, node_path, on_failure):
        if task.cancelled():
            return

        exc = task.exception()
        if exc is None:
            return

        if isinstance(exc, CalledProcessError):
            message = (
                f"job failed: node={node_path}, command={command!r}, "
                f"returncode={exc.returncode}"
            )
        else:
            message = (
                f"job failed: node={node_path}, command={command!r}, "
                f"{type(exc).__name__}: {exc}"
            )
        logger.error(redact_job_password(message, self._job_password))

        if on_failure is not None:
            on_failure(exc)
