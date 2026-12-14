import asyncio
import time
import datetime
from collections import deque
from queue import Queue
from typing import Callable, Optional
from uuid import UUID

from takler.core import Bunch, Task, NodeStatus, ServerStatus, HaltCause, Event, Flow
from takler.core.bunch import ServerState
from takler.core.task_node import ensure_synchronous_task
from takler.core.node import Node
from takler.core.node_container import NodeContainer
from takler.exceptions import (
    AttemptMismatchError,
    FlowStateError,
    JobSubmissionError,
    InvalidRequestError,
    NodeNotFoundError,
    NodeTypeError,
    UnsupportedValueError,
    ZombieError,
)
from takler.schema.definition import DefinitionError
from takler.serialization import build_definition
from takler.logging import get_logger
from takler.protocol.commands import (
    AbortCommand,
    BeginCommand,
    CompleteCommand,
    EventCommand,
    ForceCommand,
    FreeDepCommand,
    InitCommand,
    LoadCommand,
    ReplaceCommand,
    MeterCommand,
    RequeueCommand,
    ResumeCommand,
    RunCommand,
    ServerStatusResponse,
    SuspendCommand,
)
from takler.server.connect_config import ExceptionPolicy, DEFAULT_EXCEPTION_POLICY
from takler.server.batch import batch_targets
from takler.server.run_effect import initialize as _initialize_run_effect
from takler.server.zombie import ChildAction, ZombieDetector
from takler.server.query_changes import QueryChanges
from takler.server.core_backend import select_backend


logger = get_logger("server.scheduler")


DEFAULT_INTERVAL_LOOP_SECONDS = 10.0
FLOW_SCAN_SLICE_NODES = 16
FLOW_SCAN_SLICE_SECONDS = 0.005


class Scheduler:
    """
    定时调度器，定时遍历所有 Flow，运行满足依赖条件的任务，同时还负责执行 Flow 操作。

    Attributes
    ----------
    bunch : Bunch
        Scheduler has only one bunch.
    interval_main_loop : float
        time interval to check flow dependencies, unit is seconds.
    zombie_detector : Optional[ZombieDetector]
        judges Child_Commands against the run instance the server records for
        the reporting task. ``None`` disables zombie policy only; attempt
        identity is always checked.
    """

    def __init__(
        self,
        bunch: Bunch,
        interval_main_loop: float = DEFAULT_INTERVAL_LOOP_SECONDS,
        exception_policy: Optional[ExceptionPolicy] = None,
        fatal_shutdown: Optional[Callable[[], None]] = None,
        zombie_detector: Optional[ZombieDetector] = None,
        query_redacted_parameters: tuple[str, ...] = (),
    ):
        self.core_backend = select_backend(bunch)
        self.query_redacted_parameters = query_redacted_parameters
        self.query_state_lock = asyncio.Lock()
        self.slice_nodes = FLOW_SCAN_SLICE_NODES
        self._initial_load = asyncio.Lock()
        self.query_revision = 0
        self.query_changes = QueryChanges()
        bunch._query_tracker = self.query_changes
        from takler.server.query_service import QueryService

        self.query_service = QueryService(self)
        self.bunch: Bunch = bunch
        self.last_checkpoint_at: Optional[str] = None
        self.restore_summary: Optional[dict] = None
        self.checkpoint_manager = None
        from takler.serialization.version import VersionStore

        self.version_store = VersionStore(
            bunch,
            native_version=getattr(self.core_backend.native, "PublicVersion", None),
            status_provider=lambda: self.server_status_response().model_dump(),
            redacted_parameters=query_redacted_parameters,
            state_version=self.query_changes.revision,
            transaction_open=lambda: self.query_changes._depth > 0,
        )
        self.query_changes.on_mark = self.version_store.note
        self.query_changes.on_commit = self.version_store.enqueue
        self.interval_main_loop: float = interval_main_loop
        self.command_queue: Queue = Queue(maxsize=128)
        self.should_stop: bool = False
        self._stop_event = asyncio.Event()
        self._idle = asyncio.Event()
        self._idle.set()
        # Exception-handling policy and fatal-shutdown trigger are threaded in
        # from ``TaklerServer`` (task 3.2). They are stored here so the main
        # loop can consult them once the per-flow exception boundary lands in
        # task 3.3; for now they are kept for forward compatibility and do not
        # alter behaviour.
        self.exception_policy: ExceptionPolicy = (
            exception_policy
            if exception_policy is not None
            else DEFAULT_EXCEPTION_POLICY
        )
        self.fatal_shutdown: Optional[Callable[[], None]] = fatal_shutdown
        # Zombie detection is a server-level feature: ``TaklerServer`` builds the
        # detector from the resolved Auth_Mode and Zombie_Policy and passes it
        # in. ``None`` means no zombie policy for a directly driven scheduler;
        # the separate attempt guard still applies to every child report.
        self.zombie_detector: Optional[ZombieDetector] = zombie_detector

    async def start(self):
        pass

    async def run(self):
        """
        Start main loop.
        """
        if not self._idle.is_set():
            raise FlowStateError("scheduler is already running")
        self._idle.clear()
        try:
            await self.main_loop()
        finally:
            await self.shutdown()
            self._idle.set()

    async def shutdown(self):
        """
        Called after main loop is done, unset ``should_stop`` flag.
        """
        self.should_stop = False
        self._stop_event.clear()

    async def main_loop(self):
        """
        Main loop of scheduler.

        Travel bunch until ``should_stop`` flag is set.
        """
        while not self.should_stop:
            # logger.debug("main loop...")
            start_time = time.time()

            # Process every flow behind its own exception boundary so that one
            # flow's failure cannot abort the whole iteration (or, in
            # ``FAIL_FAST`` mode, terminate the process without a clean
            # shutdown). ``dict`` is snapshotted with ``list(...)`` so a flow
            # mutation mid-iteration cannot raise ``RuntimeError``.
            time_now = datetime.datetime.now()
            fatal = False
            work = deque(
                (name, flow, self._flow_work(name, flow, time_now))
                for name, flow in list(self.bunch.flows.items())
            )
            while work and not self.should_stop:
                name, flow, steps = work.popleft()
                if self.bunch.flows.get(name) is not flow:
                    continue
                try:
                    async with self.query_state_lock:
                        # Inactive flows cannot write; avoid invalidating query captures.
                        if (
                            self.bunch.server_state.status is ServerStatus.halted
                            or not flow.begun
                        ):
                            continue
                        self.query_revision += 1
                        self.query_changes.begin()
                        try:
                            slice_started = time.monotonic()
                            complete = False
                            remaining = self.slice_nodes
                            while remaining > 0:
                                self.core_backend.budget = remaining
                                try:
                                    remaining -= next(steps) or 1
                                except StopIteration:
                                    complete = True
                                    break
                                if (
                                    time.monotonic() - slice_started
                                    >= FLOW_SCAN_SLICE_SECONDS
                                ):
                                    break
                            if not complete:
                                work.append((name, flow, steps))
                        finally:
                            self.query_changes.end()
                            self.version_store.flush()
                            self.query_revision += 1
                except Exception as exc:  # noqa: BLE001 - boundary is intentional
                    # Unified diagnostic log (task 3.5): always record the
                    # operation identifier (flow name) plus the error detail
                    # (exception type + message) with a traceback, before any
                    # policy-specific action, regardless of the current policy
                    # (Requirement 2.7). This mirrors the RPC boundary in
                    # ``CommandHandlers._handle_command``.
                    logger.error(
                        f"unexpected exception while processing flow {name!r}: "
                        f"{type(exc).__name__}: {exc}",
                        exc_info=True,
                    )
                    if self.exception_policy is ExceptionPolicy.FAIL_FAST:
                        # FAIL_FAST: after logging the detail, note the
                        # policy-driven shutdown and trigger the unified clean
                        # exit path.
                        logger.critical(
                            f"fail-fast policy active after flow {name!r} "
                            f"failure; shutting server down"
                        )
                        self._trigger_fatal_shutdown()
                        fatal = True
                        break
                    else:
                        # RESILIENT (default): skip only this flow, keeping the
                        # loop running for the rest.
                        continue
                # Child reports and queued process starts get a turn between
                # bounded scan slices, including with only one large flow.
                await asyncio.sleep(0)

            if fatal or self.should_stop:
                # Fail-fast triggered: leave the main loop so the server can go
                # through its unified clean-shutdown path.
                break

            elapsed = time.time() - start_time
            if elapsed > self.interval_main_loop:
                logger.warning(
                    f"elapse time ({elapsed:.2f}) seconds is larger than main loop interval ({self.interval_main_loop} seconds)"
                )
                duration = 0
            else:
                duration = self.interval_main_loop - elapsed

            try:
                await asyncio.wait_for(self._stop_event.wait(), timeout=duration)
            except TimeoutError:
                pass

    def begin_shutdown(self) -> None:
        """Close deferred process starts before shutdown first yields."""
        self.bunch._service_stopping = True
        skip_pending = getattr(self.bunch, "_skip_pending_commands", None)
        if skip_pending is not None:
            skip_pending()

    async def stop(self):
        """
        Stop scheduler by set ``should_stop`` flag and wait until main loop unset ``should_stop`` flag

        This method should only be called once.
        """
        logger.info("scheduler shutting down...")
        self.begin_shutdown()
        if self._idle.is_set():
            return
        self.should_stop = True
        # Wake only once the loop can exit. On Python 3.12+, wait_for on
        # an already-set Event does not yield; waking earlier would spin
        # and prevent the transport shutdown task from reaching stop().
        self._stop_event.set()

        await self._idle.wait()
        logger.info("scheduler shutting down...done")

    def _trigger_fatal_shutdown(self):
        """Invoke the fatal-shutdown trigger if one was provided.

        In ``FAIL_FAST`` mode the scheduler asks the owning ``TaklerServer`` to
        exit through its unified clean-shutdown path. If no trigger was wired in
        (e.g. the scheduler is used standalone in tests), this is a no-op beyond
        the caller leaving the main loop.
        """
        if self.fatal_shutdown is not None:
            self.fatal_shutdown()

    def _process_flow(self, name: str, flow: Flow, time_now: datetime.datetime):
        if self.core_backend.native is not None:
            for _ in self._flow_work(name, flow, time_now):
                pass
            return
        self._process_python_flow(name, flow, time_now)

    def _process_python_flow(self, name: str, flow: Flow, time_now: datetime.datetime):
        """Process a single flow: update its calendar and resolve dependencies.

        This encapsulates the per-flow work that was previously spread across
        the ``update_calendar`` loop and :meth:`travel_bunch` in ``main_loop``.
        On the success path (no exception) it behaves identically to calling
        ``flow.update_calendar(time_now)`` followed by
        ``flow.resolve_dependencies()`` for that flow, keeping the two in
        lock-step (Requirement 3.1).

        Parameters
        ----------
        name
            flow name, used for diagnostic context by the caller.
        flow
            the flow to process.
        time_now
            current time used to update the flow's calendar.
        """
        if (
            self.bunch._service_stopping
            or self.bunch.server_state.status is ServerStatus.halted
            or not flow.begun
        ):
            # Requirement 8.9: an unbegun flow is skipped entirely, both its
            # calendar update and its dependency resolution.
            #
            # This is required, not merely an optimization: the calendar of a
            # flow which has not begun has all its fields set to ``None``, so
            # ``Calendar.update`` would raise ``TypeError`` on
            # ``self.flow_time += self.increment``. Since ``run_command_load``
            # no longer requeues the flow (Requirement 8.8), "in bunch but not
            # begun" is a regular state (between ``load`` and ``begin``) rather
            # than an edge case.
            return
        flow.update_calendar(time_now)
        if (
            self.bunch._service_stopping
            or self.bunch.server_state.status is ServerStatus.halted
        ):
            return
        flow.resolve_dependencies()

    def _flow_work(self, name: str, flow: Flow, time_now: datetime.datetime | None):
        return self.core_backend.flow_work(self, name, flow, time_now)

    def _python_flow_work(self, name: str, flow: Flow, time_now: datetime.datetime):
        """Visit built-in flow nodes incrementally on the single writer.

        Extension overrides keep their existing synchronous contract. A hook
        that blocks for a long time still needs to execute outside the server.
        """
        if type(flow) is not Flow or "resolve_dependencies" in flow.__dict__:
            self._process_flow(name, flow, time_now)
            yield
            return
        if (
            self.bunch._service_stopping
            or self.bunch.server_state.status is ServerStatus.halted
            or not flow.begun
        ):
            return
        flow.update_calendar(time_now)
        if (
            self.bunch._service_stopping
            or self.bunch.server_state.status is ServerStatus.halted
        ):
            return
        if not flow.check_dependencies():
            return
        stack = [iter(flow.children)]
        while stack:
            if (
                self.bunch._service_stopping
                or self.bunch.server_state.status is ServerStatus.halted
                or not flow.begun
                or self.bunch.flows.get(name) is not flow
            ):
                return
            try:
                node = next(stack[-1])
            except StopIteration:
                stack.pop()
                continue
            if (
                isinstance(node, NodeContainer)
                and type(node).resolve_dependencies
                is NodeContainer.resolve_dependencies
            ):
                if node.check_dependencies():
                    stack.append(iter(node.children))
            else:
                node.resolve_dependencies()
            yield

    def notify_query_change(
        self, path: str, *groups: str, invalidate: bool = False
    ) -> None:
        """Public extension hook for visible writes outside built-in node methods.

        Call this on the scheduler's writer after changing state. Use
        ``invalidate=True`` when an extension cannot name affected fields or
        changes structure. The enclosing command/flow transaction also commits
        this hint when execution raises after a partial write.
        """
        self.query_changes.mark(path, *groups, invalidate=invalidate)

    def _require_begun(self, node: Optional[Node]):
        """Reject control operations on a node whose flow has not begun.

        The main loop skips un-begun flows (see :meth:`_process_flow`), so
        rewriting the status of their nodes would never be resolved: a silent
        no-op. This guard turns that into an explicit error (Requirement 8.10).

        It must be called **after the node is located and before any status is
        written**, which makes "the node and all its descendants keep their
        status" hold by construction, without rollback logic.

        A node whose root is not a ``Flow`` (``get_flow()`` returns ``None``, a
        bare node tree) is not guarded.

        Parameters
        ----------
        node
            the node the operation targets. ``None`` is a no-op, so callers may
            pass an optional lookup result.

        Raises
        ------
        FlowStateError
            If the node belongs to a flow which has not begun.
        """
        if node is None:
            return
        flow = node.get_flow()
        if flow is not None and not flow.begun:
            raise FlowStateError(f"flow is not begun: {flow.name}", flow_name=flow.name)

    def travel_bunch(self):
        """Scan begun flows against their current calendars without ticking."""
        for name, flow in list(self.bunch.flows.items()):
            if (
                self.bunch._service_stopping
                or self.bunch.server_state.status is ServerStatus.halted
            ):
                return
            if self.bunch.flows.get(name) is not flow or not flow.begun:
                continue
            if self.core_backend.native is None:
                flow.resolve_dependencies()
                continue
            for _ in self._flow_work(name, flow, None):
                pass

    def _guard_child_command(
        self, node: Task, command: str, task_id: Optional[str] = None
    ) -> ChildAction:
        """Judge a Child_Command against the reporting Task's run instance.

        This is the scheduler's zombie decision point. The five Child_Commands
        normally call it after identity validation and before anything is
        written to the node (Requirement 9.1), so rejected commands leave
        node state unchanged without rollback.

        A duplicate ``init`` with the same RID takes an earlier no-op path
        after a read-only credential check; conflicting RIDs are rejected.

        Control_Commands and Query_Commands do not call this at all
        (Requirement 9.10): a zombie is a job instance that disagrees with the
        server's record, and an operator command has no job instance.

        A command that hits no Zombie_Condition is answered with
        :attr:`~takler.server.zombie.ChildAction.PROCEED` and leaves the node --
        including its Job_Password -- untouched (Requirements 10.11, 10.12).

        Parameters
        ----------
        node
            the reporting task, already located and identity-checked. For
            event/meter this may differ from the target node.
        command
            short name of the Child_Command: ``init``, ``complete``, ``abort``,
            ``event`` or ``meter``.
        task_id
            the job id an ``init`` carries; unused by the other four.

        Returns
        -------
        ChildAction
            ``PROCEED`` to run the command, ``SKIP`` to return success without
            running it (the ``fob`` policy).

        Raises
        ------
        ZombieError
            A Zombie_Condition was hit and the Zombie_Policy is ``fail``.
        """
        if self.zombie_detector is None:
            return ChildAction.PROCEED
        return self.zombie_detector.guard(node, command, task_id)

    def _find_node_or_raise(self, node_path: str) -> Node:
        """Locate ``node_path`` in the bunch or raise ``NodeNotFoundError``."""
        node = self.bunch.find_node(node_path)
        if node is None:
            raise NodeNotFoundError(
                f"node is not found: {node_path}", node_path=node_path
            )
        return node

    def _find_task_or_raise(self, node_path: str) -> Task:
        """Locate ``node_path`` and require it to be a ``Task``."""
        node = self._find_node_or_raise(node_path)
        if not isinstance(node, Task):
            raise NodeTypeError(f"node must be Task: {node_path}", node_path=node_path)
        return node

    @staticmethod
    def _validate_attempt_id(attempt_id: str) -> None:
        if not attempt_id:
            raise AttemptMismatchError("attempt_mismatch: missing attempt_id")
        try:
            canonical = str(UUID(attempt_id))
        except (ValueError, AttributeError):
            raise InvalidRequestError("invalid attempt_id") from None
        if canonical != attempt_id:
            raise InvalidRequestError("invalid attempt_id")

    def _guard_attempt(self, node: Task, attempt_id: str) -> None:
        """Reject stale or finished reports before zombie policy can fob/adopt them."""
        self._validate_attempt_id(attempt_id)
        attached = self.bunch.find_node(node.node_path) is node
        if self.core_backend.native is not None:
            ref = node._native() if attached else None
            accepted = (
                ref is not None
                and ref.tree is self.core_backend.tree
                and ref.tree.core.accepts(ref.index, attempt_id)
            )
        else:
            accepted = (
                attached
                and node.attempt_id == attempt_id
                and node.state.node_status in (NodeStatus.submitted, NodeStatus.active)
            )
        if not accepted:
            raise AttemptMismatchError(f"attempt_mismatch: {node.node_path}")

    def _guard_child_target(
        self, command: EventCommand | MeterCommand, target: Node
    ) -> Task:
        """Bind event/meter ownership to a live Task in the target's Flow."""
        source_path = command.source_task_path
        if not source_path:
            raise InvalidRequestError("source_task_path is required")
        source = self.bunch.find_node(source_path)
        if not isinstance(source, Task):
            raise InvalidRequestError("source_task_path must identify a current Task")
        if source.get_flow() is None or source.get_flow() is not target.get_flow():
            raise InvalidRequestError("source and target must belong to the same flow")
        self._guard_attempt(source, command.attempt_id)
        return source

    # Child command -------------------------------------------------

    async def run_command_init(self, command: InitCommand):
        """
        Init the ``Task`` node, call child method ``init``.

        Parameters
        ----------
        command
            The ``init`` DTO: the node path of a task, starting with "/", such
            as /flow1/container1/task1, and the task id to set into parameter
            ``TAKLER_RID``.

        Raises
        ------
        NodeNotFoundError
            If node is not found.
        NodeTypeError
            If node is not a ``Task``.
        ZombieError
            If the command hits a Zombie_Condition and the Zombie_Policy is
            ``fail`` (see :meth:`_guard_child_command`).
        """
        logger.info(f"Init: {command.node_path} with {command.task_id}")
        self._validate_attempt_id(command.attempt_id)
        node = self._find_task_or_raise(command.node_path)

        self._guard_attempt(node, command.attempt_id)
        if node.state.node_status is NodeStatus.active:
            if node.task_id != command.task_id:
                raise ZombieError(f"conflicting task_id: {node.node_path}")
            # A duplicate is a strict no-op. In particular, the adopt policy
            # must not rotate its password while acknowledging a duplicate.
            if self.zombie_detector is not None and isinstance(
                self.zombie_detector, ZombieDetector
            ):
                if self.zombie_detector.detect(node, "init", command.task_id):
                    raise ZombieError(
                        f"duplicate init credential mismatch: {node.node_path}"
                    )
            return

        if self._guard_child_command(node, "init", command.task_id) is ChildAction.SKIP:
            # fob: answer success without touching the node.
            return

        node.init(command.task_id)

    def run_command_complete(self, command: CompleteCommand):
        """
        Set the node to complete status, call child method ``complete``.

        Parameters
        ----------
        command
            The ``complete`` DTO: the node path of a task, starting with "/".

        Raises
        ------
        NodeNotFoundError
            If node is not found.
        NodeTypeError
            If node is not a ``Task``.
        ZombieError
            If the command hits a Zombie_Condition and the Zombie_Policy is
            ``fail`` (see :meth:`_guard_child_command`).
        """
        logger.info(f"Complete: {command.node_path}")
        self._validate_attempt_id(command.attempt_id)
        node = self._find_task_or_raise(command.node_path)

        self._guard_attempt(node, command.attempt_id)

        if self._guard_child_command(node, "complete") is ChildAction.SKIP:
            # fob: answer success without touching the node.
            return

        node.complete()

    def run_command_abort(self, command: AbortCommand):
        """
        Set task to aborted status with aborted reason

        Parameters
        ----------
        command
            The ``abort`` DTO: the node path of a task and the reason it is
            aborted with.

        Raises
        ------
        NodeNotFoundError
            If node is not found.
        NodeTypeError
            If node is not a ``Task``.
        ZombieError
            If the command hits a Zombie_Condition and the Zombie_Policy is
            ``fail`` (see :meth:`_guard_child_command`).
        """
        logger.info(f"Abort: {command.node_path}")
        self._validate_attempt_id(command.attempt_id)
        node = self._find_task_or_raise(command.node_path)

        self._guard_attempt(node, command.attempt_id)

        if self._guard_child_command(node, "abort") is ChildAction.SKIP:
            # fob: answer success without touching the node.
            return

        node.abort(command.reason)

    def run_command_event(self, command: EventCommand):
        """
        Set the event in a node, call child method ``set_event``.

        Parameters
        ----------
        command
            The ``event`` DTO: the node path of the node owning the event and
            the event name.

        Raises
        ------
        NodeNotFoundError
            If node is not found.
        ZombieError
            If the target is a ``Task``, the command hits a Zombie_Condition and
            the Zombie_Policy is ``fail`` (see :meth:`_guard_child_command`).
        """
        logger.info(f"Event set: {command.node_path}:{command.event_name}")
        self._validate_attempt_id(command.attempt_id)
        node = self._find_node_or_raise(command.node_path)
        source = self._guard_child_target(command, node)
        if self._guard_child_command(source, "event") is ChildAction.SKIP:
            return

        node.set_event(command.event_name, True)

    def run_command_meter(self, command: MeterCommand):
        """
        Change meter value, call child method ``meter``.

        Parameters
        ----------
        command
            The ``meter`` DTO: the node path of the node owning the meter, the
            meter name and the value. The value arrives as an ``int`` -- the
            wire carries a string and the DTO owns the conversion.

        Raises
        ------
        NodeNotFoundError
            If node is not found.
        ZombieError
            If the target is a ``Task``, the command hits a Zombie_Condition and
            the Zombie_Policy is ``fail`` (see :meth:`_guard_child_command`).
        """
        logger.info(
            f"Meter set: {command.node_path}:{command.meter_name} {command.meter_value}"
        )
        self._validate_attempt_id(command.attempt_id)
        node = self._find_node_or_raise(command.node_path)
        source = self._guard_child_target(command, node)
        if self._guard_child_command(source, "meter") is ChildAction.SKIP:
            return

        node.set_meter(command.meter_name, command.meter_value)

    # Control -------------------------------------------------

    @batch_targets("node_paths")
    def run_command_requeue(self, command: RequeueCommand):
        """
        Requeue the nodes.

        Parameters
        ----------
        command
            The ``requeue`` DTO: the node paths to requeue, in order.

        Raises
        ------
        NodeNotFoundError
            If node is not found.
        FlowStateError
            If the node belongs to a flow which has not begun (Requirement 8.10).
        """
        for node_path in command.node_paths:
            logger.info(f"Requeue: {node_path}")
            node = self._find_node_or_raise(node_path)
            self._require_begun(node)
            node.requeue()

    @batch_targets("node_paths")
    def run_command_suspend(self, command: SuspendCommand):
        """
        Suspend the nodes.

        Parameters
        ----------
        command
            The ``suspend`` DTO: the node paths to suspend, in order.

        Raises
        ------
        NodeNotFoundError
            If node is not found.
        """
        for node_path in command.node_paths:
            logger.info(f"Suspend: {node_path}")
            node = self._find_node_or_raise(node_path)
            node.suspend()

    @batch_targets("node_paths")
    def run_command_resume(self, command: ResumeCommand):
        """
        Resume the nodes from suspended status.

        Parameters
        ----------
        command
            The ``resume`` DTO: the node paths to resume, in order.

        Raises
        ------
        NodeNotFoundError
            If node is not found.
        """
        for node_path in command.node_paths:
            logger.info(f"Resume: {node_path}")
            node = self._find_node_or_raise(node_path)
            node.resume()

    @batch_targets("node_paths")
    def run_command_run(self, command: RunCommand):
        """
        Run each ``Task`` node of the command.

        A task is run when it is not in submitted or active status; with
        ``force`` set it runs regardless of its status.

        Parameters
        ----------
        command
            The ``run`` DTO: the node paths of the tasks and the force flag.

        Raises
        ------
        NodeNotFoundError
            If node is not found.
        FlowStateError
            If the node belongs to a flow which has not begun (Requirement 8.10).
        """
        for node_path in command.node_paths:
            if self._run_node(node_path, force=command.force):
                logger.info(f"Run: {node_path}")
            else:
                logger.info(f"Run has error: {node_path}")

    def _run_node(self, node_path: str, force: bool = False) -> bool:
        """Run one task node; return True if the task's run method was called."""
        node = self.bunch.find_node(node_path)
        if node is None:
            raise NodeNotFoundError(
                f"node is not found: {node_path}", node_path=node_path
            )

        self._require_begun(node)

        if not isinstance(node, Task):
            raise NodeTypeError("run requires a Task", node_path=node_path)
        ensure_synchronous_task(node)
        self.bunch.require_running()
        if not force:
            status = node.state.node_status
            if status in (NodeStatus.submitted, NodeStatus.active):
                raise FlowStateError("task is already submitted or active")

        if node.run() is False:
            raise JobSubmissionError("synchronous task submission failed")
        return True

    @batch_targets("paths")
    def run_command_force(self, command: ForceCommand):
        """
        Force each target of the command to the command's state.

        Parameters
        ----------
        command
            The ``force`` DTO: the target paths (a node path, or an event path
            of the form ``/flow/task:event``), the state to impose and whether
            a node target's descendants follow.

        Raises
        ------
        NodeNotFoundError
            If a target path is not found.
        UnsupportedValueError
            If state is not a ``NodeStatus`` name for a node, or is not `set`
            or `clear` for an ``Event``.
        FlowStateError
            If the host node belongs to a flow which has not begun
            (Requirement 8.10).
        """
        state = command.state.value
        for variable_path in command.paths:
            if self._force_path(
                variable_path, state=state, recursive=command.recursive
            ):
                logger.info(f"Force: {variable_path} {state}")
            else:
                logger.info(f"Force has error: {variable_path} {state}")

    def _force_path(self, variable_path: str, state: str, recursive: bool) -> bool:
        """Force one node or event path to ``state``.

        For a node: set its status, and its descendants' when ``recursive`` is
        set. For an event: set (``set``) or unset (``clear``) it.
        """
        variable = self.bunch.find_path(variable_path)
        if variable is None:
            raise NodeNotFoundError(
                f"path is not found: {variable_path}", node_path=variable_path
            )

        # ``variable_path`` may point at an event or a meter, which carry no
        # back-reference to their owner, so the host node is resolved from the
        # node part of the path and the guard is applied to it.
        if isinstance(variable, Node):
            host_node = variable
        else:
            host_node = self.bunch.find_node(variable_path.split(":")[0])
        self._require_begun(host_node)

        if isinstance(variable, Node):
            try:
                node_status = NodeStatus[state]
            except KeyError as exc:
                raise UnsupportedValueError(
                    f"state {state} is not supported for Node: {variable_path}",
                    value=state,
                ) from exc
            from takler.serialization.builder import walk

            targets = tuple(walk(variable)) if recursive else (variable,)
            unknown = tuple(
                target
                for target in targets
                if isinstance(target, Task)
                and target.submission_unknown_reason is not None
            )
            if unknown and (
                recursive
                or len(targets) != 1
                or not isinstance(variable, Task)
                or node_status not in (NodeStatus.complete, NodeStatus.aborted)
            ):
                raise FlowStateError(
                    "unknown external submission requires direct, verified terminal force"
                )
            if node_status in (NodeStatus.submitted, NodeStatus.active):
                # A status override does not start a job. Preflight the whole
                # recursive target before changing any status or reservation.
                for target in targets:
                    if not isinstance(target, Task):
                        continue
                    flow = target.get_flow()
                    if (
                        target.state.node_status
                        not in (NodeStatus.submitted, NodeStatus.active)
                        or target.try_no == 0
                        or not target.attempt_id
                        or not target.job_password
                        or (
                            flow is not None
                            and target.definition_generation
                            != flow.definition_generation
                        )
                    ):
                        raise FlowStateError(
                            "force in-flight status requires a current task attempt",
                            flow_name=flow.name if flow is not None else None,
                        )
                    if not target.check_in_limit_up():
                        raise FlowStateError("task limit has no capacity")
            if node_status == NodeStatus.queued:
                for target in targets:
                    if isinstance(target, Task):
                        target.clear_current_attempt()
            if recursive:
                variable.sink_status_change(node_status)
            else:
                variable.set_node_status(node_status)
            return True
        elif isinstance(variable, Event):
            old_value = variable.value
            if state == "set":
                variable.value = True
            elif state == "clear":
                variable.value = False
            else:
                raise UnsupportedValueError(
                    f"state {state} is not supported for Event", value=state
                )
            if variable.value != old_value:
                host_node.notify_query_change("runtime")
            return True
        raise NodeTypeError("force requires a Node or Event", node_path=variable_path)

    @batch_targets("paths")
    def run_command_free_dep(self, command: FreeDepCommand):
        """
        Free dependencies of the nodes.

        Parameters
        ----------
        command
            The ``free-dep`` DTO: the node paths and the dependency class to
            clear (see ``Node.free_dependencies``).

        Raises
        ------
        NodeNotFoundError
            If node is not found.
        FlowStateError
            If the node belongs to a flow which has not begun (Requirement 8.10).
        """
        dep_type = command.dep_type.value
        for node_path in command.paths:
            node = self._find_node_or_raise(node_path)
            self._require_begun(node)
            node.free_dependencies(dep_type)
            logger.info(f"Free Dep: {dep_type} {node_path}")

    def run_command_load(self, command: LoadCommand):
        """
        Load a new flow into bunch from string bytes.

        Parameters
        ----------
        command
            The ``load`` DTO: the flow type (only ``"json"`` is supported) and
            the serialized flow definition.

        Raises
        ------
        UnsupportedValueError
            If ``flow_type`` is not supported.
        InvalidRequestError
            If the input is not a valid single Flow DefinitionDocument.
        FlowStateError
            If a flow with the same name already exists.
        """
        if command.flow_type != "json":
            raise UnsupportedValueError(
                "flow type is not supported for command load.",
                value=command.flow_type,
            )
        try:
            flow = build_definition(command.flow_bytes, existing_bunch=self.bunch)
        except DefinitionError as exc:
            raise InvalidRequestError(f"invalid flow definition: {exc.code}") from None
        if not isinstance(flow, Flow):
            raise InvalidRequestError("load requires a single Flow definition root")
        # Check and attach without yielding; construction only touched a candidate.
        if self.bunch.find_flow(flow.name) is not None:
            raise FlowStateError("flow already exists", flow_name=flow.name)
        self.bunch.add_flow(flow)
        self.notify_query_change(flow.node_path, invalidate=True)
        # Loading registers the definition; only an explicit begin starts it.
        logger.info(f"load json flow...done [flow name: {flow.name}]")

    def run_command_replace(self, command: ReplaceCommand):
        """Replace in memory and begin; periodic checkpoint persists later."""
        from takler.server.flow_replace import replace_flow

        result = replace_flow(self.bunch, command)
        self.notify_query_change(command.target_path, invalidate=True)
        return result

    @batch_targets("flow_name")
    def run_command_begin(self, command: BeginCommand):
        """
        Begin one flow, or all flows in bunch.

        Beginning a flow starts its calendar with the current time, resets its node
        tree and marks it as begun. Only a begun flow is processed by the main loop
        (see :meth:`_process_flow`).

        Parameters
        ----------
        command
            The ``begin`` DTO: the name of the flow to begin -- an empty string
            means all flows in bunch (Requirement 8.1) -- and the force flag,
            which begins again a flow which has already begun.

        Raises
        ------
        NodeNotFoundError
            If ``flow_name`` is given but is not a flow of the bunch (Requirement 8.13).
        FlowStateError
            If any target flow has already begun and ``force`` is not set
            (Requirement 8.11).

        """
        logger.info(f"Begin: {command.flow_name} force={command.force}")
        if command.flow_name:
            flow = self.bunch.find_flow(command.flow_name)
            if flow is None:
                raise NodeNotFoundError(
                    f"flow is not found: {command.flow_name}",
                    node_path=f"/{command.flow_name}",
                )
            flows = [flow]
        else:
            flows = list(self.bunch.flows.values())

        if not command.force:
            # Check every flow first so the command either begins all its
            # targets or changes nothing at all.
            for flow in flows:
                if flow.begun:
                    raise FlowStateError(
                        f"flow is already begun: {flow.name}", flow_name=flow.name
                    )

        # A multi-flow begin must not reset some flows before discovering an
        # unresolved external submission in a later one.
        from takler.serialization.builder import walk

        # Each ordinary native begin preflights the full subtree before
        # changing any state. Avoid reading every task again through PyO3.
        native_begin = self.core_backend.native is not None and all(
            type(flow) is Flow and "begin" not in vars(flow) for flow in flows
        )
        if not native_begin and any(
            isinstance(node, Task) and node.submission_unknown_reason is not None
            for flow in flows
            for node in walk(flow)
        ):
            raise FlowStateError(
                "unknown external submission requires operator verification"
            )

        for flow in flows:
            logger.info(f"begin flow [flow name: {flow.name}, force: {command.force}]")
            flow.begin(force=command.force)

    # Service scheduling state -----------------------------------

    def server_status_response(
        self, flag: int = 0, message: str = ""
    ) -> ServerStatusResponse:
        """Return only the current, safe scheduling summary."""
        state = self.bunch.server_state
        checkpoint_manager = self.checkpoint_manager
        last_checkpoint_at = (
            checkpoint_manager.last_checkpoint_at
            if checkpoint_manager is not None
            else self.last_checkpoint_at
        )
        if (
            not message
            and checkpoint_manager is not None
            and checkpoint_manager.checkpoint_failure_reason is not None
        ):
            message = (
                "checkpoint write failed: "
                f"{checkpoint_manager.checkpoint_failure_reason}"
            )
        return ServerStatusResponse(
            flag=flag,
            message=message,
            status=state.status.value,
            status_reason=state.status_reason,
            halt_causes=[cause.value for cause in state.halt_causes],
            last_checkpoint_at=last_checkpoint_at,
            restore_summary=self.restore_summary,
        )

    def run_request_server_status(self, request) -> ServerStatusResponse:
        return self.server_status_response()

    def run_command_server_halt(self, command) -> ServerStatusResponse:
        causes = list(self.bunch.server_state.halt_causes)
        if HaltCause.manual not in causes:
            causes.append(HaltCause.manual)
            self.bunch.server_state = ServerState.from_causes(causes)
            self.notify_query_change("/", "service")
        skip_pending = getattr(self.bunch, "_skip_pending_commands", None)
        if skip_pending is not None:
            skip_pending()
        return self.server_status_response(message="service halted in memory")

    def run_command_server_resume(self, command) -> ServerStatusResponse:
        causes = [
            cause
            for cause in self.bunch.server_state.halt_causes
            if cause not in (HaltCause.manual, HaltCause.recovery)
        ]
        if causes != self.bunch.server_state.halt_causes:
            self.bunch.server_state = ServerState.from_causes(causes)
            self.notify_query_change("/", "service")
        if HaltCause.checkpoint_failure in causes:
            return self.server_status_response(
                flag=33,
                message="checkpoint failure still halts the service",
            )
        return self.server_status_response(message="service running in memory")

    # Query -------------------------------------------------


# Capture shipped RUN dependencies before extensions can install dynamic hooks.
_initialize_run_effect(Scheduler)
