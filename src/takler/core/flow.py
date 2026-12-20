import datetime
from uuid import uuid4
from typing import TYPE_CHECKING, Optional, Dict

from pydantic import BaseModel, ConfigDict

from ..exceptions import FlowStateError
from .node_container import NodeContainer
from .node import Node
from .task_node import Task
from .calendar import Calendar
from .parameter import Parameter, DATE, TIME
from .util import SerializationType

if TYPE_CHECKING:
    from .bunch import Bunch


class Flow(NodeContainer):
    def __init__(self, name: str):
        super(Flow, self).__init__(name)

        self.bunch: Optional[Bunch] = None
        # Assigned on attachment, and retained when restoring a checkpoint.
        self.definition_generation: Optional[str] = None
        self.calendar: Calendar = Calendar()
        self.begun: bool = False
        # Built-in calendar propagation only touches nodes with time attributes.
        # Structure/time edits invalidate this process-local index.
        self._calendar_nodes: Optional[list[Node]] = None

        self.generated_parameters: FlowGeneratedParameters = FlowGeneratedParameters(
            flow=self
        )

    # Serialization ------------------------------------

    def to_dict(self) -> Dict:
        """
        Serialize the flow, adding ``begun`` and ``calendar`` to ``NodeContainer.to_dict()``.

        Returns
        -------
        Dict
        """
        result = super(Flow, self).to_dict()
        result["begun"] = self.begun
        result["calendar"] = self.calendar.to_dict()
        if self.definition_generation is not None:
            result["definition_generation"] = self.definition_generation
        return result

    @classmethod
    def fill_from_dict(
        cls, d: Dict, node: "Flow", method: SerializationType = SerializationType.Status
    ) -> "Flow":
        """
        Fill a ``Flow`` from a dictionary.

        ``begun`` and the calendar are runtime state, so they are only restored when ``method`` is
        ``SerializationType.Status``. With ``SerializationType.Tree`` both keep the initial values of
        a newly created ``Flow`` (``begun`` is ``False``, all calendar fields are ``None``).
        Missing keys are tolerated.

        Parameters
        ----------
        d
        node
        method

        Returns
        -------
        Flow
        """
        node = super(Flow, cls).fill_from_dict(d, node, method=method)

        if method == SerializationType.Status:
            node.definition_generation = d.get("definition_generation")
            node.begun = bool(d.get("begun", False))
            calendar_dict = d.get("calendar")
            if calendar_dict is not None:
                node.calendar = Calendar.from_dict(calendar_dict, method=method)

        return node

    def ensure_definition_generation(self, subtree=None):
        """Give a newly attached definition one identity, shared by its tasks."""
        self._require_control()
        if self.definition_generation is None:
            self.definition_generation = str(uuid4())
            self.notify_query_change("runtime")
        pending = [subtree] if subtree is not None else list(self.children)
        while pending:
            node = pending.pop()
            if isinstance(node, Task) and (
                subtree is not None or node.definition_generation is None
            ):
                node.definition_generation = self.definition_generation
                if subtree is None:
                    node.notify_query_change("runtime")
            pending.extend(node.children)

    # Node access --------------------------------------

    def get_bunch(self) -> "Bunch":
        return self.bunch

    # Parameter ----------------------------------------

    def find_parent_parameter(self, name: str) -> Optional[Parameter]:
        p = super(Flow, self).find_parent_parameter(name)
        if p is not None:
            return p

        if self.bunch is None:
            return None

        return self.bunch.find_parent_parameter(name)

    # Calendar ----------------------------------------

    def requeue_calendar(self):
        """
        Requeue calendar with current time.
        """
        self._require_control()
        before = self.calendar.to_dict()
        suite_time = datetime.datetime.now()
        self.calendar.begin(suite_time)
        if self.calendar.to_dict() != before:
            self.notify_query_change("runtime")

    def update_calendar(self, time: datetime.datetime):
        """
        Update calendar using given time. Used in scheduler's main loop.

        After generated parameters are updated, ``calendar_changed`` is called to update time attributes.

        Parameters
        ----------
        time
        """
        # Ticking the scheduler calendar does not replace a protected attempt.
        if (
            self.bunch is None
            or self.bunch.recovery_held
            or not self.bunch._cancellations
        ):
            self._require_control()
        if (ref := self._native()) is not None:
            ref.command("tick", at=time.isoformat())
            if self.name in ref.tree.calendar_hooks:
                self.calendar_changed(self.calendar)
            return
        previous = self.calendar.to_dict()
        self.calendar.update(time)
        if self.calendar.to_dict() != previous:
            self.notify_query_change("runtime")
        self.update_generated_parameters()
        if type(self) is not Flow:
            self.calendar_changed(self.calendar)
            return
        if self._calendar_nodes is None:
            timed_nodes = []
            pending = [self]
            while pending:
                node = pending.pop()
                if type(node).calendar_changed not in (
                    Node.calendar_changed,
                    NodeContainer.calendar_changed,
                ):
                    # Extension callbacks retain the original traversal and
                    # synchronous execution contract.
                    self.calendar_changed(self.calendar)
                    return
                if node.times:
                    timed_nodes.append(node)
                pending.extend(node.children)
            self._calendar_nodes = timed_nodes
        for node in self._calendar_nodes:
            Node.calendar_changed(node, self.calendar)

    # Parameter ---------------------------------------------------

    def find_generated_parameter(self, name: str) -> Optional[Parameter]:
        param = self.generated_parameters.find_parameter(name)
        if param is not None:
            return param

        return super(Flow, self).find_generated_parameter(name)

    def update_generated_parameters(self):
        self.generated_parameters.update_parameters()
        super(Flow, self).update_generated_parameters()

    def generated_parameters_only(self) -> Dict[str, Parameter]:
        params = super(Flow, self).generated_parameters_only()
        params.update(self.generated_parameters.generated_parameters())
        return params

    # Node Operation ---------------------------------------

    # ``requeue`` is deliberately not overridden: it falls back to
    # ``NodeContainer.requeue``, which resets the node tree only and leaves the
    # calendar untouched. The calendar is started by ``begin()`` alone.

    def begin(self, force: bool = False):
        """
        Begin the flow: start its calendar with current time and reset its node tree.

        Parameters
        ----------
        force
            Begin again a flow which has already begun.

        Raises
        ------
        FlowStateError
            The flow has already begun and ``force`` is not set.
        """
        self._require_control()
        if self.begun and not force:
            raise FlowStateError(
                f"flow is already begun: {self.name}", flow_name=self.name
            )

        if (ref := self._native()) is not None:
            return ref.command(
                "begin",
                flag=force,
                at=datetime.datetime.now().isoformat(),
                real=datetime.datetime.now().isoformat(),
            )

        from takler.serialization.builder import walk

        if any(
            isinstance(node, Task) and node.submission_unknown_reason is not None
            for node in walk(self)
        ):
            raise FlowStateError(
                "unknown external submission requires operator verification",
                flow_name=self.name,
            )

        self.requeue_calendar()
        super(Flow, self).requeue()
        self.begun = True
        self.notify_query_change("runtime")


class FlowGeneratedParameters(BaseModel):
    """
    Generated parameters for a Flow.

    Attributes
    -----------
    flow
        parent Flow object for parameters.
    date
        current date
    time
        current time
    """

    flow: Flow
    date: Parameter = Parameter(DATE, None)
    time: Parameter = Parameter(TIME, None)

    model_config = ConfigDict(arbitrary_types_allowed=True)

    def update_parameters(self):
        """
        Update generated parameters from Flow node's attrs.
        """
        flow_time = self.flow.calendar.flow_time
        self.date.value = flow_time.strftime("%Y-%m-%d")
        self.time.value = flow_time.strftime("%H:%M")

    def find_parameter(self, name: str) -> Optional[Parameter]:
        if name == DATE:
            return self.date
        elif name == TIME:
            return self.time
        else:
            return None

    def generated_parameters(self) -> Dict[str, Parameter]:
        return {
            DATE: self.date,
            TIME: self.time,
        }
