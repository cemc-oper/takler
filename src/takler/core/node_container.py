from __future__ import annotations

from typing import Union

from ._fixed import reader
from .node import Node, compute_most_significant_status
from .state import NodeStatus
from .task_node import Task
from takler.exceptions import FlowStateError
from .calendar import Calendar


class NodeContainer(Node):
    def __init__(self, name: str):
        super(NodeContainer, self).__init__(name)
        self._status_counts = None
        self._status_child_count = 0

    # State management ----------------------------------------------------

    def computed_status(self, immediate: bool) -> NodeStatus:
        if len(self.children) == 0:
            return self.state.node_status
        if not immediate:
            return compute_most_significant_status(self.children, immediate)
        ref = vars(self).get("_native_ref")
        if ref is not None and not ref.tree.dirty:
            core = ref.tree.core
            if reader(core) is not core:
                # The live child counts may already describe a later revision.
                return compute_most_significant_status(self.children, True)
            return NodeStatus(core.read(ref.index, "computed", 0))
        if self._status_counts is None or self._status_child_count != len(
            self.children
        ):
            counts = {status: 0 for status in NodeStatus}
            for child in self.children:
                counts[child.state.node_status] += 1
            self._status_counts = counts
            self._status_child_count = len(self.children)
        for status in (
            NodeStatus.aborted,
            NodeStatus.active,
            NodeStatus.submitted,
            NodeStatus.queued,
            NodeStatus.complete,
        ):
            if self._status_counts[status]:
                return status
        return NodeStatus.unknown

    def _child_status_changed(self, old: NodeStatus, new: NodeStatus) -> None:
        if self._status_counts is not None:
            self._status_counts[old] -= 1
            self._status_counts[new] += 1

    def sink_status_change_only(self, node_status: NodeStatus):
        """
        Apply the node_status change to all its descendants without doing anything.

        Sink status down. This method can only be called in set_state and itself.
        """
        self._require_control()
        self.set_node_status_only(node_status)
        for a_node in self.children:
            a_node.sink_status_change_only(node_status)

    def sink_status_change(self, node_status: NodeStatus):
        """
        Apply the node_status change to all its descendants with side effects.
        """
        # if self.state.node_status == node_status:
        #     return

        self._require_control()
        self.sink_status_change_only(node_status)
        # Recursive force changes all statuses first; update task accounting
        # before computing aggregate state (which may advance repeats).
        from .task_node import Task

        pending = list(self.children)
        while pending:
            node = pending.pop()
            if isinstance(node, Task):
                node.update_limits()
            pending.extend(node.children)
        self.handle_status_change()

    def handle_status_change(self):
        self.swim_status_change()

        super(NodeContainer, self).handle_status_change()

    # Build flow tree structure -------------------------------------------

    def add_container(self, container: Union[str, NodeContainer]) -> NodeContainer:
        """
        Add a ``NodeContainer``.
        If ``container`` is a string, a new ``NodeContainer`` will be created.

        Parameters
        ----------
        container

        Returns
        -------
        NodeContainer
        """
        if isinstance(container, str):
            container_node = NodeContainer(name=container)
        elif isinstance(container, NodeContainer):
            container_node = container
        else:
            raise TypeError("container must be str or NodeContainer")

        c = self.append_child(container_node)
        return c

    def add_task(self, task: Union[str, Task]) -> Task:
        """
        Add a ``Task``.

        Should use a real ``Task`` instead of base ``Task`` object.

        Parameters
        ----------
        task

        Returns
        -------
        Task
        """
        if isinstance(task, str):
            task_node = Task(name=task)
        elif isinstance(task, Task):
            task_node = task
        else:
            raise TypeError("task must be str or Task")

        self.append_child(task_node)
        return task_node

    # Trigger ------------------------------------------------

    def resolve_dependencies(self) -> bool:
        if self._control_held():
            return False
        if not self.check_dependencies():
            return False

        for child in self.children:
            child.resolve_dependencies()

        return True

    # Time Attribute --------------------------------------------

    def calendar_changed(self, calendar: Calendar):
        self._require_control()
        super(NodeContainer, self).calendar_changed(calendar)
        for node in self.children:
            node.calendar_changed(calendar)

    # Node operation -----------------------------------------

    def requeue(self, reset_repeat: bool = True):
        """
        Requeue the node and all its child nodes.

        Call ``Node.requeue`` first and then requeue its children.

        Returns
        -------

        """
        self._require_control()
        if (ref := self._native()) is not None and not any(
            "requeue" in vars(child)
            or type(child).requeue not in (Task.requeue, NodeContainer.requeue)
            for child in self.children
        ):
            return ref.command("reset", flag=reset_repeat)
        pending = list(self.children)
        while pending:
            node = pending.pop()
            if isinstance(node, Task) and node.submission_unknown_reason is not None:
                raise FlowStateError(
                    "unknown external submission requires operator verification"
                )
            pending.extend(node.children)
        super(NodeContainer, self).requeue(reset_repeat=reset_repeat)

        for child in self.children:
            child.requeue(reset_repeat=reset_repeat)

        if self.default_node_status == NodeStatus.complete:
            self.sink_status_change_only(NodeStatus.complete)
