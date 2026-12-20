from typing import Optional, Dict, Union, List, Literal

from pydantic import BaseModel, field_validator, model_validator, ConfigDict, Field
from pydantic_core import PydanticCustomError

from takler import constant
from takler.exceptions import (
    FlowStateError,
    InvalidNodePathError,
    NodeNotFoundError,
    InvalidRequestError,
)

from ._fixed import reader
from .node_container import NodeContainer
from .flow import Flow
from .node import Node
from .state import NodeStatus, ServerStatus, HaltCause
from .util import SerializationType
from .event import Event
from .meter import Meter
from .parameter import Parameter, TAKLER_HOST, TAKLER_PORT, TAKLER_HOME


class Bunch(NodeContainer):
    def __init__(self, name: str = "", host: str = None, port: str = None):
        super(Bunch, self).__init__(name=name)
        self.flows: Dict[str, Flow] = dict()
        self.server_config: ServerConfig = ServerConfig(host=host, port=port)
        self._recovery_permit: int | None = None
        self._recovery_revision = 0
        # Pending attempts are rebuilt from the private operation store, never v3.
        self._cancellations: dict[str, tuple[str, str]] = {}
        self._cancellation_permits: dict[str, tuple[Node, int]] = {}
        self.server_state: ServerState = ServerState()
        # Process-local gate. Shutdown must stop deferred starts before its
        # first await; this flag is deliberately absent from checkpoints.
        self._service_stopping = False
        # Derived from retained task paths on demand; never checkpointed.
        self._artifact_path_index = None

    @property
    def recovery_held(self) -> bool:
        """Only a new, verified release may remove a file recovery hold."""
        return self._recovery_permit is not None

    def _release_recovery(self, permit: int) -> None:
        if (
            not self.recovery_held
            or self._recovery_permit != permit
            or self._service_stopping
            or HaltCause.checkpoint_failure in self.server_state.halt_causes
        ):
            raise FlowStateError("recovery pending")
        tree = vars(self).get("_native_tree")
        if tree is not None:
            tree.core.release_recovery(permit)
        else:
            self._host_service = ServerState()
        self._recovery_permit = None
        if tree is not None:
            tree.publish()

    @property
    def server_state(self) -> "ServerState":
        tree = vars(self).get("_native_tree")
        if tree is None:
            return (
                self._host_service.model_copy(deep=True)
                if self.recovery_held
                else self._host_service
            )
        causes, halted, _ = reader(tree.core).service()
        if halted and not causes:
            return ServerState(status=ServerStatus.halted)
        return ServerState.from_causes([HaltCause(cause) for cause in causes])

    @server_state.setter
    def server_state(self, value: "ServerState"):
        if self.recovery_held and (
            value.status is not ServerStatus.halted
            or HaltCause.recovery not in value.halt_causes
            or (
                HaltCause.manual in self.server_state.halt_causes
                and HaltCause.manual not in value.halt_causes
            )
        ):
            raise FlowStateError("service is halted for recovery")
        if self.recovery_held and set(value.halt_causes).difference(
            self.server_state.halt_causes
        ):
            self._recovery_revision += 1
        tree = vars(self).get("_native_tree")
        if tree is None:
            self._host_service = (
                value.model_copy(deep=True) if self.recovery_held else value
            )
        else:
            if (
                tree.quarantined
                and HaltCause.checkpoint_failure not in value.halt_causes
            ):
                tree.flush()
            tree.core.set_service(
                [cause.value for cause in value.halt_causes],
                value.status is ServerStatus.halted,
                self._service_stopping,
            )
            tree.publish()

    @property
    def _service_stopping(self):
        tree = vars(self).get("_native_tree")
        return self._host_stopping if tree is None else tree.core.service()[2]

    @_service_stopping.setter
    def _service_stopping(self, value):
        tree = vars(self).get("_native_tree")
        if tree is None:
            self._host_stopping = value
        else:
            causes, halted, _ = tree.core.service()
            tree.core.set_service(causes, halted, value)
            tree.publish()

    # Serialization ---------------------------------------

    def to_dict(self) -> Dict:
        """Serialize the node tree, deployment address, and service state."""
        result = super().to_dict()
        result["flows"] = [flow.to_dict() for key, flow in self.flows.items()]
        result["server_config"] = self.server_config.to_dict()
        result["server_state"] = self.server_state.to_dict()

        return result

    @classmethod
    def from_dict(cls, d: dict) -> "Bunch":
        from takler.serialization.runtime import restore_node

        bunch = restore_node(d)
        if not isinstance(bunch, Bunch):
            raise InvalidRequestError("expected bunch")
        return bunch

    def restore_root_attributes(self, d: Dict) -> None:
        """Restore stored Node attributes without replacing flows or deployment.

        Decode into a fresh node first: missing optional fields reset to their
        defaults, repeated restores do not append attributes, and an invalid
        root leaves the live bunch untouched. This only preserves storage; it
        does not give root scheduling attributes global scheduling semantics.
        """
        self._require_control()
        root = NodeContainer(name=d["name"])
        Node.fill_from_dict(d, root, method=SerializationType.Status)
        # Only Node state is copied; the temporary container has no service
        # config, service state, or flows. No AST retains the temporary root.
        self.__dict__.update(vars(root))
        self.in_limit_manager.node = self
        for limit in self.limits:
            limit.node = self
        for child in self.children:
            child.parent = self
        self.notify_query_change(invalidate=True)

    # Attr ------------------------------------------------

    def get_node_status(self) -> NodeStatus:
        """
        Calculate node status from all flows in bunch.

        Returns
        -------
        NodeStatus
        """
        if len(self.flows) == 0:
            return NodeStatus.unknown
        status = []
        for _, flow in self.flows.items():
            status.append(flow.computed_status(True))
        return max(status)

    def require_running(self) -> None:
        """Guard an execution boundary without changing service or node state."""
        if self.recovery_held or self.server_state.status is not ServerStatus.running:
            raise FlowStateError("service is halted")
        if self._service_stopping:
            raise FlowStateError("service is stopping")

    # Flow ------------------------------------------------

    def add_flow(self, flow: Union[Flow, str]) -> Flow:
        self._require_control()
        if isinstance(flow, str):
            flow = Flow(name=flow)
        tree = getattr(self, "_native_tree", None)
        # A plain builder must not reparent objects still owned by a live core.
        if tree is not None:
            tree.attach((flow,))
            return flow
        if getattr(flow.bunch, "_native_tree", None) is not None:
            raise FlowStateError("Flow already belongs to another Bunch")
        flow.ensure_definition_generation()
        self.flows[flow.name] = flow
        flow.bunch = self
        self._artifact_path_index = None
        tracker = getattr(self, "_query_tracker", None)
        if tracker is not None:
            tracker.mark("/" + flow.name, invalidate=True)
        return flow

    def validate_limit_references(self) -> List[str]:
        errors = super().validate_limit_references()
        for flow in self.flows.values():
            errors.extend(flow.validate_limit_references())
        return errors

    def find_flow(self, name: str) -> Optional[Flow]:
        return self.flows.get(name, None)

    def delete_flow(self, flow: Union[str, Flow]) -> Flow:
        self._require_control()
        if isinstance(flow, Flow):
            flow_name = flow.name
        else:
            flow_name = flow

        if flow_name not in self.flows:
            raise NodeNotFoundError(
                f"flow is not in Bunch: {flow_name}",
                node_path=f"/{flow_name}",
            )

        tree = getattr(self, "_native_tree", None)
        if tree is not None:
            tree.detach(flow_name)
        flow = self.flows.pop(flow_name)
        flow.bunch = None
        self._artifact_path_index = None
        tracker = getattr(self, "_query_tracker", None)
        if tracker is not None:
            tracker.mark("/" + flow_name, invalidate=True)

        return flow

    # Node access -----------------------------------------------

    def find_node(self, a_path: str) -> Optional[Node]:
        """
        Find node from path string.

        Parameters
        ----------
        a_path
            node path starting with "/".
        Returns
        -------
        Optional[Node]
        """
        if not Node.check_absolute_node_path(a_path):
            raise InvalidNodePathError(
                f"absolute node path is illegal: {a_path}",
                node_path=a_path,
            )
        tokens = a_path.split("/")
        assert len(tokens) > 1
        flow_name = tokens[1]
        a_flow = self.find_flow(flow_name)
        if a_flow is None:
            return None
        return a_flow.find_node(a_path)

    def find_path(self, a_path: str) -> Optional[Union[Node, Meter, Event]]:
        """
        Find node or node's variable from path string.

        Parameters
        ----------
        a_path
            node path (/flow1/task1) or variable path (/flow1/task1:event1)

        Returns
        -------
        Optional[Union[Node, Meter, Event]]
        """
        tokens = a_path.split(":")
        if len(tokens) == 1:
            return self.find_node(a_path)
        elif len(tokens) == 2:
            node_path = tokens[0]
            variable_name = tokens[1]
            node = self.find_node(node_path)
            if node is None:
                return None
            v = node.find_variable(variable_name)
            return v
        else:
            return None

    # Parameter ------------------------------------------------

    def find_generated_parameter(self, name: str) -> Optional[Parameter]:
        p = self.server_config.find_parameter(name)
        return p

    def generated_parameters_only(self) -> Dict[str, Parameter]:
        return self.server_config.generated_parameters()


class ServerConfig(BaseModel):
    """Deployment address and generated defaults for this server process."""

    host: Optional[str] = constant.DEFAULT_HOST
    port: Optional[str] = constant.DEFAULT_PORT

    model_config = ConfigDict(
        extra="forbid",
        validate_assignment=True,
    )

    @field_validator("host")
    def set_host(cls, h: Optional[str]):
        if h is None:
            h = constant.DEFAULT_HOST
        return h

    @field_validator("port")
    def set_port(cls, p: Optional[str]):
        if p is None:
            p = constant.DEFAULT_PORT
        return p

    def find_parameter(self, name: str) -> Optional[Parameter]:
        return self.generated_parameters().get(name)

    def generated_parameters(self) -> Dict[str, Parameter]:
        return {
            TAKLER_HOST: Parameter(TAKLER_HOST, self.host),
            TAKLER_PORT: Parameter(TAKLER_PORT, self.port),
            TAKLER_HOME: Parameter(TAKLER_HOME, "."),
        }

    def to_dict(self) -> Dict:
        return {"host": self.host, "port": self.port}

    @classmethod
    def from_dict(cls, d: Dict) -> "ServerConfig":
        if not isinstance(d, dict) or set(d) != {"host", "port"}:
            raise InvalidRequestError("invalid server config")
        return cls.model_validate(d)


class ServerState(BaseModel):
    """Runtime scheduling state; each halt cause is released independently."""

    status: ServerStatus = ServerStatus.running
    status_reason: Optional[
        Literal["manual pause", "recovery pending", "checkpoint failure"]
    ] = None
    halt_causes: List[HaltCause] = Field(default_factory=list)

    model_config = ConfigDict(extra="forbid", validate_assignment=True)

    @model_validator(mode="after")
    def consistent(self):
        if len(self.halt_causes) != len(set(self.halt_causes)):
            raise PydanticCustomError(
                "invalid_server_state", "duplicate service halt cause"
            )
        if self.status is ServerStatus.running:
            if self.halt_causes or self.status_reason is not None:
                raise PydanticCustomError(
                    "invalid_server_state", "running service cannot have a halt reason"
                )
        else:
            reasons = {
                HaltCause.manual: "manual pause",
                HaltCause.recovery: "recovery pending",
                HaltCause.checkpoint_failure: "checkpoint failure",
            }
            expected = next(
                (
                    reasons[cause]
                    for cause in (
                        HaltCause.checkpoint_failure,
                        HaltCause.recovery,
                        HaltCause.manual,
                    )
                    if cause in self.halt_causes
                ),
                None,
            )
            if self.status_reason != expected:
                raise PydanticCustomError(
                    "invalid_server_state",
                    "halted service reason does not match causes",
                )
        return self

    def to_dict(self) -> Dict:
        return {
            "status": self.status.value,
            "status_reason": self.status_reason,
            "halt_causes": [cause.value for cause in self.halt_causes],
        }

    @classmethod
    def from_causes(cls, causes: List[HaltCause]) -> "ServerState":
        """Construct a whole validated state instead of mutating model fields."""
        if not causes:
            return cls()
        reasons = {
            HaltCause.checkpoint_failure: "checkpoint failure",
            HaltCause.recovery: "recovery pending",
            HaltCause.manual: "manual pause",
        }
        reason = next(reasons[cause] for cause in reasons if cause in causes)
        return cls(
            status=ServerStatus.halted,
            status_reason=reason,
            halt_causes=causes,
        )

    @classmethod
    def from_dict(cls, d: Dict) -> "ServerState":
        if not isinstance(d, dict) or set(d) != {
            "status",
            "status_reason",
            "halt_causes",
        }:
            raise InvalidRequestError("invalid server state")
        return cls.model_validate(d)
