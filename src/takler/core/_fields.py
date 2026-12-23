"""Scalar descriptors keep the public classes and existing references intact.

Unbound builders use their normal dictionaries. Binding removes every local
slot before exposing the handle. The native wheel is never imported here.
"""

from dataclasses import dataclass
from datetime import date, datetime, timedelta
from pathlib import Path, PurePath

from ._fixed import reader
from .calendar import Calendar
from .event import Event
from .expression import Expression
from .flow import Flow
from .limit import InLimit, InLimitManager, Limit
from .meter import Meter
from .node import Node
from .parameter import Parameter
from .repeat import Repeat, RepeatDate
from .state import NodeStatus, State
from .task_node import Task
from .time_attr import TimeAttribute

_TIMES = {"flow_time", "initial_time", "initial_real_time", "last_real_time"}
_DURATIONS = {"duration", "increment"}
_STATUSES = {"node_status", "default_node_status"}


def encode(value):
    if isinstance(value, NodeStatus):
        return value.value
    if isinstance(value, PurePath):
        return str(value)
    if isinstance(value, datetime):
        return value.isoformat()
    if isinstance(value, timedelta):
        return value.total_seconds()
    if isinstance(value, date):
        return value.year * 10000 + value.month * 100 + value.day
    return value


def decode(name, value, as_path):
    if value is None:
        return None
    if name in _STATUSES:
        return NodeStatus(value)
    if name in _TIMES:
        return datetime.fromisoformat(value)
    if name in _DURATIONS:
        return timedelta(seconds=value)
    if name == "node_paths":
        return set(value)
    if name == "repeat":
        return date(value // 10000, value // 100 % 100, value % 100)
    if as_path:
        return Path(value)
    return value


@dataclass(frozen=True, slots=True)
class Field:
    attr: str
    name: str

    def __get__(self, obj, owner=None):
        if obj is None:
            return self
        values = obj.__dict__
        ref = values.get("_native_ref")
        if ref is None:
            try:
                return values[self.attr]
            except KeyError:
                raise AttributeError(self.attr) from None
        if self.name == "begun" and "_begun_hook" in values:
            return values["_begun_hook"]
        value = reader(ref.tree.core).read(
            ref.index, values.get("_native_generated", self.name), ref.pos
        )
        return decode(self.name, value, self.attr in values.get("_native_paths", ()))

    def __set__(self, obj, value):
        values = obj.__dict__
        ref = values.get("_native_ref")
        if ref is None:
            values[self.attr] = value
            return
        if self.name != "suspended" or value is not True:
            ref.tree.bunch._require_control()
            if ref.tree.bunch._cancellations and ref.index < len(ref.tree.nodes):
                ref.tree.nodes[ref.index]._require_control()
        if self.name == "begun":
            if type(value) is not bool:
                values["_begun_hook"] = value
                return
            values.pop("_begun_hook", None)
        if (
            self.name in ("suspended", "event", "meter")
            and type(value) in (int, bool)
            and value == ref.tree.core.read(ref.index, self.name, ref.pos)
        ):
            return
        ref.tree.core.write(
            ref.index,
            values.get("_native_generated", self.name),
            ref.pos,
            encode(value),
        )
        if isinstance(value, PurePath):
            values.setdefault("_native_paths", set()).add(self.attr)
        elif "_native_paths" in values:
            values["_native_paths"].discard(self.attr)
        ref.tree.publish()


# Replacing a bound component bypasses the component's scalar descriptors.
_STRUCTURAL = frozenset(
    {
        "name",
        "parent",
        "bunch",
        "state",
        "children",
        "events",
        "meters",
        "limits",
        "calendar",
        "in_limit_manager",
        "in_limit_list",
        "trigger_expression",
        "complete_trigger_expression",
        "user_parameters",
        "repeat",
        "r",
        "times",
        "tokens",
        "limit_name",
        "limit",
        "node_path",
        "node",
        "initial_value",
        "min_value",
        "max_value",
    }
)


def _watch_serializers(cls):
    if cls.__setattr__ is object.__setattr__ and hasattr(cls, "to_dict"):
        # A serializer on *any* registered object can fail or run a callback
        # during a full batch snapshot, even when lookup never visits it.
        # Install this once per base, alongside its scalar descriptors.
        def assign(obj, name, value):
            if name in _STRUCTURAL:
                values = vars(obj)
                ref = values.get("_native_ref", values.get("_serializer_ref"))
                if ref is not None:
                    ref.tree.bunch._require_control()
                    if ref.tree.bunch._cancellations and ref.index < len(
                        ref.tree.nodes
                    ):
                        ref.tree.nodes[ref.index]._require_control()
            if name in ("to_dict", "__class__", "script_path"):
                values = vars(obj)
                ref = values.get("_native_ref", values.get("_serializer_ref"))
                if ref is not None:
                    ref.owner.custom_serializers = True
            super(cls, obj).__setattr__(name, value)

        cls.__setattr__ = assign


def _fields(cls, *names, **aliases):
    _watch_serializers(cls)
    fields = {name: name for name in names}
    fields.update(aliases)
    for attr, name in fields.items():
        setattr(cls, attr, Field(attr, name))
    return tuple(fields.items())


# Installed once before run-effect fingerprints are captured.
NODE = _fields(Node, "default_node_status", "is_complete_triggered")
STATE = _fields(State, "node_status", "suspended")
FLOW = NODE + _fields(Flow, "begun", "definition_generation")
TASK = NODE + _fields(
    Task,
    "definition_generation",
    "try_no",
    "task_id",
    "aborted_reason",
    "submission_unknown_reason",
    "attempt_id",
    "job_password",
    "submitted_at",
    "started_at",
    "ended_at",
    "job_path",
    "jobout_path",
    "orvix_info_path",
)
CALENDAR = _fields(Calendar, *sorted(_TIMES | _DURATIONS))
EVENT = _fields(Event, _value="event")
METER = _fields(Meter, _value="meter")
PARAMETER = _fields(Parameter, _value="parameter")
TIME = _fields(TimeAttribute, free="time")
EXPRESSION = _fields(Expression, free="trigger")
REPEAT = _fields(RepeatDate, _value="repeat")
LIMIT = _fields(Limit, "limit", "value", "node_paths")

# These wrappers are serialized, but have no scalar slots of their own.
_watch_serializers(InLimit)
_watch_serializers(InLimitManager)
_watch_serializers(Repeat)
