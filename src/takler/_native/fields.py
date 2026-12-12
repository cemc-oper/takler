"""Scalar descriptors keep the public classes and existing references intact.

Unbound builders use their normal dictionaries. Binding removes every local
slot before exposing the handle. The native wheel is never imported here.
"""

from datetime import date, datetime, timedelta
from pathlib import Path, PurePath

from takler.core.calendar import Calendar
from takler.core.event import Event
from takler.core.expression import Expression
from takler.core.flow import Flow
from takler.core.limit import Limit
from takler.core.meter import Meter
from takler.core.node import Node
from takler.core.parameter import Parameter
from takler.core.repeat import RepeatDate
from takler.core.state import NodeStatus, State
from takler.core.task_node import Task
from takler.core.time_attr import TimeAttribute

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


class Field:
    __slots__ = ("attr", "name")

    def __init__(self, attr, name):
        self.attr = attr
        self.name = name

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
        value = ref.tree.core.read(ref.index, self.name, ref.pos)
        return decode(self.name, value, self.attr in values.get("_native_paths", ()))

    def __set__(self, obj, value):
        values = obj.__dict__
        ref = values.get("_native_ref")
        if ref is None:
            values[self.attr] = value
            return
        ref.tree.core.write(ref.index, self.name, ref.pos, encode(value))
        if isinstance(value, PurePath):
            values.setdefault("_native_paths", set()).add(self.attr)
        elif "_native_paths" in values:
            values["_native_paths"].discard(self.attr)
        ref.tree.publish()


def _fields(cls, *names, **aliases):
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


def components(node):
    if isinstance(node, Flow):
        yield node, FLOW, 0
        yield node.calendar, CALENDAR, 0
    elif isinstance(node, Task):
        yield node, TASK, 0
    else:
        yield node, NODE, 0
    yield node.state, STATE, 0
    for collection, spec in (
        (node.user_parameters.values(), PARAMETER),
        (node.events, EVENT),
        (node.meters, METER),
        (node.times, TIME),
        (node.limits, LIMIT),
    ):
        for i, obj in enumerate(collection):
            yield obj, spec, i
    if node.trigger_expression is not None:
        yield node.trigger_expression, EXPRESSION, 0
    if node.complete_trigger_expression is not None:
        yield node.complete_trigger_expression, EXPRESSION, 1
    if node.repeat is not None:
        yield node.repeat.r, REPEAT, 0


def capture(layout, node, index, obj, spec, pos):
    """Import only non-default values. Retained attempts move inside Rust."""
    values = vars(obj)
    if spec is PARAMETER or spec is LIMIT:
        return
    if "_native_ref" in values and (obj is node or spec is STATE or spec is CALENDAR):
        return
    for attr, name in spec:
        if name == "default_node_status":
            continue
        value = getattr(obj, attr)
        if value is None or value is NodeStatus.unknown:
            continue
        if name == "event":
            if value == obj.initial_value:
                continue
        elif name == "meter":
            if value == obj.min_value:
                continue
        elif value is False or (name == "try_no" and not value):
            continue
        layout.fields.append((index, name, pos, encode(value)))


def bind(obj, fields, ref):
    values = vars(obj)
    for attr, _ in fields:
        value = values.pop(attr, None)
        if isinstance(value, PurePath):
            values.setdefault("_native_paths", set()).add(attr)
    values["_native_ref"] = ref


def detach(obj, fields):
    values = vars(obj)
    for attr, _ in fields:
        values[attr] = getattr(obj, attr)
    values.pop("_native_ref", None)
    values.pop("_native_paths", None)
