"""Transfer runtime to and from the trusted host's scalar slots."""

from pathlib import PurePath

from takler.core import (
    Event,
    Flow,
    InLimit,
    Limit,
    Meter,
    NodeContainer,
    NodeStatus,
    Parameter,
    Repeat,
    RepeatDate,
    State,
    Task,
    TimeAttribute,
)
from takler.core.calendar import Calendar
from takler.core.expression import Expression
from takler.core.limit import InLimitManager
from takler.core._fields import (
    NODE,
    FLOW,
    TASK,
    CALENDAR,
    STATE,
    EVENT,
    METER,
    TIME,
    PARAMETER,
    LIMIT,
    EXPRESSION,
    REPEAT,
    encode,
    decode,
)

from takler._run_effect import matches_class
from takler.tasks.shell.shell_script_task import (
    ShellScriptTask,
    _SCRIPT_PATH_TYPE,
    _EVENT_CLASSES,
)


_BOUND_TYPES = {
    FLOW: Flow,
    NODE: NodeContainer,
    TASK: Task,
    STATE: State,
    CALENDAR: Calendar,
    PARAMETER: Parameter,
    EVENT: Event,
    METER: Meter,
    LIMIT: Limit,
    TIME: TimeAttribute,
    EXPRESSION: Expression,
    REPEAT: RepeatDate,
}


# The native adapter owns the set of additional task types it can bind.
# Consumers still check the lookup path for instance overrides.
EVENT_TASKS = {ShellScriptTask: _EVENT_CLASSES[ShellScriptTask]}


def event_serializers_intact():
    return all(matches_class(cls, expected) for cls, expected in _EVENT_CLASSES.items())


def _watch_wrapper(obj, expected, ref):
    # An InLimit or Repeat wrapper participates in to_dict without owning a
    # native slot. Keep exactly the same revocation scope as its host node.
    if type(obj) is not expected:
        if ref is not None:
            ref.owner.custom_serializers = True
        return
    values = vars(obj)
    if ref is None:
        values.pop("_serializer_ref", None)
    else:
        values["_serializer_ref"] = ref
        if "to_dict" in values:
            ref.owner.custom_serializers = True


def _watch_wrappers(node, ref):
    manager = node.in_limit_manager
    if type(manager) is not InLimitManager or type(manager.in_limit_list) is not list:
        if ref is not None:
            ref.owner.custom_serializers = True
        return
    if manager.in_limit_list:
        _watch_wrapper(manager, InLimitManager, ref)
        for claim in manager.in_limit_list:
            _watch_wrapper(claim, InLimit, ref)
    if node.repeat is not None:
        _watch_wrapper(node.repeat, Repeat, ref)


def generated(node):
    for key in ("generated_parameters", "shell_generated_parameters"):
        group = vars(node).get(key)
        if group is not None:
            for param in vars(group).values():
                if isinstance(param, Parameter):
                    yield (
                        param,
                        "job_password" if param.name == "TAKLER_PASS" else param.name,
                    )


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
    if obj is node and (spec is FLOW or spec is TASK):
        for param, name in generated(node):
            if name != "job_password" and param.value is not None:
                layout.fields.append((index, name, 0, encode(param.value)))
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
    builtin = type(obj) is _BOUND_TYPES[fields]
    if fields is TASK and type(obj) is ShellScriptTask:
        # ShellScriptTask.to_dict also calls str(script_path). A custom
        # conversion on any sibling must still take the full snapshot path.
        ref.owner.has_shell = True
        path = values.get("script_path", ...)
        builtin = path is None or type(path) is str or type(path) is _SCRIPT_PATH_TYPE
    if not builtin or "to_dict" in values:
        ref.owner.custom_serializers = True
    elif fields is NODE or fields is FLOW or fields is TASK:
        _watch_wrappers(obj, ref)
    for attr, _ in fields:
        value = values.pop(attr, None)
        if isinstance(value, PurePath):
            values.setdefault("_native_paths", set()).add(attr)
    values["_native_ref"] = ref
    if fields is FLOW or fields is TASK:
        for param, name in generated(obj):
            bind(param, PARAMETER, ref)
            vars(param)["_native_generated"] = name


def detach(obj, fields):
    values = vars(obj)
    ref = values["_native_ref"]
    for attr, name in fields:
        raw = ref.tree.core.read(
            ref.index, values.get("_native_generated", name), ref.pos
        )
        values[attr] = decode(name, raw, attr in values.get("_native_paths", ()))
    if "_begun_hook" in values:
        values["begun"] = values.pop("_begun_hook")
    if "_submission_token" in values:
        values["_submission_token"] = None
    values.pop("_native_ref", None)
    values.pop("_native_paths", None)
    values.pop("_native_generated", None)
    if (fields is NODE or fields is FLOW or fields is TASK) and (
        type(obj) is _BOUND_TYPES[fields] or type(obj) is ShellScriptTask
    ):
        _watch_wrappers(obj, None)
    if fields is FLOW or fields is TASK:
        for param, _ in generated(obj):
            detach(param, PARAMETER)
