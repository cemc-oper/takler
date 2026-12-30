"""Definition-time objects. A loaded definition contains only JSON data."""

from __future__ import annotations

from dataclasses import dataclass, fields
from datetime import date
from functools import partial
import inspect
import json
import math
import re
from typing import ClassVar, Self, dataclass_transform
from uuid import uuid4
import weakref

_TYPE = re.compile(r"[A-Za-z0-9_-]+(?:\.[A-Za-z0-9_-]+)+")
_NAME = re.compile(r"[A-Za-z0-9_][A-Za-z0-9_-]*")


def validate_data(value, depth=0):
    """Reject JSON conversions that could silently change a task's data."""
    # Leave room for command, progress and journal envelopes inside the
    # native JSON decoder's nesting limit.
    if depth > 100:
        raise ValueError("task data exceeds 100 levels of nesting or is circular")
    if isinstance(value, dict):
        for key, item in value.items():
            if not isinstance(key, str):
                raise ValueError("task data requires string keys")
            validate_data(item, depth + 1)
    elif isinstance(value, (list, tuple)):
        for item in value:
            validate_data(item, depth + 1)
    elif isinstance(value, int) and not -(2**63) <= value < 2**64:
        raise ValueError("task integer outside the supported 64-bit range")


def encode(value) -> bytes:
    """Use the same finite JSON values for local and remote definitions."""
    return json.dumps(
        value, allow_nan=False, ensure_ascii=False, separators=(",", ":")
    ).encode()


@dataclass(frozen=True, slots=True)
class TaskRef:
    """A versioned implementation name. Resolving it never imports client code."""

    type_id: str
    version: int = 1

    def __post_init__(self):
        if (
            not isinstance(self.type_id, str)
            or not _TYPE.fullmatch(self.type_id)
            or self.type_id.startswith("takler.")
            or len(self.type_id) > 160
        ):
            raise ValueError(
                "expected a qualified task type outside the takler namespace"
            )
        if type(self.version) is not int or not 0 < self.version < 2**32:
            raise ValueError("version must be a positive 32-bit integer")

    @property
    def key(self):
        return f"{self.type_id}@{self.version}"

    def document(self):
        return {"type_id": self.type_id, "version": self.version}


@dataclass(frozen=True, slots=True)
class Binding:
    ref: TaskRef
    target: object
    ephemeral: bool
    signature: inspect.Signature | None = None

    def bind_inputs(self, inputs):
        """Check Python arguments without constructing a task or calling user code."""
        if self.signature is None:
            raise TypeError("expected a Python implementation")
        if isinstance(self.target, type):
            self.signature.bind(**inputs)
        else:
            self.signature.bind(None, **inputs)


@dataclass(frozen=True, slots=True)
class _Declaration:
    ref: TaskRef
    owner: weakref.ReferenceType
    ephemeral: bool


def task(function=None, *, type_id: str | None = None, version: int = 1):
    """Declare a synchronous or coroutine task with a context as its first argument."""
    if function is None:
        return partial(task, type_id=type_id, version=version)
    if (
        not inspect.isfunction(function)
        or inspect.isgeneratorfunction(function)
        or inspect.isasyncgenfunction(function)
    ):
        raise TypeError("expected a function or coroutine function")
    if hasattr(function, "__takler_task__"):
        raise ValueError("task already declared")
    ref = TaskRef(f"local.{uuid4().hex}" if type_id is None else type_id, version)
    # Only a Flow or an active registration should retain captured data.
    # The identity check also rejects metadata copied by functools.wraps.
    function.__takler_task__ = _Declaration(ref, weakref.ref(function), type_id is None)
    return function


@dataclass_transform(kw_only_default=True)
class Task:
    """Declare input fields and implement execute(ctx) on a fresh instance per attempt."""

    type_id: ClassVar[str]
    version: ClassVar[int] = 1

    def __init_subclass__(cls, **kwargs):
        super().__init_subclass__(**kwargs)
        dataclass(cls, kw_only=True)

    def execute(self, ctx):
        raise NotImplementedError


def binding(target) -> Binding:
    if isinstance(target, type) and issubclass(target, Task):
        ref = TaskRef(target.type_id, target.version)
        if (
            target.execute is Task.execute
            or inspect.isgeneratorfunction(target.execute)
            or inspect.isasyncgenfunction(target.execute)
        ):
            raise TypeError(
                "task classes need a synchronous or coroutine execute method"
            )
        inspect.signature(target.execute).bind(None, None)
        return Binding(ref, target, False, inspect.signature(target))
    found = getattr(target, "__takler_task__", None)
    if isinstance(found, _Declaration) and found.owner() is target:
        return Binding(found.ref, target, found.ephemeral, inspect.signature(target))
    raise TypeError("expected a decorated task function or Task subclass")


def _name(value):
    if not isinstance(value, str) or not _NAME.fullmatch(value):
        raise ValueError("invalid workflow name")
    return value


def _after(nodes):
    group = (nodes,) if isinstance(nodes, Node) else tuple(nodes)
    if not all(isinstance(node, Node) for node in group):
        raise TypeError("after must contain node references")
    return " and ".join(f"{item.path} == complete" for item in group)


class Node:
    """A builder reference. Changes apply to the next load of the definition."""

    __slots__ = ("path", "_spec")

    def __init__(self, path, spec):
        self.path = path
        self._spec = spec

    def initially_suspended(self, value: bool = True) -> Self:
        """Hold this node from installation until explicitly resumed.

        The flag applies once per loaded definition. Starting the same flow
        again preserves manual changes. Pass False to clear the builder flag.
        """
        if not isinstance(value, bool):
            raise TypeError("initial suspension requires a boolean")
        if value:
            self._spec["initially_suspended"] = True
        else:
            self._spec.pop("initially_suspended", None)
        return self

    def repeat_date(self, name: str, start: str, end: str, *, step: int = 1) -> Self:
        """Run this branch for each date from start to end in YYYYMMDD format."""
        if "repeat" in self._spec:
            raise ValueError("a node supports one repeat")
        if not isinstance(name, str) or not re.fullmatch(r"[A-Za-z0-9_]{1,128}", name):
            raise ValueError("invalid repeat name")
        for value in start, end:
            if not isinstance(value, str) or not re.fullmatch(r"[0-9]{8}", value):
                raise ValueError("expected YYYYMMDD")
            date.fromisoformat(value)
        if start > end or type(step) is not int or not 0 < step < 2**64:
            raise ValueError("invalid repeat range or step")
        self._spec["repeat"] = {
            "type_id": "takler.repeat.date",
            "name": name,
            "start_date": start,
            "end_date": end,
            "step": step,
        }
        return self

    def complete_when(self, expression: str) -> Self:
        """Finish this branch without starting more work once it is idle."""
        return self._condition("complete_trigger", expression)

    def when(self, expression: str):
        return self._condition("trigger", expression)

    def _condition(self, field, expression):
        if not isinstance(expression, str) or not expression.strip():
            raise ValueError("empty trigger")
        previous = self._spec.get(field)
        self._spec[field] = (
            f"({previous}) and ({expression})" if previous else expression
        )
        return self

    def at(self, time: str):
        """Set an HH:MM UTC calendar condition."""
        self._spec.setdefault("times", []).append({"time": time})
        return self

    def event(self, name: str, initial: bool = False):
        self._spec.setdefault("events", []).append(
            {"name": _name(name), "initial_value": initial}
        )
        return self

    def meter(self, name: str, minimum: int = 0, maximum: int = 100):
        self._spec.setdefault("meters", []).append(
            {"name": _name(name), "min_value": minimum, "max_value": maximum}
        )
        return self

    def limit(self, name: str, capacity: int):
        self._spec.setdefault("limits", []).append(
            {"name": _name(name), "limit": capacity}
        )
        return self

    def needs(self, name: str, tokens: int = 1, *, owner: Node | None = None):
        self._spec.setdefault("in_limits", []).append(
            {
                "limit_name": _name(name),
                "tokens": tokens,
                "node_path": owner.path if owner else None,
            }
        )
        return self

    def parameter(self, name: str, value):
        validate_parameter(value)
        self._spec.setdefault("user_parameters", []).append(
            {"name": _name(name), "value": value}
        )
        return self


def validate_parameter(value):
    if value is not None and not isinstance(value, (str, bool, int, float)):
        raise TypeError("expected a scalar parameter")
    if isinstance(value, float) and not math.isfinite(value):
        raise ValueError("a floating-point parameter must be finite")
    validate_data(value)


class Executable(Node):
    """A Python or shell task that can explicitly opt into retries."""

    __slots__ = ()

    def retry(self, max_tries: int) -> Self:
        """Limit delivered attempts per iteration, including the first try."""
        if type(max_tries) is not int or not 1 <= max_tries <= 65535:
            raise ValueError("max_tries must be an integer from 1 to 65535")
        if max_tries == 1:
            self._spec.pop("max_tries", None)
        else:
            self._spec["max_tries"] = max_tries
        return self


class Group(Node):
    def __init__(self, path, spec, bindings, actions):
        super().__init__(path, spec)
        self._bindings = bindings
        self._actions = actions
        self._names = set()

    def _add(self, name, kind, after, action=None, impl=None):
        path = f"{self.path}/{_name(name)}"
        if name in self._names:
            raise ValueError(f"duplicate node {path}")
        spec = {"name": name, "type_id": kind}
        if after is not None:
            trigger = _after(after)
            if trigger:
                spec["trigger"] = trigger
        if impl is not None:
            prior = self._bindings.setdefault(impl.ref.key, impl)
            if prior.target is not impl.target:
                raise ValueError(f"conflicting implementation for {impl.ref.key}")
        self._names.add(name)
        self._spec["children"].append(spec)
        if action is None:
            spec["children"] = []
            return Group(path, spec, self._bindings, self._actions)
        self._actions.append((path, action))
        return (
            Node(path, spec) if action["kind"] == "inline" else Executable(path, spec)
        )

    def group(self, name: str, *, after=None):
        return self._add(name, "takler.container", after)

    def noop(self, name: str, *, after=None):
        """Add an inline task that completes without entering Python."""
        return self._add(name, "takler.task", after, {"kind": "inline"})

    def shell(self, name: str, template, *, after=None):
        """Use a local Shell or reference a command already installed by the server."""
        from .shell import Shell

        if isinstance(template, Shell):
            impl = template._binding()
            ref = impl.ref
        elif isinstance(template, TaskRef):
            impl = None
            ref = template
        else:
            raise TypeError("expected a Shell template or TaskRef")
        action = {"kind": "shell", "implementation": ref.document()}
        return self._add(name, "takler.shell", after, action, impl)

    def task(self, name: str, handler, *, after=None, **inputs):
        """Bind arguments now. Execution starts only after an explicit Begin."""
        impl = None
        if isinstance(handler, TaskRef):
            ref = handler
        else:
            if isinstance(handler, Task):
                if inputs:
                    raise TypeError("provide task inputs on the instance or the class")
                inputs = {
                    field.name: getattr(handler, field.name)
                    for field in fields(handler)
                    if field.init
                }
                handler = type(handler)
            impl = binding(handler)
            ref = impl.ref
            impl.bind_inputs(inputs)
        action = {"kind": "python", "implementation": ref.document(), "inputs": inputs}
        return self._add(name, "takler.task", after, action, impl)


class Flow(Group):
    """Build a workflow independently of a service or a running interpreter thread."""

    def __init__(self, name: str):
        super().__init__(
            f"/{_name(name)}",
            {"type_id": "takler.flow", "name": name, "children": []},
            {},
            [],
        )

    def _document(self, *, local):
        if not local and any(b.ephemeral for b in self._bindings.values()):
            raise ValueError("a local task requires an in-process service")
        # Inputs may contain mutable containers changed since task().
        for _, action in self._actions:
            if action["kind"] == "python":
                validate_data(action["inputs"])
        return {"flow": self._spec, "actions": self._actions}

    def document(self):
        """Return a detached, data-only definition for loading on a registered service."""
        return json.loads(encode(self._document(local=False)))
