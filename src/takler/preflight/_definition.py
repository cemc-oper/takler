"""Project builtins only, then validate an unregistered copy without beginning it."""

from datetime import date, time, timedelta
import hashlib
import json
from pathlib import PosixPath, PurePosixPath, PureWindowsPath, WindowsPath
import re

from takler.core import (
    Bunch,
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
    Task,
    TimeAttribute,
)
from takler.core.expression import Expression
from takler.core.expression_ast import AstNodePath, AstRoot, AstVariablePath
from takler.core.limit import InLimitManager
from takler.schema import definition as schema
from takler.serialization import builtin_registry
from takler.serialization.builder import _construct, walk
from takler.serialization.definition import _project, _parameters
from takler.serialization.registry import using_registry
from takler.tasks.shell import ShellScriptTask

from ._report import Findings, Issue

PATHS = (PosixPath, WindowsPath, PurePosixPath, PureWindowsPath)
_SCALARS = (str, int, float, bool, type(None))
_MODELS = tuple(
    cls
    for cls in vars(schema).values()
    if type(cls) is type(schema.DefinitionDocument)
    and issubclass(cls, schema.DefinitionModel)
)


def _require(value, *allowed):
    # Reject subclasses before invoking user-defined coercion or validators.
    if not any(type(value) is cls for cls in allowed):
        raise Issue("unsupported_type", unverified=True)


def _plain(value):
    """Do not run a serializer or validator registered by an extension."""
    if any(type(value) is cls for cls in _MODELS):
        value = vars(value)
    if type(value) is dict:
        for key in value:
            _require(key, str)
        return {key: _plain(item) for key, item in value.items()}
    if type(value) is list:
        return [_plain(item) for item in value]
    _require(value, *_SCALARS)
    return value


def _guard_parameters(node):
    _require(node.user_parameters, dict)
    for parameter in node.user_parameters.values():
        _require(parameter, Parameter)
        _require(parameter.name, str)
        _require(parameter.value, *_SCALARS, *PATHS)


def _guard(node, seen):
    _require(node, Bunch, Flow, NodeContainer, Task, ShellScriptTask)
    if id(node) in seen:
        raise Issue("invalid_structure")
    seen.add(id(node))
    _require(node.name, str)
    _require(node.default_node_status, NodeStatus)
    _guard_parameters(node)
    _require(node.children, list)
    _require(node.in_limit_manager, InLimitManager)
    for items, kind in (
        (node.events, Event),
        (node.meters, Meter),
        (node.limits, Limit),
        (node.in_limit_manager.in_limit_list, InLimit),
        (node.times, TimeAttribute),
    ):
        _require(items, list)
        for item in items:
            _require(item, kind)
    for attr in node.times:
        _require(attr.time, time)
    for expr in (node.trigger_expression, node.complete_trigger_expression):
        _require(expr, type(None), Expression)
    if node.repeat is not None:
        _require(node.repeat, Repeat)
        repeat = node.repeat.r
        _require(repeat, RepeatDate)
        _require(repeat.start_date, date)
        _require(repeat.end_date, date)
        _require(repeat.step_day, timedelta)
    if type(node) is ShellScriptTask:
        _require(node.script_path, type(None), str, *PATHS)
    if type(node) is Bunch:
        _require(node.flows, dict)
        for flow in node.flows.values():
            _guard(flow, seen)
    for child in node.children:
        _guard(child, seen)


def _payload(source):
    if type(source) is Flow or type(source) is Bunch:
        _guard(source, set())
        root = _project(source, "$.root")
        if type(source) is Flow and source.bunch is not None:
            # Only inherit explicit root parameters, never a live server address
            # or definitions of other Flows that were not supplied for checking.
            _require(source.bunch, Bunch)
            _guard_parameters(source.bunch)
            if source.bunch.user_parameters:
                root = dict(
                    type_id="takler.bunch",
                    name="",
                    flows=[root],
                    user_parameters=_parameters(source.bunch),
                )
        return _plain(dict(kind="takler.definition", schema_version=1, root=root))
    if type(source) is str or type(source) is bytes:
        return schema._decode_json(source)
    _require(source, dict, schema.DefinitionDocument)
    return _plain(source)


def _location(data, path):
    """Only expose known field names and valid workflow path components."""
    current = data.get("root") if type(data) is dict else None
    names = []

    def append_name(item):
        if type(item) is dict and item.get("type_id") != "takler.bunch":
            name = item.get("name")
            if (
                type(name) is str
                and name not in (".", "..")
                and re.fullmatch(r"[\w.-]{1,255}", name)
            ):
                names.append(name)

    append_name(current)
    for branch, index in re.findall(r"\.(flows|children)(?:\.|\[)(\d+)", path):
        children = current.get(branch) if type(current) is dict else None
        if type(children) is not list or int(index) >= len(children):
            break
        current = children[int(index)]
        append_name(current)
    field = "definition"
    for key in (
        "type_id",
        "user_parameters",
        "events",
        "meters",
        "times",
        "repeat",
        "limits",
        "in_limits",
        "trigger",
        "complete_trigger",
        "script_path",
    ):
        if key in path.split("."):
            field = key
    return "/" + "/".join(names), field, current


def inspect_definition(source, findings: Findings):
    registry = builtin_registry()
    data = None
    try:
        with using_registry(registry):
            data = _payload(source)
            document = schema.parse_definition(data)
            canonical = json.dumps(
                document.model_dump(mode="json"),
                sort_keys=True,
                separators=(",", ":"),
                allow_nan=False,
            ).encode()
            digest = hashlib.sha256(canonical).hexdigest()
            root = document.root
            context = Bunch()
            if isinstance(root, schema.BunchDefinition):
                for item in root.user_parameters:
                    context.add_parameter(Parameter(item.name, item.value))
                flows = root.flows
            else:
                flows = [root]
            # Bunch.add_flow would allocate a real definition generation.
            for item in flows:
                flow = _construct(item, registry)
                context.flows[flow.name] = flow
                flow.bunch = context
        nodes = {
            node.node_path: node
            for flow in context.flows.values()
            for node in walk(flow)
        }
        _references(nodes, context, findings)
        return digest, nodes
    except schema.DefinitionError as exc:
        node, field, target = _location(data, exc.document_path)
        tag = target.get("type_id") if type(target) is dict else None
        extension = (
            exc.code == "unknown_type"
            and type(tag) is str
            and not tag.startswith("takler.")
        )
        findings.add(node, field, Issue(exc.code, unverified=extension))
    except Issue as exc:
        findings.add("/", "definition", exc)
    except (
        AttributeError,
        TypeError,
        ValueError,
        OverflowError,
        RecursionError,
        RuntimeError,
    ):
        findings.add("/", "definition", Issue("invalid_definition"))
    return None, {}


def _references(nodes, context, findings):
    for node in nodes.values():

        def resolve(path):
            if (
                not path
                or path == "/"
                or "//" in path
                or path.endswith("/")
                or ":" in path
                or "\0" in path
            ):
                raise Issue("invalid_reference")
            if path.startswith("/"):
                if any(part in {".", ".."} for part in path.split("/")):
                    raise Issue("invalid_reference")
                if path.split("/")[1] not in context.flows:
                    raise Issue("external_reference", unverified=True)
                target = nodes.get(path)
            else:
                try:
                    target = node.find_node(path)
                except IndexError:
                    raise Issue("invalid_reference") from None
            if target is None:
                raise Issue("unresolved_reference")
            return target

        for field, expr in (
            ("trigger", node.trigger_expression),
            ("complete_trigger", node.complete_trigger_expression),
        ):
            if expr is None:
                continue
            if len(expr.expression_str.encode("utf-8")) > 16384:
                findings.add(
                    node.node_path,
                    field,
                    Issue("expression_complexity", unverified=True),
                )
                continue
            try:
                expr.parse_expression()
            except Exception:
                findings.add(node.node_path, field, Issue("expression_syntax"))
                continue
            stack = [expr.ast]
            while stack:
                term = stack.pop()
                try:
                    if isinstance(term, AstRoot):
                        stack.extend((term.right, term.left))
                    elif isinstance(term, AstVariablePath):
                        target = resolve(term.node.node_path)
                        if target.find_variable(term.variable_name) is None:
                            raise Issue("unresolved_reference")
                    elif isinstance(term, AstNodePath):
                        resolve(term.node_path)
                except Issue as exc:
                    findings.add(node.node_path, field, exc)

        for index, claim in enumerate(node.in_limit_manager.in_limit_list):
            try:
                if claim.node_path is None:
                    limit = node.find_limit_up(claim.limit_name)
                else:
                    limit = resolve(claim.node_path).find_limit(claim.limit_name)
                if limit is None:
                    raise Issue("unresolved_reference")
                if claim.tokens > limit.limit:
                    raise Issue("invalid_reference")
            except Issue as exc:
                findings.add(node.node_path, f"in_limits[{index}]", exc)
