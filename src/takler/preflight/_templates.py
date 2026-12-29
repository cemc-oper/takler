"""Strict rendering for a bounded, data-only subset of the Shell templates."""

import os
from pathlib import Path
import shlex

from jinja2 import (
    DictLoader,
    Environment,
    StrictUndefined,
    TemplateError,
    UndefinedError,
    nodes,
)

from takler.tasks.shell.constant import (
    DEFAULT_TAKLER_SHELL_JOB_CMD,
    JOB_SCRIPT_EXTENSION,
    TAKLER_INCLUDE,
    TAKLER_JOB,
    TAKLER_JOBOUT,
    TAKLER_JOB_INFO_SUFFIX,
    TAKLER_SCRIPT,
    TAKLER_SHELL_JOB_CMD,
)
from takler.tasks.shell.shell_render import (
    MAX_JOB_SCRIPT_BYTES,
    MAX_SUBMIT_COMMAND_BYTES,
    MAX_TEMPLATE_BYTES,
)

from ._report import Issue, JobCheck


_ATTEMPT = "00000000-0000-0000-0000-000000000000"
# Count every occurrence, including a repeated include already in memory.
_MAX_DEPTH = 32
_MAX_READS = 128
_MAX_SOURCE = 8 * MAX_TEMPLATE_BYTES
_MAX_OUTPUTS = 8192


def _quote(value):
    return shlex.quote(str(value))


class _Preview:
    def __init__(self, sources, values):
        self.sources = sources
        self.values = values
        self.used = set()
        self.text = {}
        self.loaded = {}
        self.env = Environment(loader=DictLoader(self.text), undefined=StrictUndefined)
        self.reserved = frozenset(self.env.globals) | {"self"}
        self.env.globals.clear()
        self.directories = []
        self.reads = self.source_bytes = self.outputs = 0

    def _value(self, expr, command, *, optional=False, quoted=False):
        if isinstance(expr, nodes.Name):
            if expr.name in self.reserved and expr.name not in self.values:
                raise Issue("unsupported_expression", expr.lineno, unverified=True)
            self.used.add(expr.name)
            if expr.name in self.values:
                value = self.values[expr.name]
                if value is None:
                    raise Issue("missing_parameter", expr.lineno)
                if isinstance(value, str) and len(value) > MAX_JOB_SCRIPT_BYTES:
                    raise Issue(
                        "command_too_large" if command else "script_too_large",
                        expr.lineno,
                    )
            elif not optional:
                raise Issue("undefined", expr.lineno)
            return
        if isinstance(expr, (nodes.TemplateData, nodes.Const)):
            if isinstance(expr, nodes.Const) and expr.value is None:
                raise Issue("missing_parameter", expr.lineno)
            return
        if isinstance(expr, nodes.Filter) and not (
            expr.kwargs or expr.dyn_args or expr.dyn_kwargs
        ):
            if expr.name == "shquote":
                if not command or expr.args or quoted:
                    raise Issue("invalid_filter", expr.lineno)
                return self._value(expr.node, command, quoted=True)
            if (
                expr.name in ("default", "d")
                and len(expr.args) in (1, 2)
                and all(
                    isinstance(arg, nodes.Const) and arg.value is not None
                    for arg in expr.args
                )
                and (len(expr.args) == 1 or type(expr.args[1].value) is bool)
            ):
                return self._value(expr.node, command, optional=True, quoted=quoted)
        raise Issue("unsupported_expression", expr.lineno, unverified=True)

    def _validate(self, source, *, command=False, ancestors=()):
        # Validate the whole static include graph before compiling any template.
        for item in self.env.parse(source).body:
            if isinstance(item, nodes.Output):
                self.outputs += len(item.nodes)
                if self.outputs > _MAX_OUTPUTS:
                    raise Issue("template_complexity", item.lineno, unverified=True)
                for expr in item.nodes:
                    self._value(expr, command)
            elif (
                not command
                and isinstance(item, nodes.Include)
                and isinstance(item.template, nodes.Const)
                and type(item.template.value) is str
                and item.with_context
                and not item.ignore_missing
            ):
                self._include(item.template.value, ancestors)
            else:
                raise Issue("unsupported_statement", item.lineno, unverified=True)

    def _include(self, name, ancestors):
        self.reads += 1
        if self.reads > _MAX_READS or len(ancestors) >= _MAX_DEPTH:
            raise Issue("include_budget", unverified=True)
        if name not in self.loaded:
            self.loaded[name] = self.sources.read(name, self.directories)
        identity, source, size = self.loaded[name]
        if identity in ancestors:
            raise Issue("include_cycle")
        self.source_bytes += size
        if self.source_bytes > _MAX_SOURCE:
            raise Issue("include_budget", unverified=True)
        self.text[name] = source
        self._validate(source, ancestors=(*ancestors, identity))

    def _count(self, template, *, command=False):
        limit = MAX_SUBMIT_COMMAND_BYTES if command else MAX_JOB_SCRIPT_BYTES
        total = 0
        content = False
        for part in template.generate(**self.values):
            if "\0" in part:
                raise Issue("invalid_text")
            total += len(part.encode("utf-8"))
            if total > limit:
                raise Issue("command_too_large" if command else "script_too_large")
            content |= bool(part.strip())
        if not content:
            raise Issue("empty_command" if command else "empty_script")
        return total

    def script(self, path, includes):
        self.directories = [path.parent, *includes]
        self._include(path.name, ())
        return self._count(self.env.get_template(path.name))

    def command(self, source):
        if type(source) is not str or not source:
            raise Issue("missing_parameter")
        if len(source.encode("utf-8")) > MAX_TEMPLATE_BYTES:
            raise Issue("template_too_large")
        self.env.filters["shquote"] = _quote
        self._validate(source, command=True)
        return self._count(self.env.from_string(source), command=True)


def _artifacts(task, home, findings):
    paths = {}
    for name, prefix in ((TAKLER_JOB, JOB_SCRIPT_EXTENSION), (TAKLER_JOBOUT, "")):
        param = task._artifact_override(name)
        if param is None:
            value = f"{home}{task.node_path}.{prefix}{_ATTEMPT}"
        else:
            value = param.value
            if (
                type(value) is not str
                or value.count("{attempt_id}") != 1
                or "\0" in value
            ):
                findings.add(task.node_path, name, Issue("invalid_override"))
                return None
            value = value.replace("{attempt_id}", _ATTEMPT)
        # Lexical only. Do not stat or resolve hypothetical output directories.
        paths[name] = os.path.abspath(value)
    job, output = paths[TAKLER_JOB], paths[TAKLER_JOBOUT]
    try:
        suffix = task._job_info_suffix()
    except ValueError:
        findings.add(task.node_path, TAKLER_JOB_INFO_SUFFIX, Issue("invalid_override"))
        return None
    if job == output or (suffix and output == job + suffix):
        findings.add(task.node_path, TAKLER_JOBOUT, Issue("artifact_collision"))
        return None
    return paths


def _parameters(task, findings):
    params = task.parameters()
    if "self" in params:
        # Jinja passes parameters as keywords to the bound generate method.
        findings.add(task.node_path, "user_parameters", Issue("invalid_parameter"))
        return None
    values = {key: p.value for key, p in params.items()}
    home = values.get("TAKLER_HOME")
    if type(home) is not str or not home or "\0" in home:
        findings.add(task.node_path, "TAKLER_HOME", Issue("missing_parameter"))
        return None
    command = values.get(TAKLER_SHELL_JOB_CMD, DEFAULT_TAKLER_SHELL_JOB_CMD)
    if type(command) is str and len(command) > MAX_TEMPLATE_BYTES:
        findings.add(task.node_path, TAKLER_SHELL_JOB_CMD, Issue("template_too_large"))
        return None
    placeholders = _artifacts(task, home, findings)
    if placeholders is None:
        return None
    for key, value in (
        ("TASK", task.name),
        ("TAKLER_NAME", task.node_path),
        ("TAKLER_TRY_NO", 1),
        ("TAKLER_PASS", "p" * 43),
        ("TAKLER_RID", "12345"),
        ("TAKLER_ATTEMPT_ID", _ATTEMPT),
    ):
        if params[key] is task.find_generated_parameter(key):
            placeholders[key] = value
    flow = task.get_flow()
    for key, value in (("DATE", "2000-01-01"), ("TIME", "00:00")):
        if params[key] is flow.generated_parameters.find_parameter(key):
            placeholders[key] = value
    values.update(placeholders)
    if params[TAKLER_SCRIPT] is task.shell_generated_parameters.takler_script:
        values[TAKLER_SCRIPT] = task.script_path
    assumptions = set(placeholders) | {"TAKLER_HOST", "TAKLER_PORT"}
    owner = task
    while owner is not None:
        if owner.repeat is not None:
            name = owner.repeat.r.name
            if name in params and params[name] is not task._artifact_override(name):
                assumptions.add(name)
        owner = owner.parent
    if task._artifact_override("TAKLER_HOME") is None:
        assumptions.add("TAKLER_HOME")
    return values, assumptions, command


def check_job(task, sources, findings):
    params = _parameters(task, findings)
    if params is None:
        return None
    values, assumptions, command = params
    preview = _Preview(sources, values)
    field = TAKLER_SCRIPT
    script_size = command_size = None
    try:
        path = values.get(TAKLER_SCRIPT)
        if type(path) is not str or not path:
            raise Issue("missing_parameter")
        script = sources.checked(Path(path))
        field = TAKLER_INCLUDE
        includes = []
        if field in values:
            if type(values[field]) is not str:
                raise Issue("invalid_path")
            includes = [
                sources.checked(item) for item in values[field].split(os.pathsep)
            ]
        field = "template"
        script_size = preview.script(script, includes)
    except Issue as exc:
        findings.add(task.node_path, field, exc)
    except (TemplateError, ValueError, RecursionError, OverflowError) as exc:
        findings.add(task.node_path, field, _template_issue(exc))
    try:
        command_size = preview.command(command)
    except Issue as exc:
        findings.add(task.node_path, TAKLER_SHELL_JOB_CMD, exc)
    except (TemplateError, ValueError, RecursionError, OverflowError) as exc:
        findings.add(task.node_path, TAKLER_SHELL_JOB_CMD, _template_issue(exc))
    if script_size is None or command_size is None:
        return None
    return JobCheck(
        task.node_path,
        script_size,
        command_size,
        tuple(sorted(assumptions & preview.used)),
    )


def _template_issue(exc):
    if isinstance(exc, RecursionError):
        return Issue("template_complexity", unverified=True)
    code = "undefined" if isinstance(exc, UndefinedError) else "template_syntax"
    return Issue(code, getattr(exc, "lineno", None))
