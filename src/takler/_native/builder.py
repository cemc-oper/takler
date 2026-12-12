"""Project the local builder in one batch without invoking a codec or a task."""

from __future__ import annotations

import json
from pathlib import PurePath

from takler.core import Bunch, Flow, NodeContainer, NodeStatus, Task, RepeatDate
from takler.core.node import Node
from takler.core.task_node import ensure_synchronous_task
from takler.tasks.shell import ShellScriptTask


def _parameters(node):
    return [
        {
            "name": p.name,
            "value": str(p.value) if isinstance(p.value, PurePath) else p.value,
        }
        for p in node.user_parameters.values()
    ]


class Layout:
    """The original objects stay in preorder. Only scheduling fields cross to Rust."""

    def __init__(self, bunch: Bunch, flows=None):
        if flows is None:
            flows = bunch.flows
        self.nodes = []
        self.previous = []
        self.fields = []
        self.causes = [cause.value for cause in bunch.server_state.halt_causes]
        self.stopping = bunch._service_stopping
        self.deferred = []
        self.paths = []
        self._seen = set()
        self.calendar_hooks = set()
        self.hooks = []
        root = {
            "name": bunch.name,
            "type_id": "takler.bunch",
            "flows": [self._project(f, "") for f in flows.values()],
        }
        if bunch.user_parameters:
            root["user_parameters"] = _parameters(bunch)
        self.definition = {
            "kind": "takler.definition",
            "schema_version": 1,
            "root": root,
        }

    def _project(self, n, parent):
        if id(n) in self._seen:
            raise ValueError("a node can only occur once in a Bunch")
        self._seen.add(id(n))
        index = len(self.nodes)
        path = parent + "/" + n.name
        self.paths.append(path)
        self.nodes.append(n)
        expected = Task if isinstance(n, Task) else NodeContainer
        if any(
            name in vars(n)
            or getattr(type(n), name, None) is not getattr(expected, name)
            for name in ("resolve_dependencies", "check_dependencies")
        ):
            self.hooks.append(index)
        if type(n).calendar_changed not in (
            Node.calendar_changed,
            NodeContainer.calendar_changed,
        ):
            self.calendar_hooks.add(path.split("/", 2)[1])
        row = {"name": n.name}
        if isinstance(n, Task):
            ensure_synchronous_task(n)
            if isinstance(n, ShellScriptTask):
                row["type_id"] = "takler.shell"
                if n.script_path is not None:
                    row["script_path"] = str(n.script_path)
            else:
                row["type_id"] = "takler.task"
        elif isinstance(n, NodeContainer):
            row["type_id"] = (
                "takler.flow" if isinstance(n, Flow) else "takler.container"
            )
        else:
            raise TypeError("expected a Flow, NodeContainer or Task")
        if n.user_parameters:
            row["user_parameters"] = _parameters(n)
        if n.default_node_status is not NodeStatus.queued:
            row["default_node_status"] = n.default_node_status.name
        for complete, expr in (
            (False, n.trigger_expression),
            (True, n.complete_trigger_expression),
        ):
            if expr is None:
                continue
            if expr.ast is None:
                self.deferred.append((index, complete, expr.expression_str))
            else:
                row["complete_trigger" if complete else "trigger"] = expr.expression_str
        if n.events:
            row["events"] = [
                {"name": e.name, "initial_value": e.initial_value} for e in n.events
            ]
        if n.meters:
            row["meters"] = [
                {"name": m.name, "min_value": m.min_value, "max_value": m.max_value}
                for m in n.meters
            ]
        if n.limits:
            row["limits"] = [
                {"name": limit.name, "limit": limit.limit} for limit in n.limits
            ]
        if n.in_limit_manager.in_limit_list:
            row["in_limits"] = [
                {
                    "limit_name": i.limit_name,
                    "node_path": i.node_path,
                    "tokens": i.tokens,
                }
                for i in n.in_limit_manager.in_limit_list
            ]
        if n.times:
            row["times"] = [
                {"time": t.time.isoformat(timespec="minutes")} for t in n.times
            ]
        if n.repeat is not None:
            r = n.repeat.r
            if not isinstance(r, RepeatDate):
                raise TypeError("unregistered repeat")
            row["repeat"] = {
                "type_id": "takler.repeat.date",
                "name": r.name,
                "start_date": f"{r.start:08d}",
                "end_date": f"{r.end:08d}",
                "step": r.step,
            }
        if n.children:
            row["children"] = [self._project(child, path) for child in n.children]
        return row

    def encode(self):
        return json.dumps(
            {
                "definition": self.definition,
                "deferred": self.deferred,
                "previous": self.previous,
                "fields": self.fields,
                "hooks": self.hooks,
                "causes": self.causes,
                "stopping": self.stopping,
            },
            separators=(",", ":"),
            ensure_ascii=False,
            allow_nan=False,
        ).encode()
