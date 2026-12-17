"""Project the local builder in one batch without invoking a codec or a task."""

from __future__ import annotations

import json

from takler.core import Bunch, Flow, NodeContainer, NodeStatus, Task, RepeatDate
from takler.core.node import Node
from takler.tasks.shell import ShellScriptTask
from takler.serialization.definition import _parameters


class Layout:
    """The original objects stay in preorder. Only scheduling fields cross to Rust."""

    def __init__(self, bunch: Bunch, flows=None, *, bind_flows=()):
        if flows is None:
            flows = bunch.flows
        self.nodes = []
        self.previous = []
        self.fields = []
        self.causes = [cause.value for cause in bunch.server_state.halt_causes]
        self.stopping = bunch._service_stopping
        self.halted = bunch.server_state.status.value == "halted"
        self.deferred = []
        self.bind_flows = bind_flows
        self.validated_expressions = []
        self.paths = []
        self._seen = set()
        self.calendar_hooks = set()
        self.builtin_nodes = type(bunch) is Bunch
        self.hooks = []
        self.pools = [(limit.name, limit.limit) for limit in bunch.limits]
        self.usage = []
        self.flat = []
        # Store parent indexes instead of recursing. Use the standard nested
        # definition for shallow trees and a flat private layout for deep ones.
        rows = []
        pending = [(flow, None, 0) for flow in reversed(flows.values())]
        deepest = 0
        while pending:
            n, parent, depth = pending.pop()
            if (
                parent is None
                and not isinstance(n, Flow)
                and all(
                    callable(getattr(n, name, None))
                    for name in ("resolve_dependencies", "update_calendar")
                )
            ):
                self.builtin_nodes = False
                continue
            index = len(rows)
            row = self._project(n, self.paths[parent] if parent is not None else "")
            rows.append((parent, row))
            deepest = max(depth, deepest)
            pending.extend((child, index, depth + 1) for child in reversed(n.children))
        root = {
            "name": bunch.name,
            "type_id": "takler.bunch",
            "flows": [],
        }
        if deepest >= 45:
            self.flat = rows
        else:
            for parent, row in rows:
                if parent is None:
                    root["flows"].append(row)
                else:
                    rows[parent][1].setdefault("children", []).append(row)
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
        if type(n) not in (Flow, NodeContainer, Task, ShellScriptTask):
            self.builtin_nodes = False
        expected = Task if isinstance(n, Task) else NodeContainer
        if any(
            name in vars(n)
            or getattr(type(n), name, None) is not getattr(expected, name)
            for name in ("resolve_dependencies", "check_dependencies")
        ):
            self.hooks.append(index)
        if "calendar_changed" in vars(n) or type(n).calendar_changed not in (
            Node.calendar_changed,
            NodeContainer.calendar_changed,
        ):
            self.calendar_hooks.add(path.split("/", 2)[1])
        row = {"name": n.name}
        if isinstance(n, Task):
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
            if self.bind_flows and path.split("/", 2)[1] in self.bind_flows:
                # A complete batch can resolve absolute paths across its flows.
                # Leave all Python expression caches alone until Rust accepts it.
                self.validated_expressions.append((expr, n))
            elif "_validated_owner" not in vars(expr) and expr.ast is None:
                self.deferred.append((index, complete, expr.expression_str))
                continue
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
        return row

    def encode(self):
        return json.dumps(
            {
                "definition": self.definition,
                "flat": self.flat,
                "usage": self.usage,
                "pools": self.pools,
                "deferred": self.deferred,
                "previous": self.previous,
                "fields": self.fields,
                "hooks": self.hooks,
                "causes": self.causes,
                "stopping": self.stopping,
                "halted": self.halted,
            },
            separators=(",", ":"),
            ensure_ascii=False,
            allow_nan=False,
        ).encode()
