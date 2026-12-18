"""Strict shape checks for compact Monitor v1 records, without a scheduler."""

from __future__ import annotations

import json
import math

from takler.protocol import monitor_v1 as wire
from takler.protocol.query_v1 import KINDS, STATUSES, valid_path, valid_utc
from takler.protocol.wire import WireError, strict_json


BUILTINS = {
    "takler.bunch": "bunch",
    "takler.flow": "flow",
    "takler.container": "container",
    "takler.task": "task",
    "takler.shell": "task",
}
PRIVATE_KEYS = {
    "job_password",
    "password",
    "secret",
    "auth",
    "runtime_data",
    "type_data",
}
REASONS = frozenset(
    {
        "time",
        "dependency",
        "limit",
        "completion",
        "checked",
        "local_capacity",
        "registered",
        "spawned",
        "command_succeeded",
        "not_started",
        "submission_unknown",
        "init",
        "failed",
    }
)
GUARDS = frozenset(
    {None, "not_begun", "ancestor_suspended", "service_halt", "recovery_halt"}
)
SERVICE_FIELDS = {
    "flag",
    "message",
    "status",
    "status_reason",
    "halt_causes",
    "last_checkpoint_at",
    "restore_summary",
    "generated_defaults",
}
CALENDAR_FIELDS = {
    "initial_time",
    "flow_time",
    "duration",
    "increment",
    "initial_real_time",
    "last_real_time",
}
_TEXT = (str, type(None))


def check(condition, reason="invalid monitor record"):
    if not condition:
        raise WireError(reason)


def parse(line):
    check(len(line) <= wire.MAX_RECORD_BYTES, "record too large")
    item = strict_json(line)
    check(type(item) is list and len(item) == 4)
    if len(line) > wire.MAX_FIELD_BYTES:
        stack = [item]
        while stack:
            value = stack.pop()
            if type(value) is list:
                stack.extend(value)
            elif type(value) is dict:
                stack.extend(value)
                stack.extend(value.values())
            elif type(value) is str:
                check(len(value.encode()) <= wire.MAX_FIELD_BYTES, "field too large")
    return item


def parent(path: str) -> str | None:
    return None if path == "/" else path.rpartition("/")[0] or "/"


def path_in(path, scope, depth):
    check(type(path) is str and len(path.encode()) <= 4096)
    valid_path(path)
    check(scope == "/" or path == scope or path.startswith(scope + "/"), "wrong scope")
    check(
        depth is None
        or path.rstrip("/").count("/") - scope.rstrip("/").count("/") <= depth,
        "wrong depth",
    )


def _scalar(value):
    return (
        value is None
        or type(value) in (bool, int, str)
        or (type(value) is float and math.isfinite(value))
    )


def _parameters(values, source=None):
    check(type(values) is list)
    if not values:
        return
    names = set()
    for entry in values:
        if source is None:
            check(type(entry) is list and len(entry) == 3)
            name, value, redacted = entry
        else:
            check(type(entry) is dict and entry["source_path"] == source)
            name, value, redacted = entry["name"], entry.get("value"), entry["redacted"]
            check(
                entry.keys()
                == (
                    {"source_path", "name", "redacted"}
                    if redacted
                    else {"source_path", "name", "redacted", "value"}
                )
            )
        check(
            type(name) is str and name and name not in names and type(redacted) is bool
        )
        check(value is None if redacted else _scalar(value))
        names.add(name)


def context(ancestors, service, guard, groups, scope):
    check(type(ancestors) is list and guard in GUARDS)
    expected = parent(scope) if "parameters" in groups else None
    for row in ancestors:
        check(
            type(row) is dict
            and row.keys() == {"source_path", "user", "generated"}
            and expected is not None
            and row["source_path"] == expected
        )
        _parameters(row["user"], expected)
        _parameters(row["generated"], expected)
        expected = parent(expected)
    check(expected is None, "missing ancestor")
    if "service" not in groups:
        check(service is None)
        return
    check(type(service) is dict and service.keys() == SERVICE_FIELDS)
    check(
        type(service["flag"]) is int
        and service["status"] in ("running", "halted")
        and type(service["message"]) in _TEXT
        and type(service["status_reason"]) in _TEXT
        and type(service["last_checkpoint_at"]) in _TEXT
        and type(service["halt_causes"]) is list
        and all(type(x) is str for x in service["halt_causes"])
        and type(service["restore_summary"]) in (dict, type(None))
    )
    if service["restore_summary"] is not None:
        json.dumps(service["restore_summary"], allow_nan=False)
    _parameters(service["generated_defaults"], "/")
    check(
        (guard in {"service_halt", "recovery_halt"}) == (service["status"] == "halted")
    )


def _rows(values, fields):
    check(type(values) is list)
    for value in values:
        check(type(value) is dict and value.keys() == fields.keys())
        for key, kind in fields.items():
            check(
                type(value[key]) is kind
                if type(kind) is type
                else type(value[key]) in kind
            )


_EVENT = dict(name=str, initial_value=bool)
_METER = dict(name=str, min_value=int, max_value=int)
_LIMIT = dict(name=str, limit=int)
_CLAIM = dict(limit_name=str, node_path=_TEXT, tokens=int)
_REPEAT = dict(type_id=str, name=str, start_date=str, end_date=str, step=int)
_LIVE_REPEAT = dict(name=str, start_date=str, end_date=str, step=int, value=int)
_LIVE_EVENT = dict(name=str, value=bool)
_LIVE_METER = dict(_METER, value=int)
_LIVE_LIMIT = dict(_LIMIT, value=int)


def _definition(fields, root):
    check(len(fields) == 9)
    check(
        type(fields[0]) in _TEXT
        and type(fields[1]) in _TEXT
        and type(fields[2]) in _TEXT
    )
    if root and fields[3:] == [None] * 6:
        return
    _rows(fields[3], {"time": str})
    if fields[4] is not None:
        _rows([fields[4]], _REPEAT)
    _rows(fields[5], _EVENT)
    _rows(fields[6], _METER)
    _rows(fields[7], _LIMIT)
    _rows(fields[8], _CLAIM)


def _runtime(values, summary):
    check(len(values) == 22)
    check(values[14] == summary[3] and values[4] == summary[6], "runtime identity")
    check(
        type(values[0]) in (bool, type(None))
        and type(values[2]) in _TEXT
        and (values[3] is None or type(values[3]) is int and values[3] >= 0)
        and all(type(v) in _TEXT for v in values[5:10])
    )
    if values[1] is not None:
        calendar = values[1]
        check(type(calendar) is dict and calendar.keys() == CALENDAR_FIELDS)
        for name, value in calendar.items():
            if name in ("duration", "increment"):
                check(
                    value is None
                    or type(value) in (int, float)
                    and math.isfinite(value)
                )
            else:
                check(type(value) in _TEXT)
    _rows(values[10], _LIVE_EVENT)
    _rows(values[11], _LIVE_METER)
    _rows(values[12], _LIVE_LIMIT)
    if values[13] is not None:
        check(type(values[13]) is dict and values[13].keys() == {"r"})
        _rows([values[13]["r"]], _LIVE_REPEAT)
        check(values[13]["r"]["value"] == values[19])
    for pos, kind in ((15, bool), (16, int), (17, dict), (18, bool)):
        mapping = values[pos]
        check(type(mapping) is dict)
        if mapping:
            check(all(type(v) is kind for v in mapping.values()))
    for item in values[17].values():
        check(
            item.keys() == {"value", "node_paths"}
            and type(item["value"]) is int
            and type(item["node_paths"]) is list
            and all(type(p) is str for p in item["node_paths"])
        )
    check(
        type(values[19]) in (int, type(None))
        and type(values[20]) is bool
        and type(values[21]) is bool
    )
    if any(values[10:13]) or any(values[15:18]):
        for items, mapping in zip(values[10:13], values[15:18], strict=True):
            check(
                len(items) == len(mapping)
                and {item["name"] for item in items} == mapping.keys()
            )
            for item in items:
                actual = mapping[item["name"]]
                check(
                    item["value"]
                    == (actual["value"] if type(actual) is dict else actual)
                )
    return values[9] is not None


def _artifacts(fields, kind):
    check(
        len(fields) == 4 and type(fields[2]) in _TEXT and fields[3] is (kind != "task")
    )
    for ref in fields[:2]:
        if ref is not None:
            check(
                type(ref) is dict
                and ref.keys() == {"origin", "path"}
                and type(ref["path"]) is str
                and ref["origin"] in ("current", "anticipated")
            )


def validate(packed, fact, extension, groups, target):
    check(type(packed) is list and len(packed) == 5)
    path, physical_parent, children, summary, values = packed
    check(physical_parent == parent(path), "wrong parent")
    check(type(children) is list and type(summary) is list and len(summary) == 7)
    name, kind, type_id, status, suspended, generation, attempt = summary
    check(
        type(name) is str
        and (path == "/" or path.rpartition("/")[2] == name)
        and kind in KINDS
        and type(type_id) is str
        and type_id
        and status in STATUSES
        and type(suspended) is bool
    )
    check(
        (path == "/") == (kind == "bunch")
        and (physical_parent == "/") == (kind == "flow")
        and (kind != "task" or not children)
    )
    check(
        (type(generation) is str and generation)
        if kind in {"task", "flow"}
        else generation is None,
        "invalid generation",
    )
    check(
        attempt is None or (kind == "task" and type(attempt) is str and attempt),
        "invalid attempt",
    )
    check(type(values) is list and len(values) == len(groups))
    unknown = False
    for key, fields in zip(groups, values, strict=True):
        check(type(fields) is list)
        if key == "definition":
            _definition(fields, path == "/")
        elif key == "runtime":
            unknown = _runtime(fields, summary)
        elif key == "parameters":
            check(len(fields) == 2)
            _parameters(fields[0])
            _parameters(fields[1])
        else:
            _artifacts(fields, kind)
    if fact is not None:
        check(
            type(fact) is list
            and len(fact) == 4
            and fact[0] in REASONS
            and type(fact[1]) is int
            and 0 < fact[1] <= target
            and type(fact[2]) is str
            and type(fact[3]) in (bool, type(None))
        )
        valid_utc(fact[2])
    if type_id in BUILTINS:
        check(BUILTINS[type_id] == kind and extension is None)
    elif "runtime" in groups:
        check(extension is not None)
    if extension is not None:
        check(
            "runtime" in groups
            and type(extension) is dict
            and extension
            and all(
                k.isidentifier() and k.lower() not in PRIVATE_KEYS and _scalar(v)
                for k, v in extension.items()
            )
        )
    return unknown
