"""Capture public summary node and generation validation from QueryDocument v1."""

import json
from pathlib import Path

from takler.protocol.query_v1 import PageReply


def samples():
    node = dict(
        path="/流/run",
        node_kind="task",
        type_id="takler.task",
        status="submitted",
        suspended=False,
    )
    yield "valid", [node], {"/流": "g"}
    yield (
        "in flight",
        [dict(node, attempt_id="a", submission_unknown=True)],
        {"/流": "g"},
    )
    yield "root", [dict(node, path="/", node_kind="bunch")], {}
    yield "duplicates", [node, node], {"/流": "g"}
    for change in [
        {"path": "/流/."},
        {"path": "/流//run"},
        {"path": "relative"},
        {"path": "/流/\t"},
        {"node_kind": "job"},
        {"type_id": ""},
        {"status": "ok"},
        {"suspended": 1},
        {"attempt_id": ""},
        {"node_kind": "flow", "attempt_id": "a"},
        {"submission_unknown": True},
        {"attempt_id": "x", "submission_unknown": False},
        {"status": "active", "attempt_id": "x", "submission_unknown": True},
        {"other": None},
    ]:
        yield repr(change), [dict(node, **change)], {"/流": "g"}
    for gs in [{}, {"/流": ""}, {"/流": "g", "/a/b": "old"}, {"/": "g"}]:
        yield repr(gs), [node], gs


def main():
    output = []
    for name, nodes, generations in samples():
        page = dict(
            kind="page",
            schema_version=1,
            session_id="s",
            query_id="q",
            snapshot_id="v",
            as_of="2026-10-08T00:00:00Z",
            expires_at="2026-10-08T00:02:00Z",
            page_index=0,
            complete=True,
            next_cursor=None,
            root_name="",
            flow_generations=generations,
            nodes=nodes,
        )
        try:
            PageReply.model_validate(page)
            valid = True
        except ValueError:
            valid = False
        output.append(
            json.dumps(dict(case=name, valid=valid, page=page), ensure_ascii=False)
        )
    (Path(__file__).resolve().parents[2] / "tests/fixtures/pages.json").write_text(
        "[\n" + ",\n".join(output) + "\n]\n"
    )


if __name__ == "__main__":
    main()
