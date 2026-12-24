"""The producer and consumer apply the same path grammar to every summary row."""

import json

import pytest
from hypothesis import given, strategies as st
from pydantic import ValidationError

from takler.protocol.query_v1 import SummaryNode, valid_path


@given(
    st.one_of(
        st.text(),
        st.lists(st.one_of(st.text(), st.sampled_from(["", ".", "..", "...", "a.b"])))
        .map("/".join)
        .map(lambda value: "/" + value),
    )
)
def test_query_path_matches_component_grammar(path):
    allowed = path == "/" or (
        path.startswith("/")
        and all(
            part not in {"", ".", ".."} and all(ord(c) >= 32 for c in part)
            for part in path[1:].split("/")
        )
    )
    if allowed:
        assert valid_path(path) == path
    else:
        with pytest.raises(ValueError, match="invalid path"):
            valid_path(path)


@pytest.mark.parametrize(
    ("path", "accepted"),
    [
        ("/", True),
        ("/.flow/../task", False),
        ("/.flow/.../a./..a/天气/\u007f", True),
        ("/a/./b", False),
        ("/./x", False),
        ("/a/.", False),
        ("/a/..", False),
        ("/a//b", False),
        ("//a", False),
        ("/x/", False),
        ("x/y", False),
        ("", False),
        ("/a\n", False),
        ("/a\x00b", False),
        ("/a\x1f/b", False),
        ("/a" * 4096, True),
        ("/a" * 4096 + "/../b", False),
    ],
)
def test_summary_node_validates_python_and_json_paths(path, accepted):
    row = dict(
        path=path,
        node_kind="task",
        type_id="task",
        status="queued",
        suspended=False,
    )
    data = json.dumps(row)
    if accepted:
        assert SummaryNode.model_validate(row).path == path
        assert SummaryNode.model_validate_json(data).path == path
    else:
        with pytest.raises(ValidationError, match="invalid path"):
            SummaryNode.model_validate(row)
        with pytest.raises(ValidationError, match="invalid path"):
            SummaryNode.model_validate_json(data)
