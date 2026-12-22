"""The client binding is available without constructing a live service."""

import json

import pytest
import takler_core_native as native

from takler.client.query_client import QueryNode
from takler.protocol.query_v1 import PageReply


def raw(status):
    return json.dumps(
        dict(
            kind="page",
            schema_version=1,
            session_id="s",
            query_id="q",
            snapshot_id="v",
            as_of="2026-12-22T00:00:00Z",
            expires_at="2026-12-22T00:02:00Z",
            page_index=0,
            complete=True,
            next_cursor=None,
            root_name="",
            flow_generations={},
            nodes=[
                dict(
                    path="/",
                    node_kind="bunch",
                    type_id="bunch",
                    status=status,
                    suspended=False,
                )
            ],
        )
    ).encode()


def test_summary_is_scoped_to_its_binding_and_reader():
    assert native.API_VERSION == 1
    assert native.SERVICE_API == 10
    assert native.SUMMARY_API == 1
    assert not hasattr(native, "Kernel")
    assert not hasattr(native.summary, "LiveCore")
    left, right = (
        native.summary.Kernel("/", None, 0, 4096, QueryNode) for _ in range(2)
    )
    PageReply.model_validate(left.prepare(raw("queued")))
    PageReply.model_validate(right.prepare(raw("complete")))
    right.append()
    assert left.counts() == right.counts() == (1, 0)
    left.append()
    for reader, status in [(left, "queued"), (right, "complete")]:
        nodes, order, size = reader.finish()
        assert order == ("/",) and 0 < size < 4096
        assert type(nodes["/"]) is QueryNode
        assert nodes["/"].status == status


def test_summary_exceptions_belong_to_the_receiver():
    api = native.summary
    reader = api.Kernel("/", None, 0, 1, QueryNode)
    for error in (api.Fallback, api.BudgetError, api.AssemblyError):
        assert issubclass(error, ValueError)
        assert error.__module__ == api.__name__
    with pytest.raises(api.Fallback):
        reader.prepare(b"{")
    with pytest.raises(api.AssemblyError):
        reader.finish()
    reader.prepare(raw("queued"))
    with pytest.raises(api.BudgetError):
        reader.append()
