"""Cold-reader work must preserve exact pages, projections and validation."""

import base64
from dataclasses import replace
import hashlib
import json
from types import SimpleNamespace

from hypothesis import given, strategies as st
import pytest

from takler.protocol import monitor_v1 as wire
from takler.protocol.wire import WireError
from takler.serialization.version import VersionUnavailable
from takler.server import monitor_codec as codec
from takler.server.full_snapshot import _ShellHomes
from takler.server.monitor_changes import Change, Pending, operations
from takler.tasks.shell import ShellScriptTask
from tests.full_snapshot_fixtures import _service
from tests.unit.server.test_monitor_session import request


def batch():
    return wire.Batch(
        version=1,
        op="batch",
        session_id="a",
        monitor_id="b",
        selection_hash="0" * 64,
        batch_id="c",
        source=None,
        target=wire.Position(tree=1, observation=11),
        cursor="c",
        as_of="2026-12-24T00:00:00Z",
    )


@given(st.lists(st.text(max_size=60), min_size=1, max_size=16))
def test_inline_pages_have_the_same_exact_wire_document(items):
    raw = b"".join(json.dumps(x, ensure_ascii=False).encode() + b"\n" for x in items)
    header = batch()
    proof = wire.Proof(
        count=len(items), size=len(raw), sha256=hashlib.sha256(raw).hexdigest()
    )
    encoded = codec.Encoded((codec.Body(raw, len(items), None),), proof)
    expected = wire.Data(
        **header.batch_address(),
        op="data",
        index=0,
        count=len(items),
        payload=base64.b64encode(raw).decode("ascii"),
        blob=None,
        next_cursor=None,
        proof=proof,
    )
    page = encoded.page(header, 0, "not-sent")
    assert page == expected == wire.decode(wire.encode(page), request=False)
    assert wire.encode(page) == wire.encode(expected)


def test_locally_encoded_body_is_decoded_only_at_the_receiving_boundary(monkeypatch):
    calls = []
    original = wire.payload_bytes

    def trace(text, limit):
        calls.append(text)
        return original(text, limit)

    monkeypatch.setattr(wire, "payload_bytes", trace)
    page = codec.assemble([b"1\n"]).page(batch(), 0, "unused")
    assert not calls
    assert wire.decode(wire.encode(page), request=False) == page
    assert calls == [page.payload]
    # Same decoded bytes, with nonzero padding bits. The inbound path remains strict.
    changed = page.model_copy(update={"payload": "MQp="})
    assert base64.b64decode(changed.payload) == b"1\n"
    with pytest.raises(WireError):
        wire.decode(wire.encode(changed), request=False)
    with pytest.raises(ValueError):
        wire.Data.model_validate(changed.model_dump(), context=wire._Inline(b"1\n"))


@pytest.mark.parametrize(
    ("raw", "updates"),
    [
        (b"", {}),
        (bytearray(b"1\n"), {}),
        (b"1", {}),
        (b"1\n2\n", {}),
        (b"1\n", {"count": True}),
        (b"1\n", {"next_cursor": None}),
        (b"1\n", {"index": -1}),
        (b"x" * wire.MAX_PAGE_BYTES + b"\n", {}),
    ],
    ids=[
        "empty",
        "mutable",
        "delimiter",
        "count",
        "strict",
        "proof",
        "index",
        "oversize",
    ],
)
def test_invalid_local_pages_are_rejected(raw, updates):
    fields = dict(
        batch().batch_address(),
        op="data",
        proof=None,
        count=1,
        index=0,
        next_cursor="cursor",
    )
    with pytest.raises(ValueError):
        wire.Data.inline(raw, **(fields | updates))


def test_root_traversal_crosses_shards_and_preserves_preorder():
    scheduler, flow = _service(540)
    try:
        flow.children[270].add_parameter("EXTRA", "不同")
        flow.children[511].suspend()
        flow.begin()
        service = scheduler.query_service.monitors
        reader = service.find(service.open(request()))
        version = reader.current.version
        assert len(version.nodes) > 1
        rows = list(codec._selected_rows(version, reader.selection, None))
        expected = ["/", "/f", *(f"/f/t{i:04d}" for i in range(540))]
        assert [p for p, _, _ in rows] == expected
        assert all(
            row is version.node(path) and before is None for path, row, before in rows
        )
        assert codec.build(reader.current, reader.selection) == codec.build(
            reader.current, reader.selection, native=False
        )
        limited = request(depth=1).selection
        assert [p for p, _, _ in codec._selected_rows(version, limited, None)] == [
            "/",
            "/f",
        ]
        assert [
            p
            for p, _, _ in codec._selected_rows(
                version, request(path=expected[-1]).selection, None
            )
        ] == [expected[-1]]
    finally:
        scheduler.query_service.close()


def test_ordinary_changes_keep_parent_and_child_in_target_order():
    scheduler, _ = _service(3)
    try:
        version = scheduler.version_store.pin()
        changes = Pending()
        for path in ("/f/t0002", "/f/t0000", "/f", "/missing"):
            changes.changes[path] = Change(None, False)
        assert list(operations(changes, request().selection, version)) == [
            ("put", p, None) for p in ("/f", "/f/t0000", "/f/t0002")
        ]
        changes.changes["/f"] = Change((None, None), True)
        assert list(operations(changes, request().selection, version)) == [
            ("remove", "/f", (None, None)),
            *(("put", p, None) for p in ("/f", "/f/t0000", "/f/t0001", "/f/t0002")),
        ]
    finally:
        scheduler.query_service.close()


def test_plain_containers_still_inherit_the_closest_available_home(monkeypatch):
    scheduler, flow = _service(0)
    try:
        flow.add_parameter("TAKLER_HOME", "/station")
        container = flow.add_container("c")
        container.add_task(ShellScriptTask("shell"))
        version = scheduler.version_store.pin()
        row = version.node("/f/c")
        assert row.simple
        original = json.loads

        def track(raw, *args, **kwargs):
            assert raw is not row.public
            return original(raw, *args, **kwargs)

        with monkeypatch.context() as m:
            m.setattr(json, "loads", track)
            assert _ShellHomes(version).inherited(version, row.path) == "/station"
        missing = replace(row, public=None)
        broken = SimpleNamespace(
            node=lambda p: missing if p == row.path else version.node(p)
        )
        with pytest.raises(VersionUnavailable):
            _ShellHomes(broken).inherited(broken, row.path)
        container.add_parameter("TAKLER_HOME", "/closer")
        updated = scheduler.version_store.pin()
        assert not updated.node(row.path).simple
        assert _ShellHomes(updated).inherited(updated, row.path) == "/closer"
    finally:
        scheduler.query_service.close()


def test_incoming_page_decodes_once_and_never_reuses_replaced_text(monkeypatch):
    original = wire.payload_bytes
    seen = []

    def track(text, limit):
        seen.append(text)
        return original(text, limit)

    page = codec.assemble([b"1\n"]).page(batch(), 0, "unused")
    monkeypatch.setattr(wire, "payload_bytes", track)
    encoded = wire.encode(page)
    received = wire.decode(encoded, request=False)
    assert received.inline_bytes() == page.inline_bytes() == b"1\n"
    assert seen == [page.payload]
    assert (
        wire.encode(received) == encoded and received.model_dump() == page.model_dump()
    )
    assert "_inline_body" not in received.model_dump()
    other = base64.b64encode(b"2\n").decode()
    changed = received.model_copy(update={"payload": other})
    assert changed.inline_bytes() == b"2\n" and seen[-1] == other
    received = received.model_copy(update={"payload": "MQp="})
    with pytest.raises(ValueError):
        received.inline_bytes()
    received = received.model_copy(update={"payload": None})
    with pytest.raises(ValueError):
        received.inline_bytes()


def test_repeated_checks_remain_independent_for_different_scopes():
    scheduler, flow = _service(2)
    try:
        svc = scheduler.query_service.monitors
        root = svc.find(svc.open(request()))
        child_request = request(key="other", path="/f/t0001")
        leaf = svc.find(svc.open(child_request))
        version = scheduler.version_store.pin()
        previous = svc.observations.sequence
        for i, reason in enumerate(("dependency", "limit", "time")):
            svc.record("/f/t0000", reason)
            assert root.latest == leaf.latest
            assert root.latest.tree == version.state_version
            assert root.latest.observation == previous + i + 1
            assert list(root.pending.changes) == ["/f/t0000"]
            assert not leaf.pending.changes
            assert svc.budget.pending == root.pending.size
        svc.record("/f/t0001", "completion")
        assert "/f/t0001" in root.pending and "/f/t0001" in leaf.pending
        assert leaf.pending is not root.pending
        assert svc.budget.pending == root.pending.size + leaf.pending.size
        assert not root.failure and not leaf.failure
    finally:
        scheduler.query_service.close()


def test_checks_without_a_subscriber_still_publish_for_the_next_reader(monkeypatch):
    scheduler, _ = _service(1)
    try:
        service = scheduler.query_service.monitors
        version = scheduler.version_store.pin()
        with monkeypatch.context() as patch:

            def unexpected(*args):
                pytest.fail("no reader needs a position")

            patch.setattr(service, "_position", unexpected)
            service.record("/f/t0000", "dependency")
        first = service.find(service.open(request()))
        assert (
            first.current.evidence.get(version.node("/f/t0000")).reason == "dependency"
        )
        assert first.latest.observation == service.observations.sequence
        assert not first.pending.changes
    finally:
        scheduler.query_service.close()
