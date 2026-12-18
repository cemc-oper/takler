"""Byte proofs, public field parity and closed-world extension projection."""

import asyncio
import hashlib
import json
import threading

import pytest

from takler.core import Bunch
from takler.protocol import monitor_v1 as wire
from takler.protocol.full_snapshot_codec import unpack_node
from takler.serialization.registry import builtin_registry, using_registry
from takler.server import monitor_codec as codec
from takler.server.full_snapshot import _full_node
from takler.server.scheduler import Scheduler
from tests.full_snapshot_fixtures import _service
from tests.unit.serialization.test_builder_registry import CustomTask, registration
from tests.unit.server.test_monitor_pending import poll
from tests.unit.server.test_monitor_public import check_public, public_tree
from tests.unit.server.test_monitor_session import request


def _read(server, req):
    service = server.query_service.monitors
    return service.find(service.open(req))


def _lines(reader):
    encoded = codec.build(reader.current, reader.selection)
    raw = b"".join(p.data for p in encoded.pages)
    assert (
        codec.build(reader.current, reader.selection, native=False).proof
        == encoded.proof
    )
    assert hashlib.sha256(raw).hexdigest() == encoded.proof.sha256
    assert len(raw) == encoded.proof.size and raw.count(b"\n") == encoded.proof.count
    return [json.loads(record) for record in raw.split(b"\n")[:-1]]


@pytest.mark.parametrize(
    "scope,depth", [("/", None), ("/f", 1), ("/f/c", 0), ("/f/c", None)]
)
@pytest.mark.parametrize(
    "groups",
    [wire.FULL_DEFAULT_GROUPS, ["summary"], ["summary", "runtime", "parameters"]],
)
def test_native_blocks_match_python_preorder_and_values(scope, depth, groups):
    server, flow = _service(320)
    branch = flow.add_container("c")
    for i in range(7):
        branch.add_task(f"plain{i}")
    branch.add_task("complex").add_trigger("/f/t0000 == complete")
    leaf = branch.add_task("numeric")
    leaf.add_parameter(
        {"INT": 2**53 + 1, "FALSE": False, "TEXT": "江苏\u2028甲", "FLOAT": 0.1}
    )
    flow.begin()
    flow.children[1].suspend()
    reader = _read(server, request(path=scope, depth=depth, groups=groups))
    version = reader.current.version
    assert version.native is not None and version.node("/f/c/plain2").simple
    lines = _lines(reader)
    assert lines[0][0] == "context"
    seen = []
    for op, packed, fact, extra in lines[1:]:
        assert op == "put" and fact is None and extra is None
        record = unpack_node(packed, groups)
        path = record["path"]
        seen.append(path)
        reference = _full_node(version, path, groups)
        if depth is not None and path.count("/") == depth + scope.count("/"):
            reference["child_paths"] = []
        assert json.dumps(record, sort_keys=True) == json.dumps(
            reference, sort_keys=True
        )
    assert seen == [
        path
        for path in version.index
        if (scope == "/" or path == scope or path.startswith(scope + "/"))
        and (depth is None or path.count("/") <= depth + scope.count("/"))
    ]
    server.query_service.close()


def test_handwritten_context_redaction_and_update_while_worker_encodes():
    server, flow = public_tree()
    reader = _read(server, request())
    scoped = _read(server, request("second", "/f/c/t"))
    lines = _lines(reader)
    context = _lines(scoped)[0]
    assert "hidden-sample" not in str(lines) and "never-public" not in str(lines)
    nodes = {
        line[1][0]: unpack_node(line[1], wire.FULL_DEFAULT_GROUPS) for line in lines[1:]
    }
    check_public(nodes, lines[0][2], context[1], flow.definition_generation)
    assert context[3] == "not_begun"

    async def exercise():
        start = reader.current.header
        reader.advance()
        task = flow.children[0].children[0]
        task.set_meter("step", 21)
        second = server.query_service.monitors.poll(poll(start))
        pinned = reader.current
        done = asyncio.create_task(
            asyncio.to_thread(codec.build, pinned, reader.selection)
        )
        task.set_meter("step", 22)
        server.version_store.flush()
        encoded = await done
        assert second.target.tree < reader.latest.tree
        assert b'"value":21' in encoded.pages[0].data
        assert b'"value":22' not in encoded.pages[0].data

    asyncio.run(exercise())
    server.query_service.close()


@pytest.mark.parametrize(
    ("groups", "hidden", "refreshed"),
    [
        (["summary", "artifacts"], False, True),
        (["summary", "parameters"], False, True),
        (["summary", "artifacts", "parameters"], True, False),
        (["summary"], False, False),
    ],
)
def test_scoped_inherited_path_matches_authorized_projection(groups, hidden, refreshed):
    server, flow = public_tree(*(["TAKLER_HOME"] if hidden else []))
    home = flow.add_parameter("TAKLER_HOME", "/prior")
    path = "/f/c/t"
    reader = _read(server, request(path=path, groups=groups))
    header = reader.current.header
    before = _lines(reader)
    reader.advance()
    home.value = "/changed"
    server.query_service.monitors.poll(poll(header))
    lines = _lines(reader)
    assert "/prior" not in str(lines)
    if refreshed:
        assert [line[0] for line in lines] == ["context", "remove", "put"]
        record = unpack_node(lines[-1][1], groups)
        assert record == _full_node(reader.current.version, path, groups)
        assert "/changed/f/c/t.job0" in str(record)
    else:
        assert lines == before[:1]
        assert "/changed" not in str(lines)
    server.query_service.close()


def test_wide_unicode_value_opaque_chunks_and_proof():
    server, _ = _service(3, payload="雪\nx" * 100000)
    reader = _read(server, request())
    encoded = codec.build(reader.current, reader.selection)
    header = reader.current.header
    assert len(encoded.pages) == 3
    for index, body in enumerate(encoded.pages):
        page = encoded.page(header, index, "next")
        assert wire.decode(wire.encode(page), request=False) == page
        if body.blob is not None:
            parts = []
            for offset in range(0, body.blob.size, wire.MAX_CHUNK_BYTES):
                part = encoded.chunk(header, index, offset)
                parts.append(wire.payload_bytes(part.payload, wire.MAX_CHUNK_BYTES))
                assert wire.decode(wire.encode(part), request=False) == part
            assert b"".join(parts) == body.data
            assert hashlib.sha256(body.data).hexdigest() == body.blob.sha256
            assert (
                hashlib.sha256(b"".join(parts[:-1]) + b"!").hexdigest()
                != body.blob.sha256
            )
        assert (page.proof is not None) == (index == 2)
    for index, offset in ((-1, 0), (3, 0), (0, 0), (1, 1), (1, -1), (1, 999999)):
        with pytest.raises(codec.BuildFailure, match="conflict"):
            encoded.chunk(header, index, offset)
    for index in (-1, len(encoded.pages)):
        with pytest.raises(codec.BuildFailure, match="conflict"):
            encoded.page(header, index, None)
    stopped = threading.Event()
    stopped.set()
    with pytest.raises(codec.BuildFailure, match="cancelled"):
        codec.build(reader.current, reader.selection, cancelled=stopped)
    server.query_service.close()


def test_limits_before_at_and_above(monkeypatch):
    monkeypatch.setattr(wire, "MAX_FIELD_BYTES", 6)
    assert codec._line(["abcde"]) and codec._line(["雪雪"])
    with pytest.raises(codec.BuildFailure, match="field_too_large"):
        codec._line(["雪雪!"])
    for length in (codec.PAGE_PAYLOAD - 1, codec.PAGE_PAYLOAD, codec.PAGE_PAYLOAD + 1):
        page = codec.assemble([b" " * (length - 1) + b"\n"]).pages[0]
        assert (page.blob is None) == (length <= codec.PAGE_PAYLOAD)
    for length in (2047, 2048, 2049):
        assert len(codec.assemble([b"[]\n"] * length).pages) == 1 + (length > 2048)
    monkeypatch.setattr(wire, "MAX_RECORD_BYTES", 10)
    monkeypatch.setattr(wire, "MAX_BATCH_BYTES", 12)
    for length in (9, 10):
        assert codec.assemble([b"x" * length, b"xx"]).proof.size == length + 2
    with pytest.raises(codec.BuildFailure, match="field_too_large"):
        codec.assemble([b"x" * 11])
    with pytest.raises(codec.BuildFailure, match="resource_exhausted"):
        codec.assemble([b"x" * 10, b"xxx"])


@pytest.mark.parametrize(
    "fields", [(), ("count",), ("job_password",), ("secret",), ("unknown",)]
)
def test_private_codec_cannot_authorize_public_projection(fields):
    registry = builtin_registry()
    calls = []

    def projection(node):
        calls.append(node.name)
        return {"count": node.count, "job_password": "sensitive", "secret": "sensitive"}

    registry.register(registration(query=projection, monitor_fields=frozenset(fields)))
    with using_registry(registry):
        bunch = Bunch()
        task = bunch.add_flow("f").add_task(CustomTask("t", "private command"))
        task.count = 42
        server = Scheduler(bunch)
        reader = _read(server, request())
        before = calls.copy()
        if fields == ("count",):
            lines = _lines(reader)
            assert lines[-1][-1] == {"count": 42}
            assert "sensitive" not in str(lines) and "private command" not in str(lines)
            with pytest.raises(RuntimeError, match="unsupported_plugin_detail"):
                _full_node(reader.current.version, "/f/t", wire.FULL_DEFAULT_GROUPS)
        else:
            with pytest.raises(codec.BuildFailure, match="unsupported_projection"):
                _lines(reader)
        assert calls == before and bool(calls) == bool(fields)
        server.query_service.close()
