"""Client checks for the immutable six-group view and the shared wire cases."""

from copy import deepcopy
from dataclasses import FrozenInstanceError
from hashlib import sha256
import json
from pathlib import Path
from random import Random

from hypothesis import given, seed, settings, strategies as st
import pytest

from takler.client.monitor_view import receive_batch
from takler.core import Task
from takler.core.repeat import RepeatDate
from takler.exceptions import QueryResponseError, ServerResponseError
from takler.protocol import monitor_v1 as wire
from takler.server import monitor_codec as codec
from takler.server.full_snapshot import _full_node
from tests.full_snapshot_fixtures import _service
from tests.unit.server.test_monitor_public import public_tree
from tests.unit.server.test_monitor_session import request
from tests.unit.server.test_query_changes import _scheduler

VECTORS = json.loads(
    (
        Path(__file__).parents[3] / "tests/protocol/fixtures/monitor_view_vectors.json"
    ).read_bytes()
)
SELECT = wire.Selection(**VECTORS["selection"])
FIRST = "/预报/甲"
OTHER = "/预报/乙"


def batch(initial=True):
    return wire.Batch(
        op="batch",
        version=1,
        session_id="server",
        monitor_id="reader",
        batch_id="V" if initial else "W",
        cursor="0",
        selection_hash=SELECT.digest(),
        source=None if initial else wire.Position(tree=7, observation=0),
        target=wire.Position(tree=7 if initial else 8, observation=0),
        as_of="2026-12-18T08:00:00Z",
    )


def data(names):
    return [(VECTORS["lines"][name] + "\n").encode() for name in names]


def exchange(header, encoded, change=None):
    index = 0

    def read(req):
        nonlocal index
        if isinstance(req, wire.Page):
            item = encoded.page(header, index, str(index + 1))
            index += 1
        else:
            item = encoded.chunk(header, index - 1, req.offset)
        item = wire.decode(wire.encode(item), request=False)
        return change(item) if change else item

    return read


def first():
    head = batch()
    content = codec.assemble(data(VECTORS["baseline"]))
    result, ack = receive_batch(head, SELECT, exchange(head, content))
    assert ack.proof == content.proof
    assert ack.position == result.position
    return result


def test_immutable_rows_and_inherited_sources():
    view = first()
    assert view.ordered_paths == tuple(view.nodes) == ("/预报", FIRST, OTHER)
    a = view.get(FIRST)
    assert a.last_check.reason == "submission_unknown" and a.submission_unknown
    assert a.extension is None and view.scope_guard is None
    assert view.get("/outside") is None
    assert view.parameters(OTHER)["ROOT"]["value"] == "根"
    values = view.parameters(FIRST)
    assert values["BIG"]["value"] == 9007199254740993
    assert values["ZERO"]["value"] is False and values["ROOT"]["value"] is None
    assert "value" not in values["SECRET"] and values["SECRET"]["redacted"]
    assert values["CITY"]["value"] == "南京\u2028北"
    assert b"".join(view.iter_records()) == b"".join(data(VECTORS["baseline"]))
    with pytest.raises(FrozenInstanceError):
        a.status = "aborted"
    with pytest.raises(TypeError):
        view.nodes[FIRST] = a
    with pytest.raises(TypeError):
        view.flow_generations["/预报"] = "edited"
    a.groups["runtime"].clear()
    view.service.clear()
    values["BIG"].clear()
    view.ancestor_context.clear()
    assert a.groups["runtime"]["try_no"] == 1
    assert view.service["status"] == "running"
    assert view.parameters(FIRST)["BIG"]["value"] == 9007199254740993
    assert view.ancestor_context


@pytest.mark.parametrize("case", VECTORS["cases"], ids=lambda c: c["id"])
def test_shared_view_vectors(case):
    base = first()
    initial = list(base.iter_records())
    head = batch(False)
    encoded = codec.assemble(data(case["records"]))
    call = exchange(head, encoded)
    if case["valid"]:
        result, ack = receive_batch(head, SELECT, call, base)
        assert ack.proof == encoded.proof
        if case["id"] in ("clear", "attempt"):
            assert not result.get(FIRST).submission_unknown
            assert not result.get(FIRST).last_check
            assert result.get(FIRST).groups["artifacts"]["job_ref"] is None
            assert result.parameters(FIRST)["ROOT"]["value"] == "根"
            assert result.get(OTHER) is base.get(OTHER)
            assert result.ordered_paths is base.ordered_paths
            assert (
                sum(
                    a is not b
                    for a, b in zip(result.nodes.shards, base.nodes.shards, strict=True)
                )
                == 1
            )
            assert result.get(FIRST).attempt_id == (
                "new" if case["id"] == "attempt" else "old"
            )
        elif case["id"] == "reorder":
            assert result.ordered_paths == ("/预报", OTHER, FIRST)
        elif case["id"] == "newFlow":
            assert result.flow_generations == {"/预报": "g2"}
            assert set(result.removed_paths) == set(base.nodes)
        else:
            assert (
                not result.changed_paths and result.ordered_paths is base.ordered_paths
            )
    else:
        with pytest.raises(ServerResponseError, match="invalid monitor batch"):
            receive_batch(head, SELECT, call, base)
    assert list(base.iter_records()) == initial and base.position.tree == 7


@pytest.mark.parametrize(
    "reason",
    [
        "index",
        "batch",
        "reader",
        "selection",
        "session",
        "proof",
        "hash",
        "cursor",
        "length",
        "server",
    ],
)
def test_bad_pages_do_not_install(reason, monkeypatch):
    base = first()
    head = batch(False)
    monkeypatch.setattr(codec, "PAGE_PAYLOAD", 600)
    encoded = codec.assemble(data(["c", "clear", "b"]))
    assert len(encoded.pages) > 1

    def damage(item):
        if item.index == 0 and reason == "cursor":
            return item.model_copy(update={"next_cursor": head.cursor})
        if item.index == 0 and reason == "server":
            return wire.failure("expired")
        if item.proof:
            if reason in ("index", "batch", "reader", "session", "selection"):
                field, value = dict(
                    index=("index", 0),
                    batch=("batch_id", "other"),
                    reader=("monitor_id", "other"),
                    session=("session_id", "other"),
                    selection=("selection_hash", "e" * 64),
                )[reason]
                return item.model_copy(update={field: value})
            field, value = dict(
                proof=("count", 1), hash=("sha256", "0" * 64), length=("size", 1)
            )[reason]
            return item.model_copy(
                update={"proof": item.proof.model_copy(update={field: value})}
            )
        return item

    with pytest.raises(
        QueryResponseError if reason == "server" else ServerResponseError
    ):
        receive_batch(head, SELECT, exchange(head, encoded, damage), base)
    assert base.position.tree == 7 and base.get(FIRST).last_check


@pytest.mark.parametrize(
    "reason",
    [
        "valid",
        "offset",
        "blob",
        "payload",
        "truncated",
        "record",
        "field",
        "assembled",
        "batch",
    ],
)
def test_wide_record_bounds(monkeypatch, reason):
    base = first()
    head = batch(False)
    lines = data(["c", "a"])
    value = "水".encode() * 95000
    lines[-1] = lines[-1].replace("南京".encode(), value)
    encoded = codec.assemble(lines)
    blob = encoded.pages[-1].blob
    assert blob.size > 4 * wire.MAX_CHUNK_BYTES
    if reason == "record":
        monkeypatch.setattr(wire, "MAX_RECORD_BYTES", blob.size - 1)
    elif reason == "field":
        monkeypatch.setattr(wire, "MAX_FIELD_BYTES", len(value) - 1)
    elif reason == "assembled":
        monkeypatch.setattr(
            wire, "MAX_ASSEMBLED_BYTES", base.estimated_bytes + blob.size
        )
    elif reason == "batch":
        monkeypatch.setattr(wire, "MAX_BATCH_BYTES", encoded.proof.size - 1)
    elif reason == "valid":
        monkeypatch.setattr(
            wire, "MAX_FIELD_BYTES", len(value) + len("\u2028北".encode())
        )

    def damage(item):
        if isinstance(item, wire.Part) and item.offset:
            if reason == "offset":
                return item.model_copy(update={"offset": 0})
            if reason == "blob":
                return item.model_copy(
                    update={"blob": blob.model_copy(update={"blob_id": "foreign"})}
                )
            if reason == "payload":
                return item.model_copy(update={"payload": "AA==" + item.payload})
            if reason == "truncated":
                return item.model_copy(update={"payload": item.payload[:-4]})
        return item

    call = exchange(head, encoded, damage)
    if reason == "valid":
        progress = []
        view, ack = receive_batch(
            head, SELECT, call, base, progress=lambda *x: progress.append(x)
        )
        assert progress[-1] == (2, 2, encoded.proof.size)
        assert view.parameters(FIRST)["CITY"]["value"].encode().startswith(value)
        assert ack.proof == encoded.proof
    else:
        with pytest.raises(
            QueryResponseError
            if reason in ("batch", "assembled")
            else ServerResponseError
        ):
            receive_batch(head, SELECT, call, base)


def test_bounds_before_io_and_assembled_capacity(monkeypatch):
    base = first()
    head = batch(False)

    def unexpected(_):
        raise AssertionError("must reject before IO")

    for modified in [
        head.model_copy(update={"session_id": "other"}),
        head.model_copy(update={"source": None}),
        batch(),
    ]:
        with pytest.raises(ServerResponseError):
            receive_batch(modified, SELECT, unexpected, base)
    with pytest.raises(ServerResponseError):
        receive_batch(head, SELECT, unexpected)
    with pytest.raises(ServerResponseError):
        receive_batch(batch(), SELECT.model_copy(update={"depth": 0}), unexpected)
    encoded = codec.assemble(data(VECTORS["baseline"]))
    for delta in (-1, 0, 1):
        monkeypatch.setattr(wire, "MAX_ASSEMBLED_BYTES", base.estimated_bytes + delta)
        call = exchange(batch(), encoded)
        if delta < 0:
            with pytest.raises(QueryResponseError):
                receive_batch(batch(), SELECT, call)
        else:
            assert (
                receive_batch(batch(), SELECT, call)[0].estimated_bytes
                == base.estimated_bytes
            )


def install(reader, previous=None, trace=None):
    transfer = reader.current
    head = transfer.header
    encoded = codec.build(transfer, reader.selection)
    python = codec.build(transfer, reader.selection, native=False)
    assert python.proof == encoded.proof
    view, ack = receive_batch(head, reader.selection, exchange(head, encoded), previous)
    assert ack.proof == encoded.proof
    for path, node in view.nodes.items():
        expected = _full_node(transfer.version, path, view.field_groups)
        expected["child_paths"] = [
            p for p in expected["child_paths"] if p in view.nodes
        ]
        assert node.record() == expected
    if trace is not None:
        assert len(encoded.pages) == 1 and encoded.pages[0].blob is None
        trace.append(
            dict(
                header=wire.encode(head).decode(),
                page=wire.encode(encoded.page(head, 0, None)).decode(),
                installed=sha256(b"".join(view.iter_records())).hexdigest(),
            )
        )
    reader.advance()
    return view


@pytest.mark.parametrize(
    "path,depth,groups",
    [
        ("/", None, wire.FULL_DEFAULT_GROUPS),
        ("/f", 1, ["summary", "parameters", "service"]),
        ("/f/c", None, ["summary", "runtime", "definition", "artifacts"]),
        ("/f/c/t", 0, ["summary"]),
    ],
)
def test_service_projection_and_depth(path, depth, groups):
    scheduler, flow = public_tree()
    flow.add_repeat(RepeatDate("D", 20261218, 20261219))
    flow.add_time("06:00")
    flow.begin()
    service = scheduler.query_service.monitors
    reader = service.find(service.open(request(path=path, depth=depth, groups=groups)))
    view = install(reader)
    if "parameters" not in groups:
        with pytest.raises(QueryResponseError):
            view.parameters(path)
    else:
        assert view.parameters(path)["SECRET"]["redacted"]
    scheduler.query_service.close()


def test_random_pages_and_large_tree_leaf_edit():
    server, flow = _service(1025)
    service = server.query_service.monitors
    start = service.open(request())
    reader = service.find(start)
    encoded = codec.build(reader.current, reader.selection)
    assert len(encoded.pages) > 2
    shuffled = list(range(len(encoded.pages)))
    rng = Random(20261218)
    for _ in range(12):
        rng.shuffle(shuffled)
        indexes = iter(shuffled)
        if shuffled != sorted(shuffled):
            with pytest.raises(ServerResponseError):
                receive_batch(
                    start,
                    reader.selection,
                    lambda r: encoded.page(start, next(indexes), "x" + r.cursor),
                )
    initial = install(reader)
    flow.children[1].suspend()
    server.version_store.flush()
    service.poll(wire.Poll(**start.address(), op="poll", position=initial.position))
    after = install(reader, initial)
    assert initial.ordered_paths is after.ordered_paths
    assert sum(initial.get(k) is not after.get(k) for k in initial.nodes) == 1
    assert len(after.changed_paths) == 1 and not after.removed_paths
    server.query_service.close()


def exercise(sequence, trace=None):
    server, flow, task = _scheduler()
    flow.begin()
    flow.add_task("other")
    service = server.query_service.monitors
    start = service.open(request())
    reader = service.find(start)
    view = install(reader, trace=trace)
    for i, operation in enumerate(sequence):
        before = deepcopy(view.get("/f/t").record())
        server._begin_write()
        try:
            if operation == 0:
                task.set_meter("m", i + 1)
            elif operation == 1:
                task.set_event("e", bool(i % 2))
            elif operation == 2:
                task.suspend()
            elif operation == 3:
                task.resume()
            elif operation == 4:
                flow.add_parameter("NAME", i)
            elif operation == 5:
                task.add_parameter("NAME", f"文本{i}")
            elif operation == 6:
                flow.update_child("other", Task("other"))
            else:
                flow.delete_child("other")
                flow.add_task("other")
        finally:
            server._end_write()
        old = view
        header = service.poll(
            wire.Poll(**start.address(), op="poll", position=view.position)
        )
        if isinstance(header, wire.Batch):
            view = install(reader, view, trace)
        assert old.get("/f/t").record() == before
    server.query_service.close()


@seed(20261218)
@settings(max_examples=100, deadline=None)
@given(st.lists(st.integers(0, 7), min_size=3, max_size=12))
def test_transaction_sequences(sequence):
    exercise(sequence)


def test_public_extension_detaches_plugin_values():
    from takler.core import Bunch
    from takler.server.scheduler import Scheduler
    from takler.serialization.registry import builtin_registry, using_registry
    from tests.unit.serialization.test_builder_registry import CustomTask, registration

    registry = builtin_registry()
    registry.register(
        registration(
            query=lambda node: dict(count=node.count),
            monitor_fields=frozenset(["count"]),
        )
    )
    with using_registry(registry):
        bunch = Bunch()
        task = bunch.add_flow("f").add_task(CustomTask("t", "private"))
        task.count = 13
        server = Scheduler(bunch)
        service = server.query_service.monitors
        header = service.open(request())
        reader = service.find(header)
        encoded = codec.build(reader.current, reader.selection)
        view, _ = receive_batch(header, reader.selection, exchange(header, encoded))
        node = view.get("/f/t")
        assert node.type_id == "example.custom"
        node.extension.clear()
        assert node.extension == {"count": 13}
        assert b"private" not in b"".join(view.iter_records())
        server.query_service.close()


def export_sequences(stream):
    """Exercise the Python reference and native projection on every exported transition."""

    @seed(20261218)
    @settings(max_examples=100, deadline=None)
    @given(st.lists(st.integers(0, 7), min_size=3, max_size=12))
    def export(sequence):
        trace = []
        exercise(sequence, trace)
        print(
            json.dumps(dict(steps=sequence, batches=trace), ensure_ascii=False),
            file=stream,
        )

    export()


if __name__ == "__main__":
    import sys

    with Path(sys.argv[1]).open("x", encoding="utf-8") as output:
        export_sequences(output)
