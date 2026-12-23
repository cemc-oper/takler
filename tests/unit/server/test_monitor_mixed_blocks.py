"""Cold readers can batch plain records across rich records of the same pin."""

from dataclasses import replace
from types import SimpleNamespace

import pytest

from takler.server import monitor_codec as codec
from tests.full_snapshot_fixtures import _service
from tests.unit.server.test_monitor_session import request


def capture(transfer, mutate=lambda raw: raw):
    version = transfer.version
    native = version.native
    calls = []

    def monitor_rows(scope, depth, groups, block):
        calls.append(tuple(path for path, _, _ in block))
        return mutate(native.monitor_rows(scope, depth, groups, block))

    spy = SimpleNamespace(revision=native.revision, monitor_rows=monitor_rows)
    transfer.version = replace(version, _projection=(version.nodes, spy))
    return calls


@pytest.mark.parametrize("rows", [1, 4, 256])
def test_order_and_bounded_calls_when_every_second_leaf_has_parameters(
    rows, monkeypatch
):
    server, flow = _service(16)
    try:
        for task in flow.children[1::2]:
            task.add_parameter("TEXT", "一\u2028二")
        flow.begin()
        monitors = server.query_service.monitors
        reader = monitors.find(monitors.open(request()))
        tr = reader.current
        calls = capture(tr)
        monkeypatch.setattr(codec, "NATIVE_ROWS", rows)
        expected = codec.build(tr, reader.selection, native=False)
        assert not calls
        assert codec.build(tr, reader.selection) == expected
        assert [p for paths in calls for p in paths] == [
            f"/f/t{i:04d}" for i in range(0, 16, 2)
        ]
        assert len(calls) == {1: 8, 4: 4, 256: 1}[rows]
    finally:
        server.query_service.close()


def test_wide_record_flushes_before_a_following_native_run(monkeypatch):
    server, flow = _service(3)
    try:
        flow.children[1].add_parameter("TEXT", "x" * 4096)
        flow.begin()
        monitors = server.query_service.monitors
        reader = monitors.find(monitors.open(request()))
        calls = capture(reader.current)
        monkeypatch.setattr(codec, "PAGE_PAYLOAD", 2048)

        def rows(native):
            return list(codec.records(reader.current, reader.selection, native=native))

        assert rows(True) == rows(False)
        assert calls == [("/f/t0000",), ("/f/t0002",)]
    finally:
        server.query_service.close()


@pytest.mark.parametrize("mutate", [lambda b: b[:-1], lambda b: b + b"extra\\n"])
def test_bad_native_count_still_invalidates_the_entire_mixed_block(mutate):
    server, flow = _service(4)
    try:
        flow.children[1].add_parameter("TEXT", "c")
        flow.begin()
        monitors = server.query_service.monitors
        reader = monitors.find(monitors.open(request()))
        capture(reader.current, mutate)
        with pytest.raises(codec.BuildFailure, match="internal_error"):
            codec.build(reader.current, reader.selection)
    finally:
        server.query_service.close()


def test_cancellation_during_the_last_native_call_discards_the_mixed_block():
    server, flow = _service(3)
    try:
        flow.children[1].add_parameter("TEXT", "changed")
        flow.begin()
        monitors = server.query_service.monitors
        reader = monitors.find(monitors.open(request()))
        transfer = reader.current

        def cancel(raw):
            transfer.cancelled.set()
            return raw

        calls = capture(transfer, cancel)
        with pytest.raises(codec.BuildFailure, match="cancelled"):
            codec.build(transfer, reader.selection, cancelled=transfer.cancelled)
        assert calls == [("/f/t0000", "/f/t0002")]
    finally:
        server.query_service.close()


def test_native_run_respects_a_utf8_path_budget(monkeypatch):
    server, flow = _service(0)
    try:
        for i in range(3):
            flow.add_task(f"测试{i}")
        flow.begin()
        monitors = server.query_service.monitors
        reader = monitors.find(monitors.open(request()))
        calls = capture(reader.current)
        monkeypatch.setattr(codec, "PAGE_PAYLOAD", 2 * len("/f/测试0".encode()) - 1)
        expected = list(codec.records(reader.current, reader.selection, native=False))
        assert list(codec.records(reader.current, reader.selection)) == expected
        assert calls == [(f"/f/测试{i}",) for i in range(3)]
    finally:
        server.query_service.close()


def test_wider_projection_batches_keep_child_lists_bounded():
    server, flow = _service(0)
    try:
        group = flow.add_container("group")
        for i in range(257):
            group.add_task(f"t{i}")
        flow.begin()
        monitors = server.query_service.monitors
        reader = monitors.find(monitors.open(request()))
        calls = capture(reader.current)
        expected = codec.build(reader.current, reader.selection, native=False)
        assert codec.build(reader.current, reader.selection) == expected
        assert calls == [tuple(f"/f/group/t{i}" for i in range(257))]
    finally:
        server.query_service.close()
