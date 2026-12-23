"""Only immutable node bytes can be reused across scheduling observations."""

from dataclasses import replace
import json

import pytest

from takler.server import monitor_codec as codec
from takler.server.full_snapshot import _ShellHomes
from tests.unit.server.test_monitor_pending import poll
from tests.unit.server.test_monitor_public import public_tree
from tests.unit.server.test_monitor_session import request

PATH = "/f/c/t"


def delta(service, reader, reason):
    source = reader.current.header
    reader.advance()
    service.record(PATH, reason, completion=False)
    result = service.poll(poll(source))
    assert result.op == "batch"
    return reader.current


def payload(reader, native=True):
    return b"".join(codec.records(reader.current, reader.selection, native=native))


@pytest.mark.parametrize("hidden", [(), ("TAKLER_HOME",), ("TAKLER_JOB",)])
def test_fresh_facts_on_cached_node_and_invalidation(hidden, monkeypatch):
    server, flow = public_tree(*hidden)
    task = flow.children[0].children[0]
    home = flow.add_parameter("TAKLER_HOME", "/old")
    service = server.query_service.monitors
    cache = server.query_service.full_snapshots._node_cache
    try:
        reader = service.find(service.open(request()))
        assert reader.current.shell_rows is None
        delta(service, reader, "dependency")
        raw = payload(reader)
        assert raw == payload(reader, native=False)
        assert b'"dependency"' in raw
        assert cache.info()["entries"] == 1
        value = next(iter(cache.entries.values()))
        assert all(
            v not in value for v in (b"dependency", b"never-public", b"hidden-sample")
        )
        if hidden == ("TAKLER_HOME",):
            assert b"/old" not in value

        delta(service, reader, "limit")
        expected = payload(reader, native=False)
        with monkeypatch.context() as m:
            m.setattr(codec, "_full_node", lambda *a, **kw: pytest.fail("not reused"))
            actual = payload(reader)
        assert actual == expected
        assert b'"limit"' in actual and b'"dependency"' not in actual

        home.value = "/new"
        server.version_store.flush()
        delta(service, reader, "checked")
        actual = payload(reader)
        assert actual == payload(reader, native=False)
        assert b"/old" not in actual
        if not hidden:
            assert b"/new/f/c/t.job" in actual
        task.set_meter("step", 49)
        server.version_store.flush()
        delta(service, reader, "dependency")
        actual = payload(reader)
        assert actual == payload(reader, native=False)
        assert b'"value":49' in actual
        cache.resize(0)
        assert payload(reader) == actual
        assert cache.info()["entries"] == 0
    finally:
        server.query_service.close()
    assert cache.info()["closed"] and not cache.entries


def test_shell_projection_key_separates_policy_selection_content_and_context():
    server, flow = public_tree()
    try:
        service = server.query_service.full_snapshots
        version = server.version_store.pin()
        homes = _ShellHomes(version)
        row = version.node(PATH)

        def key(owner="owner", selection="all", cwd=version.cwd, source=row):
            return service.shell_rows(owner, selection, cwd).key(version, source, homes)

        assert (
            len(
                {
                    key(),
                    key(owner="other"),
                    key(selection="summary"),
                    key(cwd="/after"),
                    key(source=replace(row, runtime=row.runtime + b" ")),
                    key(source=replace(row, definition=row.definition + b" ")),
                    key(source=replace(row, public=row.public + b" ")),
                }
            )
            == 7
        )
        for other in (
            replace(row, public_identity=("v", "attempt")),
            replace(row, extension=b"{}"),
            replace(row, children=("/f/c/other",)),
            replace(row, public=None),
            replace(row, public=b"x" * 32769),
            version.node("/f/c"),
        ):
            assert key(source=other) is None
        flow.add_parameter("TAKLER_HOME", "x" * 1025)
        fresh = server.version_store.pin()
        assert (
            service.shell_rows("owner", "all", fresh.cwd).key(
                fresh, fresh.node(PATH), _ShellHomes(fresh)
            )
            is None
        )
    finally:
        server.query_service.close()


def test_overwide_shell_and_fact_still_enforce_limits(monkeypatch):
    server, flow = public_tree()
    service = server.query_service.monitors
    try:
        reader = service.find(service.open(request()))
        delta(service, reader, "time")
        monkeypatch.setattr(codec, "BLOB_THRESHOLD", 1)
        raw = payload(reader)
        assert raw == payload(reader, native=False)
        assert not server.query_service.full_snapshots._node_cache.entries
        item = json.loads(raw.split(b"\n")[-2])
        assert item[2][0] == "time" and item[3] is None
        monkeypatch.setattr(codec.wire, "MAX_FIELD_BYTES", 4)
        with pytest.raises(codec.BuildFailure, match="field_too_large"):
            payload(reader)
    finally:
        server.query_service.close()


def test_different_selection_cannot_read_or_replace_warm_shell_bytes():
    server, _ = public_tree()
    try:
        service = server.query_service.monitors
        cache = server.query_service.full_snapshots._node_cache
        reader = service.find(service.open(request()))
        delta(service, reader, "time")
        full = payload(reader)
        before = cache.entries.copy()
        other = request(groups=["summary"]).selection
        summary = b"".join(codec.records(reader.current, other))
        assert summary == b"".join(codec.records(reader.current, other, native=False))
        assert summary != full and b"/forecast" not in summary
        assert cache.entries == before
        assert payload(reader) == full
    finally:
        server.query_service.close()
