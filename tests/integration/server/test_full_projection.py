"""Fixed-version equivalence and fallback rules for compact projections."""

from dataclasses import replace
import json
from types import SimpleNamespace

import pytest

from takler.client.full_snapshot import FullSnapshotClient
from takler.serialization.version import VersionUnavailable
from takler.server import full_snapshot as module
from takler.tasks.shell import ShellScriptTask
from tests.full_snapshot_fixtures import _service
from tests.integration.server.test_full_node_cache import WireTransport
from tests.unit.server.test_monitor_public import public_tree


@pytest.mark.parametrize(
    "groups",
    [
        ["summary"],
        ["summary", "definition", "runtime"],
        ["summary", "parameters", "artifacts"],
        ["summary", "artifacts", "definition", "service", "parameters", "runtime"],
    ],
)
def test_compact_blocks_match_legacy_nodes_and_completion(groups, monkeypatch):
    scheduler, flow = _service(tasks=320)
    flow.children[0].add_parameter("TAKLER_SECRET", "never-public")
    flow.children[1].add_meter("count", 0, 9)
    flow.children[2].add_event("ready")
    flow.add_task(ShellScriptTask("shell"))
    client = FullSnapshotClient(WireTransport(scheduler))
    cache = scheduler.query_service.full_snapshots._node_cache
    compact = module._compact_tasks
    projected = set()

    def trace(*args):
        rows = compact(*args)
        assert 0 < len(rows) <= module.NATIVE_BLOCK
        projected.update(rows)
        return rows

    monkeypatch.setattr(module, "_compact_tasks", trace)
    try:
        expected = client.read_full_snapshot(field_groups=groups)
        assert not projected
        cache.resize(0)
        cache.resize(module.MAX_NODE_CACHE_BYTES)
        monkeypatch.setattr(module, "NATIVE_MIN_PATHS", 1)
        cold = client.read_full_snapshot(field_groups=groups)
        assert projected == {f"/f/t{i:04d}" for i in range(3, 320)}
        projected.clear()
        warm = client.read_full_snapshot(field_groups=groups)
        assert not projected
        for actual in (cold, warm):
            assert list(actual.nodes_by_path) == list(expected.nodes_by_path)
            assert actual.nodes_by_path == expected.nodes_by_path
            assert actual.completion.sha256 == expected.completion.sha256
            assert actual.completion.total_bytes == expected.completion.total_bytes
            assert actual.completion.state_version == expected.completion.state_version
        assert all(b"never-public" not in raw for raw in cache.entries.values())
        flow.children[3].add_parameter("CITY", "北京")
        changed = client.read_full_snapshot(field_groups=groups)
        assert "/f/t0003" not in projected
        if "parameters" in groups:
            params = changed.nodes_by_path["/f/t0003"]["groups"]["parameters"]
            assert params["user"][0]["value"] == "北京"
    finally:
        scheduler.query_service.close()


@pytest.mark.parametrize("selection", [{"depth": 2}, {"scope_path": "/f"}])
def test_scoped_requests_use_regular_projection(selection, monkeypatch):
    scheduler, _ = _service(tasks=3)
    monkeypatch.setattr(module, "NATIVE_MIN_PATHS", 1)
    monkeypatch.setattr(module, "_compact_tasks", lambda *_: pytest.fail("scoped"))
    try:
        result = FullSnapshotClient(WireTransport(scheduler)).read_full_snapshot(
            **selection
        )
        assert "/f/t0000" in result.nodes_by_path
    finally:
        scheduler.query_service.close()


@pytest.mark.parametrize(
    "raw",
    [
        b"",
        b'["put",["/f/t0000",0,0,0,0],null,null]',
        b'["put",["/f/other",0,0,0,0],null,null]\n',
        b'["put",["/f/t0000",0,0,0,0],{},null]\n',
        b'["put",["/f/t0000",0,0,0,0],null,{}]\n',
        b'["put",["/f/t0000"],null,null]\n',
        b'["remove",["/f/t0000",0,0,0,0],null,null]\n',
    ],
)
def test_invalid_native_envelope_stops_before_caching(raw):
    scheduler, _ = _service()
    try:
        lease = SimpleNamespace(
            paths=("/f/t0000",),
            version=scheduler.version_store.pin(),
            scope="/",
            depth=None,
            groups=("summary",),
        )
        with pytest.raises(ValueError, match="invalid native"):
            module._compact_tasks(
                lease, 0, SimpleNamespace(monitor_rows=lambda *_: raw)
            )
    finally:
        scheduler.query_service.close()


@pytest.mark.parametrize("hidden", [(), ("TAKLER_HOME",), ("TAKLER_JOBOUT",)])
def test_shell_context_is_fixed_redacted_and_shared_only_within_one_version(
    hidden, monkeypatch
):
    scheduler, flow = public_tree(*hidden)
    flow.add_parameter("TAKLER_HOME", "/forecast/near")
    stage = flow.children[0]
    stage.add_task(ShellScriptTask("own"))
    stage.children[-1].add_parameter("TAKLER_HOME", "/private/own")
    stage.add_task(ShellScriptTask("unset"))
    stage.children[-1].add_parameter({"TAKLER_HOME": None})
    stage.add_task(ShellScriptTask("repeat"))
    groups = ("summary", "definition", "artifacts", "parameters", "runtime")
    try:
        version = scheduler.version_store.pin()
        homes = module._ShellHomes(version)
        expected = {
            task.node_path: module._full_node(
                version, task.node_path, groups, monitor=True
            )
            for task in stage.children
        }
        parents = {id(version.node(p).public) for p in ("/", "/f", "/f/c")}
        visits = []
        loads = json.loads

        def track(raw, *args, **kwargs):
            if id(raw) in parents:
                visits.append(id(raw))
            return loads(raw, *args, **kwargs)

        with monkeypatch.context() as m:
            m.setattr(json, "loads", track)
            for path, record in expected.items():
                assert (
                    module._full_node(version, path, groups, monitor=True, homes=homes)
                    == record
                )
        assert sorted(visits) == sorted(parents)
        assert "never-public" not in repr(expected)
        if "TAKLER_HOME" in hidden:
            assert "/private/own" not in repr(expected)
            assert "/forecast/near" not in repr(expected)
        else:
            assert "/forecast/near/f/c/t.job" in repr(expected["/f/c/t"])
            assert "/private/own/f/c/own.job" in repr(expected["/f/c/own"])
            assert "/forecast/near" not in repr(expected["/f/c/unset"])
        flow.add_parameter("TAKLER_HOME", "/later")
        fresh = scheduler.version_store.pin()
        with pytest.raises(ValueError, match="different shell"):
            homes.inherited(fresh, "/f/c")
        assert (
            module._full_node(version, "/f/c/t", groups, monitor=True, homes=homes)
            == expected["/f/c/t"]
        )
    finally:
        scheduler.query_service.close()


def test_shell_home_does_not_bypass_unavailable_parent_or_retain_large_values():
    scheduler, flow = public_tree()
    flow.add_parameter("TAKLER_HOME", "x" * 1025)
    try:
        version = scheduler.version_store.pin()
        homes = module._ShellHomes(version)
        assert homes.inherited(version, "/f/c") == "x" * 1025
        assert "/f" not in homes.values and "/f/c" not in homes.values
        missing = replace(version.node("/"), public=None)
        broken = SimpleNamespace(
            node=lambda path: missing if path == "/" else version.node(path)
        )
        with pytest.raises(VersionUnavailable):
            module._ShellHomes(broken).inherited(broken, "/f/c")
    finally:
        scheduler.query_service.close()
