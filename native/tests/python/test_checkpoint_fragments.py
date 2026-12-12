"""Cross-check the private writer against the independent host codec."""

from hmac import compare_digest
from io import StringIO
import json
import pickle

import pytest

from takler.core import Bunch, HaltCause, RepeatDate
from takler.core.bunch import ServerState
from takler.serialization.checkpoint import (
    _capture_node,
    capture_checkpoint,
    restore_checkpoint,
)
from takler.serialization.definition import _project
from takler.serialization.query import project_show
from takler.serialization.registry import builtin_registry, using_registry
from takler.serialization.version import CheckpointTransfer, _encode
from takler.server.scheduler import Scheduler
from takler.tasks.shell import ShellScriptTask
from tests.unit.serialization.test_builder_registry import CustomTask, registration


def sample():
    bunch = Bunch("root")
    bunch.add_limit("capacity", 4)
    flow = bunch.add_flow("f")
    group = flow.add_container("group")
    group.add_limit("workers", 2)
    source = group.add_task("source")
    source.add_in_limit("workers", tokens=2)
    source.add_in_limit("capacity", "/root", tokens=2)
    source.add_meter("progress", 0, 20)
    source.add_event("started")
    daily = group.add_task("daily")
    daily.add_time("18:30")
    daily.add_repeat(RepeatDate("DAY", 20261201, 20261203))
    daily.add_parameter("key", "应用")
    group.add_task(ShellScriptTask("script", script_path="run.sh"))
    plain = group.add_task("plain")
    plain.add_trigger("/f/group/source:progress >= 10")
    plain.add_in_limit("workers")
    flow.begin()
    return bunch, source


def test_plain_public_bytes_match_python_restore(monkeypatch):
    monkeypatch.setenv("TAKLER_CORE_BACKEND", "rust")
    root = Bunch()
    flow = root.add_flow("flow")
    flow.add_limit("work", 3)
    group = flow.add_container("group")
    group.add_task("source")
    task = group.add_task("plain")
    task.add_trigger("/flow/group/source == complete")
    task.add_complete_trigger("/flow/group/source == aborted")
    task.add_in_limit("work", tokens=2)
    fixed = Scheduler(root).version_store.pin()
    restored = restore_checkpoint(fixed.checkpoint_document())
    for node in (group, *group.children):
        path = node.node_path
        expected = project_show(restored.find_node(path), shallow=True)
        assert fixed.node(path).public == _encode(expected)


@pytest.mark.parametrize("custom_redaction", [False, True])
def test_v3_private_records_and_transfer(monkeypatch, custom_redaction):
    monkeypatch.setenv("TAKLER_CORE_BACKEND", "rust")
    root, source = sample()
    scheduler = Scheduler(
        root, query_redacted_parameters=("key", "TASK") if custom_redaction else ()
    )
    try:
        assert source.run()
        source.mark_submission_unknown("verify outcome")
        root.server_state = ServerState.from_causes(
            [HaltCause.manual, HaltCause.recovery]
        )
        old = scheduler.version_store.pin()
        expected = capture_checkpoint(root, saved_at=old.as_of)
        for row in old.iter_nodes():
            node = root if row.path == "/" else root.find_node(row.path)
            assert row.definition == _encode(
                _project(node, "$.root", checkpoint_root=True, recurse=False)
            )
            assert row.runtime == _encode(
                _capture_node(node, scheduler.version_store.registry).model_dump(
                    mode="json", exclude_unset=True
                )
            )
        stored = old.checkpoint_document()
        assert stored.definition == expected.definition
        assert stored.runtime == expected.runtime
        assert stored.source_address == expected.source_address
        path = source.node_path
        assert list(stored.secrets.job_passwords) == [path]
        assert compare_digest(
            stored.secrets.job_passwords[path].password, source.job_password
        )
        assert source.job_password not in repr(old)
        assert source.job_password not in old.node(path).runtime.decode()
        for row in old.iter_nodes():
            assert source.job_password not in json.dumps(old.public_node(row.path))
        plain = old.public_node("/f/group/plain")
        assert (
            plain["generated_parameters"][0]["value"] == "<redacted>"
        ) is custom_redaction
        transferred = pickle.loads(pickle.dumps(CheckpointTransfer(old)))
        assert all(row.public is None for row in transferred.iter_nodes())
        source.complete()
        buffer = StringIO()
        transferred.checkpoint_stream(buffer.write)
        restored = restore_checkpoint(buffer.getvalue())
        assert (
            restored.find_node(path).attempt_id == stored.runtime.nodes[path].attempt_id
        )
        assert restored.limits[0].value == 2 and root.limits[0].value == 0
        assert restored.server_state.halt_causes == root.server_state.halt_causes
    finally:
        scheduler.query_service.close()


def test_registered_extension_round_trips_beside_plain_records(monkeypatch):
    monkeypatch.setenv("TAKLER_CORE_BACKEND", "rust")
    registry = builtin_registry()
    registry.register(registration())
    with using_registry(registry):
        root = Bunch()
        flow = root.add_flow("f")
        flow.add_task("plain")
        plugin = flow.add_task(CustomTask("extension", "plugin-private-command"))
        plugin.count = 13
        scheduler = Scheduler(root)
        try:
            version = scheduler.version_store.pin()
            assert "plugin-private-command" not in repr(version)
            plugin.count = 24
            stream = StringIO()
            version.checkpoint_stream(stream.write, registry=registry)
            restored = restore_checkpoint(stream.getvalue(), registry=registry)
            old = restored.find_node(plugin.node_path)
            assert type(old) is CustomTask and old.count == 13
            assert old.command == plugin.command
        finally:
            scheduler.query_service.close()
