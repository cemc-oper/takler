"""Compare every transaction with a fresh traversal of the live tree."""

import asyncio
from datetime import datetime, timedelta
import json

from hypothesis import given, seed, settings, strategies as st

from takler.core import Flow, Task
from takler.protocol import commands as cmd
from takler.protocol.monitor_v1 import FULL_DEFAULT_GROUPS
from takler.serialization import export_definition
from takler.serialization.version import VersionStore
from takler.server.checkpoint import CheckpointManager
from takler.server.full_snapshot import _ancestor_context, _full_node, _service_context
from takler.server.handlers import CommandHandlers
from takler.server.monitor_changes import operations
from takler.tasks.shell import ShellScriptTask
from tests.unit.server.test_monitor_session import request
from tests.unit.server.test_query_changes import _scheduler


def _rows(version, scope, depth):
    stack = [(scope, 0)]
    result = {}
    while stack:
        path, level = stack.pop()
        result[path] = _full_node(version, path, FULL_DEFAULT_GROUPS)
        if level != depth:
            for child in version.node(path).children:
                stack.append((child, level + 1))
    return result


class Mirror:
    def __init__(self, scheduler, scope="/", depth=None):
        self.scheduler, self.scope, self.depth = scheduler, scope, depth
        service = scheduler.query_service.monitors
        self.reader = service.find(
            service.open(request(scope.replace("/", "_"), scope, depth))
        )
        self.rows = _rows(self.reader.current.version, scope, depth)

    def check(self):
        server = self.scheduler
        latest = server.version_store.pin()
        reader = self.reader
        assert reader.failure is None
        assert (
            reader.latest.tree == latest.state_version == server.query_changes.revision
        )
        for kind, path, old in operations(reader.pending, reader.selection, latest):
            if kind == "remove":
                row = self.rows[path]["summary"]
                assert old == (row["definition_generation"], row["attempt_id"])
                self.rows = {
                    key: value
                    for key, value in self.rows.items()
                    if key != path and not key.startswith(path.rstrip("/") + "/")
                }
            else:
                self.rows[path] = _full_node(latest, path, FULL_DEFAULT_GROUPS)
        reader.pending.clear()
        # No incremental hints or shared rows in the reference path.
        reference = VersionStore(
            server.bunch,
            status_provider=server.version_store.status_provider,
            state_version=latest.state_version,
        ).pin()
        assert self.rows == _rows(reference, self.scope, self.depth)
        assert _ancestor_context(latest, self.scope) == _ancestor_context(
            reference, self.scope
        )
        assert _service_context(latest) == _service_context(reference)


def _encoded(flow):
    return json.dumps(export_definition(flow).model_dump(mode="json")).encode()


def test_command_hooks_async_result_partial_failure_and_checkpoint(
    monkeypatch, tmp_path
):
    async def exercise():
        server, flow, task = _scheduler()
        mirror = Mirror(server)
        handle = CommandHandlers(server).handle
        await handle(cmd.Command.BEGIN, cmd.BeginCommand(flow_name="f"))
        mirror.check()
        observed = []

        def hook():
            observed.append(True)
            task.set_event("e", True)

        monkeypatch.setattr(task, "before_run", hook)
        reply = await handle(cmd.Command.RUN, cmd.RunCommand(node_paths=["/f/t"]))
        assert reply.flag == 0
        mirror.check()
        assert observed == [True] and task.attempt_id
        current = mirror.reader.latest
        await handle(
            cmd.Command.METER,
            cmd.MeterCommand(
                node_path="/f/t", meter_name="m", meter_value=7, attempt_id="stale"
            ),
        )
        mirror.check()
        assert mirror.reader.latest == current
        task.complete()
        mirror.check()

        async def partial(_command, _request):
            task.set_meter("m", 88)
            await asyncio.sleep(0)
            assert not mirror.reader.pending
            task.suspend()
            raise RuntimeError("after write")

        handler = CommandHandlers(server)
        monkeypatch.setattr(handler, "_run", partial)
        reply = await handler.handle(
            cmd.Command.RUN, cmd.RunCommand(node_paths=["/f/t"])
        )
        assert reply.flag != 0
        mirror.check()
        assert mirror.rows["/f/t"]["groups"]["runtime"]["meters"][0]["value"] == 88
        await handle(cmd.Command.SERVER_HALT, cmd.ServerHaltCommand())
        mirror.check()
        manager = CheckpointManager(
            server.bunch, checkpoint_file=tmp_path / "state.check"
        )
        manager.query_scheduler = server
        server.checkpoint_manager = manager
        manager._record_outcome(1, False, False, "", "storage full")
        mirror.check()
        assert observed == [True]
        server.query_service.close()

    asyncio.run(exercise())


def test_staged_load_and_replace_are_visible_once():
    async def exercise():
        server, flow, task = _scheduler()
        handle = CommandHandlers(server).handle
        mirror = Mirror(server)
        for number in range(2):
            other = Flow("new")
            other.add_task("same").add_event("flag", bool(number))
            other.add_task(f"only{number}")
            payload = _encoded(other)
            if number == 0:
                reply = await handle(
                    cmd.Command.LOAD, cmd.LoadCommand(flow_bytes=payload)
                )
            else:
                reply = await handle(
                    cmd.Command.REPLACE,
                    cmd.ReplaceCommand(target_path="/new", flow_bytes=payload),
                )
            assert reply.flag == 0
            mirror.check()
            identity = mirror.rows["/new/same"]["summary"]["definition_generation"]
            if number == 0:
                prior = identity
            else:
                assert prior != identity and "/new/only0" not in mirror.rows
        server.query_service.close()

    asyncio.run(exercise())


def test_parent_changes_refresh_shell_paths_in_scoped_view():
    server, flow, _ = _scheduler()
    flow.add_task(ShellScriptTask("job"))
    view = Mirror(server, "/f/job", 0)
    for parent in (server.bunch, flow, flow.children[-1]):
        parent.add_parameter("TAKLER_HOME", "/" + parent.name)
        view.check()
    flow.children[0].suspend()
    server.version_store.flush()
    assert not view.reader.pending
    view.check()
    server.query_service.close()


def test_in_place_home_edit_reprojects_full_and_scoped_job_references():
    server, flow, _ = _scheduler()
    flow.add_task(ShellScriptTask("job"))
    home = flow.add_parameter("TAKLER_HOME", "/old")
    label = flow.add_parameter("LABEL", "initial")
    full = Mirror(server)
    leaf = Mirror(server, "/f/job", 0)
    registration = server.core_backend.tree.registration
    # Ordinary values are resolved through the updated context. The affected
    # flow need not send its descendants, even when it also owns a home.
    label.value = "new"
    server.version_store.flush()
    assert not leaf.reader.pending and not full.reader.pending.changes["/f"].subtree
    full.check()
    leaf.check()
    for directory in ("/new", "/next"):
        home.value = directory
        server.version_store.flush()
        assert full.reader.pending.changes["/f"].subtree
        assert leaf.reader.pending.changes["/f/job"].subtree
        for mirror in (full, leaf):
            mirror.check()
            groups = mirror.rows["/f/job"]["groups"]
            assert groups["artifacts"]["job_ref"]["path"] == directory + "/f/job.job0"
            assert groups["artifacts"]["jobout_ref"]["path"] == directory + "/f/job.0"
    assert server.core_backend.tree.registration is registration
    server.query_service.close()


def test_replacing_sibling_and_appending_in_one_transaction():
    server, flow, _ = _scheduler()
    mirror = Mirror(server)
    server._begin_write()
    flow.update_child("t", Task("t"))
    flow.add_task("new")
    server._end_write()
    mirror.check()
    server.query_service.close()


@seed(20261218)
@settings(max_examples=100, deadline=None)
@given(st.lists(st.integers(min_value=0, max_value=11), min_size=1, max_size=15))
def test_rebuild_oracle_after_each_publication(sequence):
    server, flow, task = _scheduler()
    flow.begin()
    flow.add_task("other")
    full = Mirror(server)
    shallow = Mirror(server, "/f", 0)
    now = datetime.now()
    for i, operation in enumerate(sequence):
        server._begin_write()
        try:
            match operation:
                case 0:
                    task.set_meter("m", i)
                case 1:
                    task.set_event("e", bool(i % 2))
                case 2:
                    task.suspend()
                case 3:
                    task.resume()
                case 4:
                    flow.add_parameter("SHARED", i)
                case 5:
                    task.add_parameter("SHARED", f"θ{i}")
                case 6:
                    flow.update_child("other", Task("other"))
                case 7:
                    flow.delete_child("other")
                    flow.add_task("other")
                case 8:
                    flow.update_calendar(now + timedelta(minutes=i + 1))
                case 9:
                    task.requeue()
                case 10:
                    server.bunch.add_parameter("ROOT", str(i))
                case 11:
                    task.free_dependencies("all")
        finally:
            server._end_write()
        full.check()
        shallow.check()
    server.query_service.close()
