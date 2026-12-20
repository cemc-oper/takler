"""Use the 24 frozen S4 inputs against the protected service. Never submit OS jobs."""

import asyncio
import csv
import errno
from itertools import product
import json
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import patch

from hypothesis import given, settings, strategies as st
import pytest

from takler.protocol.commands import (
    Command,
    RunCommand,
    ServerHaltCommand,
    ServerResumeCommand,
)
from takler.server import TaklerServer
from takler.server.handlers import CommandHandlers

SOURCES = ("latest", "older_primary", "older_backup")
SEQUENCES = ("no_resume", "direct_resume", "blocked_resume", "blocked_then_halt")
ENTRIES = ("command", "scan")
PATH = "/demo/x"


def history():
    with Path(__file__).with_name("s4_recovery.csv").open() as stream:
        return list(csv.DictReader(stream))


def test_historical_denominators():
    rows = history()
    assert [(r["snapshot"], r["sequence"], r["trigger"]) for r in rows] == list(
        product(SOURCES, SEQUENCES, ENTRIES)
    )
    changed = [r for r in rows if r["new_attempt"] == "1"]
    assert len(changed) == 8
    assert sum(r["resume_flag"] == "33" for r in changed) == 4
    assert all(r["snapshot"] != "latest" for r in changed)


def service(path):
    return TaklerServer(host="127.0.0.1", port=9111, checkpoint_file=path)


def seed(path, source):
    server = service(path)
    try:
        flow = server.add_flow("demo")
        flow.add_limit("quota", 1)
        task = flow.add_task("x")
        task.add_in_limit("quota")
        flow.begin()
        manager = server.checkpoint_manager
        assert manager.write_checkpoint()
        early = path.read_bytes()
        task.run()
        assert manager.write_checkpoint() and manager.backup_file.read_bytes() == early
        assert task.attempt_id and task.try_no == 1
        if source == "older_backup":
            path.write_bytes(b"{invalid")
        elif source == "older_primary":
            path.write_bytes(early)
            manager.backup_file.unlink()
        return task.definition_generation, task.attempt_id
    finally:
        server.scheduler.query_service.close()


def restored(path):
    server = service(path)
    assert server.checkpoint_manager.restore()
    server.bunch._native_tree.flush()
    scheduler = server.scheduler
    scheduler.version_store.rebuild(state_version=scheduler.query_changes.revision)
    assert scheduler.server_status_response().status == "halted"
    return server


def fail(manager):
    with patch.object(
        manager, "_replace_checkpoint", side_effect=OSError(errno.ENOSPC, "fixture")
    ):
        assert not manager.write_checkpoint()


def identity(server):
    task = server.bunch.find_node(PATH)
    limit = server.bunch.find_flow("demo").find_limit("quota")
    return task.definition_generation, task.attempt_id, task.try_no, limit.value


def causes(server):
    return "+".join(sorted(server.scheduler.server_status_response().halt_causes))


async def exercise(server, case, original):
    scheduler = server.scheduler
    manager = server.checkpoint_manager
    dispatch = CommandHandlers(scheduler).handle
    run = RunCommand(node_paths=[PATH])
    before = identity(server)
    source = case["snapshot"]
    assert before[0] == original[0] and before[1] == (
        original[1] if source == "latest" else None
    )
    assert manager.restore_summary["source"] == (
        "backup" if source == "older_backup" else "primary"
    )
    observed = dict(
        saved_state=server.bunch.find_node(PATH).state.node_status.name,
        restored_in_flight=manager.restore_summary["in_flight_count"],
        restored_tokens=before[3],
    )
    scheduler.travel_bunch()
    assert (await dispatch(Command.RUN, run)).flag
    assert identity(server) == before
    assert not (await dispatch(Command.SERVER_HALT, ServerHaltCommand())).flag
    sequence = case["sequence"]
    if sequence != "direct_resume":
        fail(manager)
    observed["resume_flag"] = (
        ""
        if sequence == "no_resume"
        else (await dispatch(Command.SERVER_RESUME, ServerResumeCommand())).flag
    )
    observed["after_request_causes"] = causes(server)
    if sequence == "blocked_then_halt":
        assert not (await dispatch(Command.SERVER_HALT, ServerHaltCommand())).flag
    if sequence != "direct_resume":
        assert manager.write_checkpoint()
    observed["before_run_causes"] = causes(server)
    observed["before_run_state"] = scheduler.server_status_response().status
    assert identity(server) == before
    if case["trigger"] == "scan":
        scheduler.travel_bunch()
        observed["run_accepted"] = ""
    else:
        observed["run_accepted"] = int((await dispatch(Command.RUN, run)).flag == 0)
    after = identity(server)
    changed = after[1] != before[1]
    if changed:
        assert after[1] and after[1] != original[1] and after[0] == original[0]
        assert after[2:] == (1, 1)
    else:
        assert after == before
    observed.update(new_attempt=int(changed), try_no=after[2], final_tokens=after[3])
    return {k: str(value) for k, value in observed.items()}


@pytest.mark.parametrize(
    "case", history(), ids=lambda r: "-".join(list(r.values())[:3])
)
def test_selected_recovery_boundary(tmp_path, case):
    path = tmp_path / "state.check"
    original = seed(path, case["snapshot"])
    server = restored(path)
    try:
        actual = asyncio.run(exercise(server, case, original))
        for name in ("saved_state", "restored_in_flight", "restored_tokens"):
            assert actual[name] == case[name]
        assert actual["resume_flag"] == (
            "" if case["sequence"] == "no_resume" else "33"
        )
        fault = "" if case["sequence"] == "direct_resume" else "checkpoint_failure+"
        assert actual["after_request_causes"] == fault + "manual+recovery"
        assert actual["before_run_causes"] == "manual+recovery"
        assert actual["before_run_state"] == "halted"
        assert actual["run_accepted"] == ("0" if case["trigger"] == "command" else "")
        assert actual["new_attempt"] == "0"
        assert actual["try_no"] == actual["final_tokens"] == case["restored_tokens"]
    finally:
        server.scheduler.query_service.close()


@settings(max_examples=30, deadline=None)
@given(
    st.sampled_from(SOURCES),
    st.lists(
        st.sampled_from(
            ("halt", "fail", "save", "resume", "restart", "scan", "command")
        ),
        min_size=1,
        max_size=10,
    ),
)
def test_pause_and_restart_interleavings(source, events):
    with TemporaryDirectory() as raw:
        path = Path(raw) / "state.check"
        original = seed(path, source)
        server = restored(path)
        try:
            for event in events:
                before = identity(server)
                assert "recovery" in causes(server)
                manager = server.checkpoint_manager
                scheduler = server.scheduler
                if event == "restart":
                    selected = (
                        manager.backup_file
                        if path.read_bytes() == b"{invalid"
                        else path
                    )
                    saved = json.loads(selected.read_bytes())["runtime"]["nodes"][PATH]
                    scheduler.query_service.close()
                    server = restored(path)
                    assert identity(server)[1] == saved["attempt_id"]
                    assert "recovery" in causes(server)
                    continue
                if event == "fail":
                    fail(manager)
                elif event == "save":
                    assert manager.write_checkpoint()
                elif event == "halt":
                    scheduler.run_command_server_halt(ServerHaltCommand())
                elif event == "resume":
                    assert (
                        scheduler.run_command_server_resume(ServerResumeCommand()).flag
                        == 33
                    )
                elif event == "command":
                    asyncio.run(
                        CommandHandlers(scheduler).handle(
                            Command.RUN, RunCommand(node_paths=[PATH])
                        )
                    )
                else:
                    scheduler.travel_bunch()
                after = identity(server)
                assert before == after and "recovery" in causes(server)
                assert after[0] == original[0]
                assert after[2] == after[3] == int(bool(after[1]))
        finally:
            server.scheduler.query_service.close()
