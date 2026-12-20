"""A v3 recovery hold blocks the host and native dispatch paths independently."""

import asyncio
from datetime import datetime
from unittest.mock import Mock

import pytest

from takler.core import Bunch, HaltCause
from takler.core.bunch import ServerState
from takler.exceptions import FlowStateError
from takler.protocol.commands import ServerHaltCommand, ServerResumeCommand
from takler.server.checkpoint import CheckpointManager
from takler.server.scheduler import Scheduler
from takler.server.shell_queue import ShellQueue
from takler.tasks.shell import ShellScriptTask, shell_runner


def test_manual_and_native_writes_cannot_remove_the_recovery_hold(lab):
    server = lab.seed("queued")
    bunch, scheduler = server.bunch, server.scheduler
    core = bunch._native_tree.core
    scheduler.run_command_server_halt(ServerHaltCommand())
    for state in [ServerState(), ServerState.from_causes([HaltCause.recovery])]:
        with pytest.raises(FlowStateError, match="halted"):
            bunch.server_state = state
    for fn in (
        lambda: core.set_service([], False, False),
        lambda: core.set_service(["recovery"], True, False),
        lambda: core.release_recovery(0),
        lambda: core.protect_recovery(1),
    ):
        with pytest.raises(RuntimeError, match="recovery"):
            fn()
    with pytest.raises(FlowStateError):
        bunch._release_recovery(0)
    before = bunch.to_dict()
    for path in ("/f/a", "/f/b", "/other/wait"):
        task = bunch.find_node(path)
        for fn in (
            task.run,
            task.before_run,
            task.increment_try_no,
            task._native_ref.run,
        ):
            with pytest.raises(FlowStateError):
                fn()
        for force in (False, True):
            with pytest.raises(FlowStateError):
                scheduler._run_node(path, force)
        with pytest.raises(RuntimeError):
            core.prepare_candidate(task._native_ref.index)
    scheduler.travel_bunch()
    for name, flow in bunch.flows.items():
        scheduler._process_flow(name, flow, datetime.now())
    assert scheduler.run_command_server_resume(ServerResumeCommand()).flag == 33
    assert bunch.to_dict() == before and not core.pending()
    assert not lab.limit.value and not lab.limit.node_paths


def test_building_a_scheduler_from_a_restored_bunch_keeps_the_hold(lab):
    lab.seed("queued")
    bunch = Bunch()
    manager = CheckpointManager(bunch, lab.path)
    assert manager.restore()
    state = bunch.server_state
    state.halt_causes.clear()
    assert bunch.server_state.halt_causes == [HaltCause.recovery]
    with pytest.raises(FlowStateError):
        bunch.find_node("/f/a").run()
    scheduler = Scheduler(bunch)
    try:
        assert scheduler.run_command_server_resume(ServerResumeCommand()).flag == 33
        tree = bunch._native_tree
        tree.dirty = True
        with pytest.raises(RuntimeError, match="recovery"):
            tree.flush().set_service([], False, False)
        scheduler.travel_bunch()
        assert not bunch.find_node("/f/a").try_no
    finally:
        scheduler.query_service.close()


@pytest.mark.parametrize("registered", [False, True])
def test_old_shell_cursor_and_registered_command_cannot_cross_restore(
    tmp_path, monkeypatch, registered
):
    async def run():
        bunch = Bunch()
        flow = bunch.add_flow("f")
        flow.add_parameter("TAKLER_HOME", str(tmp_path))
        flow.add_limit("work", 1)
        plain = flow.add_task("first")
        plain.suspend()
        old = flow.add_task(ShellScriptTask("job"))
        old.add_in_limit("work")
        flow.begin()
        scheduler = Scheduler(bunch)
        tree = bunch._native_tree
        manager = CheckpointManager(bunch, tmp_path / "state")
        manager.query_scheduler = scheduler
        scheduler.checkpoint_manager = manager
        queue = ShellQueue(tree, Mock())
        try:
            assert manager.write_checkpoint()
            # Pause an old cursor after visiting the suspended first child.
            previous = tree.steps(flow, 1)
            next(previous)
            budget = shell_runner.command_budget()
            starts = []

            async def process(argv, **kwargs):
                starts.append(argv)

            monkeypatch.setattr(shell_runner, "run_process", process)
            monkeypatch.setattr(old, "create_job_script", lambda: "placeholder")
            if registered:
                assert old.run() and budget.pending == 1
            else:
                queue.defer(old)
            assert manager.restore()
            current = bunch.find_node("/f/job")
            assert not list(previous)
            assert not queue.ready and queue.turn() is None
            for fn in (
                old.before_run,
                old.run,
                old.submit,
                current.before_run,
                current.submit,
                current.do_run,
                current.create_job_script,
            ):
                with pytest.raises(FlowStateError):
                    fn()
            tree.retry_shell(current._native_ref.index, budget)
            scheduler.travel_bunch()
            for _ in range(5):
                await asyncio.sleep(0)
            assert not budget.pending and not starts
            assert not current.attempt_id and not current.try_no
            assert not bunch.find_flow("f").find_limit("work").value
            assert list(tmp_path.iterdir()) == [manager.checkpoint_file]
        finally:
            queue.close()
            scheduler.query_service.close()

    asyncio.run(run())
