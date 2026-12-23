"""Exercise real adapters without sharing log sinks with other tests."""

import asyncio
from contextlib import contextmanager, redirect_stderr
import io
import logging
from pathlib import Path
from unittest.mock import Mock

import pytest

from takler.core import Bunch, NodeStatus
from takler.exceptions import FlowStateError
from takler.logging.backends import loguru_backend, stdlib_backend
from takler.logging.config import resolve_config
from takler.protocol.commands import (
    Command,
    EventCommand,
    ForceCommand,
    RequeueCommand,
    RunCommand,
)
from takler.server import batch, run_effect, scheduler as scheduler_module
from takler.server.handlers import CommandHandlers
from takler.server.scheduler import Scheduler
from takler.tasks.shell import ShellScriptTask


pytestmark = pytest.mark.parametrize("backend", ["stdlib", "loguru"])


@contextmanager
def log_tree(kind, monkeypatch, *, shell=None):
    stream = io.StringIO()
    with redirect_stderr(stream):
        if kind == "stdlib":
            logger = logging.getLogger("takler")
            for name, value in (
                ("handlers", []),
                ("filters", []),
                ("propagate", False),
                ("level", logging.INFO),
                ("_cache", {}),
            ):
                monkeypatch.setattr(logger, name, value)
            backend = stdlib_backend.StdlibBackend()
        else:
            from loguru._logger import Core

            isolated = loguru_backend._loguru_logger.bind()
            isolated._core = Core()
            monkeypatch.setattr(loguru_backend, "_loguru_logger", isolated)
            backend = loguru_backend.LoguruBackend()
        backend.apply_config(resolve_config({"level": "INFO"}, {}))
        adapter = backend.get_named_logger("server.scheduler")
        monkeypatch.setattr(scheduler_module, "logger", adapter)
        bunch = Bunch()
        flow = bunch.add_flow("f")
        if shell is not None:
            flow.add_task(shell)
        task = flow.add_task("t")
        task.add_event("ready")
        other = flow.add_task("other")
        flow.begin()
        scheduler = Scheduler(bunch)
        try:
            yield scheduler, task, other, adapter, stream
        finally:
            scheduler.query_service.close()
            if kind == "loguru":
                isolated.remove()
            else:
                backend._remove_managed_handlers(logger)


def test_control_rechecks_managed_console_and_suppression(backend, monkeypatch):
    with log_tree(backend, monkeypatch) as (scheduler, task, _, adapter, stream):
        for level in ("INFO", "WARNING", "INFO"):
            adapter._backend.apply_config(resolve_config({"level": level}, {}))
            assert run_effect._control_target(scheduler, task.node_path)[1] is task
            # The new console proof must not opt RUN into an active INFO sink.
            if level == "INFO":
                assert run_effect.controlled_run(scheduler, task.node_path) is None
            adapter.info("control marker")
        assert stream.getvalue().count("control marker") == 2


def test_unmanaged_sink_prevents_control_without_invoking_it(backend, monkeypatch):
    with log_tree(backend, monkeypatch) as (scheduler, task, _, adapter, _):
        sink = Mock()
        logger = adapter._logger
        if type(adapter) is stdlib_backend._StdlibNamedLogger:
            logger.handlers[0].addFilter(sink)
        else:
            logger.add(sink, level="INFO")
        assert run_effect._control_target(scheduler, task.node_path) is None
        sink.assert_not_called()


@pytest.mark.parametrize("target", ["on_commit", "find_node", "find_path", "command"])
def test_control_rejects_replaced_calls_without_executing_them(
    backend, monkeypatch, target
):
    with log_tree(backend, monkeypatch) as (scheduler, task, _, _, _):
        owner = {
            "on_commit": scheduler.query_changes,
            "find_node": scheduler.bunch,
            "find_path": scheduler.bunch,
            "command": run_effect.Reference,
        }[target]
        assert run_effect._control_target(scheduler, task.node_path) is not None
        spy = Mock()
        monkeypatch.setattr(owner, target, spy)
        assert run_effect._control_target(scheduler, task.node_path) is None
        spy.assert_not_called()


def test_control_rechecks_context_registry_and_live_reference(backend, monkeypatch):
    from takler.serialization.registry import TypeRegistry, using_registry

    with log_tree(backend, monkeypatch) as (scheduler, task, other, _, _):
        path = task.node_path
        with using_registry(TypeRegistry()):
            assert run_effect._control_target(scheduler, path) is None
        assert run_effect._control_target(scheduler, path)[1] is task
        monkeypatch.setattr(task, "_native_ref", other._native_ref)
        assert run_effect._control_target(scheduler, path) is None


@pytest.mark.parametrize("level", ["INFO", "WARNING"])
def test_reset_logs_each_item_and_never_snapshots_builtin_leaves(
    backend, level, monkeypatch
):
    with log_tree(backend, monkeypatch) as (scheduler, task, other, adapter, stream):
        adapter._backend.apply_config(resolve_config({"level": level}, {}))
        task.set_event("ready", True)
        spy = Mock(wraps=batch._snapshot)
        monkeypatch.setattr(batch, "_snapshot", spy)
        reply = scheduler.run_command_requeue(
            RequeueCommand(node_paths=["/f/t", "/f/t", "/f/other"])
        )
        assert reply.flag == 0
        assert [r.effect for r in reply.results] == ["applied", "none", "none"]
        assert not task.find_event("ready").value
        assert other.attempt_id is None
        spy.assert_not_called()
        text = stream.getvalue()
        assert text.count("Requeue: /f/t") == (2 if level == "INFO" else 0)
        assert text.count("Requeue: /f/other") == (1 if level == "INFO" else 0)


@pytest.mark.parametrize("level", ["INFO", "WARNING"])
def test_force_event_logs_each_occurrence_under_managed_logging(
    backend, level, monkeypatch
):
    with log_tree(backend, monkeypatch) as (scheduler, task, _, adapter, stream):
        adapter._backend.apply_config(resolve_config({"level": level}, {}))
        spy = Mock(wraps=batch._snapshot)
        monkeypatch.setattr(batch, "_snapshot", spy)
        target = task.node_path + ":ready"
        for state in ("set", "clear"):
            response = scheduler.run_command_force(
                ForceCommand(paths=[target, target], state=state)
            )
            assert response.flag == 0
            assert [r.effect for r in response.results] == ["applied", "none"]
            assert task.events[0].value is (state == "set")
            assert stream.getvalue().count(f"Force: {target} {state}") == (
                2 if level == "INFO" else 0
            )
        spy.assert_not_called()


def install_callback(kind, adapter, callback, monkeypatch):
    """Attach through the actual backend APIs, leaving dispatch intact."""
    logger = adapter._logger
    if type(adapter) is stdlib_backend._StdlibNamedLogger:
        if kind == "filter":
            logger.addFilter(lambda record: callback() or True)
        elif kind == "sink":
            handler = logging.Handler()
            handler.emit = lambda record: callback()
            logger.addHandler(handler)
        elif kind == "formatter":
            formatter = logging.Formatter()
            formatter.format = lambda record: callback() or record.getMessage()
            logger.handlers[0].setFormatter(formatter)
        elif kind == "bound":
            logger.handlers[0].addFilter(lambda record: callback() or True)
        else:
            factory = logging.getLogRecordFactory()

            def custom_factory(*args, **kwargs):
                record = factory(*args, **kwargs)
                if record.name == "takler" and record.getMessage().startswith("Force:"):
                    callback()
                return record

            monkeypatch.setattr(logging, "_logRecordFactory", custom_factory)
    elif kind == "filter":
        logger.add(lambda msg: None, filter=lambda record: callback() or True)
    elif kind == "sink":
        logger.add(lambda msg: callback(), catch=False)
    elif kind == "formatter":
        logger.add(lambda msg: None, format=lambda record: callback() or "{message}")
    elif kind == "global":
        logger.configure(patcher=lambda record: callback())
    else:
        adapter._logger = logger.patch(lambda record: callback())


@pytest.mark.parametrize("kind", ["filter", "sink", "formatter", "global", "bound"])
def test_user_logging_can_change_only_an_unrelated_node(backend, monkeypatch, kind):
    with log_tree(backend, monkeypatch) as (scheduler, task, other, adapter, _):
        calls = []
        spy = Mock(wraps=batch._snapshot)
        monkeypatch.setattr(batch, "_snapshot", spy)

        def mutate():
            calls.append(spy.call_count)
            other.suspend()

        install_callback(kind, adapter, mutate, monkeypatch)
        target = task.node_path + ":ready"
        assert run_effect.controlled_event(scheduler, target) is None
        assert not calls
        reply = scheduler.run_command_force(ForceCommand(paths=[target], state="clear"))
        assert reply.results[0].effect == "applied" and not task.events[0].value
        assert other.state.suspended and calls == [1] and spy.call_count == 2


@pytest.mark.parametrize("operation", ["reset", "force"])
@pytest.mark.parametrize(
    "error, flag, effect, shots",
    [
        (FlowStateError, 14, "partial", 2),
        (RuntimeError, 99, "unknown", 1),
    ],
)
def test_logging_failure_observes_dispatch_order_and_audits_once(
    backend, monkeypatch, operation, error, flag, effect, shots
):
    with log_tree(backend, monkeypatch) as (scheduler, task, other, adapter, _):
        audit = Mock()
        handler = CommandHandlers(scheduler, audit_logger=audit)
        spy = Mock(wraps=batch._snapshot)
        monkeypatch.setattr(batch, "_snapshot", spy)
        calls = []

        def interrupt():
            calls.append((task.events[0].value, spy.call_count))
            other.suspend()
            raise error("private text")

        install_callback("sink", adapter, interrupt, monkeypatch)
        if operation == "force":
            kind = Command.FORCE
            request = ForceCommand(paths=["/f/t:ready"], state="set")
        else:
            task.set_event("ready", True)
            kind = Command.REQUEUE
            request = RequeueCommand(node_paths=["/f/t"])
        reply = asyncio.run(handler.handle(kind, request))
        # Requeue logs before reset. Force logs after changing the event.
        assert calls == [(True, 1)] and spy.call_count == shots
        assert task.events[0].value and other.state.suspended
        assert reply.flag == 16 and reply.results[0].flag == flag
        assert reply.results[0].effect == effect
        audit.record.assert_called_once()
        record = audit.record.call_args.args[0]
        assert record.results == [r.model_dump() for r in reply.results]
        assert "private text" not in record.to_json_line() + reply.model_dump_json()


def test_reconfigure_during_callback_qualifies_next_occurrence(backend, monkeypatch):
    with log_tree(backend, monkeypatch) as (scheduler, task, other, adapter, _):
        spy = Mock(wraps=batch._snapshot)
        monkeypatch.setattr(batch, "_snapshot", spy)
        calls = []

        def reconfigure():
            calls.append(spy.call_count)
            other.suspend()
            adapter._backend.apply_config(resolve_config({"level": "WARNING"}, {}))

        # Use a callback before handler dispatch, outside any sink write lock.
        install_callback(
            "bound" if backend == "loguru" else "filter",
            adapter,
            reconfigure,
            monkeypatch,
        )
        reply = scheduler.run_command_force(
            ForceCommand(paths=["/f/t:ready"] * 2, state="clear")
        )
        assert [r.effect for r in reply.results] == ["applied", "none"]
        assert calls == [1] and other.state.suspended
        assert spy.call_count == 2 and not task.events[0].value


def test_backend_handled_error_keeps_success_and_off_target_effect(
    backend, monkeypatch
):
    with log_tree(backend, monkeypatch) as (scheduler, task, other, adapter, _):
        spy = Mock(wraps=batch._snapshot)
        monkeypatch.setattr(batch, "_snapshot", spy)
        calls = []

        def fail(*args):
            calls.append(spy.call_count)
            other.suspend()
            raise RuntimeError("handled by logging")

        if backend == "stdlib":
            monkeypatch.setattr(logging, "raiseExceptions", False)
            install_callback("formatter", adapter, fail, monkeypatch)
        else:
            adapter._logger.add(fail, catch=True)
        reply = scheduler.run_command_force(
            ForceCommand(paths=["/f/t:ready"], state="clear")
        )
        assert reply.flag == 0 and reply.results[0].effect == "applied"
        assert not task.events[0].value and other.state.suspended
        assert calls == [1] and spy.call_count == 2


def test_node_force_run_and_child_reports_keep_their_own_dispatch(backend, monkeypatch):
    with log_tree(backend, monkeypatch) as (scheduler, task, other, _, _):
        spy = Mock(wraps=batch._snapshot)
        monkeypatch.setattr(batch, "_snapshot", spy)
        assert run_effect.controlled_event(scheduler, "/f/t:ready") is not None
        assert run_effect.controlled_run(scheduler, task.node_path) is None
        result = scheduler.run_command_run(RunCommand(node_paths=[task.node_path]))
        assert result.flag == 0 and task.attempt_id and spy.call_count == 1
        scheduler.run_command_event(
            EventCommand(
                node_path=task.node_path,
                source_task_path=task.node_path,
                attempt_id=task.attempt_id,
                event_name="ready",
            )
        )
        assert task.events[0].value and spy.call_count == 1
        response = scheduler.run_command_force(
            ForceCommand(paths=["/f/t", "/f"], state="complete", recursive=True)
        )
        assert [r.effect for r in response.results] == ["applied", "applied"]
        assert task.state.node_status is other.state.node_status is NodeStatus.complete
        assert spy.call_count == 5


def test_redirected_console_revokes_control_after_write_is_replaced(
    backend, monkeypatch, tmp_path
):
    with log_tree(backend, monkeypatch) as (scheduler, task, other, adapter, _):
        target = task.node_path + ":ready"
        output = tmp_path / "console.log"
        with output.open("w") as stream, redirect_stderr(stream):
            adapter._backend.apply_config(resolve_config({"level": "INFO"}, {}))
            assert run_effect.controlled_event(scheduler, target) is not None
            original = stream.write
            calls = []

            def custom_write(message):
                calls.append(message)
                other.suspend()
                return original(message)

            stream.write = custom_write
            assert run_effect.controlled_event(scheduler, target) is None
            assert not calls
            response = scheduler.run_command_force(
                ForceCommand(paths=[target], state="clear")
            )
            assert response.results[0].effect == "applied"
            assert (
                len(calls) == 1 and not task.events[0].value and other.state.suspended
            )
        assert output.read_text().count("Force: /f/t:ready clear") == 1
        assert run_effect.controlled_event(scheduler, target) is None


@pytest.mark.parametrize("script", [None, "job.sh", Path("job.sh")])
def test_builtin_shell_sibling_preserves_event_evidence(backend, monkeypatch, script):
    shell = ShellScriptTask("job", script)
    shell.add_event("ready")
    with log_tree(backend, monkeypatch, shell=shell) as (scheduler, task, _, _, _):
        spy = Mock(wraps=batch._snapshot)
        monkeypatch.setattr(batch, "_snapshot", spy)
        command = ForceCommand(
            paths=["/f/t:ready", "/f/t:ready", "/f/job:ready"], state="set"
        )
        reply = scheduler.run_command_force(command)
        assert not reply.flag
        assert [r.effect for r in reply.results] == ["applied", "none", "applied"]
        assert task.events[0].value and shell.events[0].value
        spy.assert_not_called()
        # This proof is only about events, never the reset or RUN write set.
        assert run_effect.controlled_requeue(scheduler, task.node_path) is None
        assert run_effect.controlled_run(scheduler, task.node_path) is None
        assert scheduler.run_command_force(command).results[0].effect == "none"
        spy.assert_not_called()


@pytest.mark.parametrize(
    "override",
    [
        "subclass",
        "instance",
        "late_instance",
        "class",
        "path",
        "late_path",
        "missing_path",
        "path_class",
    ],
)
def test_shell_extension_anywhere_requires_snapshots(backend, monkeypatch, override):
    class CustomShell(ShellScriptTask):
        pass

    class Script(str):
        pass

    shell_type = CustomShell if override == "subclass" else ShellScriptTask
    path = Script("job.sh") if override == "path" else Path("job.sh")
    shell = shell_type("job", path)
    serialize = ShellScriptTask.to_dict
    if override == "instance":
        shell.to_dict = lambda: serialize(shell)
    with log_tree(backend, monkeypatch, shell=shell) as (scheduler, task, _, _, _):
        if override == "late_instance":
            shell.to_dict = lambda: serialize(shell)
        elif override == "class":
            monkeypatch.setattr(
                ShellScriptTask, "to_dict", lambda self: serialize(self)
            )
        elif override == "late_path":
            shell.script_path = Script("other.sh")
        elif override == "missing_path":
            del shell.script_path
        elif override == "path_class":
            as_str = type(path).__str__
            monkeypatch.setattr(type(path), "__str__", lambda self: as_str(self))
        target = task.node_path + ":ready"
        assert run_effect.controlled_event(scheduler, target) is None
        spy = Mock(wraps=batch._snapshot)
        monkeypatch.setattr(batch, "_snapshot", spy)
        result = scheduler.run_command_force(ForceCommand(paths=[target], state="set"))
        assert not result.flag and task.events[0].value
        # An unregistered type or deleted path makes the first snapshot
        # unavailable. The adapter then has nothing to compare after success.
        unavailable = override in ("subclass", "missing_path")
        assert spy.call_count == (1 if unavailable else 2)
