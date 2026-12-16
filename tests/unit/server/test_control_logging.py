"""Exercise real adapters without sharing log sinks with other tests."""

from contextlib import contextmanager, redirect_stderr
import io
import logging
from unittest.mock import Mock

import pytest

from takler.core import Bunch
from takler.logging.backends import loguru_backend, stdlib_backend
from takler.logging.config import resolve_config
from takler.protocol.commands import ForceCommand, RequeueCommand
from takler.server import batch, run_effect, scheduler as scheduler_module
from takler.server.scheduler import Scheduler


pytestmark = pytest.mark.parametrize("backend", ["stdlib", "loguru"])


@contextmanager
def log_tree(kind, monkeypatch):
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
