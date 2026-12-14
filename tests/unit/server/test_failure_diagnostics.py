"""Service errors identify the operation without echoing arbitrary payloads."""

import asyncio
import sys
from types import SimpleNamespace
from unittest.mock import patch

import pytest
from typer.testing import CliRunner

from takler.client._console import _check_response
from takler.core import Bunch, Flow
from takler.exceptions import CoreBindingError, FlowStateError, TaklerError
from takler.schema.definition import DefinitionError, parse_definition
from takler.serialization import export_definition
from takler.server import TaklerServer
from takler.server.auth import (
    CallCredentials,
    reset_call_credentials,
    set_call_credentials,
)
from takler.server.checkpoint import CheckpointRestoreError
from takler.server.cli import app
from takler.server.connect_config import ExceptionPolicy
from takler.server.handlers import CommandHandlers, command_error_response
from takler.server.scheduler import Scheduler


SECRET = "private-fixture-86955"


def test_definition_reports_the_field_and_next_step():
    data = export_definition(Flow("demo")).model_dump(mode="json")
    data["root"]["user_parameters"] = [{"name": "TAKLER_PASS", "value": SECRET}]
    with pytest.raises(DefinitionError) as caught:
        parse_definition(data)
    error = caught.value
    assert error.code == "forbidden_field"
    assert "parameters" in error.document_path
    assert "Remove reserved" in error.hint
    assert SECRET not in str(error) + repr(error.__notes__)


@pytest.mark.parametrize("module", [None, SimpleNamespace(SERVICE_API=-1)])
def test_unavailable_binding_is_actionable_in_python_and_cli(module, monkeypatch):
    monkeypatch.delenv("TAKLER_CORE_BACKEND", raising=False)
    monkeypatch.setitem(sys.modules, "takler_core_native", module)
    with pytest.raises(CoreBindingError) as error:
        TaklerServer()
    assert isinstance(error.value, TaklerError)
    assert isinstance(error.value, RuntimeError)
    assert "start server" in str(error.value) and "takler[server]" in str(error.value)
    result = CliRunner().invoke(app, [])
    assert result.exit_code == 1 and "takler[server]" in result.stderr
    assert "Traceback" not in result.stderr


def test_bad_config_keeps_yaml_contents_out_of_the_console_and_log(
    tmp_path, monkeypatch
):
    path = tmp_path / "config.yaml"
    path.write_text(f"server: [{SECRET}")
    result = CliRunner().invoke(app, ["--config", str(path)])
    assert result.exit_code != 0 and "configuration" in result.stderr
    assert SECRET not in result.output
    monkeypatch.setenv("TAKLER_CONNECT_FILE", str(path))
    from takler.server import cli

    with patch.object(cli, "logger") as log:
        assert cli.resolve_connect_config() is None
    assert SECRET not in str(log.warning.call_args)


def test_failure_in_task_body_logs_operation_and_location_without_exception_text():
    root = Bunch()
    scheduler = Scheduler(root, exception_policy=ExceptionPolicy.FAIL_FAST)
    flow = root.add_flow("forecast")
    job = flow.add_task("download")

    def fail_in_plugin():
        raise RuntimeError(SECRET)

    job.do_run = fail_in_plugin
    flow.begin()
    with patch("takler.server.scheduler.logger") as log:
        asyncio.run(asyncio.wait_for(scheduler.run(), 2))
    detail = log.error.call_args.args[0]
    assert "forecast" in detail and "RuntimeError" in detail
    assert "fail_in_plugin" in detail and "Check" in detail
    assert SECRET not in str(log.mock_calls)
    assert not log.error.call_args.kwargs.get("exc_info")


@pytest.mark.parametrize("foreign", [True, False])
def test_rpc_and_cli_rejection_keep_codes_and_hide_credentials(foreign, capsys):
    handlers = CommandHandlers(Scheduler(Bunch()))
    credentials = CallCredentials(job_password="short", secret=SECRET)

    def failure():
        if foreign:
            raise RuntimeError("untrusted plugin text")
        raise FlowStateError(f"state conflict {SECRET} short")

    token = set_call_credentials(credentials)
    try:
        with patch("takler.server.handlers.logger") as log:
            response = asyncio.run(
                handlers._handle_command(
                    "RunCommandBegin", f"node={SECRET}", failure, command_error_response
                )
            )
    finally:
        reset_call_credentials(token)
    assert response.flag == (99 if foreign else 14)
    assert "RunCommandBegin" in log.error.call_args.args[0]
    assert not log.error.call_args.kwargs.get("exc_info")
    with pytest.raises(SystemExit) as exit_error:
        _check_response(response, SystemExit)
    assert exit_error.value.code == (3 if foreign else 1)
    stderr = capsys.readouterr().err
    assert ("server log" if foreign else "flow state") in stderr
    for value in (SECRET, "short", "untrusted plugin text"):
        assert value not in str(log.mock_calls) + response.message + stderr


def test_invalid_utf8_checkpoint_does_not_echo_bytes(tmp_path):
    path = tmp_path / "damaged.check"
    data = SECRET.encode() + b"\xff"
    path.write_bytes(data)
    server = TaklerServer(checkpoint_file=path)
    with patch("takler.server.checkpoint.logger") as log:
        with pytest.raises(CheckpointRestoreError) as caught:
            server.checkpoint_manager.restore()
    assert "Keep both files" in str(caught.value) and path.read_bytes() == data
    assert "UnicodeDecodeError" in str(log.mock_calls)
    assert SECRET not in str(log.mock_calls) + str(caught.value)
