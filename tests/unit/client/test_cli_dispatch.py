"""Match installed job invocations to the full Typer command tree."""

import os
import subprocess
import sys
from types import SimpleNamespace
from uuid import uuid4

import pytest
from typer.testing import CliRunner

from takler.client import _console, cli
from takler.client.grpc_transport import GrpcTransport
from takler.exceptions import ClientConnectionError
from takler.server.protocol import takler_pb2


@pytest.fixture
def job(monkeypatch):
    for name in tuple(os.environ):
        if (
            name.startswith("TAKLER_")
            or name == "NO_TAKLER"
            or name.endswith("_COMPLETE")
        ):
            monkeypatch.delenv(name)
    attempt = str(uuid4())
    monkeypatch.setenv("TAKLER_NAME", "/flow/task")
    monkeypatch.setenv("TAKLER_ATTEMPT_ID", attempt)
    monkeypatch.setenv("TAKLER_PASS", "job-test-value")
    monkeypatch.setenv("TAKLER_TRANSPORT", "grpc")
    return attempt


@pytest.mark.parametrize(
    "args",
    [
        ["init", "--task-id", "17"],
        ["complete"],
        ["abort", "--reason", "script exit=1"],
        ["event", "--event-name", "ready"],
        ["meter", "--meter-value", "07", "--meter-name", "progress"],
    ],
)
@pytest.mark.skipif(os.name == "nt", reason="Typer expands arguments on Windows")
@pytest.mark.parametrize("flag", [0, 15])
@pytest.mark.parametrize("explicit", [False, True])
def test_script_calls_match_typer(job, args, flag, explicit, monkeypatch, capsys):
    if explicit:
        args = [*args, "--node-path", "/flow/other"]
    calls = []

    def rpc(request, timeout, metadata):
        calls.append((request, timeout, metadata))
        return takler_pb2.ServiceResponse(flag=flag, message="first\nsecond")

    def connect(transport):
        method = "RunCommand" + args[0].capitalize()
        transport.stub = SimpleNamespace(**{method: rpc})

    monkeypatch.setattr(GrpcTransport, "open", connect)
    expected = CliRunner().invoke(cli.app, args)
    assert len(calls) == 1 and (expected.exit_code == 0) == (flag == 0)
    monkeypatch.setattr(sys, "argv", ["takler-client-py", *args])
    if flag:
        with pytest.raises(SystemExit) as exc:
            _console.main()
        assert exc.value.code == expected.exit_code
    else:
        assert _console.main() is None
    actual = capsys.readouterr()
    assert actual.out == expected.stdout and actual.err == expected.stderr
    assert len(calls) == 2 and calls[1] == calls[0]
    options = calls[1][0].child_options
    assert options.attempt_id == job
    assert options.node_path == ("/flow/other" if explicit else "/flow/task")
    if args[0] in ("event", "meter"):
        assert options.source_task_path == "/flow/task"
    assert ("takler-pass", "job-test-value") in calls[1][2]


@pytest.mark.parametrize(
    "args",
    [
        [],
        ["--help"],
        ["init", "--help"],
        ["ping"],
        ["complete", "--port", "1234"],
        ["complete", "--node-path", "/task", "--node-path", "/other"],
        ["complete", "--attempt-id", "bad"],
        ["complete", "--host=x"],
        ["init"],
        ["init", "--task_id", "wrong"],
        ["init", "--task-id"],
        ["init", "--task-id", ""],
        ["abort"],
        ["abort", "--reason", "--help"],
        ["event", "--event-name", "ok", "--source-task-path", "/flow/source"],
        ["meter", "--meter-name", "value", "--meter-value", "-1"],
        ["meter", "--meter-value", "3", "--meter-value", "2"],
        ["__class__"],
    ],
)
def test_nonstandard_arguments_keep_typer(job, args, monkeypatch):
    monkeypatch.setattr(sys, "argv", ["takler-client-py", *args])
    monkeypatch.setattr(cli, "app", lambda: "full")
    assert _console.main() == "full"


@pytest.mark.parametrize(
    "name,value",
    [
        ("NO_TAKLER", ""),
        ("_TAKLER_CLIENT_PY_COMPLETE", "complete_bash"),
        ("TAKLER_NAME", ""),
        ("TAKLER_ATTEMPT_ID", ""),
    ],
)
def test_environment_can_require_typer(job, name, value, monkeypatch):
    monkeypatch.setenv(name, value)
    assert _console._script_options(["complete"]) is None


@pytest.mark.skipif(os.name == "nt", reason="Typer expands arguments on Windows")
@pytest.mark.parametrize(
    "error,code",
    [
        (ClientConnectionError("unreachable\nserver"), 4),
        (RuntimeError("failure"), 3),
        (KeyboardInterrupt(), 130),
    ],
)
def test_failure_is_not_dispatched_again(job, error, code, monkeypatch, capsys):
    attempts = []

    def fail(**kwargs):
        attempts.append(kwargs)
        raise error

    monkeypatch.setattr(sys, "argv", ["takler-client-py", "complete"])
    monkeypatch.setattr(
        _console, "create_client", lambda: SimpleNamespace(complete=fail)
    )
    with pytest.raises(SystemExit) as exc:
        _console.main()
    assert exc.value.code == code
    assert attempts == [dict(node_path="/flow/task", attempt_id=job)]
    err = capsys.readouterr().err
    assert "Traceback" not in err and len(err.splitlines()) == int(code != 130)


def test_bad_attempt_never_opens_channel(job, monkeypatch, capsys):
    monkeypatch.setenv("TAKLER_ATTEMPT_ID", "invalid")
    monkeypatch.setattr(sys, "argv", ["takler-client-py", "complete"])
    monkeypatch.setattr(
        GrpcTransport,
        "open",
        lambda _: pytest.fail("invalid attempt reached transport"),
    )
    with pytest.raises(SystemExit) as exc:
        _console.main()
    assert exc.value.code == 1
    assert "invalid or missing attempt_id" in capsys.readouterr().err


@pytest.mark.skipif(os.name == "nt", reason="Typer expands arguments on Windows")
def test_script_process_defers_typer(job):
    subprocess.run(
        [
            sys.executable,
            "-B",
            "-c",
            """
import sys
from types import SimpleNamespace
from takler.client import _console
calls=[]
_console.create_client=lambda: SimpleNamespace(complete=lambda **kw:calls.append(kw))
sys.argv=["takler-client-py","complete"]
_console.main()
assert len(calls)==1
assert "typer" not in sys.modules and "takler.client.cli" not in sys.modules
""",
        ],
        check=True,
    )
