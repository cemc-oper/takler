"""Run the guide's scripts unchanged. Observe two real transports with operator auth."""

import asyncio
import os
from pathlib import Path
import shutil
import subprocess
import sys

import pytest

from takler.core import Flow, NodeStatus
from takler.serialization import export_definition
from takler.tasks.shell import ShellScriptTask
from tests.integration.server.test_monitor_client import endpoint

pytestmark = pytest.mark.integration
EXAMPLES = Path(__file__).resolve().parents[3] / "doc/examples"
CHECK = EXAMPLES / "monitoring/check_flow.py"
OBSERVE = EXAMPLES / "monitoring/observe.py"


def inventory(root):
    return {p: p.read_bytes() if p.is_file() else None for p in root.rglob("*")}


@pytest.mark.skipif(os.name != "posix", reason="template checks require POSIX")
@pytest.mark.parametrize(
    "template,code,expected",
    [
        (None, 0, "passed nodes=2 jobs=1"),
        ("echo {{ PRIVATE }}", 0, "passed nodes=2 jobs=1"),
        ("echo {{ MISSING }}", 1, "/test/t1 template undefined 1"),
        ('{% include "../private" %}', 1, "outside_roots"),
        ("{% include VARIABLE %}", 3, "unsupported_statement"),
    ],
)
def test_preflight_never_materializes_preview(tmp_path, template, code, expected):
    root = tmp_path / "getting_started/test"
    root.mkdir(parents=True)
    script = tmp_path / "monitoring/check_flow.py"
    script.parent.mkdir()
    shutil.copyfile(CHECK, script)
    args = []
    if template is None:
        for name in ("head", "task1", "tail"):
            shutil.copy(EXAMPLES / f"getting_started/test/{name}.takler", root)
    else:
        flow = Flow("test")
        flow.add_parameter("TAKLER_HOME", str(tmp_path / "jobs"))
        flow.add_parameter("PRIVATE", "sensitive-example-value")
        task = root / "task1.takler"
        task.write_text(template)
        flow.add_task(ShellScriptTask("t1", task))
        definition = tmp_path / "flow.json"
        definition.write_text(export_definition(flow).model_dump_json())
        args = ["--definition", str(definition), "--root", str(root)]
    before = inventory(tmp_path)
    result = subprocess.run(
        [sys.executable, "-B", str(script), *args],
        cwd=tmp_path,
        capture_output=True,
        text=True,
        timeout=15,
    )
    assert result.returncode == code, (result.stdout, result.stderr)
    assert expected in result.stdout and "inputs" in result.stdout
    assert result.stdout.startswith(
        {0: "passed ", 1: "failed ", 3: "unverified "}[code]
    )
    assert "sensitive-example-value" not in result.stdout + result.stderr
    assert inventory(tmp_path) == before


async def observe(client, kind, key, *args, code=0, on_timeout=None):
    env = {k: v for k, v in os.environ.items() if not k.startswith("TAKLER_")}
    env["TAKLER_SECRET_FILE"] = str(key)
    proc = await asyncio.create_subprocess_exec(
        sys.executable,
        "-B",
        str(OBSERVE),
        "--host",
        client.host,
        "--port",
        str(client.port),
        "--transport",
        kind,
        "--scope",
        "/f",
        *args,
        env=env,
        cwd=key.parent,
        stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.PIPE,
    )
    output = b""
    try:
        async with asyncio.timeout(30):
            if on_timeout:
                while line := await proc.stdout.readline():
                    output += line
                    if line.startswith(b"result timeout "):
                        on_timeout()
                        break
            rest, errors = await proc.communicate()
    finally:
        if proc.returncode is None:
            proc.kill()
            await proc.wait()
    text = (output + rest).decode()
    assert key.read_text().strip() not in text + errors.decode()
    assert proc.returncode == code, (text, errors)
    return text


@pytest.mark.parametrize("kind", ["grpc", "http"])
def test_upgrade_probe_and_required_branch_failure(tmp_path, kind):
    async def run():
        async with endpoint(tmp_path, kind) as (server, flow, client, store, key):
            flow.begin()
            required, exit_task = flow.children[1:3]
            required.run()
            required.init("controlled")
            required.abort("private abort message")
            server.version_store.flush()
            readers = server.query_service.monitors

            text = await observe(client, kind, key)
            assert "current /f " in text
            assert (
                "nodes 5 groups summary definition parameters runtime artifacts service"
                in text
            )
            assert "result" not in text and not readers.readers

            failure = await observe(
                client,
                kind,
                key,
                "--exit",
                exit_task.node_path,
                "--required",
                required.node_path,
                code=1,
            )
            assert "result failed required_failed" in failure
            assert f"{required.node_path} aborted 1 reported_abort" in failure
            assert "private abort message" not in failure
            assert exit_task.state.node_status == NodeStatus.queued
            assert not readers.readers and not readers.budget.retained
            key.write_text("wrong-operator\n")
            assert (
                await observe(client, kind, key, code=4)
            ).strip() == "monitor denied"
            assert not readers.readers

    asyncio.run(run())


@pytest.mark.parametrize("kind", ["grpc", "http"])
@pytest.mark.parametrize(
    "outcome,code", [("timeout", 3), ("success", 0), ("attempt_changed", 4)]
)
def test_timeout_is_observation_only(tmp_path, kind, outcome, code):
    async def run():
        async with endpoint(tmp_path, kind) as (server, flow, client, store, key):
            flow.begin()
            task = flow.children[1]
            task.run()
            task.init("first")
            server.version_store.flush()
            first = task.attempt_id

            def after_timeout():
                assert task.attempt_id == first
                assert task.state.node_status == NodeStatus.active
                assert not server.should_stop
                if outcome == "attempt_changed":
                    task.run()
                    task.init("second")
                    assert task.attempt_id != first
                if outcome != "timeout":
                    task.complete()
                    server.version_store.flush()

            again = ["--again", "5"] if outcome != "timeout" else []
            result = await observe(
                client,
                kind,
                key,
                "--exit",
                task.node_path,
                "--timeout",
                "1",
                *again,
                code=code,
                on_timeout=after_timeout,
            )
            assert "result timeout deadline" in result
            assert f"{task.node_path} active 1 init" in result
            if outcome == "success":
                assert "result success required_complete" in result
                assert task.attempt_id == first
            elif outcome == "attempt_changed":
                assert "result attempt_changed attempt_mismatch" in result
                assert "result success" not in result
            else:
                assert result.count("result ") == 1
                assert task.state.node_status == NodeStatus.active
            assert not server.should_stop and not server.query_service.monitors.readers

    asyncio.run(run())
