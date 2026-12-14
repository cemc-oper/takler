"""Private, loopback-only job execution and child RPC checks."""

from pathlib import Path
import shlex
import time

from takler.core import Flow, NodeStatus
from takler.serialization import export_definition
from takler.tasks import ShellScriptTask
from tests.integration.conftest import ServerRunner


def wait_for(condition):
    deadline = time.monotonic() + 10
    while not condition():
        if time.monotonic() > deadline:
            raise AssertionError("timed out waiting for job state")
        time.sleep(0.02)


def test_two_real_processes_and_child_rpc(tmp_path, monkeypatch):
    monkeypatch.setenv("TAKLER_CORE_BACKEND", "rust")
    runner = ServerRunner(tmp_path / "state.check", interval_main_loop=0.03)
    flow = Flow("jobs")
    flow.add_parameter("TAKLER_HOME", str(tmp_path))
    marker = tmp_path / "started"
    script = tmp_path / "launch.takler"
    script.write_text(
        "#!/bin/sh\n"
        + 'printf "%s\\n" "{{ TAKLER_ATTEMPT_ID }}" >> '
        + shlex.quote(str(marker))
        + "\n"
    )
    flow.add_task(ShellScriptTask("job", script))
    fail = tmp_path / "fail.takler"
    fail.write_text("#!/bin/sh\nexit 17\n")
    flow.add_task(ShellScriptTask("failure", fail))
    definition = tmp_path / "jobs.json"
    definition.write_text(export_definition(flow).model_dump_json())
    runner.start()
    client = runner.make_client()
    try:
        client.start()
        assert client.run_command_load(flow_file_path=str(definition)).flag == 0
        assert client.run_command_begin(flow_name="jobs").flag == 0
        root = runner.server.bunch
        path = "/jobs/job"
        node = root.find_node(path)
        failed = root.find_node("/jobs/failure")
        wait_for(
            lambda: (
                marker.exists()
                and marker.read_text()
                and failed.state.node_status is NodeStatus.aborted
            )
        )
        first = node.attempt_id
        assert marker.read_text().splitlines() == [first] and failed.try_no == 1
        assert client.run_command_init(path, "child", first).flag == 0
        assert client.run_command_complete(path, first).flag == 0
        assert client.run_command_requeue([path]).flag == 0
        wait_for(lambda: len(marker.read_text().splitlines()) >= 2)
        second = node.attempt_id
        assert first != second
        assert client.run_command_complete(path, first).flag != 0
        assert (
            node.attempt_id == second and node.state.node_status is NodeStatus.submitted
        )
        assert client.run_command_complete(path, second).flag == 0
        assert node.state.node_status is NodeStatus.complete
        assert marker.read_text().splitlines() == [first, second]
        assert failed.try_no == 1 and Path(node.job_path).is_file()
        assert runner.server.scheduler.core_backend.calls > 0
    finally:
        client.close_channel()
        runner.stop()
