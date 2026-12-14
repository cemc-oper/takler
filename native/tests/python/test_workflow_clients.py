"""Drive a running attempt through independent consumers on the same wire."""

import json
import os
import subprocess
import time

import pytest

from native.tests.python.test_transports import live_query
from takler.core import Flow
from takler.exceptions import QueryResponseError
from takler.serialization import export_definition
from takler.tui.service import TaklerTuiService
from tests.integration.test_query_a_matrix import _environment


def compare_readers(client, transport, view, binary):
    fresh = client.query_client.read_snapshot()
    result = subprocess.run(
        [binary, "snapshot", "--scope", "/", "--fields", "summary"],
        env=_environment(transport, client.port),
        timeout=15,
        capture_output=True,
        text=True,
        check=True,
    )
    full = json.loads(result.stdout)
    assert "job_password" not in result.stdout
    assert full["completion"]["total_nodes"] == len(view.ordered_paths)
    # Calendar updates can publish a revision between independent RPCs.
    # Bracket the Go read with two Python reads and compare all summaries.
    later = client.query_client.read_since(fresh)
    version = full["completion"]["state_version"]
    assert view.revision <= fresh.revision <= version <= later.revision
    assert set(full["nodes_by_path"]) == set(view.ordered_paths)
    assert fresh.ordered_paths == later.ordered_paths == view.ordered_paths
    for path in view.ordered_paths:
        node = view.get(path)
        assert fresh.get(path) == later.get(path) == node
        summary = full["nodes_by_path"][path]["summary"]
        assert summary["status"] == node.status
        assert summary["suspended"] == node.suspended
        assert summary.get("attempt_id") == node.attempt_id
        assert summary.get("submission_unknown") == node.submission_unknown
        assert summary["node_kind"] == node.node_kind
        assert summary["type_id"] == node.type_id


@pytest.mark.parametrize("transport", ["grpc", "http"])
def test_active_attempt_survives_control_and_reconnect(tmp_path, transport):
    binary = os.environ.get("TAKLER_QUERY_GO_CLIENT")
    if not binary:
        pytest.skip("set TAKLER_QUERY_GO_CLIENT to the paired binary")

    def definition(name, task):
        flow = Flow(name)
        flow.add_task(task)
        path = tmp_path / f"{name}-{task}.json"
        path.write_text(export_definition(flow).model_dump_json())
        return str(path)

    active = "/running/job"
    with live_query(tmp_path, transport) as (_, client):
        assert not client.run_command_load(definition("running", "job")).flag
        assert not client.run_command_begin("running").flag
        deadline = time.monotonic() + 5
        while not (
            attempt := client.query_client.read_snapshot().get(active).attempt_id
        ):
            assert time.monotonic() < deadline
            time.sleep(0.02)
        assert not client.run_command_init(active, "local", attempt).flag

        with TaklerTuiService(client.host, client.port, transport) as tui:
            original = tui.read_snapshot()
            assert original.get(active).status == "active"
            tui.suspend(["/f/b"])
            paused = tui.read_since(original)
            assert paused.get("/f/b").suspended and not original.get("/f/b").suspended
            compare_readers(client, transport, paused, binary)
            tui.resume(["/f/b"])
            resumed = tui.read_since(paused)
            assert not resumed.get("/f/b").suspended
            with pytest.raises(QueryResponseError) as cancelled:
                tui.read_since(resumed, cancelled=lambda: True)
            assert cancelled.value.code == "cancelled"
            # Replace begins the new definition. Keep its first task queued
            # while the readers compare it, without halting /running.
            tui.suspend(["/f"])
            tui.close()

            assert not client.run_command_replace("/f", definition("f", "new")).flag
            # Replacement invalidates a subtree. Follow the TUI refresh
            # contract by rebuilding before presenting the new tree.
            invalidated = tui.read_since(resumed)
            assert set(invalidated.stale_scopes).intersection({"/", "/f"})
            updated = tui.read_snapshot()
            assert not updated.stale_scopes
            assert updated.revision >= invalidated.revision
            assert "/f/new" in updated.ordered_paths
            assert updated.get("/f").suspended
            assert updated.get("/f/new").status == "queued"
            assert "/f/b" not in updated.ordered_paths
            assert updated.get(active).attempt_id == attempt
            assert updated.get(active).status == "active"
            compare_readers(client, transport, updated, binary)
            assert not client.run_command_complete(active, attempt).flag
            final = tui.read_since(updated)
            assert final.get(active).status == "complete"
            assert original.get(active).status == "active"
            compare_readers(client, transport, final, binary)
