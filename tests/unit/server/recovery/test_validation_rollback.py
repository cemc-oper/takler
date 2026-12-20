"""Going back to the full decoder must not release an uncertain submission."""

import asyncio
import json
from stat import S_IMODE

import pytest

from takler.core import NodeStatus
from takler.serialization.version import CheckpointValidation
from takler.server.checkpoint import CheckpointTrace
from takler.server.recovery.control import Authority


@pytest.mark.parametrize("source", ["primary", "backup", "fallback"])
def test_return_to_python_with_unresolved_submission(lab, source):
    lab.seed("unknown")
    lab.add("intent")
    lab.publish()
    trace = lab.manager.trace = CheckpointTrace("candidate")
    lab.manager.validation = CheckpointValidation.REUSE

    async def save_pair():
        assert await lab.manager.write_checkpoint_async()
        assert await lab.manager.write_checkpoint_async()

    asyncio.run(save_pair())
    records = [e for e in trace.snapshot()["events"] if e["stage"] == "validated"]
    assert len(records) == 2 and all(e["validation"] == "reuse" for e in records)
    path, backup = lab.path, lab.manager.backup_file
    original = path.read_bytes() if source == "primary" else backup.read_bytes()
    assert path.read_bytes() != backup.read_bytes()
    if source == "backup":
        path.unlink()
    elif source == "fallback":
        path.write_bytes(b"{")
    server = lab.restart()
    expected = "primary" if source == "primary" else "backup"
    assert lab.manager.restore_summary["source"] == expected
    lab.manager.validation = CheckpointValidation.PYTHON
    lab.manager.trace = CheckpointTrace("rollback")
    authority = Authority("trusted/operator", lambda: True)

    def protected():
        view = lab.inspect()
        assert view.unresolved and server.bunch.recovery_held
        assert lab.a.state.node_status == NodeStatus.submitted
        assert lab.a.attempt_id == lab.attempt and lab.a.submission_unknown_reason
        assert lab.limit.value == 1 and set(lab.limit.node_paths) == {"/f/a"}
        assert asyncio.run(lab.manager.recovery.resume(authority)).flag == 33
        assert not server.bunch.find_node("/other/wait").attempt_id

    protected()
    assert asyncio.run(lab.manager.write_checkpoint_async())
    (point,) = [e for e in lab.manager.trace.events if e["stage"] == "validated"]
    assert point["validation"] == "python" and point["reused_rows"] == 0
    assert backup.read_bytes() == original
    for file in (path, backup):
        assert S_IMODE(file.stat().st_mode) == 0o600
        doc = json.loads(file.read_bytes())
        assert doc["format_version"] == 3
        assert doc["secrets"]["job_passwords"]["/f/a"] == dict(
            attempt_id=lab.attempt, password=lab.a.job_password
        )
    protected()
    server = lab.restart()
    assert lab.manager.restore_summary["source"] == "primary"
    protected()
