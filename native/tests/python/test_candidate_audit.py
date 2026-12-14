"""Damage the unpublished import after document validation, then retry it."""

import json
from uuid import uuid4

import pytest

from takler._native.builder import Layout
from takler.core import Bunch, HaltCause, NodeStatus
from takler.server.checkpoint import CheckpointManager, CheckpointRestoreError
from takler.server.scheduler import Scheduler


def original(path):
    root = Bunch("root")
    flow = root.add_flow("f")
    flow.add_limit("shared", 2)
    job = flow.add_task("work")
    job.add_in_limit("shared", tokens=2)
    follow = flow.add_task("next")
    follow.add_trigger("/f/work == complete")
    flow.begin()
    assert job.run()
    assert CheckpointManager(root, checkpoint_file=path).write_checkpoint()
    return job.attempt_id


@pytest.mark.parametrize(
    "damage",
    [
        "holder",
        "count",
        "attempt_id",
        "job_password",
        "substituted",
        "definition_generation",
        "dependency",
        "halt",
        "path",
    ],
)
def test_candidate_rejected_before_publication(tmp_path, monkeypatch, damage):
    monkeypatch.setenv("TAKLER_CORE_BACKEND", "rust")
    path = tmp_path / "state"
    identity = original(path)
    root = Bunch("current", host="localhost", port="4302")
    flow = root.add_flow("f")
    local = flow.add_task("work")
    flow.begin()
    scheduler = Scheduler(root)
    manager = CheckpointManager(root, checkpoint_file=path)
    manager.query_scheduler = scheduler
    tree = scheduler.core_backend.tree
    engine, handle = tree.core, local._native_ref
    before = scheduler.version_store.pin()
    encode = Layout.encode
    audited = []

    def damaged(layout):
        raw = json.loads(encode(layout))
        assert raw["halted"] and "recovery" in raw["causes"]
        incoming = raw["definition"]["root"]["flows"][0]
        if damage == "holder":
            raw["usage"][0][3] = ["/f/next"]
        elif damage == "count":
            raw["usage"][0][2] = 1
        elif damage == "dependency":
            incoming["children"][0]["in_limits"][0]["limit_name"] = "missing"
        elif damage == "halt":
            raw["halted"], raw["causes"] = False, []
        elif damage == "path":
            incoming["children"][0]["name"] = "other"
        else:
            name = "job_password" if damage == "substituted" else damage
            field = next(f for f in raw["fields"] if f[0] == 1 and f[1] == name)
            field[3] = "" if damage == "job_password" else str(uuid4())
        audited.append(True)
        return json.dumps(raw).encode()

    try:
        with monkeypatch.context() as patch:
            patch.setattr(Layout, "encode", damaged)
            with pytest.raises(CheckpointRestoreError):
                manager.restore()
        assert audited == [True]
        assert tree.core is engine and handle.resolve() is local
        assert scheduler.version_store.pin() is before and root.name == "current"
        local.suspend()
        assert scheduler.version_store.pin().native.state("/f/work")[1]
        assert manager.restore()
        assert root.server_config.port == "4302"
        assert root.server_state.halt_causes == [HaltCause.recovery]
        job = root.find_node("/f/work")
        assert (
            job.attempt_id == identity and job.state.node_status is NodeStatus.submitted
        )
        assert root.find_flow("f").limits[0].node_paths == {"/f/work"}
        with pytest.raises(RuntimeError, match="detached"):
            handle.command("suspend")
        assert not job.state.suspended
        job.complete()
        assert root.find_flow("f").limits[0].value == 0
        assert root.find_node("/f/next").check_dependencies()
    finally:
        scheduler.query_service.close()


def test_linked_tree_validates_recovery_without_a_query_scheduler(
    tmp_path, monkeypatch
):
    import takler_core_native as native

    path = tmp_path / "state"
    attempt = original(path)
    root = Bunch()
    scheduler = Scheduler(root)
    tree = scheduler.core_backend.tree
    manager = CheckpointManager(root, checkpoint_file=path)
    validated = []
    original_validate = native.validate_recovery

    def observe(*args):
        validated.append(len(args[0]))
        return original_validate(*args)

    monkeypatch.setattr(native, "validate_recovery", observe)
    assert manager.restore()
    assert validated == [2]
    current = root.find_node("/f/work")
    assert current.attempt_id == attempt
    assert current._native_ref.tree is tree
    assert root.find_flow("f").find_limit("shared").node_paths == {current.node_path}
