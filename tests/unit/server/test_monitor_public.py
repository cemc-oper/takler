"""Human-authored public expectations, independent of the monitor encoder."""

import json

import pytest

from takler.client.full_snapshot import FullSnapshotClient
from takler.core import Bunch, Flow
from takler.server.scheduler import Scheduler
from takler.tasks.shell import ShellScriptTask
from tests.full_snapshot_fixtures import _LocalTransport


def public_tree(*hidden):
    bunch = Bunch("root", host="localhost", port="41001")
    bunch.add_parameter("TAKLER_HOME", "/forecast")
    bunch.add_parameter("SECRET", "hidden-sample")
    flow = bunch.add_flow(Flow("f"))
    flow.add_parameter("CITY", "北京")
    stage = flow.add_container("c")
    stage.add_limit("workers", 2)
    task = ShellScriptTask("t", script_path="/templates/shell")
    stage.append_child(task)
    task.add_parameter({"CITY": None, "EMPTY": ""})
    task.add_event("ready")
    task.add_meter("step", 0, 100)
    task.add_in_limit("workers")
    task.job_password = "never-public"
    return Scheduler(bunch, query_redacted_parameters=("SECRET", *hidden)), flow


def parameter(name, value, source="/"):
    return dict(name=name, value=value, source_path=source, redacted=False)


def check_public(nodes, service, ancestors, generation):
    path = "/f/c/t"
    assert list(nodes) == ["/", "/f", "/f/c", path]
    assert [(n["parent_path"], n["child_paths"]) for n in nodes.values()] == [
        (None, ["/f"]),
        ("/", ["/f/c"]),
        ("/f", [path]),
        ("/f/c", []),
    ]
    assert nodes["/"]["summary"]["definition_generation"] is None
    defaults = [
        parameter("TAKLER_HOST", "localhost"),
        parameter("TAKLER_PORT", "41001"),
        parameter("TAKLER_HOME", "."),
    ]
    assert service == dict(
        flag=0,
        message="",
        status="running",
        status_reason=None,
        halt_causes=[],
        last_checkpoint_at=None,
        restore_summary=None,
        generated_defaults=defaults,
    )
    root = dict(
        generated=defaults,
        user=[
            parameter("TAKLER_HOME", "/forecast"),
            dict(name="SECRET", source_path="/", redacted=True),
        ],
    )
    assert nodes["/"]["groups"]["parameters"] == root
    assert ancestors == [
        dict(source_path="/f/c", user=[], generated=[]),
        dict(
            source_path="/f",
            user=[parameter("CITY", "北京", "/f")],
            generated=[parameter("DATE", None, "/f"), parameter("TIME", None, "/f")],
        ),
        dict(source_path="/", **root),
    ]
    assert nodes["/f/c"]["groups"]["definition"]["limits"] == [
        {"name": "workers", "limit": 2}
    ]
    assert nodes[path]["summary"] == dict(
        name="t",
        status="unknown",
        suspended=False,
        node_kind="task",
        type_id="takler.shell",
        definition_generation=generation,
        attempt_id=None,
    )
    groups = nodes[path]["groups"]
    assert set(groups) == {"parameters", "runtime", "definition", "artifacts"}
    assert groups["definition"] == dict(
        trigger=None,
        complete_trigger=None,
        script_path="/templates/shell",
        times=[],
        repeat=None,
        events=[dict(name="ready", initial_value=False)],
        meters=[dict(name="step", min_value=0, max_value=100)],
        limits=[],
        in_limits=[dict(limit_name="workers", node_path=None, tokens=1)],
    )
    assert groups["parameters"]["user"] == [
        parameter("CITY", None, path),
        parameter("EMPTY", "", path),
    ]
    assert groups["artifacts"] == dict(
        job_ref=dict(path="/forecast/f/c/t.job0", origin="anticipated"),
        jobout_ref=dict(path="/forecast/f/c/t.0", origin="anticipated"),
        orvix_info_path=None,
        not_applicable=False,
    )
    runtime = groups["runtime"]
    assert runtime["event_values"]["ready"] is False
    assert type(runtime["meter_values"]["step"]) is int
    assert runtime["meter_values"] == {"step": 0}
    assert runtime["try_no"] == 0 and runtime["task_id"] is None
    assert runtime["attempt_id"] is None and runtime["limit_usage"] == {}
    raw = json.dumps([nodes, service, ancestors])
    for forbidden in ("never-public", "hidden-sample", "job_password", "runtime_data"):
        assert forbidden not in raw


@pytest.mark.parametrize("hide_paths", [False, True])
def test_existing_snapshot_matches_handwritten_expectations(hide_paths):
    hidden = ("TAKLER_HOME", "TAKLER_SCRIPT") if hide_paths else ()
    scheduler, flow = public_tree(*hidden)
    client = FullSnapshotClient(_LocalTransport(scheduler))
    full = client.read_full_snapshot()
    leaf = client.read_full_snapshot(scope_path="/f/c/t")
    assert list(leaf.nodes_by_path) == ["/f/c/t"]
    assert leaf.completion.service == full.completion.service
    assert leaf.completion.state_version == full.completion.state_version
    assert leaf.nodes_by_path["/f/c/t"] == full.nodes_by_path["/f/c/t"]
    if hide_paths:
        raw = json.dumps([full.nodes_by_path, leaf.completion.ancestor_context])
        assert "/forecast" not in raw and "/templates" not in raw
        assert leaf.nodes_by_path["/f/c/t"]["groups"]["artifacts"]["job_ref"] is None
    else:
        check_public(
            full.nodes_by_path,
            full.completion.service,
            leaf.completion.ancestor_context,
            flow.definition_generation,
        )
