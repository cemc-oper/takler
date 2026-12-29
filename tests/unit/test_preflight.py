"""Strict preview is independent of execution, submission and registration."""

import json
from dataclasses import asdict
from pathlib import Path
import os
from unittest.mock import Mock

import pytest

from takler.core import Bunch, Flow, Parameter
from takler.preflight import preflight
from takler.serialization import export_definition, get_registry
from takler.tasks.shell import ShellScriptTask, check_job_creation
from takler.tasks.shell.shell_render import (
    MAX_JOB_SCRIPT_BYTES,
    MAX_SUBMIT_COMMAND_BYTES,
    MAX_TEMPLATE_BYTES,
)


def workflow(root, content="echo {{ MESSAGE }}"):
    script = root / "task.takler"
    script.write_text(content)
    flow = Flow("demo")
    flow.add_parameter("TAKLER_HOME", str(root / "job output"))
    flow.add_parameter("MESSAGE", "inherited")
    task = flow.add_task(ShellScriptTask("run", script))
    return flow, task


def inspect(root, source):
    return preflight(source, template_roots=[root])


def keys(items):
    return {(item.node, item.field, item.code) for item in items}


def test_same_definition_in_four_forms_without_writes_or_callbacks(
    tmp_path, monkeypatch
):
    flow, task = workflow(tmp_path, "{% include 'common' %}\n{{ TAKLER_PASS }}")
    task.add_parameter("MESSAGE", "local")
    (tmp_path / "common").write_text(
        "{{ MESSAGE }}:{{ TAKLER_NAME }}:{{ TAKLER_TRY_NO }}"
    )
    flow.add_parameter("TAKLER_SHELL_JOB_CMD", "submit {{ TAKLER_JOB | shquote }}")
    flow.add_limit("workers", 2)
    task.add_in_limit("workers")
    bunch = Bunch()
    bunch.add_flow(flow)
    for owner, method in ((task, "submit"), (task, "run"), (flow, "begin")):
        monkeypatch.setattr(
            owner, method, Mock(side_effect=AssertionError("unexpected hook"))
        )
    deny = Mock(side_effect=AssertionError("no identity or I/O"))
    monkeypatch.setattr("takler.core.flow.uuid4", deny)
    monkeypatch.setattr("takler.core.task_node.uuid4", deny)
    monkeypatch.setattr("takler.core.task_node.secrets.token_urlsafe", deny)
    before = bunch.to_dict()
    before_files = set(tmp_path.rglob("*"))
    registry = get_registry()
    doc = export_definition(flow)
    expected = inspect(tmp_path, flow)
    assert expected.ok and expected.status == "passed"
    assert expected.node_count == 2 and len(expected.jobs) == 1
    (job,) = expected.jobs
    assert job.node == "/demo/run"
    assert job.script_bytes == len("local:/demo/run:1\n") + 43
    assert job.command_bytes > len("submit /demo/run")
    assert {"TAKLER_PASS", "TAKLER_TRY_NO", "TAKLER_JOB"} <= set(job.assumptions)
    assert len(expected.definition_sha256) == len(expected.input_sha256) == 64
    for data in (
        doc,
        doc.model_dump(mode="json"),
        doc.model_dump_json(),
        doc.model_dump_json().encode(),
    ):
        assert inspect(tmp_path, data) == expected
    assert inspect(tmp_path, export_definition(bunch)).ok
    assert get_registry() is registry
    assert before == bunch.to_dict()
    assert task.in_limit_manager.in_limit_list[0].limit is None
    assert task.attempt_id is task.job_password is None and task.try_no == 0
    assert task.shell_generated_parameters.takler_job.value is None
    assert before_files == set(tmp_path.rglob("*"))
    deny.assert_not_called()
    for method in (task.submit, task.run, flow.begin):
        method.assert_not_called()


def test_script_parent_wins_over_includes_and_input_hash_tracks_reads(tmp_path):
    other = tmp_path / "other"
    other.mkdir()
    flow, task = workflow(tmp_path, "{% include 'body' %}")
    flow.add_parameter("TAKLER_INCLUDE", str(other))
    (other / "body").write_text("longer")
    (tmp_path / "body").write_text("短")
    initial = inspect(tmp_path, flow)
    assert initial.jobs[0].script_bytes == 3
    (tmp_path / "body").unlink()
    changed = inspect(tmp_path, flow)
    assert changed.jobs[0].script_bytes == 6
    assert changed.input_sha256 != initial.input_sha256
    assert changed.definition_sha256 == initial.definition_sha256
    task.add_parameter("TAKLER_SCRIPT", str(other / "body"))
    assert inspect(tmp_path, flow).jobs[0].script_bytes == 6
    assert inspect(tmp_path, flow).definition_sha256 != initial.definition_sha256


def test_safe_diagnostics_and_strict_missing_values(tmp_path):
    secret = "NEVER_SHOW_PARAMETER_VALUES"
    flow, task = workflow(tmp_path, "line 1\n{{ " + secret + " }}")
    task.add_parameter("TAKLER_SHELL_JOB_CMD", "submit " + secret + " {{ NO_JOB }}")
    task.add_parameter("EXTRA", secret)
    result = inspect(tmp_path, flow)
    assert result.status == "failed" and not result.ok
    assert ("/demo/run", "template", "undefined") in keys(result.problems)
    assert ("/demo/run", "TAKLER_SHELL_JOB_CMD", "undefined") in keys(result.problems)
    assert next(x.line for x in result.problems if x.field == "template") == 2
    rendered = json.dumps(asdict(result))
    assert (
        secret not in rendered
        and str(tmp_path) not in rendered
        and "submit " not in rendered
    )
    assert not (tmp_path / "job output").exists()


@pytest.mark.parametrize(
    ("text", "code"),
    [
        ("{% include 'gone' %}", "missing_file"),
        ("{% include '../gone' %}", "outside_roots"),
        ("{% include '/etc/hosts' %}", "outside_roots"),
        ("{% include 'task.takler' %}", "include_cycle"),
        ("{% include 'part' %}", "include_cycle"),
        ("{% broken %}", "template_syntax"),
        ("{{ MESSAGE | shquote }}", "invalid_filter"),
        ("{{ NOTHING }}", "undefined"),
    ],
)
def test_template_problems(tmp_path, text, code):
    flow, _ = workflow(tmp_path, text)
    (tmp_path / "part").write_text("{% include 'task.takler' %}")
    result = inspect(tmp_path, flow)
    assert ("/demo/run", "template", code) in keys(result.problems)
    assert not result.ok


@pytest.mark.parametrize(
    "text",
    [
        "{{ MESSAGE.upper() }}",
        "{{ MESSAGE.__class__ }}",
        "{{ MESSAGE[0] }}",
        "{{ 'x' * 999999999 }}",
        "{% include MESSAGE %}",
        "{% for x in range(999999999) %}{{ x }}{% endfor %}",
        "{% if MESSAGE %}ok{% else %}{{ missing }}{% endif %}",
        "{% include 'part' ignore missing %}",
    ],
)
def test_unsafe_evaluation_is_explicitly_unverified(tmp_path, text):
    flow, _ = workflow(tmp_path, text)
    result = inspect(tmp_path, flow)
    assert not result.ok and not result.problems and result.status == "unverified"
    assert any(
        x.node == "/demo/run" and x.field == "template" for x in result.unverified
    )


def test_limit_and_expression_references_are_checked_in_the_copy(tmp_path):
    flow, task = workflow(tmp_path)
    task.add_trigger("./missing == complete")
    task.add_complete_trigger("./run:missing == 1")
    flow.add_limit("workers", 1)
    task.add_in_limit("workers", tokens=2)
    result = inspect(tmp_path, flow)
    assert {(p.field, p.code) for p in result.problems} == {
        ("trigger", "unresolved_reference"),
        ("complete_trigger", "unresolved_reference"),
        ("in_limits[0]", "invalid_reference"),
    }
    assert (
        task.trigger_expression.ast is None
        and task.complete_trigger_expression.ast is None
    )
    assert not (tmp_path / "job output").exists()


def test_external_flow_must_be_supplied_to_validate_references(tmp_path):
    flow, task = workflow(tmp_path)
    task.add_trigger("/other/input == complete")
    task.add_in_limit("workers", "/other")
    result = inspect(tmp_path, flow)
    assert result.status == "unverified"
    assert {x.field for x in result.unverified} == {"trigger", "in_limits[0]"}
    bunch = Bunch()
    other = bunch.add_flow(Flow("other"))
    other.add_task("input")
    other.add_limit("workers", 1)
    bunch.add_flow(flow)
    assert inspect(tmp_path, bunch).ok
    assert task.trigger_expression.ast is None


def test_malformed_definition_is_not_downgraded_to_unverified(tmp_path):
    flow, task = workflow(tmp_path)
    task.add_trigger("bad ==")
    assert ("trigger", "expression_syntax") in {
        (p.field, p.code) for p in inspect(tmp_path, flow).problems
    }
    doc = export_definition(flow).model_dump(mode="json")
    doc["root"]["children"][0]["user_parameters"] = [
        {"name": "TAKLER_PASS", "value": "not-public"}
    ]
    result = inspect(tmp_path, doc)
    assert result.status == "failed" and result.problems[0].code == "forbidden_field"
    assert result.problems[0].node == "/demo/run"
    assert "not-public" not in str(result)
    assert (
        inspect(tmp_path, '{"schema_version":1,"schema_version":1}').status == "failed"
    )


def test_object_and_custom_node_are_never_called(tmp_path):
    calls = []

    class Payload:
        def __str__(self):
            calls.append("coercion")
            raise AssertionError

    class Custom(ShellScriptTask):
        def submit(self):
            calls.append("submission")
            raise AssertionError

        def to_dict(self):
            calls.append("codec")
            raise AssertionError

    flow, task = workflow(tmp_path)
    task.add_parameter(Parameter("MESSAGE", Payload()))
    assert inspect(tmp_path, flow).status == "unverified"
    second = Flow("different")
    second.add_task(Custom("extended"))
    assert inspect(tmp_path, second).status == "unverified"
    assert not calls


def test_file_boundary_types_and_roots(tmp_path):
    root = tmp_path / "read"
    root.mkdir()
    flow, task = workflow(root)
    outside = tmp_path / "outside"
    outside.write_text("do not read")
    task.script_path = outside
    assert inspect(root, flow).problems[0].code == "outside_roots"
    task.script_path = root / "link"
    task.script_path.symlink_to(outside)
    assert inspect(root, flow).problems[0].code == "unsafe_file"
    task.script_path = root / "pipe"
    os.mkfifo(task.script_path)
    assert inspect(root, flow).problems[0].code == "unsafe_file"
    task.script_path = root / "task.takler"
    task.add_parameter("TAKLER_INCLUDE", str(tmp_path))
    assert inspect(root, flow).problems[0].field == "TAKLER_INCLUDE"
    assert not preflight(flow, template_roots=[]).ok


def test_utf8_size_bounds_and_overrides(tmp_path):
    flow, task = workflow(tmp_path, "x" * MAX_TEMPLATE_BYTES)
    assert inspect(tmp_path, flow).jobs[0].script_bytes == MAX_JOB_SCRIPT_BYTES
    Path(task.script_path).write_text("x" * MAX_TEMPLATE_BYTES + "é")
    assert inspect(tmp_path, flow).problems[0].code == "template_too_large"
    Path(task.script_path).write_text("{{ MESSAGE }}{{ MESSAGE }}")
    task.add_parameter("MESSAGE", "é" * (MAX_JOB_SCRIPT_BYTES // 4 + 1))
    assert inspect(tmp_path, flow).problems[0].code == "script_too_large"
    Path(task.script_path).write_text("ok")
    task.add_parameter("TAKLER_SHELL_JOB_CMD", "a" * MAX_SUBMIT_COMMAND_BYTES)
    assert inspect(tmp_path, flow).jobs[0].command_bytes == MAX_SUBMIT_COMMAND_BYTES
    task.add_parameter("TAKLER_SHELL_JOB_CMD", "a" * MAX_SUBMIT_COMMAND_BYTES + "é")
    assert inspect(tmp_path, flow).problems[0].code == "command_too_large"
    task.add_parameter("TAKLER_JOB", "not-attempt-specific")
    assert inspect(tmp_path, flow).problems[0].field == "TAKLER_JOB"


def test_runtime_values_do_not_depend_on_an_actual_attempt(tmp_path):
    flow, task = workflow(
        tmp_path,
        "{{ TAKLER_PASS }} {{ TAKLER_RID }} {{ DATE }} {{ TAKLER_ATTEMPT_ID }} {{ TAKLER_HOST }} {{ TAKLER_PORT }}",
    )
    first = inspect(tmp_path, flow)
    assert first.ok and {
        "TAKLER_RID",
        "DATE",
        "TAKLER_ATTEMPT_ID",
        "TAKLER_HOST",
        "TAKLER_PORT",
    } <= set(first.jobs[0].assumptions)
    task.task_id = "untrusted-runtime-id"
    task.job_password = "not-a-real-password"
    task.attempt_id = "not-an-attempt"
    assert inspect(tmp_path, flow) == first
    assert "not-a-real-password" not in str(first)


def test_legacy_file_creator_still_writes_job_zero(tmp_path):
    flow, task = workflow(tmp_path, "echo {{ MESSAGE }}")
    assert inspect(tmp_path, flow).ok
    assert not list(tmp_path.rglob("*.job0"))
    check_job_creation(flow)
    (path,) = list(tmp_path.rglob("*.job0"))
    assert path.read_bytes() == b"echo inherited"


@pytest.mark.parametrize(
    ("body", "status"),
    [
        ("{{ SERVICE_DEFAULT }}:{{ MESSAGE }}", "passed"),
        ("{{ MISSING }}", "failed"),
        ("{% include MESSAGE %}", "unverified"),
    ],
)
def test_no_transient_writes_or_changes_to_live_tree(
    tmp_path, monkeypatch, body, status
):
    import sys
    from takler.server.scheduler import Scheduler

    flow, shell = workflow(tmp_path, body)
    bunch = Bunch()
    bunch.add_parameter("SERVICE_DEFAULT", "from_bunch")
    bunch.add_flow(flow)
    flow.add_limit("shared", 2)
    active = flow.add_task("work")
    active.add_in_limit("shared")
    shell.add_in_limit("shared")
    shell.add_trigger("./work == complete")
    service = Scheduler(bunch)
    flow.begin()
    active.run()
    active.init("work-1")
    assert active.attempt_id and flow.limits[0].value == 1

    def snapshot():
        tree = bunch._native_tree
        return (
            bunch.to_dict(),
            tree.serial,
            tree.registration,
            service.query_revision,
            service.query_changes.revision,
            service.version_store.pin().state_version,
            service.query_service.session_id,
            tuple(tree.nodes),
            tuple(bunch.flows),
            active.job_password,
            flow.definition_generation,
            flow.limits[0].node_paths.copy(),
            [(p.name, p.read_bytes()) for p in tmp_path.iterdir()],
        )

    before = snapshot()
    hook = Mock(side_effect=AssertionError("forbidden operation"))
    for owner, name in (
        (flow, "begin"),
        (shell, "submit"),
        (shell, "run"),
        (active, "before_run"),
    ):
        monkeypatch.setattr(owner, name, hook)
    actions = []
    monitoring = False

    def audit(event, args):
        if not monitoring:
            return
        if event == "open":
            if args[2] & (
                os.O_WRONLY | os.O_RDWR | os.O_CREAT | os.O_TRUNC | os.O_APPEND
            ):
                actions.append(event)
        elif event in {
            "os.mkdir",
            "os.rmdir",
            "os.rename",
            "os.remove",
            "os.link",
            "os.symlink",
            "os.chmod",
            "os.fork",
            "os.exec",
            "subprocess.Popen",
            "os.system",
            "os.posix_spawn",
            "socket.connect",
            "socket.bind",
            "tempfile.mkstemp",
            "tempfile.mkdtemp",
        }:
            actions.append(event)

    sys.addaudithook(audit)
    monitoring = True
    try:
        report = inspect(tmp_path, flow)
    finally:
        monitoring = False
    assert report.status == status
    if report.ok:
        assert report.jobs[0].script_bytes == len("from_bunch:inherited")
    assert snapshot() == before
    hook.assert_not_called()
    assert actions == []
    bunch._native_tree.close()


def test_matches_real_shell_render_for_first_attempt(tmp_path):
    from takler.core import RepeatDate

    flow, task = workflow(tmp_path, "{{ MESSAGE }} {% include 'fragment' %}")
    batch = Bunch()
    batch.add_flow(flow)
    flow.add_time("09:28")
    flow.add_repeat(RepeatDate("FORECAST", 20260115, 20260116))
    flow.add_parameter(
        "TAKLER_SHELL_JOB_CMD",
        "submit {{ TAKLER_JOB | shquote }} --out={{ TAKLER_JOBOUT | shquote }}",
    )
    task.add_parameter("MESSAGE", "本地优先")
    task.add_parameter(
        "TAKLER_JOBOUT", str(tmp_path / "test's output" / "{attempt_id}")
    )
    (tmp_path / "fragment").write_text(
        "{{ FORECAST }}:{{ OPTIONAL | default(6) }}:{{ TAKLER_NAME }}:{{ TAKLER_PASS }}:{{ TAKLER_TRY_NO }}"
    )
    report = inspect(tmp_path, flow)
    assert report.ok and "FORECAST" in report.jobs[0].assumptions
    assert "OPTIONAL" not in report.jobs[0].assumptions
    assert not list(tmp_path.rglob("*.job*"))
    flow.begin()
    task.increment_try_no()
    command = task.create_job_script()
    job = Path(task.job_path)
    assert job.read_text().startswith("本地优先 20260115:6:/demo/run:")
    assert job.stat().st_size == report.jobs[0].script_bytes
    assert len(command.encode()) == report.jobs[0].command_bytes


def test_repeated_include_budget_without_expansion(tmp_path):
    flow, task = workflow(tmp_path, "{% include 'a' %}" * 16)
    (tmp_path / "a").write_text("{% include 'b' %}" * 16)
    (tmp_path / "b").write_text("x")
    result = inspect(tmp_path, flow)
    assert (
        result.status == "unverified" and result.unverified[0].code == "include_budget"
    )
    Path(task.script_path).write_text("{% include 'large' %}" * 9)
    (tmp_path / "large").write_text("x" * MAX_TEMPLATE_BYTES)
    assert inspect(tmp_path, flow).unverified[0].code == "include_budget"


def test_invalid_path_types_and_unsafe_components(tmp_path):
    flow, task = workflow(tmp_path)
    task.script_path = None
    assert inspect(tmp_path, flow).problems[0].field == "TAKLER_SCRIPT"
    task.script_path = tmp_path / "task.takler"
    Path(task.script_path).write_bytes(b"\xff")
    assert inspect(tmp_path, flow).problems[0].code == "invalid_encoding"
    (tmp_path / "link").symlink_to(tmp_path, target_is_directory=True)
    task.script_path = tmp_path / "link/task.takler"
    assert inspect(tmp_path, flow).problems[0].code == "unsafe_file"
    assert inspect(tmp_path / "link", flow).problems[0].code == "unsafe_root"
    assert preflight(flow, template_roots="").problems[0].code == "invalid_path"
    task.add_parameter("TAKLER_INCLUDE", 17)
    assert inspect(tmp_path, flow).problems[0].field == "TAKLER_INCLUDE"


def test_companion_file_is_explicit_and_shares_runtime_collision_rules(tmp_path):
    flow, task = workflow(tmp_path)
    task.add_parameter(
        "TAKLER_SHELL_JOB_CMD", "orvix submit {{ TAKLER_JOB | shquote }}"
    )
    task.add_parameter("TAKLER_JOB", "{attempt_id}")
    task.add_parameter("TAKLER_JOBOUT", "{attempt_id}.info.yaml")
    assert not inspect(tmp_path, flow).problems
    task.add_parameter("TAKLER_JOB_INFO_SUFFIX", ".info.yaml")
    assert inspect(tmp_path, flow).problems[0].code == "artifact_collision"
    task.add_parameter("TAKLER_JOB_INFO_SUFFIX", ".metadata/secret")
    report = inspect(tmp_path, flow).problems[0]
    assert (report.field, report.code) == ("TAKLER_JOB_INFO_SUFFIX", "invalid_override")


def test_missing_and_blank_values_rejected(tmp_path):
    flow, task = workflow(tmp_path)
    task.add_parameter(Parameter("MESSAGE", None))
    task.add_parameter("TAKLER_SHELL_JOB_CMD", " ")
    result = inspect(tmp_path, flow)
    assert {f.code for f in result.problems} == {"missing_parameter", "empty_command"}
    task.add_parameter("TAKLER_SHELL_JOB_CMD", 37)
    assert inspect(tmp_path, flow).problems[-1].field == "TAKLER_SHELL_JOB_CMD"
    task.add_parameter("TAKLER_JOB", "{attempt_id}")
    task.add_parameter("TAKLER_JOBOUT", "{attempt_id}")
    assert inspect(tmp_path, flow).problems[0].code == "artifact_collision"
    task.add_parameter("TAKLER_HOME", "")
    assert inspect(tmp_path, flow).problems[0].field == "TAKLER_HOME"


def test_unknown_type_and_reserved_type_have_distinct_results(tmp_path):
    flow, _ = workflow(tmp_path)
    data = export_definition(flow).model_dump(mode="json")
    task = data["root"]["children"][0]
    task["type_id"] = "custom.execution"
    assert inspect(tmp_path, data).status == "unverified"
    task["type_id"] = "takler.nosuch"
    assert inspect(tmp_path, data).status == "failed"
    data["root"]["children"] = []
    assert inspect(tmp_path, data).ok
    flow.children.append(flow)
    assert inspect(tmp_path, flow).problems[0].code == "invalid_structure"


@pytest.mark.parametrize(
    "path", ["/", ".", "/../abc", "/./abc", "/demo//run", "/demo/"]
)
def test_bad_root_references_do_not_look_external(tmp_path, path):
    flow, _ = workflow(tmp_path)
    flow.add_in_limit("workers", path)
    report = inspect(tmp_path, flow)
    assert ("/demo", "in_limits[0]", "invalid_reference") in keys(report.problems)


@pytest.mark.parametrize("name", ["self", "range", "cycler", "joiner", "namespace"])
def test_no_implicit_jinja_object_in_default(tmp_path, name):
    flow, task = workflow(tmp_path, "{{ " + name + " | default('never') }}")
    assert inspect(tmp_path, flow).status == "unverified"
    task.add_parameter(name, "available")
    if name == "self":
        assert inspect(tmp_path, flow).problems[0].code == "invalid_parameter"
    else:
        assert inspect(tmp_path, flow).jobs[0].script_bytes == len("available")
