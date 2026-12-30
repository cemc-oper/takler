"""Exercise actual local command exits and real child frames without a cluster."""

import json
from pathlib import Path
import time

import pytest

import takler as tk

TIMEOUT = 8
CHILD = """#!/bin/sh
set -eu
exec "$TAKLER_PYTHON" - <<'PY'
import os
import takler as tk
assert 'TAKLER_ADMIN_TOKEN' not in os.environ
with tk.child() as job:
    job.event("ready")
    job.meter("step", 2)
    job.complete({"path":job.path, "try_no":job.try_no})
PY
"""
CAPTURE = """#!/bin/sh
set -eu
printf 'one\\n' >> receipt
exec "$TAKLER_PYTHON" - <<'PY'
import json, os
with open("env", "x") as data:
    json.dump({k:v for k,v in os.environ.items() if k.startswith("TAKLER_")}, data)
PY
"""


def example(template):
    flow = tk.Flow("example").limit("jobs", 1)
    job = flow.shell("one", template).meter("step").event("ready").needs("jobs")
    flow.noop("two", after=job)
    return flow


def wait_command(server):
    deadline = time.monotonic() + TIMEOUT
    while time.monotonic() < deadline:
        data = server.inspect("/example/one")
        if data["command"]:
            return data["command"]["receipt"]
        time.sleep(0.01)
    raise AssertionError("command did not exit")


@pytest.fixture
def child_environment(monkeypatch):
    for key, value in {
        "ADDRESS": "127.0.0.1:1",
        "ATTEMPT": "1",
        "ATTEMPT_ID": "test",
        "TRY_NO": "1",
        "JOB_PASSWORD": "e" * 64,
        "PATH": "/example/one",
    }.items():
        monkeypatch.setenv("TAKLER_" + key, value)


def test_explicit_job_environments_never_mix_credentials(
    monkeypatch, child_environment
):
    from takler.embedded import shell

    calls = []
    monkeypatch.setattr(shell, "exchange", lambda *args: calls.append(args))
    original = tk.child()
    env = {
        "TAKLER_ADDRESS": "127.0.0.1:2",
        "TAKLER_ATTEMPT": "2",
        "TAKLER_ATTEMPT_ID": "other",
        "TAKLER_TRY_NO": "3",
        "TAKLER_PATH": "/other/send",
        "TAKLER_JOB_PASSWORD": "a" * 64,
    }
    held = tk.child(environment=env)
    for key in env:
        with pytest.raises(KeyError):
            tk.child(environment={k: v for k, v in env.items() if k != key})
    with pytest.raises(ValueError, match="identity"):
        tk.child(environment=env | {"TAKLER_ATTEMPT_ID": ""})
    env.clear()
    assert (held.path, held.try_no, held.attempt_id) == ("/other/send", 3, "other")
    held.init()
    original.init()
    tk.child().complete()
    held.complete()
    assert [
        (target[1], role, key, data["attempt"]) for target, role, key, data in calls
    ] == [
        (2, b"C", b"a" * 64, 2),
        (1, b"C", b"e" * 64, 1),
        (1, b"C", b"e" * 64, 1),
        (2, b"C", b"a" * 64, 2),
    ]


@pytest.mark.parametrize("terminal", ["complete", "abort"])
def test_lost_terminal_reply_never_triggers_a_second_report(
    monkeypatch, child_environment, terminal
):
    from takler.embedded import shell

    seen = []

    def lose_reply(target, role, key, payload):
        seen.append(payload["progress"]["kind"])
        if len(seen) > 1:
            raise ConnectionError("lost reply")

    monkeypatch.setattr(shell, "exchange", lose_reply)
    with pytest.raises(ConnectionError):
        with tk.child() as child:
            getattr(child, terminal)("value")
    assert seen == ["init", terminal]
    with pytest.raises(RuntimeError, match="terminal"):
        child.complete()


@pytest.mark.parametrize("substitute", [False, True])
def test_authenticated_result_refusal_can_be_handled_without_stranding_the_task(
    tmp_path, monkeypatch, substitute
):
    @tk.task
    def large(ctx):
        return "x" * 65280

    flow = tk.Flow("example").limit("jobs", 1)
    batch = flow.group("existing")
    for index in range(64):
        batch.task(f"t{index}", large)
    flow.shell("one", tk.Shell(script=CAPTURE), after=batch).needs("jobs")
    with tk.Server(job_root=tmp_path, shell_workers=1) as server:
        run = server.begin(server.load(flow))
        assert wait_command(server)["code"] == 0
        (directory,) = tmp_path.iterdir()
        for key, value in json.loads((directory / "env").read_text()).items():
            monkeypatch.setenv(key, value)
        payload = "x" * 32768
        try:
            with monkeypatch.context() as patch:
                patch.setenv("TAKLER_JOB_PASSWORD", "0" * 64)
                with pytest.raises(RuntimeError, match="denied"):
                    tk.child().complete(payload)
            if substitute:
                with tk.child() as job:
                    with pytest.raises(tk.ResultRejected, match="4 MiB"):
                        job.complete(payload)
                    assert server.inspect("/example")["limits"]["jobs"] == 1
                    job.complete("stored separately")
            else:
                with pytest.raises(tk.ResultRejected, match="4 MiB"):
                    with tk.child() as job:
                        job.complete(payload)
            result = run.wait(TIMEOUT)
            assert server.status()["inflight"] == 0
            assert server.inspect("/example")["limits"]["jobs"] == 0
            assert (directory / "receipt").read_text() == "one\n"
            if substitute:
                result.raise_for_status()
                assert result.outputs["/example/one"] == "stored separately"
            else:
                assert result.state == "failed"
                assert "4 MiB" in result.failure["reason"]
                assert len(result.outputs) == 64
        finally:
            if server.status()["inflight"]:
                tk.child().abort("test cleanup")


def test_result_can_exceed_the_limit_after_server_number_formatting(
    tmp_path, monkeypatch
):
    with tk.Server(job_root=tmp_path) as server:
        flow = example(tk.Shell(script=CAPTURE))
        run = server.begin(server.load(flow))
        assert wait_command(server)["code"] == 0
        (directory,) = tmp_path.iterdir()
        for key, value in json.loads((directory / "env").read_text()).items():
            monkeypatch.setenv(key, value)
        # The JSON encoder here writes 1e-05, the owner stores 0.00001.
        values = [1e-5] * 9800
        try:
            with tk.child() as job:
                with pytest.raises(tk.ResultRejected, match="64 KiB"):
                    job.complete(values)
                job.complete("external")
            assert run.wait(TIMEOUT).outputs == {"/example/one": "external"}
        finally:
            if server.status()["inflight"]:
                tk.child().abort("test cleanup")


@pytest.mark.parametrize("reason", ["", "汉" * 1366, None])
def test_invalid_abort_keeps_the_child_able_to_report(
    monkeypatch, child_environment, reason
):
    from takler.embedded import shell

    seen = []

    def accept(target, role, key, payload):
        seen.append(payload["progress"]["kind"])

    monkeypatch.setattr(shell, "exchange", accept)
    with tk.child() as child:
        with pytest.raises(ValueError, match="reason"):
            child.abort(reason)
    assert seen == ["init", "complete"]


def test_unrepresentable_result_is_refused_before_sending(
    monkeypatch, child_environment
):
    from takler.embedded import shell

    seen = []

    def accept(target, role, key, payload):
        seen.append(payload["progress"])

    monkeypatch.setattr(shell, "exchange", accept)
    with tk.child() as child:
        with pytest.raises(ValueError, match="64-bit"):
            child.complete(2**64)
        with pytest.raises(ValueError, match="string keys"):
            child.complete([{1: "lost", "1": "duplicate"}])
        child.complete("ok")
    assert [item["kind"] for item in seen] == ["init", "complete"]
    assert seen[-1]["result"] == "ok"


def test_local_script_needs_no_daemon_or_python_task_workers(monkeypatch):
    monkeypatch.setenv("TAKLER_ADMIN_TOKEN", "must not be inherited")
    result = tk.run(example(tk.Shell(script=CHILD)), workers=0, timeout=TIMEOUT)
    result.raise_for_status()
    assert result.outputs == {"/example/one": {"path": "/example/one", "try_no": 1}}


def test_job_ends_before_submitter_and_no_code_or_command_is_transferred(tmp_path):
    template = tk.Shell(
        script=CHILD,
        type_id="site.wrapper",
        version=7,
        job_cmd='"$TAKLER_JOB" && exit 42',
    )
    flow = example(template)
    document = json.dumps(flow.document())
    assert "TAKLER_JOB" not in document and "exit 42" not in document
    assert "site.wrapper" in document
    root = tmp_path / "job space"
    root.mkdir(mode=0o700)
    with tk.Server(job_root=root) as server:
        server.register(template)
        assert server.address
        with server.connect() as api:
            run = api.begin(api.load(example(tk.TaskRef("site.wrapper", 7))))
            result = run.wait(TIMEOUT)
            result.raise_for_status()
            detail = api.inspect("/example/one")
            assert detail["command"]["receipt"]["code"] == 42
            assert detail["command"]["receipt"]["failure"] == "exit"
            assert detail["meters"]["step"] == 2 and detail["events"]["ready"]
        assert server.status()["inflight"] == 0
        assert server.inspect("/example")["limits"]["jobs"] == 0
        (job,) = root.glob("*/job")
        assert job.read_text() == CHILD and job.stat().st_mode & 0o077 == 0
        assert server.token not in job.read_text()


@pytest.mark.parametrize(
    "suffix,code,failure",
    [("exit 0", 0, None), ("exit 42", 42, "exit"), ("sleep 20", None, "timeout")],
)
def test_command_and_job_have_separate_slots_and_late_reports(
    tmp_path, monkeypatch, suffix, code, failure
):
    template = tk.Shell(script=CAPTURE, job_cmd='"$TAKLER_JOB" && ' + suffix, timeout=2)
    with tk.Server(shell_workers=1, job_root=tmp_path) as server:
        run = server.begin(server.load(example(template)))
        receipt = wait_command(server)
        assert receipt["code"] == code
        assert receipt["failure"] == failure
        assert receipt["command_us"] > 0
        assert server.status()["shell_free"] == 1
        assert server.inspect("/example")["limits"]["jobs"] == 1
        assert server.inspect("/example/one")["state"] == "submitted"
        if failure:
            pending = run.wait(TIMEOUT)
            assert not pending.done and pending.state == "uncertain"
            assert pending.pending_run is run and len(pending.pending) == 1
            with pytest.raises(tk.RunError):
                pending.raise_for_status()
        else:
            with pytest.raises(tk.WaitTimeout):
                run.wait(0.02)
        server.halt()
        server.restart()
        with pytest.raises(RuntimeError, match="outstanding"):
            server.begin(run.handle, force=True)
        with pytest.raises(RuntimeError, match="outstanding"):
            server.close()
        (directory,) = tmp_path.iterdir()
        assert (directory / "receipt").read_text() == "one\n"
        payload = json.loads((directory / "env").read_text())
        assert server.token not in payload.values()
        for key, value in payload.items():
            monkeypatch.setenv(key, value)
        child = tk.child()
        child.init()
        assert run.result().state == "running"
        child.complete("late")
        assert run.wait(TIMEOUT).outputs == {"/example/one": "late"}
        with pytest.raises(RuntimeError, match="denied"):
            tk.child().complete("twice")
        assert server.inspect("/example")["limits"]["jobs"] == 0


def test_shell_reporting_entrypoint_sends_abort_without_admin_access(tmp_path):
    body = """#!/bin/sh
set -eu
"$TAKLER_PYTHON" -m takler.embedded.report init external
"$TAKLER_PYTHON" -m takler.embedded.report event ready
"$TAKLER_PYTHON" -m takler.embedded.report meter step 1
"$TAKLER_PYTHON" -m takler.embedded.report abort "fixture failed"
"""
    with tk.Server(job_root=tmp_path) as server:
        result = server.begin(server.load(example(tk.Shell(script=body)))).wait(TIMEOUT)
        assert result.state == "failed" and result.failure["reason"] == "fixture failed"
        view = server.inspect("/example/one")
        assert view["execution"]["task_id"] == "external"
        assert view["meters"]["step"] == 1 and view["events"]["ready"]
        assert view["command"]["receipt"]["code"] == 0


@pytest.mark.parametrize("complete", [False, True])
def test_reconciliation_requires_local_evidence_for_the_exact_unresolved_attempt(
    tmp_path, complete
):
    template = tk.Shell(script=CAPTURE, job_cmd='"$TAKLER_JOB" && exit 17')
    with tk.Server(job_root=tmp_path) as server:
        run = server.begin(server.load(example(template)))
        waiting = run.wait(TIMEOUT)
        (pending,) = waiting.pending
        assert waiting.state == "uncertain"
        receipt = next(tmp_path.glob("*/receipt"))
        assert receipt.read_text() == "one\n"
        assert receipt.parent.name == pending["attempt_id"]
        with pytest.raises(ValueError, match="exactly one"):
            server.reconcile(run.handle, pending, evidence="missing outcome")
        with pytest.raises(RuntimeError, match="evidence"):
            server.reconcile(run.handle, pending, evidence="", result=123)
        with pytest.raises(RuntimeError):
            server.reconcile(
                run.handle, dict(pending, attempt_id="stale"), evidence="x", result=123
            )
        with server.connect() as client:
            with pytest.raises(RuntimeError, match="local owner"):
                client._command(
                    "reconcile",
                    run=run.handle.document(),
                    attempt=pending["attempt"],
                    attempt_id=pending["attempt_id"],
                    evidence="x",
                    outcome={"kind": "complete"},
                )
        assert server.inspect("/example")["limits"]["jobs"] == 1
        outcome = dict(result=123) if complete else dict(abort="fixture stopped")
        server.reconcile(
            run.handle, pending, evidence="independent receipt #5", **outcome
        )
        with pytest.raises(RuntimeError):
            server.reconcile(run.handle, pending, evidence="late copy", **outcome)
        result = run.wait(TIMEOUT)
        assert result.state == ("complete" if complete else "failed")
        assert not result.pending
        assert server.inspect("/example")["limits"]["jobs"] == 0
        assert server.inspect("/example/one")["resolution"] == {
            "attempt_id": pending["attempt_id"]
        }
        assert receipt.read_text() == "one\n"


def test_missing_template_wrong_version_and_untrusted_fields(tmp_path: Path):
    template = tk.Shell(type_id="site.wrapper", script=CHILD)
    with tk.Server(job_root=tmp_path) as server:
        with pytest.raises(RuntimeError, match="missing task"):
            server.load(example(tk.TaskRef("site.wrapper")))
        server.register(template)
        with pytest.raises(RuntimeError, match="conflicting"):
            server.register(tk.Shell(type_id="site.wrapper", script="exit 1"))
        with pytest.raises(RuntimeError, match="invalid shell"):
            server.register(
                tk.Shell(script=CHILD, environment={"TAKLER_PATH": "/other"})
            )
        with server.connect() as remote:
            with pytest.raises(RuntimeError, match="missing task"):
                remote.load(example(tk.TaskRef("site.wrapper", 2)))
            tampered = example(template).document()
            tampered["actions"][0][1]["job_cmd"] = "exit 11"
            with pytest.raises(RuntimeError, match="invalid service command"):
                remote._load(tampered, None)
        assert not server.status()["flows"]
        assert not list(tmp_path.iterdir())
