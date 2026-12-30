"""Same-build owner replacement with real process loss and late job feedback."""

import json
from pathlib import Path
import subprocess
import sys
import textwrap

import pytest

import takler as tk


def store(root: Path):
    path = root / "owner"
    path.mkdir(mode=0o700)
    return path


@pytest.mark.parametrize("mode", ["single", "grouped", "manual"])
def test_worker_process_dies_after_a_side_effect_without_a_result(tmp_path, mode):
    journal = store(tmp_path)
    script = textwrap.dedent("""
        import os
        import sys
        import takler as tk

        @tk.task(type_id="site.once", version=3)
        def once(ctx):
            with open("effects","a") as log:
                log.write(ctx.attempt_id + "\\n")
                log.flush()
                os.fsync(log.fileno())
            os._exit(74)

        server = tk.Server(journal="owner", workers=1)
        flow = tk.Flow("job").limit("slot", 1)
        if sys.argv[1] == "grouped":
            peer = tk.Flow("peer")
            ready = peer.noop("prepare")
            task = flow.task("send", once, after=ready).needs("slot")
            peer.noop("finish", after=task)
            flow.noop("tail", after=task)
            server.halt()
            _, job = server.begin_many(server.load_many([peer, flow]))
            server.restart()
        else:
            task = flow.task("send", once).needs("slot")
            flow.noop("tail", after=task)
            if sys.argv[1] == "manual":
                flow.event("ready")
                task.when("/job:ready == set")
            job = server.begin(server.load(flow))
            if sys.argv[1] == "manual":
                server.run_task(task, expected=job.handle)
        job.wait(10)
    """)
    result = subprocess.run(
        [sys.executable, "-B", "-c", script, mode],
        cwd=tmp_path,
        capture_output=True,
        timeout=20,
    )
    assert result.returncode == 74, result.stderr
    (attempt,) = (tmp_path / "effects").read_text().splitlines()

    @tk.task(type_id="site.once", version=3)
    def do_not_repeat(ctx):
        raise AssertionError("recovery must never invoke this callback")

    @tk.task(type_id="site.once", version=4)
    def wrong(ctx):
        raise AssertionError

    with tk.Server(
        journal=journal, workers=1, recover=True, listen="127.0.0.1:0"
    ) as server:
        state = server.status()
        assert state["recovering"] and not state["running"]
        assert state["missing"] == {"site.once@3": "python"}
        ref = tk.TaskRef("site.once", 3)
        assert server.capabilities(ref)["tasks"][ref.key] is None
        handles = {
            f["handle"]["path"]: tk.Handle(**f["handle"]) for f in state["flows"]
        }
        handle = handles["/job"]
        if mode == "grouped":
            assert server.attach(handles["/peer"]).result().state == "paused"
            assert server.inspect("/peer/finish")["state"] == "queued"
        run = server.attach(handle)
        current = run.wait(1)
        assert current.state == "uncertain"
        (pending,) = current.pending
        assert pending["attempt_id"] == attempt
        assert server.inspect("/job")["limits"]["slot"] == 1
        for method in (server.requeue, server.run_task, server.free_dep):
            with pytest.raises(RuntimeError, match="recovery"):
                method("/job/send", expected=handle)
        assert server.status()["python_free"] == 1
        with pytest.raises(RuntimeError, match="recovery"):
            server.restart()
        server.register(wrong)
        with pytest.raises(RuntimeError, match="missing"):
            server.finish_recovery()
        server.register(do_not_repeat)
        assert server.capabilities(ref)["tasks"][ref.key] == "python"
        with pytest.raises(RuntimeError, match="outstanding"):
            server.finish_recovery()
        with server.connect() as client:
            with pytest.raises(RuntimeError):
                client._command("finish_recovery")
        with pytest.raises(ValueError, match="64-bit"):
            server.reconcile(
                handle,
                pending,
                evidence="independent result file",
                result={"id": 2**64},
            )
        assert run.result().pending == (pending,)
        server.reconcile(
            handle, pending, evidence="independent result file", result={"id": 1}
        )
        assert server.inspect("/job")["limits"]["slot"] == 0
        server.finish_recovery()
        assert not server.status()["running"]
        assert server.inspect("/job/tail")["state"] == "queued"
        server.restart()
        assert run.wait(4).outputs == {"/job/send": {"id": 1}}
        if mode == "grouped":
            server.attach(handles["/peer"]).wait(4).raise_for_status()
    with tk.Server(journal=journal, workers=1, recover=True) as again:
        for item in handles.values():
            assert again.attach(item).wait(1).state == "complete"
        assert again.status()["inflight"] == 0
        assert again.inspect("/job/send")["resolution"]["attempt_id"] == attempt
    assert b"capabilities" not in (journal / "primary").read_bytes()
    assert (tmp_path / "effects").read_text().splitlines() == [attempt]


def test_parked_shell_accepts_the_original_child_only_once(tmp_path, monkeypatch):
    journal = store(tmp_path)
    template = tk.Shell(
        type_id="site.simulate",
        script="""#!/bin/sh
set -eu
exec "$TAKLER_PYTHON" - <<'PY'
import json, os
with open('receipt','x') as f:
    json.dump({k:v for k,v in os.environ.items() if k.startswith('TAKLER_')},f)
PY
""",
        job_cmd='"$TAKLER_JOB" && exit 42',
    )
    flow = tk.Flow("test").limit("jobs", 1)
    flow.shell("send", template).needs("jobs")
    with tk.Server(journal=journal, workers=0) as server:
        run = server.begin(server.load(flow))
        result = run.wait(10)
        assert result.state == "uncertain"
        address = server.address
        token = server.token
        with pytest.raises(RuntimeError, match="parking"):
            server.park()
        server.halt()
        server.park()
    assert server.address is None
    (receipt,) = list((journal / "jobs").glob("*/receipt"))
    for key, value in json.loads(receipt.read_text()).items():
        monkeypatch.setenv(key, value)
    with tk.Server(journal=journal, recover=True, workers=0, listen=address) as second:
        assert second.token != token
        second.register(template)
        assert second.inspect("/test")["limits"]["jobs"] == 1
        assert second.attach(run.handle).result().pending == result.pending
        with tk.child() as child:
            child.complete("delivered")
        with pytest.raises(RuntimeError, match="denied"):
            tk.child().complete("delivered")
        with pytest.raises(RuntimeError, match="denied"):
            tk.child().complete("duplicate")
        stats = second.status()["terminal_reports"]
        assert stats["retained"] == stats["conflicts"] == stats["duplicates"] == 1
        second.finish_recovery()
        second.restart()
        assert second.attach(run.handle).wait(4).outputs == {"/test/send": "delivered"}
    with tk.Server(journal=journal, recover=True, workers=0, listen=address) as third:
        assert third.status()["terminal_reports"]["duplicates"] == 0
        with pytest.raises(RuntimeError, match="denied"):
            tk.child().complete("delivered")
        assert third.status()["terminal_reports"]["duplicates"] == 1
        assert third.attach(run.handle).result().outputs == {"/test/send": "delivered"}
    assert list((journal / "jobs").glob("*/receipt")) == [receipt]


@pytest.mark.parametrize("long_copy", ["primary", "backup"])
def test_uncommitted_tail_never_repairs_or_rewinds_the_other_copy(tmp_path, long_copy):
    journal = store(tmp_path)
    flow = tk.Flow("job")
    flow.noop("one")
    with tk.Server(journal=journal) as owner:
        owner.begin(owner.load(flow)).wait(3).raise_for_status()
    # A crash can leave the data files ahead of the committed head. Even
    # a valid committed prefix does not establish the latest decision.
    short_copy = "primary" if long_copy == "backup" else "backup"
    (journal / short_copy).write_bytes(b"interrupted")
    with (journal / long_copy).open("ab") as stream:
        stream.write(b"uncommitted")
    before = {p.name: p.read_bytes() for p in journal.iterdir()}
    with pytest.raises(RuntimeError, match="incomplete"):
        tk.Server(journal=journal, recover=True)
    assert {p.name: p.read_bytes() for p in journal.iterdir()} == before


def test_persisted_tasks_must_be_stable_and_corrupt_copies_never_authorize_retries(
    tmp_path,
):
    journal = store(tmp_path)

    @tk.task
    def transient(ctx):
        raise AssertionError

    flow = tk.Flow("job")
    flow.noop("check")
    with tk.Server(journal=journal) as server:
        with pytest.raises(RuntimeError, match="stable"):
            server.register(transient)
        with pytest.raises(RuntimeError, match="in use"):
            tk.Server(journal=journal, recover=True)
        run = server.begin(server.load(flow))
        run.wait(4).raise_for_status()
    with pytest.raises(RuntimeError, match="existing"):
        tk.Server(journal=journal)
    with pytest.raises(RuntimeError, match="sizes"):
        tk.Server(journal=journal, workers=2, recover=True)
    (journal / "primary").write_bytes(b"broken")
    with tk.Server(journal=journal, recover=True) as owner:
        assert owner.status()["journal"]["repaired"] == "primary"
        owner.attach(run.handle).wait(1).raise_for_status()
    assert next(journal.glob("primary.damaged-*")).read_bytes() == b"broken"
    for name in ("primary", "backup"):
        (journal / name).write_bytes(b"short")
    with pytest.raises(RuntimeError, match="incomplete"):
        tk.Server(journal=journal, recover=True)
    assert not list(journal.glob("jobs/*"))


def test_recover_a_cross_flow_command_without_repeating_the_submit_or_its_predecessor(
    tmp_path,
):
    journal = store(tmp_path)
    calls = []

    @tk.task(type_id="site.stage", version=2)
    def stage(ctx):
        calls.append(ctx.path)
        return ctx.path

    template = tk.Shell(
        type_id="site.submit",
        script='#!/bin/sh\nprintf "%s\\n" "$TAKLER_ATTEMPT_ID" > receipt\n',
        job_cmd='"$TAKLER_JOB" && exit 42',
    )
    outer = tk.Flow("outer").limit("jobs", 1)
    inner = tk.Flow("inner")
    prepare = outer.task("prepare", stage)
    send = inner.shell("send", template, after=prepare).needs("jobs", owner=outer)
    outer.task("finish", stage, after=send)

    with tk.Server(journal=journal, listen="127.0.0.1:0") as owner:
        owner.register(stage, template)
        with owner.connect() as client:
            definitions = client.load_many([outer, inner])
            first, second = client.begin_many(definitions)
            result = second.wait(10)
            assert result.state == "uncertain"
            (pending,) = result.pending
            handles = [first.handle, second.handle]
            with pytest.raises(RuntimeError, match="outstanding"):
                client.begin_many(handles, force=True)
            assert calls == ["/outer/prepare"]
            assert owner.inspect(outer)["limits"]["jobs"] == 1
        owner.halt()
        owner.park()

    (receipt,) = (journal / "jobs").glob("*/receipt")
    assert receipt.read_text().strip() == pending["attempt_id"]
    with tk.Server(journal=journal, recover=True) as owner:
        assert owner.status()["missing"] == {
            "site.stage@2": "python",
            "site.submit@1": "shell",
        }
        first, second = map(owner.attach, handles)
        assert first.result().state == "paused"
        assert second.result().pending == (pending,)
        assert owner.inspect(outer)["limits"]["jobs"] == 1
        with pytest.raises(RuntimeError, match="recovery"):
            owner.begin_many(handles, force=True)
        owner.register(stage, template)
        with pytest.raises(RuntimeError, match="outstanding"):
            owner.finish_recovery()
        with pytest.raises(RuntimeError, match="attempt_mismatch"):
            owner.reconcile(first.handle, pending, evidence="wrong flow", result=1)
        owner.reconcile(
            second.handle, pending, evidence="independent completion record", result=1
        )
        assert owner.inspect(outer)["limits"]["jobs"] == 0
        assert calls == ["/outer/prepare"]
        owner.finish_recovery()
        owner.restart()
        assert second.wait(4).outputs == {"/inner/send": 1}
        assert first.wait(4).outputs == {
            "/outer/prepare": "/outer/prepare",
            "/outer/finish": "/outer/finish",
        }

    with tk.Server(journal=journal, recover=True) as reader:
        for handle in handles:
            reader.attach(handle).wait(1).raise_for_status()
        assert reader.inspect(send)["resolution"]["attempt_id"] == pending["attempt_id"]
    assert calls == ["/outer/prepare", "/outer/finish"]
    assert list((journal / "jobs").glob("*/receipt")) == [receipt]
