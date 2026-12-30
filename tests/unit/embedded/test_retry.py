"""Retries require an explicit policy and a confirmed failure."""

from contextlib import nullcontext
from threading import Event

import pytest

import takler as tk


@pytest.mark.parametrize("empty", [False, True])
def test_each_iteration_retries_with_fresh_identity_and_only_returns_last_success(
    tmp_path, empty
):
    calls = []

    @tk.task(type_id="demo.retry")
    def transient(ctx):
        calls.append((ctx.repeats["DAY"], ctx.try_no, ctx.attempt_id))
        if ctx.try_no == 1:
            ctx.event("partial")
            ctx.meter("step", 5)
            raise ValueError("transient")
        return calls[-1][0]

    flow = tk.Flow("f").limit("pool", 1).repeat_date("DAY", "20250101", "20250102")
    item = (
        flow.task("work", transient)
        .event("partial")
        .meter("step")
        .needs("pool")
        .retry(max_tries=2)
    )
    journal = tmp_path / "history"
    journal.mkdir(mode=0o700)
    with tk.Server(journal=journal) as s:
        if empty:
            s.register(transient)
            s.listen()
        with s.connect() if empty else nullcontext(s) as api:
            assert api.capabilities()["features"]["retry"]
            run = api.begin(api.load(flow))
            result = run.wait(10)
            result.raise_for_status()
            assert result.outputs == {item.path: 20250102}
            detail = api.inspect(item)
            assert detail["max_tries"] == detail["execution"]["try_no"] == 2
            assert not detail["events"]["partial"] and detail["meters"]["step"] == 0
            assert api.inspect(flow)["limits"]["pool"] == 0
            assert api.status()["metrics"]["retries"] == 2
    with tk.Server(journal=journal, recover=True) as s:
        s.register(transient)
        s.finish_recovery()
        s.restart()
        assert s.attach(run.handle).wait(5).outputs == result.outputs
    assert [c[:2] for c in calls] == [
        (d, t) for d in (20250101, 20250102) for t in (1, 2)
    ]
    assert len({c[2] for c in calls}) == 4


@pytest.mark.parametrize("error", ["exception", "oversize", "not_json", "default"])
def test_attempt_limits_are_not_an_excuse_to_repeat_invalid_outputs(error):
    calls = []

    @tk.task
    def faulty(ctx):
        calls.append(ctx.attempt_id)
        if error == "oversize":
            return "x" * 70000
        if error == "not_json":
            return object()
        raise ValueError("try failed")

    f = tk.Flow("fail")
    task = f.task("broken", faulty)
    for limit in [None, False, 0, -1, 1.1, 65536]:
        with pytest.raises(ValueError):
            task.retry(limit)
    if error != "default":
        task.retry(3)
    else:
        task.retry(2).retry(1)
    with tk.Server() as api:
        result = api.begin(api.load(f)).wait(5)
        assert result.state == "failed"
        assert result.failure["path"] == task.path
        assert api.status()["metrics"]["retries"] == len(calls) - 1
        assert len(calls) == len(set(calls)) == (3 if error == "exception" else 1)


def test_a_cancelled_python_failure_cannot_be_retried():
    started, release = Event(), Event()
    calls = []

    @tk.task
    def slow(ctx):
        calls.append(ctx.try_no)
        started.set()
        assert release.wait(5)
        ctx.raise_if_cancelled()

    f = tk.Flow("cancel")
    f.task("slow", slow).retry(3)
    with tk.Server() as api:
        run = api.begin(api.load(f))
        try:
            assert started.wait(5)
            run.cancel()
        finally:
            release.set()
        assert run.wait(5).state == "cancelled"
        assert calls == [1] and api.status()["metrics"]["retries"] == 0


def test_explicit_abort_of_a_shell_job_allows_a_new_command(tmp_path):
    template = tk.Shell(
        script="""#!/bin/sh
set -eu
exec "$TAKLER_PYTHON" - <<'PY'
import takler as tk
with tk.child() as job:
    with open("receipt","x") as out:
        out.write(job.attempt_id)
    if job.try_no == 1:
        job.abort("retry")
    else:
        job.complete(job.try_no)
PY
"""
    )
    flow = tk.Flow("f").limit("slot", 1)
    task = flow.shell("job", template).needs("slot").retry(2)
    with tk.Server(job_root=tmp_path) as api:
        run = api.begin(api.load(flow))
        assert run.wait(15).outputs == {task.path: 2}
        assert api.inspect(flow)["limits"]["slot"] == 0
    receipts = [p.read_text() for p in tmp_path.rglob("receipt")]
    assert len(receipts) == len(set(receipts)) == 2
