"""Run a slow Python task, a live shell submitter and isolated waiters."""

from threading import Event
from time import monotonic, monotonic_ns

import takler as tk


SCRIPT = """#!/bin/sh
set -eu
exec "$TAKLER_PYTHON" - <<'PY'
import os, time
from pathlib import Path
import takler as tk
with tk.child() as job:
    with open('receipt', 'x') as log:
        log.write(job.attempt_id)
    job.event("opened")
    deadline = time.monotonic() + 15
    while not Path(os.environ["FINISH"]).exists():
        if time.monotonic() > deadline:
            raise TimeoutError("submitter not released")
        time.sleep(0.005)
    job.complete(job.path)
PY
"""


def test_three_independent_budgets_and_cooperative_shutdown(tmp_path, record_property):
    began, check, observed, finish = Event(), Event(), Event(), Event()
    exit_job = tmp_path / "release"
    events = {}
    python_calls = []

    @tk.task(type_id="demo.hold")
    def hold(ctx):
        python_calls.append(ctx.path)
        if ctx.path == "/busy/hold":
            began.set()
            assert check.wait(10)
            assert ctx.cancelled()
            events["cancel_seen"] = monotonic_ns()
            observed.set()
            assert finish.wait(10)
            events["callback_end"] = monotonic_ns()
            ctx.raise_if_cancelled()
        return ctx.path

    submit = tk.Shell(
        type_id="demo.wrapper", script=SCRIPT, environment={"FINISH": str(exit_job)}
    )
    busy = tk.Flow("busy").limit("slot", 1)
    busy.task("hold", hold).needs("slot")
    shell = tk.Flow("shell")
    command = shell.shell("send", submit).event("opened")
    waiters = tk.Flow("waiters")
    py = waiters.task("py", hold)
    sh = waiters.shell("sh", submit).event("opened")
    blocked = waiters.noop("blocked").needs("slot", owner=busy)
    rare = tk.Flow("rare").event("go")
    ping = rare.noop("tick").when("/rare:go == set")
    with tk.Server(workers=1, shell_workers=1, job_root=tmp_path) as server:
        server.register(hold, submit)
        with server.connect() as api:
            defs = api.load_many([busy, shell, waiters, rare])
            first, second, pending, signal = api.begin_many(defs)
            try:
                assert began.wait(5)
                deadline = monotonic() + 8
                while not api.inspect(command)["events"]["opened"]:
                    assert monotonic() < deadline
                    api._wait(api.status()["epoch"], 20)
                status = api.status()
                assert status["inflight"] == 2
                assert status["shell_free"] == status["python_free"] == 0
                assert api.inspect(busy)["limits"]["slot"] == 1
                for item in (py, sh, blocked):
                    assert api.inspect(item)["execution"]["try_no"] == 0
                events["request"] = monotonic_ns()
                first.cancel()
                check.set()
                assert observed.wait(5)
                assert first.result().state == "cancelling"
                assert api.inspect(busy)["limits"]["slot"] == 1
                events["rare_ready"] = monotonic_ns()
                api.event(rare, "go", expected=signal.handle)
                signal.wait(5).raise_for_status()
                events["rare_done"] = monotonic_ns()
                assert api.inspect(ping)["execution"]["try_no"] == 1
                assert api.status()["inflight"] == 2
                finish.set()
                assert first.wait(5).state == "cancelled"
                assert api.inspect(busy)["limits"]["slot"] == 0
                events["release_observed"] = monotonic_ns()
                assert api.status()["shell_free"] == 0
                assert api.inspect(sh)["execution"]["try_no"] == 0
            finally:
                check.set()
                finish.set()
                exit_job.touch()
                for run in first, second, pending:
                    run.wait(15)
            assert second.result().outputs == {command.path: command.path}
            assert pending.result().outputs == {py.path: py.path, sh.path: sh.path}
            assert api.inspect(blocked)["execution"]["try_no"] == 1
            measured = api.inspect(waiters)
            assert measured["handle"] == pending.handle.document()
            counts = measured["scheduling"]
            assert counts["deferred"] > 0 and counts["limit_waits"] > 0
            assert counts["claimed"] == 2 and counts["inline"] == 1
            assert counts["staged"] == 3 and counts["manual"] == 0
            assert python_calls == ["/busy/hold", py.path]
            receipts = [entry.read_text() for entry in tmp_path.rglob("receipt")]
            assert len(receipts) == len(set(receipts)) == 2
            final = api.status()
            assert final["python_free"] == final["shell_free"] == 1
            assert final["inflight"] == 0
    points = [
        "request",
        "cancel_seen",
        "rare_ready",
        "rare_done",
        "callback_end",
        "release_observed",
    ]
    timeline = [events[label] for label in points]
    assert timeline == sorted(timeline)
    for name in points:
        record_property(name + "_us", (events[name] - timeline[0]) // 1000)
