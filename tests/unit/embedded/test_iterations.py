"""Dates are bound on actual grants. Completed branches never fabricate tasks."""

from contextlib import nullcontext
from threading import Event

import pytest

import takler as tk


@pytest.mark.parametrize("remote", [False, True])
def test_date_progress_and_automatic_completion_survive_restart(tmp_path, remote):
    seen = []

    @tk.task(type_id="test.days")
    def work(ctx):
        with pytest.raises(TypeError):
            ctx.repeats["DAY"] = 0
        day = ctx.repeats["DAY"]
        seen.append((day, ctx.try_no, ctx.attempt_id))
        return day

    f = tk.Flow("f")
    g = f.group("g").repeat_date("DAY", "20280228", "20280301")
    item = g.task("calculate", work).complete_when("/f/g:DAY == 20280229")
    f.noop("publish", after=g)
    history = tmp_path / "history"
    history.mkdir(mode=0o700)
    with tk.Server(journal=history) as server:
        if remote:
            server.register(work)
            server.listen()
        with server.connect() if remote else nullcontext(server) as api:
            assert api.capabilities()["features"]["repeat_date"]
            assert api.capabilities()["features"]["complete_when"]
            job = api.begin(api.load(f))
            result = job.wait(8)
            result.raise_for_status()
            assert result.outputs == {item.path: 20280301}
            assert [row[:2] for row in seen] == [(20280228, 1), (20280301, 1)]
            assert len({row[2] for row in seen}) == 2
            assert api.inspect(g)["repeat"] == 20280301
            assert api.inspect("/f/publish")["execution"]["try_no"] == 1
    with tk.Server(journal=history, recover=True) as server:
        server.register(work)
        server.finish_recovery()
        server.restart()
        assert server.attach(job.handle).wait(5).outputs == result.outputs
        assert len(seen) == 2


def test_parent_completion_never_covers_an_active_child_or_launches_a_successor():
    started, stop = Event(), Event()
    effects = []

    @tk.task
    def action(ctx):
        effects.append(ctx.path)
        started.set()
        assert stop.wait(8)
        return "ok"

    f = tk.Flow("f").event("skip").limit("slot", 1)
    g = f.group("g").complete_when("/f:skip == set")
    a = g.task("live", action).needs("slot")
    b = g.task("next", action, after=a).needs("slot")
    with tk.Server() as api:
        run = api.begin(api.load(f))
        try:
            assert started.wait(5)
            api.event(f, "skip", expected=run.handle)
            assert api.inspect(a)["state"] == "active"
            assert api.inspect(f)["limits"]["slot"] == 1
            with pytest.raises(RuntimeError, match="completion"):
                api.run_task(b, expected=run.handle)
        finally:
            stop.set()
        assert run.wait(5).outputs == {a.path: "ok"}
        assert effects == [a.path]
        assert api.inspect(g)["complete_triggered"]
        assert api.inspect(b)["execution"]["try_no"] == 0
        assert api.inspect(f)["limits"]["slot"] == 0


def test_dates_on_actual_shell_commands_and_reset_of_last_outputs(tmp_path):
    template = tk.Shell(
        type_id="test.day",
        script="""#!/bin/sh
set -eu
exec "$TAKLER_PYTHON" - <<'PY'
import json, os
import takler as tk
day = json.loads(os.environ['TAKLER_REPEATS'])['DAY']
with open('days','x') as out:
    out.write(str(day))
with tk.child() as child:
    child.complete(day if day < 20260103 else None)
PY
""",
    )
    f = tk.Flow("f")
    job = f.shell("job", template).repeat_date("DAY", "20260101", "20260104", step=2)
    with tk.Server(job_root=tmp_path) as api:
        result = api.begin(api.load(f)).wait(15)
        result.raise_for_status()
        assert result.outputs == {}
        assert api.inspect(job)["repeat"] == 20260103
        assert api.inspect(job)["command"]["receipt"]["code"] == 0
    assert sorted(f.read_text() for f in tmp_path.rglob("days")) == [
        "20260101",
        "20260103",
    ]


def test_invalid_calendar_and_ambiguous_names_are_rejected_before_install():
    for start, end, step in [
        ("20260229", "20260301", 1),
        ("2026-01-02", "20260102", 1),
        ("20260201", "20260101", 1),
        ("20260101", "20260102", 0),
        ("20260101", "20260102", True),
    ]:
        with pytest.raises(ValueError):
            tk.Flow("bad").repeat_date("DAY", start, end, step=step)
    with pytest.raises(ValueError):
        tk.Flow("bad").complete_when("  ")
    bad = tk.Flow("bad").repeat_date("DAY", "20260201", "20260201").event("DAY")
    bad.noop("test")
    with pytest.raises(ValueError):
        bad.repeat_date("T", "20260201", "20260201")
    good = tk.Flow("g")
    good.noop("ok")
    with tk.Server() as server:
        with pytest.raises(RuntimeError, match="shadowed"):
            server.load_many([good, bad])
        assert not server.status()["flows"]
