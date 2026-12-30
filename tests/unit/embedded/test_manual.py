"""Manual task actions use current run handles and ordinary worker grants."""

from contextlib import nullcontext
from threading import Event

import pytest

import takler as tk


@pytest.fixture(params=["local", "loopback"])
def service(request):
    with tk.Server(workers=1, listen="127.0.0.1:0") as server:
        with (
            server.connect()
            if request.param == "loopback"
            else nullcontext(server) as api
        ):
            yield server, api


def test_control_receipts_requeue_reset_and_force_preserve_the_right_fields(service):
    server, api = service
    seen = []

    @tk.task(type_id="demo.manual")
    def job(ctx):
        ctx.event("ready")
        ctx.meter("step", 7)
        seen.append((ctx.attempt_id, ctx.try_no))
        return len(seen)

    server.register(job)
    flow = tk.Flow("f").event("open")
    group = flow.group("g")
    task = (
        group.task("work", tk.TaskRef("demo.manual", 1))
        .event("ready")
        .meter("step")
        .parameter("source", "first")
        .when("/f:open == set")
    )
    tail = group.noop("tail", after=task)
    definition = api.load(flow)
    run = api.begin(definition)
    h = run.handle
    features = api.capabilities()["features"]
    assert features["manual_control"] and features["run_task"]
    with pytest.raises(RuntimeError, match="queued task"):
        api.run_task(group, expected=h)
    got = api.run_task(task, expected=h)
    assert got["path"] == task.path and got["state"] == "submitted"
    assert got["try_no"] == 1 and got["attempt"] > 0
    first = run.wait(5)
    assert first.outputs == {task.path: 1}
    counts = api.inspect(flow)["scheduling"]
    assert counts["staged"] == 2
    assert counts["inline"] == counts["manual"] == counts["claimed"] == 1
    assert api.inspect(tail)["state"] == "complete"
    with pytest.raises(RuntimeError, match="queued task"):
        api.run_task(task, expected=h)
    api.suspend(group, expected=h)
    api.force(task, "queued", expected=h)
    assert api.inspect(task)["events"]["ready"]
    assert api.inspect(task)["execution"]["try_no"] == 1
    api.set_parameter(task, "source", "current", expected=h)
    api.requeue(group, expected=h)
    assert api.get_parameter(task, "source") == "current"
    assert api.inspect(group)["suspended"]
    row = api.inspect(task)
    assert not row["events"]["ready"] and row["meters"]["step"] == 0
    assert row["execution"]["try_no"] == 0
    assert api.inspect(flow)["state"] == "queued"
    with pytest.raises(RuntimeError, match="suspension"):
        api.run_task(task, expected=h)
    api.free_dep(task, "trigger", expected=h)
    api.resume(group, expected=h)
    assert run.wait(5).outputs == {task.path: 2}
    assert [n for _, n in seen] == [1, 1] and seen[0][0] != seen[1][0]
    assert first.outputs == {task.path: 1}
    with pytest.raises(RuntimeError, match="recursive"):
        api.force(group, "aborted", expected=h)
    api.force(group, "aborted", recursive=True, expected=h)
    assert run.wait(5).state == "failed"
    api.force(group, "complete", recursive=True, expected=h)
    assert run.wait(5).outputs == {}
    assert len(seen) == 2


def test_manual_controls_require_an_exact_live_run_and_valid_action(service):
    _, api = service
    flow = tk.Flow("gated").event("allow")
    task = flow.noop("a").when("/gated:allow == set")
    run = api.begin(api.load(flow))
    previous = run.handle
    fresh = api.begin(api.load(flow, replace=previous))
    for fn, args in [
        (api.run_task, ()),
        (api.requeue, ()),
        (api.force, ("complete",)),
        (api.free_dep, ()),
    ]:
        with pytest.raises(TypeError):
            fn(task, *args, expected=None)
        with pytest.raises(RuntimeError, match="stale"):
            fn(task, *args, expected=previous)
        with pytest.raises(RuntimeError, match="outside"):
            fn("/gated2/a", *args, expected=fresh.handle)
    with pytest.raises(ValueError):
        api.force(task, "active", expected=fresh.handle)
    with pytest.raises(ValueError):
        api.free_dep(task, "limit", expected=fresh.handle)
    with pytest.raises(TypeError):
        api.force(task, "queued", recursive=1, expected=fresh.handle)
    assert api.run_task(task, expected=fresh.handle)["state"] == "complete"
    fresh.wait(5).raise_for_status()
    assert api.inspect(task)["execution"]["try_no"] == 1


def test_busy_worker_and_shared_limit_are_never_overridden(service):
    server, api = service
    entered, release = Event(), Event()

    @tk.task(type_id="demo.block")
    def action(ctx):
        entered.set()
        assert release.wait(8)

    server.register(action)
    f = tk.Flow("owner").limit("shared", 1)
    ref = tk.TaskRef("demo.block", 1)
    f.task("live", ref).needs("shared")
    g = tk.Flow("next").event("ready")
    staged = g.task("other", ref).when("/next:ready == set")
    waiting = g.noop("wait").needs("shared", owner=f).when("/next:ready == set")
    a, b = api.begin_many(api.load_many([f, g]))
    try:
        assert entered.wait(5)
        for node, reason in [(staged, "executor full"), (waiting, "run blocked")]:
            with pytest.raises(RuntimeError, match=reason):
                api.run_task(node, expected=b.handle)
            assert api.inspect(node)["execution"]["try_no"] == 0
        for fn in api.run_task, api.free_dep, api.requeue:
            with pytest.raises(RuntimeError, match="outstanding"):
                fn("/owner/live", expected=a.handle)
        a.cancel()
        with pytest.raises(RuntimeError, match="cancelled"):
            api.requeue(f, expected=a.handle)
        assert api.inspect(f)["limits"]["shared"] == 1
    finally:
        release.set()
    assert a.wait(5).state == "cancelled"
    assert api.inspect(f)["limits"]["shared"] == 0
    api.free_dep(staged, expected=b.handle)
    api.run_task(waiting, expected=b.handle)
    b.wait(5).raise_for_status()
