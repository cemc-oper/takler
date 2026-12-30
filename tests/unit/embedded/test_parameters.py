"""Runtime declarations are distinct from worker inputs and generated values."""

from contextlib import nullcontext
from threading import Event

import pytest

import takler as tk


@pytest.fixture(params=["local", "loopback"])
def api(request):
    with tk.Server(listen="127.0.0.1:0") as server:
        with (
            server.connect()
            if request.param == "loopback"
            else nullcontext(server) as client
        ):
            yield client


def test_read_scope_type_and_unchanged_revision(api):
    flow = tk.Flow("vars").parameter("n", 1).parameter("note", "initial")
    group = flow.group("g")
    shadow = group.noop("local").parameter("n", None)
    other = group.noop("inherited")
    api.halt()
    handle = api.load(flow)
    assert api.capabilities()["features"]["parameters"]
    assert api.get_parameter(shadow, "n") is None
    assert api.get_parameter(group, "n") == api.get_parameter(other, "n") == 1
    assert api.get_parameter(other, "note", expected=handle) == "initial"
    before = api.status()
    for path, name, value in [
        (group, "n", 2),
        (flow, "unknown", 2),
        (flow, "n", True),
        (flow, "n", 1.0),
    ]:
        with pytest.raises((RuntimeError, ValueError)):
            api.set_parameter(path, name, value, expected=handle)
    with pytest.raises(RuntimeError, match="undeclared user parameter"):
        api.get_parameter(other, "n", inherit=False)
    with pytest.raises((RuntimeError, ValueError)):
        api.get_parameter(flow, "DATE")
    for bad in [2**64, -(2**63) - 1, float("inf"), {}, []]:
        with pytest.raises((TypeError, ValueError)):
            api.set_parameter(flow, "n", bad, expected=handle)
        with pytest.raises((TypeError, ValueError)):
            flow.parameter("bad", bad)
    api.set_parameter(flow, "n", 1, expected=handle)
    after = api.status()
    assert after["revision"] == before["revision"] and after["epoch"] == before["epoch"]
    for n in [2**64 - 1, -(2**63)]:
        api.set_parameter(flow, "n", n, expected=handle)
        assert api.get_parameter(other, "n") == n
        assert api.get_parameter(shadow, "n") is None


def test_writes_recheck_cross_flow_parent_and_bind_to_current_run(api):
    inputs = tk.Flow("inputs").parameter("ready", 0).initially_suspended()
    inputs.noop("start")
    outputs = tk.Flow("outputs")
    target = outputs.group("g").when("/inputs:ready >= 2").noop("end")
    definitions = api.load_many([inputs, outputs])
    source, result = api.begin_many(definitions)
    for stale in definitions[0], result.handle:
        with pytest.raises(RuntimeError, match="stale|outside"):
            api.set_parameter(inputs, "ready", 2, expected=stale)
    assert api.inspect(target)["execution"]["try_no"] == 0
    api.set_parameter(inputs, "ready", 2, expected=source.handle)
    result.wait(5).raise_for_status()
    assert source.result().state == "paused"
    newer = api.load(inputs, replace=source.handle)
    with pytest.raises(RuntimeError, match="stale"):
        api.set_parameter(inputs, "ready", 3, expected=source.handle)
    with pytest.raises(RuntimeError, match="stale"):
        api.get_parameter(inputs, "ready", expected=source.handle)
    assert api.get_parameter(inputs, "ready", expected=newer) == 0


def test_held_source_drives_another_flow_and_rejects_stale_control(api):
    a = tk.Flow("a")
    gate = a.noop("gate").event("ready").meter("step").initially_suspended()
    b = tk.Flow("b")
    task = b.noop("work").when("/a/gate:ready == set and /a/gate:step >= 3")
    api.halt()
    source, sink = api.begin_many(api.load_many([a, b]))
    handle = source.handle
    api.event(gate, "ready", expected=handle)
    api.meter(gate, "step", 2, expected=handle)
    before = api.status()
    api.event(gate, "ready", expected=handle)
    api.meter(gate, "step", 2, expected=handle)
    after = api.status()
    assert after["epoch"] == before["epoch"]
    assert after["revision"] == before["revision"]
    api.restart()
    api.meter(gate, "step", 3, expected=handle)
    sink.wait(5).raise_for_status()
    api.meter(gate, "step", 2, expected=handle)
    api.meter(gate, "step", 4, expected=handle)
    assert api.inspect(task)["execution"]["try_no"] == 1
    assert api.inspect(gate)["execution"]["try_no"] == 0
    fresh = api.load(a, replace=handle)
    before = api.status()
    for fn, args in [
        (api.meter, (gate, "step", 7)),
        (api.event, (gate, "ready")),
        (api.resume, (gate,)),
        (api.suspend, (a,)),
    ]:
        with pytest.raises(RuntimeError, match="stale"):
            fn(*args, expected=handle)
        with pytest.raises(RuntimeError, match="outside"):
            fn(*args, expected=sink.handle)
    with pytest.raises(RuntimeError, match="stale"):
        api.resume(handle)
    assert api.status()["revision"] == before["revision"]
    assert api.inspect(gate)["meters"]["step"] == 0
    api.resume(gate, expected=fresh)
    api.begin(fresh).wait(5).raise_for_status()


def test_replay_parameter_while_preserving_arguments_of_running_task(tmp_path):
    entered = Event()
    release = Event()

    @tk.task(type_id="test.arguments")
    def job(ctx, *, n):
        entered.set()
        assert release.wait(5)
        return n

    flow = tk.Flow("f").parameter("n", 5)
    task = flow.task("work", job, n=5)
    journal = tmp_path / "history"
    journal.mkdir(mode=0o700)
    with tk.Server(journal=journal) as s:
        run = s.begin(s.load(flow))
        try:
            assert entered.wait(5)
            s.set_parameter(flow, "n", 6, expected=run.handle)
            assert s.get_parameter(task, "n") == 6
            for name in ("TAKLER_PASS", "TAKLER_ATTEMPT_ID", "TAKLER_RID"):
                with pytest.raises(RuntimeError, match="undeclared user parameter"):
                    s.get_parameter(task, name)
        finally:
            release.set()
        assert run.wait(5).outputs == {task.path: 5}
    with tk.Server(journal=journal, recover=True) as s:
        assert s.get_parameter(task, "n", expected=run.handle) == 6
        with pytest.raises(RuntimeError, match="recovery"):
            s.set_parameter(flow, "n", 7, expected=run.handle)
        s.register(job)
        s.finish_recovery()
        s.restart()
        assert s.attach(run.handle).wait(5).outputs == {task.path: 5}
