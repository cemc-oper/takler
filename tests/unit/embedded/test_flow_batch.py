"""One service mutation for interdependent flows, locally and over loopback."""

import gc
from itertools import repeat
import weakref

import pytest

import takler as tk


@pytest.fixture(params=["local", "loopback"])
def api(request):
    with tk.Server(workers=2, shell_workers=0) as server:
        if request.param == "local":
            yield server
        else:
            server.listen()
            with server.connect() as client:
                yield client


def chain():
    outer = tk.Flow("outer").limit("slots", 1)
    inner = tk.Flow("inner")
    start = outer.noop("start")
    step = inner.noop("step", after=start).needs("slots", owner=outer)
    outer.noop("end", after=step)
    return outer, inner


def single(name):
    flow = tk.Flow(name)
    flow.noop("step")
    return flow


def test_load_many_installs_both_directions_without_starting(api):
    outer, inner = chain()
    with api.snapshot() as before:
        definitions = api.load_many(iter((outer, inner)))
        assert isinstance(definitions, tuple)
        assert [d.path for d in definitions] == ["/outer", "/inner"]
        assert all(d.run == 0 for d in definitions)
        assert list(before) == []
        with api.snapshot() as loaded:
            assert loaded.stamp["revision"] == before.stamp["revision"] + 1
            assert [r["path"] for r in loaded] == [
                "/outer",
                "/outer/start",
                "/outer/end",
                "/inner",
                "/inner/step",
            ]
            assert all(r["state"] == "unknown" for r in loaded)
    status = api.status()
    assert [f["state"] for f in status["flows"]] == ["loaded", "loaded"]
    assert status["pending_flows"] == status["inflight"] == 0
    # A batch of definitions can still be started individually.
    first = api.begin(definitions[0])
    second = api.begin(definitions[1])
    first.wait(4).raise_for_status()
    second.wait(4).raise_for_status()


def test_batch_failure_keeps_the_previous_definition_and_revision(api):
    old = api.load(single("existing"))
    before = api.status()
    bad = single("bad")
    bad.noop("missing").when("/absent == complete")
    for last in [bad, single("existing"), single("fresh")]:
        with pytest.raises(
            (ValueError, RuntimeError), match="unresolved_reference|duplicate_name"
        ):
            api.load_many([single("fresh"), last])
        current = api.status()
        for key in ("revision", "epoch", "flows"):
            assert current[key] == before[key]
    api.begin(old).wait(4).raise_for_status()
    (new,) = api.load_many([single("fresh")])
    api.begin(new).wait(4).raise_for_status()


def test_load_many_bounds_and_types_are_checked_before_registration(api):
    first = single("first")
    with pytest.raises(TypeError, match="Flow"):
        api.load_many([first, object()])
    for items in [[], repeat(first, 1025)]:
        with pytest.raises(ValueError, match="1024"):
            api.load_many(items)
    assert not api.status()["flows"]


def test_loopback_resolves_every_task_against_the_owners_registry():
    @tk.task(type_id="example.step")
    def on_client(ctx):
        raise AssertionError("client code cannot run on the server")

    @tk.task(type_id="example.step")
    def on_server(ctx):
        return ctx.path

    @tk.task
    def private(ctx):
        raise AssertionError("local callback")

    second = tk.Flow("second")
    second.task("value", on_client)
    pair = [single("first"), second]
    with (
        tk.Server(listen="127.0.0.1:0") as server,
        server.connect() as client,
    ):
        with pytest.raises(RuntimeError, match="missing task"):
            client.load_many(pair)
        server.register(private)
        local = tk.Flow("local")
        local.task("secret", private)
        with pytest.raises(ValueError, match="local task"):
            client.load_many([pair[0], local])
        with pytest.raises(RuntimeError, match="missing task"):
            client._command(
                "load_many", documents=[pair[0].document(), local._document(local=True)]
            )
        assert not server.status()["flows"]
        server.register(on_server)
        _, handle = client.load_many(pair)
        assert server.begin(handle).wait(4).outputs == {
            "/second/value": "/second/value"
        }


def test_local_batch_prunes_unused_closures_and_keeps_live_ones():
    def local(name):
        @tk.task
        def callback(ctx):
            return name

        flow = tk.Flow(name)
        flow.task("value", callback)
        return flow, weakref.ref(callback)

    with tk.Server() as server:
        first, live = local("first")
        second, unused = local("second")
        (identity,) = server.load_many([first])
        with pytest.raises(ValueError, match="duplicate_name"):
            server.load_many([second, first])
        del first, second
        gc.collect()
        assert unused() is None and live() is not None
        assert server.begin(identity).wait(4).outputs == {"/first/value": "first"}


def test_conflicting_implementations_in_a_batch_do_not_pick_a_winner():
    def definition(name):
        @tk.task(type_id="example.conflict")
        def callback(ctx):
            return name

        flow = tk.Flow(name)
        flow.task("value", callback)
        return flow

    with tk.Server() as server:
        with pytest.raises(ValueError, match="conflicting implementation"):
            server.load_many([definition("first"), definition("last")])
        assert not server.status()["flows"]
        ref = tk.TaskRef("example.conflict")
        assert server.capabilities(ref)["tasks"][ref.key] is None
