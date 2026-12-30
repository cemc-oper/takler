"""One service mutation for interdependent flows, locally and over loopback."""

import gc
from itertools import repeat
from threading import Event
import weakref

from hypothesis import given, settings, strategies as st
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


def test_begin_many_returns_individual_runs_in_the_requested_order(api):
    outer, inner = api.load_many(chain())
    spare = api.load(single("unselected"))
    api.halt()
    with api.snapshot() as loaded:
        runs = api.begin_many(iter([inner, outer]))
        assert isinstance(runs, tuple)
        assert [r.handle.path for r in runs] == ["/inner", "/outer"]
        assert all(r.handle.run == 1 for r in runs)
        assert api.status()["revision"] == loaded.stamp["revision"] + 1
        assert all(r["state"] == "unknown" for r in loaded)
        assert api.attach(spare).result().state == "loaded"
        api.restart()
        for run in runs:
            run.wait(4).raise_for_status()
    reruns = api.begin_many([r.handle for r in runs], force=True)
    assert all(run.result().state == "replaced" for run in runs)
    for run in reruns:
        assert run.handle.run == 2
        run.wait(4).raise_for_status()
    api.begin(spare).wait(4).raise_for_status()


def test_begin_many_rejects_a_stale_last_handle_even_with_force(api):
    fresh, old = api.load_many([single("fresh"), single("old")])
    current = api.load(single("old"), replace=old)
    before = api.status()
    with pytest.raises(RuntimeError, match="stale"):
        api.begin_many([fresh, old], force=True)
    with pytest.raises(RuntimeError, match="duplicate"):
        api.begin_many([fresh, fresh], force=True)
    with pytest.raises(TypeError, match="Handle"):
        api.begin_many([fresh, single("other")])
    with pytest.raises(ValueError, match="1024"):
        api.begin_many([])
    with pytest.raises(ValueError, match="nonnegative"):
        api.begin_many([fresh, current], delay=-1)
    assert api.status()["epoch"] == before["epoch"]
    first, second = api.begin_many([fresh, current], delay=600)
    assert first.result().state == second.result().state == "scheduled"
    first.cancel()
    assert first.wait(4).state == "cancelled"
    assert second.result().state == "scheduled"
    second.cancel()
    assert second.wait(4).state == "cancelled"


def test_shared_limit_and_inflight_guard_follow_the_original_tree_order():
    entered, release = Event(), Event()
    attempts = []

    @tk.task
    def work(ctx):
        attempts.append(ctx.path)
        if ctx.path == "/z/work":
            entered.set()
            assert release.wait(10)
        return ctx.try_no

    first = tk.Flow("z").limit("slot", 1)
    first.task("work", work).needs("slot")
    second = tk.Flow("a")
    second.task("work", work).needs("slot", owner=first)
    with tk.Server(workers=2) as server:
        z, a = server.load_many([first, second])
        run_a, run_z = server.begin_many([a, z])
        try:
            assert entered.wait(4)
            assert server.inspect(first)["limits"]["slot"] == 1
            assert server.inspect("/a/work")["state"] == "queued"
            assert attempts == ["/z/work"]
            extra = server.load_many([single("z2"), single("z3")])
            with pytest.raises(RuntimeError, match="outstanding"):
                server.begin_many([*extra, run_z.handle], force=True)
            assert all(server.attach(h).result().state == "loaded" for h in extra)
            for run in server.begin_many(extra):
                run.wait(4).raise_for_status()
            assert server.inspect(first)["limits"]["slot"] == 1
        finally:
            release.set()
            result_z = run_z.wait(4)
            result_a = run_a.wait(4)
        assert result_z.outputs == {"/z/work": 1}
        assert result_a.outputs == {"/a/work": 1}
        assert attempts == ["/z/work", "/a/work"]
        assert server.inspect(first)["limits"]["slot"] == 0


@settings(max_examples=32, deadline=None)
@given(
    pattern=st.lists(st.integers(min_value=0, max_value=3), max_size=12),
    load_order=st.permutations((0, 1, 2, 3)),
    begin_order=st.permutations((0, 1, 2, 3)),
)
def test_chain_order_is_independent_of_flow_boundaries_and_argument_order(
    pattern, load_order, begin_order
):
    calls = []

    @tk.task
    def record(ctx):
        calls.append((ctx.path, ctx.attempt_id))

    flows = [tk.Flow(f"f{i}") for i in range(4)]
    previous = None
    expected = []
    for i, f in enumerate([0, 1, 2, 3, *pattern, 0]):
        previous = flows[f].task(f"step{i}", record, after=previous)
        expected.append(previous.path)

    with tk.Server(workers=2, shell_workers=0) as server:
        handles = server.load_many(flows[i] for i in load_order)
        for cycle in range(2):
            runs = server.begin_many(
                (handles[i] for i in begin_order), force=bool(cycle)
            )
            for run in runs:
                run.wait(4).raise_for_status()
            handles = [r.handle for r in runs]
    assert [path for path, _ in calls] == expected * 2
    assert len({attempt for _, attempt in calls}) == len(calls)
