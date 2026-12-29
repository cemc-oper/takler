"""Implicit local callbacks belong to the loaded definitions that use them."""

import gc
from functools import wraps
import sys
from threading import Event
import weakref

import pytest
import takler as tk


def make(name="daily", *, invalid=False):
    captured = bytearray(64 * 1024)

    @tk.task
    def calculate(ctx):
        return len(captured)

    flow = using(name, calculate)
    if invalid:
        flow.noop("bad").when("./missing == complete")
    return flow, weakref.ref(calculate)


def using(name, handler):
    flow = tk.Flow(name)
    flow.task("value", handler)
    return flow


def empty(name="daily"):
    flow = tk.Flow(name)
    flow.noop("done")
    return flow


def replace(server, handle, count):
    refs = []
    for _ in range(count):
        flow, ref = make()
        refs.append(ref)
        handle = server.load(flow, replace=handle)
    return handle, refs


def reject(server, handle):
    flow, ref = make(invalid=True)
    with pytest.raises(ValueError, match="unresolved_reference"):
        server.load(flow, replace=handle)
    return ref


@pytest.mark.skipif(sys.implementation.name != "cpython", reason="reference counting")
def test_unused_decorated_callbacks_need_no_cycle_collection():
    enabled = gc.isenabled()
    gc.disable()
    try:
        flow, ref = make()
        del flow
        assert ref() is None
    finally:
        if enabled:
            gc.enable()


def test_metadata_copied_from_a_decorated_function_does_not_install_another_target():
    flow, ref = make()

    @wraps(ref())
    def impostor(ctx):
        raise AssertionError

    with pytest.raises(TypeError):
        flow.task("other", impostor)


def test_only_the_current_closure_survives_repeated_replacement_and_a_failed_load():
    with tk.Server() as server:
        handle, refs = replace(server, None, 20)
        failed = reject(server, handle)
        gc.collect()
        assert sum(r() is not None for r in refs) == 1
        assert refs[-1]() is not None and failed() is None
        result = server.begin(handle).wait(timeout=3)
        assert result.outputs == {"/daily/value": 65536}


def test_two_flows_share_a_local_callback_until_the_last_reference_disappears():
    with tk.Server() as server:
        flow, ref = make()
        first = server.load(flow)
        second = server.load(using("other", ref()))
        del flow
        server.load(empty(), replace=first)
        gc.collect()
        assert ref() is not None
        run = server.begin(second)
        run.wait(timeout=3).raise_for_status()
        server.load(empty("other"), replace=run.handle)
        gc.collect()
        assert ref() is None


def test_explicit_registration_is_service_scoped_and_remote_replacement_can_be_swept():
    with tk.Server(listen="127.0.0.1:0") as server, server.connect() as client:
        first, keep = make("manual")
        server.register(keep())
        handle = server.load(first)
        second, gone = make()
        other = server.load(second)
        del first, second
        client.load(empty("manual"), replace=handle)
        client.load(empty(), replace=other)
        assert server.prune_tasks() == 1
        assert server.prune_tasks() == 0
        gc.collect()
        assert keep() is not None and gone() is None
        third = server.load(using("again", keep()))
        server.begin(third).wait(timeout=3).raise_for_status()
    gc.collect()
    assert keep() is None


def test_shutdown_releases_pins_and_runs_finalizers_outside_the_registry_lock():
    calls = []
    with tk.Server() as server:
        flow, ref = make()
        server.register(ref())
        server.load(flow)

        def finalizer():
            # A finalizer may re-enter the host. Avoid blocking on a broken
            # implementation so a regression cannot hang the test process.
            calls.append((server._closed, server._workers._lock.locked()))
            if calls[-1] == (True, False):
                server.close()

        cleanup = weakref.finalize(ref(), finalizer)
        del flow
        assert ref() is not None
    gc.collect()
    assert not cleanup.alive
    assert calls == [(True, False)]
    assert not server._pinned


@pytest.mark.skipif(sys.implementation.name != "cpython", reason="reference counting")
def test_worker_can_release_a_result_while_the_owner_joins_it(monkeypatch):
    joining = Event()
    calls = []

    class Response(dict):
        pass

    with tk.Server(workers=1) as server:
        join = server._workers.join

        def announce_join():
            joining.set()
            join()

        monkeypatch.setattr(server._workers, "join", announce_join)

        def cleanup():
            # Terminal progress is visible before the callback's result is
            # destroyed. Bound the lock probe so a regression cannot hang CI.
            if joining.wait(3) and server._lock.acquire(timeout=1):
                server._lock.release()
                calls.append(server.prune_tasks())
                server.close()

        @tk.task
        def response(ctx):
            value = Response(ready=True)
            weakref.finalize(value, cleanup)
            return value

        run = server.begin(server.load(using("daily", response)))
        assert run.wait(3).outputs == {"/daily/value": {"ready": True}}
    assert calls == [0]


def test_shutdown_rejects_local_installation_before_the_registry_is_cleared(
    monkeypatch,
):
    server = tk.Server(workers=1)
    flow, ref = make()
    server.load(flow)
    join = server._workers.join

    def verify_closed():
        try:
            for action in (
                lambda: server.register(ref()),
                lambda: server.load(flow),
                server.listen,
            ):
                with pytest.raises(RuntimeError, match="closed"):
                    action()
        finally:
            join()

    monkeypatch.setattr(server._workers, "join", verify_closed)
    server.close()


def test_replacement_during_execution_does_not_retire_the_running_implementation():
    entered = Event()
    release = Event()

    @tk.task
    def blocked(ctx):
        entered.set()
        assert release.wait(5)

    with tk.Server(workers=1) as server:
        run = server.begin(server.load(using("daily", blocked)))
        try:
            assert entered.wait(3)
            with pytest.raises(RuntimeError):
                server.load(empty(), replace=run.handle)
            assert server.prune_tasks() == 0
        finally:
            release.set()
        run.wait(timeout=3).raise_for_status()
        server.begin(run.handle, force=True).wait(timeout=3).raise_for_status()


def test_detached_shell_templates_are_removed_from_the_catalog_and_can_be_reloaded():
    template = tk.Shell(script="exit 0")
    flow = tk.Flow("daily")
    flow.shell("run", template)
    with tk.Server(workers=0) as server:
        handle = server.load(flow)
        newer = server.load(empty(), replace=handle)
        stale = tk.Flow("other")
        stale.shell("run", template._ref)
        with pytest.raises(RuntimeError, match="missing task"):
            server.load(stale)
        assert server.load(flow, replace=newer).path == handle.path
