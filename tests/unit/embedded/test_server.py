"""Exercise a real scheduler thread and bounded Python executors."""

import asyncio
import logging
from threading import Event, current_thread, enumerate as threads
import time

import pytest

import takler as tk

TIMEOUT = 4


def only(name, handler=None):
    flow = tk.Flow(name)
    if handler is None:
        flow.noop("task")
    else:
        flow.task("task", handler)
    return flow


def workers():
    return {t for t in threads() if t.name.startswith("takler-python-")}


def test_script_uses_one_process_and_isolated_inputs_and_context(caplog, monkeypatch):
    main = current_thread()
    journal = []

    @tk.task
    def fetch(ctx, cycle):
        assert current_thread() is not main
        assert isinstance(ctx, tk.TaskContext)
        assert ctx.try_no == 1 and ctx.attempt_id and ctx.generation
        ctx.log(f"got cycle {cycle}")
        ctx.event("ready")
        ctx.meter("progress", 90)
        journal.append(ctx.path)
        return {"cycle": cycle}

    class Store(tk.Task):
        type_id = "app.store"
        values: list[str]

        async def execute(self, ctx):
            await asyncio.sleep(0)
            self.values.append("end")
            journal.append(ctx.path)
            return self.values

    flow = tk.Flow("example")
    start = flow.task("fetch", fetch, cycle="00").event("ready").meter("progress")
    files = Store(values=["00"])
    flow.task("store", files, after=start)
    before = workers()
    # The CLI's stdlib backend stops propagation at "takler". Capture here
    # regardless of the optional backend or which test imported the CLI first.
    logger = logging.getLogger("takler.embedded")
    monkeypatch.setattr(logger, "handlers", [caplog.handler])
    monkeypatch.setattr(logger, "propagate", False)
    with caplog.at_level(logging.INFO, logger=logger.name):
        result = tk.run(flow, workers=1, timeout=TIMEOUT)
    result.raise_for_status()
    assert result.done and result.pending_run is None
    assert workers() == before
    assert journal == ["/example/fetch", "/example/store"]
    assert result.outputs == {
        "/example/fetch": {"cycle": "00"},
        "/example/store": ["00", "end"],
    }
    assert files.values == ["00"]
    assert caplog.messages.count("/example/fetch (1) got cycle 00") == 1


def test_empty_then_load_registered_task_and_reject_stale_handles():
    calls = []

    @tk.task(type_id="app.process", version=3)
    def process(ctx, value):
        calls.append(value)
        return value

    @tk.task(type_id="app.process", version=3)
    def conflict(ctx):
        raise AssertionError

    flow = tk.Flow("job")
    flow.task("task", tk.TaskRef("app.process", 3), value=[42])
    with tk.Server() as server:
        assert not server.address and not server.status()["flows"]
        with pytest.raises(RuntimeError, match="missing task"):
            server.load(flow)
        server.register(process, process)
        with pytest.raises(ValueError, match="conflicting"):
            server.register(conflict)
        definition = server.load(flow)
        flow.noop("later")
        assert server.status()["flows"][0]["state"] == "loaded"
        assert not calls
        active = server.begin(definition)
        assert active.wait(TIMEOUT).outputs["/job/task"] == [42]
        with pytest.raises(LookupError):
            server.inspect("/job/later")
        latest = server.load(flow, replace=active.handle)
        assert active.wait(0).state == "replaced"
        with pytest.raises(RuntimeError, match="stale"):
            server.begin(definition)
        server.begin(latest).wait(TIMEOUT).raise_for_status()
        assert calls == [[42], [42]]
    server.close()
    with pytest.raises(RuntimeError, match="closed"):
        server.status()


def test_saturated_python_pool_leaves_clock_reports_and_inline_tasks_available():
    started, release = Event(), Event()
    running = []

    @tk.task
    def block(ctx):
        running.append(ctx.path)
        ctx.event("ready")
        ctx.meter("step", 2)
        started.set()
        assert release.wait(TIMEOUT)
        ctx.raise_if_cancelled()

    slow = tk.Flow("slow").limit("slots", 2)
    job = slow.task("a", block).event("ready").meter("step").needs("slots")
    slow.task("b", block).needs("slots")
    mark = slow.noop("marker").when("./a:ready == set and ./a:step >= 2")
    with tk.Server(workers=1) as server:
        pending = server.begin(server.load(slow))
        try:
            assert started.wait(TIMEOUT)
            fast = server.begin(server.load(only("fast")), delay=0.02)
            fast.wait(TIMEOUT).raise_for_status()
            assert server.status()["python_free"] == 0
            assert server.inspect(mark)["state"] == "complete"
            assert server.inspect(job)["state"] == "active"
            assert server.inspect("/slow/b")["state"] == "queued"
            assert server.inspect(slow)["limits"]["slots"] == 1
            with pytest.raises(tk.WaitTimeout) as timeout:
                pending.wait(0.01)
            assert timeout.value.run is pending
            assert pending.result().state == "running"
            pending.cancel()
            assert pending.result().state == "cancelling"
            assert server.inspect(slow)["limits"]["slots"] == 1
            with pytest.raises(RuntimeError, match="outstanding"):
                server.close()
            with pytest.raises(RuntimeError, match="outstanding"):
                server.load(only("slow"), replace=pending.handle)
        finally:
            release.set()
            result = pending.wait(TIMEOUT)
        assert result.state == "cancelled"
        assert server.inspect(slow)["limits"]["slots"] == 0
        assert running == ["/slow/a"]


def test_two_workers_admit_the_next_task_as_soon_as_one_slot_is_free():
    started, slow_release, quick_release, next_started = (Event() for _ in range(4))
    order = []

    @tk.task
    def busy(ctx, key):
        order.append(key)
        if key == "slow":
            started.set()
            assert slow_release.wait(TIMEOUT)
        elif key == "quick":
            assert started.wait(TIMEOUT)
            assert quick_release.wait(TIMEOUT)
        else:
            next_started.set()
        return key

    flow = tk.Flow("pair").limit("slots", 3)
    for name in ("slow", "quick", "next"):
        flow.task(name, busy, key=name).needs("slots")
    with tk.Server(workers=2) as server:
        run = server.begin(server.load(flow))
        try:
            assert started.wait(TIMEOUT)
            server.begin(server.load(only("timer")), delay=0.02).wait(
                TIMEOUT
            ).raise_for_status()
            assert server.status()["python_free"] == 0
            assert server.inspect("/pair/next")["execution"]["try_no"] == 0
            assert server.inspect("/pair")["limits"]["slots"] == 2
            quick_release.set()
            assert next_started.wait(TIMEOUT)
            assert server.inspect("/pair/slow")["state"] == "active"
            assert order[-1] == "next"
        finally:
            quick_release.set()
            slow_release.set()
            run.wait(TIMEOUT).raise_for_status()
    assert sorted(order) == ["next", "quick", "slow"]


def test_control_remains_separate_from_waiting_for_one_run():
    with tk.Server(workers=0) as server:
        flow = tk.Flow("manual")
        gate = flow.noop("gate").meter("n").event("allow")
        flow.noop("finish").when("./gate:allow == set and ./gate:n == 10")
        definition = server.load(flow)
        server.halt()
        run = server.begin(definition)
        assert run.result().state == "paused"
        server.suspend(flow)
        server.restart()
        server.resume(flow)
        server.meter(gate, "n", 10)
        server.event(gate, "allow")
        run.wait(TIMEOUT).raise_for_status()


@pytest.mark.parametrize("fault", ["callback", "exit", "size", "json", "repr"])
def test_bad_result_or_task_fails_once_without_losing_the_worker(fault):
    calls = []

    class Broken(Exception):
        def __str__(self):
            raise RuntimeError

    @tk.task
    def failing(ctx):
        calls.append(ctx.try_no)
        if fault == "callback":
            raise ValueError("invalid input")
        if fault == "exit":
            raise SystemExit(1)
        if fault == "size":
            return "a" * 70000
        if fault == "json":
            return object()
        raise Broken

    @tk.task
    def other(ctx):
        return True

    flow = tk.Flow("bad")
    task = flow.task("one", failing)
    flow.noop("two", after=task)
    with tk.Server(workers=1) as server:
        result = server.begin(server.load(flow)).wait(TIMEOUT)
        assert result.state == "failed" and result.failure["path"] == task.path
        assert result.failure["reason"]
        assert calls == [1]
        with pytest.raises(tk.RunError, match="failed") as raised:
            result.raise_for_status()
        assert raised.value.result is result
        server.begin(server.load(only("after", other))).wait(TIMEOUT).raise_for_status()


def test_async_entry_and_wait_cancellation_leave_event_loop_and_flow_independent():
    main = current_thread()

    @tk.task
    async def work(ctx):
        assert current_thread() is not main
        await asyncio.sleep(0.01)
        return 33

    async def exercise():
        async with tk.Server(workers=1) as server:
            pending = server.begin(server.load(only("manual", work)), delay=0.08)
            waiter = asyncio.create_task(pending.wait_async())
            await asyncio.sleep(0)
            waiter.cancel()
            with pytest.raises(asyncio.CancelledError):
                await waiter
            result = await tk.run_async(only("script", work), timeout=TIMEOUT)
            assert result.outputs == {"/script/task": 33}
            result = await pending.wait_async(TIMEOUT)
            assert result.outputs == {"/manual/task": 33}

    asyncio.run(exercise())


def test_cancelling_script_wait_exposes_live_run_and_never_resubmits():
    entered, release = Event(), Event()
    calls = []

    @tk.task
    def slow(ctx):
        calls.append(ctx.attempt_id)
        entered.set()
        assert release.wait(TIMEOUT)
        return "done"

    async def exercise():
        waiter = asyncio.create_task(tk.run_async(only("slow", slow), workers=1))
        try:
            assert await asyncio.to_thread(entered.wait, TIMEOUT)
            waiter.cancel()
            with pytest.raises(asyncio.CancelledError) as cancelled:
                await waiter
            active = cancelled.value.run
            assert active.result().state == "running"
        finally:
            release.set()
        try:
            result = await active.wait_async(TIMEOUT)
            assert result.outputs == {"/slow/task": "done"}
        finally:
            active.client.close()

    before = workers()
    asyncio.run(exercise())
    assert workers() == before
    assert len(calls) == 1


@pytest.mark.parametrize("shutdown", [False, True])
def test_repeated_cancellation_during_startup_preserves_the_original_run(
    monkeypatch, shutdown
):
    from takler.embedded import server

    calls = []
    started = []
    release = Event()
    start = server._start

    @tk.task
    def work(ctx):
        calls.append(ctx.attempt_id)
        return "done"

    async def exercise():
        loop = asyncio.get_running_loop()
        ready = asyncio.Event()

        def delayed_start(flow, workers):
            run = start(flow, workers)
            started.append(run)
            loop.call_soon_threadsafe(ready.set)
            assert release.wait(TIMEOUT)
            return run

        monkeypatch.setattr(server, "_start", delayed_start)
        waiter = asyncio.create_task(tk.run_async(only("startup", work), workers=1))
        try:
            await asyncio.wait_for(ready.wait(), TIMEOUT)
            assert waiter.cancel("timed out")
            await asyncio.sleep(0)
            if shutdown:
                # Simulate loop teardown on this test's private event loop.
                for task in asyncio.all_tasks() - {asyncio.current_task()}:
                    task.cancel("application stopping")
            else:
                assert waiter.cancel("application stopping")
            await asyncio.sleep(0)
            returned_early = waiter.done()
        finally:
            release.set()
        (original,) = started
        try:
            with pytest.raises(asyncio.CancelledError) as cancelled:
                await waiter
            result = await original.wait_async(TIMEOUT)
            assert result.outputs == {"/startup/task": "done"}
            assert not returned_early
            assert cancelled.value.run is original
        finally:
            original.client.close()

    before = workers()
    asyncio.run(exercise())
    assert len(calls) == 1
    assert workers() == before


def test_rejected_task_progress_fails_the_attempt_and_releases_its_limit():
    @tk.task
    def report(ctx):
        ctx.event("undeclared")

    flow = tk.Flow("report").limit("quota", 1)
    flow.task("worker", report).needs("quota")
    with tk.Server(workers=1) as server:
        result = server.begin(server.load(flow)).wait(TIMEOUT)
        assert result.state == "failed"
        assert result.failure["path"] == "/report/worker"
        assert server.inspect(flow)["limits"]["quota"] == 0
        assert server.status()["python_free"] == 1


def test_timeout_exposes_the_running_service_for_drain():
    @tk.task
    def busy(ctx):
        time.sleep(0.04)

    with pytest.raises(tk.WaitTimeout) as failed:
        tk.run(only("slow", busy), timeout=0)
    active = failed.value.run
    active.wait(TIMEOUT).raise_for_status()
    active.client.close()


def test_invalid_settings_or_unavailable_binding_leave_no_threads(monkeypatch):
    from takler.embedded import server

    before = workers()
    with pytest.raises(ValueError, match="workers"):
        tk.Server(workers=65)
    with pytest.raises(ValueError, match="nonnegative"):
        tk.run(only("invalid"), timeout=-1)
    monkeypatch.setattr(server, "load_core", lambda: object())
    with pytest.raises(RuntimeError, match="EMBEDDED_API"):
        tk.Server()
    assert workers() == before
