"""Only trusted registrations and detached inputs cross an execution boundary."""

import asyncio
from contextlib import nullcontext
import json
from threading import Event

import pytest

import takler as tk


def make_implementation(kind, invoke, instances):
    def sync(ctx, *, data):
        return invoke(ctx, data)

    async def coroutine(ctx, *, data):
        await asyncio.sleep(0)
        return invoke(ctx, data)

    class Model(tk.Task):
        type_id = "site.model"
        version = 4
        data: list[int]

        def __post_init__(self):
            instances.append(self)

        def execute(self, ctx):
            return invoke(ctx, self.data)

    if kind == "class":
        return Model
    function = sync if kind == "function" else coroutine
    return tk.task(function, type_id="site.model", version=4)


@pytest.mark.parametrize("kind", ["function", "class", "coroutine"])
@pytest.mark.parametrize("empty", [False, True])
def test_every_grant_starts_with_fresh_bound_inputs_and_a_new_context(kind, empty):
    calls, instances = [], []

    def invoke(ctx, data):
        calls.append((ctx, data))
        assert data == [1, 2]
        data.append(ctx.try_no)
        ctx.event("seen")
        ctx.meter("step", ctx.try_no)
        if ctx.try_no == 1:
            raise OSError("retry")
        return data

    impl = make_implementation(kind, invoke, instances)
    ref = tk.TaskRef("site.model", 4)
    values = [1, 2]
    flow = tk.Flow("f")
    task = (
        flow.task("run", ref if empty else impl, data=values)
        .retry(2)
        .event("seen")
        .meter("step")
    )
    body = flow.document()
    assert body["actions"] == [
        [
            task.path,
            {
                "kind": "python",
                "implementation": ref.document(),
                "inputs": {"data": values},
            },
        ]
    ]
    assert "invoke" not in json.dumps(body)
    with tk.Server() as server:
        if empty:
            server.register(impl)
            server.listen()
        with server.connect() if empty else nullcontext(server) as api:
            first = api.load(flow)
            values.append(3)
            job = api.begin(first)
            for cycle in (1, 2):
                if cycle > 1:
                    job = api.begin(job.handle, force=True)
                result = job.wait(8)
                result.raise_for_status()
                assert result.outputs == {task.path: [1, 2, 2]}
                assert api.inspect(task)["events"]["seen"]
                assert api.inspect(task)["meters"]["step"] == 2
                for previous, _ in calls:
                    with pytest.raises(RuntimeError):
                        previous.meter("step", 9)
    assert len(calls) == 4
    assert [c.try_no for c, _ in calls] == [1, 2, 1, 2]
    assert len({c.attempt_id for c, _ in calls}) == 4
    assert len({id(data) for _, data in calls}) == 4
    assert values == [1, 2, 3]
    if kind == "class":
        assert len({id(item) for item in instances}) == 4
        assert [item.data for item in instances] == [row for _, row in calls]
    else:
        assert instances == []


@pytest.mark.parametrize("kind", ["function", "class", "coroutine"])
def test_remote_signature_mismatch_fails_once_without_entering_the_implementation(kind):
    instances, called = [], []
    impl = make_implementation(kind, lambda *args: called.append(args), instances)
    with tk.Server(listen="127.0.0.1:0") as server:
        server.register(impl)
        with server.connect() as api:
            wrong = tk.Flow("bad")
            wrong.task("work", tk.TaskRef("site.model", 3), data=[])
            with pytest.raises(RuntimeError, match="missing task"):
                api.load(wrong)
            flow = tk.Flow("f")
            task = flow.task("work", tk.TaskRef("site.model", 4), typo=[]).retry(3)
            result = api.begin(api.load(flow)).wait(5)
            assert result.state == "failed" and "TypeError" in result.failure["reason"]
            assert api.inspect(task)["execution"]["try_no"] == 1
            assert api.status()["metrics"]["retries"] == 0
    assert instances == called == []


@pytest.mark.parametrize("kind", ["function", "class", "coroutine"])
def test_cooperative_cancellation_keeps_the_original_grant_until_return(kind):
    instances, contexts = [], []
    entered, finish = Event(), Event()

    def invoke(ctx, data):
        contexts.append(ctx)
        entered.set()
        assert finish.wait(8)
        ctx.raise_if_cancelled()

    impl = make_implementation(kind, invoke, instances)
    f = tk.Flow("f").limit("slot", 1)
    item = f.task("work", tk.TaskRef("site.model", 4), data=[1]).needs("slot").retry(3)
    with tk.Server(workers=1, listen="127.0.0.1:0") as server:
        server.register(impl)
        with server.connect() as api:
            job = api.begin(api.load(f))
            try:
                assert entered.wait(5)
                job.cancel()
                assert job.result().state == "cancelling"
                assert contexts[0].cancelled()
                assert api.inspect(f)["limits"]["slot"] == 1
                assert api.status()["python_free"] == 0
                with pytest.raises(RuntimeError, match="outstanding"):
                    api.load(f, replace=job.handle)
            finally:
                finish.set()
            assert job.wait(5).state == "cancelled"
            assert api.inspect(f)["limits"]["slot"] == 0
            assert api.status()["python_free"] == 1
            assert len(contexts) == 1 and api.inspect(item)["execution"]["try_no"] == 1
