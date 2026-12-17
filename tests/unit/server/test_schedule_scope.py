"""State batches retain complete coverage, regardless of their path hints."""

import asyncio

import pytest

from takler.core import Bunch
from takler.server.schedule_work import Reason, Requests, Rotation
from takler.server.scheduler import Scheduler


@pytest.mark.parametrize("cause", ["suspend", "trigger", "complete"])
def test_resumed_cursor_cannot_enter_a_subtree_closed_between_slices(cause):
    root = Bunch()
    flow = root.add_flow("f")
    gate = flow.add_container("g")
    blocked = gate.add_task("blocked")
    other = flow.add_task("other")
    other.add_event("go")
    if cause == "trigger":
        gate.add_trigger("/f/other:go == set", parse=True)
    if cause == "complete":
        gate.add_complete_trigger("/f/other:go == unset", parse=True)
    flow.begin()
    other.set_event("go", True)
    scheduler = Scheduler(root)
    try:
        tree = scheduler.core_backend.tree
        steps = tree.steps(flow, 1)
        assert next(steps) == 1
        if cause == "suspend":
            gate.suspend()
        else:
            other.set_event("go", False)
        list(steps)
        assert not blocked.try_no and other.try_no == 1
        gate.resume()
        other.set_event("go", True)
        list(tree.steps(flow, 1))
        assert blocked.try_no == other.try_no == 1
    finally:
        scheduler.query_service.close()


def test_only_capacity_without_state_may_skip_a_full_pass():
    async def scenario():
        root = Bunch()
        origin = root.add_flow("origin")
        stale = root.add_flow("old")
        requests = Requests(asyncio.Event())
        rotation = Rotation()
        requests.request(Reason.CAPACITY)
        rotation.include_batch(root.flows, requests.take())
        assert not rotation
        requests.request(Reason.STATE, "/origin/a")
        requests.request(Reason.CAPACITY, "/origin/b")
        rotation.include_batch(root.flows, requests.take())
        assert [t.flow for t in rotation.pending.values()] == [origin, stale]
        root.delete_flow(stale)
        replacement = root.add_flow("old")
        requests.request(Reason.DEFINITION, "/origin")
        rotation.include_batch(root.flows, requests.take())
        assert [t.flow for t in rotation.pending.values()] == [origin, replacement]

    asyncio.run(scenario())


def test_narrow_writer_hint_reaches_an_unindexed_python_resolver():
    async def scenario():
        root = Bunch()
        origin = root.add_flow("origin")
        writer = origin.add_task("control")
        writer.add_event("go")
        extension = root.add_flow("extension")
        target = extension.add_task("target")
        observed = []

        def resolve():
            enabled = writer.find_event("go").value
            observed.append(enabled)
            if enabled and not target.try_no:
                target.resolve_dependencies()

        extension.resolve_dependencies = resolve
        origin.begin()
        writer.suspend()
        extension.begin()
        scheduler = Scheduler(root, interval_main_loop=60)
        scheduler._event_driven = True
        runner = asyncio.create_task(scheduler.run())
        try:
            async with asyncio.timeout(2):
                while not observed:
                    await asyncio.sleep(0)
                assert observed == [False]
                writer.set_event("go", True)
                while not target.try_no:
                    await asyncio.sleep(0.001)
            assert observed == [False, True]
        finally:
            await scheduler.stop()
            await runner
            scheduler.query_service.close()

    asyncio.run(scenario())
