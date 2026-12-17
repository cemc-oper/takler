"""Compare isolated replays at the same check boundaries.

The reference enumerates every Flow itself. It never reads a scheduler hint,
uses a Rotation, or consumes a notification from the candidate. No commands
are launched outside these in-memory trees.
"""

import asyncio
from collections import deque
from datetime import datetime, timedelta
import json

from hypothesis import example, given, settings, strategies as st
import pytest

from takler._native.timing import ScheduleTiming
from takler.core import Bunch, Flow, NodeStatus, RepeatDate
from takler.protocol.commands import (
    AbortCommand,
    Command,
    CompleteCommand,
    ForceCommand,
    InitCommand,
    ReplaceCommand,
    RequeueCommand,
)
from takler.serialization import export_definition
from takler.server.handlers import CommandHandlers
from takler.server.schedule_work import Reason, Requests, Rotation
from takler.server.scheduler import Scheduler


class Replay:
    def __init__(self, edges, reverse, capacity, fail):
        root = self.root = Bunch()
        a, b, old = [root.add_flow(name) for name in ("a", "b", "old")]
        old.add_task("old").suspend()
        old.suspend()
        self.pool = a.add_limit("shared", capacity)
        self.source = a.add_task("source")
        self.source.add_event("go")
        self.groups = [flow.add_container("group") for flow in (a, b)]
        self.nodes = [None] * len(edges)
        self.callbacks = []
        self.replies = []
        self.seen = {}
        self.replaced = 0
        order = list(range(len(edges)))
        for i in reversed(order) if reverse else order:
            # Put the first dependent in a different Flow from its writer.
            node = self.groups[(i + 1) % 2].add_task(f"n{i}")
            node.add_in_limit("shared", "/a")
            self.nodes[i] = node
        self.nodes[0].add_repeat(RepeatDate("DAY", 20260101, 20260102))
        for i, node in enumerate(self.nodes):
            expression = "/a/source:go == set"
            if edges[i] >= 0:
                expression += " and " + self.nodes[edges[i]].node_path + " == complete"
            node.add_trigger(expression)
            node.trigger_expression.parse_expression()
            node.trigger_expression.ast.set_parent_node(node, bunch=root)
            self.watch(node, i == fail)
        resolver = self.nodes[-1].resolve_dependencies

        def resolve():
            self.callbacks.append(("resolve", self.nodes[-1].node_path))
            return resolver()

        self.nodes[-1].resolve_dependencies = resolve
        for flow in root.flows.values():
            flow.begin()
        self.source.suspend()
        self.scheduler = Scheduler(root)
        self.scheduler.slice_nodes = 1
        self.handler = CommandHandlers(self.scheduler)
        self.tree = self.scheduler.core_backend.tree
        self.timing = self.tree.timing = ScheduleTiming()
        self.initial = self.scheduler.version_store.pin()

    def watch(self, node, reject):
        before, after = node.before_run, node.after_run

        def prepare():
            self.callbacks.append(("before", node.node_path, node.try_no))
            return before()

        def submit():
            self.callbacks.append(("do", node.node_path, node.try_no))
            if reject:
                node.abort("synthetic rejection")
                return False
            return True

        def finish():
            self.callbacks.append(("after", node.node_path, node.try_no))
            return after()

        node.before_run, node.do_run, node.after_run = prepare, submit, finish

    async def send(self, kind, command):
        reply = await self.handler.handle(kind, command)
        self.replies.append(
            (
                kind,
                reply.flag,
                tuple(
                    (r.target, r.flag, r.effect) for r in getattr(reply, "results", ())
                ),
            )
        )
        return reply

    async def apply(self, action):
        op, index = action
        node = self.nodes[index % len(self.nodes)]
        parent = self.groups[index % 2]
        if op in ("on", "off"):
            await self.send(
                Command.FORCE,
                ForceCommand(
                    paths=["/a/source:go"], state="set" if op == "on" else "clear"
                ),
            )
        elif op == "pause":
            parent.suspend()
        elif op == "resume":
            parent.resume()
        elif op == "reset":
            await self.send(
                Command.REQUEUE, RequeueCommand(node_paths=[node.node_path])
            )
        elif op in ("done", "abort", "stale"):
            if op != "stale" and not node.attempt_id:
                return
            args = dict(node_path=node.node_path, attempt_id=node.attempt_id or "stale")
            if op == "stale":
                args["attempt_id"] = "00000000-0000-4000-8000-000000000000"
            if op == "abort":
                await self.send(Command.ABORT, AbortCommand(**args, reason="injected"))
            else:
                if op == "done" and node.state.node_status is NodeStatus.submitted:
                    await self.send(Command.INIT, InitCommand(**args, task_id="local"))
                await self.send(Command.COMPLETE, CompleteCommand(**args))
        elif op == "replace":
            self.replaced += 1
            fresh = Flow("old")
            fresh.add_task(f"replacement{self.replaced}")
            data = json.dumps(export_definition(fresh).model_dump(mode="json")).encode()
            old = self.root.find_flow("old")
            result = await self.send(
                Command.REPLACE, ReplaceCommand(target_path="/old", flow_bytes=data)
            )
            assert result.flag == 0 and self.root.find_flow("old") is not old

    async def check(self, when, *, reference=False, omit_edge=False):
        scheduler = self.scheduler
        scheduler._event_driven = not reference
        if reference:
            # Single-visit slices make time budgeting deterministic. Resume
            # each iterator in definition order until all flows finish.
            queue = deque(
                scheduler._flow_work(name, flow, when)
                for name, flow in self.root.flows.items()
            )
            while queue:
                steps = queue.popleft()
                async with scheduler.query_state_lock:
                    scheduler._begin_write()
                    try:
                        scheduler.core_backend.budget = 1
                        if next(steps, None) is not None:
                            queue.append(steps)
                    finally:
                        scheduler._end_write()
            return
        requests = Requests(asyncio.Event())
        requests.request(Reason.STATE, "/a/source")
        work = Rotation()
        flows = self.root.flows
        if omit_edge:
            # Deliberately broken reverse index omits /b's dependency on /a.
            flows = {name: flow for name, flow in flows.items() if name != "b"}
        work.include_batch(flows, requests.take(), when)
        while work:
            assert await scheduler._next_slice(work)

    def snapshot(self):
        version = self.scheduler.version_store.pin()
        assert version.state_version == self.scheduler.query_changes.revision
        assert not self.tree.core.pending() and not self.timing.dropped
        assert self.initial.public_node("/a/source")["events"][0]["value"] is False
        assert self.pool.value == len(self.pool.node_paths) <= self.pool.limit
        projection = []
        for path in sorted(version.index):
            if path == "/":
                continue
            public = version.public_node(path)
            current = self.root.find_node(path)
            assert public["state"]["status"] == current.state.node_status.value
            attempt = public.get("attempt_id")
            attempt_no = None
            if attempt:
                assert attempt == current.attempt_id
                attempt_no = self.seen.setdefault(attempt, len(self.seen) + 1)
            projection.append(
                (
                    path,
                    public["state"],
                    public.get("try_no"),
                    attempt_no,
                    public.get("events"),
                    public.get("limits"),
                    public.get("repeat"),
                    public.get("aborted_reason"),
                )
            )
        return (
            [(r.node, r.value) for r in self.timing.samples if r.kind == "authorized"],
            self.callbacks,
            self.replies,
            version.state_version,
            projection,
            sorted(self.pool.node_paths),
            self.nodes[0].repeat.r.value,
        )

    def close(self):
        self.scheduler.query_service.close()


@st.composite
def graphs(draw):
    count = draw(st.integers(2, 5))
    return [draw(st.integers(-1, i - 1)) for i in range(count)]


operations = st.lists(
    st.tuples(
        st.sampled_from(
            [
                "on",
                "off",
                "pause",
                "resume",
                "done",
                "abort",
                "reset",
                "stale",
                "replace",
                "tick",
            ]
        ),
        st.integers(0, 4),
    ),
    min_size=1,
    max_size=12,
)


@settings(max_examples=100, deadline=None, derandomize=True)
@example(
    [-1, 0, -1],
    True,
    1,
    2,
    [
        ("done", 0),
        ("done", 0),
        ("pause", 0),
        ("reset", 2),
        ("replace", 0),
        ("resume", 0),
        ("stale", 0),
        ("off", 0),
    ],
)
@given(graphs(), st.booleans(), st.integers(1, 3), st.integers(-1, 4), operations)
def test_same_inputs_match_a_separately_driven_full_pass(
    edges, reverse, capacity, fail, ops
):
    async def scenario():
        left, right = [Replay(edges, reverse, capacity, fail) for _ in range(2)]
        wall = datetime.now().replace(microsecond=0) + timedelta(minutes=1)
        try:
            for i, action in enumerate([("on", 0), *ops]):
                when = wall + timedelta(minutes=i) if action[0] == "tick" else None
                await left.apply(action)
                await right.apply(action)
                await left.check(when)
                await right.check(when, reference=True)
                assert left.snapshot() == right.snapshot(), (i, action)
        finally:
            left.close()
            right.close()

    asyncio.run(scenario())


def test_an_omitted_cross_flow_edge_is_detected_by_the_full_pass():
    async def scenario():
        left, right = [Replay([-1, 0], False, 1, -1) for _ in range(2)]
        try:
            for tree in (left, right):
                await tree.apply(("on", 0))
            await left.check(None, omit_edge=True)
            await right.check(None, reference=True)
            assert not left.snapshot()[0] and len(right.snapshot()[0]) == 1
        finally:
            left.close()
            right.close()

    asyncio.run(scenario())


@pytest.mark.parametrize("drop", [False, True])
def test_independent_deadline_detects_a_lost_notification(drop):
    async def scenario():
        replay = Replay([-1, 0], False, 1, -1)
        scheduler = replay.scheduler
        scheduler._event_driven = True
        scheduler.interval_main_loop = 60
        idle = asyncio.Event()
        wait = scheduler._stop_event.wait

        async def waiting():
            idle.set()
            return await wait()

        scheduler._stop_event.wait = waiting
        runner = asyncio.create_task(scheduler.run())
        try:
            await asyncio.wait_for(idle.wait(), 2)
            original = replay.tree.on_schedule
            dropped = []

            def lose_one(path, changes):
                dropped.append(path)
                replay.tree.on_schedule = original

            if drop:
                replay.tree.on_schedule = lose_one
            start = asyncio.get_running_loop().time()
            replay.source.set_event("go", True)

            # Neither endpoint receives an explicit scan. A missing signal can
            # have identical state in two replays and still miss its deadline.
            async def deadline():
                async with asyncio.timeout(0.35 if drop else 1.0):
                    while not replay.nodes[0].try_no:
                        await asyncio.sleep(0.003)

            if drop:
                with pytest.raises(TimeoutError):
                    await deadline()
                assert dropped == ["/a/source"]
                assert replay.source.find_event("go").value
                assert not replay.timing.counts["authorized"]
            else:
                await deadline()
                assert asyncio.get_running_loop().time() - start <= 1
                assert replay.timing.counts["authorized"] == 1
        finally:
            await scheduler.stop()
            await runner
            replay.close()

    asyncio.run(scenario())
