"""Measure a single control on independent fixed-path and wide trees.

Run in a fresh Linux process. The call census is separate from all timings.
No scheduler methods are replaced by the observer.
"""

import argparse
import asyncio
from collections import Counter
from contextlib import contextmanager
import json
import resource
import sys
import time

from takler._native.tree import LiveTree
from takler.core import Bunch
from takler.logging import configure
from takler.logging.backends import get_backend
from takler.protocol.commands import Command, ForceCommand, RequeueCommand
from takler.serialization.version import VersionStore
from takler.server import batch
from takler.server.handlers import CommandHandlers
from takler.server.query_changes import QueryChanges
from takler.server.scheduler import Scheduler


def now():
    return time.clock_gettime_ns(time.CLOCK_MONOTONIC_RAW)


def fixture(leaves, layout):
    if leaves < 2:
        raise ValueError("need a target and at least one background task")
    root = Bunch()
    flow = root.add_flow("f")
    if layout != "last":
        focus = flow.add_container("focus")
    parent = flow.add_container("background") if layout == "fixed" else flow
    for i in range(leaves - 1):
        if i % 100 == 0:
            group = parent.add_container(f"g{i // 100}")
        group.add_task(f"t{i}")
    if layout == "last":
        focus = flow.add_container("focus")
    task = focus.add_task("task")
    task.add_event("ready")
    task.add_parameter("marker", "0")
    flow.begin()
    return Scheduler(root), task, group


@contextmanager
def census():
    calls = Counter()
    captures = []
    watched = {
        batch._snapshot.__code__: "snapshots",
        LiveTree.install.__code__: "installs",
        LiveTree.publish.__code__: "publishes",
        QueryChanges.mark.__code__: "marks",
        VersionStore.rebuild.__code__: "rebuilds",
        VersionStore._capture.__code__: "captures",
    }

    def profile(frame, event, arg):
        if event == "call" and (name := watched.get(frame.f_code)):
            calls[name] += 1
            if name == "captures" and len(captures) < 10:
                captures.append(frame.f_locals["path"])

    previous = sys.getprofile()
    try:
        sys.setprofile(profile)
        yield calls, captures
    finally:
        sys.setprofile(previous)


async def measure(scheduler, task, other, repeats, fallback):
    tree = scheduler.core_backend.tree
    handler = CommandHandlers(scheduler)
    path = task.node_path
    force = ForceCommand(paths=[path + ":ready"], state="set")
    requeue = RequeueCommand(node_paths=[path])
    if fallback:
        guard = scheduler._require_begun

        def custom_guard(node):
            guard(node)
            if other.state.suspended:
                other.resume()
            else:
                other.suspend()

        scheduler._require_begun = custom_guard

    async def write(value):
        async with scheduler.query_state_lock:
            scheduler.query_changes.begin()
            try:
                task.find_user_parameter("marker").value = value
            finally:
                scheduler.query_changes.end()
                scheduler.version_store.flush()

    async def invoke(name):
        if name.startswith("write"):
            return await write("1")
        if name.startswith("force"):
            return await handler.handle(Command.FORCE, force)
        return await handler.handle(Command.REQUEUE, requeue)

    def check_result(name, reply):
        version = scheduler.version_store.pin()
        assert version.state_version == scheduler.query_changes.revision
        if name.startswith("write"):
            params = version.public_node(path)["user_parameters"]
            assert {p["name"]: p["value"] for p in params}["marker"] == "1"
            return None
        expected = "none" if name.endswith("_same") and not fallback else "applied"
        assert reply.flag == 0 and reply.results[0].effect == expected
        assert task.find_event("ready").value == name.startswith("force")
        return reply.results[0].effect

    scheduler.version_store.pin()
    counts = {}
    samples = []
    names = ("force", "force_same", "requeue", "requeue_same", "write", "write_same")
    for trial in range(-1, repeats + 1):
        await write("0")
        for name in names:
            before = tree.core.counts()[0]
            if trial == -1:
                old = scheduler.version_store.pin()
                with census() as (calls, captures):
                    reply = await invoke(name)
                binding_calls = tree.core.counts()[0] - before
                current = scheduler.version_store.pin()
                changes = scheduler.query_changes.since(old.state_version)
                counts[name] = dict(
                    snapshots=calls["snapshots"],
                    installs=calls["installs"],
                    publishes=calls["publishes"],
                    marks=calls["marks"],
                    rebuilds=calls["rebuilds"],
                    captures=calls["captures"],
                    paths=captures,
                    binding_calls=binding_calls,
                    revisions=current.state_version - old.state_version,
                    changes=[
                        change.path for group in changes for change in group.changes
                    ],
                    index_reused=current.index is old.index,
                    shards=len(old.nodes),
                    copied_shards=sum(
                        a is not b
                        for a, b in zip(old.nodes, current.nodes, strict=True)
                    ),
                )
                del old, current
            else:
                loop = asyncio.get_running_loop()
                ready = loop.create_future()
                loop.call_soon(lambda: ready.set_result(now()))
                started = now()
                reply = await invoke(name)
                finished = now()
                sample_calls = tree.core.counts()[0] - before
                resumed = await ready
                samples.append(
                    dict(
                        name=name,
                        round=trial,
                        elapsed_ms=(finished - started) / 1e6,
                        ready_ms=(resumed - started) / 1e6,
                        binding_calls=sample_calls,
                    )
                )
            effect = check_result(name, reply)
            if trial == -1:
                counts[name]["effect"] = effect
    return counts, samples


async def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--leaves", type=int, default=1000)
    parser.add_argument("--level", choices=("INFO", "WARNING"), default="INFO")
    parser.add_argument("--layout", choices=("fixed", "first", "last"), default="fixed")
    parser.add_argument("--repeats", type=int, default=5)
    parser.add_argument("--fallback", action="store_true")
    args = parser.parse_args()
    if not __debug__ or args.repeats < 1:
        parser.error("enable assertions and request at least one repetition")
    configure(level=args.level)
    scheduler, task, other = fixture(args.leaves, args.layout)
    try:
        counts, samples = await measure(
            scheduler, task, other, args.repeats, args.fallback
        )
        print(
            json.dumps(
                dict(
                    **vars(args),
                    backend=type(get_backend()).__name__,
                    clock="CLOCK_MONOTONIC_RAW",
                    siblings=len(task.parent.parent.children),
                    counts=counts,
                    samples=samples,
                    peak_rss_kib=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss,
                )
            )
        )
    finally:
        scheduler.query_service.close()


if __name__ == "__main__":
    asyncio.run(main())
