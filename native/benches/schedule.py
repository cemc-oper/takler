"""Make one shared DefinitionDocument and run a fresh, in-process scheduling trial."""

import argparse
from contextlib import ExitStack
from datetime import datetime
from importlib.util import find_spec
import json
import os
import sys
import threading
from pathlib import Path
from time import perf_counter_ns as now
from unittest.mock import patch

from takler.core import NodeStatus, Task
from takler.logging import configure
from takler.serialization import builder
from takler.server.scheduler import Scheduler


def fixture(size):
    source = dict(
        type_id="takler.task",
        name="source",
        meters=[dict(name="step", min_value=0, max_value=size)],
    )
    children = [source]
    for start in range(0, size, 1000):
        tasks = [
            dict(
                name=f"t{i}",
                type_id="takler.task",
                trigger=f"/f/source:step >= {i}",
                in_limits=[dict(limit_name="work")],
            )
            for i in range(start + 1, min(start + 1000, size) + 1)
        ]
        children.append(
            dict(name=f"g{start // 1000}", type_id="takler.container", children=tasks)
        )
    flow = dict(
        name="f",
        type_id="takler.flow",
        limits=[dict(name="work", limit=1000)],
        children=children,
    )
    root = dict(name="", type_id="takler.bunch", flows=[flow])
    return json.dumps(
        dict(kind="takler.definition", schema_version=1, root=root),
        separators=(",", ":"),
    )


def trial(data, releases, *, profile=(), local=False):
    configure(level="WARNING")
    stats = dict(bytes=len(data), local=local, hook_ns=0)
    bind = builder.bind_expressions

    def binding(*args):
        t = now()
        bind(*args)
        stats["binding_ns"] = now() - t

    if local or profile:
        if __package__:
            from .binding import Probe, local_builder
        else:
            from binding import Probe, local_builder

    with patch.object(builder, "bind_expressions", binding):
        t = now()
        root = local_builder(data) if local else builder.build_definition(data)
        stats["tree_and_binding_ns"] = now() - t

    flow = root.flows["f"]
    source = flow.children[0]
    waiters = [task for group in flow.children[1:] for task in group.children]
    trials = [(r, False) for r in releases] + [(r, True) for r in profile]
    assert max(r for r, _ in trials) <= len(waiters)
    with ExitStack() as stack:
        if find_spec("takler._native") is not None:
            from takler._native.tree import LiveTree

            install = LiveTree.install

            def register(tree, flows):
                start = now()
                install(tree, flows)
                stats["registration_ns"] = now() - start
                stats["components"] = len(tree.components)
                stats["registration_bytes"] = tree.core.counts()[1]

            stack.enter_context(patch.object(LiveTree, "install", register))
        t = now()
        flow.begin()
        stats["begin_ns"] = now() - t
        scheduler = Scheduler(root)
    backend = getattr(scheduler, "core_backend", None)
    stats["backend"] = getattr(backend, "name", "baseline")
    stats["setup_ns"] = now() - t
    tree = getattr(backend, "tree", None)
    if tree is not None:
        from takler._native.service import NATIVE_VISITS_PER_SLICE

        # Serial equivalent of a fresh, locked service slice. No other
        # writers and no event-loop sleeps enter this diagnostic.
        backend.budget = stats["budget"] = NATIVE_VISITS_PER_SLICE
    elif profile or backend is not None:
        raise RuntimeError("profiling requires the live Rust owner")

    def scan():
        for _ in scheduler._flow_work("f", flow, datetime.now()):
            pass

    changes = scheduler.query_changes
    t = now()
    changes.begin()
    scan()
    source.init("producer")
    changes.end()
    before = scheduler.version_store.pin()
    stats["warm_ns"] = now() - t
    assert (
        source.try_no == 1
        and source.attempt_id
        and all(not task.try_no for task in waiters)
    )
    # Isolate each release count without re-parsing the identical definition.
    # Never fork the real server or a host with running Python threads.
    if len(trials) > 1:
        if threading.active_count() != 1 or len(os.listdir("/proc/self/task")) != 1:
            raise RuntimeError("multiple trials require a single-threaded Linux host")
        for release, measured in trials:
            sys.stdout.flush()
            pid = os.fork()
            if pid == 0:
                break
            if os.waitpid(pid, 0)[1] != 0:
                raise RuntimeError(f"release trial {release} failed")
        else:
            return
    else:
        release, measured = trials[0]
    stats.update(released=release, profile=measured)
    expected = [task.node_path for task in waiters[:release]]
    # Touch the inherited state before timing a scan in each child.
    changes.begin()
    scan()
    changes.end()
    before = scheduler.version_store.pin()
    assert all(not task.try_no for task in waiters)
    called = []
    original = Task.do_run

    def hook(task):
        start = now()
        called.append(task.node_path)
        result = original(task)
        stats["hook_ns"] += now() - start
        return result

    changes.begin()
    t = now()
    if release:
        source.set_meter("step", release)
    stats["report_ns"] = now() - t
    with patch.object(Task, "do_run", hook), ExitStack() as stack:
        if tree is not None:
            core = tree.core
            initial = core.counts()
            if measured:
                probe = Probe(core, timing=True)
                stack.enter_context(patch.object(tree, "core", probe))
        t = now()
        scan()
        stats["scan_ns"] = now() - t
    if tree is not None:
        final = core.counts()
    t = now()
    changes.end()
    scheduler.version_store.flush()
    after = scheduler.version_store.pin()
    stats["publish_ns"] = now() - t
    if tree is not None:
        assert before.native is not None and after.native is not None
        assert not core.pending()
        stats["traffic"] = [
            end - start for start, end in zip(initial, final, strict=True)
        ]
        if measured:
            stats.update(methods=probe.calls, ffi_ns=probe.durations)
            assert probe.calls["walk"] == 1 and probe.calls["prepare"] == release
    assert called == expected and source.state.node_status is NodeStatus.active
    assert source.try_no == 1
    limit = flow.find_limit("work")
    assert limit.value == release and limit.node_paths == set(expected)
    attempts = {task.attempt_id for task in waiters[:release]}
    assert (
        len(attempts) == release
        and None not in attempts
        and source.attempt_id not in attempts
    )
    assert all(
        task.state.node_status is NodeStatus.submitted and task.try_no == 1
        for task in waiters[:release]
    )
    assert all(
        task.state.node_status is NodeStatus.queued and task.try_no == 0
        for task in waiters[release:]
    )
    if release:
        assert before.state_version < after.state_version
        for path in expected:
            assert before.node(path).public != after.node(path).public
    else:
        # Updating the flow calendar can independently advance the revision.
        assert all(
            before.node(task.node_path).public == after.node(task.node_path).public
            for task in waiters
        )
    print(json.dumps(stats), flush=True)


if __name__ == "__main__":
    if not __debug__:
        raise RuntimeError("benchmark requires assertions")
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("definition", type=Path)
    action = parser.add_mutually_exclusive_group(required=True)
    action.add_argument("--make", type=int, metavar="WAITERS")
    action.add_argument("--release", nargs="+", type=int, choices=[0, 10, 1000])
    parser.add_argument(
        "--profile",
        nargs="+",
        type=int,
        choices=[0, 10, 1000],
        default=(),
        help="Append additional trials with individual Rust method timers",
    )
    parser.add_argument(
        "--local", action="store_true", help="Use the Python builder API"
    )
    args = parser.parse_args()
    if args.make is not None:
        with args.definition.open("x") as out:
            out.write(fixture(args.make))
    else:
        trial(
            args.definition.read_bytes(),
            args.release,
            profile=args.profile,
            local=args.local,
        )
