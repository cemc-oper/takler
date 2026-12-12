"""Make one shared DefinitionDocument and run a fresh, in-process scheduling trial."""

import argparse
from datetime import datetime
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


def trial(data, releases):
    configure(level="WARNING")
    stats = dict(bytes=len(data), ffi_ns=0, ffi_rows=0, calls=0, hook_ns=0)
    bind = builder.bind_expressions

    def binding(*args):
        t = now()
        bind(*args)
        stats["binding_ns"] = now() - t

    with patch.object(builder, "bind_expressions", binding):
        t = now()
        root = builder.build_definition(data)
        stats["tree_and_binding_ns"] = now() - t

    flow = root.flows["f"]
    source = flow.children[0]
    waiters = [task for group in flow.children[1:] for task in group.children]
    assert max(releases) <= len(waiters)
    t = now()
    flow.begin()
    scheduler = Scheduler(root)
    backend = getattr(scheduler, "core_backend", None)
    stats["backend"] = getattr(backend, "name", "baseline")
    stats["setup_ns"] = now() - t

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
    if len(releases) > 1:
        if threading.active_count() != 1 or len(os.listdir("/proc/self/task")) != 1:
            raise RuntimeError("multiple trials require a single-threaded Linux host")
        for release in releases:
            sys.stdout.flush()
            pid = os.fork()
            if pid == 0:
                break
            if os.waitpid(pid, 0)[1] != 0:
                raise RuntimeError(f"release trial {release} failed")
        else:
            return
    else:
        release = releases[0]
    stats["released"] = release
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

    if getattr(backend, "native", None) is not None:
        select = backend.native.select

        def measured(rows):
            start = now()
            result = select(rows)
            stats["ffi_ns"] += now() - start
            stats["ffi_rows"] += len(rows)
            stats["calls"] += 1
            return result

        backend.native.select = measured

    changes.begin()
    t = now()
    if release:
        source.set_meter("step", release)
    stats["report_ns"] = now() - t
    with patch.object(Task, "do_run", hook):
        t = now()
        scan()
        stats["scan_ns"] = now() - t
    t = now()
    changes.end()
    scheduler.version_store.flush()
    after = scheduler.version_store.pin()
    stats["publish_ns"] = now() - t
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
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("definition", type=Path)
    action = parser.add_mutually_exclusive_group(required=True)
    action.add_argument("--make", type=int, metavar="WAITERS")
    action.add_argument("--release", nargs="+", type=int, choices=[0, 10, 1000])
    args = parser.parse_args()
    if args.make is not None:
        with args.definition.open("x") as out:
            out.write(fixture(args.make))
    else:
        trial(args.definition.read_bytes(), args.release)
