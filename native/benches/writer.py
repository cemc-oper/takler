"""Replay CAP-004 or halted CAP-001 setup, without running any user jobs.

Run in a fresh CPython 3.12+ process. Record aggregate timings only. The
private input directory must contain the original monitor.json and
backdropNNN.json definitions, or CAP-001 input-SIZE-treeNNN.json files
for --halted. No checkpoint or service is started.
"""

import argparse
import asyncio
from collections import defaultdict
import gc
import json
from pathlib import Path
import runpy
import sys
from time import monotonic_ns

from takler._native.builder import Layout
from takler._native.tree import LiveTree, Reference
from takler.core import Bunch
from takler.logging import configure
from takler.protocol.commands import (
    BeginCommand,
    Command,
    LoadCommand,
    ReplaceCommand,
    ResumeCommand,
    ServerHaltCommand,
    SuspendCommand,
)
from takler.serialization import builder
from takler.serialization.version import VersionStore
from takler.server import batch
from takler.server.handlers import CommandHandlers
from takler.server.scheduler import Scheduler


class Timings:
    """Time nested stages without replacing methods used for effect checks."""

    def __init__(self):
        self.elapsed = defaultdict(list)
        self.started = {}
        self.timer = None

    def start(self, code, *_):
        self.started[code] = monotonic_ns()

    def stop(self, code, *_):
        self.elapsed[code.co_qualname].append(monotonic_ns() - self.started.pop(code))

    def collect(self, phase, info):
        if phase == "start":
            self.gc_start = monotonic_ns()
        else:
            self.elapsed[f"gc{info['generation']}"].append(
                monotonic_ns() - self.gc_start
            )

    def tick(self, target):
        now = monotonic_ns()
        delay = max(0, now - target)
        period = 10_000_000
        self.elapsed["lag"].append(delay)
        target += (delay // period + 1) * period
        self.timer = asyncio.get_running_loop().call_later(
            (target - now) / 1e9, self.tick, target
        )

    def __enter__(self):
        mon = sys.monitoring
        tool = mon.PROFILER_ID
        mon.use_tool_id(tool, "writer stages")
        mon.register_callback(tool, mon.events.PY_START, self.start)
        mon.register_callback(tool, mon.events.PY_RETURN, self.stop)
        for func in (
            builder._construct_document,
            builder.bind_expressions,
            builder.validate_references,
            Layout.encode,
            LiveTree.prepare,
            LiveTree.activate,
            LiveTree.publish,
            Reference.command,
            VersionStore._make_version,
            VersionStore._incremental,
            VersionStore.rebuild,
            VersionStore.flush,
            VersionStore.prepare_bulk,
            batch._snapshot,
        ):
            mon.set_local_events(
                tool, func.__code__, mon.events.PY_START | mon.events.PY_RETURN
            )
        gc.callbacks.append(self.collect)
        self.tick(monotonic_ns())
        return self

    def __exit__(self, *_):
        self.timer.cancel()
        gc.callbacks.remove(self.collect)
        sys.monitoring.free_tool_id(sys.monitoring.PROFILER_ID)

    def report(self):
        return {
            key: {
                "n": len(values),
                "total_ms": round(sum(values) / 1e6, 3),
                "max_ms": round(max(values) / 1e6, 3),
            }
            for key, values in sorted(self.elapsed.items())
        }


def actions(files, halted):
    if halted:
        yield "halt", Command.SERVER_HALT, ServerHaltCommand()
        loaded = set()
        for path in files:
            name = path.stem.rsplit("-", 1)[-1]
            data = path.read_bytes()
            if name in loaded:
                yield (
                    "replace-" + path.stem,
                    Command.REPLACE,
                    ReplaceCommand(target_path="/" + name, flow_bytes=data),
                )
            else:
                yield path.stem, Command.LOAD, LoadCommand(flow_bytes=data)
                yield "begin-" + path.stem, Command.BEGIN, BeginCommand(flow_name=name)
                loaded.add(name)
        return
    for path in files:
        yield path.stem, Command.LOAD, LoadCommand(flow_bytes=path.read_bytes())
    yield "begin", Command.BEGIN, BeginCommand()
    paths = ["/monitor/marker"]
    yield "suspend", Command.SUSPEND, SuspendCommand(node_paths=paths)
    yield "resume", Command.RESUME, ResumeCommand(node_paths=paths)


async def measure(files, halted=False):
    scheduler = Scheduler(Bunch())
    handlers = CommandHandlers(scheduler)
    tree = scheduler.core_backend.tree

    async def action(name, operation, request):
        with Timings() as timings:
            start = monotonic_ns()
            result = await handlers.handle(operation, request)
            duration = monotonic_ns() - start
            # Include the wakeup missed by a synchronous operation.
            await asyncio.sleep(0.025)
        assert not result.flag, result.message
        version = scheduler.version_store.pin()
        assert version.state_version == scheduler.query_changes.revision
        assert len(version.index) == len(tree.nodes) + 1
        print(
            json.dumps(
                dict(
                    action=name,
                    nodes=len(version.index),
                    wall_ms=round(duration / 1e6, 3),
                    timings=timings.report(),
                )
            ),
            flush=True,
        )

    try:
        for command in actions(files, halted):
            await action(*command)
    finally:
        scheduler.query_service.close()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("run", type=Path)
    parser.add_argument("--flows", type=int)
    parser.add_argument("--observed", action="store_true")
    parser.add_argument("--halted", action="store_true")
    args = parser.parse_args()
    configure(level="WARNING")
    if args.observed:
        runpy.run_path(str(Path(__file__).with_name("observe.py")))["install"]()
    if args.halted:
        paths = sorted(
            args.run.glob("input-*-tree[0-9][0-9][0-9].json"),
            key=lambda p: (int(p.stem.split("-")[1]), p.name),
        )
        if not paths:
            parser.error("missing halted setup definitions")
    else:
        paths = [
            args.run / "monitor.json",
            *sorted(args.run.glob("backdrop[0-9][0-9][0-9].json")),
        ]
    asyncio.run(measure(paths[: args.flows], args.halted))
