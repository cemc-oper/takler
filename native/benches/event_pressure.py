"""Time the PERF-04 event batch through the normal in-process command handler."""

import argparse
import asyncio
import json
from pathlib import Path
import sys
from time import perf_counter_ns as now
from unittest.mock import patch

from takler.logging import configure
from takler.protocol.commands import Command, ForceCommand
from takler.server import batch
from takler.server.handlers import CommandHandlers
from takler.server.scheduler import Scheduler


async def measure(state):
    # Use the original structural workload and postconditions unchanged.
    scripts = Path(__file__).resolve().parents[2] / "scripts"
    with patch.object(sys, "path", [str(scripts), *sys.path]):
        from r3_14_perf04_fixture import make_fixture
        from r3_14_perf04_verify import verify_structure

        bunch, *_ = make_fixture(10_000, True)
        nodes = bunch.find_flow("flow008").children[:100]
        if state == "clear":
            for task in nodes:
                task.set_event("batch_event", True)
        scheduler = Scheduler(bunch)
        try:
            handler = CommandHandlers(scheduler)
            targets = [task.node_path + ":batch_event" for task in nodes]
            request = ForceCommand(paths=targets, state=state, recursive=False)
            before = scheduler.version_store.pin()
            snapshots = 0
            snapshot = batch._snapshot

            def count(owner):
                nonlocal snapshots
                snapshots += 1
                return snapshot(owner)

            with patch.object(batch, "_snapshot", count):
                start = now()
                reply = await handler.handle(Command.FORCE, request)
                elapsed = now() - start
            assert [r.target for r in reply.results] == targets
            result = verify_structure(scheduler, "force", reply, before, 10_011)
            after = scheduler.version_store.pin()
            for task in nodes:
                for version, value in (
                    (before, state == "clear"),
                    (after, state == "set"),
                ):
                    events = version.public_node(task.node_path)["events"]
                    assert {e["name"]: e["value"] for e in events}[
                        "batch_event"
                    ] is value
            return dict(
                state=state,
                targets=len(targets),
                handler_ms=elapsed / 1_000_000,
                snapshots=snapshots,
                versions=[before.state_version, result["state_version"]],
            )
        finally:
            scheduler.query_service.close()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("state", choices=("set", "clear"))
    args = parser.parse_args()
    if not __debug__:
        parser.error("enable assertions for measurements")
    configure(level="WARNING")
    print(json.dumps(asyncio.run(measure(args.state))))
