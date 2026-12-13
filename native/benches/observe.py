"""Test-only hooks for one isolated capacity server. Import with runpy in its launcher."""

import asyncio
import os
from pathlib import Path
from time import monotonic_ns
import weakref

from takler.server.scheduler import Scheduler


PERIOD_NS = 10_000_000


def install():
    run = Scheduler.run

    async def measured(scheduler):
        loop = asyncio.get_running_loop()
        home = Path(scheduler.checkpoint_manager.checkpoint_file).parent
        name = f"observed-{os.getpid()}"
        live = weakref.WeakValueDictionary()
        sampled = 0
        last = None
        timer = None
        service = scheduler.query_service
        full = service.full_snapshots
        with (
            (home / f"{name}.lag").open("x") as lag,
            (home / f"{name}.roots").open("x") as roots,
        ):

            def tick(target):
                nonlocal timer, last, sampled
                t = monotonic_ns()
                delay = max(0, t - target)
                # Skip deadlines missed during a stall. Never backfill zeroes.
                next_target = target + (delay // PERIOD_NS + 1) * PERIOD_NS
                lag.write(f"{target} {t}\n")
                if last is None or t - last >= 1_000_000_000:
                    version = scheduler.version_store.current
                    if version is not None and id(version) not in live:
                        sampled += 1
                        live[id(version)] = version
                    current = int(version is not None)
                    roots.write(
                        f"{t} {sampled} {len(live) - current} {len(service._snapshots)} "
                        f"{len(service._captures)} {len(service._query_leases)} "
                        f"{len(full._leases)} {full._waiting} {service._reserved}\n"
                    )
                    roots.flush()
                    last = t
                timer = loop.call_later(
                    max(0, (next_target - monotonic_ns()) / 1e9), tick, next_target
                )

            tick(monotonic_ns())
            try:
                await run(scheduler)
            finally:
                timer.cancel()

    Scheduler.run = measured
