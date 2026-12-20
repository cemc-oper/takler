"""Print the installed checkpoint implementation on a synthetic, private tree."""

import argparse
import asyncio
from hashlib import sha256
from importlib.metadata import version
import json
import os
from pathlib import Path
from runpy import run_path
import sys
from tempfile import TemporaryDirectory
from types import SimpleNamespace

import takler
from takler.logging import configure
from takler.serialization.registry import using_registry
from takler.server.checkpoint import CheckpointManager, CheckpointTrace
from takler.server.scheduler import Scheduler
from takler_core_native import SERVICE_API, takler_core_native

corpus = SimpleNamespace(
    **run_path(str(Path(__file__).with_name("checkpoint_corpus.py")))
)


async def inspect(directory, kind, policy):
    registry, station, _ = corpus.registry_for(kind)
    with using_registry(registry):
        root = corpus.source(kind, 8, station)
        scheduler = Scheduler(root)
        options = {"validation": policy} if policy else {}
        trace = CheckpointTrace("validation")
        manager = CheckpointManager(root, directory / kind, trace=trace, **options)
        manager.query_scheduler = scheduler
        try:
            assert await manager.write_checkpoint_async()
            assert await manager.stop()
            assert manager._background_pool is None
            events = trace.snapshot()
            assert not events["dropped"]
            first, second = [e for e in events["events"] if e["stage"] == "validated"]
            assert [first["sequence"], second["sequence"]] == [1, 2]
            assert first["validation"] == second["validation"]
            assert second["pid"] == os.getpid()
            assert first["validated_rows"] + first["reused_rows"] == 12
            assert (first["pid"] != os.getpid()) == (kind == "T1")
            assert first["validation"] == (
                manager.validation if kind == "T1" else "python"
            )
            return dict(
                kind=kind,
                requested=policy or "default",
                validation=first["validation"],
                validated=first["validated_rows"],
                reused=first["reused_rows"],
                worker="process" if first["pid"] != os.getpid() else "thread",
                shutdown=second["validation"],
            )
        finally:
            scheduler.query_service.close()


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--validation", choices=("python", "reuse"))
    args = p.parse_args()
    if not __debug__:
        p.error("assertions must be enabled")
    os.umask(0o077)
    configure(level="CRITICAL")
    native = Path(takler_core_native.__file__).resolve()
    with TemporaryDirectory() as path:
        rows = [
            asyncio.run(inspect(Path(path), kind, args.validation))
            for kind in corpus.KINDS
        ]
    print(
        json.dumps(
            dict(
                python=sys.version.split()[0],
                service=str(Path(takler.__file__).resolve()),
                native=str(native),
                binary=sha256(native.read_bytes()).hexdigest(),
                api=SERVICE_API,
                packages={
                    k: version(k)
                    for k in (
                        "takler",
                        "takler-core-native",
                        "pydantic",
                        "pydantic-core",
                    )
                },
                paths=rows,
            ),
            indent=2,
        )
    )


if __name__ == "__main__":
    main()
