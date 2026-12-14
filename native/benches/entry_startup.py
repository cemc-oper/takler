"""Compare installed entry points in fresh interpreters on one monotonic clock."""

import asyncio
import json
import os
from pathlib import Path
import socket
import subprocess
import sys
import tempfile
from time import monotonic_ns


async def sample(folder, mode, origin):
    from takler import __version__
    from takler.client.service_client import TaklerServiceClient
    from takler.core import Flow
    from takler.serialization import export_definition
    from takler.server import TaklerServer, start_server

    def elapsed():
        return (monotonic_ns() - origin) / 1e6

    times = dict(imported=elapsed())
    host = "127.0.0.1"
    with socket.socket() as sock:
        sock.bind((host, 0))
        port = sock.getsockname()[1]
    path = folder / "boot.check"
    server = TaklerServer(host=host, port=port, checkpoint_file=path)
    times["constructed"] = elapsed()
    owner = server.scheduler.core_backend
    assert owner.name == os.environ.get("TAKLER_CORE_BACKEND", "python")
    if owner.name == "rust":
        assert owner.state_owner == "takler_core_native.LiveCore"

    def make_flow():
        flow = Flow("example")
        flow.add_event("ready")
        flow.add_task("wait").add_trigger("/example:ready == set")
        return flow

    if mode == "local":
        flow = make_flow()
        server.bunch.add_flow(flow)
        flow.begin()
    running = await start_server(server)
    times["listening"] = elapsed()
    client = TaklerServiceClient(
        host=host, port=port, retry_window=0, single_timeout=15
    )
    try:
        await asyncio.to_thread(client.start)
        snapshot = client.query_client.read_snapshot
        view = await asyncio.to_thread(snapshot)
        times["first"] = elapsed()
        if mode == "empty":
            assert view.ordered_paths == ("/",)
            flow = make_flow()
            document = folder / "flow.json"
            document.write_text(export_definition(flow).model_dump_json())
            load = await asyncio.to_thread(client.run_command_load, str(document))
            assert load.flag == 0
            begin = await asyncio.to_thread(client.run_command_begin, flow.name)
            assert begin.flag == 0
            view = await asyncio.to_thread(snapshot)
        times["defined"] = elapsed()
        assert view.ordered_paths == ("/", "/example", "/example/wait")
        assert view.get("/example/wait").status == "queued"
        assert (server.bunch.find_flow(flow.name) is flow) == (mode == "local")
    finally:
        await asyncio.to_thread(client.close_channel)
        await server.stop()
        await running
    assert server.shutdown_checkpoint_ok and path.stat().st_size > 0
    return dict(version=__version__, owner=owner.name, mode=mode, **times)


def compare(previous, current):
    cases = [
        (python, mode, owner)
        for python in (previous, current)
        for mode in ("local", "empty")
        for owner in ("python", "rust")
    ]
    for offset in range(len(cases)):
        for python, mode, owner in cases[offset:] + cases[:offset]:
            env = os.environ.copy()
            env.pop("TAKLER_CORE_BACKEND", None)
            if owner == "rust":
                env["TAKLER_CORE_BACKEND"] = owner
            subprocess.run(
                [python, "-IB", __file__, "--sample", mode, str(monotonic_ns())],
                env=env,
                check=True,
                timeout=60,
            )


if __name__ == "__main__":
    if not __debug__:
        raise RuntimeError("enable assertions")
    os.umask(0o077)
    if (
        len(sys.argv) == 4
        and sys.argv[1] == "--sample"
        and sys.argv[2] in ("local", "empty")
    ):
        with tempfile.TemporaryDirectory() as folder:
            result = asyncio.run(sample(Path(folder), sys.argv[2], int(sys.argv[3])))
            print("ENTRY", json.dumps(result), flush=True)
    elif len(sys.argv) == 3:
        compare(*sys.argv[1:])
    else:
        sys.exit("usage: entry_startup.py PREVIOUS_PYTHON CURRENT_PYTHON")
