"""Measure four-way contention with the installed CLI and the suite tracer.

The parent owns a real in-process Python server and runs no external task
body. This isolates the child commands from the 100k service workload.
"""

import argparse
import asyncio
from hashlib import sha256
import json
import os
from pathlib import Path
import socket
import sys
from tempfile import TemporaryDirectory

from takler.core import Flow, NodeStatus
from takler.server import TaklerServer, start_server

from .mixed_receipts import TRACER_SHA256, verify_calls
from .review import stats


def summarize(rows, workers):
    """Require one successful RPC per invocation before timing the batch."""
    assert len(workers) == 4
    expected = [
        ("init", None),
        *(("meter", n) for n in range(1, 8)),
        ("complete", None),
    ]
    verify_calls(rows, workers, expected)
    stages = []
    for row in rows:
        rpc = row["rpcs"][0]
        start, end = row["start_ns"], row["end_ns"]
        before, after = rpc["start_ns"], rpc["end_ns"]
        stages.append((end - start, before - start, after - before, end - after))
    results = {
        label: stats([row[i] / 1e6 for row in stages])
        for i, label in enumerate(("cli", "before", "rpc", "after"))
    }
    results["init"] = stats(
        [
            times[0] / 1e6
            for row, times in zip(rows, stages, strict=True)
            if row["command"] == "init"
        ]
    )
    return results


async def batch(directory, tracer):
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        port = sock.getsockname()[1]
    config = directory / "connect.yaml"
    config.write_text(
        json.dumps(
            dict(
                server=dict(
                    address=dict(hostname="127.0.0.1", ip="127.0.0.1", port=str(port)),
                    transport="grpc",
                ),
                checkpoint=dict(interval=20, file="state.check"),
                security=dict(auth_mode="disabled"),
            ),
            indent=2,
        )
    )
    server = TaklerServer(
        host="127.0.0.1",
        bind_host="127.0.0.1",
        port=port,
        checkpoint_file=directory / "state.check",
    )
    server.scheduler.interval_main_loop = 0.01
    flow = Flow("workers")
    tasks = [flow.add_task(f"task{i}") for i in range(4)]
    for task in tasks:
        task.add_meter("progress", 0, 100)
    server.bunch.add_flow(flow)
    flow.begin()
    running = await start_server(server)
    bin_dir = Path(sys.executable).parent
    receipts = directory / "receipts.jsonl"

    async def call(task, args):
        env = dict(
            PATH=f"{bin_dir}:/usr/bin:/bin",
            HOME=str(directory),
            TAKLER_TRANSPORT="grpc",
            TAKLER_CONNECT_FILE=str(config),
            TAKLER_TIMEOUT="0",
            TAKLER_NAME=task.node_path,
            TAKLER_ATTEMPT_ID=task.attempt_id,
            TAKLER_PASS=task.job_password,
        )
        proc = await asyncio.create_subprocess_exec(
            sys.executable,
            "-B",
            tracer,
            receipts,
            bin_dir / "takler-client-py",
            *args,
            "--node-path",
            task.node_path,
            env=env,
            stdout=asyncio.subprocess.DEVNULL,
        )
        return await proc.wait()

    try:
        async with asyncio.timeout(5):
            while any(t.state.node_status is not NodeStatus.submitted for t in tasks):
                await asyncio.sleep(0.01)
        workers = {t.attempt_id: t.node_path for t in tasks}
        for args in [
            ("init", "--task-id", "17"),
            *(
                ("meter", "--meter-name", "progress", "--meter-value", str(i))
                for i in range(1, 8)
            ),
            ("complete",),
        ]:
            codes = await asyncio.gather(*(call(t, args) for t in tasks))
            assert codes == [0] * 4
        assert all(
            t.state.node_status is NodeStatus.complete and t.try_no == 1 for t in tasks
        )
    finally:
        await server.stop()
        await running
    assert server.shutdown_checkpoint_ok
    return summarize(
        [json.loads(line) for line in receipts.read_bytes().splitlines()], workers
    )


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("tracer", type=Path)
    args = parser.parse_args()
    if not __debug__ or sha256(args.tracer.read_bytes()).hexdigest() != TRACER_SHA256:
        parser.error("use assertions and the original monitor_child.py")
    os.umask(0o077)
    with TemporaryDirectory() as tmp:
        result = asyncio.run(batch(Path(tmp), args.tracer))
    print("CHILD", json.dumps(result))
