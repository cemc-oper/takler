"""Partition fresh Python CLI calls against a real local Takler service.

Use an installed application and the matching Python interpreter. The
capacity runs separately time the installed console script end to end.
"""

import sys
from time import monotonic_ns


def child():
    def stamp(label):
        print("@", label, monotonic_ns(), flush=True)

    stamp("python")
    import grpc

    stamp("grpc")

    class Trace(grpc.UnaryUnaryClientInterceptor):
        def intercept_unary_unary(self, continuation, details, request):
            stamp("send")
            try:
                return continuation(details, request)
            finally:
                stamp("reply")

    original = grpc.insecure_channel
    grpc.insecure_channel = lambda *a, **kw: grpc.intercept_channel(
        original(*a, **kw), Trace()
    )
    try:
        from takler.client._console import main
    except ModuleNotFoundError as exc:
        if exc.name != "takler.client._console":
            raise
        from takler.client.cli import app as main

    stamp("imports")
    sys.argv[:2] = ["takler-client-py"]
    try:
        main()
    finally:
        stamp("return")


async def run(directory, rounds, use_config):
    import asyncio
    import json
    import os
    import socket

    from takler.core import Flow, NodeStatus
    from takler.server import TaklerServer, start_server
    from takler.logging import configure

    configure(level="WARNING")
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        port = sock.getsockname()[1]
    config = directory / "connect.yaml"
    if use_config:
        config.write_text(
            json.dumps(
                dict(
                    server=dict(
                        address=dict(
                            hostname="127.0.0.1", ip="127.0.0.1", port=str(port)
                        ),
                        transport="grpc",
                    ),
                    checkpoint=dict(interval=60, file="startup.check"),
                    security=dict(auth_mode="disabled"),
                )
            )
        )
    server = TaklerServer(
        host="127.0.0.1",
        port=port,
        checkpoint_file=directory / "startup.check",
        checkpoint_interval=60,
    )
    server.scheduler.interval_main_loop = 0.02
    flow = Flow("cli")
    tasks = [flow.add_task(f"task{i}") for i in range(rounds)]
    for task in tasks:
        task.add_meter("progress", 0, 100)
    server.bunch.add_flow(flow)
    flow.begin()
    running = await start_server(server)
    try:
        for task in tasks:
            async with asyncio.timeout(5):
                while task.state.node_status is not NodeStatus.submitted:
                    await asyncio.sleep(0.01)
            env = {
                k: v
                for k, v in os.environ.items()
                if not k.startswith("TAKLER_") and k != "NO_TAKLER"
            }
            env.update(
                TAKLER_HOST="127.0.0.1",
                TAKLER_PORT=str(port),
                TAKLER_NAME=task.node_path,
                TAKLER_ATTEMPT_ID=task.attempt_id,
                TAKLER_PASS=task.job_password,
                TAKLER_TIMEOUT="3",
            )
            if use_config:
                env["TAKLER_CONNECT_FILE"] = str(config)
            for args in (
                ["init", "--task-id", "1"],
                ["meter", "--meter-name", "progress", "--meter-value", "10"],
                ["complete"],
            ):
                start = monotonic_ns()
                proc = await asyncio.create_subprocess_exec(
                    sys.executable,
                    "-B",
                    __file__,
                    "--child",
                    *args,
                    stdout=asyncio.subprocess.PIPE,
                    env=env,
                )
                out, _ = await proc.communicate()
                end = monotonic_ns()
                assert proc.returncode == 0, proc.returncode
                marks = [
                    line.split() for line in out.splitlines() if line.startswith(b"@ ")
                ]
                assert [m[1] for m in marks] == [
                    b"python",
                    b"grpc",
                    b"imports",
                    b"send",
                    b"reply",
                    b"return",
                ]
                stamps = [start, *(int(m[2]) for m in marks), end]
                keys = ("launch", "grpc", "imports", "setup", "rpc", "response", "exit")
                costs = dict(
                    zip(
                        keys,
                        [round((b - a) / 1e6, 3) for a, b in zip(stamps, stamps[1:])],
                        strict=True,
                    )
                )
                print(
                    json.dumps(
                        dict(
                            command=args[0],
                            ms=round((end - start) / 1e6, 3),
                            stages=costs,
                        )
                    ),
                    flush=True,
                )
            assert task.state.node_status is NodeStatus.complete and task.try_no == 1
    finally:
        await server.stop()
        await running
        assert server.shutdown_checkpoint_ok


if __name__ == "__main__":
    if sys.argv[1:2] == ["--child"]:
        child()
    else:
        import argparse
        import asyncio
        from pathlib import Path
        from tempfile import TemporaryDirectory

        parser = argparse.ArgumentParser(description=__doc__)
        parser.add_argument("--rounds", type=int, default=5)
        parser.add_argument("--config", action="store_true")
        args = parser.parse_args()
        with TemporaryDirectory() as tmp:
            asyncio.run(run(Path(tmp), args.rounds, args.config))
