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
    import os

    stamp("grpc")

    class Trace(grpc.UnaryUnaryClientInterceptor):
        def intercept_unary_unary(self, continuation, details, request):
            identity = request.child_options
            if (
                identity.node_path != os.environ["TAKLER_NAME"]
                or identity.attempt_id != os.environ["TAKLER_ATTEMPT_ID"]
                or not details.method.endswith("RunCommand" + sys.argv[1].capitalize())
            ):
                raise RuntimeError("unexpected child command or identity")
            stamp("send")
            try:
                reply = continuation(details, request)
                if reply.code() != grpc.StatusCode.OK:
                    raise RuntimeError("unsuccessful child RPC")
                return reply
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


def timing(start, out, end, saved=None):
    """Reject retries, missing marks and timestamps outside the invocation."""
    marks = [line.split() for line in out.splitlines() if line.startswith(b"@ ")]
    expected = [b"python", b"grpc", b"imports", b"send", b"reply", b"return"]
    if [m[1] for m in marks] != expected:
        raise ValueError("expected exactly one successful RPC")
    stamps = [start, *(int(m[2]) for m in marks), end]
    if stamps != sorted(stamps):
        raise ValueError("out-of-order timestamps")
    keys = ("launch", "grpc", "imports", "setup", "rpc", "response", "exit")
    stages = {
        key: round((b - a) / 1e6, 3)
        for key, a, b in zip(keys, stamps[:-1], stamps[1:], strict=True)
    }

    def overlap(a, b):
        return saved is not None and max(a, saved[0]) < min(b, saved[1])

    return dict(
        ms=round((end - start) / 1e6, 3),
        stages=stages,
        save_overlap=overlap(start, end),
        rpc_overlap=overlap(stamps[4], stamps[5]),
    )


async def invoke(task, args, port, config):
    import asyncio
    import os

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
    if config:
        env["TAKLER_CONNECT_FILE"] = str(config)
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
    try:
        async with asyncio.timeout(15):
            out, _ = await proc.communicate()
        end = monotonic_ns()
        assert proc.returncode == 0, proc.returncode
        return start, out, end
    finally:
        if proc.returncode is None:
            proc.kill()
            await proc.wait()


async def run(directory, rounds, use_config, workers=1, save=False, background=0):
    import asyncio
    import json

    from takler.core import Flow, NodeStatus
    from takler.server import TaklerServer
    from takler.logging import configure

    configure(level="WARNING")
    server = TaklerServer(
        host="127.0.0.1",
        bind_host="127.0.0.1",
        port=0,
        checkpoint_file=directory / "startup.check",
        checkpoint_interval=3600,
        scheduler_interval=0.02,
    )
    for offset in range(0, background, 1000):
        dormant = Flow(f"flow{offset // 1000:03d}")
        dormant.add_parameter("FLOW_LABEL", f"batch-{offset // 1000:03d}")
        for index in range(min(1000, background - offset)):
            idle = dormant.add_task(f"task{index:04d}")
            idle.state.node_status = NodeStatus.complete
        server.add_flow(dormant)
    flow = Flow("cli")
    tasks = [flow.add_task(f"task{i}") for i in range(rounds * workers)]
    for task in tasks:
        task.add_meter("progress", 0, 100)
    server.add_flow(flow)
    flow.begin()
    async with server:
        config = None
        if use_config:
            config = directory / "connect.yaml"
            config.write_text(
                json.dumps(
                    dict(
                        server=dict(
                            address=dict(
                                hostname="127.0.0.1",
                                ip="127.0.0.1",
                                port=str(server.port),
                            ),
                            transport="grpc",
                        ),
                        checkpoint=dict(interval=60, file="startup.check"),
                        security=dict(auth_mode="disabled"),
                    )
                )
            )
        async with asyncio.timeout(5):
            while any(t.state.node_status is not NodeStatus.submitted for t in tasks):
                await asyncio.sleep(0.01)
        attempts = [task.attempt_id for task in tasks]
        assert all(attempts) and len(set(attempts)) == len(tasks)
        for i in range(0, len(tasks), workers):
            batch = tasks[i : i + workers]
            for args in (
                ["init", "--task-id", "1"],
                ["meter", "--meter-name", "progress", "--meter-value", "10"],
                ["complete"],
            ):
                saved = None
                async with asyncio.TaskGroup() as group:
                    calls = [
                        group.create_task(invoke(t, args, server.port, config))
                        for t in batch
                    ]
                    if save:
                        await asyncio.sleep(0.04)
                        start = monotonic_ns()
                        ok = await server.checkpoint_manager.write_checkpoint_async()
                        saved = start, monotonic_ns()
                        assert ok
                for call in calls:
                    row = timing(*call.result(), saved)
                    print(json.dumps(dict(command=args[0], **row)), flush=True)
            assert all(
                task.state.node_status is NodeStatus.complete
                and task.try_no == 1
                and task.find_meter("progress").value == 10
                for task in batch
            )
        assert attempts == [task.attempt_id for task in tasks]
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
        parser.add_argument("--workers", type=int, default=1)
        parser.add_argument("--save", action="store_true")
        parser.add_argument("--background", type=int, default=0, help="dormant tasks")
        args = parser.parse_args()
        if not __debug__ or min(args.workers, args.rounds) < 1 or args.background < 0:
            parser.error("enable assertions and use positive counts")
        with TemporaryDirectory() as tmp:
            asyncio.run(
                run(
                    Path(tmp),
                    args.rounds,
                    args.config,
                    args.workers,
                    args.save,
                    args.background,
                )
            )
