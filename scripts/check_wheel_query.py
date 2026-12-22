"""Read a stable view from an independent, installed dual-transport service."""

import asyncio
import json
import os
from pathlib import Path
import subprocess
import sys

import takler
from takler.client.service_client import TaklerServiceClient


HOST = "127.0.0.1"
PATHS = ("/", "/wheel", "/wheel/job")


def query(variant, grpc_port, http_port):
    assert "takler_core_native" not in sys.modules
    pure = variant in ("client", "tui", "http-client")
    ports = {"grpc": grpc_port}
    if variant in ("http-client", "http", "all"):
        ports["http"] = http_port
    reference = None
    for transport, port in ports.items():
        client = TaklerServiceClient(
            host=HOST, port=port, transport_name=transport, retry_window=0
        )
        try:
            client.start()
            assert type(client.transport).__module__.endswith(f".{transport}_transport")
            view = client.run_query_snapshot()
            assert view.ordered_paths == PATHS
            usage = client.query_client._last_summary
            assert usage == (("python", 1, 0, 0) if pure else ("combined", 0, 1, 0))
            assert ("takler_core_native" in sys.modules) is not pure
            assert "takler_summary_kernel" not in sys.modules
            same_version = (view.session_id, view.flow_generations, view.nodes)
            if reference is not None:
                assert same_version == reference
            reference = same_version
            if variant in ("tui", "tui-native", "all"):
                with client.open_monitor() as monitor:
                    assert monitor.refresh(5).ordered_paths == PATHS
                    assert monitor.status.state == "current"
                assert client.query_client._last_summary is usage
            print(
                "WHEEL_QUERY",
                json.dumps(
                    dict(
                        variant=variant,
                        pid=os.getpid(),
                        program=sys.executable,
                        python=sys.version.split()[0],
                        transport=transport,
                        paths=view.ordered_paths,
                        session=view.session_id,
                        generations=dict(view.flow_generations),
                        usage=usage._asdict(),
                    )
                ),
                flush=True,
            )
        finally:
            client.close_channel()


async def serve(variant, interpreter, checkpoint):
    from takler.server import TaklerServer
    from takler.server.connect_config import ConnectConfig

    assert Path(interpreter).parent.parent.resolve() != Path(sys.prefix).resolve()
    server = TaklerServer(
        host=HOST,
        bind_host=HOST,
        port=0,
        checkpoint_file=Path(checkpoint),
        connect_config=ConnectConfig(
            server=dict(
                address=dict(hostname=HOST, ip=HOST, port="0"),
                http=dict(host=HOST, port="0"),
            )
        ),
    )
    server.add_flow("wheel").add_task("job")
    async with server:
        # Both listeners own OS-assigned ports for the entire probe.
        (listener,) = server.http_transport._server.servers
        (socket,) = listener.sockets
        await asyncio.to_thread(
            subprocess.run,
            [
                interpreter,
                "-IB",
                __file__,
                "query",
                variant,
                str(server.port),
                str(socket.getsockname()[1]),
            ],
            check=True,
            timeout=30,
        )
    assert server.shutdown_checkpoint_ok


if __name__ == "__main__":
    assert sys.flags.isolated and __debug__
    assert Path(takler.__file__).resolve().is_relative_to(Path(sys.prefix).resolve())
    if sys.argv[1] == "query":
        query(*sys.argv[2:])
    else:
        assert sys.argv[1] == "serve"
        asyncio.run(serve(*sys.argv[2:]))
