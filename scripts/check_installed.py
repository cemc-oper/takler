"""Exercise real wheel installations from check_install_matrix.sh."""

import asyncio
from importlib.util import find_spec
import os
from pathlib import Path
import socket
import sys

import takler
from takler.client.service_client import TaklerServiceClient
from takler.server import TaklerServer, start_server


def rejected(checkpoint):
    try:
        TaklerServer(checkpoint_file=checkpoint)
    except RuntimeError as error:
        assert "takler-core-native" in str(error)
        assert not checkpoint.exists()
    else:
        raise AssertionError("accepted an unavailable binding")


def read_root(port):
    client = TaklerServiceClient(host="127.0.0.1", port=port, retry_window=0)
    try:
        client.start()
        assert client.run_query_snapshot().ordered_paths == ("/",)
    finally:
        client.close_channel()


async def smoke_server(checkpoint):
    with socket.socket() as probe:
        probe.bind(("127.0.0.1", 0))
        port = probe.getsockname()[1]
    server = TaklerServer(host="127.0.0.1", port=port, checkpoint_file=checkpoint)
    server.grpc_transport.host = "127.0.0.1"
    server.scheduler.interval_main_loop = 0.05
    owner = server.scheduler.core_backend
    assert owner.state_owner == "takler_core_native.LiveCore"
    assert owner.tree is server.bunch._native_tree
    running = await start_server(server)
    try:
        await asyncio.to_thread(read_root, port)
    finally:
        await server.stop()
        await running
    assert server.shutdown_checkpoint_ok and checkpoint.is_file()


def check(variant, checkpoint):
    assert __debug__ and sys.flags.isolated
    assert "TAKLER_CORE_BACKEND" not in os.environ
    assert Path(takler.__file__).resolve().is_relative_to(sys.prefix)
    assert (find_spec("takler_summary_kernel") is not None) == (variant == "summary")
    if variant in ("client", "tui"):
        assert find_spec("takler_core_native") is None
        rejected(checkpoint)
        return
    if variant == "http":
        from takler.client import http_transport as client_http
        from takler.server import http_transport as server_http

        assert client_http and server_http

    import takler_core_native as native

    assert native.SERVICE_API == 3
    native.SERVICE_API = -1
    rejected(checkpoint)
    native.SERVICE_API = 3
    asyncio.run(smoke_server(checkpoint))


if __name__ == "__main__":
    check(sys.argv[1], Path(sys.argv[2]))
