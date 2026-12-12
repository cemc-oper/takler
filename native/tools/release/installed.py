"""One isolated process for an installed wheel smoke check. Use Python -I."""

import argparse
import asyncio
from contextlib import redirect_stdout
import hashlib
from importlib.metadata import version
from importlib.util import find_spec
import io
import json
import os
from pathlib import Path
import socket
import sys
from unittest.mock import patch

import takler
from takler.client import query_client
from takler.client.service_client import TaklerServiceClient
from takler.core import Flow
from takler.serialization import export_definition
from takler.server import TaklerServer


def digest(path):
    return hashlib.sha256(path.read_bytes()).hexdigest() if path.exists() else None


def check_socket(port, root, mode, native):
    client = TaklerServiceClient(
        host="127.0.0.1", port=port, retry_window=0, single_timeout=8
    )
    try:
        client.start()
        if mode == "old":
            flow = Flow("release")
            flow.add_task("preserved")
            doc = root / "flow.json"
            doc.write_text(export_definition(flow).model_dump_json())
            assert client.run_command_load(str(doc)).flag == 0
            assert client.run_command_server_halt().flag == 0
        status = client.run_request_server_status()
        assert status.status == "halted" and "manual" in status.halt_causes
        if mode != "old":
            assert status.restore_summary["source"] == "primary"
        receivers = []
        create = query_client.create_receiver

        def observed(*args):
            receiver = create(*args)
            if receiver:
                receivers.append(receiver)
            return receiver

        with patch.object(query_client, "create_receiver", observed):
            view = client.run_query_snapshot()
        assert view.ordered_paths == ("/", "/release", "/release/preserved")
        if native:
            assert len(receivers) == 1 and receivers[0].kernel.counts() == (1, 0)
        else:
            assert find_spec("takler_summary_kernel") is None and not receivers
    finally:
        client.close_channel()


async def exercise(root, mode, native):
    assert Path(takler.__file__).is_relative_to(sys.prefix)
    assert sys.flags.isolated and __debug__
    checkpoint = root / "state.check"
    if mode == "old":
        assert not checkpoint.exists()
    else:
        assert checkpoint.is_file()
    if mode in ("old", "default"):
        os.environ.pop("TAKLER_CORE_BACKEND", None)
    else:
        os.environ["TAKLER_CORE_BACKEND"] = "rust"
    if mode == "incompatible":
        import takler_core_native

        takler_core_native.SERVICE_API = -1
    if mode == "missing":
        assert find_spec("takler_core_native") is None
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        port = sock.getsockname()[1]
    files = [checkpoint, root / "state.check.b"]
    original = list(map(digest, files))
    try:
        server = TaklerServer(host="127.0.0.1", port=port, checkpoint_file=checkpoint)
    except RuntimeError as error:
        assert mode in ("missing", "incompatible") and "takler-core-native" in str(
            error
        )
        assert list(map(digest, files)) == original
        return
    assert mode not in ("missing", "incompatible")
    if mode == "old":
        assert not hasattr(server.scheduler, "core_backend")
    else:
        assert server.scheduler.core_backend.name == (
            "rust" if mode == "rust" else "python"
        )
    # The announced host and the transport listener are separate settings.
    server.grpc_transport.host = "127.0.0.1"
    await server.start()
    running = asyncio.create_task(server.run())
    try:
        with redirect_stdout(io.StringIO()):
            await asyncio.to_thread(check_socket, port, root, mode, native)
    finally:
        await server.stop()
        await asyncio.wait_for(running, 10)
    assert server.shutdown_checkpoint_ok and checkpoint.is_file()
    assert json.loads(checkpoint.read_bytes())["format_version"] == 3


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("root", type=Path)
    parser.add_argument(
        "mode", choices=["old", "default", "rust", "missing", "incompatible"]
    )
    parser.add_argument("--native-client", action="store_true")
    args = parser.parse_args()
    os.umask(0o077)
    asyncio.run(exercise(args.root, args.mode, args.native_client))
    print(
        "PASS",
        sys.version.split()[0],
        version("takler"),
        args.mode,
        "client_kernel" if args.native_client else "no_kernel",
    )
