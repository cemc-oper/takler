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


REJECTED = {"python", "missing", "stale", "incompatible"}


def digest(path):
    return hashlib.sha256(path.read_bytes()).hexdigest() if path.exists() else None


def check_socket(port, root, mode, receiver_mode):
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
        if receiver_mode in {"combined", "standalone"}:
            assert len(receivers) == 1 and receivers[0].kernel.counts() == (1, 0)
            if receiver_mode == "combined":
                assert receivers[0].source == "combined"
                assert "takler_summary_kernel" not in sys.modules
        else:
            assert not receivers
            assert client.query_client._last_summary.source == "python"
    finally:
        client.close_channel()


async def exercise(root, mode, receiver_mode):
    assert Path(takler.__file__).is_relative_to(sys.prefix)
    assert sys.flags.isolated and __debug__
    checkpoint = root / "state.check"
    if mode == "old":
        assert not checkpoint.exists()
    else:
        assert checkpoint.is_file()
    if mode in ("rust", "python"):
        os.environ["TAKLER_CORE_BACKEND"] = mode
    else:
        os.environ.pop("TAKLER_CORE_BACKEND", None)
    if mode in ("default", "rust", "stale", "incompatible"):
        import takler_core_native

        assert Path(takler_core_native.__file__).is_relative_to(sys.prefix)
        if mode == "stale":
            assert takler_core_native.SERVICE_API in (1, 2, 3, 4, 5, 6, 7, 8, 9)
        else:
            assert takler_core_native.SERVICE_API == 10
        if mode == "incompatible":
            takler_core_native.SERVICE_API = -1
    if mode == "missing":
        assert find_spec("takler_core_native") is None
    if receiver_mode == "standalone":
        import takler_summary_kernel

        assert Path(takler_summary_kernel.__file__).is_relative_to(sys.prefix)
        assert takler_summary_kernel.API_VERSION == 1
    if receiver_mode in {"combined", "mismatched"}:
        assert takler_core_native.SUMMARY_API == 1
        if receiver_mode == "mismatched":
            takler_core_native.SUMMARY_API = -1
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        port = sock.getsockname()[1]
    files = [checkpoint, root / "state.check.b"]
    original = list(map(digest, files))
    if mode in REJECTED:
        assert original[0]  # The original server may have published only once.
    try:
        server = TaklerServer(host="127.0.0.1", port=port, checkpoint_file=checkpoint)
    except (RuntimeError, ValueError) as error:
        assert mode in REJECTED
        if mode == "python":
            assert isinstance(error, ValueError)
            assert "TAKLER_CORE_BACKEND=python is no longer supported" in str(error)
            assert "Unset TAKLER_CORE_BACKEND" in str(error)
        else:
            assert isinstance(error, RuntimeError)
            assert (
                "Rust backend requires takler-core-native"
                if mode == "missing"
                else "incompatible takler-core-native service API"
            ) in str(error)
            assert "takler[server]" in str(error)
        assert list(map(digest, files)) == original
        with socket.socket() as probe:
            probe.settimeout(1)
            assert probe.connect_ex(("127.0.0.1", port)) != 0
        return
    assert mode not in REJECTED
    assert server.scheduler.core_backend.name == "rust"
    assert server.scheduler.core_backend.state_owner == "takler_core_native.LiveCore"
    if mode in ("old", "rollback"):
        assert version("takler-core-native") == "0.1.5"
    else:
        assert version("takler-core-native") == "0.1.6"
    # The announced host and the transport listener are separate settings.
    server.grpc_transport.host = "127.0.0.1"
    await server.start()
    running = asyncio.create_task(server.run())
    try:
        with redirect_stdout(io.StringIO()):
            await asyncio.to_thread(check_socket, port, root, mode, receiver_mode)
    finally:
        await server.stop()
        await asyncio.wait_for(running, 10)
    assert server.shutdown_checkpoint_ok and checkpoint.is_file()
    assert json.loads(checkpoint.read_bytes())["format_version"] == 3


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("root", type=Path)
    parser.add_argument(
        "mode", choices=["old", "rollback", "default", "rust", *sorted(REJECTED)]
    )
    parser.add_argument("--receiver", choices=("standalone", "combined", "mismatched"))
    args = parser.parse_args()
    os.umask(0o077)
    asyncio.run(exercise(args.root, args.mode, args.receiver))
    print(
        "PASS",
        sys.version.split()[0],
        version("takler"),
        args.mode,
        "rejected" if args.mode in REJECTED else args.receiver,
    )
