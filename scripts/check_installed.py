"""Exercise real wheel installations from check_install_matrix.sh."""

import asyncio
from importlib.util import find_spec
import os
from pathlib import Path
import sys
import sysconfig
from tempfile import TemporaryDirectory

import takler
from takler.client.results import ResultTarget, wait_for_result
from takler.client.service_client import TaklerServiceClient
from takler.core import Flow
from takler.preflight import preflight
from takler.protocol.monitor_v1 import FULL_DEFAULT_GROUPS
from takler.server import TaklerServer
from takler.tasks.shell import ShellScriptTask


def rejected(checkpoint, *, missing=False):
    try:
        TaklerServer(checkpoint_file=checkpoint)
    except RuntimeError as error:
        assert "takler-core-native" in str(error)
        if missing:
            assert sysconfig.get_platform() in str(error)
            assert f"{sys.version_info.major}.{sys.version_info.minor}" in str(error)
        assert not checkpoint.exists()
    else:
        raise AssertionError("accepted an unavailable binding")


def check_preview():
    # Exercise packaged modules and schemas even on the client-only wheels.
    with TemporaryDirectory() as directory:
        root = Path(directory).resolve()
        script = root / "task.takler"
        script.write_text("echo {{ TAKLER_NAME }}")
        flow = Flow("preview")
        flow.add_parameter("TAKLER_HOME", str(root / "jobs"))
        flow.add_task(ShellScriptTask("exit", script))
        report = preflight(flow, template_roots=[root])
        assert report.ok and len(report.jobs) == 1
        assert report.jobs[0].node == "/preview/exit"
        assert not (root / "jobs").exists()


def read_root(port):
    client = TaklerServiceClient(host="127.0.0.1", port=port, retry_window=0)
    try:
        client.start()
        assert client.run_query_snapshot().ordered_paths == ("/",)
        with client.open_monitor() as reader:
            view = reader.refresh(5)
            assert view.ordered_paths == ("/",)
            assert view.field_groups == tuple(FULL_DEFAULT_GROUPS)
            assert reader.status.state == "current"
    finally:
        client.close_channel()


async def smoke_server(checkpoint):
    server = TaklerServer(
        host="127.0.0.1",
        bind_host="127.0.0.1",
        port=0,
        checkpoint_file=checkpoint,
        scheduler_interval=0.05,
    )
    owner = server.scheduler.core_backend
    assert owner.state_owner == "takler_core_native.LiveCore"
    assert owner.tree is server.bunch._native_tree
    async with server:
        await asyncio.to_thread(read_root, server.port)
        flow = server.add_flow("smoke")
        task = flow.add_task("exit")
        flow.begin()
        task.run()
        task.init("local")
        task.complete()
        target = ResultTarget(
            "/smoke",
            flow.definition_generation,
            (task.node_path,),
            attempts={task.node_path: task.attempt_id},
        )
        client = TaklerServiceClient(host="127.0.0.1", port=server.port, retry_window=0)
        result = await asyncio.to_thread(wait_for_result, client, target, timeout=5)
        assert result.status == "success"
        assert not server.scheduler.query_service.monitors.readers
    assert server.shutdown_checkpoint_ok and checkpoint.is_file()


def check(variant, checkpoint):
    assert __debug__ and sys.flags.isolated
    assert "TAKLER_CORE_BACKEND" not in os.environ
    assert Path(takler.__file__).resolve().is_relative_to(sys.prefix)
    check_preview()
    summary = variant in ("summary", "summary-client")
    assert (find_spec("takler_summary_kernel") is not None) == summary
    if summary:
        import takler_summary_kernel

        assert takler_summary_kernel.API_VERSION == 1
    if variant in ("client", "tui", "summary-client"):
        assert find_spec("takler_core_native") is None
        rejected(checkpoint, missing=True)
        return
    if variant == "http":
        from takler.client import http_transport as client_http
        from takler.server import http_transport as server_http

        assert client_http and server_http

    import takler_core_native as native

    assert native.SERVICE_API == 10
    native.SERVICE_API = -1
    rejected(checkpoint)
    native.SERVICE_API = 10
    asyncio.run(smoke_server(checkpoint))


if __name__ == "__main__":
    check(sys.argv[1], Path(sys.argv[2]))
