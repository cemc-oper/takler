"""Exercise real wheel installations from check_install_matrix.sh."""

import asyncio
from hashlib import sha256
from importlib.util import find_spec
import json
import os
from pathlib import Path
import sys
import sysconfig
from tempfile import TemporaryDirectory
import time
from uuid import uuid4

import takler
from takler.client.results import ResultTarget, wait_for_result
from takler.client.service_client import TaklerServiceClient
from takler.core import Flow
from takler.preflight import preflight
from takler.protocol import recovery_v1 as wire
from takler.protocol.monitor_v1 import FULL_DEFAULT_GROUPS
from takler.server import TaklerServer
from takler.server.connect_config import ConnectConfig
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
        print("WHEEL_REJECT", str(error))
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
        assert report.ok and len(report.jobs) == 1, report
        assert report.jobs[0].node == "/preview/exit"
        assert not (root / "jobs").exists()


def read_root(port):
    client = TaklerServiceClient(host="127.0.0.1", port=port, retry_window=0)
    try:
        client.start()
        assert client.run_query_snapshot().ordered_paths == ("/",)
        assert client.query_client._last_summary == ("combined", 0, 1, 0)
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


async def smoke_recovery(checkpoint):
    # The smoke service has no external executor. Only the in-process task above ran.
    journal = checkpoint.with_suffix(".receipts")
    config = ConnectConfig(
        server={"address": {"hostname": "localhost", "ip": "127.0.0.1", "port": "0"}},
        recovery={
            "receipt_file": str(journal),
            "submitter": "wheel-smoke",
            "scope": "in-process",
        },
    )
    server = TaklerServer(
        host="127.0.0.1",
        bind_host="127.0.0.1",
        port=0,
        connect_config=config,
        checkpoint_file=checkpoint,
    )
    async with server:
        task = server.bunch.find_node("/smoke/exit")
        assert server.bunch.recovery_held and task.state.node_status.name == "complete"
        client = TaklerServiceClient(host="127.0.0.1", port=server.port, retry_window=0)
        capabilities = await asyncio.to_thread(client.recovery.capabilities)
        assert capabilities.access == "disabled"
        assert (await asyncio.to_thread(client.server_resume)).flag == 33
        local = server.recovery.local
        request = wire.Inspect(version=1, op="inspect")
        assert (await local(request)).unresolved and server.bunch.recovery_held
        if not sys.platform.startswith("linux"):
            return
        source = dict(
            format=1,
            source="local",
            boot_id=Path("/proc/sys/kernel/random/boot_id").read_text().strip(),
            submitter=config.recovery.submitter,
            scope=config.recovery.scope,
            fenced=True,
            first=1,
            through=0,
            pages=[dict(number=1, last=True, rows=[])],
        )
        encoded = json.dumps(source, sort_keys=True, separators=(",", ":")).encode()
        source.update(
            revision=sha256(encoded).hexdigest(),
            observed_ns=time.clock_gettime_ns(time.CLOCK_BOOTTIME),
            utc_ns=time.time_ns(),
        )
        with journal.open("x") as stream:
            journal.chmod(0o600)
            json.dump(source, stream)
        view = await local(request)
        assert not view.unresolved and not view.approved and not view.total
        approved = await local(
            wire.Confirm(
                version=1,
                op="confirm",
                operation=str(uuid4()),
                session=view.session,
                revision=view.revision,
                manifest=view.manifest,
                evidence=view.evidence,
            )
        )
        assert isinstance(approved, wire.Result), approved
        assert approved.verified and server.bunch.recovery_held
        assert (await asyncio.to_thread(client.server_resume)).flag == 33
        assert server.bunch.recovery_held
        assert (await server.recovery.resume_local()).flag == 0
        assert (
            not server.bunch.recovery_held and task.state.node_status.name == "complete"
        )
    assert server.shutdown_checkpoint_ok and checkpoint.is_file()


def smoke_embedded():
    @takler.task(type_id="install.echo", version=2)
    def echo(ctx, value):
        ctx.meter("step", 1)
        return value

    ref = takler.TaskRef("install.echo", 2)
    with takler.Server(workers=1, shell_workers=0, listen="127.0.0.1:0") as host:
        assert host.status()["flows"] == []
        host.register(echo)
        with host.connect() as client:
            info = client.capabilities(ref)
            assert info["embedded_api"] == 2
            assert info["limits"]["flows_per_batch"] >= 2
            assert info["tasks"][ref.key] == "python"
            outer, inner = takler.Flow("outer"), takler.Flow("inner")
            seed = outer.noop("seed").initially_suspended()
            step = inner.task("step", ref, after=seed, value=42).meter("step")
            outer.noop("done", after=step)
            first, second = client.begin_many(client.load_many([outer, inner]))

        with host.connect() as client, client.watch(second.handle) as reader:
            initial = reader.poll()
            assert initial.initial
            installed = {row["path"]: row for row in initial}
            assert installed[step.path]["state"] == "queued"
            initial.ack()
            client.resume(seed, expected=first.handle)
            client.attach(first.handle).wait(5).raise_for_status()
            result = client.attach(second.handle).wait(5)
            result.raise_for_status()
            assert result.outputs == {step.path: 42}
            client.halt()
            update = reader.poll()
            assert update is not None and not update.initial
            installed.update((row["path"], row) for row in update)
            update.ack()
            with (
                client.snapshot(second.handle) as view,
                client.export(second.handle) as export,
            ):
                assert installed == {row["path"]: row for row in view}
                assert installed[step.path]["state"] == "complete"
                assert export.stamp == view.stamp
                data = "".join(part["data"] for part in export.chunks())
                header, *rows = map(json.loads, data.splitlines())
                assert header["stamp"] == view.stamp
                assert rows == [view.detail(row["path"]) for row in view]
            assert client.status()["snapshots"]["pinned"] == 0


def check(variant, checkpoint):
    assert __debug__ and sys.flags.isolated
    assert "TAKLER_CORE_BACKEND" not in os.environ
    assert Path(takler.__file__).resolve().is_relative_to(sys.prefix)
    check_preview()
    request = wire.Inspect(version=1, op="inspect")
    assert wire.decode(wire.encode(request), request=True) == request
    assert find_spec("takler_summary_kernel") is None
    assert "takler_core_native" not in sys.modules
    if variant in ("http", "http-client", "all"):
        from takler.client import http_transport as client_http
        from takler.server import http_transport as server_http

        assert client_http and server_http
    if variant in ("client", "tui", "http-client"):
        assert find_spec("takler_core_native") is None
        rejected(checkpoint, missing=True)
        return
    if variant == "all":
        import loguru

        assert loguru.logger

    import takler_core_native as native

    assert native.SERVICE_API == 10 and native.SUMMARY_API == 1
    assert native.EMBEDDED_API == 2
    smoke_embedded()
    native.SERVICE_API = -1
    rejected(checkpoint)
    native.SERVICE_API = 10
    assert Path(native.takler_core_native.__file__).resolve().is_relative_to(sys.prefix)
    asyncio.run(smoke_server(checkpoint))
    asyncio.run(smoke_recovery(checkpoint))
    print(
        "WHEEL_SERVICE",
        json.dumps(
            dict(
                variant=variant,
                owner="takler_core_native.LiveCore",
                service_api=native.SERVICE_API,
                summary_api=native.SUMMARY_API,
                embedded_api=native.EMBEDDED_API,
                library=str(native.takler_core_native.__file__),
                sha256=sha256(
                    Path(native.takler_core_native.__file__).read_bytes()
                ).hexdigest(),
                recovery="verified" if sys.platform.startswith("linux") else "held",
            )
        ),
    )


if __name__ == "__main__":
    check(sys.argv[1], Path(sys.argv[2]))
