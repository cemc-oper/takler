"""Client sessions must not block or reuse the command connection."""

import asyncio
from contextlib import asynccontextmanager
from pathlib import Path
import sys
import threading

import pytest

from takler.client import TaklerServiceClient
from takler.client._monitor_transport import MonitorConnection
from takler.exceptions import PermissionDeniedError
from takler.server.auth import AuthGate, AuthInterceptor, CredentialStore
from takler.server.connect_config import AuthMode
from takler.server.grpc_transport import GrpcTransport
from takler.server.http_transport import HttpTransport
from tests.full_snapshot_fixtures import _service

pytestmark = pytest.mark.integration


@asynccontextmanager
async def endpoint(tmp_path, kind):
    server, flow = _service(4, payload="测" * 92000)
    store = tmp_path / "credentials"
    client_key = tmp_path / "key"
    store.write_text("test-one\n")
    client_key.write_bytes(store.read_bytes())
    gate = AuthGate(
        auth_mode=AuthMode.ENABLED, credential_store=CredentialStore(secret_file=store)
    )
    kwargs = dict(host="127.0.0.1", port=0, scheduler=server)
    listener = None
    if kind == "grpc":
        transport = GrpcTransport(**kwargs, interceptors=[AuthInterceptor(gate=gate)])
        await transport.start()
        port = transport.port
    else:
        transport = HttpTransport(**kwargs, gate=gate)
        await transport.start()
        listener = asyncio.create_task(transport.run())
        port = transport._server.servers[0].sockets[0].getsockname()[1]
    try:
        client = TaklerServiceClient(
            host="127.0.0.1",
            port=port,
            transport_name=kind,
            secret_file=str(client_key),
            single_timeout=3,
            retry_window=0,
        )
        yield server, flow, client, store, client_key
    finally:
        await transport.stop()
        if listener:
            await listener
        server.query_service.close()


async def wait_for(check, timeout=5):
    async with asyncio.timeout(timeout):
        while not check():
            await asyncio.sleep(0.01)


@pytest.mark.parametrize("kind", ["grpc", "http"])
def test_live_reader_has_separate_control_path_and_can_pause(
    tmp_path, kind, monkeypatch
):
    async def run():
        async with endpoint(tmp_path, kind) as (server, flow, client, store, key):
            events = []
            entered = threading.Event()
            release = threading.Event()
            request = MonitorConnection.request

            async def slow(self, document, timeout):
                if document.op == "chunk" and not entered.is_set():
                    entered.set()
                    while not release.is_set():
                        await asyncio.sleep(0.005)
                return await request(self, document, timeout)

            monkeypatch.setattr(MonitorConnection, "request", slow)
            reader = client.open_monitor(
                interval=0.05, on_update=lambda status, view: events.append(status)
            )
            service = server.query_service.monitors
            try:
                await wait_for(entered.is_set)
                assert reader.view is None and reader.status.state == "receiving"
                assert reader.status.pages and reader.status.records
                assert (await asyncio.to_thread(client.ping)) is not None
                assert not (await asyncio.to_thread(client.suspend, ["/f/t0003"])).flag
                assert reader.view is None
                release.set()
                view = await asyncio.to_thread(reader.wait_ready, 5)
                if not view.get("/f/t0003").suspended:
                    view = await asyncio.to_thread(reader.wait_next, view, 5)
                assert view.get("/f/t0003").suspended
                assert len(view.parameters("/f/t0000")["PAYLOAD"]["value"]) == 92000
                assert (await asyncio.to_thread(reader.refresh, 5)) is view
                reader.pause()
                await wait_for(
                    lambda: reader.status.state == "paused" and not service.readers
                )
                assert reader.status.stale and reader.status.paused_at
                flow.children[3].resume()
                server.version_store.flush()
                new = await asyncio.to_thread(reader.refresh, 5)
                assert (
                    not new.get("/f/t0003").suspended and view.get("/f/t0003").suspended
                )
                await wait_for(
                    lambda: reader.status.state == "paused" and not service.readers
                )
                reader.resume()
                await wait_for(
                    lambda: reader.status.state == "current" and reader.view is not new
                )
                assert reader.status.installations >= 4
                assert len(service.readers) == 1
                assert [s.sequence for s in events] == list(range(1, len(events) + 1))
            finally:
                release.set()
                await asyncio.to_thread(reader.close)
            assert not service.readers and not service.budget.retained
            assert reader.status.state == "closed" and reader.view is None
            assert (await asyncio.to_thread(client.ping)) is not None

    asyncio.run(run())


@pytest.mark.parametrize("kind", ["grpc", "http"])
@pytest.mark.parametrize("local", [False, True])
def test_permission_loss_clears_the_session(tmp_path, kind, local):
    async def run():
        async with endpoint(tmp_path, kind) as (server, flow, client, store, key):
            reader = client.open_monitor(interval=0.04)
            try:
                view = await asyncio.to_thread(reader.wait_ready, 5)
                assert len(view.nodes) == 6
                (key if local else store).write_text("test-rotated-operator\n")
                await wait_for(lambda: reader.status.state == "denied")
                assert (
                    reader.status.position is reader.view is None
                    and not reader.status.legacy
                )
                assert "test-one" not in repr(reader.status)
                with pytest.raises(PermissionDeniedError):
                    reader.refresh(0)
                with pytest.raises(PermissionDeniedError):
                    reader.wait_ready(0)
            finally:
                await asyncio.to_thread(reader.close)

    asyncio.run(run())


@pytest.mark.parametrize("kind", ["grpc", "http"])
def test_reader_without_scheduler_wheel(tmp_path, kind):
    async def run():
        async with endpoint(tmp_path, kind) as (server, flow, client, store, key):
            script = """
import sys
sys.modules['takler_core_native'] = None
from takler.client import TaklerServiceClient
client = TaklerServiceClient(host='127.0.0.1',port=int(sys.argv[1]),secret_file=sys.argv[2],transport_name=sys.argv[3])
with client.open_monitor(scope_path='/f',depth=1) as session:
    view = session.wait_ready(5)
    assert len(view.nodes) == 5 and view.get('/f/t0001').node_kind == 'task'
    assert 'takler.server.scheduler' not in sys.modules
    assert not sys.modules['takler_core_native']
"""
            proc = await asyncio.create_subprocess_exec(
                sys.executable,
                "-B",
                "-c",
                script,
                str(client.port),
                str(key),
                kind,
                cwd=Path(__file__).parents[3],
                stderr=asyncio.subprocess.PIPE,
            )
            try:
                _, err = await asyncio.wait_for(proc.communicate(), 10)
                assert proc.returncode == 0, err.decode()
            finally:
                if proc.returncode is None:
                    proc.kill()
                    await proc.wait()
            assert not server.query_service.monitors.readers

    asyncio.run(run())


@pytest.mark.parametrize("kind", ["grpc", "http"])
def test_close_during_real_page_transfer(tmp_path, kind, monkeypatch):
    from takler.server import monitor_codec
    import time

    entered = threading.Event()
    release = threading.Event()
    original = monitor_codec.build

    def hold(*args, **kwargs):
        entered.set()
        if not release.wait(8):
            raise TimeoutError("fixture")
        return original(*args, **kwargs)

    monkeypatch.setattr(monitor_codec, "build", hold)

    async def run():
        async with endpoint(tmp_path, kind) as (server, flow, client, store, key):
            reader = client.open_monitor()
            monitors = server.query_service.monitors
            try:
                await wait_for(entered.is_set)
                assert monitors.readers and reader.view is None
                started = time.monotonic()
                await asyncio.to_thread(reader.close)
                await wait_for(lambda: not monitors.readers, timeout=2)
                assert time.monotonic() - started < 5
                assert reader.view is None and not reader.status.installations
            finally:
                release.set()
                await asyncio.to_thread(reader.close)
            await wait_for(
                lambda: not monitors.builders.jobs and not monitors.budget.retained
            )

    asyncio.run(run())
