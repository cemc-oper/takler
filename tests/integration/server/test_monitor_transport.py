"""Real HTTP and gRPC clients share the same protected writer and leases."""

import asyncio
from contextlib import asynccontextmanager
import threading
from unittest.mock import Mock

import grpc
import httpx
import pytest

from takler.protocol import monitor_v1 as wire
from takler.server import monitor_codec
from takler.server.auth import AuthGate, AuthInterceptor, CredentialStore
from takler.server.connect_config import AuthMode
from takler.server.grpc_transport import GrpcTransport
from takler.server.http_transport import HttpTransport
from takler.server.protocol.query_adapter import query_to_pb2
from takler.server.protocol.takler_pb2_grpc import TaklerQueryStub
from tests.full_snapshot_fixtures import _service
from tests.unit.server.test_monitor_pending import poll
from tests.unit.server.test_monitor_session import request
from tests.unit.server.test_monitor_transfer import close, confirm, drained, get, chunk

pytestmark = pytest.mark.integration

KEY = "synthetic-operator-alpha"
NEXT = "synthetic-operator-beta"


@asynccontextmanager
async def endpoints(directory):
    store = directory / "operators"
    store.write_text(KEY + "\n")
    audit = Mock()
    gate = AuthGate(
        auth_mode=AuthMode.ENABLED,
        credential_store=CredentialStore(secret_file=store),
        audit_logger=audit,
    )
    server, flow = _service(3, payload="wide!" * 50000)
    options = dict(scheduler=server, host="127.0.0.1", port=0, audit_logger=audit)
    rpc = GrpcTransport(**options, interceptors=[AuthInterceptor(gate=gate)])
    web = HttpTransport(**options, gate=gate)
    await rpc.start()
    await web.start()
    listener = asyncio.create_task(web.run())
    try:
        port = web._server.servers[0].sockets[0].getsockname()[1]
        async with (
            grpc.aio.insecure_channel(rpc.listen_address) as channel,
            httpx.AsyncClient(
                base_url=f"http://127.0.0.1:{port}",
                trust_env=False,
                timeout=5,
            ) as client,
        ):
            stub = TaklerQueryStub(channel)

            async def call(transport, document, user="alice", secret=KEY):
                credentials = (
                    (("takler-user", user), ("takler-secret", secret))
                    if secret
                    else (("takler-pass", "child-value"),)
                )
                data = (
                    document if isinstance(document, bytes) else wire.encode(document)
                )
                if transport == "http":
                    response = await client.post(
                        "/v1/query/monitor",
                        content=data,
                        headers={
                            "content-type": "application/json",
                            **dict(credentials),
                        },
                    )
                    if response.status_code in (401, 403):
                        assert secret is None or secret not in response.text
                        return "denied"
                    assert response.status_code == 200
                    raw = response.content
                else:
                    try:
                        result = await stub.Monitor(
                            query_to_pb2(data), metadata=credentials, timeout=5
                        )
                    except grpc.aio.AioRpcError as exc:
                        assert exc.code() in (
                            grpc.StatusCode.PERMISSION_DENIED,
                            grpc.StatusCode.UNAUTHENTICATED,
                        )
                        assert secret is None or secret not in exc.details()
                        return "denied"
                    raw = result.json
                return wire.decode(raw, request=False)

            yield server, flow, store, audit, call
    finally:
        server.query_service.close()
        await web.stop()
        await listener
        await rpc.stop()


@pytest.mark.parametrize("first,second", [("grpc", "http"), ("http", "grpc")])
def test_both_transports_share_lease_and_enforce_identity(tmp_path, first, second):
    async def exercise():
        async with endpoints(tmp_path) as (server, flow, store, audit, call):
            service = server.query_service.monitors
            req = request("private-ID")
            assert await call(first, req, secret=None) == "denied"
            assert await call(second, req, secret="wrong-secret") == "denied"
            assert not service.readers
            capabilities = wire.Capabilities(op="capabilities", version=1)
            assert await call(first, capabilities) == await call(second, capabilities)
            start = await call(first, req)
            assert start == await call(second, req)
            read = get(start)
            assert (
                await call(second, read, user="mallory")
            ).code == "permission_denied"
            outside = read.model_copy(update={"selection_hash": "1" * 64})
            assert (await call(second, outside)).code == "selection_changed"
            outside = read.model_copy(update={"session_id": "prior-service"})
            assert (await call(second, outside)).code == "session_changed"
            page = await call(second, read)
            assert page == await call(first, read)
            wide = await call(first, get(start, page.next_cursor))
            assert wide.blob
            for offset in range(0, wide.blob.size, wire.MAX_CHUNK_BYTES):
                part = chunk(start, wide.blob, offset)
                assert await call(first, part) == await call(second, part)
            last = await call(second, get(start, wide.next_cursor))
            receipt = confirm(start, last.proof)
            assert await call(second, receipt) == await call(first, receipt)
            flow.children[-1].suspend()
            target = await call(first, poll(start))
            update = await call(second, get(target))
            assert update.proof and target.source == start.target
            assert (await call(first, confirm(target, update.proof))).op == "acked"
            assert (await call(second, poll(target))).op == "unchanged"
            assert (await call(first, close(target))).op == "closed"
            with_other = await call(first, request("rotate"))
            store.write_text(NEXT + "\n")
            assert await call(second, get(with_other)) == "denied"
            assert (
                await call(first, get(with_other), secret=NEXT)
            ).code == "permission_denied"
            assert (
                await call(first, b'{"op":"bad-private-value"}', secret=NEXT)
            ).code == "invalid_request"
            trail = [
                entry.args[0].to_json_line() for entry in audit.record.call_args_list
            ]
            assert any("monitor_open" in text for text in trail) and any(
                "denied" in text for text in trail
            )
            for private in (
                KEY,
                NEXT,
                "child-value",
                "wrong-secret",
                "bad-private-value",
                start.cursor,
                start.monitor_id,
                start.batch_id,
                req.request_id,
                wide.blob.blob_id,
                "wide!",
            ):
                assert all(private not in text for text in trail)

    asyncio.run(exercise())


@pytest.mark.parametrize("transport", ["http", "grpc"])
@pytest.mark.parametrize("effect", ["rotate", "disconnect", "timeout"])
def test_inflight_revocation_and_cancellation(tmp_path, monkeypatch, transport, effect):
    async def exercise():
        async with endpoints(tmp_path) as (server, flow, store, audit, call):
            service = server.query_service.monitors
            started = threading.Event()
            release = threading.Event()
            actual = monitor_codec.build

            def blocked(*args, **kwargs):
                started.set()
                while not release.wait(0.005):
                    if kwargs["cancelled"].is_set():
                        raise monitor_codec.BuildFailure("cancelled")
                return actual(*args, **kwargs)

            monkeypatch.setattr(monitor_codec, "build", blocked)
            header = await call(transport, request())
            if effect == "timeout":
                monkeypatch.setattr(wire, "REQUEST_SECONDS", 0.2)
            pending = asyncio.create_task(call(transport, get(header)))
            try:
                assert await asyncio.to_thread(started.wait, 2)
                if effect == "rotate":
                    store.write_text(NEXT + "\n")
                    release.set()
                    assert (await pending).code == "permission_denied"
                elif effect == "timeout":
                    assert (await pending).code == "cancelled"
                else:
                    pending.cancel()
                    with pytest.raises(asyncio.CancelledError):
                        await pending
                async with asyncio.timeout(4):
                    while service.readers:
                        await asyncio.sleep(0.005)
                await drained(service)
                results = [record.args[0] for record in audit.record.call_args_list]
                assert any(
                    item.reason
                    == ("permission_denied" if effect == "rotate" else "cancelled")
                    for item in results
                )
            finally:
                release.set()
                await asyncio.gather(pending, return_exceptions=True)

    asyncio.run(exercise())
