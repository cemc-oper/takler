import asyncio

import httpx

from takler.protocol import monitor_v1 as m
from takler.server.auth import AuthGate, CredentialStore
from takler.server.connect_config import AuthMode
from takler.server.grpc_transport import GrpcTransport
from takler.server.handlers import CommandHandlers
from takler.server.http_transport import create_app
from takler.server.protocol.query_adapter import query_to_pb2
from tests.full_snapshot_fixtures import _service


def test_monitor_is_operator_only_before_document_parsing(tmp_path, monkeypatch):
    from takler.server import monitor

    calls = []
    original = monitor.dispatch

    async def recorded(scheduler, raw, **kwargs):
        calls.append(True)
        return await original(scheduler, raw, **kwargs)

    monkeypatch.setattr(monitor, "dispatch", recorded)
    secrets = tmp_path / "secrets"
    secrets.write_text("operator-test\n")
    scheduler, _ = _service()
    gate = AuthGate(
        auth_mode=AuthMode.ENABLED,
        credential_store=CredentialStore(secret_file=secrets),
    )
    app = create_app(CommandHandlers(scheduler), gate)

    async def exercise():
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app), base_url="http://test"
        ) as client:
            route = "/v1/query/monitor"
            assert (await client.post(route, content=b"invalid")).status_code == 401
            assert (
                await client.post(
                    route,
                    headers={"takler-secret": "denied", "takler-user": "alice"},
                    json={"op": "open"},
                )
            ).status_code == 403
            assert not calls
            headers = {"takler-secret": "operator-test", "takler-user": "alice"}
            for document, code in [
                ({"version": 1, "op": "capabilities"}, None),
                ({"version": 1, "op": "invalid"}, "invalid_request"),
                ({"version": 2, "op": "capabilities"}, "unsupported_version"),
            ]:
                response = await client.post(route, headers=headers, json=document)
                assert response.status_code == 200
                assert m.decode(response.content, request=False) == (
                    m.failure(code) if code else monitor.capabilities()
                )
            assert len(calls) == 3
        response = await GrpcTransport(scheduler).Monitor(
            query_to_pb2(b'{"version":1,"op":"capabilities"}'), None
        )
        assert m.decode(response.json, request=False) == monitor.capabilities()
        assert scheduler.query_changes.revision == 1
        scheduler.query_service.close()

    asyncio.run(exercise())
