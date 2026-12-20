"""The same operator, client and identity checks through two real listeners."""

import asyncio
from contextlib import asynccontextmanager
import getpass
import json
import os
import sys
from uuid import uuid4

import pytest

from takler.client import TaklerServiceClient
from takler.exceptions import PermissionDeniedError, TransportError, InvalidRequestError
from takler.protocol import recovery_v1 as wire
from takler.server.connect_config import HttpSettings, SecuritySettings


@asynccontextmanager
async def listening(lab, transport, enabled=True, state="unknown"):
    if transport == "http":
        pytest.importorskip("fastapi")
        pytest.importorskip("httpx")
        lab.config.server.http = HttpSettings(host="127.0.0.1", port="0")
    lab.config.server.address.port = "0"
    lab.secret = lab.root / "secret"
    lab.secret.write_text("private-original")
    lab.secret.chmod(0o600)
    lab.users = lab.root / "operators"
    lab.users.write_text(getpass.getuser())
    lab.config.security = SecuritySettings(
        auth_mode="enabled" if enabled else "disabled",
        operator_secret_file=str(lab.secret),
        operator_whitelist_file=str(lab.users),
    )
    lab.records = []
    srv = lab.seed(state)
    srv.audit_logger.record = lab.records.append
    channel = getattr(srv, transport + "_transport")
    channel.host = "127.0.0.1"
    channel.port = 0
    await channel.start()
    try:
        port = (
            channel.port
            if transport == "grpc"
            else channel._server.servers[0].sockets[0].getsockname()[1]
        )
        client = TaklerServiceClient(
            host="127.0.0.1",
            port=port,
            transport_name=transport,
            secret_file=str(lab.secret),
            retry_window=0,
            single_timeout=5,
        )
        yield client
    finally:
        await channel.stop()
        await srv.recovery.drain()


def resolve(view):
    (item,) = view.entries
    return dict(
        operation=str(uuid4()),
        session=view.session,
        revision=view.revision,
        item=item.item,
        proof=item.evidence,
        action=item.action,
    )


def confirm(view):
    return dict(
        operation=str(uuid4()),
        session=view.session,
        revision=view.revision,
        manifest=view.manifest,
        evidence=view.evidence,
    )


def check_audit(lab):
    records = lab.records
    raw = [r.to_json_line() for r in records]
    assert any(r.event == "recovery" for r in records)
    for private in (
        "private-original",
        "private-rotated!",
        lab.ticket,
        str(lab.file),
        "cycle-00Z/1",
        "lost response",
    ):
        assert private not in str(raw)


@pytest.mark.parametrize("transport", ["grpc", "http"])
def test_operator_and_rotation(lab, transport):
    async def exercise():
        async with listening(lab, transport) as client:
            lab.add("intent", "not_started")
            lab.publish()
            api = client.recovery
            call = asyncio.to_thread
            caps = await call(api.capabilities)
            assert caps.operations == list(wire.BASE_OPERATIONS)
            ops = lab.manager.operations_file
            saved = (ops.read_bytes(), lab.path.read_bytes())
            view = await call(api.inspect)
            assert view.unresolved == 1 and view.session == caps.instance
            assert (ops.read_bytes(), lab.path.read_bytes()) == saved
            args = resolve(view)
            with pytest.raises(InvalidRequestError):
                await call(api.resolve, **{**args, "item": "*"})
            lab.users.write_text("other-operator")
            with pytest.raises(PermissionDeniedError):
                await call(api.resolve, **args)
            lab.users.write_text(getpass.getuser())
            client.transport.secret_file = None
            with pytest.raises(PermissionDeniedError):
                await call(api.inspect)
            client.transport.secret_file = str(lab.secret)
            assert (ops.read_bytes(), lab.path.read_bytes()) == saved
            first = await call(api.resolve, **args)
            assert (
                first.verified
                and first.state == "aborted"
                and api.last_operation == first.operation
            )
            assert (
                first
                == await call(api.resolve, **args)
                == await call(api.operation, first.operation)
            )
            conflict = await call(api.resolve, **{**args, "action": "abort"})
            assert conflict.code == "operation_conflict"
            view = await call(api.inspect)
            assert not view.unresolved
            approved = await call(api.confirm, **confirm(view))
            assert approved.phase == "approved" and (await call(api.inspect)).approved
            assert lab.server.bunch.recovery_held
            old = lab.secret.stat()
            replacement = lab.root / "replacement"
            replacement.write_text("private-rotated!")
            replacement.chmod(0o600)
            os.utime(replacement, ns=(old.st_atime_ns, old.st_mtime_ns))
            replacement.replace(lab.secret)
            assert lab.secret.stat().st_size == old.st_size
            assert (await call(client.server_resume)).flag == 33
            assert lab.server.bunch.recovery_held
            assert not (await call(api.inspect)).approved
            assert (
                await call(api.confirm, **confirm(await call(api.inspect)))
            ).verified
            assert (await call(client.server_resume)).flag == 0
            assert (await call(api.inspect)).code == "not_recovering"
            assert await call(api.operation, first.operation) == first
            assert any(r.event == "denied" for r in lab.records)
            assert any(
                r.command == "resolve" and r.results[0].get("after") == "aborted"
                for r in lab.records
            )
            check_audit(lab)

    asyncio.run(exercise())


@pytest.mark.parametrize("transport", ["grpc", "http"])
def test_lost_reply_lookup_and_no_retransmission(lab, transport, monkeypatch):
    async def exercise():
        async with listening(lab, transport) as client:
            lab.add("intent", "not_started")
            lab.publish()
            api = client.recovery
            view = await asyncio.to_thread(api.inspect)
            args = resolve(view)
            del args["operation"]
            original = lab.manager.publish_reconciled
            started = asyncio.Event()
            proceed = asyncio.Event()
            calls = []

            async def slow():
                calls.append(1)
                started.set()
                await asyncio.wait_for(proceed.wait(), 4)
                return await original()

            monkeypatch.setattr(lab.manager, "publish_reconciled", slow)
            client.transport.single_timeout = 0.4
            try:
                with pytest.raises(TransportError, match="operation="):
                    await asyncio.to_thread(api.resolve, **args)
                assert started.is_set()
                command = api.last_operation
                pending = await asyncio.to_thread(api.operation, command)
                assert pending.phase == "pending" and not pending.verified
                busy = await asyncio.to_thread(api.resolve, **args)
                assert busy.code == "operation_busy"
            finally:
                proceed.set()
            await lab.server.recovery.drain()
            client.transport.single_timeout = 5
            result = await asyncio.to_thread(api.operation, command)
            assert result.verified and result.state == "aborted" and calls == [1]
            check_audit(lab)

    asyncio.run(exercise())


@pytest.mark.parametrize("transport", ["grpc", "http"])
def test_only_host_can_release_with_auth_disabled(lab, transport):
    async def exercise():
        async with listening(lab, transport, enabled=False, state="queued") as client:
            lab.publish()
            api = client.recovery
            assert (await asyncio.to_thread(api.capabilities)).access == "disabled"
            assert (await asyncio.to_thread(api.inspect)).flag == 43
            local = lab.server.recovery.local
            view = await local(wire.Inspect(version=1, op="inspect"))
            assert not view.unresolved
            assert (
                await local(wire.Confirm(version=1, op="confirm", **confirm(view)))
            ).verified
            assert (await asyncio.to_thread(client.server_resume)).flag == 33
            assert (await lab.server.recovery.resume_local()).flag == 0
            check_audit(lab)

    asyncio.run(exercise())


@pytest.mark.parametrize("transport", ["grpc", "http"])
def test_cursor_expiry_revision_change_and_python_cli(lab, transport, monkeypatch):
    async def exercise():
        async with listening(lab, transport, state="queued") as client:
            monkeypatch.setattr(wire, "MAX_ITEMS", 1)
            for i in range(2):
                lab.add(
                    "intent",
                    path=f"/absent/{i}",
                    ticket=str(uuid4()),
                    attempt=str(uuid4()),
                )
            lab.publish()
            call = asyncio.to_thread
            api = client.recovery
            initial = await call(api.inspect)
            assert initial.total == 2 and len(initial.entries) == 1
            last = await call(api.inspect, initial.next_cursor)
            assert (
                last.offset == 1
                and last.next_cursor == ""
                and initial.revision == last.revision
            )
            assert (
                await call(api.inspect, initial.next_cursor + "x")
            ).code == "invalid_cursor"
            with monkeypatch.context() as patch:
                patch.setattr("takler.server.recovery.service.CURSOR_SECONDS", 0)
                expired = await call(api.inspect)
                assert (
                    await call(api.inspect, expired.next_cursor)
                ).code == "invalid_cursor"
            lab.users.write_text(getpass.getuser() + "\nadditional")
            assert (
                await call(api.inspect, initial.next_cursor)
            ).code == "invalid_cursor"
            refreshed = await call(api.inspect)
            lab.add(
                "intent", path="/absent/2", ticket=str(uuid4()), attempt=str(uuid4())
            )
            lab.publish()
            assert (
                await call(api.inspect, refreshed.next_cursor)
            ).code == "invalid_cursor"
            env = {k: v for k, v in os.environ.items() if not k.startswith("TAKLER_")}
            env.update(
                TAKLER_TRANSPORT=transport,
                TAKLER_SECRET_FILE=str(lab.secret),
                TAKLER_HOST="127.0.0.1",
                TAKLER_PORT=str(client.port),
            )

            async def run(*args):
                proc = await asyncio.create_subprocess_exec(
                    sys.executable,
                    "-B",
                    "-m",
                    "takler.client",
                    "recovery",
                    *args,
                    stdout=asyncio.subprocess.PIPE,
                    stderr=asyncio.subprocess.PIPE,
                    env=env,
                )
                stdout, stderr = await asyncio.wait_for(proc.communicate(), 15)
                assert b"private-original" not in stdout + stderr
                return proc.returncode, stdout, stderr

            rc, out, err = await run("inspect")
            assert rc == 0, err
            assert json.loads(out)["total"] == 3
            rc, out, err = await run("operation", "--operation", str(uuid4()))
            assert rc == 1 and json.loads(out)["code"] == "unknown_operation"
            rc, out, err = await run("confirm", "--session", "*")
            assert rc == 1 and not out
            check_audit(lab)

    asyncio.run(exercise())


def test_competing_inspection_does_not_change_approval(lab, monkeypatch):
    async def exercise():
        srv = lab.seed("queued")
        lab.publish()
        local = srv.recovery.local
        request = wire.Inspect(version=1, op="inspect")
        view = await local(request)
        assert (
            await local(wire.Confirm(version=1, op="confirm", **confirm(view)))
        ).verified
        original = lab.manager.receipt_history
        entered = asyncio.Event()
        release = asyncio.Event()

        async def blocked():
            entered.set()
            await release.wait()
            return await original()

        monkeypatch.setattr(lab.manager, "receipt_history", blocked)
        reader = asyncio.create_task(local(request))
        await asyncio.wait_for(entered.wait(), 2)
        try:
            assert (await local(request)).code == "source_busy"
        finally:
            release.set()
        assert (await reader).approved
        assert (await local(request)).approved

    asyncio.run(exercise())


def test_service_rejects_oversize_unrelated_and_malformed_and_audits_reason(lab):
    service = lab.seed("queued").recovery
    records = []
    service.audit.record = records.append
    for raw, code in [
        (b" " * (wire.MAX_REQUEST + 1), "oversize"),
        (b'{"op":"inspect","version":2}', "unsupported_version"),
        (b'{"op":"capabilities","version":1,"versions":[1]}', "invalid_request"),
        (b"raw invalid external reference", "invalid_request"),
    ]:
        reply = asyncio.run(service.dispatch(raw, "inspect", local=True))
        assert reply.code == code and records[-1].reason == code
        assert "raw invalid" not in records[-1].to_json_line()
