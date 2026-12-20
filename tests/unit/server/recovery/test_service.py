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
async def listening(lab, transport, enabled=True, state="unknown", *, live=False):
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
    srv = lab.seed(state, live=live)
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
        await srv.checkpoint_manager.cancellations.stop()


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


def cancel_fields(lab, instance=None):
    return dict(
        instance=instance or lab.manager.instance,
        generation=lab.gen,
        attempt=lab.attempt,
        operation=str(uuid4()),
        path="/f/a",
        reason="operator text omitted from audit",
    )


async def wait_until(check):
    async with asyncio.timeout(8):
        while not check():
            await asyncio.sleep(0.02)


async def operation_stage(client, operation, *phases):
    async with asyncio.timeout(10):
        while True:
            result = await asyncio.to_thread(client.recovery.operation, operation)
            assert result.op == "result", result
            if result.phase in phases:
                return result
            await asyncio.sleep(0.02)


async def cancel_cli(client, lab, transport, name, expected=0, **fields):
    args = [part for key, value in fields.items() for part in ("--" + key, value)]
    env = {k: v for k, v in os.environ.items() if not k.startswith("TAKLER_")}
    env.update(
        TAKLER_TRANSPORT=transport,
        TAKLER_SECRET_FILE=str(lab.secret),
        TAKLER_HOST="127.0.0.1",
        TAKLER_PORT=str(client.port),
    )
    process = await asyncio.create_subprocess_exec(
        sys.executable,
        "-B",
        "-m",
        "takler.client",
        "recovery",
        name,
        *args,
        stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.PIPE,
        env=env,
    )
    stdout, stderr = await asyncio.wait_for(process.communicate(), timeout=15)
    assert process.returncode == expected, (stdout, stderr)
    assert b"private-original" not in stdout + stderr
    assert b"operator text" not in stdout + stderr
    return json.loads(stdout)


@pytest.mark.parametrize("transport", ["grpc", "http"])
def test_cancel_cli_distinguishes_acknowledgement_and_exit(lab, transport):
    from takler.server.recovery.cancellation import Target
    from takler.server.recovery.local import manage

    async def exercise():
        settings = lab.enable_cancellation()
        async with listening(lab, transport, state="submitted") as client:
            api = client.recovery
            call = asyncio.to_thread
            caps = await call(api.capabilities)
            assert caps.backend == "local" and "cancel" in caps.operations
            fields = cancel_fields(lab, caps.instance)
            with pytest.raises(InvalidRequestError):
                await call(api.cancel, **{**fields, "path": "/*"})
            assert (
                await call(api.cancel, **{**fields, "instance": str(uuid4())})
            ).code == "stale_session"
            for key in ("attempt", "generation"):
                assert (
                    await call(api.cancel, **{**fields, key: str(uuid4())})
                ).flag == 32
            lab.spawn(managed=True)
            lab.add("intent", "accepted", "started")
            lab.publish()
            assert (await call(api.cancel, **fields)).code == "unsupported_backend"
            assert not lab.manager.ledger.record.operations
            target = Target(fields["path"], lab.gen, lab.attempt)
            with manage(settings, target, lab.ticket, lab.process) as job:
                lab.users.write_text("revoked")
                with pytest.raises(PermissionDeniedError):
                    await call(api.cancel, **fields)
                lab.users.write_text(getpass.getuser())
                assert job.request() is None
                reply = await cancel_cli(client, lab, transport, "cancel", **fields)
                assert reply["phase"] == "registered" and not reply["verified"]
                operation = fields["operation"]
                assert reply["operation"] == operation
                await wait_until(job.request)
                assert job.request().operation == operation
                lost = await operation_stage(client, operation, "unknown")
                assert lost.code == "reply_unknown" and not lost.verified
                job.reply(job.request(), "accepted")
                accepted = await operation_stage(client, operation, "accepted")
                assert accepted.backend == "accepted" and not accepted.verified
                assert (
                    accepted.code == "awaiting_exit" and accepted.state == "submitted"
                )
                assert accepted == await call(api.cancel, **fields)
                assert (
                    await call(api.cancel, **{**fields, "reason": "changed"})
                ).code == "operation_conflict"
                assert (
                    await call(api.cancel, **{**fields, "operation": str(uuid4())})
                ).code == "already_pending"
                assert (
                    await cancel_cli(
                        client, lab, transport, "operation", operation=operation
                    )
                    == accepted.model_dump()
                )
                assert lab.process.poll() is None and lab.limit.value == 1
                local = await lab.server.recovery.local(
                    wire.GetOperation(op="operation", version=1, operation=operation)
                )
                assert local.code == "unknown_operation"
                assert (
                    len(list(lab.manager.cancellations.backend.root.glob("*.request")))
                    == 1
                )
                job.terminate(job.request())
                lab.process.wait(timeout=4)
                lab.add(job.exited())
                lab.publish()
                result = await operation_stage(client, operation, "settled")
                assert result.backend == "terminated" and result.state == "aborted"
                assert result.verified and result.snapshot and not lab.limit.value
                assert (
                    await cancel_cli(
                        client, lab, transport, "operation", operation=operation
                    )
                    == result.model_dump()
                )
                assert result == await call(api.cancel, **fields)
                check_audit(lab)
                raw = "".join(r.to_json_line() for r in lab.records)
                assert fields["reason"] not in raw
                assert result.operation in raw and result.backend in raw
                assert any(
                    r.command == "operation" and r.results[0].get("verified")
                    for r in lab.records
                )

    asyncio.run(exercise())


@pytest.mark.parametrize("transport", ["grpc", "http"])
def test_cancel_timeout_queries_generated_id_and_rejection_without_resend(
    lab, transport, monkeypatch
):
    from takler.server.recovery.cancellation import Target
    from takler.server.recovery.local import manage

    async def exercise():
        settings = lab.enable_cancellation()
        async with listening(lab, transport, state="submitted") as client:
            api = client.recovery
            lab.spawn(managed=True)
            lab.add("intent", "accepted", "started")
            lab.publish()
            fields = cancel_fields(lab)
            del fields["operation"]
            with manage(
                settings, Target("/f/a", lab.gen, lab.attempt), lab.ticket, lab.process
            ) as job:
                service = lab.manager.cancellations
                original = service.cancel
                wait = asyncio.Event()
                calls = []

                async def blocked(*args):
                    outcome = await original(*args)
                    calls.append(outcome.id)
                    await asyncio.wait_for(wait.wait(), 5)
                    return outcome

                monkeypatch.setattr(service, "cancel", blocked)
                client.transport.single_timeout = 0.4
                try:
                    with pytest.raises(TransportError, match="operation="):
                        await asyncio.to_thread(api.cancel, **fields)
                    operation = api.last_operation
                    assert calls == [operation]
                    client.transport.single_timeout = 4
                    await wait_until(job.request)
                    assert (
                        await operation_stage(client, operation, "unknown")
                    ).backend == "unknown"
                    job.reply(job.request(), "rejected")
                    result = await operation_stage(client, operation, "rejected")
                    assert (
                        result.flag == 33
                        and result.backend == "rejected"
                        and not result.verified
                    )
                finally:
                    wait.set()
                await lab.server.recovery.drain()
                assert (
                    await cancel_cli(
                        client, lab, transport, "operation", 1, operation=operation
                    )
                    == result.model_dump()
                )
                assert lab.process.poll() is None and lab.limit.value == 1
                assert not lab.server.bunch._cancellations
                assert (
                    calls == [operation]
                    and len(list(service.backend.root.glob("*.request"))) == 1
                )
                check_audit(lab)

    asyncio.run(exercise())


@pytest.mark.parametrize("transport", ["grpc", "http"])
@pytest.mark.parametrize("controlled", [False, True])
def test_unsupported_or_disabled_denies_remote_cancellation(lab, transport, controlled):
    async def exercise():
        if controlled:
            lab.enable_cancellation()
        async with listening(
            lab, transport, enabled=not controlled, state="submitted"
        ) as client:
            lab.add("intent")
            lab.publish()
            fields = cancel_fields(lab)
            api = client.recovery
            hello = await asyncio.to_thread(api.capabilities)
            assert hello.backend == "none" and "cancel" not in hello.operations
            result = await asyncio.to_thread(api.cancel, **fields)
            assert result.code == ("forbidden" if controlled else "unsupported_backend")
            assert not lab.manager.ledger.record.operations
            local = lab.server.recovery.local
            reply = await local(wire.Cancel(version=1, op="cancel", **fields))
            if controlled:
                assert reply.phase == "registered" and reply.backend == "not_sent"
                assert not reply.verified
                assert not list(
                    lab.manager.cancellations.backend.root.glob("*.request")
                )
            else:
                assert reply.code == "unsupported_backend"
            assert lab.limit.value == 1
            check_audit(lab)

    asyncio.run(exercise())


@pytest.mark.parametrize("transport", ["grpc", "http"])
def test_wait_and_monitor_closure_never_request_cancellation(lab, transport):
    from takler.client.results import ResultTarget, wait_for_result
    from takler.server.recovery.cancellation import Target
    from takler.server.recovery.local import manage

    async def exercise():
        settings = lab.enable_cancellation()
        async with listening(lab, transport, state="submitted", live=True) as client:
            lab.spawn(managed=True)
            lab.a.init(lab.job)
            lab.add("intent", "accepted", "started")
            lab.publish(fenced=False)
            target = ResultTarget(
                scope_path="/f",
                definition_generation=lab.gen,
                exits=("/f/a",),
                attempts={"/f/a": lab.attempt},
            )
            with manage(
                settings, Target("/f/a", lab.gen, lab.attempt), lab.ticket, lab.process
            ) as job:

                def observe():
                    with client.open_monitor(scope_path="/f") as reader:
                        assert (
                            reader.wait_ready(4).get("/f/a").attempt_id == lab.attempt
                        )
                    sample = wait_for_result(client, target, timeout=0.5, interval=0.05)
                    assert sample.status == "timeout" and sample.last

                    class Interrupted(Exception):
                        pass

                    def interrupt(_):
                        raise Interrupted

                    with pytest.raises(Interrupted):
                        wait_for_result(
                            client, target, timeout=3, on_progress=interrupt
                        )
                    client.transport.close()

                await asyncio.to_thread(observe)
                assert (
                    job.request() is None and not lab.manager.ledger.record.operations
                )
                assert not lab.server.scheduler.query_service.monitors.readers
                assert (
                    lab.a.attempt_id == lab.attempt
                    and lab.process.poll() is None
                    and lab.limit.value == 1
                )
                assert not any(r.command == "cancel" for r in lab.records)

    asyncio.run(exercise())


@pytest.mark.parametrize("transport", ["grpc", "http"])
def test_revoke_while_waiting_for_receiver_stops_the_initial_send(lab, transport):
    from takler.server.recovery.cancellation import Target
    from takler.server.recovery.local import manage

    async def exercise():
        settings = lab.enable_cancellation()
        async with listening(lab, transport, state="submitted") as client:
            lab.add("intent")
            lab.publish()
            api = client.recovery
            fields = cancel_fields(lab)
            op = await asyncio.to_thread(api.cancel, **fields)
            assert op.backend == "not_sent" and op.code == "awaiting_binding"
            lab.users.write_text("revoked")
            lab.spawn(managed=True)
            with manage(
                settings, Target("/f/a", lab.gen, lab.attempt), lab.ticket, lab.process
            ) as job:
                lab.add("accepted", "started")
                lab.publish()
                await wait_until(
                    lambda: (
                        lab.manager.cancellations.problems.get(op.operation)
                        == "forbidden"
                    )
                )
                with pytest.raises(PermissionDeniedError):
                    await asyncio.to_thread(api.operation, op.operation)
                assert (
                    job.request() is None
                    and lab.process.poll() is None
                    and lab.limit.value == 1
                )
                check_audit(lab)

    asyncio.run(exercise())
