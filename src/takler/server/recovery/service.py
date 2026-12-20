"""One authenticated operator boundary for both transports and the embedded host."""

from __future__ import annotations

import asyncio
from dataclasses import asdict
from datetime import datetime, timezone
import hmac
import os
import secrets
import time

from takler.protocol import recovery_v1 as wire
from takler.protocol.wire import WireError
from ..audit import AuditRecord, audit_peer, audit_timestamp
from ..auth import get_call_credentials, sanitize_echoed_value
from ..connect_config import AuthMode
from .control import Authority
from .cancellation import disposition
from .storage import EvidenceError, digest, encode, require

CURSOR_SECONDS = 60


def result(op, issue=None):
    backend, code = disposition(op) if op.kind == "cancel" else ("none", op.phase)
    return wire.Result(
        version=1,
        op="result",
        operation=op.id,
        session=op.session,
        kind=op.kind,
        flag=op.flag,
        phase=op.phase,
        backend=backend,
        state=op.after or op.before or "",
        verified=bool(op.snapshot),
        snapshot=op.snapshot or "",
        code=issue or code,
    )


class RecoveryService:
    def __init__(self, manager, gate, audit):
        self.manager = manager
        self.gate = gate
        self.audit = audit
        self._key = secrets.token_bytes(32)
        self._writing = None
        self._reading = None

    def remote_authority(self):
        if self.gate.auth_mode is not AuthMode.ENABLED:
            return None
        creds = get_call_credentials()
        store = self.gate.credential_store
        if store.authorize_operator(creds.secret, creds.user) is not None:
            return None
        policy = store.loaded_policy
        return Authority(
            "operator/" + creds.user,
            lambda: (
                self.gate.auth_mode is AuthMode.ENABLED
                and store.loaded_policy == policy
            ),
            digest(policy),
            lambda: store.policy_matches(policy),
        )

    @staticmethod
    def _host():
        uid = os.geteuid()
        return Authority(f"local/{uid}", lambda: os.geteuid() == uid)

    async def local(self, document):
        """Only a host holding this object can select the local authority."""
        return await self.dispatch(wire.encode(document), document.op, local=True)

    async def resume_local(self):
        auth = self._host()
        response = await self.manager.recovery.resume(auth)
        self._audit(auth, "server_resume", "local", None, response)
        return response

    def _audit(self, auth, name, peer, command, reply):
        flag = getattr(reply, "flag", 0)
        details = dict(session=self.manager.instance)
        for key in (
            "session",
            "operation",
            "revision",
            "proof",
            "evidence",
            "manifest",
            "item",
            "attempt",
            "generation",
            "action",
        ):
            value = getattr(command, key, "")
            if value:
                details[key] = value
        if isinstance(reply, wire.Inventory):
            details.update(
                revision=reply.revision,
                evidence=reply.evidence,
                unresolved=reply.unresolved,
            )
        if isinstance(reply, wire.Result):
            details.update(phase=reply.phase, state=reply.state, session=reply.session)
            try:
                recorded = self.manager.recovery.operation(auth, reply.operation)
                details.update(before=recorded.before, after=recorded.after)
                if recorded.kind == "cancel":
                    details.update(
                        generation=recorded.generation,
                        attempt=recorded.attempt,
                        revision=recorded.revision,
                        proof=recorded.proof,
                        backend=reply.backend,
                        verified=reply.verified,
                        child=recorded.child,
                    )
            except EvidenceError:
                pass
        user = auth.principal if auth else "unauthenticated"
        self.audit.record(
            AuditRecord(
                timestamp=audit_timestamp(),
                event="recovery",
                command=name,
                user=sanitize_echoed_value(user, get_call_credentials()),
                peer=audit_peer(peer),
                target=[details[k] for k in ("item", "attempt") if k in details],
                outcome="error" if flag else "success",
                error_code=flag,
                reason=getattr(reply, "code", None),
                results=[details],
            )
        )

    def _cursor(self, auth, view, approved, offset, expires):
        fields = [auth.owner, auth.policy, view.identifier, approved, offset, expires]
        mac = hmac.digest(self._key, encode(fields), "sha256").hex()
        return f"{offset}.{expires}.{mac}"

    def _page(self, auth, view, approved, cursor):
        m = self.manager
        offset = 0
        now = int(time.monotonic())
        expires = now + CURSOR_SECONDS
        if cursor:
            try:
                start, end, _ = cursor.split(".")
                offset, expires = int(start), int(end)
            except ValueError:
                raise EvidenceError("invalid_cursor") from None
            require(
                0 < offset < len(view.entries)
                and now < expires
                and hmac.compare_digest(
                    self._cursor(auth, view, approved, offset, expires), cursor
                ),
                "invalid_cursor",
            )
        source = view.source
        saved = datetime.fromisoformat(source.saved_at).astimezone(timezone.utc)
        selected = wire.Selection(
            source=source.source,
            reason=source.reason,
            sha256=source.sha256,
            saved_at=saved.isoformat().replace("+00:00", "Z"),
        )
        earliest = m.ledger.record.earliest if m.ledger else None
        entries = [
            wire.Item(**asdict(e))
            for e in view.entries[offset : offset + wire.MAX_ITEMS]
        ]
        while True:
            stop = offset + len(entries)
            page = wire.Inventory(
                version=1,
                op="inventory",
                session=source.session,
                revision=view.revision,
                manifest=view.identifier,
                evidence=view.evidence,
                selected=selected,
                scope=m.ledger.scope if m.ledger else "",
                earliest=earliest.sha256 if earliest else "",
                first=1,
                through=view.through,
                approved=approved,
                unresolved=view.unresolved,
                issues=list(view.issues),
                total=len(view.entries),
                offset=offset,
                entries=entries,
                next_cursor=self._cursor(auth, view, approved, stop, expires)
                if stop < len(view.entries)
                else "",
            )
            if len(page.model_dump_json().encode()) <= wire.MAX_PAGE:
                return page
            require(len(entries) > 1, "oversize")
            entries = entries[: len(entries) // 2]

    async def _execute(self, command, auth, local):
        m = self.manager
        control = m.recovery
        if isinstance(command, wire.Capabilities):
            operations = list(wire.BASE_OPERATIONS) if auth else ["capabilities"]
            can_cancel = (
                auth is not None
                and m.cancellations.backend is not None
                and m.ledger is not None
                and not m.ledger.issue
            )
            if can_cancel:
                operations.append("cancel")
            return wire.Supported(
                version=1,
                op="supported",
                instance=m.instance,
                operations=operations,
                access="local" if local else "operator" if auth else "disabled",
                backend="local" if can_cancel else "none",
                request_bytes=wire.MAX_REQUEST,
                page_bytes=wire.MAX_PAGE,
                page_items=wire.MAX_ITEMS,
            )
        require(auth is not None, "forbidden")
        auth.check()
        if isinstance(command, wire.Inspect):
            require(
                m.bunch.recovery_held and m.reconciliation is not None, "not_recovering"
            )
            view = await m.inspect_recovery()
            await auth.refresh()
            require(control is m.recovery and m.bunch.recovery_held, "stale_session")
            return self._page(auth, view, control.observe(view), command.cursor)
        if isinstance(command, wire.GetOperation):
            recorded = await m.cancellations.lookup(auth, command.operation)
            return result(recorded, m.cancellations.problems.get(recorded.id))
        if isinstance(command, wire.Cancel):
            recorded = await m.cancellations.cancel(auth, command)
            return result(recorded, m.cancellations.problems.get(recorded.id))
        fields = command.model_dump(exclude={"op", "version"})
        decide = (
            control.confirm if isinstance(command, wire.Confirm) else control.resolve
        )
        return result(await decide(auth, **fields))

    async def _handle(self, command, name, auth, peer, local):
        try:
            reply = await self._execute(command, auth, local)
        except EvidenceError as exc:
            reply = wire.failure(exc.code, getattr(command, "operation", ""))
        except Exception:
            # Never expose validation errors containing private executor fields.
            reply = wire.failure("internal_error", getattr(command, "operation", ""))
        self._audit(auth, name, peer, command, reply)
        return reply

    async def dispatch(self, raw, name, peer=None, *, local=False):
        auth = self._host() if local else self.remote_authority()
        if local:
            peer = "local"
        try:
            command = wire.decode(raw, request=True, expected=name)
        except WireError as exc:
            reply = wire.failure(str(exc))
            self._audit(auth, name, peer, None, reply)
            return reply
        if auth is None or name == "capabilities":
            return await self._handle(command, name, auth, peer, local)
        if name not in wire.WRITES:
            if self._reading is not None and not self._reading.done():
                reply = wire.failure("source_busy", getattr(command, "operation", ""))
                self._audit(auth, name, peer, command, reply)
                return reply
            self._reading = asyncio.create_task(
                self._handle(command, name, auth, peer, local)
            )
            return await asyncio.shield(self._reading)
        # A disconnected operator must not cancel a durable decision halfway
        # through a write. There is one slot, with no queue of stale decisions.
        if self._writing is not None and not self._writing.done():
            reply = wire.failure("operation_busy", command.operation)
            self._audit(auth, name, peer, command, reply)
            return reply
        self._writing = asyncio.create_task(
            self._handle(command, name, auth, peer, local)
        )
        return await asyncio.shield(self._writing)

    async def drain(self):
        for task in (self._writing, self._reading):
            if task is not None:
                await asyncio.shield(task)
