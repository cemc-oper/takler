"""Operator requests use a single attempt, including after a lost reply."""

from __future__ import annotations

from uuid import uuid4

import grpc

from takler.exceptions import (
    InvalidRequestError,
    PermissionDeniedError,
    ServerResponseError,
    TransportError,
)
from takler.protocol import recovery_v1 as wire
from takler.protocol.wire import WireError, is_json_content_type
from takler.server.protocol.takler_pb2 import RecoveryDocumentPayload
from takler.server.protocol.takler_pb2_grpc import TaklerRecoveryStub

from .grpc_transport import GrpcTransport
from .retry import CommandKind
from .transport import build_credential_pairs


def _grpc(transport, request, raw, credentials):
    stub = TaklerRecoveryStub(transport.channel)
    rpc = getattr(stub, wire.METHODS[request.op])
    try:
        return rpc(
            RecoveryDocumentPayload(json=raw),
            timeout=transport.single_timeout,
            metadata=credentials,
        ).json
    except grpc.RpcError as exc:
        if exc.code() == grpc.StatusCode.UNIMPLEMENTED:
            return wire.encode(wire.failure("unsupported"))
        if exc.code() in (
            grpc.StatusCode.UNAUTHENTICATED,
            grpc.StatusCode.PERMISSION_DENIED,
        ):
            raise PermissionDeniedError("recovery access denied") from None
        if exc.code() in (
            grpc.StatusCode.UNAVAILABLE,
            grpc.StatusCode.DEADLINE_EXCEEDED,
            grpc.StatusCode.CANCELLED,
        ):
            raise TransportError("no recovery reply") from None
        raise ServerResponseError("invalid recovery response") from None


def _http(transport, request, raw, credentials):
    import httpx

    try:
        with transport.client.stream(
            "POST",
            wire.PREFIX + request.op,
            content=raw,
            headers={
                **dict(credentials),
                "content-type": "application/json",
                "accept-encoding": "identity",
            },
            timeout=transport.single_timeout,
            follow_redirects=False,
        ) as response:
            if response.status_code in (404, 405):
                return wire.encode(wire.failure("unsupported"))
            if response.status_code in (401, 403):
                raise PermissionDeniedError("recovery access denied")
            if (
                response.status_code not in (200, 400, 413)
                or not is_json_content_type(response.headers.get("content-type", ""))
                or response.headers.get("content-encoding", "identity") != "identity"
            ):
                raise ServerResponseError("invalid recovery response")
            body = bytearray()
            for part in response.iter_raw():
                if len(part) + len(body) > wire.MAX_PAGE:
                    raise ServerResponseError("oversize recovery response")
                body.extend(part)
            if response.status_code != 200:
                wire.decode(bytes(body), request=False, expected="error")
            return bytes(body)
    except httpx.HTTPError:
        raise TransportError("no recovery reply") from None


class RecoveryClient:
    """Call a supported operation or return a versioned failure document.

    Preserve the operation ID before sending. After a timeout use
    operation(last_operation) to look up the outcome.
    """

    def __init__(self, transport):
        self.transport = transport
        self.last_operation = None

    def capabilities(self):
        return self.call("capabilities")

    def inspect(self, cursor=""):
        return self.call("inspect", cursor=cursor)

    def operation(self, operation):
        return self.call("operation", operation=operation)

    def resolve(self, **fields):
        return self.call("resolve", **fields)

    def confirm(self, **fields):
        return self.call("confirm", **fields)

    def cancel(self, *, instance, path, generation, attempt, reason, operation=None):
        """Request cancellation of exactly one attempt. Read `verified` before assuming exit."""
        return self.call(
            "cancel",
            instance=instance,
            path=path,
            generation=generation,
            attempt=attempt,
            reason=reason,
            operation=str(uuid4()) if operation is None else operation,
        )

    def call(self, name, **fields):
        if name in wire.WRITES:
            fields.setdefault("operation", str(uuid4()))
        if name == "capabilities":
            fields.setdefault("versions", [1])
        try:
            request = wire.REQUESTS[name](version=1, op=name, **fields)
            raw = wire.encode(request)
        except (TypeError, ValueError, KeyError):
            raise InvalidRequestError("invalid recovery request") from None
        operation = getattr(request, "operation", "")
        if name in wire.WRITES:
            self.last_operation = operation
        transport = self.transport
        if isinstance(transport, GrpcTransport):
            send = _grpc
        else:
            from .http_transport import HttpTransport

            if not isinstance(transport, HttpTransport):
                raise InvalidRequestError("recovery requires gRPC or HTTP")
            send = _http
        credentials = build_credential_pairs(CommandKind.CONTROL, transport.secret_file)
        try:
            transport.open()
            if name != "capabilities":
                hello = wire.Capabilities(version=1, op="capabilities", versions=[1])
                supported = wire.response_to(
                    hello, send(transport, hello, wire.encode(hello), credentials)
                )
                if isinstance(supported, wire.Failure):
                    return supported
                if supported.access != "operator":
                    return wire.failure("forbidden", operation)
                if name not in supported.operations:
                    return wire.failure(
                        "unsupported_backend" if name == "cancel" else "unsupported",
                        operation,
                    )
                if len(raw) > supported.request_bytes:
                    return wire.failure("oversize", operation)
                if (
                    getattr(
                        request,
                        "session",
                        getattr(request, "instance", supported.instance),
                    )
                    != supported.instance
                ):
                    return wire.failure("stale_session", operation)
            answer = send(transport, request, raw, credentials)
            reply = wire.response_to(request, answer)
            if isinstance(reply, wire.Inventory) and (
                reply.session != supported.instance
                or len(reply.entries) > supported.page_items
                or len(answer) > supported.page_bytes
                or (not request.cursor and reply.offset)
            ):
                raise WireError("unrelated_reply")
            return reply
        except WireError:
            raise ServerResponseError(
                "invalid recovery response"
                + (f" operation={operation}" if operation else "")
            ) from None
        except (TransportError, ServerResponseError, PermissionDeniedError) as exc:
            if operation:
                raise type(exc)(f"{exc} operation={operation}") from None
            raise
        finally:
            transport.close()
