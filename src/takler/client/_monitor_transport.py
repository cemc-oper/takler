"""An independent, cancellable connection for a single monitor worker."""

from __future__ import annotations

import asyncio
from hashlib import sha256
import json

import grpc

from takler.client.grpc_transport import (
    GrpcTransport,
    SSL_TARGET_NAME_OVERRIDE_OPTION,
    build_channel_credentials,
)
from takler.client.retry import CommandKind
from takler.client.transport import build_credential_pairs
from takler.exceptions import (
    InvalidRequestError,
    PermissionDeniedError,
    QueryResponseError,
    ServerResponseError,
    TransportError,
)
from takler.protocol import monitor_v1 as wire
from takler.protocol.query_v1 import (
    CapabilitiesRequest,
    decode_query_document,
    encode_query_document,
)
from takler.protocol.wire import WireError, is_json_content_type
from takler.server.protocol.takler_pb2 import QueryDocumentPayload
from takler.server.protocol.takler_pb2_grpc import TaklerQueryStub


class _MissingMethod(Exception):
    pass


class LegacyServer(QueryResponseError):
    """Only emitted after a missing new endpoint and a valid v1 reply."""

    def __init__(self):
        super().__init__("unsupported_capability", "legacy query service")


class MonitorConnection:
    def __init__(self, transport):
        self.grpc = isinstance(transport, GrpcTransport)
        if not self.grpc:
            from .http_transport import HttpTransport

            if not isinstance(transport, HttpTransport):
                raise InvalidRequestError(
                    "monitoring requires a gRPC or HTTP transport"
                )
        self.address = transport.listen_address
        self.ca_file = transport.ca_file
        self.server_name = transport.server_name
        self.secret_file = transport.secret_file
        self.identity = None
        self.client = self.stub = None

    def _credentials(self):
        pairs = build_credential_pairs(CommandKind.QUERY, self.secret_file)
        identity = sha256(json.dumps(pairs).encode()).digest()
        if self.identity is not None and identity != self.identity:
            raise PermissionDeniedError("monitor credentials changed")
        self.identity = identity
        return pairs

    async def _rpc(self, data, pairs, timeout, legacy):
        if self.client is None:
            options = [
                ("grpc.enable_retries", 0),
                ("grpc.max_receive_message_length", wire.MAX_PAGE_BYTES + 64),
            ]
            credentials = build_channel_credentials(self.ca_file)
            if credentials is None:
                self.client = grpc.aio.insecure_channel(self.address, options=options)
            else:
                if self.server_name and self.server_name.strip():
                    options.append(
                        (SSL_TARGET_NAME_OVERRIDE_OPTION, self.server_name.strip())
                    )
                self.client = grpc.aio.secure_channel(
                    self.address, credentials, options=options
                )
            self.stub = TaklerQueryStub(self.client)
        method = self.stub.GetCapabilities if legacy else self.stub.Monitor
        try:
            return (
                await method(
                    QueryDocumentPayload(json=data), timeout=timeout, metadata=pairs
                )
            ).json
        except grpc.RpcError as exc:
            code = exc.code()
            if code == grpc.StatusCode.UNIMPLEMENTED:
                raise _MissingMethod from None
            if code in (
                grpc.StatusCode.UNAUTHENTICATED,
                grpc.StatusCode.PERMISSION_DENIED,
            ):
                raise PermissionDeniedError("monitor access denied") from None
            if code == grpc.StatusCode.RESOURCE_EXHAUSTED:
                raise QueryResponseError("resource_exhausted") from None
            if code not in (
                grpc.StatusCode.UNAVAILABLE,
                grpc.StatusCode.DEADLINE_EXCEEDED,
                grpc.StatusCode.CANCELLED,
            ):
                raise ServerResponseError("monitor RPC failed") from None
            raise TransportError("monitor RPC interrupted") from None

    async def _http(self, data, pairs, timeout, legacy):
        import httpx
        from .http_transport import _build_ssl_context

        if self.client is None:
            secure = self.ca_file and self.ca_file.strip()
            scheme = "https" if secure else "http"
            self.client = httpx.AsyncClient(
                base_url=f"{scheme}://{self.address}",
                verify=_build_ssl_context(self.ca_file) if secure else True,
            )
        path = "/v1/query/capabilities" if legacy else "/v1/query/monitor"
        headers = dict(pairs)
        headers.update(
            {"content-type": "application/json", "accept-encoding": "identity"}
        )
        try:
            async with self.client.stream(
                "POST", path, content=data, headers=headers, timeout=timeout
            ) as response:
                status = response.status_code
                if status == 404:
                    raise _MissingMethod
                if status in (401, 403):
                    raise PermissionDeniedError("monitor access denied")
                if status in (408, 502, 503, 504):
                    raise TransportError("monitor HTTP interrupted")
                if status != 200 or not is_json_content_type(
                    response.headers.get("content-type", "")
                ):
                    raise ServerResponseError("invalid monitor HTTP response")
                result = bytearray()
                async for chunk in response.aiter_raw():
                    if len(result) + len(chunk) > wire.MAX_PAGE_BYTES:
                        raise ServerResponseError("oversized monitor HTTP response")
                    result.extend(chunk)
                return bytes(result)
        except httpx.TransportError:
            raise TransportError("monitor HTTP interrupted") from None

    async def request(self, document, timeout):
        channel = self._rpc if self.grpc else self._http
        pairs = self._credentials()
        try:
            async with asyncio.timeout(timeout):
                try:
                    raw = await channel(wire.encode(document), pairs, timeout, False)
                except _MissingMethod:
                    if not isinstance(document, wire.Capabilities):
                        raise ServerResponseError(
                            "monitor endpoint disappeared"
                        ) from None
                    probe = CapabilitiesRequest(
                        kind="capabilities_request", schema_version=1
                    )
                    raw = await channel(
                        encode_query_document(probe), pairs, timeout, True
                    )
                    reply = decode_query_document(raw, expected="capabilities")
                    if reply.kind != "capabilities":
                        raise ServerResponseError("invalid legacy capabilities")
                    self._credentials()
                    raise LegacyServer from None
            self._credentials()
            return wire.decode(raw, request=False)
        except _MissingMethod:
            raise ServerResponseError("unrecognized query service") from None
        except TimeoutError:
            raise TransportError("monitor request timed out") from None
        except WireError as exc:
            if str(exc) == "unsupported_version":
                raise QueryResponseError("unsupported_version") from None
            raise ServerResponseError("invalid monitor response") from None

    async def close(self):
        client, self.client, self.stub = self.client, None, None
        if client is not None:
            if self.grpc:
                await client.close()
            else:
                await client.aclose()
