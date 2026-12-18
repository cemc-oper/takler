"""Shared entry point for authenticated monitor requests."""

from takler.protocol.monitor_v1 import decode, encode, failure
from takler.protocol.wire import WireError


async def dispatch(scheduler, raw: bytes) -> bytes:
    try:
        decode(raw, request=True)
    except WireError as exc:
        code = (
            "unsupported_version"
            if str(exc) == "unsupported_version"
            else "invalid_request"
        )
        return encode(failure(code))
    return encode(failure("unsupported_capability"))
