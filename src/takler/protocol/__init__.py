"""The transport-neutral protocol model of takler.

This package defines the seventeen commands as pydantic DTOs
(:mod:`takler.protocol.commands`) and the envelope that carries them
(:mod:`takler.protocol.envelope`). It is the one protocol definition both
transports -- gRPC and HTTP -- and both sides -- server and client -- are
built against. See the module docstrings for the layering rules.
"""

from .names import Command

__all__ = [
    "PROTOCOL_VERSION",
    "Command",
    "ForceState",
    "DepType",
    "ProtocolModel",
    "ChildCommand",
    "InitCommand",
    "CompleteCommand",
    "AbortCommand",
    "EventCommand",
    "MeterCommand",
    "NodePathsCommand",
    "RequeueCommand",
    "SuspendCommand",
    "ResumeCommand",
    "RunCommand",
    "ForceCommand",
    "FreeDepCommand",
    "LoadCommand",
    "ReplaceCommand",
    "BeginCommand",
    "PingRequest",
    "CoroutineRequest",
    "ServiceResponse",
    "BatchResponse",
    "BatchItemResult",
    "BATCH_COMMANDS",
    "PingResponse",
    "Coroutine",
    "CoroutineResponse",
    "REQUEST_TYPE_BY_COMMAND",
    "RESPONSE_TYPE_BY_COMMAND",
    "AuthInfo",
    "Envelope",
]


def __getattr__(name):
    """Leave the request and envelope models unloaded until needed."""
    if name not in __all__:
        raise AttributeError(name)
    if name in {"PROTOCOL_VERSION", "AuthInfo", "Envelope"}:
        from . import envelope as source
    else:
        from . import commands as source
    value = getattr(source, name)
    globals()[name] = value
    return value


def __dir__():
    return sorted(set(globals()) | set(__all__))
