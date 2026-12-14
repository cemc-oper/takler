"""Takler's own exception hierarchy.

All exceptions raised deliberately by takler derive from :class:`TaklerError`,
so callers can catch takler failures without catching unrelated errors.

This module intentionally imports nothing from the rest of ``takler``: every
layer (``core``, ``server``, ``client``, ``tasks``) depends on it, so keeping it
dependency free rules out import cycles.

Each exception passes the caller supplied description to ``Exception.__init__``,
which makes ``str(exc)`` contain that text. The extra attributes
(``node_path``, ``value``, ``flow_name``, ``expression``, ``line``, ``column``)
are structured supplements for programmatic handling, never a replacement for
the message.

CoreBindingError also preserves the original RuntimeError catch. The M1 transitional
double inheritance of ``InvalidRequestError`` and ``ExpressionSyntaxError``
from :class:`ValueError` was removed in M3: catch ``TaklerError`` (or the
specific type) instead of ``ValueError``.
"""

from __future__ import annotations

from typing import Optional

__all__ = [
    "TaklerError",
    "CoreBindingError",
    "InvalidRequestError",
    "NodeNotFoundError",
    "InvalidNodePathError",
    "NodeTypeError",
    "UnsupportedValueError",
    "FlowStateError",
    "ExpressionSyntaxError",
    "JobSubmissionError",
    "ZombieError",
    "AttemptMismatchError",
    "ServerHaltedError",
    "TransportError",
    "ClientConnectionError",
    "ServerResponseError",
    "PermissionDeniedError",
    "SecurityConfigError",
    "QueryResponseError",
]


class TaklerError(Exception):
    """Base class of all takler owned exceptions."""


class CoreBindingError(TaklerError, RuntimeError):
    """The server cannot load the matching in-process scheduling extension."""


class InvalidRequestError(TaklerError):
    """The request content is not acceptable: path, type or value."""


class NodeNotFoundError(InvalidRequestError):
    """No node exists at the requested path.

    Attributes:
        node_path: The node path that could not be found.
    """

    def __init__(self, message: str, node_path: str = "") -> None:
        super().__init__(message)
        self.node_path = node_path


class InvalidNodePathError(InvalidRequestError):
    """The node path itself is malformed, for example not absolute.

    Attributes:
        node_path: The offending node path.
    """

    def __init__(self, message: str, node_path: str = "") -> None:
        super().__init__(message)
        self.node_path = node_path


class NodeTypeError(InvalidRequestError):
    """The node exists but its type does not fit the operation.

    For example a child command targeting a node that is not a task.

    Attributes:
        node_path: The path of the node with the unexpected type.
    """

    def __init__(self, message: str, node_path: str = "") -> None:
        super().__init__(message)
        self.node_path = node_path


class UnsupportedValueError(InvalidRequestError):
    """The value is outside of the supported set.

    For example a ``force`` status value, a dependency type or a flow type.

    Attributes:
        value: The unsupported value, as received from the caller.
    """

    def __init__(self, message: str, value: str = "") -> None:
        super().__init__(message)
        self.value = value


class FlowStateError(InvalidRequestError):
    """The flow is in a state that does not allow the operation.

    For example beginning a flow that has already begun.

    Attributes:
        flow_name: The name of the flow in the conflicting state.
    """

    def __init__(self, message: str, flow_name: str = "") -> None:
        super().__init__(message)
        self.flow_name = flow_name


class ExpressionSyntaxError(TaklerError):
    """A trigger expression could not be parsed, or references something
    that cannot be evaluated.

    Attributes:
        expression: The original expression text, when available.
        line: The 1-based line reported by the underlying parser, or ``None``.
        column: The 1-based column reported by the underlying parser, or
            ``None``.
    """

    def __init__(
        self,
        message: str,
        expression: Optional[str] = None,
        line: Optional[int] = None,
        column: Optional[int] = None,
    ) -> None:
        super().__init__(message)
        self.expression = expression
        self.line = line
        self.column = column


class JobSubmissionError(TaklerError):
    """Rendering or spawning a job script failed."""


class ZombieError(TaklerError):
    """A job reported an instance the server does not know about.

    M1 only defines the type; the detection logic belongs to M2.
    """


class AttemptMismatchError(TaklerError):
    """The child command does not belong to the task's current attempt."""


class ServerHaltedError(TaklerError):
    """The service still has a fault pause and cannot resume scheduling."""


class TransportError(TaklerError):
    """A transport level failure that is not further classified."""


class ClientConnectionError(TransportError):
    """The retry window was exhausted without reaching the server."""


class ServerResponseError(TaklerError):
    """The server response cannot be parsed, or is itself an error text."""


class QueryResponseError(TaklerError):
    """A typed QueryDocument failure returned by the server or client budget."""

    def __init__(self, code: str, message: str = "", reset_scope: str | None = None):
        super().__init__(f"{code}: {message}" if message else code)
        self.code = code
        self.message = message
        self.reset_scope = reset_scope


class PermissionDeniedError(TaklerError):
    """The server refused the call. Check credentials and command permissions."""


class SecurityConfigError(TaklerError):
    """The security configuration cannot be used, so the server must not start.

    Raised for a half configured TLS pair, a certificate or key file that
    cannot be read or parsed, and for a missing or empty operator secret file
    while authentication is enabled.

    This type is raised only while the server starts up, before the network
    service accepts requests, so it never crosses the RPC boundary and is
    therefore not assigned an Error_Code of its own. Should some future path
    let it reach the boundary anyway, the unlisted ``TaklerError`` subclass
    fallback classifies it as the generic takler error code, which is the
    right outcome: it is a failure takler recognises, not an internal one.
    """
