"""pb2 <-> DTO conversion: the gRPC encoding of the command model.

This module is the gRPC codec of the command model, shared by both peers:

* the server direction -- :func:`request_from_pb2` parses a generated
  ``takler_pb2`` request message into the command's DTO
  (:mod:`takler.protocol.commands`) and :func:`response_to_pb2` encodes the
  response DTO back into the pb2 message the RPC must return, reducing
  ``GrpcTransport`` (the servicer half) to one line per RPC method;
* the client direction -- :func:`request_to_pb2` encodes a command's request
  payload (a plain mapping keyed by the DTO's field names) into its pb2
  request message and :func:`response_from_pb2` parses the pb2 response into
  the response DTO, so the client's ``GrpcTransport`` is the only place there
  that touches generated code.

The two request directions deliberately differ in validation. The server
direction validates: ``request_from_pb2`` builds the DTO, so a non-numeric
``meter_value`` surfaces as a ``pydantic.ValidationError``. The client
direction does not: ``request_to_pb2`` copies the payload verbatim, because
validating locally would diverge the two clients -- a job script's
``meter abc`` must reach the server and be answered with the same
``internal_error`` flag whichever client carried it.

Conversions worth knowing about:

* The proto's ``ChildCommandOptions`` wrapper is flattened: ``node_path``,
  ``attempt_id`` and ``source_task_path`` become DTO fields and are rebuilt
  on the way out.
* ``MeterCommand.meter_value`` travels as a string on the wire; handing it to
  the DTO unchanged lets pydantic's ``int`` coercion reproduce the ``int()``
  call the scheduler used to do.
* ``ForceCommand.state`` and ``FreeDepCommand.dep_type`` travel as enum
  numbers; they are translated to and from their proto enum *names* here so
  the DTO layer deals in names (its ``ForceState`` / ``DepType`` enums),
  never in the wire's numbering. ``request_to_pb2`` resolves a name with
  ``Value()``, raising ``ValueError`` for an unknown one -- exactly what the
  client did when it built the message itself.
* Server inbound, every DTO field is set explicitly from the message. proto3
  fills unset scalar fields with zero values, so relying on the DTO defaults
  would turn a client's omitted flag into the CLI default rather than the
  zero value the client actually sent.

Nothing here touches the scheduler or the handlers; this module is the one
place allowed to know both ``takler_pb2`` and
:mod:`takler.protocol.commands`.
"""

from __future__ import annotations

from typing import Callable, Dict
from google.protobuf import json_format

from takler.protocol import commands
from takler.protocol.commands import Command, ProtocolModel
from takler.server.protocol import takler_pb2
from .request import GRPC_METHOD_BY_COMMAND, request_to_pb2

__all__ = [
    "GRPC_METHOD_BY_COMMAND",
    "request_from_pb2",
    "request_to_pb2",
    "response_from_pb2",
    "response_to_pb2",
]


def _init(message) -> commands.InitCommand:
    return commands.InitCommand(
        node_path=message.child_options.node_path,
        attempt_id=message.child_options.attempt_id,
        task_id=message.task_id,
    )


def _complete(message) -> commands.CompleteCommand:
    return commands.CompleteCommand(
        node_path=message.child_options.node_path,
        attempt_id=message.child_options.attempt_id,
    )


def _abort(message) -> commands.AbortCommand:
    return commands.AbortCommand(
        node_path=message.child_options.node_path,
        attempt_id=message.child_options.attempt_id,
        reason=message.reason,
    )


def _event(message) -> commands.EventCommand:
    return commands.EventCommand(
        node_path=message.child_options.node_path,
        attempt_id=message.child_options.attempt_id,
        source_task_path=message.child_options.source_task_path,
        event_name=message.event_name,
    )


def _meter(message) -> commands.MeterCommand:
    from takler.protocol.wire import decimal

    decimal(message.meter_value)
    return commands.MeterCommand(
        node_path=message.child_options.node_path,
        attempt_id=message.child_options.attempt_id,
        source_task_path=message.child_options.source_task_path,
        meter_name=message.meter_name,
        meter_value=message.meter_value,
    )


def _requeue(message) -> commands.RequeueCommand:
    return commands.RequeueCommand(node_paths=list(message.node_path))


def _suspend(message) -> commands.SuspendCommand:
    return commands.SuspendCommand(node_paths=list(message.node_path))


def _resume(message) -> commands.ResumeCommand:
    return commands.ResumeCommand(node_paths=list(message.node_path))


def _run(message) -> commands.RunCommand:
    return commands.RunCommand(
        node_paths=list(message.node_path),
        force=message.force,
    )


def _force(message) -> commands.ForceCommand:
    return commands.ForceCommand(
        paths=list(message.path),
        state=takler_pb2.ForceCommand.ForceState.Name(message.state),
        recursive=message.recursive,
    )


def _free_dep(message) -> commands.FreeDepCommand:
    return commands.FreeDepCommand(
        paths=list(message.path),
        dep_type=takler_pb2.FreeDepCommand.DepType.Name(message.dep_type),
    )


def _load(message) -> commands.LoadCommand:
    return commands.LoadCommand(
        flow_type=message.flow_type,
        flow_bytes=message.flow,
    )


def _begin(message) -> commands.BeginCommand:
    return commands.BeginCommand(
        flow_name=message.flow_name,
        force=message.force,
    )


def _ping(message) -> commands.PingRequest:
    return commands.PingRequest()


def _coroutine(message) -> commands.CoroutineRequest:
    return commands.CoroutineRequest()


#: Command -> converter from its pb2 request message to its request DTO.
_REQUEST_FROM_PB2: Dict[Command, Callable[[object], ProtocolModel]] = {
    Command.INIT: _init,
    Command.COMPLETE: _complete,
    Command.ABORT: _abort,
    Command.EVENT: _event,
    Command.METER: _meter,
    Command.REQUEUE: _requeue,
    Command.SUSPEND: _suspend,
    Command.RESUME: _resume,
    Command.RUN: _run,
    Command.FORCE: _force,
    Command.FREE_DEP: _free_dep,
    Command.LOAD: _load,
    Command.REPLACE: lambda m: commands.ReplaceCommand(
        target_path=m.target_path, flow_bytes=m.flow
    ),
    Command.BEGIN: _begin,
    Command.PING: _ping,
    Command.COROUTINE: _coroutine,
    Command.SERVER_STATUS: lambda m: commands.ServerStatusRequest(),
    Command.SERVER_HALT: lambda m: commands.ServerHaltCommand(),
    Command.SERVER_RESUME: lambda m: commands.ServerResumeCommand(),
}


def request_from_pb2(command: Command, message) -> ProtocolModel:
    """Convert the pb2 request ``message`` of ``command`` into its DTO.

    Raises:
        pydantic.ValidationError: If the message's fields fail the DTO's
            validation -- a non-numeric ``meter_value`` is the one the wire
            makes possible. Callers run this inside the command boundary, so
            the error is classified and answered like any command failure.
        KeyError: If ``command`` has no converter (unreachable while the table
            covers the seventeen commands; the module's tests pin that).
    """
    return _REQUEST_FROM_PB2[command](message)


def response_to_pb2(response: ProtocolModel):
    """Convert a response DTO into the pb2 message of its RPC."""
    if isinstance(response, commands.BatchResponse):
        return takler_pb2.BatchResponse(**response.model_dump())
    if isinstance(response, commands.ServiceResponse):
        return takler_pb2.ServiceResponse(flag=response.flag, message=response.message)
    if isinstance(response, commands.ServerStatusResponse):
        encoded = takler_pb2.ServerStatusResponse(
            flag=response.flag,
            message=response.message,
            status=response.status,
            halt_causes=response.halt_causes,
        )
        if response.status_reason is not None:
            encoded.status_reason = response.status_reason
        if response.last_checkpoint_at is not None:
            encoded.last_checkpoint_at = response.last_checkpoint_at
        if response.restore_summary is not None:
            json_format.ParseDict(response.restore_summary, encoded.restore_summary)
        return encoded
    if isinstance(response, commands.PingResponse):
        return takler_pb2.PingResponse()
    if isinstance(response, commands.CoroutineResponse):
        return takler_pb2.CoroutineResponse(
            coroutines=[
                takler_pb2.Coroutine(name=c.name, description=c.description)
                for c in response.coroutines
            ]
        )
    raise TypeError(f"no pb2 encoding for response type {type(response).__name__}")


def response_from_pb2(command: Command, message) -> ProtocolModel:
    """Convert the pb2 response ``message`` of ``command`` into its DTO.

    The command, not the message's class, selects the conversion: the response
    type of a command is fixed by the protocol, and reading the fields
    structurally keeps the conversion usable against any object with the
    right attributes (a test double, say).

    Raises:
        KeyError: If ``command`` is not one of the seventeen.
    """
    response_type = commands.RESPONSE_TYPE_BY_COMMAND[command]
    if response_type is commands.BatchResponse:
        return commands.BatchResponse(
            flag=message.flag,
            message=message.message,
            results=[
                commands.BatchItemResult(
                    index=r.index,
                    target=r.target,
                    flag=r.flag,
                    message=r.message,
                    effect=r.effect,
                )
                for r in message.results
            ],
        )
    if response_type is commands.ServiceResponse:
        return commands.ServiceResponse(flag=message.flag, message=message.message)
    if response_type is commands.ServerStatusResponse:
        return commands.ServerStatusResponse(
            flag=message.flag,
            message=message.message,
            status=message.status,
            status_reason=message.status_reason
            if message.HasField("status_reason")
            else None,
            halt_causes=list(message.halt_causes),
            last_checkpoint_at=message.last_checkpoint_at
            if message.HasField("last_checkpoint_at")
            else None,
            restore_summary=json_format.MessageToDict(message.restore_summary)
            if message.HasField("restore_summary")
            else None,
        )
    if response_type is commands.PingResponse:
        return commands.PingResponse()
    return commands.CoroutineResponse(
        coroutines=[
            commands.Coroutine(name=c.name, description=c.description)
            for c in message.coroutines
        ]
    )
