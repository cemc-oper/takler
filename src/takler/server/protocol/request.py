"""Encode command payloads for the shared gRPC stub without initializing DTOs."""

from typing import Any, Callable, Dict, Mapping

from takler.protocol.names import Command
from takler.server.protocol import takler_pb2


#: Command -> the gRPC method that carries it, that is the stub attribute a
#: client calls and the servicer method a server implements.
#:
#: This is wire knowledge, so the codec owns this copy;
#: ``takler.server.handlers.METHOD_NAME_BY_COMMAND`` holds the same names for
#: the transport-neutral layer (logging, auditing), which cannot import this
#: module. The two tables and the ``takler.proto`` service descriptor are
#: pinned equal by the protocol contract tests.
GRPC_METHOD_BY_COMMAND: Dict[Command, str] = {
    Command.INIT: "RunCommandInit",
    Command.COMPLETE: "RunCommandComplete",
    Command.ABORT: "RunCommandAbort",
    Command.EVENT: "RunCommandEvent",
    Command.METER: "RunCommandMeter",
    Command.REQUEUE: "RunCommandRequeue",
    Command.SUSPEND: "RunCommandSuspend",
    Command.RESUME: "RunCommandResume",
    Command.RUN: "RunCommandRun",
    Command.FORCE: "RunCommandForce",
    Command.FREE_DEP: "RunCommandFreeDep",
    Command.LOAD: "RunCommandLoad",
    Command.REPLACE: "RunCommandReplace",
    Command.BEGIN: "RunCommandBegin",
    Command.PING: "RunRequestPing",
    Command.COROUTINE: "QueryCoroutine",
    Command.SERVER_STATUS: "RunRequestServerStatus",
    Command.SERVER_HALT: "RunCommandServerHalt",
    Command.SERVER_RESUME: "RunCommandServerResume",
}


# ---------------------------------------------------------------------------
# Client direction: payload -> pb2 request
# ---------------------------------------------------------------------------
#
# The payload is a plain mapping keyed by the DTO's field names, holding the
# values exactly as the client means to send them -- ``meter_value`` as the
# string the job script passed, ``state`` / ``dep_type`` as the enum *name* the
# operator typed. Nothing is validated here on purpose (see the module
# docstring): a malformed value crosses the wire and the server classifies it,
# so both clients answer it the same way.


def _child_options(payload: Mapping[str, Any]):
    """Rebuild the proto's ``ChildCommandOptions`` wrapper from the payload."""
    return takler_pb2.ChildCommandOptions(
        node_path=payload["node_path"],
        attempt_id=payload["attempt_id"],
        source_task_path=payload.get("source_task_path", ""),
    )


def _init_to_pb2(payload):
    return takler_pb2.InitCommand(
        child_options=_child_options(payload),
        task_id=payload["task_id"],
    )


def _complete_to_pb2(payload):
    return takler_pb2.CompleteCommand(child_options=_child_options(payload))


def _abort_to_pb2(payload):
    return takler_pb2.AbortCommand(
        child_options=_child_options(payload),
        reason=payload["reason"],
    )


def _event_to_pb2(payload):
    return takler_pb2.EventCommand(
        child_options=_child_options(payload),
        event_name=payload["event_name"],
    )


def _meter_to_pb2(payload):
    return takler_pb2.MeterCommand(
        child_options=_child_options(payload),
        meter_name=payload["meter_name"],
        meter_value=payload["meter_value"],
    )


def _requeue_to_pb2(payload):
    return takler_pb2.RequeueCommand(node_path=list(payload["node_paths"]))


def _suspend_to_pb2(payload):
    return takler_pb2.SuspendCommand(node_path=list(payload["node_paths"]))


def _resume_to_pb2(payload):
    return takler_pb2.ResumeCommand(node_path=list(payload["node_paths"]))


def _run_to_pb2(payload):
    return takler_pb2.RunCommand(
        node_path=list(payload["node_paths"]),
        force=payload["force"],
    )


def _force_to_pb2(payload):
    return takler_pb2.ForceCommand(
        state=takler_pb2.ForceCommand.ForceState.Value(payload["state"]),
        recursive=payload["recursive"],
        path=list(payload["paths"]),
    )


def _free_dep_to_pb2(payload):
    return takler_pb2.FreeDepCommand(
        dep_type=takler_pb2.FreeDepCommand.DepType.Value(payload["dep_type"]),
        path=list(payload["paths"]),
    )


def _load_to_pb2(payload):
    return takler_pb2.LoadCommand(
        flow_type=payload["flow_type"],
        flow=payload["flow_bytes"],
    )


def _begin_to_pb2(payload):
    return takler_pb2.BeginCommand(
        flow_name=payload["flow_name"],
        force=payload["force"],
    )


def _ping_to_pb2(payload):
    return takler_pb2.PingRequest()


def _coroutine_to_pb2(payload):
    return takler_pb2.CoroutineRequest()


#: Command -> converter from its request payload to its pb2 request message.
_REQUEST_TO_PB2: Dict[Command, Callable[[Mapping[str, Any]], Any]] = {
    Command.INIT: _init_to_pb2,
    Command.COMPLETE: _complete_to_pb2,
    Command.ABORT: _abort_to_pb2,
    Command.EVENT: _event_to_pb2,
    Command.METER: _meter_to_pb2,
    Command.REQUEUE: _requeue_to_pb2,
    Command.SUSPEND: _suspend_to_pb2,
    Command.RESUME: _resume_to_pb2,
    Command.RUN: _run_to_pb2,
    Command.FORCE: _force_to_pb2,
    Command.FREE_DEP: _free_dep_to_pb2,
    Command.LOAD: _load_to_pb2,
    Command.REPLACE: lambda p: takler_pb2.ReplaceCommand(
        target_path=p["target_path"], flow=p["flow_bytes"]
    ),
    Command.BEGIN: _begin_to_pb2,
    Command.PING: _ping_to_pb2,
    Command.COROUTINE: _coroutine_to_pb2,
    Command.SERVER_STATUS: lambda p: takler_pb2.ServerStatusRequest(),
    Command.SERVER_HALT: lambda p: takler_pb2.ServerHaltCommand(),
    Command.SERVER_RESUME: lambda p: takler_pb2.ServerResumeCommand(),
}


def request_to_pb2(command: Command, payload: Mapping[str, Any]):
    """Encode the request ``payload`` of ``command`` into its pb2 message.

    The payload is keyed by the request DTO's field names and is copied
    verbatim -- no validation runs on this side of the wire (see the module
    docstring). An unknown ``state`` / ``dep_type`` name raises the
    ``ValueError`` of the proto enum's ``Value()`` lookup, as it did when the
    client built the message itself.

    Raises:
        KeyError: If ``command`` has no converter, or the payload lacks a
            field the command needs (both are caller bugs, not wire data).
    """
    return _REQUEST_TO_PB2[command](payload)
