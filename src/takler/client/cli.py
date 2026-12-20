"""The ``takler-client-py`` command line interface (Client_CLI).

Every subcommand runs its body through :func:`_run_command`, which owns the
contract a job script relies on (requirements 10.1 ~ 10.6):

* success exits with ``0``;
* a response carrying a non zero ``flag`` prints one stderr line holding the
  Error_Code classification name and the server ``message``, then exits with the
  code that Error_Code maps to;
* a client side failure (typically the Call_Wrapper giving up after the
  Retry_Window) prints one stderr line and exits with the code its exception
  type maps to;
* nothing ever puts a Python traceback in front of the caller.

The last point is what makes the exit codes usable at all: the job script
wrapper uses ``set -e``, so a traceback on stderr is noise the script cannot act
on, while the exit code is the only signal it can branch on. An unexpected
exception is still diagnosable -- its traceback goes to the log file, never to
stderr (see :func:`_log_unexpected_error`).

Requirements: 10.1, 10.2, 10.3, 10.4, 10.5, 10.6.
"""

import json
import os
import sys
import warnings
from typing import Any, Callable, List, Optional, Union

import typer
from typer.core import TyperGroup

from takler.client._console import (
    LOGGER_NAME as LOGGER_NAME,
    NO_TAKLER,
    TAKLER_ATTEMPT_ID,
    TAKLER_HOST,
    TAKLER_NAME,
    TAKLER_PORT,
    _run_command,
    create_client,
    get_host_and_prot as get_host_and_prot,
    send_child,
)
from takler.client.service_client import _ConsoleClient as TaklerServiceClient
from takler.constant import (
    DEFAULT_HOST,
    DEFAULT_PORT,
    TAKLER_CONNECT_FILE as TAKLER_CONNECT_FILE,
)


HOST_HELP_STRING = f"takler service host, or use env var {TAKLER_HOST}"
PORT_HELP_STRING = f"takler service port, or use env var {TAKLER_PORT}"


class RequestErrorGroup(TyperGroup):
    def main(self, *args, **kwargs):
        try:
            return super().main(*args, **kwargs)
        except SystemExit as exc:
            if exc.code == 2:
                raise SystemExit(1) from None
            raise


app = typer.Typer(cls=RequestErrorGroup)


def _create_client(
    host: Optional[str] = None,
    port: Optional[Union[str, int]] = None,
) -> TaklerServiceClient:
    return create_client(host, port, client_type=TaklerServiceClient)


def _run_client_command(
    host: Optional[str],
    port: Optional[Union[str, int]],
    body: Callable[[TaklerServiceClient], Any],
) -> Any:
    """Run ``body`` against a freshly built client under :func:`_run_command`.

    Address resolution is inside the wrapper on purpose: a broken
    ``TAKLER_CONNECT_FILE`` must land on the same one line plus exit code
    contract as any other failure, not on a traceback.
    """
    return _run_command(lambda: body(_create_client(host, port)), exit_type=typer.Exit)


# Child command -----------------------------------------------------


def _child(command, host, port, **options):
    if NO_TAKLER in os.environ:
        typer.echo("ignore because NO_TAKLER is set.")
        return
    _run_client_command(
        host, port, lambda client: send_child(client, command, **options)
    )


@app.command()
def init(
    task_id: str = typer.Option(..., help="task id (TAKLER_RID)."),
    node_path: str = typer.Option(..., envvar=TAKLER_NAME, help="node path."),
    attempt_id: str = typer.Option(
        None, envvar=TAKLER_ATTEMPT_ID, help="current task attempt UUID."
    ),
    host: str = typer.Option(None, help=HOST_HELP_STRING),
    port: str = typer.Option(None, help=PORT_HELP_STRING),
):
    """
    [child] init the task.

    Mark the task as active. Used only in takler script.
    """
    _child(
        "init",
        host,
        port,
        node_path=node_path,
        attempt_id=attempt_id,
        task_id=task_id,
    )


@app.command()
def complete(
    node_path: str = typer.Option(..., envvar=TAKLER_NAME, help="node path."),
    attempt_id: str = typer.Option(
        None, envvar=TAKLER_ATTEMPT_ID, help="current task attempt UUID."
    ),
    host: str = typer.Option(None, help=HOST_HELP_STRING),
    port: str = typer.Option(None, help=PORT_HELP_STRING),
):
    """
    [child] complete the task.

    Mark the task as complete. Used only in takler script.
    """
    _child(
        "complete",
        host,
        port,
        node_path=node_path,
        attempt_id=attempt_id,
    )


@app.command()
def abort(
    node_path: str = typer.Option(..., envvar=TAKLER_NAME, help="node path."),
    attempt_id: str = typer.Option(
        None, envvar=TAKLER_ATTEMPT_ID, help="current task attempt UUID."
    ),
    host: str = typer.Option(None, help=HOST_HELP_STRING),
    port: str = typer.Option(None, help=PORT_HELP_STRING),
    reason: str = typer.Option("", help="abort reason"),
):
    """
    [child] abort the task.

    Mark the task as complete and save abort reason into task node. Used only in takler script.
    """
    _child(
        "abort",
        host,
        port,
        node_path=node_path,
        attempt_id=attempt_id,
        reason=reason,
    )


@app.command()
def event(
    node_path: str = typer.Option(..., envvar=TAKLER_NAME, help="node path."),
    attempt_id: str = typer.Option(
        None, envvar=TAKLER_ATTEMPT_ID, help="current task attempt UUID."
    ),
    source_task_path: str = typer.Option(
        None, help="reporting task path (defaults to TAKLER_NAME)."
    ),
    host: str = typer.Option(None, help=HOST_HELP_STRING),
    port: str = typer.Option(None, help=PORT_HELP_STRING),
    event_name: str = typer.Option(..., help="event name"),
):
    """
    [child] change Event.

    Set the event.
    """
    _child(
        "event",
        host,
        port,
        node_path=node_path,
        attempt_id=attempt_id,
        source_task_path=source_task_path,
        event_name=event_name,
    )


@app.command()
def meter(
    node_path: str = typer.Option(..., envvar=TAKLER_NAME, help="node path."),
    attempt_id: str = typer.Option(
        None, envvar=TAKLER_ATTEMPT_ID, help="current task attempt UUID."
    ),
    source_task_path: str = typer.Option(
        None, help="reporting task path (defaults to TAKLER_NAME)."
    ),
    host: str = typer.Option(None, help=HOST_HELP_STRING),
    port: str = typer.Option(None, help=PORT_HELP_STRING),
    meter_name: str = typer.Option(..., help="meter name"),
    meter_value: str = typer.Option(..., help="meter value"),
):
    """
    [child] change Meter.

    Update meter's value.
    """
    _child(
        "meter",
        host,
        port,
        node_path=node_path,
        attempt_id=attempt_id,
        source_task_path=source_task_path,
        meter_name=meter_name,
        meter_value=meter_value,
    )


# Control command --------------------------------------------------------


@app.command()
def requeue(
    host: str = typer.Option(None, help=HOST_HELP_STRING),
    port: str = typer.Option(None, help=PORT_HELP_STRING),
    node_path: List[str] = typer.Argument(..., help="node paths"),
):
    """
    [control] requeue given node(s).
    """
    _run_client_command(
        host,
        port,
        lambda client: client.requeue(node_path=node_path),
    )


@app.command()
def suspend(
    host: str = typer.Option(None, help=HOST_HELP_STRING),
    port: str = typer.Option(None, help=PORT_HELP_STRING),
    node_path: List[str] = typer.Argument(..., help="node paths"),
):
    """
    [control] suspend the node(s). prevent job creation for the node and all its children nodes.
    """
    _run_client_command(
        host,
        port,
        lambda client: client.suspend(node_path=node_path),
    )


@app.command()
def resume(
    host: str = typer.Option(None, help=HOST_HELP_STRING),
    port: str = typer.Option(None, help=PORT_HELP_STRING),
    node_path: List[str] = typer.Argument(..., help="node paths"),
):
    """
    [control] resume the node(s) from suspended status.
    """
    _run_client_command(
        host,
        port,
        lambda client: client.resume(node_path=node_path),
    )


@app.command()
def run(
    host: str = typer.Option(None, help=HOST_HELP_STRING),
    port: str = typer.Option(None, help=PORT_HELP_STRING),
    node_path: List[str] = typer.Argument(..., help="node paths"),
    force: bool = typer.Option(False, help="force run"),
):
    """
    [control] run the task.
    """
    _run_client_command(
        host,
        port,
        lambda client: client.run(node_path=node_path, force=force),
    )


@app.command()
def force(
    host: str = typer.Option(None, help=HOST_HELP_STRING),
    port: str = typer.Option(None, help=PORT_HELP_STRING),
    recursive: bool = typer.Option(True, help="recursive"),
    state: str = typer.Argument(..., help="state"),
    variable_path: List[str] = typer.Argument(..., help="variable paths"),
):
    """
    [control] change the node's state force, ignore whatever state it is now.
    """
    _run_client_command(
        host,
        port,
        lambda client: client.force(
            variable_paths=variable_path, state=state, recursive=recursive
        ),
    )


@app.command()
def free_dep(
    host: str = typer.Option(None, help=HOST_HELP_STRING),
    port: str = typer.Option(None, help=PORT_HELP_STRING),
    dep_type: str = typer.Option(True, help="dependency type, [all, time, trigger]"),
    node_path: List[str] = typer.Argument(..., help="variable paths"),
):
    """
    [control] free dependencies for the node(s).
    """
    _run_client_command(
        host,
        port,
        lambda client: client.free_dep(node_paths=node_path, dep_type=dep_type),
    )


@app.command()
def load(
    host: str = typer.Option(None, help=HOST_HELP_STRING),
    port: str = typer.Option(None, help=PORT_HELP_STRING),
    flow_type: str = typer.Option("json", help="flow file type, [json]"),
    flow_file_path: str = typer.Argument(..., help="flow file path"),
):
    """
    [control] load a new Flow DefinitionDocument v1; rejects existing names.

    Loading does not begin the flow. Run begin explicitly.
    """
    _run_client_command(
        host,
        port,
        lambda client: client.load(flow_file_path=flow_file_path),
    )


@app.command()
def replace(
    target_path: str = typer.Argument(..., help="existing absolute Flow path"),
    flow_file: str = typer.Argument(
        ..., help="single same-name Flow DefinitionDocument v1"
    ),
    host: str = typer.Option(None, help=HOST_HELP_STRING),
    port: str = typer.Option(None, help=PORT_HELP_STRING),
):
    """[control] Replace and begin a flow, preserving its suspension.

    Rejects active/submitted nodes. Success means memory updated; periodic
    checkpoint is pending. Network failures are not retried; query the state.
    """
    _run_client_command(
        host, port, lambda client: client.replace(target_path, flow_file)
    )


@app.command()
def begin(
    host: str = typer.Option(None, help=HOST_HELP_STRING),
    port: str = typer.Option(None, help=PORT_HELP_STRING),
    flow_name: str = typer.Argument("", help="flow name, omit it to begin all flows"),
    force: bool = typer.Option(False, help="begin an already begun flow again"),
):
    """
    [control] begin the flow(s): start the calendar and reset the node tree.

    Omitting FLOW_NAME sends an empty name, which means all flows.
    """
    _run_client_command(
        host,
        port,
        lambda client: client.begin(flow_name=flow_name, force=force),
    )


# Query command --------------------------------------------------------


@app.command("recovery")
def recovery(
    name: str = typer.Argument(
        ..., help="capabilities, inspect, resolve, confirm, cancel or operation"
    ),
    host: str = typer.Option(None, help=HOST_HELP_STRING),
    port: str = typer.Option(None, help=PORT_HELP_STRING),
    cursor: Optional[str] = typer.Option(None),
    session: Optional[str] = typer.Option(None),
    revision: Optional[str] = typer.Option(None),
    operation: Optional[str] = typer.Option(
        None, help="Request UUID. Generated before writing when omitted."
    ),
    item: Optional[str] = typer.Option(None),
    action: Optional[str] = typer.Option(None),
    proof: Optional[str] = typer.Option(None),
    manifest: Optional[str] = typer.Option(None),
    evidence: Optional[str] = typer.Option(None),
    instance: Optional[str] = typer.Option(
        None, help="Service instance UUID from capabilities"
    ),
    generation: Optional[str] = typer.Option(
        None, help="Original definition generation UUID"
    ),
    attempt: Optional[str] = typer.Option(None, help="Original attempt UUID"),
    path: Optional[str] = typer.Option(None, help="One absolute task path"),
    reason: Optional[str] = typer.Option(
        None, help="Cancellation reason without credentials"
    ),
):
    """Reconcile a recovery session or cancel one controlled attempt. Emit one JSON reply."""
    fields = dict(
        cursor=cursor,
        session=session,
        revision=revision,
        operation=operation,
        item=item,
        action=action,
        proof=proof,
        manifest=manifest,
        evidence=evidence,
        instance=instance,
        generation=generation,
        attempt=attempt,
        path=path,
        reason=reason,
    )

    def send(client):
        reply = client.recovery.call(
            name, **{k: v for k, v in fields.items() if v is not None}
        )
        typer.echo(reply.model_dump_json())
        return reply

    _run_client_command(host, port, send)


@app.command("server-status")
def server_status(
    host: str = typer.Option(None, help=HOST_HELP_STRING),
    port: str = typer.Option(None, help=PORT_HELP_STRING),
):
    """[query] Show service state, checkpoint time, and recovery summary."""
    _run_client_command(host, port, lambda client: client.server_status())


@app.command("server-halt")
def server_halt(
    host: str = typer.Option(None, help=HOST_HELP_STRING),
    port: str = typer.Option(None, help=PORT_HELP_STRING),
):
    """[control] Halt new server execution."""
    _run_client_command(host, port, lambda client: client.server_halt())


@app.command("server-resume")
def server_resume(
    host: str = typer.Option(None, help=HOST_HELP_STRING),
    port: str = typer.Option(None, help=PORT_HELP_STRING),
):
    """[control] Resume after operator approval and a fresh recovery check."""
    _run_client_command(host, port, lambda client: client.server_resume())


@app.command()
def show(
    host: str = typer.Option(None, help=HOST_HELP_STRING),
    port: str = typer.Option(None, help=PORT_HELP_STRING),
    scope_path: Optional[str] = typer.Option(None, "--scope", help="subtree path"),
    flow_name: Optional[str] = typer.Option(None, "--flow", help="flow name"),
    depth: Optional[int] = typer.Option(None, "--depth", help="relative tree depth"),
    show_trigger: bool = typer.Option(False, help="show triggers"),
    show_parameter: bool = typer.Option(False, help="show parameters"),
    show_limit: bool = typer.Option(False, help="show limits"),
    show_event: bool = typer.Option(False, help="show events"),
    show_meter: bool = typer.Option(False, help="show meters"),
    show_all: bool = typer.Option(False, help="show all items, ignore other options."),
):
    """
    [query] read a complete paged summary; scope or depth limits the tree.

    Detail flags sample selected nodes live after the summary (at most 4096).
    If state changes during a large capture, retry or select a smaller scope.
    """
    if show_all:
        show_trigger = True
        show_parameter = True
        show_limit = True
        show_event = True
        show_meter = True

    _run_client_command(
        host,
        port,
        lambda client: client.query_show(
            scope_path=scope_path,
            flow_name=flow_name,
            depth=depth,
            show_trigger=show_trigger,
            show_parameter=show_parameter,
            show_limit=show_limit,
            show_event=show_event,
            show_meter=show_meter,
        ),
    )


@app.command()
def sync(
    host: str = typer.Option(None, help=HOST_HELP_STRING),
    port: str = typer.Option(None, help=PORT_HELP_STRING),
    scope_path: Optional[str] = typer.Option(None, "--scope", help="subtree path"),
    flow_name: Optional[str] = typer.Option(None, "--flow", help="flow name"),
    depth: Optional[int] = typer.Option(None, "--depth", help="relative tree depth"),
    polls: int = typer.Option(1, min=1, help="number of since reads after snapshot"),
    interval: float = typer.Option(1.0, min=0, help="seconds between since reads"),
):
    """[query] Read a snapshot, poll revision changes, then print the final view."""

    def run(client):
        view = client.query_sync(
            scope_path=scope_path,
            flow_name=flow_name,
            depth=depth,
            polls=polls,
            interval=interval,
        )
        from takler.client.query_client import print_query_show

        print(f"# revision={view.revision} session={view.session_id}")
        print_query_show(view, lambda *_: None, sys.stdout)
        return view

    _run_client_command(host, port, run)


@app.command()
def snapshot(
    host: str = typer.Option(None, help=HOST_HELP_STRING),
    port: str = typer.Option(None, help=PORT_HELP_STRING),
    scope_path: str = typer.Option("/", "--scope", help="subtree path"),
    depth: Optional[int] = typer.Option(None, "--depth", help="relative tree depth"),
    fields: str = typer.Option(
        "summary,definition,parameters,runtime,artifacts,service",
        "--fields",
        help="comma-separated public field groups",
    ),
    stream: bool = typer.Option(False, "--stream", help="write JSON lines"),
):
    """[query] Read a fixed full-detail snapshot with completion proof."""
    selection = dict(scope_path=scope_path, depth=depth, field_groups=fields.split(","))

    def run(client):
        if stream:
            from takler.client.full_snapshot import FullSnapshotComplete

            for item in client.iter_full_snapshot(**selection):
                value = (
                    {"complete": item.__dict__}
                    if isinstance(item, FullSnapshotComplete)
                    else {"node": item}
                )
                typer.echo(json.dumps(value, ensure_ascii=False, separators=(",", ":")))
        else:
            result = client.read_full_snapshot(**selection)
            typer.echo(
                json.dumps(
                    {
                        "completion": result.completion.__dict__,
                        "nodes_by_path": result.nodes_by_path,
                    },
                    ensure_ascii=False,
                    separators=(",", ":"),
                )
            )

    _run_client_command(host, port, run)


@app.command()
def ping(
    host: str = typer.Option(None, help=HOST_HELP_STRING),
    port: str = typer.Option(None, help=PORT_HELP_STRING),
):
    """
    [query] check the server is running with given host and port.
    """
    _run_client_command(host, port, lambda client: client.ping())


@app.command()
def coroutine(
    host: str = typer.Option(None, help=HOST_HELP_STRING),
    port: str = typer.Option(None, help=PORT_HELP_STRING),
):
    """
    [show] print current coroutine in server. for debug.
    """
    _run_client_command(host, port, lambda client: client.coroutine())


# ----------------------------
def get_host(host: Optional[str] = None) -> Optional[str]:
    """
    Get takler server's host. If ``host`` is ``None``, check environment variable ``TAKLER_HOST``.

    Parameters
    ----------
    host

    Returns
    -------
    Optional[str]
    """
    warnings.warn(
        "The `get_host` method is deprecated; use `get_host_and_port` instead.",
        DeprecationWarning,
    )
    if host is not None:
        return host
    if TAKLER_HOST in os.environ:
        return os.environ[TAKLER_HOST]
    return DEFAULT_HOST


def get_port(port: Optional[Union[str, int]] = None) -> Optional[str]:
    """
    Get takler server's port. If ``port`` is ``None``, check environment variable ``TAKLER_PORT``.

    Parameters
    ----------
    port

    Returns
    -------
    Optional[str]
    """
    warnings.warn(
        "The `get_port` method is deprecated; use `get_host_and_port` instead.",
        DeprecationWarning,
    )
    if port is not None:
        return str(port)
    if TAKLER_PORT in os.environ:
        return os.environ[TAKLER_PORT]
    return DEFAULT_PORT


def get_node_path(node_path: Optional[str] = None) -> Optional[str]:
    """
    Get node path. If ``node_path`` is ``None``, check environment variable ``TAKLER_NAME``.

    Parameters
    ----------
    node_path

    Returns
    -------
    Optional[str]
    """
    if node_path is not None:
        return node_path
    if TAKLER_NAME in os.environ:
        return os.environ[TAKLER_NAME]
    return None
