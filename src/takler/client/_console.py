"""Shared command execution for the console script and Typer callbacks.

Job scripts issue several short-lived processes per attempt. Resolve a
small subset of complete string options without initializing help and
completion. Typer owns all other syntax and all usage diagnostics.
"""

import os
import sys
from typing import TYPE_CHECKING, Any, Callable, Optional, Tuple, Union

from takler.client.exit_code import (
    exit_code_for_error_code,
    exit_code_for_exception,
)
from takler.client.service_client import _ConsoleClient
from takler.client.transport import TRANSPORT_HTTP, resolve_transport
from takler.exceptions import PermissionDeniedError, TaklerError
from takler.protocol.error_code import SUCCESS, error_name_for_code
from takler.constant import DEFAULT_HOST, DEFAULT_PORT, TAKLER_CONNECT_FILE


if TYPE_CHECKING:
    from types import SimpleNamespace
    from takler.server.connect_config import ConnectConfig


TAKLER_HOST = "TAKLER_HOST"
TAKLER_PORT = "TAKLER_PORT"
TAKLER_NAME = "TAKLER_NAME"
TAKLER_ATTEMPT_ID = "TAKLER_ATTEMPT_ID"
NO_TAKLER = "NO_TAKLER"
LOGGER_NAME = "client.cli"


def _echo_error(message: str) -> None:
    """Print ``message`` on stderr as exactly one line.

    Embedded newlines are folded into spaces: a server ``message`` may be
    multi line, and a caller parsing stderr has a much easier time with one
    record per line (requirements 10.2, 10.3, 10.4).
    """
    from typer import echo
    from takler._diagnostics import redact_credentials

    echo(" ".join(redact_credentials(message).splitlines()), err=True)


def _log_unexpected_error(exc: BaseException) -> None:
    """Record the traceback of an unexpected failure in the log file.

    Requirement 10.6 forbids handing a traceback to the caller, and requirement
    10.2 ~ 10.4 fix stderr at one line, so the traceback cannot go through the
    console sink -- which is enabled by default. It is therefore written only
    when a log file is configured (``TAKLER_LOG_FILE``), with the console sink
    switched off for this record. The process is about to exit, so turning the
    console off here has no further effect on the run.

    Without a log file there is nowhere to put the traceback that does not
    violate the stderr contract, so it is dropped; the one line diagnosis
    printed by :func:`_fail` still names the exception type and its description.
    """
    import takler.logging
    from takler._diagnostics import redact_credentials, trace_locations
    from takler.logging.config import resolve_config

    if resolve_config({}, os.environ).log_file is None:
        return

    takler.logging.configure(console=False)
    detail = trace_locations(exc)
    takler.logging.get_logger(LOGGER_NAME).error(
        redact_credentials(
            f"unexpected error while running a takler client command: "
            f"{type(exc).__name__}: {exc}\n{detail}"
        )
    )


def _fail(message: str, exit_code: int, exit_type) -> None:
    """Report ``message`` on stderr and end the process with ``exit_code``."""
    _echo_error(message)
    raise exit_type(exit_code)


def _check_response(response: Any, exit_type) -> Any:
    """Turn a non zero ``flag`` into a stderr line plus an exit code.

    A business failure comes back as a response, not as an exception
    (requirement 9.7 keeps the Call_Wrapper from retrying it), so the Error_Code
    in ``flag`` is translated here (requirements 10.2, 10.3). Query responses
    carry no ``flag`` at all and are treated as success.
    """
    flag = getattr(response, "flag", SUCCESS)
    if flag == SUCCESS:
        return response

    message = getattr(response, "message", getattr(response, "code", ""))
    hint = {
        10: "Check the node path in a fresh snapshot.",
        14: "Check the current flow state before retrying.",
        32: "Verify the current attempt before reporting again.",
        33: "Check server-status for the halt cause.",
        43: "Check credentials and command permissions.",
    }.get(flag, "")
    _fail(
        f"{error_name_for_code(flag)}: {message} {hint}".rstrip(),
        exit_code_for_error_code(flag),
        exit_type,
    )


def _run_command(command: Callable[[], Any], *, exit_type=SystemExit) -> Any:
    """Run ``command`` translating its outcome into the CLI's exit contract.

    Parameters
    ----------
    command
        A zero argument callable performing one client command. It returns the
        server response, or ``None`` for commands without one.

    exit_type
        Exit with the same status through Typer inside a callback or through
        SystemExit in the standalone process.
    """
    try:
        response = command()
    except Exception as exc:
        from typer import Abort, Exit

        if isinstance(exc, (Exit, Abort)):
            raise
        if not isinstance(exc, TaklerError):
            _log_unexpected_error(exc)
        detail = f"{type(exc).__name__}: {exc}"
        if isinstance(exc, PermissionDeniedError):
            detail += " Check credentials and command permissions."
        _fail(detail, exit_code_for_exception(exc), exit_type)
    return _check_response(response, exit_type)


def _load_connect_config() -> "Optional[Union[ConnectConfig, SimpleNamespace]]":
    """Load the Connect_Config named by ``TAKLER_CONNECT_FILE``, if any.

    Returns
    -------
    Optional[Union[ConnectConfig, SimpleNamespace]]
        The parsed client settings, or ``None`` when the environment variable is unset.
        A parse failure propagates, so it lands on the one line plus exit code
        contract of :func:`_run_command` like any other failure.
    """
    path = os.environ.get(TAKLER_CONNECT_FILE)
    if path is None:
        return None
    from takler.client._config import load_client_config

    return load_client_config(path)


def create_client(
    host: Optional[str] = None,
    port: Optional[Union[str, int]] = None,
    *,
    client_type=_ConsoleClient,
) -> _ConsoleClient:
    """Resolve the transport and the server address and build a client for it.

    The Connect_Config is parsed once and used for the transport selection
    (its ``server.transport`` field), the address (its ``server.address``
    and, for an HTTP client, ``server.http.port``) and the ``security``
    section, which is the third precedence level of the client's TLS knobs
    (requirements 2.3, 2.5).
    """
    connect_config = _load_connect_config()
    transport_name = resolve_transport(None, connect_config)
    resolved_host, resolved_port = get_host_and_prot(
        host, port, connect_config, transport_name=transport_name
    )
    return client_type(
        host=resolved_host,
        port=resolved_port,
        connect_config=connect_config,
        transport_name=transport_name,
    )


def get_host_and_prot(
    host: Optional[str] = None,
    port: Optional[Union[str, int]] = None,
    connect_config: "Optional[ConnectConfig]" = None,
    transport_name: Optional[str] = None,
) -> Tuple[Optional[str], Optional[str]]:
    """
    get host and port.

    Priority:
    * function options: host, port
    * connect config file, TAKLER_CONNECT_FILE
    * env variables for host and port, TAKLER_HOST and TAKLER_PORT

    Parameters
    ----------
    host
    port
    connect_config
        An already parsed Connect_Config, so a caller that needs other sections
        of the same file does not have to read it twice. ``None`` keeps the
        previous behaviour of loading it from ``TAKLER_CONNECT_FILE``.
    transport_name
        The resolved client transport (``"grpc"`` or ``"http"``, M3 task 8).
        With ``"http"`` and a Connect_Config carrying a ``server.http``
        section, the config level of the port resolution answers
        ``server.http.port`` -- the HTTP listener's port -- instead of the
        gRPC one in ``server.address.port``. An explicit ``port`` argument
        still takes its own precedence above the config, so a deployment
        that publishes the HTTP port by hand is unaffected.

    Returns
    -------
    (Optional[str], Optional[str])
    """
    result_host = DEFAULT_HOST
    result_port = DEFAULT_PORT

    if TAKLER_HOST in os.environ:
        result_host = os.environ[TAKLER_HOST]

    if TAKLER_PORT in os.environ:
        result_port = os.environ[TAKLER_PORT]

    if connect_config is None and TAKLER_CONNECT_FILE in os.environ:
        connect_config = _load_connect_config()
    if connect_config is not None:
        result_host = connect_config.server.address.hostname
        result_port = connect_config.server.address.port
        if transport_name == TRANSPORT_HTTP and connect_config.server.http is not None:
            result_port = connect_config.server.http.port

    if host is not None:
        result_host = host
    if port is not None:
        result_port = port

    return result_host, result_port


def send_child(client, command, *, node_path, attempt_id, **options):
    """Build identical arguments for the two ways of reaching a child command."""
    if command in ("event", "meter"):
        options["source_task_path"] = options.get("source_task_path") or os.environ.get(
            TAKLER_NAME, node_path
        )
    return getattr(client, command)(
        node_path=node_path, attempt_id=attempt_id or "", **options
    )


# Exact spellings only. The optional node path may come from the environment.
# CLI overrides, omitted defaults, repeated options and help stay with Typer.
_SCRIPT_OPTIONS = {
    "init": {"--task-id"},
    "complete": set(),
    "abort": {"--reason"},
    "event": {"--event-name"},
    "meter": {"--meter-name", "--meter-value"},
}


def _script_options(argv):
    if not argv or argv[0] not in _SCRIPT_OPTIONS or len(argv) % 2 == 0:
        return None
    if len(argv) > 3 + 2 * len(_SCRIPT_OPTIONS[argv[0]]):
        return None
    attempt = os.environ.get(TAKLER_ATTEMPT_ID)
    if not attempt or NO_TAKLER in os.environ:
        return None
    # Let Typer handle shell completion and Windows argument expansion.
    if os.name == "nt" or any(
        k.startswith("_") and k.endswith("_COMPLETE") for k in os.environ
    ):
        return None
    pairs = dict(zip(argv[1::2], argv[2::2], strict=True))
    if len(pairs) != len(argv) // 2 or any(
        not v or v.startswith("-") for v in pairs.values()
    ):
        return None
    path = pairs.pop("--node-path", os.environ.get(TAKLER_NAME))
    if not path or pairs.keys() != _SCRIPT_OPTIONS[argv[0]]:
        return None
    return dict(
        node_path=path,
        attempt_id=attempt,
        **{k[2:].replace("-", "_"): v for k, v in pairs.items()},
    )


def main():
    """Select the parser before creating a client. Never replay a started call."""
    args = sys.argv[1:]
    options = _script_options(args)
    if options is None:
        from takler.client.cli import app

        return app()
    try:
        _run_command(lambda: send_child(create_client(), args[0], **options))
    except KeyboardInterrupt:
        raise SystemExit(130) from None
