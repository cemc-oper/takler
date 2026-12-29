"""The ``takler-server`` command line interface.

The entry point is deliberately thin: it resolves the startup options, builds a
:class:`~takler.server.TaklerServer` and drives it through ``asyncio.run``.
Everything else -- snapshot restore, the scheduler main loop, the gRPC service,
the periodic and final snapshots -- already lives in ``TaklerServer``.

Two things here are contracts rather than implementation details:

* ``takler-server --help`` prints the startup options and exits with ``0``
  (requirements 15.3, 15.4). ``python -m takler.server`` is the same CLI.
* A security configuration that cannot be used aborts the start-up with a
  non-zero exit code and one line on stderr, rather than degrading to a
  plaintext or unauthenticated server (requirement 1.6). See
  :func:`serve_forever`.
* ``SIGTERM`` / ``SIGINT`` are routed to :meth:`TaklerServer.stop`, not left to
  the default handlers. The default ``SIGINT`` behaviour raises
  ``KeyboardInterrupt`` out of ``asyncio.run`` and the default ``SIGTERM``
  behaviour kills the process outright; in both cases the shutdown snapshot
  written by ``CheckpointManager.stop()`` would be lost (requirement 5.9).

``--host`` / ``--port`` additionally carry the operational precondition of
requirement 6.23: when restarting from a snapshot that holds submitted or
active jobs, they must name the same address the snapshot recorded, because the
job scripts of those in-flight jobs already hold the old address and will report
their outcome there. That precondition constrains the address this process
actually uses, no matter whether it came from the command line or from the
Connect_Config file.

Requirements: 15.3, 15.4, 5.9, 6.23, 1.6, 1.10.
"""

from __future__ import annotations

import asyncio
import contextlib
import os
import signal
from pathlib import Path
from typing import Optional

import typer

from takler.constant import DEFAULT_HOST, DEFAULT_PORT
from takler.exceptions import CoreBindingError, SecurityConfigError
from takler.server.checkpoint import CheckpointRestoreError
from takler.logging import get_logger
from takler.server import TaklerServer
from takler.server.connect_config import (
    TAKLER_CONNECT_FILE,
    TAKLER_EXCEPTION_POLICY,
    ConnectConfig,
    load_connect_config,
    resolve_address,
)


logger = get_logger("server.cli")


#: Shared tail of the ``--host`` / ``--port`` help text, spelling out the
#: operational precondition of requirement 6.23.
_ADDRESS_HELP_TAIL = (
    "when restarting from a checkpoint holding submitted or active jobs, this "
    "must be the same value the checkpoint recorded, otherwise those jobs "
    "report to the old address and stay stuck"
)

HOST_HELP = (
    f"host announced to clients and to job scripts, defaults to the "
    f"connect.yaml value or {DEFAULT_HOST}; {_ADDRESS_HELP_TAIL}"
)
PORT_HELP = (
    f"port the gRPC service listens on, defaults to the connect.yaml value "
    f"or {DEFAULT_PORT}; {_ADDRESS_HELP_TAIL}"
)
CONFIG_HELP = (
    f"path to a connect.yaml providing host / port and the checkpoint section, "
    f"or use env var {TAKLER_CONNECT_FILE}"
)
CHECKPOINT_FILE_HELP = (
    "checkpoint file path; overrides the connect.yaml value, "
    "defaults to takler.check in the current working directory"
)
CHECKPOINT_INTERVAL_HELP = (
    "seconds between two checkpoints; overrides the connect.yaml value, "
    "defaults to 120, values below 10 are rejected and fall back to 120"
)
EXCEPTION_POLICY_HELP = (
    f"how unexpected exceptions are handled, resilient or fail_fast, "
    f"or use env var {TAKLER_EXCEPTION_POLICY}; defaults to resilient"
)
#: Shared tail of the ``--tls-cert`` / ``--tls-key`` help text: the two options
#: are the highest precedence source for the pair, and the pair is all-or-nothing
#: (requirements 1.4, 1.10).
_TLS_HELP_TAIL = (
    "overrides the connect.yaml security section; the certificate and the key "
    "must be given together, configuring only one aborts the start-up"
)
TLS_CERT_HELP = f"server certificate path enabling TLS; {_TLS_HELP_TAIL}"
TLS_KEY_HELP = f"server private key path enabling TLS; {_TLS_HELP_TAIL}"


app = typer.Typer(
    add_completion=False,
    help="Start a takler server.",
)


def resolve_connect_config(config: Optional[Path] = None) -> Optional[ConnectConfig]:
    """Load the Connect_Config file, if there is one to load.

    Precedence is ``--config`` > ``TAKLER_CONNECT_FILE`` > no file at all
    (requirement 15.4). An explicitly given ``--config`` that cannot be read is
    an error the operator must see, so it propagates; a stale
    ``TAKLER_CONNECT_FILE`` inherited from the environment is only reported as a
    WARNING, because letting it abort a start-up the operator fully specified on
    the command line would be worse than starting without it.

    Parameters
    ----------
    config
        Value of ``--config``, or ``None`` when the option was omitted.

    Returns
    -------
    Optional[ConnectConfig]
        The loaded configuration, or ``None`` when no file was available.
    """
    if config is not None:
        return load_connect_config(config)

    env_path = os.environ.get(TAKLER_CONNECT_FILE)
    if env_path is None or env_path.strip() == "":
        return None

    try:
        return load_connect_config(env_path)
    except Exception as exc:  # noqa: BLE001 - a stale env var must not abort start-up
        logger.warning(
            f"Ignoring {TAKLER_CONNECT_FILE} after {type(exc).__name__}. Check the file path and YAML fields."
        )
        return None


def _install_signal_handlers(server: TaklerServer) -> None:
    """Route ``SIGTERM`` / ``SIGINT`` to :meth:`TaklerServer.stop`.

    ``stop()`` is a coroutine, so the handler schedules it as a task instead of
    awaiting it: the running loop then walks the normal shutdown flow, ending
    with the final snapshot (requirement 5.9). ``TaklerServer`` guards that flow
    so repeated signals are harmless.

    ``loop.add_signal_handler`` is unavailable on some platforms (Windows), in
    which case the signal keeps its default behaviour and the shutdown snapshot
    is best-effort.
    """
    loop = asyncio.get_running_loop()

    def request_stop(sig: signal.Signals) -> None:
        logger.info(f"received {sig.name}, stopping server...")
        loop.create_task(server.stop(), name="takler.server.stop")

    for sig in (signal.SIGINT, signal.SIGTERM):
        try:
            loop.add_signal_handler(sig, request_stop, sig)
        except (NotImplementedError, RuntimeError):
            logger.warning(
                f"cannot install a {sig.name} handler on this platform; "
                f"the shutdown checkpoint may be skipped"
            )


async def _serve(server: TaklerServer) -> None:
    """Start the server, run it until stopped, and stop it cleanly."""
    _install_signal_handlers(server)
    await server.start()
    try:
        await server.run()
    finally:
        # ``run()`` already goes through the shared shutdown flow, and that flow
        # runs at most once, so this only matters when ``run()`` was interrupted
        # (e.g. cancellation): the final snapshot still gets written.
        with contextlib.suppress(Exception):
            await server.stop()


def serve_forever(server: TaklerServer) -> None:
    """Run ``server`` in a fresh event loop until it stops.

    Kept as a separate function so tests can exercise option handling without
    binding a port.

    A :class:`~takler.exceptions.SecurityConfigError` -- a half configured TLS
    pair, an unreadable certificate or key, a missing operator secret file while
    authentication is enabled -- is raised while ``TaklerServer.start()`` runs,
    before the service accepts requests. It has no RPC boundary to travel
    through, so this is where it becomes an operator-visible failure: one line
    on stderr and exit code 1, never a silent fall back to plaintext or to an
    unauthenticated server (requirement 1.6).

    The catch sits here rather than inside :func:`_serve` on purpose: ``_serve``
    has a ``finally`` clause that calls ``server.stop()``, and a security
    configuration error means the server never finished starting, so running
    that shutdown flow over a half-started server would be shutting down
    services that were never brought up.
    """
    try:
        asyncio.run(_serve(server))
    except SecurityConfigError as exc:
        typer.echo(f"security configuration error: {exc}", err=True)
        raise typer.Exit(code=1)
    except CheckpointRestoreError as exc:
        typer.echo(f"checkpoint recovery error: {exc}", err=True)
        raise typer.Exit(code=1)
    if not server.shutdown_checkpoint_ok:
        typer.echo("final checkpoint failed; shutdown state may be lost", err=True)
        raise typer.Exit(code=1)


@app.command()
def serve(
    host: Optional[str] = typer.Option(None, "--host", help=HOST_HELP),
    port: Optional[int] = typer.Option(
        None, "--port", min=0, max=65535, help=PORT_HELP
    ),
    bind_host: Optional[str] = typer.Option(
        None,
        "--bind-host",
        help="gRPC listen interface. Use 127.0.0.1 for a local service.",
    ),
    config: Optional[Path] = typer.Option(None, "--config", help=CONFIG_HELP),
    checkpoint_file: Optional[Path] = typer.Option(
        None, "--checkpoint-file", help=CHECKPOINT_FILE_HELP
    ),
    expect_recovery: Optional[bool] = typer.Option(
        None,
        "--expect-recovery",
        help="Refuse to start without a valid primary or backup.",
    ),
    expected_sha256: Optional[str] = typer.Option(
        None,
        "--checkpoint-sha256",
        help="Require a matching checkpoint (64 lowercase hex digits).",
    ),
    checkpoint_interval: Optional[float] = typer.Option(
        None, "--checkpoint-interval", help=CHECKPOINT_INTERVAL_HELP
    ),
    exception_policy: Optional[str] = typer.Option(
        None, "--exception-policy", help=EXCEPTION_POLICY_HELP
    ),
    tls_cert: Optional[Path] = typer.Option(None, "--tls-cert", help=TLS_CERT_HELP),
    tls_key: Optional[Path] = typer.Option(None, "--tls-key", help=TLS_KEY_HELP),
    empty: bool = typer.Option(
        False,
        "--empty",
        help="Start the experimental empty loopback service. Use --port to select a port.",
    ),
) -> None:
    """Start a takler server: restore the last checkpoint, then serve."""
    from yaml import YAMLError

    if empty:
        if any(
            value is not None
            for value in (
                host,
                bind_host,
                config,
                checkpoint_file,
                expect_recovery,
                expected_sha256,
                checkpoint_interval,
                exception_policy,
                tls_cert,
                tls_key,
            )
        ):
            raise typer.BadParameter("--empty accepts only --port")
        from takler.embedded import Server

        try:
            with Server(listen=f"127.0.0.1:{port or 0}", workers=0) as service:
                service.serve()
        except (OSError, RuntimeError, ValueError) as exc:
            typer.echo(str(exc), err=True)
            raise typer.Exit(code=1) from None
        return

    try:
        connect_config = resolve_connect_config(config)
        resolved_host, resolved_port = resolve_address(host, port, connect_config)
    except (OSError, ValueError, TypeError, YAMLError) as exc:
        raise typer.BadParameter(
            f"Cannot load server configuration ({type(exc).__name__}). "
            "Check the file path, YAML fields and address.",
            param_hint="--config",
        ) from None
    try:
        server = TaklerServer(
            host=resolved_host,
            port=resolved_port,
            bind_host=bind_host,
            exception_policy=exception_policy,
            connect_config=connect_config,
            checkpoint_file=checkpoint_file,
            checkpoint_interval=checkpoint_interval,
            expect_recovery=expect_recovery,
            expected_sha256=expected_sha256,
            # Highest precedence source of the TLS pair: handed over as explicit
            # values, so the Connect_Config ``security`` section only fills in what
            # the command line left out (requirement 1.10).
            tls_cert_file=tls_cert,
            tls_key_file=tls_key,
        )
    except CoreBindingError as exc:
        typer.echo(str(exc), err=True)
        raise typer.Exit(code=1) from None
    except ValueError:
        raise typer.BadParameter(
            "Check the server options and remove any obsolete TAKLER_CORE_BACKEND setting."
        ) from None
    serve_forever(server)


def main() -> None:
    """Console script entry point of ``takler-server``."""
    app()


if __name__ == "__main__":
    main()
