import asyncio
import math
import os
import ssl
import stat
from functools import cache
from importlib import import_module
from pathlib import Path
from typing import TYPE_CHECKING, Union, Optional

from takler.exceptions import FlowStateError, SecurityConfigError, TaklerError
from takler.logging import configure, get_logger

if TYPE_CHECKING:
    from collections.abc import Iterable

    from takler.core import Flow

    from .connect_config import ConnectConfig, ExceptionPolicy, SecuritySettings

    # Imported lazily where it is used: fastapi/uvicorn sit behind the
    # ``http`` extra, so this module must stay importable without them.
    from .http_transport import HttpTransport


@cache
def _server_logger():
    return get_logger("server")


# Preserve the original named imports without initializing the scheduler
# or a logging backend when only the generated client stubs are needed.
_EXPORTS = {
    "takler.core": ("Bunch", "NodeStatus"),
    ".scheduler": ("Scheduler",),
    ".grpc_transport": ("GrpcTransport",),
    ".checkpoint": ("CheckpointManager",),
    ".audit": ("AuditLogger",),
    ".auth": ("AuthGate", "AuthInterceptor", "CredentialStore"),
    ".tls": ("build_server_credentials", "resolve_tls_paths"),
    ".zombie": ("ZombieDetector",),
    ".connect_config": (
        "AuthMode",
        "ConnectConfig",
        "ExceptionPolicy",
        "SecuritySettings",
        "ZombiePolicy",
        "resolve_audit_file",
        "resolve_auth_mode",
        "resolve_exception_policy",
        "resolve_zombie_policy",
    ),
}


def __getattr__(name):
    if name == "logger":
        return _server_logger()
    for module, names in _EXPORTS.items():
        if name in names:
            value = getattr(import_module(module, __name__), name)
            globals()[name] = value
            return value
    raise AttributeError(name)


# Permission bits of a newly created *regular* file before the umask is applied.
# ``open()`` / ``Path.write_text()`` request 0o666 and the kernel clears whatever
# the umask masks out, so ``_NEW_FILE_BASE_MODE & ~umask`` is exactly the mode a
# freshly written job script gets (Requirement 12.6).
_NEW_FILE_BASE_MODE = 0o666

# The two read bits that must stay clear for a job script -- and therefore the
# Job_Password it exports -- to be unreadable to anyone but its owner. The
# execute bits are irrelevant here (a new regular file never gets them from the
# base mode) and so are the write bits: being able to write a job script is a
# separate problem from being able to read the password out of it.
_OTHER_READ_BITS = stat.S_IRGRP | stat.S_IROTH

# The umask recommended when Auth_Mode is enabled: it clears every group and
# other bit, so job scripts come out 0o600 before takler adds the owner execute
# bit (Requirements 12.8, 17.6).
_RECOMMENDED_UMASK = 0o077


def _read_umask() -> int:
    """Return the current process umask without changing it.

    POSIX offers no way to read the umask on its own: ``os.umask(mask)`` sets a
    new value and returns the previous one. Reading it therefore means setting a
    temporary value, taking the old value back and immediately restoring it. The
    temporary value is the restrictive :data:`_RECOMMENDED_UMASK` rather than
    something permissive, so that the brief window in between cannot widen the
    permissions of a file created by another thread.

    The umask is per-process, not per-thread, so this pair of calls is only safe
    while the process is still single-threaded -- hence the one caller runs
    during startup, before any worker thread or task exists.
    """
    current = os.umask(_RECOMMENDED_UMASK)
    os.umask(current)
    return current


def _as_optional_path_str(value: Optional[Union[str, Path]]) -> Optional[str]:
    """Normalize an optional path argument to ``Optional[str]``.

    A ``Path`` becomes its string form, and a blank or whitespace-only string
    becomes ``None``: throughout takler an empty value from a config source
    means "not provided", so it must let the next precedence source apply
    rather than count as a configured path.
    """
    if value is None:
        return None
    text = str(value).strip()
    return text if text else None


class TaklerServer:
    """
    Takler server which will create three members when init:

    * bunch: A bunch for flows.
    * scheduler: A scheduler to check dependencies in loop.
    * grpc transport: A gRPC server to receive client command. When the
      ``server.http`` section of the Connect_Config asks for it, an HTTP
      transport (``http_transport``, M3, ``takler[http]``) serves the same
      commands on a second port.
    * checkpoint manager: owns the Checkpoint_File of this server process.
    """

    def __init__(
        self,
        host: Optional[str] = None,
        port: Optional[Union[str, int]] = None,
        exception_policy: "Optional[Union[str, ExceptionPolicy]]" = None,
        connect_config: "Optional[ConnectConfig]" = None,
        checkpoint_file: Optional[Union[str, Path]] = None,
        checkpoint_interval: Optional[float] = None,
        tls_cert_file: Optional[Union[str, Path]] = None,
        tls_key_file: Optional[Union[str, Path]] = None,
        *,
        bind_host: Optional[str] = None,
        scheduler_interval: Optional[float] = None,
        expect_recovery: Optional[bool] = None,
        expected_sha256: Optional[str] = None,
    ):
        """Build the bunch and the three services that operate on it.

        Args:
            host: Host name announced to clients and to job scripts.
            port: gRPC port. Use 0 to request a free port for local runs.
                Read the assigned port from ``server.port`` after startup.
            exception_policy: Explicit exception-handling policy, highest
                precedence (Requirement 2.6).
            connect_config: Loaded ``connect.yaml``. Explicit host and port
                override the corresponding fields independently.
            checkpoint_file: Explicit Checkpoint_File path, highest precedence.
                ``None`` leaves the resolution to ``CheckpointManager``, which
                falls back to ``connect_config`` and then to ``takler.check``
                relative to the current working directory (Requirement 7.3).
            expect_recovery: Refuse an empty start when restoring a deployment.
            expected_sha256: Require this checkpoint digest and fail closed if absent.
            checkpoint_interval: Explicit snapshot period in seconds, highest
                precedence (Requirement 7.2).
            tls_cert_file: Explicit server certificate path, highest precedence
                over the ``security`` section of ``connect_config``
                (Requirement 1.10).
            tls_key_file: Explicit server private key path, same precedence as
                ``tls_cert_file`` (Requirement 1.10).
            bind_host: gRPC listen interface, defaulting to all interfaces.
                Use ``127.0.0.1`` to restrict a local service to loopback.
            scheduler_interval: Positive seconds between scheduling passes.
        """
        # Child clients share the auth, config and wire modules under
        # takler.server. Load the scheduling stack only for a real server.
        from takler.core import Bunch
        from .audit import AuditLogger
        from .auth import AuthGate, AuthInterceptor, CredentialStore
        from .connect_config import (
            AuthMode,
            ZombiePolicy,
            resolve_address,
            resolve_audit_file,
            resolve_auth_mode,
            resolve_exception_policy,
            resolve_zombie_policy,
        )
        from .scheduler import DEFAULT_INTERVAL_LOOP_SECONDS, Scheduler
        from .grpc_transport import GrpcTransport
        from .checkpoint import CheckpointManager
        from .zombie import ZombieDetector

        # Resolve the effective exception-handling policy following the source
        # precedence: explicit argument > ``TAKLER_EXCEPTION_POLICY`` env var >
        # built-in default ``RESILIENT`` (Requirement 2.6).
        self.exception_policy: ExceptionPolicy = resolve_exception_policy(
            exception_policy
        )

        # Kept because several security settings live in the ``security`` section
        # of ``connect.yaml`` and are needed after construction, not just
        # forwarded to the checkpoint manager (Requirement 3.5).
        self.connect_config: Optional[ConnectConfig] = connect_config

        # Resolved once here: ``TAKLER_AUTH_MODE`` env var > the ``auth_mode``
        # field of the Connect_Config ``security`` section > ``disabled``
        # (Requirements 3.5, 3.6).
        self.auth_mode: AuthMode = resolve_auth_mode(connect_config=connect_config)

        # Resolved with the same precedence as the Auth_Mode (Requirement 3.5).
        # Held on the server because it is a server-global setting that the
        # start-up record reports together with the Auth_Mode (Requirement 3.11).
        self.zombie_policy: ZombiePolicy = resolve_zombie_policy(
            connect_config=connect_config
        )

        # Explicit TLS pair, the highest precedence source for the server
        # certificate and private key (Requirement 1.10). Only kept here; the
        # pair is turned into gRPC server credentials -- and the Connect_Config
        # ``security`` section consulted for whatever the command line left out
        # -- when the gRPC transport is started.
        self.tls_cert_file: Optional[str] = _as_optional_path_str(tls_cert_file)
        self.tls_key_file: Optional[str] = _as_optional_path_str(tls_key_file)

        # The credential store and the interceptor are built here, before any
        # service exists, because ``grpc.aio`` only accepts interceptors as an
        # argument of ``grpc.aio.server()``: there is no way to add one to a
        # server that is already constructed. Neither construction touches the
        # filesystem, so building them is safe even when authentication is off
        # and the credential files do not exist -- whether they must exist is
        # decided by the explicit start-up validation in :meth:`start`.
        security = self.security_settings
        self.credential_store: CredentialStore = CredentialStore(
            secret_file=None if security is None else security.operator_secret_file,
            whitelist_file=(
                None if security is None else security.operator_whitelist_file
            ),
        )
        # One Audit_Logger for the whole server, shared by its record points:
        # the Control_Command handler layer (Requirement 11.2)
        # and the rejection path of the Auth_Interceptor (Requirement 11.3).
        # Resolved with the usual precedence -- ``TAKLER_AUDIT_FILE`` env var >
        # the ``audit_file`` field of the Connect_Config ``security`` section >
        # no Audit_File (Requirement 3.5) -- and resolved here rather than in
        # ``start()`` because ``configure()`` needs the same value to install
        # the audit sink.
        self.audit_file: Optional[str] = resolve_audit_file(
            connect_config=connect_config
        )
        self.audit_logger: AuditLogger = AuditLogger(self.audit_file)
        # The one Auth_Gate of this server, shared by every transport's
        # authentication adapter: the gRPC interceptor below and the HTTP
        # transport's dependency, so a credential is accepted or refused
        # identically whichever port the call arrives on (M3).
        self.auth_gate: AuthGate = AuthGate(
            auth_mode=self.auth_mode,
            credential_store=self.credential_store,
            audit_logger=self.audit_logger,
        )
        self.auth_interceptor: AuthInterceptor = AuthInterceptor(gate=self.auth_gate)

        # Shared fatal-error signal. In ``FAIL_FAST`` mode the scheduler / service
        # request a clean server exit by triggering this event; ``run()`` waits on
        # it alongside the scheduler task so both modes share one clean shutdown
        # path (Requirements 2.4, 2.5, 3.4).
        self._fatal_error_event: asyncio.Event = asyncio.Event()
        # Both stop() and run() must await the same shutdown to completion.
        # A Boolean guard alone lets run() return while stop() is still
        # writing the final checkpoint, closing its event loop too early.
        self._stopped: bool = False
        self._start_claimed = False
        self._context_task: Optional[asyncio.Task] = None
        self._startup_failed = False
        self._shutdown_task: Optional[asyncio.Task] = None
        self._network_tasks: list[asyncio.Task] = []
        self.shutdown_checkpoint_ok: bool = True

        # The one Zombie_Detector of this server, built from the settings already
        # resolved above so the Scheduler receives a detector that is in force
        # from the very first Child_Command. Without this the Scheduler's
        # ``zombie_detector`` would stay ``None`` in a real server -- the "no
        # policy configured" case meant for a directly driven scheduler -- and
        # the whole feature would be unreachable in production
        # (Requirements 9.1, 10.1).
        self.zombie_detector: ZombieDetector = ZombieDetector(
            auth_mode=self.auth_mode,
            zombie_policy=self.zombie_policy,
            audit_logger=self.audit_logger,
        )

        host, port = resolve_address(host, port, connect_config)
        if scheduler_interval is None:
            scheduler_interval = DEFAULT_INTERVAL_LOOP_SECONDS
        if (
            isinstance(scheduler_interval, bool)
            or not isinstance(scheduler_interval, (int, float))
            or not math.isfinite(scheduler_interval)
            or scheduler_interval <= 0
        ):
            raise ValueError(
                "scheduler_interval must be a finite positive number of seconds"
            )
        if bind_host is not None and (
            not isinstance(bind_host, str) or not bind_host.strip()
        ):
            raise ValueError("bind_host must name a gRPC listen interface")
        self.bunch: Bunch = Bunch(host=host, port=str(port))
        self.scheduler: Scheduler = Scheduler(
            bunch=self.bunch,
            interval_main_loop=scheduler_interval,
            exception_policy=self.exception_policy,
            fatal_shutdown=self._trigger_fatal_shutdown,
            zombie_detector=self.zombie_detector,
            query_redacted_parameters=tuple(
                connect_config.security.query_redacted_parameters
            )
            if connect_config
            else (),
        )
        self.grpc_transport: GrpcTransport = GrpcTransport(
            scheduler=self.scheduler,
            host=bind_host,
            port=port,
            exception_policy=self.exception_policy,
            fatal_shutdown=self._trigger_fatal_shutdown,
            # The TLS credentials are *not* passed here: resolving them reads
            # files and may abort the start-up, which belongs to ``start()``
            # (Requirement 1.6). ``start()`` assigns them to the service before
            # it binds the port.
            interceptors=(self.auth_interceptor,),
            audit_logger=self.audit_logger,
        )
        # The HTTP transport (M3) only exists when the ``server.http`` section
        # of the Connect_Config asks for it; a gRPC-only deployment -- the
        # default, and the only shape available without the ``takler[http]``
        # extra -- keeps ``http_transport`` as ``None`` and never touches
        # fastapi.
        self.http_transport: Optional["HttpTransport"] = self._build_http_transport()
        # The manager keeps a reference to the same live bunch the scheduler and
        # the gRPC transport hold, so a restored snapshot is visible to both
        # without any of them being re-wired (Requirements 5.1, 6.1).
        self.checkpoint_manager: CheckpointManager = CheckpointManager(
            bunch=self.bunch,
            checkpoint_file=checkpoint_file,
            interval=checkpoint_interval,
            expect_recovery=expect_recovery,
            expected_sha256=expected_sha256,
            connect_config=connect_config,
        )
        self.scheduler.checkpoint_manager = self.checkpoint_manager
        self.checkpoint_manager.query_scheduler = self.scheduler
        from .recovery.service import RecoveryService

        self.recovery = RecoveryService(
            self.checkpoint_manager, self.auth_gate, self.audit_logger
        )
        self.scheduler.recovery_service = self.recovery
        self.scheduler.recovery_authority = self.recovery.remote_authority

    @property
    def security_settings(self) -> "Optional[SecuritySettings]":
        """The ``security`` section of the Connect_Config, or ``None``.

        ``None`` when the server runs without a config file at all. Every
        consumer treats that the same way as an all-default section, so the
        command line options alone can still enable TLS (Requirement 1.10).
        """
        if self.connect_config is None:
            return None
        return self.connect_config.security

    def _build_http_transport(self) -> Optional["HttpTransport"]:
        """Build the HTTP transport when the Connect_Config asks for one.

        The ``server.http`` section is the only switch: absent means gRPC-only
        and this returns ``None``. When the section is present the
        ``takler[http]`` extra becomes a hard requirement -- importing it here,
        lazily, is what keeps a gRPC-only deployment free of the fastapi
        dependency; a missing extra is reported as a startup error naming the
        fix rather than as a raw ImportError.

        The transport shares this server's scheduler, exception policy,
        fatal-shutdown trigger, audit logger and -- through the gate -- its
        credential store, so the two listeners differ only in wire encoding.
        """
        http_settings = None
        if self.connect_config is not None:
            http_settings = self.connect_config.server.http
        if http_settings is None:
            return None

        try:
            import fastapi  # noqa: F401
            import uvicorn  # noqa: F401
        except ImportError as exc:
            raise TaklerError(
                f"the server.http section of the Connect_Config enables the "
                f"HTTP transport on port {http_settings.port}, but the HTTP "
                f"dependencies are not installed ({exc.name}); install takler "
                f"with the http extra: pip install 'takler[http]'"
            ) from exc

        from .http_transport import HttpTransport

        return HttpTransport(
            scheduler=self.scheduler,
            host=http_settings.host,
            port=int(http_settings.port),
            exception_policy=self.exception_policy,
            fatal_shutdown=self._trigger_fatal_shutdown,
            gate=self.auth_gate,
            audit_logger=self.audit_logger,
            tls_cert_file=http_settings.tls_cert_file,
            tls_key_file=http_settings.tls_key_file,
        )

    def _trigger_fatal_shutdown(self):
        """Signal that the server must exit (the ``FAIL_FAST`` path).

        Sets the shared fatal-error event so that ``run()`` -- which waits on it
        together with the scheduler task -- wakes up and drives the shared clean
        shutdown flow. Safe to call more than once.
        """
        self._fatal_error_event.set()

    def _check_job_script_umask(self):
        """Warn once at startup when the umask leaves job scripts world-readable.

        A job script exports ``TAKLER_PASS``, and its read/write bits come from
        the process umask (Requirement 12.6). Under the common default umask
        ``0022`` the script is group- and other-readable, so on a shared file
        system every account can read the Job_Password of every in-flight job and
        authentication buys nothing. When Auth_Mode is enabled, that combination
        earns exactly one WARNING naming the current umask, the risk and the
        recommended value (Requirement 12.8).

        Nothing is warned about when Auth_Mode is disabled: without
        authentication the password is not a credential in the first place.

        This runs once, from :meth:`start`. Checking per job script instead would
        emit one identical line per task, which for a flow with a thousand tasks
        is a thousand lines saying the same thing.
        """
        from .connect_config import AuthMode

        if self.auth_mode is not AuthMode.ENABLED:
            return

        current_umask = _read_umask()
        # Mode a new regular file ends up with, then the group / other read bits
        # within it. Non-zero means someone other than the owner can read it.
        new_file_mode = _NEW_FILE_BASE_MODE & ~current_umask
        if not new_file_mode & _OTHER_READ_BITS:
            return

        _server_logger().warning(
            f"umask {current_umask:04o} lets users other than the owner read "
            f"newly created files (a job script would be {new_file_mode:04o}); "
            f"job scripts export TAKLER_PASS, so on a shared file system the "
            f"one-time password of every running job is readable by other "
            f"accounts and authentication is defeated; "
            f"set the server process umask to {_RECOMMENDED_UMASK:04o}."
        )

    def _resolve_http_tls(
        self, fallback_cert_file: Optional[str], fallback_key_file: Optional[str]
    ) -> None:
        """Resolve and validate the HTTP listener's TLS pair.

        Precedence: the ``tls_cert_file`` / ``tls_key_file`` of the
        ``server.http`` section win as a pair; both unset falls back to the
        pair the gRPC listener resolved (command line > ``security`` section),
        so one certificate covers both listeners of one server; that pair
        being unset too leaves the HTTP listener plaintext, which the
        transport's start-up record states as a WARNING -- the recommended
        shape behind a TLS-terminating reverse proxy.

        The pair is all-or-nothing, like the gRPC one (Requirement 1.4), and
        it is validated here -- before any listener has started -- by loading
        it into a throwaway SSL context: a half configured, unreadable or
        mismatched pair aborts the start-up with a
        :class:`~takler.exceptions.SecurityConfigError` rather than surfacing
        as a uvicorn failure after the gRPC listener is already serving
        (Requirement 1.6).
        """
        http_settings = self.connect_config.server.http
        cert_file = _as_optional_path_str(http_settings.tls_cert_file)
        key_file = _as_optional_path_str(http_settings.tls_key_file)
        if (cert_file is None) != (key_file is None):
            given = "tls_cert_file" if cert_file is not None else "tls_key_file"
            missing = "tls_key_file" if cert_file is not None else "tls_cert_file"
            message = (
                f"the server.http section configures {given} but not "
                f"{missing}; the certificate and the private key of the HTTP "
                f"listener must be given together -- configure both, or "
                f"neither to inherit the gRPC listener's pair"
            )
            _server_logger().error(message)
            raise SecurityConfigError(message)
        if cert_file is None:
            cert_file, key_file = fallback_cert_file, fallback_key_file
        if cert_file is None:
            return

        context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
        try:
            context.load_cert_chain(cert_file, key_file)
        except (OSError, ssl.SSLError) as exc:
            message = (
                f"cannot load the TLS pair of the HTTP listener "
                f"(certificate {cert_file!r}, key {key_file!r}): "
                f"{type(exc).__name__}: {exc}"
            )
            _server_logger().error(message)
            raise SecurityConfigError(message) from exc

        self.http_transport.tls_cert_file = cert_file
        self.http_transport.tls_key_file = key_file

    def _start_security(self):
        """Validate the security configuration and report the resulting posture.

        Three things happen here, in this order, and all of them before the
        service binds its port:

        1. the credential files are validated against the Auth_Mode, which
           aborts the start-up when authentication is enabled but the
           Operator_Secret_File is unusable (Requirements 7.3, 7.4);
        2. the TLS pair is turned into gRPC server credentials, which aborts the
           start-up when the pair is half configured or unreadable
           (Requirements 1.4, 1.5), and is handed to the gRPC transport so it
           can pick ``add_secure_port`` over ``add_insecure_port``
           (Requirements 1.1, 1.2);
        3. the effective Auth_Mode is stated in the log.

        Both failures raise :class:`~takler.exceptions.SecurityConfigError`,
        which the Server_CLI turns into one line on stderr and exit code 1
        (Requirement 1.6). Refusing to start is the point: an operator who asked
        for TLS or for authentication and silently got neither has no way to
        find out, because both sides of the wire keep working.

        The Auth_Mode record is asymmetric on purpose. ``enabled`` is an INFO
        naming the Auth_Mode, the Zombie_Policy and the Operator_Whitelist_File,
        which is the configuration an operator wants echoed back after a change
        (Requirement 3.11). ``disabled`` is a WARNING spelling out what it means
        in practice -- any caller who can reach the port may run a
        Control_Command -- because it is the default, and therefore the state a
        server ends up in without anyone choosing it (Requirement 3.12).
        """
        # Raises when authentication is enabled but the secret file is unusable;
        # also warns about a missing whitelist and about wide file permissions.
        self.credential_store.validate_at_startup(self.auth_mode)

        security = self.security_settings
        # Resolved separately from the credentials because the INFO record of
        # Requirement 1.7 names the certificate file, and a ServerCredentials
        # object does not remember where its bytes came from.
        from .connect_config import AuthMode
        from .tls import build_server_credentials, resolve_tls_paths

        cert_file, key_file = resolve_tls_paths(
            security, self.tls_cert_file, self.tls_key_file
        )
        # Warns about the mTLS extension point, raises on a half configured or
        # unreadable pair, returns ``None`` when TLS is simply not configured.
        credentials = build_server_credentials(
            security, self.tls_cert_file, self.tls_key_file
        )
        self.grpc_transport.server_credentials = credentials
        self.grpc_transport.tls_cert_file = cert_file

        if self.http_transport is not None:
            self._resolve_http_tls(cert_file, key_file)

        if self.auth_mode is AuthMode.ENABLED:
            whitelist_file = self.credential_store.whitelist_file
            _server_logger().info(
                f"authentication enabled: auth_mode={self.auth_mode.value}, "
                f"zombie_policy={self.zombie_policy.value}, "
                f"operator_whitelist_file="
                f"{None if whitelist_file is None else str(whitelist_file)!r}"
            )
        else:
            _server_logger().warning(
                f"authentication is disabled (auth_mode="
                f"{self.auth_mode.value}): any caller able to reach the served "
                f"port may run control commands such as requeue, suspend, force "
                f"and load, and may read the whole node tree; set auth_mode to "
                f"{AuthMode.ENABLED.value!r} to require operator credentials"
            )

    @property
    def port(self) -> int:
        """The gRPC port, including the assigned value after binding port zero."""
        return self.grpc_transport.port

    async def __aenter__(self) -> "TaklerServer":
        """Start serving on the caller's running event loop."""
        self._context_task = await start_server(self)
        return self

    async def __aexit__(self, exc_type, exc, traceback) -> None:
        running = self._context_task
        self._context_task = None
        try:
            await self.stop()
        finally:
            if running is not None:
                await running

    def add_flow(self, flow: "Union[Flow, str]") -> "Flow":
        """Attach a Flow or create one by name, leaving Begin to the caller.

        Returns the live Python object. Use Replace to change an existing
        definition. A checkpoint restored at startup supersedes preloaded flows.
        """
        from takler.core import Flow

        if not isinstance(flow, (Flow, str)):
            raise TypeError("add_flow expects a Flow or a name")
        self._check_new_flow(flow if isinstance(flow, str) else flow.name)
        return self.bunch.add_flow(flow)

    def _check_new_flow(self, name: str) -> None:
        self.bunch._require_control()
        if self._stopped or self._startup_failed or self._shutdown_task is not None:
            raise FlowStateError("Cannot add a Flow to a stopped server", name)
        if self.bunch.find_flow(name) is not None:
            raise FlowStateError(
                f"Flow {name!r} already exists. Use Replace to change it.", name
            )

    def add_flows(self, flows: "Iterable[Flow]") -> "tuple[Flow, ...]":
        """Attach existing Flow objects together in one synchronous registration.

        Pass complete definitions so that absolute trigger paths and limit
        claims can be checked across the batch and existing flows. Returns
        the same objects in input order. If registration fails no Flow joins
        the service. Like :meth:`add_flow`, this does not begin the workflows.
        Build large sets before serving to keep the event loop responsive.
        """
        self.bunch._require_control()
        from takler.core import Flow

        additions = tuple(flows)
        names = set()
        for flow in additions:
            if not isinstance(flow, Flow):
                raise TypeError("add_flows expects an iterable of Flow objects")
            self._check_new_flow(flow.name)
            if flow.name in names:
                raise FlowStateError("Duplicate Flow in batch", flow.name)
            names.add(flow.name)
        if additions:
            self.bunch._native_tree.attach(additions, complete=True)
        return additions

    async def serve(self, *, until_complete: bool = False) -> None:
        """Start this server and run it until stopped.

        With `until_complete=True`, stop when all flows are complete.
        An empty service waits for a client to load and begin a flow.
        This option never begins a flow or resumes a restored service.
        """
        if until_complete:
            await _run_until_complete(self, check_interval=0.25, grace=0)
        else:
            await self.start()
            await self.run()

    async def start(self):
        """
        Start services:

        * configure logging
        * check the umask that job script permissions will be derived from
        * validate the security configuration and report the security posture
        * restore the bunch from the Checkpoint_File
        * start scheduler
        * start the gRPC transport
        * start the periodic snapshot task

        The order is the contract. The umask check reads the process umask with a
        set-and-restore pair, so it must run while the process is still
        single-threaded, i.e. before any service is started (Requirement 12.8).
        ``restore()`` runs synchronously before the scheduler is started, so the
        very first dependency resolution already sees the restored node tree
        (Requirement 6.1), and the periodic snapshot task is created last, so its
        first write cannot race the restore (Requirement 5.1).
        """
        if self._stopped or self._shutdown_task is not None:
            raise RuntimeError("server has already stopped")
        if self._start_claimed:
            raise RuntimeError(
                "server has already started. Create a new TaklerServer to restart"
            )
        self._start_claimed = True
        try:
            await self._start_services()
        except BaseException:
            self._startup_failed = True
            raise

    async def _start_services(self):
        self._startup_failed = False
        from takler.core.task_node import ensure_synchronous_tasks

        # Reject an in-memory async task before any startup service is active.
        ensure_synchronous_tasks(self.bunch)

        # Configure logging before the first server record is emitted so that
        # startup, command, and shutdown activity is captured at the configured
        # level and destinations. Only the Audit_File is passed explicitly: the
        # rest is derived from environment variables and built-in defaults
        # (Requirements 10.1, 10.2), while the Audit_File may come from the
        # ``security`` section of the Connect_Config, which the logging
        # subsystem does not read (Requirements 11.1, 11.12).
        #
        # Configuration is guarded so that any failure does not abort server
        # startup: on failure we fall back to a console sink at INFO, emit a
        # WARNING describing the failure, and let startup proceed
        # (Requirements 10.3, 10.4).
        #
        # The Audit_File is passed only when one is configured, so that a server
        # without auditing calls ``configure()`` with no explicit argument at
        # all and the whole configuration keeps coming from the environment and
        # the defaults, exactly as in M1.
        configure_kwargs = {}
        if self.audit_file is not None:
            configure_kwargs["audit_file"] = self.audit_file
        try:
            configure(**configure_kwargs)
        except Exception as exc:  # noqa: BLE001 - never let logging abort startup
            try:
                configure(level="INFO", console=True)
            except Exception:  # noqa: BLE001 - keep the fallback itself robust
                # Even the fallback configuration failed; do not let startup
                # crash. The logging subsystem applies a default INFO-to-console
                # configuration lazily on first use, so logging still works.
                pass
            get_logger("server").warning(
                f"logging configuration failed, falling back to console at INFO: {exc}"
            )

        _server_logger().info("start server...")

        # Reading the umask needs a set-and-restore pair (see ``_read_umask``),
        # which is only safe while the process is single-threaded. Hence this
        # position: after ``configure()`` so the WARNING reaches the configured
        # destinations, before ``restore()`` and before any of the three services
        # -- and therefore any worker thread or task -- exists (Requirement 12.8).
        self._check_job_script_umask()

        # Before ``restore()``: an unusable security configuration must abort the
        # start-up while nothing has been brought up yet, so the Server_CLI can
        # exit non-zero without a half-started server to shut down
        # (Requirement 1.6).
        self._start_security()

        # Restore before any scheduler or transport starts. An invalid recovery
        # pair aborts startup instead of opening an empty scheduling service.
        self.checkpoint_manager.restore()
        ensure_synchronous_tasks(self.bunch)
        tree = getattr(self.bunch, "_native_tree", None)
        if tree is not None:
            tree.flush()
        self.scheduler.last_checkpoint_at = self.checkpoint_manager.last_checkpoint_at
        self.scheduler.restore_summary = self.checkpoint_manager.restore_summary
        # An ephemeral port is published by the transport once gRPC has
        # reserved it. Build the initial version only once in either case.
        if self.port:
            self.scheduler.version_store.rebuild(
                state_version=self.scheduler.query_changes.revision
            )
        try:
            await self.scheduler.start()
            await self.grpc_transport.start()
            if self.http_transport is not None:
                await self.http_transport.start()
            await self.checkpoint_manager.start()
            self.checkpoint_manager.cancellations.start()
        except BaseException:
            # A failed start cannot publish a final checkpoint. Unwind
            # listeners already opened, even if this coroutine was cancelled.
            self._stopped = True
            self.scheduler.begin_shutdown()
            if self.http_transport is not None:
                await self.http_transport.stop()
            await self.grpc_transport.stop()
            await self.scheduler.stop()
            self.scheduler.query_service.close()
            if tree is not None:
                tree.close()
            raise
        _server_logger().info("start server...done")

    async def run(self):
        """
        Run services:

        * run the gRPC transport
        * run scheduler

        ``run()`` returns when either the scheduler task finishes (e.g. after a
        normal ``stop()``) or the shared fatal-error event fires (the
        ``FAIL_FAST`` path). In both cases it drives the same clean shutdown flow
        as :meth:`stop` before returning, so the two modes share one identical
        clean shutdown path (Requirements 2.4, 2.5, 3.4).
        """
        if self._shutdown_task is not None:
            await self._shutdown()
            return
        if self._network_tasks:
            raise RuntimeError("server is already running")
        loop = asyncio.get_running_loop()
        self._network_tasks.append(
            loop.create_task(
                self.grpc_transport.run(), name="takler.server.network_service"
            )
        )
        if self.http_transport is not None:
            self._network_tasks.append(
                loop.create_task(
                    self.http_transport.run(), name="takler.server.http_transport"
                )
            )
        scheduler_task = loop.create_task(
            self.scheduler.run(), name="takler.server.scheduler"
        )
        fatal_task = loop.create_task(
            self._fatal_error_event.wait(), name="takler.server.fatal"
        )
        try:
            done, _ = await asyncio.wait(
                {scheduler_task, fatal_task, *self._network_tasks},
                return_when=asyncio.FIRST_COMPLETED,
            )
            for task in done:
                task.result()
        finally:
            fatal_task.cancel()
            await self._shutdown()
            await asyncio.gather(scheduler_task, fatal_task, return_exceptions=True)

    async def _shutdown(self):
        """
        Clean shutdown flow shared by :meth:`stop` and :meth:`run`.

        Both callers await the same task, including the final checkpoint.
        Shielding it lets shutdown finish if one waiter is cancelled.
        """
        if self._startup_failed:
            # Even an unconditional stop() in a caller's finally block must
            # leave a rejected recovery pair untouched.
            return
        task = self._shutdown_task
        if task is None:
            # Close the process-start gate before create_task yields. Deferred
            # shell submissions must not start while transports are stopping.
            self.scheduler.begin_shutdown()
            task = asyncio.create_task(self._shutdown_once())
            self._shutdown_task = task
        try:
            await asyncio.shield(task)
        except asyncio.CancelledError:
            # The final writer may still need this caller's event loop.
            await asyncio.shield(task)
            raise

    async def _shutdown_once(self):
        """Stop services once, with the final checkpoint after the scheduler.

        The checkpoint manager is stopped last on purpose: its ``stop()`` writes
        the final snapshot, and by then no RPC handler and no scheduler pass can
        still change the bunch, so that snapshot is a consistent view of a
        quiesced tree (Requirement 5.9).
        """
        self._stopped = True
        self.bunch._service_stopping = True
        _server_logger().info("stop server...")
        await self.grpc_transport.stop()
        if self.http_transport is not None:
            await self.http_transport.stop()
        if self._network_tasks:
            await asyncio.gather(*self._network_tasks, return_exceptions=True)
            self._network_tasks.clear()
        await self.recovery.drain()
        await self.checkpoint_manager.cancellations.stop()
        await self.scheduler.stop()
        self.scheduler.query_service.close()
        # Cancels the periodic task and reports the final write outcome.
        try:
            self.shutdown_checkpoint_ok = (
                await self.checkpoint_manager.stop() is not False
            )
        finally:
            tree = getattr(self.bunch, "_native_tree", None)
            if tree is not None:
                tree.close()
        _server_logger().info("stop server...done")

    async def stop(self):
        """
        Stop all services:

        * stop the gRPC transport
        * stop scheduler
        """
        # Record the server shutdown event at INFO level through the named
        # "server" logger, mirroring the start event (Requirement 10.7).
        await self._shutdown()


async def run_server_until_complete(server: TaklerServer, check_interval: int = 10):
    """
    Start and run takler server until all flows in bunch are complete.

    Parameters
    ----------
    server
    check_interval
        check interval seconds

    Examples
    --------
    Run a simple flow.

    >>> import asyncio
    >>> from takler.core import Flow
    >>> from takler.server import TaklerServer, run_server_until_complete
    >>> server = TaklerServer(host="login_a06", port=33083)
    >>> flow = Flow("flow1")
    >>> task1 = flow.add_task("task1")
    >>> server.bunch.add_flow(flow)
    >>> flow.begin()
    >>> asyncio.run(run_server_until_complete(server))

    """
    await _run_until_complete(server, check_interval, grace=10)


async def _run_until_complete(
    server: TaklerServer, check_interval: float, *, grace: int
) -> None:
    running = await start_server(server)
    completed = asyncio.create_task(wait_server_until_complete(server, check_interval))
    try:
        done, _ = await asyncio.wait(
            {running, completed}, return_when=asyncio.FIRST_COMPLETED
        )
        if running in done:
            await running
        else:
            await completed
            if grace:
                await stop_server(server, grace)
            else:
                await server.stop()
    finally:
        completed.cancel()
        # A failed status read was already awaited above. Re-raising it
        # here would skip shutdown and leave the listener alive.
        await asyncio.gather(completed, return_exceptions=True)
        try:
            if server._shutdown_task is None:
                await server.stop()
        finally:
            await running


async def start_server(server: TaklerServer):
    """
    Start server, and run the server in current running loop.

    Parameters
    ----------
    server
        takler server
    """
    await server.start()
    loop = asyncio.get_running_loop()
    task = loop.create_task(server.run(), name="takler.server")
    # Enter the run coroutine before exposing a cancellable task to its caller.
    try:
        await asyncio.sleep(0)
    except asyncio.CancelledError:
        await server.stop()
        await task
        raise
    return task


async def wait_server_until_complete(server: TaklerServer, check_interval: int = 10):
    """
    Loop check until all flows in bunch are complete.

    Parameters
    ----------
    server
        takler server with some flows.
    check_interval
        sleep seconds between checks.
    """
    from takler.core import NodeStatus

    while True:
        status = server.bunch.get_node_status()
        if status == NodeStatus.complete:
            break

        await asyncio.sleep(check_interval)


async def stop_server(server: TaklerServer, seconds_before_stop: int = 10):
    """
    Stop takler server.

    Parameters
    ----------
    server
        takler server.
    seconds_before_stop
        sleep seconds before stop the server.
    """
    _server_logger().info(
        f"all flows are complete, about to exit, sleep for {seconds_before_stop} seconds..."
    )
    await asyncio.sleep(seconds_before_stop)
    _server_logger().info("stop server...")
    await server.stop()
    _server_logger().info("stop server...done")
