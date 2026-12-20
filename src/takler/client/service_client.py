"""The client used by ``takler-client-py``, the TUI and user scripts.

``TaklerServiceClient`` is the command surface: one method per command, the
console printing of a command's outcome, and QueryDocument v1 pagination.
Everything the wire imposes -- the connection lifecycle, the request/response
encoding, the Credential_Metadata, the retry loop with its per-attempt
deadline and status-code mapping -- lives in the
:class:`~takler.client.transport.ClientTransport` the client delegates to
(requirement 9.1), a :class:`~takler.client.grpc_transport.GrpcTransport`
unless another transport is injected. The command methods therefore speak
DTOs and payload dicts only; they never touch a generated class.

Note the split between the ``xxx()`` methods, which own a connection for the
duration of one command (:meth:`TaklerServiceClient._guarded`, requirements
11.4 - 11.6), and the ``run_command_xxx`` / ``run_request_xxx`` methods,
which assume an already established one: the TUI keeps one connection open
across many calls and only uses the latter.

Business failures are not retried and not raised: a response carrying a non
zero ``flag`` is handed back to the caller unchanged (requirement 9.7), and
the CLI turns its Error_Code into an exit code.

Requirements: 9.1, 9.5, 9.6, 9.7, 11.1, 11.2, 11.3, 11.4, 11.5, 11.6,
2.1, 2.2, 2.4, 2.6, 2.8, 8.1, 8.2, 8.3, 8.4, 8.5, 8.7, 8.8, 8.9.
"""

from __future__ import annotations

import sys
import time
import tempfile
import shutil
from datetime import datetime
from functools import cached_property
from typing import TYPE_CHECKING, Callable, List, Optional, TypeVar, Union

from takler.client.credentials import (
    resolve_ca_file,
    resolve_secret_file,
    resolve_server_name,
)
from takler.client.grpc_transport import (
    SSL_TARGET_NAME_OVERRIDE_OPTION,
    build_channel_credentials,
)
from takler.client.retry import DEFAULT_SINGLE_TIMEOUT
from takler.client.transport import (
    ClientTransport,
    build_client_transport,
    resolve_transport,
)
from takler.constant import DEFAULT_HOST, DEFAULT_PORT
from takler.exceptions import QueryResponseError
from takler.protocol.names import Command
from takler.protocol.error_code import error_name_for_code

if TYPE_CHECKING:
    from takler.server.connect_config import ConnectConfig
    from takler.client.query_client import QueryClient, QuerySnapshot
    from takler.client.monitor import MonitorSession
    from takler.client.recovery import RecoveryClient

__all__ = [
    "SSL_TARGET_NAME_OVERRIDE_OPTION",
    "TaklerServiceClient",
    "build_channel_credentials",
]


T = TypeVar("T")


class TaklerServiceClient:
    """The command surface of the takler client.

    Notes
    -----
    If HPC login node's name is used, should set an environment to use native DNS resolver.

        export GRPC_DNS_RESOLVER=native

    Or use GOLANG version client.
    """

    def __init__(
        self,
        host: str = DEFAULT_HOST,
        port: Union[int, str] = DEFAULT_PORT,
        single_timeout: float = DEFAULT_SINGLE_TIMEOUT,
        retry_window: Optional[float] = None,
        clock: Callable[[], float] = time.monotonic,
        sleep: Callable[[float], None] = time.sleep,
        ca_file: Optional[str] = None,
        server_name: Optional[str] = None,
        secret_file: Optional[str] = None,
        connect_config: Optional[ConnectConfig] = None,
        transport: Optional[ClientTransport] = None,
        transport_name: Optional[str] = None,
    ):
        """
        Parameters
        ----------
        host
            Server host.
        port
            Server port.
        single_timeout
            Per attempt deadline in seconds, handed to every call
            (requirement 9.2).
        retry_window
            Retry_Window in seconds. ``None`` means "resolve it from
            ``TAKLER_TIMEOUT`` and the command kind" (requirements 9.9 - 9.11).
        clock
            Monotonic time source used to measure the Retry_Window.
        sleep
            Blocking sleep used between retries. Together with ``clock`` this is
            the injection point that lets tests span a long outage instantly.
        ca_file
            CA certificate file the client trusts, as the highest precedence
            source of :func:`~takler.client.credentials.resolve_ca_file`
            (m2 requirement 2.3). ``None`` falls through to
            ``TAKLER_TLS_CA_FILE``, then to ``connect_config``, then to "no CA",
            which means an unencrypted channel (m2 requirement 2.2).
        server_name
            Host name the server certificate is verified against, as the highest
            precedence source of
            :func:`~takler.client.credentials.resolve_server_name`
            (m2 requirement 2.5).
        secret_file
            Operator_Secret_File the client reads its ``takler-secret`` from, as
            the highest precedence source of
            :func:`~takler.client.credentials.resolve_secret_file`
            (m2 requirement 8.6). ``None`` falls through to
            ``TAKLER_SECRET_FILE``, then to ``connect_config``, then to "no
            shared secret", which means Operator_Commands carry no
            ``takler-secret`` and the server decides whether to refuse them
            (m2 requirement 8.7).
        connect_config
            A loaded Connect_Config whose ``security`` section supplies the
            third precedence level of all three values, or ``None`` when no
            config file is in play. Passed in rather than loaded here, so that
            the address, the TLS knobs and the secret file path come from the
            same parse of the same file.
        transport
            The transport to call through. ``None`` builds the transport
            selected by :func:`~takler.client.transport.resolve_transport`
            from ``transport_name``, ``connect_config`` and the environment
            -- a :class:`~takler.client.grpc_transport.GrpcTransport` unless
            ``http`` is selected (M3 task 8, ``takler[http]``). Injectable so
            a test can drive the command surface without a wire.
        transport_name
            The highest precedence source of the transport selection
            (``"grpc"`` or ``"http"``); ``None`` falls through to the
            ``transport`` field of the Connect_Config ``server`` section,
            then to ``TAKLER_TRANSPORT``, then to gRPC. Ignored when
            ``transport`` is injected.
        """
        if transport is None:
            # Both resolutions read the environment and the config, neither
            # of which changes during one command, so they happen once here
            # rather than per channel or per call.
            transport = build_client_transport(
                resolve_transport(transport_name, connect_config),
                host=host,
                port=port,
                single_timeout=single_timeout,
                retry_window=retry_window,
                clock=clock,
                sleep=sleep,
                ca_file=resolve_ca_file(ca_file, connect_config),
                server_name=resolve_server_name(server_name, connect_config),
                secret_file=resolve_secret_file(secret_file, connect_config),
            )
        self.transport: ClientTransport = transport

    def open_monitor(
        self,
        *,
        scope_path: str = "/",
        depth: int | None = None,
        field_groups=None,
        interval: float = 0.25,
        timeout: float = 15,
        max_rebuilds: int = 2,
        on_update=None,
    ) -> MonitorSession:
        """Start an independent reader. Use it as a context manager or close it explicitly."""
        from takler.client._monitor_transport import MonitorConnection
        from takler.client.monitor import MonitorSession
        from takler.protocol.monitor_v1 import FULL_DEFAULT_GROUPS, Selection

        selection = Selection(
            scope_path=scope_path,
            depth=depth,
            field_groups=list(
                FULL_DEFAULT_GROUPS if field_groups is None else field_groups
            ),
        )
        return MonitorSession(
            MonitorConnection(self.transport),
            selection,
            interval=interval,
            timeout=timeout,
            max_rebuilds=max_rebuilds,
            on_update=on_update,
        ).open()

    @cached_property
    def recovery(self) -> RecoveryClient:
        """Use the separate versioned operator service with no automatic retries."""
        from takler.client.recovery import RecoveryClient

        return RecoveryClient(self.transport)

    @cached_property
    def query_client(self) -> QueryClient:
        from takler.client.query_client import QueryClient

        return QueryClient(self.transport)

    # Address and TLS knobs delegate to the transport, so the long-standing
    # attribute surface stays valid -- and stays writable, which is what the
    # TUI and the tests use -- no matter which transport sits behind it.

    @property
    def host(self) -> str:
        return self.transport.host

    @host.setter
    def host(self, value: str) -> None:
        self.transport.host = value

    @property
    def port(self) -> str:
        return self.transport.port

    @port.setter
    def port(self, value: Union[int, str]) -> None:
        self.transport.port = str(value)

    def set_host_port(self, host: str, port: Union[int, str]):
        self.host = host
        self.port = port

    @property
    def listen_address(self) -> str:
        """
        str: server's listen address
        """
        return self.transport.listen_address

    @property
    def ca_file(self) -> Optional[str]:
        return self.transport.ca_file

    @ca_file.setter
    def ca_file(self, value: Optional[str]) -> None:
        self.transport.ca_file = value

    @property
    def server_name(self) -> Optional[str]:
        return self.transport.server_name

    @server_name.setter
    def server_name(self, value: Optional[str]) -> None:
        self.transport.server_name = value

    @property
    def secret_file(self) -> Optional[str]:
        return self.transport.secret_file

    @secret_file.setter
    def secret_file(self, value: Optional[str]) -> None:
        self.transport.secret_file = value

    @property
    def channel(self):
        """The gRPC channel of the transport, when it has one.

        A gRPC-specific escape hatch: the TUI drives the stub directly for its
        polling loop, which predates the transport abstraction and is folded
        into it with the TUI's own transport migration. ``None`` when no
        channel is open or the transport keeps none.
        """
        return getattr(self.transport, "channel", None)

    @channel.setter
    def channel(self, value) -> None:
        self.transport.channel = value

    @property
    def stub(self):
        """The gRPC stub of the transport, when it has one.

        Same escape hatch as :attr:`channel`.
        """
        return getattr(self.transport, "stub", None)

    @stub.setter
    def stub(self, value) -> None:
        self.transport.stub = value

    # Connection lifecycle -----------------------------------------------

    def create_channel(self):
        """Open the transport's channel. See ``GrpcTransport.create_channel``."""
        self.transport.create_channel()

    def create_stub(self):
        return self.transport.create_stub()

    def start(self):
        """Open the connection."""
        self.transport.open()

    def shutdown(self):
        self.transport.close()

    def close_channel(self):
        """
        Close the connection, at most once.

        Calling it without an established channel returns silently
        (requirement 11.4), which is what makes the ``try/finally`` in
        :meth:`_guarded` safe even when the failure happened before the channel
        existed.
        """
        self.transport.close()

    def _guarded(self, body: Callable[[], T]) -> T:
        """Run ``body`` with an established connection, always closing it.

        The ``finally`` is what requirement 11.6 asks for: an exception raised
        by the command reaches the caller only after the channel has been
        closed, so a failing command cannot leak a channel.
        """
        self.start()
        try:
            return body()
        finally:
            self.close_channel()

    @staticmethod
    def _print_response(response) -> None:
        """Print the response's Error_Code classification name.

        The raw ``flag`` integer used to be printed, which told the operator
        nothing; the classification name is readable both for humans and for
        scripts that grep the output.
        """
        from takler.protocol.commands import BatchResponse

        if isinstance(response, BatchResponse):
            for item in response.results:
                print(
                    f"[{item.index}] {item.target} {error_name_for_code(item.flag)} effect={item.effect}: {item.message}"
                )
            print(response.message)
        print(f"received: {error_name_for_code(response.flag)}")

    # Child command -------------------------------------------------

    def _send_child(self, command, payload):
        response = self.transport.call(command, payload)
        self._print_response(response)
        return response

    def init(self, node_path: str, task_id: str, attempt_id: str = ""):
        self._check_attempt_id(attempt_id)
        return self._guarded(
            lambda: self.run_command_init(
                node_path=node_path, task_id=task_id, attempt_id=attempt_id
            )
        )

    def run_command_init(self, node_path: str, task_id: str, attempt_id: str = ""):
        self._check_attempt_id(attempt_id)
        return self._send_child(
            Command.INIT,
            {"node_path": node_path, "task_id": task_id, "attempt_id": attempt_id},
        )

    @staticmethod
    def _check_attempt_id(attempt_id: str) -> None:
        from uuid import UUID

        from takler.exceptions import InvalidRequestError

        try:
            if not attempt_id or str(UUID(attempt_id)) != attempt_id:
                raise ValueError
        except (ValueError, AttributeError):
            raise InvalidRequestError("invalid or missing attempt_id") from None

    def complete(self, node_path: str, attempt_id: str = ""):
        self._check_attempt_id(attempt_id)
        return self._guarded(
            lambda: self.run_command_complete(
                node_path=node_path, attempt_id=attempt_id
            )
        )

    def run_command_complete(self, node_path: str, attempt_id: str = ""):
        self._check_attempt_id(attempt_id)
        return self._send_child(
            Command.COMPLETE,
            {"node_path": node_path, "attempt_id": attempt_id},
        )

    def abort(self, node_path: str, reason: str, attempt_id: str = ""):
        self._check_attempt_id(attempt_id)
        return self._guarded(
            lambda: self.run_command_abort(
                node_path=node_path, reason=reason, attempt_id=attempt_id
            )
        )

    def run_command_abort(self, node_path: str, reason: str, attempt_id: str = ""):
        self._check_attempt_id(attempt_id)
        return self._send_child(
            Command.ABORT,
            {"node_path": node_path, "reason": reason, "attempt_id": attempt_id},
        )

    def event(
        self,
        node_path: str,
        event_name: str,
        attempt_id: str = "",
        source_task_path: str = "",
    ):
        self._check_attempt_id(attempt_id)
        return self._guarded(
            lambda: self.run_command_event(
                node_path=node_path,
                event_name=event_name,
                attempt_id=attempt_id,
                source_task_path=source_task_path,
            )
        )

    def run_command_event(
        self,
        node_path: str,
        event_name: str,
        attempt_id: str = "",
        source_task_path: str = "",
    ):
        self._check_attempt_id(attempt_id)
        return self._send_child(
            Command.EVENT,
            {
                "node_path": node_path,
                "event_name": event_name,
                "attempt_id": attempt_id,
                "source_task_path": source_task_path or node_path,
            },
        )

    def meter(
        self,
        node_path: str,
        meter_name: str,
        meter_value: str,
        attempt_id: str = "",
        source_task_path: str = "",
    ):
        self._check_attempt_id(attempt_id)
        return self._guarded(
            lambda: self.run_command_meter(
                node_path=node_path,
                meter_name=meter_name,
                meter_value=meter_value,
                attempt_id=attempt_id,
                source_task_path=source_task_path,
            )
        )

    def run_command_meter(
        self,
        node_path: str,
        meter_name: str,
        meter_value: str,
        attempt_id: str = "",
        source_task_path: str = "",
    ):
        self._check_attempt_id(attempt_id)
        return self._send_child(
            Command.METER,
            {
                "node_path": node_path,
                "meter_name": meter_name,
                "meter_value": meter_value,
                "attempt_id": attempt_id,
                "source_task_path": source_task_path or node_path,
            },
        )

    # Control command ----------------------------------------------------

    def requeue(self, node_path: List[str]):
        return self._guarded(lambda: self.run_command_requeue(node_path=node_path))

    def run_command_requeue(self, node_path: List[str]):
        response = self.transport.call(
            Command.REQUEUE,
            {"node_paths": list(node_path)},
        )
        self._print_response(response)
        return response

    def suspend(self, node_path: List[str]):
        return self._guarded(lambda: self.run_command_suspend(node_path=node_path))

    def run_command_suspend(self, node_path: List[str]):
        response = self.transport.call(
            Command.SUSPEND,
            {"node_paths": list(node_path)},
        )
        self._print_response(response)
        return response

    def resume(self, node_path: List[str]):
        return self._guarded(lambda: self.run_command_resume(node_path=node_path))

    def run_command_resume(self, node_path: List[str]):
        response = self.transport.call(
            Command.RESUME,
            {"node_paths": list(node_path)},
        )
        self._print_response(response)
        return response

    def run(self, node_path: List[str], force: bool):
        return self._guarded(
            lambda: self.run_command_run(node_path=node_path, force=force)
        )

    def run_command_run(self, node_path: List[str], force: bool):
        response = self.transport.call(
            Command.RUN,
            {"node_paths": list(node_path), "force": force},
        )
        self._print_response(response)
        return response

    def force(self, variable_paths: List[str], state: str, recursive: bool):
        return self._guarded(
            lambda: self.run_command_force(
                variable_paths=variable_paths,
                state=state,
                recursive=recursive,
            )
        )

    def run_command_force(self, variable_paths: List[str], state: str, recursive: bool):
        response = self.transport.call(
            Command.FORCE,
            {
                "paths": list(variable_paths),
                "state": state,
                "recursive": recursive,
            },
        )
        self._print_response(response)
        return response

    def free_dep(self, node_paths: List[str], dep_type: str):
        return self._guarded(
            lambda: self.run_command_free_dep(node_paths=node_paths, dep_type=dep_type)
        )

    def run_command_free_dep(self, node_paths: List[str], dep_type: str):
        response = self.transport.call(
            Command.FREE_DEP,
            {"paths": list(node_paths), "dep_type": dep_type},
        )
        self._print_response(response)
        return response

    def load(self, flow_file_path: str):
        return self._guarded(
            lambda: self.run_command_load(flow_file_path=flow_file_path)
        )

    def run_command_load(self, flow_file_path: str):
        flow_type = "json"
        from takler.exceptions import InvalidRequestError

        try:
            with open(flow_file_path, "rb") as f:
                flow_bytes = f.read()
        except OSError:
            raise InvalidRequestError("cannot read flow definition file") from None
        response = self.transport.call(
            Command.LOAD,
            {"flow_type": flow_type, "flow_bytes": flow_bytes},
        )
        self._print_response(response)
        return response

    def replace(self, target_path: str, flow_file_path: str):
        return self._guarded(
            lambda: self.run_command_replace(target_path, flow_file_path)
        )

    def run_command_replace(self, target_path: str, flow_file_path: str):
        from pathlib import Path
        from takler.exceptions import InvalidRequestError

        try:
            data = Path(flow_file_path).read_bytes()
        except OSError:
            raise InvalidRequestError(
                "cannot read replacement definition file"
            ) from None
        response = self.transport.call(
            Command.REPLACE, {"target_path": target_path, "flow_bytes": data}
        )
        self._print_response(response)
        if response.flag == 0:
            print(response.message)
        return response

    def begin(self, flow_name: str = "", force: bool = False):
        return self._guarded(
            lambda: self.run_command_begin(flow_name=flow_name, force=force)
        )

    def run_command_begin(self, flow_name: str = "", force: bool = False):
        """Start the given flow, or every flow when ``flow_name`` is empty.

        An empty ``flow_name`` is the wire form of "all flows" (requirement
        8.1), so it is also the default here: a script that wants to begin the
        whole bunch does not have to spell the empty string out.
        """
        response = self.transport.call(
            Command.BEGIN,
            {"flow_name": flow_name, "force": force},
        )
        self._print_response(response)
        return response

    # Query command ----------------------------------------------------

    def query_snapshot(
        self,
        *,
        scope_path: str | None = None,
        flow_name: str | None = None,
        depth: int | None = None,
    ) -> QuerySnapshot:
        return self._guarded(
            lambda: self.run_query_snapshot(
                scope_path=scope_path,
                flow_name=flow_name,
                depth=depth,
            )
        )

    def run_query_snapshot(
        self,
        *,
        scope_path: str | None = None,
        flow_name: str | None = None,
        depth: int | None = None,
        cancelled: Callable[[], bool] | None = None,
    ) -> QuerySnapshot:
        return self.query_client.read_snapshot(
            scope_path=scope_path,
            flow_name=flow_name,
            depth=depth,
            cancelled=cancelled,
        )

    def read_full_snapshot(self, **selection):
        return self._guarded(lambda: self.query_client.read_full_snapshot(**selection))

    def iter_full_snapshot(self, **selection):
        self.start()
        try:
            yield from self.query_client.iter_full_snapshot(**selection)
        finally:
            self.close_channel()

    def run_read_full_snapshot(self, **selection):
        return self.query_client.read_full_snapshot(**selection)

    def run_iter_full_snapshot(self, **selection):
        return self.query_client.iter_full_snapshot(**selection)

    def query_since(self, snapshot: QuerySnapshot) -> QuerySnapshot:
        return self._guarded(lambda: self.run_query_since(snapshot))

    def run_query_since(
        self,
        snapshot: QuerySnapshot,
        *,
        cancelled: Callable[[], bool] | None = None,
    ) -> QuerySnapshot:
        return self.query_client.read_since(snapshot, cancelled=cancelled)

    def query_sync(
        self,
        *,
        scope_path: str | None = None,
        flow_name: str | None = None,
        depth: int | None = None,
        polls: int = 1,
        interval: float = 1.0,
    ) -> QuerySnapshot:
        if polls < 1 or interval < 0:
            raise ValueError("polls must be positive and interval nonnegative")

        def run() -> QuerySnapshot:
            view = self.run_query_snapshot(
                scope_path=scope_path, flow_name=flow_name, depth=depth
            )
            for index in range(polls):
                if index:
                    time.sleep(interval)
                try:
                    view = self.run_query_since(view)
                except QueryResponseError as exc:
                    if exc.code != "reset_required":
                        raise
                    view = self.run_query_snapshot(
                        scope_path=scope_path, flow_name=flow_name, depth=depth
                    )
                if view.stale_scopes:
                    view = self.run_query_snapshot(
                        scope_path=scope_path, flow_name=flow_name, depth=depth
                    )
            return view

        return self._guarded(run)

    def query_detail(self, snapshot: QuerySnapshot, path: str, field_groups: list[str]):
        return self._guarded(
            lambda: self.run_query_detail(snapshot, path, field_groups)
        )

    def run_query_detail(
        self, snapshot: QuerySnapshot, path: str, field_groups: list[str]
    ):
        return self.query_client.read_detail(snapshot, path, field_groups)

    def query_show(
        self,
        *,
        scope_path: str | None = None,
        flow_name: str | None = None,
        depth: int | None = None,
        show_parameter: bool = False,
        show_trigger: bool = False,
        show_limit: bool = False,
        show_event: bool = False,
        show_meter: bool = False,
    ) -> QuerySnapshot:
        return self._guarded(
            lambda: self.run_query_show(
                scope_path=scope_path,
                flow_name=flow_name,
                depth=depth,
                show_parameter=show_parameter,
                show_trigger=show_trigger,
                show_limit=show_limit,
                show_event=show_event,
                show_meter=show_meter,
            )
        )

    def run_query_show(
        self,
        *,
        scope_path: str | None = None,
        flow_name: str | None = None,
        depth: int | None = None,
        show_parameter: bool = False,
        show_trigger: bool = False,
        show_limit: bool = False,
        show_event: bool = False,
        show_meter: bool = False,
    ) -> QuerySnapshot:
        snapshot = self.run_query_snapshot(
            scope_path=scope_path,
            flow_name=flow_name,
            depth=depth,
        )
        with tempfile.SpooledTemporaryFile(
            max_size=1_048_576, mode="w+t", encoding="utf-8"
        ) as output:
            from takler.client.query_client import print_query_show

            print_query_show(
                snapshot,
                self.run_query_detail,
                output,
                show_parameter=show_parameter,
                show_trigger=show_trigger,
                show_limit=show_limit,
                show_event=show_event,
                show_meter=show_meter,
            )
            output.seek(0)
            shutil.copyfileobj(output, sys.stdout)
        return snapshot

    def server_status(self):
        return self._guarded(self.run_request_server_status)

    def run_request_server_status(self):
        response = self.transport.call(Command.SERVER_STATUS, {})
        print(response.model_dump_json())
        return response

    def server_halt(self):
        return self._guarded(self.run_command_server_halt)

    def run_command_server_halt(self):
        response = self.transport.call(Command.SERVER_HALT, {})
        print(response.model_dump_json())
        return response

    def server_resume(self):
        return self._guarded(self.run_command_server_resume)

    def run_command_server_resume(self):
        response = self.transport.call(Command.SERVER_RESUME, {})
        print(response.model_dump_json())
        return response

    def ping(self):
        start_time = datetime.now()

        def body():
            response = self.run_request_ping()
            end_time = datetime.now()
            print(
                f"ping server ({self.listen_address}) succeeded "
                f"in {end_time - start_time}."
            )
            return response

        return self._guarded(body)

    def run_request_ping(self):
        return self.transport.call(Command.PING, {})

    def coroutine(self):
        return self._guarded(self.run_query_coroutine)

    def run_query_coroutine(self):
        response = self.transport.call(Command.COROUTINE, {})

        for task in response.coroutines:
            print(f"{task.name}\t{task.description}")
        return response


class _ConsoleClient(TaklerServiceClient):
    """The CLI consumes a child receipt once and never exposes it to callers."""

    def _send_child(self, command, payload):
        from takler.client.grpc_transport import GrpcTransport

        if type(self.transport) is not GrpcTransport:
            return super()._send_child(command, payload)
        # The generated ServiceResponse already has a typed flag and message.
        # Reuse the exact request, metadata, channel and retry path of call().
        response = self.transport._exchange(command, payload)
        print(f"received: {error_name_for_code(response.flag)}")
        return response
