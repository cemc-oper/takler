"""Unit tests for the host/port the Takler_Server announces to its Bunch.

The bunch's ServerConfig falls back to ``DEFAULT_HOST`` / ``DEFAULT_PORT``
when constructed with ``None``, but Takler_Server used to stringify its
``port`` argument unconditionally, so ``TaklerServer()`` announced the literal
string ``"None"`` as ``TAKLER_PORT`` and every generated job script tried to
reach ``localhost:None``. These tests pin the pass-through behaviour for the
three constructor shapes: no arguments, an int port, and a string port.
"""

import pytest

from takler.constant import DEFAULT_HOST, DEFAULT_PORT
from takler.core.parameter import TAKLER_HOST, TAKLER_PORT
from takler.server import TaklerServer
from takler.server.connect_config import Address, ConnectConfig, Server


def _announced(server: TaklerServer) -> dict:
    return {
        name: p.value
        for name, p in server.bunch.server_config.generated_parameters().items()
    }


def test_default_arguments_announce_default_host_and_port():
    server = TaklerServer()

    assert server.bunch.server_config.host == DEFAULT_HOST
    assert server.bunch.server_config.port == DEFAULT_PORT
    announced = _announced(server)
    assert announced[TAKLER_HOST] == DEFAULT_HOST
    assert announced[TAKLER_PORT] == DEFAULT_PORT


def test_int_port_is_announced_as_string():
    server = TaklerServer(host="login01", port=44084)

    assert server.bunch.server_config.port == "44084"
    assert _announced(server)[TAKLER_PORT] == "44084"


@pytest.mark.parametrize(
    "host, port, expected",
    [
        (None, None, ("batch", 34000)),
        ("manual", None, ("manual", 34000)),
        (None, "35000", ("batch", 35000)),
        ("local", 0, ("local", 0)),
    ],
)
def test_config_and_explicit_address_fields_are_independent(
    host, port, expected, monkeypatch
):
    monkeypatch.setenv("TAKLER_HOST", "client-only")
    monkeypatch.setenv("TAKLER_PORT", "44000")
    config = ConnectConfig(
        server=Server(address=Address(hostname="batch", ip="127.0.0.1", port="34000"))
    )
    server = TaklerServer(
        host=host, port=port, connect_config=config, bind_host="127.0.0.1"
    )
    assert server.port == expected[1]
    assert server.grpc_transport.listen_address == f"127.0.0.1:{server.port}"
    assert _announced(server)[TAKLER_HOST] == expected[0]
    assert _announced(server)[TAKLER_PORT] == str(expected[1])
    assert config.server.address.port == "34000"


@pytest.mark.parametrize("value", [-1, 65536, True, "invalid", 1.5, ""])
def test_invalid_port_rejected_before_binding(value):
    with pytest.raises(ValueError, match="Server port"):
        TaklerServer(port=value)


@pytest.mark.parametrize("value", [0, -2, float("nan"), float("inf"), True, "x"])
def test_invalid_scheduler_interval_rejected_before_binding(value):
    with pytest.raises(ValueError, match="scheduler_interval"):
        TaklerServer(scheduler_interval=value)


def test_empty_bind_host_is_not_a_wildcard():
    with pytest.raises(ValueError, match="bind_host"):
        TaklerServer(bind_host=" ")


def test_ipv6_listener_accepts_both_loopback_forms():
    for host in ["::1", "[::1]"]:
        server = TaklerServer(bind_host=host, port=34000)
        assert server.grpc_transport.listen_address == "[::1]:34000"


def test_string_port_is_announced_unchanged():
    server = TaklerServer(host="login01", port="44084")

    assert server.bunch.server_config.port == "44084"
    assert _announced(server)[TAKLER_PORT] == "44084"
