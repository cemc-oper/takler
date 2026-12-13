"""Keep the gRPC receipt path small without changing the user-facing client."""

import json
from types import SimpleNamespace
import subprocess
import sys
from uuid import uuid4

from hypothesis import given, strategies as st
from pydantic import ValidationError
import pytest

from takler.client._config import (
    _plain_connection,
    _SECURITY_STRINGS,
    load_client_config,
)
from takler.client.grpc_transport import GrpcTransport
from takler.client.service_client import TaklerServiceClient, _ConsoleClient
from takler.protocol.commands import Command, ServiceResponse
from takler.server.connect_config import ConnectConfig, SecuritySettings
from takler.server.protocol import adapter, takler_pb2


def connection():
    return dict(
        server=dict(address=dict(hostname="localhost", ip="127.0.0.1", port="8800"))
    )


@given(
    security=st.dictionaries(
        st.sampled_from(sorted(_SECURITY_STRINGS)), st.none() | st.text()
    ),
    interval=st.integers(min_value=0, max_value=2**31 - 1),
)
def test_plain_settings_match_full_model(security, interval):
    assert set(SecuritySettings.model_fields) == _SECURITY_STRINGS | {
        "query_redacted_parameters"
    }
    data = connection()
    data["security"] = dict(security, query_redacted_parameters=["X"])
    data["checkpoint"] = dict(file="file", interval=interval)
    data["server"]["transport"] = "grpc"
    actual = _plain_connection(data)
    assert actual is not None
    assert (
        json.loads(json.dumps(actual, default=vars))
        == ConnectConfig(**data).model_dump()
    )


@pytest.mark.parametrize(
    "extra",
    [
        {"security": {"ca_file": 42}},
        {"checkpoint": {"interval": "2.5"}},
        {"checkpoint": {"file": False}},
        {"security": {"query_redacted_parameters": [False]}},
        {"server": {"http": {"port": "3210"}}},
        {"server": {"address": {"ip": True}}},
        {"server": {"transport": []}},
        {"future_field": 1},
    ],
)
def test_complex_and_invalid_settings_keep_original_validation(extra, tmp_path):
    data = connection()
    for key, value in extra.items():
        if key == "server":
            data[key].update(value)
        else:
            data[key] = value
    assert _plain_connection(data) is None
    path = tmp_path / "connect.yaml"
    path.write_text(json.dumps(data))
    try:
        expected = ConnectConfig(**data)
    except ValidationError as exc:
        with pytest.raises(ValidationError) as actual:
            load_client_config(path)
        assert actual.value.errors() == exc.errors()
    else:
        assert load_client_config(path) == expected


@pytest.mark.parametrize(
    "name,args",
    [
        ("init", ("42",)),
        ("complete", ()),
        ("abort", ("failed",)),
        ("event", ("ready",)),
        ("meter", ("progress", "4")),
    ],
)
@pytest.mark.parametrize("flag", [0, 15])
def test_cli_receipt_keeps_wire_data_and_api_response(
    name, args, flag, monkeypatch, capsys
):
    attempt = str(uuid4())
    monkeypatch.setenv("TAKLER_PASS", "job-test-value")
    calls = []

    def rpc(request, timeout, metadata):
        calls.append((request, timeout, metadata))
        return takler_pb2.ServiceResponse(flag=flag, message="reply")

    output = []
    for cls in (TaklerServiceClient, _ConsoleClient):
        transport = GrpcTransport()
        method = adapter.GRPC_METHOD_BY_COMMAND[Command(name)]
        transport.stub = SimpleNamespace(**{method: rpc})
        client = cls(transport=transport)
        result = getattr(client, f"run_command_{name}")(
            "/f/task", *args, attempt_id=attempt
        )
        assert result.flag == flag and result.message == "reply"
        if cls is TaklerServiceClient:
            assert type(result) is ServiceResponse
        output.append(capsys.readouterr())
    assert len(calls) == 2 and calls[0] == calls[1]
    assert calls[0][0].child_options.attempt_id == attempt
    assert ("takler-pass", "job-test-value") in calls[0][2]
    assert output[0] == output[1]


def test_child_imports_and_deferred_public_api(tmp_path):
    file = tmp_path / "connect.yaml"
    file.write_text(json.dumps(connection()))
    subprocess.run(
        [
            sys.executable,
            "-B",
            "-c",
            """
import os, sys
from takler.client import cli
from takler.client.service_client import TaklerServiceClient
from takler.server.protocol import takler_pb2
os.environ["TAKLER_CONNECT_FILE"] = sys.argv[1]
os.environ["TAKLER_TRANSPORT"] = "grpc"
client = cli._create_client()
assert isinstance(client, TaklerServiceClient)
assert client.host == "localhost" and client.port == "8800"
assert "takler.server.scheduler" not in sys.modules
assert "takler.protocol.commands" not in sys.modules
assert "takler.protocol.query_v1" not in sys.modules
assert "takler.server.connect_config" not in sys.modules
assert "takler.core" not in sys.modules
from takler.protocol import InitCommand, Envelope
from takler.server import Scheduler, ConnectConfig
from takler.client.query_client import QueryClient
assert isinstance(client.query_client, QueryClient)
assert client.query_client is client.query_client
""",
            str(file),
        ],
        check=True,
    )
