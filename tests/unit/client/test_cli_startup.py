"""Keep the gRPC receipt path small without changing the user-facing client."""

import json
from types import SimpleNamespace
import subprocess
import sys
from uuid import uuid4

from hypothesis import given, strategies as st
from pydantic import ValidationError
import pytest
import yaml

from takler.client._config import (
    _json_connection,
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


@given(
    setting=st.sampled_from(sorted(_SECURITY_STRINGS)),
    value=st.text(
        alphabet=st.characters(
            min_codepoint=32, max_codepoint=126, exclude_characters='"\\'
        )
    )
    | st.none(),
    interval=st.integers(min_value=0, max_value=2**31 - 1),
    style=st.sampled_from(
        ({}, {"indent": 2}, {"indent": 4}, {"separators": (",", ":")})
    ),
)
def test_generated_json_matches_yaml_model(setting, value, interval, style):
    data = connection()
    data["server"]["transport"] = "grpc"
    data["security"] = {
        setting: value,
        "query_redacted_parameters": ["yes", "123", "null"],
    }
    data["checkpoint"] = {"interval": interval}
    text = json.dumps(data, **style) + "\n"
    actual = _json_connection(text)
    assert actual is not None
    assert (
        json.loads(json.dumps(actual, default=vars))
        == ConnectConfig(**yaml.safe_load(text)).model_dump()
    )


@pytest.mark.parametrize(
    "alternate",
    [
        '"localhost"',
        '"example\\u002eorg"',
        '"a\\nb"',
        '"天"',
        '"a\u2028b"',
    ],
)
def test_unknown_json_format_or_encoding_keeps_yaml(alternate, tmp_path):
    text = json.dumps(connection()).replace('"localhost"', alternate)
    if alternate == '"localhost"':
        text = text.replace('"hostname":', '"hostname": "first", "hostname":')
    assert _json_connection(text) is None
    path = tmp_path / "connect.yaml"
    path.write_text(text)
    assert (
        load_client_config(path).server.address.hostname
        == yaml.safe_load(text)["server"]["address"]["hostname"]
    )


@pytest.mark.parametrize(
    "text",
    [
        '{"server":\t{}}',
        '{"server":',
        "server: [broken",
        '{"server": false} # invalid type',
    ],
)
def test_yaml_fallback_retains_diagnostics(tmp_path, text):
    path = tmp_path / "connect.yaml"
    path.write_text(text)
    with pytest.raises((yaml.YAMLError, ValidationError)) as expected:
        with path.open() as stream:
            ConnectConfig(**yaml.safe_load(stream))
    with pytest.raises(type(expected.value)) as actual:
        load_client_config(path)
    assert str(actual.value) == str(expected.value)


def test_replaced_connection_is_not_reopened(tmp_path, monkeypatch):
    from takler.client import _config

    path = tmp_path / "connect.yaml"
    path.write_text(yaml.safe_dump(connection()))

    def replace_during_parse(text):
        path.write_text("server: {}")
        return None

    monkeypatch.setattr(_config, "_json_connection", replace_during_parse)
    assert load_client_config(path).server.address.hostname == "localhost"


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
assert "yaml" not in sys.modules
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


@pytest.mark.parametrize("entry", ["client", "server", "tui"])
def test_entry_help_and_connection_without_native_extensions(entry, tmp_path):
    """Importing public APIs and reading configuration must work on client hosts."""
    path = tmp_path / "connect.yaml"
    data = connection()
    data["server"]["http"] = {"port": "3210"}
    path.write_text(yaml.safe_dump(data))
    subprocess.run(
        [
            sys.executable,
            "-B",
            "-c",
            """
import sys
sys.modules["takler_core_native"] = None
sys.modules["takler_summary_kernel"] = None

from takler.client._config import load_client_config
from takler.client.grpc_transport import GrpcTransport
from takler.client.recovery import RecoveryDocumentPayload
from takler.core import Flow
from takler.server import ConnectConfig
from takler.server.protocol import takler_pb2

assert RecoveryDocumentPayload is takler_pb2.RecoveryDocumentPayload
assert Flow("test").add_task("job").name == "job"
config = load_client_config(sys.argv[1])
assert isinstance(config, ConnectConfig)
assert config.server.address.hostname == "localhost"
assert "takler.server.scheduler" not in sys.modules

entry = sys.argv[2]
if entry == "client":
    from takler.client._console import main
elif entry == "server":
    from takler.server.cli import main
else:
    from takler.tui.__main__ import app as main
sys.argv = [entry, "--help"]
try:
    main()
except SystemExit as exc:
    assert exc.code == 0
assert "takler.server.scheduler" not in sys.modules
""",
            str(path),
            entry,
        ],
        check=True,
        timeout=20,
    )
