"""Read a CLI connection without building every server model on each receipt.

Accept a strict subset of ConnectConfig's input types. Use the canonical
model for coercions, extra fields, nested HTTP settings and diagnostics.
Resolve settings from one read even when the file is replaced concurrently.
"""

from io import StringIO
import json
from types import SimpleNamespace


# Checked against the model by test_cli_startup.py. Any other shape goes
# through ConnectConfig, including future settings and legacy type coercion.
_SECURITY_STRINGS = {
    "server_cert_file",
    "server_key_file",
    "client_ca_file",
    "ca_file",
    "server_name",
    "auth_mode",
    "operator_secret_file",
    "operator_whitelist_file",
    "zombie_policy",
    "audit_file",
}


def _plain_connection(data):
    if type(data) is not dict or data.keys() - {"server", "checkpoint", "security"}:
        return None
    server = data.get("server")
    if type(server) is not dict or server.keys() - {"address", "transport", "http"}:
        return None
    if server.get("http") is not None:
        return None
    address = server.get("address")
    if (
        type(address) is not dict
        or address.keys() != {"hostname", "ip", "port"}
        or not all(type(value) is str for value in address.values())
    ):
        return None
    security = data.get("security", {})
    checkpoint = data.get("checkpoint", {})
    if type(security) is not dict or security.keys() - _SECURITY_STRINGS - {
        "query_redacted_parameters"
    }:
        return None
    redacted = security.get("query_redacted_parameters", [])
    if type(redacted) is not list or not all(type(key) is str for key in redacted):
        return None
    if type(checkpoint) is not dict or checkpoint.keys() - {"file", "interval"}:
        return None
    strings = (
        server.get("transport"),
        checkpoint.get("file"),
        *(security.get(key) for key in _SECURITY_STRINGS),
    )
    if not all(value is None or type(value) is str for value in strings):
        return None
    interval = checkpoint.get("interval")
    if interval is not None and not (type(interval) is int and 0 <= interval < 2**31):
        return None
    return SimpleNamespace(
        server=SimpleNamespace(
            address=SimpleNamespace(**address),
            transport=server.get("transport"),
            http=None,
        ),
        security=SimpleNamespace(
            query_redacted_parameters=redacted,
            **{key: security.get(key) for key in _SECURITY_STRINGS},
        ),
        checkpoint=SimpleNamespace(
            file=checkpoint.get("file"),
            interval=None if interval is None else float(interval),
            expect_recovery=None,
            expected_sha256=None,
        ),
        recovery=None,
    )


def _json_connection(text):
    """Recognize generated JSON that also has unambiguous YAML types.

    Only string fields, nulls and the bounded integer in _plain_connection
    qualify. Avoid differences in escapes, Unicode line breaks, duplicate
    keys and YAML whitespace rules by requiring a plain ASCII round trip.
    All other documents go through the original YAML loader.
    """
    if not text.startswith("{") or not text.isascii() or "\\" in text:
        return None
    try:
        data = json.loads(text)
    except (ValueError, RecursionError):
        return None
    config = _plain_connection(data)
    if config is None:
        return None
    raw = text.rstrip("\n")
    if raw == json.dumps(data, separators=(",", ":")):
        return config
    for indent in (None, 2, 4):
        if raw == json.dumps(data, indent=indent):
            return config
    return None


def load_client_config(path):
    with open(path) as f:
        text = f.read()
    config = _json_connection(text)
    if config is not None:
        return config

    import yaml

    # Keep the filename in parser diagnostics without reopening a changed file.
    stream = StringIO(text)
    stream.name = f.name
    data = yaml.safe_load(stream)
    config = _plain_connection(data)
    if config is not None:
        return config
    from takler.server.connect_config import ConnectConfig

    return ConnectConfig(**data)
