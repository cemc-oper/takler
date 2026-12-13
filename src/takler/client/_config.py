"""Read a CLI connection without building every server model on each receipt.

Accept a strict subset of ConnectConfig's input types. Use the canonical
model for coercions, extra fields, nested HTTP settings and diagnostics.
Both paths parse the same YAML once, including during file replacement.
"""

from types import SimpleNamespace

import yaml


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
        ),
    )


def load_client_config(path):
    with open(path) as f:
        data = yaml.safe_load(f)
    config = _plain_connection(data)
    if config is not None:
        return config
    from takler.server.connect_config import ConnectConfig

    return ConnectConfig(**data)
