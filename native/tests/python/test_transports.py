"""Socket tests against an isolated gRPC and HTTP server."""

from contextlib import contextmanager
import json

import pytest

from takler.client import query_client
from takler.core import Flow
from takler.exceptions import QueryResponseError
from takler.serialization import export_definition
from takler.server.connect_config import Address, ConnectConfig, HttpSettings, Server
from tests.integration.conftest import ServerRunner, free_ports


@contextmanager
def live_query(directory, transport):
    grpc_port, http_port = free_ports(2)
    config = ConnectConfig(
        server=Server(
            address=Address(hostname="127.0.0.1", ip="127.0.0.1", port=str(grpc_port)),
            http=HttpSettings(host="127.0.0.1", port=str(http_port)),
        )
    )
    runner = ServerRunner(
        directory / "server.check", port=grpc_port, connect_config=config
    )
    flow = Flow("f")
    task = flow.add_task("a")
    task.add_parameter("LABEL", "initial")
    flow.add_task("b")
    definition = directory / "f.json"
    definition.write_text(export_definition(flow).model_dump_json())
    runner.start()
    client = runner.make_client(transport_name=transport)
    if transport == "http":
        client.port = http_port
    try:
        client.start()
        assert client.run_command_load(flow_file_path=str(definition)).flag == 0
        yield runner.server.scheduler, client
    finally:
        client.close_channel()
        runner.stop()


@pytest.mark.parametrize("transport", ["grpc", "http"])
def test_live_details_and_fixed_views(tmp_path, monkeypatch, transport):
    monkeypatch.setenv("TAKLER_CORE_BACKEND", "rust")
    from takler.server import query_service

    monkeypatch.setattr(query_service, "PAGE_TARGET_BYTES", 1201)
    receivers = []
    create = query_client.create_receiver

    def counted(*args):
        receiver = create(*args)
        if receiver is not None:
            receivers.append(receiver)
        return receiver

    monkeypatch.setattr(query_client, "create_receiver", counted)
    with live_query(tmp_path, transport) as (server, client):
        query = client.query_client
        view = query.read_snapshot()
        assert view.ordered_paths == ("/", "/f", "/f/a", "/f/b")
        fixed = query.read_full_snapshot()
        assert (
            fixed.completion.state_version
            == view.revision
            == server.version_store.pin().native.revision
        )
        assert tuple(fixed.nodes_by_path) == view.ordered_paths
        assert client.run_command_suspend(node_path=["/f/a"]).flag == 0
        assert not view.get("/f/a").suspended
        detail = client.run_query_detail(view, "/f/a", ["parameters"])
        assert detail.groups.parameters.user[0].value == "initial"
        assert query.read_since(view).get("/f/a").suspended
        assert "job_password" not in json.dumps(fixed.nodes_by_path)
        previous = query.current
        cancel = iter([False, True, True])
        with pytest.raises(QueryResponseError) as exc:
            query.read_snapshot(cancelled=lambda: next(cancel, True))
        assert exc.value.code == "cancelled" and query.current is previous
        if receivers:
            assert receivers[0].kernel.counts() == (4, 0)
