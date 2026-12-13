"""Socket tests against an isolated gRPC and HTTP server."""

from contextlib import contextmanager
import json

import pytest

from takler.client import query_client
from takler.core import Flow
from takler.exceptions import QueryResponseError, TransportError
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


@pytest.mark.parametrize("transport", ["grpc", "http"])
def test_disconnected_delta_keeps_watermark_until_retry(
    tmp_path, monkeypatch, transport
):
    from takler.server import query_changes, query_service

    monkeypatch.setenv("TAKLER_CORE_BACKEND", "rust")
    monkeypatch.setattr(query_service, "PAGE_TARGET_BYTES", 1201)
    with live_query(tmp_path, transport) as (server, client):
        query = client.query_client
        base = query.read_snapshot()
        unchanged = query.read_since(base)
        assert unchanged.revision == base.revision
        assert client.run_command_suspend(node_path=["/f/a", "/f/b"]).flag == 0
        send = query.transport.query
        pages = []

        def cut_after_first(request):
            reply = send(request)
            if reply.kind == "since":
                pages.append(reply.page_index)
                if reply.page_index == 1:
                    client.close_channel()
                    raise TransportError("lost continuation")
            return reply

        with monkeypatch.context() as patch:
            patch.setattr(query.transport, "query", cut_after_first)
            with pytest.raises(TransportError, match="lost continuation"):
                query.read_since(unchanged)
        assert pages == [0, 1]
        assert query.current is unchanged
        assert not query.current.get("/f/a").suspended
        client.start()
        retry = query.read_since(unchanged)
        assert retry.revision > unchanged.revision
        assert retry.get("/f/a").suspended and retry.get("/f/b").suspended
        same = query.read_full_snapshot()
        assert same.completion.state_version == retry.revision

        monkeypatch.setattr(query_changes, "MAX_CHANGE_BATCHES", 0)
        assert client.run_command_resume(node_path=["/f/b"]).flag == 0
        with pytest.raises(QueryResponseError) as exc:
            query.read_since(retry)
        assert exc.value.code == "reset_required"
        assert query.current.is_stale("/")
        fresh = query.read_snapshot()
        assert fresh.revision == server.version_store.pin().state_version
        assert fresh.get("/f/a").suspended and not fresh.get("/f/b").suspended


@pytest.mark.parametrize("transport", ["grpc", "http"])
def test_abandoned_reader_releases_old_version_on_idle_timeout(
    tmp_path, monkeypatch, transport
):
    import threading
    import weakref

    from takler.protocol.query_v1 import FullSnapshotRequest
    from takler.server import full_snapshot

    monkeypatch.setenv("TAKLER_CORE_BACKEND", "rust")
    monkeypatch.setattr(full_snapshot, "IDLE_SECONDS", 0.6)
    monkeypatch.setattr(full_snapshot, "COMPACT_PAGE_TARGET_BYTES", 5400)
    request = FullSnapshotRequest(kind="full_snapshot_request", schema_version=1)
    with live_query(tmp_path, transport) as (server, client):
        reply = client.transport.query(request)
        assert reply.kind == "full_snapshot_page" and reply.next_cursor
        full = server.query_service.full_snapshots
        released = threading.Event()
        old = weakref.ref(
            full._leases[reply.full_snapshot_id].version, lambda _: released.set()
        )
        client.close_channel()
        # Write through a new connection. The old lease has not been cancelled.
        client.start()
        assert client.run_command_suspend(node_path=["/f/a"]).flag == 0
        assert client.query_client.read_snapshot().get("/f/a").suspended
        assert old() is not server.version_store.current
        assert released.wait(4)
        assert old() is None and reply.full_snapshot_id not in full._leases
        late = client.transport.query(
            request.model_copy(
                update={
                    "full_snapshot_id": reply.full_snapshot_id,
                    "cursor": reply.next_cursor,
                }
            )
        )
        assert late.code == "snapshot_expired"


@pytest.mark.parametrize("transport", ["grpc", "http"])
def test_reader_opens_while_another_client_replaces_a_flow(
    tmp_path, monkeypatch, transport
):
    """Exercise both socket boundaries at the CAP-003 publication race."""
    from concurrent.futures import ThreadPoolExecutor
    from threading import Event

    from takler.client.service_client import TaklerServiceClient

    def definition(name, count):
        flow = Flow(name)
        for i in range(count):
            flow.add_task(f"t{i}")
        path = tmp_path / f"{name}-{count}.json"
        path.write_text(export_definition(flow).model_dump_json())
        return str(path)

    monkeypatch.setenv("TAKLER_CORE_BACKEND", "rust")
    with live_query(tmp_path, transport) as (server, writer):
        assert not writer.run_command_load(definition("backdrop", 1000)).flag
        replacement = definition("f", 4)
        reader = TaklerServiceClient(
            host=writer.host,
            port=writer.port,
            transport_name=transport,
            retry_window=0,
            single_timeout=5,
        )
        entered, release = Event(), Event()
        merge = server.version_store._merge

        def delayed(*args):
            entered.set()
            assert release.wait(8)
            return merge(*args)

        reader.start()
        try:
            query = reader.query_client
            before = query.read_snapshot()
            assert "/f/a" in before.ordered_paths
            with ThreadPoolExecutor(max_workers=1) as pool:
                monkeypatch.setattr(server.version_store, "_merge", delayed)
                writing = pool.submit(writer.run_command_replace, "/f", replacement)
                try:
                    assert entered.wait(4)
                    fixed = query.read_full_snapshot()
                    assert fixed.completion.state_version == before.revision
                    assert query.read_since(before).revision == before.revision
                    assert tuple(fixed.nodes_by_path) == before.ordered_paths
                    assert not writing.done()
                finally:
                    release.set()
                assert not writing.result(timeout=5).flag
            after = query.read_full_snapshot()
            assert after.completion.state_version > before.revision
            assert "/f/t3" in after.nodes_by_path and "/f/a" not in after.nodes_by_path
            assert "/f/t3" not in fixed.nodes_by_path
        finally:
            reader.close_channel()
