"""Compare isolated installed receivers at the gRPC and HTTP wire boundary."""

import argparse
import asyncio
from dataclasses import astuple
import hashlib
import json
from pathlib import Path
import subprocess
import sys

HOST = "127.0.0.1"
FLOW = "/流"
TASKS = tuple(f"task{i:04d}" for i in range(2050))
PATHS = ("/", FLOW, *(f"{FLOW}/{task}" for task in TASKS))
BAD = (
    "duplicate",
    "escaped",
    "type",
    "path",
    "generation",
    "identity",
    "order",
    "parent",
    "count",
    "repeat",
    "last",
    "bad-fallback",
    "over-bytes",
    "over-nodes",
)


def checksum(value):
    return hashlib.sha256(value).hexdigest()


def mutate(raw, action):
    """Change only the outgoing response. The server's stored page stays intact."""
    page = json.loads(raw)
    index = page["page_index"]
    if action in ("fallback", "bad-fallback") and not index:
        assert b'"page_index":0' in raw
        raw = raw.replace(b'"page_index":0', b'"page_index":-0', 1)
    if not index:
        if action in ("duplicate", "escaped", "bad-fallback"):
            field = b"k\\u0069nd" if action == "escaped" else b"kind"
            return b'{"' + field + b'":"page",' + raw[1:]
        if action in ("bytes", "over-bytes"):
            return raw.ljust(262144 + (action == "over-bytes"), b" ")
        if action in ("nodes", "over-nodes"):
            # A complete synthetic root with short child paths fits the byte limit.
            total = 2048 + (action == "over-nodes")
            nodes = [page["nodes"][0]]
            nodes.extend(
                dict(
                    path=f"/{i}",
                    node_kind="flow",
                    type_id="f",
                    status="queued",
                    suspended=False,
                )
                for i in range(1, total)
            )
            page.update(
                nodes=nodes,
                total_nodes=total,
                complete=True,
                next_cursor=None,
                flow_generations={f"/{i}": "g" for i in range(1, total)},
            )
        elif action == "type":
            page["nodes"][0]["suspended"] = 1
        elif action == "path":
            page["nodes"][0]["path"] = "invalid"
        else:
            return raw
    elif action == "generation":
        page["flow_generations"][FLOW] = "changed"
    elif action == "identity":
        page["snapshot_id"] = "other"
    elif action == "order":
        page["page_index"] += 1
    elif action == "count":
        page["total_nodes"] = len(PATHS) + 1
    elif action == "parent":
        page["nodes"][0]["path"] = FLOW + "/missing/child"
    elif action == "repeat":
        page["nodes"][0]["path"] = FLOW
    elif action == "last":
        return raw[:-1]
    else:
        return raw
    result = json.dumps(page, ensure_ascii=False, separators=(",", ":")).encode()
    assert len(result) <= 262144
    return result


def read_cases(root, receiver, transport, port):
    import takler.client.query_client as qc
    from takler.client.service_client import TaklerServiceClient
    from takler.exceptions import (
        QueryResponseError,
        ServerResponseError,
        TransportError,
    )

    client = TaklerServiceClient(
        host=HOST, port=port, transport_name=transport, retry_window=0
    )
    client.start()
    query = client.query_client
    results = {}
    journal = root / "pages.jsonl"

    def read(
        action, expected=PATHS, *, failure=None, count=2, replacement=None, **options
    ):
        previous, usage = query.current, query._last_summary
        (root / "mode").write_text(action)
        offset = journal.stat().st_size
        try:
            snapshot = client.run_query_snapshot(**options)
        except (ServerResponseError, QueryResponseError, TransportError) as exc:
            error = getattr(exc, "code", type(exc).__name__)
            assert error == failure, (action, error, str(exc))
            assert (
                query.current is (previous if replacement is None else replacement)
                and query._last_summary is usage
            )
            event = dict(error=error, retained=True)
        else:
            assert failure is None, action
            assert snapshot is query.current and snapshot.ordered_paths == expected
            if expected == PATHS:
                for i, path in enumerate(expected):
                    kind = ("bunch", "flow")[i] if i < 2 else "task"
                    node = snapshot.get(path)
                    assert type(node) is qc.QueryNode
                    assert astuple(node) == (
                        path,
                        kind,
                        "takler." + kind,
                        "unknown",
                        False,
                        None,
                        None,
                    )
            measured = query._last_summary
            selected = "python" if action == "custom" else receiver
            fallback = int(action == "fallback" and selected != "python")
            assert measured == (
                (selected, count, 0, 0)
                if selected == "python"
                else (selected, 0, count - fallback, fallback)
            ), (action, measured)
            event = dict(
                usage=measured._asdict(),
                rows=len(expected),
                result=checksum(
                    json.dumps(
                        [astuple(snapshot.get(path)) for path in expected]
                    ).encode()
                ),
                generations=dict(snapshot.flow_generations),
            )
        with journal.open("rb") as stream:
            stream.seek(offset)
            pages = [json.loads(line) for line in stream]
        assert len(pages) == count and all(row["action"] == action for row in pages), (
            action,
            pages,
        )
        assert [page["index"] for page in pages] == list(range(count))
        assert len({(p["session"], p["snapshot"]) for p in pages}) == 1
        if action == "multi":
            assert [p["wire_rows"] for p in pages] == [2048, 4]
        if action in ("bytes", "over-bytes"):
            assert pages[0]["wire_bytes"] == 262144 + (action == "over-bytes")
        if action in ("nodes", "over-nodes"):
            assert pages[0]["wire_rows"] == 2048 + (action == "over-nodes")
        results[action] = dict(**event, requests=count)
        return query.current

    try:
        read("root", ("/",), depth=0, count=1)
        read("scope", (FLOW,), scope_path=FLOW, depth=0, count=1)
        baseline = read("multi")
        assert baseline.flow_generations[FLOW]
        for name in BAD:
            read(
                name,
                failure="ServerResponseError",
                count=1
                if name
                in (
                    "duplicate",
                    "escaped",
                    "type",
                    "path",
                    "bad-fallback",
                    "over-bytes",
                    "over-nodes",
                )
                else 2,
            )
        read("bytes")
        read("nodes", ("/", *(f"/{i}" for i in range(1, 2048))), count=1)
        read("fallback")
        assert results["multi"]["result"] == results["fallback"]["result"]
        calls = 0

        def stop():
            nonlocal calls
            calls += 1
            return calls > 1

        read("cancel", cancelled=stop, failure="cancelled", count=1)

        def supersede():
            query.current = baseline
            return False

        read(
            "superseded", cancelled=supersede, failure="cancelled", replacement=baseline
        )
        ordinary = client.transport.query
        forwarded = []

        def custom(request):
            forwarded.append(request.kind)
            return ordinary(request)

        client.transport.query = custom
        try:
            read("custom")
            assert forwarded == ["page_request", "page_request"]
        finally:
            del client.transport.query
        timeout = client.transport.single_timeout
        try:
            client.transport.single_timeout = 0.3
            read("timeout", failure="ClientConnectionError")
        finally:
            client.transport.single_timeout = timeout
        limit = qc.MAX_CLIENT_VIEW_BYTES
        try:
            qc.MAX_CLIENT_VIEW_BYTES = baseline.estimated_bytes * 2
            read("budget")
            qc.MAX_CLIENT_VIEW_BYTES -= 1
            read("over-budget", failure="resource_exhausted")
        finally:
            qc.MAX_CLIENT_VIEW_BYTES = limit
        latest = read("recovered")
        assert results["multi"]["result"] == results["recovered"]["result"]
        usage = query._last_summary
        before = journal.stat().st_size
        detail = client.run_query_detail(latest, PATHS[2], ["parameters"])
        assert detail.groups.parameters.user[0].value == "安装"
        assert client.run_query_since(latest).ordered_paths == PATHS
        full = client.run_read_full_snapshot(scope_path=FLOW, depth=0)
        assert tuple(full.nodes_by_path) == (FLOW,)
        with client.open_monitor() as monitor:
            assert monitor.refresh(10).ordered_paths == PATHS
        assert query._last_summary is usage and journal.stat().st_size == before
        results["adjacent"] = dict(
            detail=True, since=True, full=True, monitor=True, summary_requests=0
        )
        (root / f"{receiver}-{transport}.json").write_text(
            json.dumps(results, indent=2)
        )
    finally:
        client.close_channel()


async def serve(root, pure, standalone):
    from takler.server import TaklerServer
    from takler.server.connect_config import ConnectConfig

    root.mkdir(mode=0o700)
    server = TaklerServer(
        host=HOST,
        bind_host=HOST,
        port=0,
        checkpoint_file=root / "service.check",
        connect_config=ConnectConfig(
            server=dict(
                address=dict(hostname=HOST, ip=HOST, port="0"),
                http=dict(host=HOST, port="0"),
            )
        ),
    )
    flow = server.add_flow(FLOW[1:])
    for i, name in enumerate(TASKS):
        task = flow.add_task(name)
        if not i:
            task.add_parameter("test", "安装")
    service = server.scheduler.query_service
    original = service.page_encoded
    journal = root / "pages.jsonl"
    journal.touch()

    async def record(request):
        action = (root / "mode").read_text()
        raw = await original(request)
        page = json.loads(raw)
        body = mutate(raw, action)
        with journal.open("a") as stream:
            print(
                json.dumps(
                    dict(
                        action=action,
                        receiver=receiver,
                        transport=transport,
                        index=page["page_index"],
                        session=page["session_id"],
                        snapshot=page["snapshot_id"],
                        source_rows=len(page["nodes"]),
                        wire_rows=None
                        if action == "last" and page["page_index"]
                        else len(json.loads(body)["nodes"]),
                        source_sha256=checksum(raw),
                        source_bytes=len(raw),
                        wire_bytes=len(body),
                        sha256=checksum(body),
                    )
                ),
                file=stream,
            )
        if action == "timeout" and page["page_index"]:
            await asyncio.sleep(0.8)
        return body

    service.page_encoded = record
    async with server:
        (listener,) = server.http_transport._server.servers
        (socket,) = listener.sockets
        reference = None
        for transport, port in (
            ("grpc", server.port),
            ("http", socket.getsockname()[1]),
        ):
            for receiver, python in (
                ("python", pure),
                ("combined", sys.executable),
                ("standalone", standalone),
            ):
                await asyncio.to_thread(
                    subprocess.run,
                    [
                        python,
                        "-IB",
                        __file__,
                        root,
                        "--read",
                        receiver,
                        transport,
                        str(port),
                    ],
                    timeout=120,
                    check=True,
                )
                results = json.loads(
                    (root / f"{receiver}-{transport}.json").read_text()
                )
                for row in results.values():
                    row.pop("usage", None)
                if reference is not None:
                    assert reference == results, (receiver, transport)
                reference = results
                print("PASS", transport, receiver, len(results), flush=True)
    assert server.shutdown_checkpoint_ok


if __name__ == "__main__":
    import takler

    assert __debug__ and sys.flags.isolated
    assert Path(takler.__file__).resolve().is_relative_to(Path(sys.prefix).resolve())
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("root", type=Path)
    mode = parser.add_mutually_exclusive_group(required=True)
    mode.add_argument("--clients", nargs=2, metavar=("PURE", "STANDALONE"))
    mode.add_argument("--read", nargs=3, help=argparse.SUPPRESS)
    args = parser.parse_args()
    if args.read:
        read_cases(args.root, *args.read)
    else:
        asyncio.run(serve(args.root, *args.clients))
