"""Verify the selected receiver in a fresh process after wheel installation/removal."""

import argparse
import json

from takler.exceptions import QueryResponseError, ServerResponseError
from takler.client.query_client import QueryClient
from takler.protocol.query_v1 import decode_query_document


class PageSource:
    counts = None
    calls = 0

    def __init__(self):
        self.raw = json.dumps(
            {
                "kind": "page",
                "schema_version": 1,
                "session_id": "s",
                "query_id": "q",
                "snapshot_id": "v",
                "as_of": "2026-10-08T00:00:00Z",
                "expires_at": "2026-10-08T00:02:00Z",
                "page_index": 0,
                "total_nodes": 3,
                "complete": True,
                "next_cursor": None,
                "root_name": "",
                "flow_generations": {"/流": "generation"},
                "nodes": [
                    {
                        "path": path,
                        "node_kind": kind,
                        "type_id": "takler." + kind,
                        "status": "queued",
                        "suspended": False,
                    }
                    for path, kind in [
                        ("/", "bunch"),
                        ("/流", "flow"),
                        ("/流/任务", "task"),
                    ]
                ],
            }
        ).encode()

    def query(self, request):
        self.calls += 1
        return decode_query_document(self.raw)

    def query_summary(self, request, decode):
        self.calls += 1
        reply = decode(self.raw)
        self.counts = decode.__self__.kernel.counts()
        return reply


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("mode", choices=["native", "python", "combined", "standalone"])
    args = parser.parse_args()
    source = PageSource()
    client = QueryClient(source)
    result = client.read_snapshot()
    if result.ordered_paths != ("/", "/流", "/流/任务"):
        raise SystemExit("unexpected paths")
    if (
        args.mode in {"combined", "standalone"}
        and client._last_summary.source != args.mode
    ):
        raise SystemExit("wrong receiver")
    if args.mode != "python":
        if source.counts != (1, 0):
            raise SystemExit("native receiver did not process the page")
    elif source.counts is not None:
        raise SystemExit("expected an installation without the optional receiver")
    counts = source.counts
    original = source.raw
    source.raw = original.replace(b'"total_nodes": 3', b'"total_nodes": 2')
    try:
        client.read_snapshot()
    except ServerResponseError:
        pass
    else:
        raise SystemExit("accepted a broken node count")
    if client.current is not result or source.calls != 2:
        raise SystemExit("published or retried a rejected view")

    source.raw = original
    try:
        client.read_snapshot(cancelled=lambda: source.calls == 3)
    except QueryResponseError as error:
        if error.code != "cancelled":
            raise
    else:
        raise SystemExit("published a cancelled view")
    if client.current is not result or source.calls != 3:
        raise SystemExit("lost the last good view on cancellation")
    print(args.mode, result.ordered_paths, counts)


if __name__ == "__main__":
    main()
