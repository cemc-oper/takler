"""Verify the selected receiver in a fresh process after wheel installation/removal."""

import argparse
import json

from takler.client import _summary_receiver
from takler.client.query_client import QueryClient
from takler.protocol.query_v1 import decode_query_document


class PageSource:
    counts = None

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
        return decode_query_document(self.raw)

    def query_summary(self, request, decode):
        reply = decode(self.raw)
        self.counts = decode.__self__.kernel.counts()
        return reply


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("mode", choices=["native", "python"])
    args = parser.parse_args()
    source = PageSource()
    result = QueryClient(source).read_snapshot()
    if result.ordered_paths != ("/", "/流", "/流/任务"):
        raise SystemExit("unexpected paths")
    if args.mode == "native":
        if source.counts != (1, 0):
            raise SystemExit("native receiver did not process the page")
    elif source.counts is not None or _summary_receiver._native is not None:
        raise SystemExit("expected an installation without the optional receiver")
    print(args.mode, result.ordered_paths, source.counts)


if __name__ == "__main__":
    main()
