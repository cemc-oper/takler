"""Count exact runtime repetitions in already verified private v3 streams.

This offline sizing tool accepts only StateVersion.checkpoint_stream output.
It does not authenticate a file, authorize recovery, or replace schema checks.
The stream concatenates each original row.runtime without re-encoding it.
"""

from __future__ import annotations

import argparse
from collections import OrderedDict
import json
from pathlib import Path


SLOTS = (16, 128, 512)
MAX_BYTES = 4096


def runtime_rows(text: str):
    marker = '},"runtime":{"server_state":'
    tail = '}},"secrets":{"job_passwords":{'
    prefix = ',"nodes":{'
    offset = text.find(marker)
    if (
        not text.startswith('{"format_version":3,"saved_at":')
        or offset < 0
        or text.find(marker, offset + 1) != -1
    ):
        raise ValueError("expected a verified v3 stream")
    decoder = json.JSONDecoder()
    _, offset = decoder.raw_decode(text, offset + len(marker))
    if not text.startswith(prefix, offset):
        raise ValueError("missing node table")
    offset += len(prefix)
    while True:
        name, offset = decoder.raw_decode(text, offset)
        if not isinstance(name, str) or not text.startswith(":{", offset):
            raise ValueError("invalid runtime row")
        start = offset + 1
        _, offset = decoder.raw_decode(text, start)
        yield text[start:offset].encode("utf-8")
        if text.startswith(tail, offset):
            return
        if not text.startswith(",", offset):
            raise ValueError("missing runtime boundary")
        offset += 1


def inspect(text: str) -> dict[str, int]:
    # Start empty for each version. Oversize records are never retained.
    history = {n: OrderedDict() for n in SLOTS}
    hits = {n: 0 for n in SLOTS}
    records = oversize = total = 0
    for row in runtime_rows(text):
        records += 1
        total += len(row)
        if len(row) > MAX_BYTES:
            oversize += 1
            continue
        for limit, seen in history.items():
            if row in seen:
                seen.move_to_end(row)
                hits[limit] += 1
            else:
                seen[row] = None
                if len(seen) > limit:
                    seen.popitem(last=False)
    return dict(
        records=records,
        runtime_bytes=total,
        excluded=oversize,
        max_key_bytes=MAX_BYTES,
        **{f"hits_{n}": v for n, v in hits.items()},
    )


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("file", nargs="+", type=Path)
    args = parser.parse_args()
    for i, path in enumerate(args.file):
        print(json.dumps(dict(index=i, **inspect(path.read_bytes().decode("utf-8")))))


if __name__ == "__main__":
    main()
