"""Compare concurrent small writes while synchronizing a large temporary file.

Run on the same filesystem as the checkpoint and server output. This isolates
storage interference. No service, credentials or network are involved.
"""

import argparse
from concurrent.futures import ThreadPoolExecutor
import json
import os
from pathlib import Path
import tempfile
from time import monotonic_ns, sleep

from native.benches.review import stats


def measure(directory, size_mib, interval_mib, lead_ms, cadence_ms):
    # Use non-sparse writes. Both files are private.
    block = os.urandom(1024 * 1024)
    syncs, writes = [], []

    def save():
        sleep(lead_ms / 1000)
        with tempfile.NamedTemporaryFile(dir=directory) as stream:
            for i in range(1, size_mib + 1):
                stream.write(block)
                if i == size_mib or (interval_mib and i % interval_mib == 0):
                    stream.flush()
                    start = monotonic_ns()
                    os.fsync(stream.fileno())
                    syncs.append((start, monotonic_ns()))
            return monotonic_ns()

    with (
        tempfile.NamedTemporaryFile(dir=directory, buffering=0) as output,
        ThreadPoolExecutor(max_workers=1) as thread,
    ):
        start = monotonic_ns()
        worker = thread.submit(save)
        # Approximate small log writes. The append side never calls fsync.
        while True:
            before = monotonic_ns()
            if output.write(b"x" * 128) != 128:
                raise OSError("incomplete concurrent write")
            writes.append((before, monotonic_ns()))
            if worker.done():
                break
            sleep(cadence_ms / 1000)
        end = worker.result()
    return dict(
        size_mib=size_mib,
        interval_mib=interval_mib,
        cadence_ms=cadence_ms,
        lead_ms=lead_ms,
        elapsed_ms=(end - start) / 1e6,
        sync=stats([(b - a) / 1e6 for a, b in syncs]),
        append=stats([(b - a) / 1e6 for a, b in writes]),
        append_during_sync=stats(
            [
                (b - a) / 1e6
                for a, b in writes
                if any(a <= y and b >= x for x, y in syncs)
            ]
        ),
    )


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--directory", type=Path)
    parser.add_argument("--lead-ms", type=int, default=0)
    parser.add_argument("--cadence-ms", type=int, default=10)
    parser.add_argument("--size-mib", type=int, default=270)
    parser.add_argument("--intervals", type=int, nargs="+", default=[0, 16, 16, 0])
    args = parser.parse_args()
    if (
        not 1 <= args.size_mib <= 768
        or min(args.intervals) < 0
        or args.cadence_ms <= 0
        or args.lead_ms < 0
    ):
        parser.error("use 1 to 768 MiB, a positive cadence and non-negative intervals")
    for interval in args.intervals:
        result = measure(
            args.directory, args.size_mib, interval, args.lead_ms, args.cadence_ms
        )
        print(json.dumps(result), flush=True)


if __name__ == "__main__":
    main()
