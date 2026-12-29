"""Keep the embedded server in this script. Send only pure work to two processes."""

import argparse
import multiprocessing
from concurrent.futures import ProcessPoolExecutor

import takler as tk

TASK = tk.TaskRef("example.sum_squares", 1)
CHUNK = 100_000


def sum_squares(start, stop):
    """A top-level, picklable function. No access to TaskContext or the server."""
    return sum(i * i for i in range(start, stop))


def bind(pool, compute=sum_squares):
    @tk.task(type_id=TASK.type_id, version=TASK.version)
    def reduce_range(ctx, first, count):
        if type(first) is not int or type(count) is not int:
            raise ValueError("expected integers")
        if first < 0 or count <= 0 or first + count > 2_000_000:
            raise ValueError("range outside sample")
        total = 0
        for offset in range(0, count, CHUNK):
            ctx.raise_if_cancelled()
            start = first + offset
            stop = first + min(offset + CHUNK, count)
            # Retain our worker and business slot until this chunk actually ends.
            total += pool.submit(compute, start, stop).result()
            ctx.raise_if_cancelled()
            ctx.meter("samples", stop - first)
        return total

    return reduce_range


def workflow(target):
    flow = tk.Flow("analyse").limit("cpu", 2)
    for n in range(4):
        count = 500_000
        job = flow.task(f"part{n}", target, first=n * count, count=count)
        job.meter("samples", maximum=count).needs("cpu")
    return flow


def run(empty=False):
    with ProcessPoolExecutor(
        max_workers=2, mp_context=multiprocessing.get_context("spawn")
    ) as pool:
        implementation = bind(pool)
        if not empty:
            return tk.run(workflow(implementation), workers=3)
        with tk.Server(workers=3, shell_workers=0, listen="127.0.0.1:0") as server:
            server.register(implementation)
            with server.connect() as client:
                assert not client.status()["flows"]
                return client.begin(client.load(workflow(TASK))).wait()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--empty", action="store_true")
    result = run(parser.parse_args().empty)
    result.raise_for_status()
    n = 2_000_000
    total = sum(result.outputs.values())
    assert len(result.outputs) == 4 and total == n * (n - 1) * (2 * n - 1) // 6
    print(total)
