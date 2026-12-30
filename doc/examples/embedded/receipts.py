"""Reconcile two authorized attempts with one business delivery."""

import argparse
import asyncio
from contextlib import closing, nullcontext
from pathlib import Path
import sqlite3
from tempfile import TemporaryDirectory

import takler as tk


@tk.task(type_id="demo.input")
def check(ctx, dataset):
    ctx.event("available")
    return dataset


class Prepare(tk.Task):
    type_id = "demo.prepare"
    dataset: str

    async def execute(self, ctx):
        await asyncio.sleep(0)
        ctx.meter("step", 1)
        return self.dataset


SCRIPT = """#!/bin/sh
set -eu
exec "$TAKLER_PYTHON" - <<'PY'
import os
import sqlite3
from contextlib import closing
import takler as tk

with tk.child() as job:
    key = os.environ["DATASET"]
    with closing(sqlite3.connect(os.environ["RECEIPTS"])) as store:
        with store:
            store.execute("INSERT INTO attempts VALUES (?, ?)", (job.attempt_id, job.try_no))
            store.execute("INSERT OR IGNORE INTO deliveries VALUES (?, ?)", (key, job.attempt_id))
            owner, = store.execute("SELECT writer FROM deliveries WHERE dataset=?", (key,)).fetchone()
    if job.try_no == 1:
        # The write was committed. Deliberately request a retry to verify it.
        job.abort("verify committed delivery")
    else:
        job.complete({"dataset": key, "writer": owner, "verified_by": job.attempt_id})
PY
"""


def run(directory, empty=False):
    dataset = "forecast/20260101/06"
    database = directory / "independent receipts.sqlite"
    with closing(sqlite3.connect(database)) as store:
        store.execute("CREATE TABLE attempts (id TEXT PRIMARY KEY, try_no INTEGER)")
        store.execute("CREATE TABLE deliveries (dataset TEXT PRIMARY KEY, writer TEXT)")

    submit = tk.Shell(
        type_id="demo.deliver",
        script=SCRIPT,
        job_cmd='exec /bin/sh "$TAKLER_JOB"',
        environment={"DATASET": dataset, "RECEIPTS": str(database)},
    )
    flow = tk.Flow("forecast").limit("jobs", 1)
    read = flow.task("read", check, dataset=dataset).event("available")
    prepare = flow.task("prepare", Prepare(dataset=dataset), after=read).meter("step")
    send = flow.shell("send", submit, after=prepare).needs("jobs").retry(max_tries=2)
    with tk.Server(job_root=directory) as server:
        if empty:
            server.register(check, Prepare, submit)
        with server.connect() if empty else nullcontext(server) as api:
            job = api.begin(api.load(flow))
            result = job.wait(timeout=20)
            result.raise_for_status()
            assert api.inspect(send)["command"]["receipt"]["code"] == 0
            assert api.inspect(flow)["limits"]["jobs"] == 0

    with closing(sqlite3.connect(database)) as store:
        attempts = list(
            store.execute("SELECT id, try_no FROM attempts ORDER BY try_no")
        )
        deliveries = list(store.execute("SELECT dataset, writer FROM deliveries"))
    assert [number for _, number in attempts] == [1, 2]
    first, second = (row[0] for row in attempts)
    assert first != second and deliveries == [(dataset, first)]
    assert result.outputs[send.path] == {
        "dataset": dataset,
        "writer": first,
        "verified_by": second,
    }
    print(f"{dataset}  {len(attempts)} attempts  {len(deliveries)} delivery")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--empty", action="store_true")
    args = parser.parse_args()
    with TemporaryDirectory(prefix="takler receipts ") as path:
        run(Path(path), args.empty)
