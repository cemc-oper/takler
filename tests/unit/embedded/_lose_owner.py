"""Subprocess fixture. End an owner at a deterministic attempt boundary."""

import os
from pathlib import Path
import sys
from time import monotonic

import takler as tk
from takler.embedded.executor import Workers


def record(name, value):
    with Path(name).open("x") as receipt:
        receipt.write(str(value))
        receipt.flush()
        os.fsync(receipt.fileno())


@tk.task(type_id="test.once")
def write(ctx):
    record("effect", ctx.attempt_id)
    if mode == "effect":
        os._exit(74)
    return 17


def delivered(self, grant):
    record("claim", grant["attempt_id"])
    if mode == "claim":
        os._exit(73)
    execute(self, grant)


def drop_reply(self, kind, **fields):
    send(self, kind, **fields)
    if kind == "complete":
        os._exit(75)


if __name__ == "__main__":
    mode = sys.argv[1]
    if mode == "reserved":
        # Reserve the only slot but do not start the thread that takes it.
        Workers.start = lambda self: None
    else:
        execute = Workers._execute
        Workers._execute = delivered
        if mode == "reply":
            send = tk.TaskContext._send
            tk.TaskContext._send = drop_reply

    server = tk.Server(workers=1, journal="owner")
    f = tk.Flow("data").limit("one", 1)
    item = f.task("write", write).retry(3).needs("one")
    server.begin(server.load(f))
    until = monotonic() + 10
    while monotonic() < until:
        status = server.status()
        if mode == "reserved" and status["inflight"] == 1:
            row = server.inspect(item)
            assert row["state"] == "submitted"
            record("reserved", row["execution"]["attempt"])
            os._exit(72)
        server._wait(status["epoch"], 50)
    raise AssertionError("injection boundary not reached")
