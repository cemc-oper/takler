"""Run the same Flow directly or load it into an empty loopback service."""

import argparse
import asyncio

import takler as tk


@tk.task(type_id="weather.check", version=1)
def check(ctx, cycle):
    ctx.event("ready")
    return {"cycle": cycle}


class Forecast(tk.Task):
    type_id = "weather.forecast"
    hours: int

    async def execute(self, ctx):
        for step in range(1, self.hours + 1):
            ctx.raise_if_cancelled()
            await asyncio.sleep(0.01)
            ctx.meter("hour", step)
        return {"hours": self.hours}


publish = tk.Shell(
    type_id="weather.publish",
    script="""#!/bin/sh
set -eu
exec "$TAKLER_PYTHON" - <<'PY'
import takler as tk
with tk.child() as child:
    child.complete({"published": True})
PY
""",
    job_cmd='exec "$TAKLER_JOB"',
)


def workflow():
    flow = tk.Flow("forecast").limit("models", 1)
    start = flow.task("check", check, cycle="00").event("ready")
    model = flow.task("model", Forecast(hours=3), after=start)
    model.meter("hour", maximum=3).needs("models")
    flow.shell("publish", publish, after=model)
    return flow


def run_empty():
    with tk.Server(listen="127.0.0.1:0") as server:
        server.register(check, Forecast, publish)
        with server.connect() as client:
            assert not client.status()["flows"]
            handle = client.load(workflow())
            running = client.begin(handle).handle
        # Reconnect to the same run, even if it finished while disconnected.
        with server.connect() as client:
            return client.attach(running).wait()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--empty", action="store_true")
    args = parser.parse_args()
    result = run_empty() if args.empty else tk.run(workflow())
    result.raise_for_status()
    for path, value in sorted(result.outputs.items()):
        print(path, value)
