"""Run interdependent flows in one script or on an empty loopback service."""

import argparse
from datetime import datetime, timedelta

import takler as tk


class ValidTime(tk.Task):
    type_id = "weather.valid_time"
    cycle: str
    hours: int

    def execute(self, ctx):
        start = datetime.fromisoformat(self.cycle)
        return (start + timedelta(hours=self.hours)).isoformat()


def definitions():
    cycle = tk.Flow("cycle").limit("post", 1)
    products = tk.Flow("products")
    ready = cycle.noop("ready")
    outputs = []
    for hours in (6, 12):
        task = ValidTime(cycle="2026-01-01T00:00:00+00:00", hours=hours)
        output = products.task(f"h{hours:02d}", task, after=ready)
        outputs.append(output.needs("post", owner=cycle))
    cycle.noop("finish", after=outputs)
    return cycle, products


def execute(api):
    handles = api.load_many(definitions())
    cycle, products = api.begin_many(handles)
    result = products.wait(timeout=10)
    result.raise_for_status()
    cycle.wait(timeout=10).raise_for_status()
    return result.outputs


def run(empty=False):
    with tk.Server(workers=2, shell_workers=0) as server:
        if not empty:
            return execute(server)
        server.listen()
        server.register(ValidTime)
        with server.connect() as client:
            assert not client.status()["flows"]
            return execute(client)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--empty", action="store_true")
    for path, value in sorted(run(parser.parse_args().empty).items()):
        print(path, value)
