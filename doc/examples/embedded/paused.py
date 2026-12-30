"""Install a paused task before starting either flow."""

import argparse
from contextlib import nullcontext

import takler as tk


@tk.task(type_id="example.publish", version=1)
def publish(ctx, cycle):
    return f"published {cycle}"


def run(empty=False):
    forecast = tk.Flow("forecast")
    release = forecast.task("publish", publish, cycle="06").initially_suspended()
    checks = tk.Flow("checks")
    checks.noop("inputs")

    with tk.Server() as server:
        if empty:
            server.register(publish)
            server.listen()
        with server.connect() if empty else nullcontext(server) as api:
            jobs = api.load_many([forecast, checks])
            product, inputs = api.begin_many(jobs)
            inputs.wait(timeout=10).raise_for_status()
            if api.inspect(release)["suspended"]:
                print("Checks complete, publication paused")
            api.resume(release)
            result = product.wait(timeout=10)
            result.raise_for_status()
            print(result.outputs[release.path])


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--empty", action="store_true")
    run(parser.parse_args().empty)
