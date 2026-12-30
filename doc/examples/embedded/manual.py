"""Run a blocked check once, then requeue it and release its trigger."""

import argparse
from contextlib import nullcontext

import takler as tk


@tk.task(type_id="example.check", version=1)
def check(ctx, dataset):
    return f"checked {dataset} on {ctx.attempt_id}"


def run(empty=False):
    flow = tk.Flow("products").event("published")
    group = flow.group("validation")
    source = tk.TaskRef("example.check", 1) if empty else check
    item = group.task("check", source, dataset="h12").when("/products:published == set")
    group.noop("record", after=item)
    with tk.Server() as server:
        if empty:
            server.register(check)
            server.listen()
        with server.connect() if empty else nullcontext(server) as api:
            job = api.begin(api.load(flow))
            handle = job.handle
            api.run_task(item, expected=handle)
            first = job.wait(timeout=10)
            first.raise_for_status()

            api.requeue(group, expected=handle)
            api.free_dep(item, "trigger", expected=handle)
            second = job.wait(timeout=10)
            second.raise_for_status()
            print(first.outputs[item.path])
            print(second.outputs[item.path])


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--empty", action="store_true")
    run(parser.parse_args().empty)
