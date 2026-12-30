"""Install a complete first version, then resume from its acknowledged ID."""

import argparse
from contextlib import nullcontext

import takler as tk


def run(empty):
    flow = tk.Flow("forecast").event("go")
    flow.noop("publish").when("/forecast:go == set")
    with tk.Server(listen="127.0.0.1:0") as service:
        with service.connect() if empty else nullcontext(service) as api:
            job = api.begin(api.load(flow))
            with api.watch(job.handle) as lease:
                with tk.read_watch(service.address, token=lease.token) as reader:
                    first = reader.poll()
                    states = {row["path"]: row["state"] for row in first}
                    cursor = first.ack()
                    print(states["/forecast/publish"])
                api.event(flow, "go", expected=job.handle)
                job.wait(5).raise_for_status()
                with tk.read_watch(
                    service.address, token=lease.token, after=cursor
                ) as reader:
                    while (updates := reader.poll()) is not None:
                        states.update((row["path"], row["state"]) for row in updates)
                        cursor = updates.ack()
                    print(states["/forecast/publish"])


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--empty", action="store_true")
    run(parser.parse_args().empty)
