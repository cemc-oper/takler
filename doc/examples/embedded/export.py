"""Stream one completed run to a private file from a read-only client."""

import argparse
from contextlib import nullcontext
import json
from tempfile import TemporaryFile

import takler as tk


def run(empty):
    flow = tk.Flow("forecast").parameter("cycle", "06")
    flow.noop("publish")
    with tk.Server(listen="127.0.0.1:0") as server:
        with server.connect() if empty else nullcontext(server) as api:
            job = api.begin(api.load(flow))
            job.wait(5).raise_for_status()
            with (
                api.export(job.handle, parameters=["cycle"]) as lease,
                tk.read_export(server.address, token=lease.token) as reader,
                TemporaryFile() as file,
            ):
                receipt = reader.write_to(file)
                file.seek(0)
                header = json.loads(file.readline())
                assert header["stamp"] == receipt["stamp"] == lease.stamp
                print(header["kind"], receipt["rows"])
                for line in file:
                    node = json.loads(line)
                    print(node["path"], node["runtime"]["state"])


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--empty", action="store_true")
    run(parser.parse_args().empty)
