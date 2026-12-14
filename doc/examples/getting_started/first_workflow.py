"""Run a local job and read it back after restarting the same Python service."""

import argparse
import asyncio
from pathlib import Path
from tempfile import TemporaryDirectory

from takler.client.service_client import TaklerServiceClient
from takler.core import Flow
from takler.serialization import export_definition
from takler.server import TaklerServer
from takler.tasks import ShellScriptTask


JOB = """#!/bin/sh
set -eu
export TAKLER_HOST="{{ TAKLER_HOST }}" TAKLER_PORT="{{ TAKLER_PORT }}"
export TAKLER_NAME="{{ TAKLER_NAME }}" TAKLER_ATTEMPT_ID="{{ TAKLER_ATTEMPT_ID }}"
export TAKLER_PASS="{{ TAKLER_PASS }}" TAKLER_RID=$$
takler-client-py init --task-id "$TAKLER_RID"
echo "Hello from Takler" >> "{{ TAKLER_HOME }}/greeting.txt"
takler-client-py complete
"""


def create_flow(home):
    script = home / "hello.takler"
    script.write_text(JOB, encoding="utf-8")
    flow = Flow("demo")
    flow.add_parameter("TAKLER_HOME", str(home))
    flow.add_task(ShellScriptTask("hello", script))
    return flow


def new_server(home):
    return TaklerServer(
        host="127.0.0.1",
        bind_host="127.0.0.1",
        port=0,
        scheduler_interval=0.1,
        checkpoint_file=home / "demo.check",
    )


def load_and_begin(client, definition):
    if client.run_command_load(str(definition)).flag:
        raise RuntimeError("Load failed")
    if client.run_command_begin("demo").flag:
        raise RuntimeError("Begin failed")


async def run(home, start_empty):
    flow = create_flow(home)
    server = new_server(home)
    if start_empty:
        definition = home / "demo.json"
        definition.write_text(
            export_definition(flow).model_dump_json(), encoding="utf-8"
        )
    else:
        server.add_flow(flow)
        flow.begin()

    async with server:
        client = TaklerServiceClient(host="127.0.0.1", port=server.port)
        try:
            await asyncio.to_thread(client.start)
            if start_empty:
                await asyncio.to_thread(load_and_begin, client, definition)
            async with asyncio.timeout(30):
                while True:
                    view = await asyncio.to_thread(client.run_query_snapshot)
                    job = view.get("/demo/hello")
                    if job.status == "complete":
                        print(job.path, job.status)
                        break
                    if job.status == "aborted":
                        raise RuntimeError(
                            "Job aborted. Check takler-client-py on PATH."
                        )
                    await asyncio.sleep(0.1)
        finally:
            await asyncio.to_thread(client.close_channel)

    if not server.shutdown_checkpoint_ok:
        raise RuntimeError("Could not save demo.check")
    async with new_server(home) as restored:
        saved = restored.bunch.find_node("/demo/hello")
        if saved is None or not job.attempt_id or saved.attempt_id != job.attempt_id:
            raise RuntimeError("Unexpected attempt after restart")
        print("Restored", saved.node_path, saved.state.node_status.name)
    print((home / "greeting.txt").read_text(encoding="utf-8").strip())


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--empty", action="store_true", help="load the Flow via a client"
    )
    with TemporaryDirectory() as directory:
        asyncio.run(run(Path(directory), parser.parse_args().empty))
