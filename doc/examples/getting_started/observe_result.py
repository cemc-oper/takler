"""Preflight and observe one real job on a private loopback server."""

import asyncio
from pathlib import Path
from tempfile import TemporaryDirectory

from first_workflow import create_flow, new_server

from takler.client import TaklerServiceClient
from takler.client.results import ResultTarget, wait_for_result
from takler.preflight import preflight


async def run(home):
    flow = create_flow(home)
    report = preflight(flow, template_roots=[home])
    if not report.ok:
        raise RuntimeError(f"Preflight {report.status}")
    print("preflight", report.status)

    server = new_server(home)
    server.add_flow(flow)
    target = ResultTarget("/demo", flow.definition_generation, exits=("/demo/hello",))
    flow.begin()
    async with server:
        client = TaklerServiceClient(host="127.0.0.1", port=server.port)
        result = await asyncio.to_thread(wait_for_result, client, target, timeout=30)
        print("observation", result.status, result.reason)
        if result.status != "success":
            raise RuntimeError("Check the local demo and takler-client-py on PATH")
        task = result.last.tasks[0]
        if task.attempt_id != flow.find_node(task.path).attempt_id:
            raise RuntimeError("The attempt changed")
        print(task.path, task.status, task.reason)

    # The server tracks child reports. Check the actual business output separately.
    lines = (home / "greeting.txt").read_text(encoding="utf-8").splitlines()
    if lines != ["Hello from Takler"]:
        raise RuntimeError("Unexpected job output")
    print(lines[0])


if __name__ == "__main__":
    with TemporaryDirectory() as directory:
        asyncio.run(run(Path(directory).resolve()))
