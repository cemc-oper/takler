"""A real local successor runs after the first job reports completion."""

import asyncio
from pathlib import Path
from tempfile import TemporaryDirectory

from first_workflow import create_flow

from takler.core import NodeStatus
from takler.server import TaklerServer
from takler.tasks import ShellScriptTask


async def run(home):
    flow = create_flow(home)
    second = flow.add_task(ShellScriptTask("again", home / "hello.takler"))
    second.add_trigger("./hello == complete")
    server = TaklerServer(
        host="127.0.0.1",
        bind_host="127.0.0.1",
        port=0,
        checkpoint_file=home / "demo.check",
    )
    server.add_flow(flow)
    flow.begin()
    async with server:
        async with asyncio.timeout(30):
            while flow.state.node_status != NodeStatus.complete:
                if flow.state.node_status == NodeStatus.aborted:
                    raise RuntimeError(
                        "Check the local job and takler-client-py on PATH"
                    )
                await asyncio.sleep(0.1)

    if not server.shutdown_checkpoint_ok:
        raise RuntimeError("Could not save demo.check")
    for node in flow.children:
        if node.state.node_status != NodeStatus.complete or node.try_no != 1:
            raise RuntimeError(f"Unexpected result for {node.node_path}")
        print(node.node_path, node.state.node_status.name, node.try_no)


if __name__ == "__main__":
    with TemporaryDirectory() as directory:
        asyncio.run(run(Path(directory)))
