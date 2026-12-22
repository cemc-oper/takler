"""One installed server per first read, followed by an identical cached read.

Use --plan before launching any process. Execute one cell at a time from the
service repository root. No page target, decoder or product module is replaced.
"""

import argparse
import asyncio
from dataclasses import dataclass
from hashlib import sha256
import gzip
import itertools
import json
import os
from pathlib import Path
import resource
import runpy
import socket
import subprocess
import sys
import tempfile
import time

ROOT = Path(__file__).resolve().parents[3]
OBSERVER = Path(__file__).with_name("summary_command.py").absolute()
SHAPES = {
    0: (
        49,
        11042572,
        225964,
        "de4ba9b1ede4c9fc2eb3b0af617c0b86fc2842cce29c8060e715d820bcdf62ae",
    ),
    80: (
        84,
        19084952,
        228087,
        "d9460cee4a59926a73da1c95661f8e3199f7befa5fd0b1d719fddd269b30b99e",
    ),
}
LIMITS = (2048, 230000, 262144)
IDENTITY = (
    "session_id",
    "query_id",
    "snapshot_id",
    "base_revision",
    "as_of",
    "expires_at",
    "root_name",
)
HOST = "127.0.0.1"
CLIENTS = ("python", "combined", "standalone", "go")


def rotate(values, i):
    offset = i % len(values)
    return values[offset:] + values[:offset]


def plan(phase):
    if phase not in {"control", "measure", "diagnostic"}:
        raise ValueError("Unknown phase")
    # Reverse every other round to avoid assigning one side all the first reads.
    if phase == "control":
        arms = [
            ("s5", name, side)
            for name in ("python", "standalone", "go")
            for side in ("a", "b")
        ]
    elif phase == "measure":
        arms = [
            (build, client, "")
            for build, clients in (("s6", CLIENTS), ("s5", ("python", "go")))
            for client in clients
        ]
    else:
        arms = [("s6", "python", "")]
    shapes = list(itertools.product(SHAPES, ("grpc", "http")))
    cells = []
    for trial in range(1 if phase == "diagnostic" else 5):
        for extra, transport in rotate(shapes, trial):
            order = rotate(arms, 2 * (trial // 2))
            for build, client, side in order[::-1] if trial % 2 else order:
                cells.append(
                    dict(
                        index=len(cells),
                        phase=phase,
                        trial=trial,
                        warmup=phase != "diagnostic" and not trial,
                        server=build,
                        client=client,
                        side=side,
                        extra=extra,
                        transport=transport,
                    )
                )
    return cells


def now():
    return time.clock_gettime_ns(time.CLOCK_MONOTONIC_RAW)


def tree(extra):
    from takler.core import Bunch, Flow, NodeStatus

    bunch = Bunch(name="benchmark", host=HOST, port="0")
    for index in range(100):
        flow = Flow(f"flow{index:03d}" + "x" * extra)
        flow.add_parameter("FLOW_LABEL", f"batch-{index:03d}")
        for i in range(1000):
            flow.add_task(f"task{i:04d}").state.node_status = NodeStatus.complete
        bunch.add_flow(flow)
        flow.requeue_calendar()
        flow.begun = True
    return bunch


@dataclass
class Capture:
    service: object

    def __post_init__(self):
        page = self.service.page_encoded
        capture = self.service._capture
        self.calls = []
        self.builds = []

        async def record(request):
            start = now()
            response = await page(request)
            self.calls.append((request, response, now() - start))
            return response

        def build(*args, **kwargs):
            start = now()
            result = capture(*args, **kwargs)
            self.builds.append((len(result[1]), result[2], now() - start))
            return result

        self.service.page_encoded = record
        self.service._capture = build

    def take(self):
        calls, builds = self.calls, self.builds
        self.calls, self.builds = [], []
        return calls, builds


def publication(record, client, pages):
    (result,) = record["results"]
    assert result["scope"] == "/" and result["nodes"] == 100101
    assert result["usage"] == dict(
        source=client,
        python_pages=pages if client == "python" else 0,
        native_pages=0 if client == "python" else pages,
        fallback_pages=0,
    )
    names = {
        "combined": "takler_core_native",
        "standalone": "takler_summary_kernel",
    }
    loaded = {
        k.split(".")[0] for k in record["modules"] if k.endswith(tuple(names.values()))
    }
    assert loaded == ({names[client]} if client in names else set())
    return tuple(result[k] for k in IDENTITY)


def verify_pages(calls, builds, extra, fresh):
    pages, size, largest, _ = SHAPES[extra]
    assert len(calls) == pages
    assert len(builds) == int(fresh)
    if fresh:
        assert builds[0][:2] == (pages, size) and builds[0][2] > 0
    assert sum(len(raw) for _, raw, _ in calls) == size
    assert max(len(raw) for _, raw, _ in calls) == largest <= LIMITS[2]
    cursor = identity = None
    fields = sha256()
    generations = {}
    total = 0
    for i, (request, raw, elapsed) in enumerate(calls):
        assert request.cursor == cursor and elapsed > 0
        assert request.field_groups == ["summary"] and request.scope_path in (None, "/")
        assert request.depth is None and request.flow_name is None
        reply = json.loads(raw)
        assert reply["kind"] == "page" and reply["schema_version"] == 1
        assert reply["page_index"] == i
        assert reply["complete"] is (i == pages - 1)
        cursor = reply["next_cursor"]
        assert (cursor is None) == reply["complete"]
        key = tuple(reply[k] for k in IDENTITY)
        if not i:
            identity = key
        assert identity == key and all(identity[:-1]) and identity[-1] == ""
        for path, value in reply["flow_generations"].items():
            assert generations.setdefault(path, value) == value and value
        nodes = reply["nodes"]
        assert 0 < len(nodes) <= LIMITS[0]
        assert reply.get("total_nodes") in (None, 100101)
        total += len(nodes)
        fields.update(json.dumps(nodes, sort_keys=True, separators=(",", ":")).encode())
    assert total == 100101 and len(generations) == 100
    return identity, fields.hexdigest(), generations


def run_command(command, directory, env, index):
    receipt = directory / f"usage-{index}.json"
    launcher = OBSERVER.with_name("process_cost.py")
    with tempfile.TemporaryFile(dir=directory) as output:
        subprocess.run(
            [sys.executable, "-ISB", str(launcher), str(receipt), *command],
            env=env,
            cwd=directory,
            stdout=output,
            check=True,
            timeout=105,
        )
        output.seek(0)
        return output.read(), json.loads(receipt.read_bytes())


def verify_output(output, extra):
    lines = [line for line in output.splitlines(keepends=True) if b"|- " in line]
    assert len(lines) == 100100
    checksum = sha256(b"".join(lines)).hexdigest()
    assert checksum == SHAPES[extra][3]
    return checksum


def save(directory, index, observation, cell):
    client, command, text, costs, calls, builds, receipt = observation
    step = directory / str(index)
    step.mkdir()
    (step / "output.gz").write_bytes(gzip.compress(text, 1, mtime=0))
    details = []
    with gzip.open(step / "pages.gz", "xb", compresslevel=1) as f:
        for request, raw, elapsed in calls:
            f.write(raw + b"\n")
            details.append(
                dict(
                    request=request.model_dump(),
                    sha256=sha256(raw).hexdigest(),
                    size=len(raw),
                    elapsed_ns=elapsed,
                )
            )
    identity, fields, generations = verify_pages(
        calls, builds, cell["extra"], index == 0
    )
    checksum = verify_output(text, cell["extra"])
    if client != "go":
        assert publication(receipt, client, len(calls)) == identity
        assert receipt["executable"] == command[0]
    row = dict(
        client=client,
        cache="reuse" if index else "fresh",
        command=command,
        costs=costs,
        builds=builds,
        pages=details,
        identity=identity,
        fields=fields,
        generations=generations,
        output=checksum,
        receipt=receipt,
    )
    (step / "record.json").write_text(json.dumps(row))
    return identity, fields, generations


def measure(cell, directory, clients):
    from takler.server import query_service
    from takler.protocol.commands import ServerHaltCommand
    from takler.server.connect_config import (
        Address,
        ConnectConfig,
        HttpSettings,
        Server,
    )
    from takler_core_native import takler_core_native as native

    assert native.SERVICE_API == 10
    assert getattr(native, "SUMMARY_API", None) == (
        1 if cell["server"] == "s6" else None
    )
    assert all(
        Path(m.__file__).resolve().is_relative_to(sys.prefix)
        for m in (native, query_service)
    )
    assert LIMITS == (
        query_service.MAX_PAGE_NODES,
        query_service.PAGE_TARGET_BYTES,
        query_service.MAX_PAGE_BYTES,
    )
    fix = runpy.run_path(str(ROOT / "tests/integration/conftest.py"))
    helpers = runpy.run_path(str(ROOT / "scripts/query_a_matrix_100k.py"))
    grpc, http = fix["free_ports"](2)
    transport = cell["transport"]
    port = grpc if transport == "grpc" else http
    runner = fix["ServerRunner"](
        checkpoint_file=directory / "state.check",
        port=grpc,
        bind_host=HOST,
        connect_config=ConnectConfig(
            server=Server(
                address=Address(hostname=HOST, ip=HOST, port=str(grpc)),
                http=HttpSettings(host=HOST, port=str(http)),
            )
        ),
        interval_main_loop=10.0,
    )
    bunch = tree(cell["extra"])
    runner.start()
    thread = runner._thread
    observations = []
    try:
        helpers["install_tree"](runner, bunch)
        scheduler = runner.server.scheduler

        async def halt():
            scheduler.run_command_server_halt(ServerHaltCommand())
            assert scheduler.version_store.pin().native is not None

        asyncio.run_coroutine_threadsafe(halt(), runner._loop).result(25)
        capture = Capture(scheduler.query_service)
        order = (
            [cell["client"], cell["client"]]
            if cell["phase"] != "diagnostic"
            else ["python", *CLIENTS]
        )
        for i, client in enumerate(order):
            binary = clients[client]
            receipt = directory / f"publication-{i}.json"
            command = [binary]
            if client != "go":
                command.extend(["-IB", str(OBSERVER), str(receipt), cell["phase"]])
            command.extend(["show", "--host", HOST, "--port", str(port)])
            output, costs = run_command(
                command, directory, helpers["child_environment"](transport), i
            )
            calls, builds = capture.take()
            observations.append(
                (
                    client,
                    command,
                    output,
                    costs,
                    calls,
                    builds,
                    json.loads(receipt.read_bytes()) if client != "go" else None,
                )
            )
    finally:
        runner.stop(timeout=90)
        assert not thread.is_alive()
    for number in (grpc, http):
        with socket.socket() as probe:
            probe.settimeout(0.5)
            assert probe.connect_ex((HOST, number)) != 0
    first = None
    for i, observation in enumerate(observations):
        result = save(directory, i, observation, cell)
        if first is None:
            first = result
        assert result == first
    values = dict(
        cell=cell,
        pid=os.getpid(),
        python=sys.executable,
        library=native.__file__,
        query=query_service.__file__,
        limits=LIMITS,
        steps=len(order),
        rss_kib=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss,
        closed=True,
    )
    (directory / "complete.json").write_text(json.dumps(values))


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("phase", choices=["control", "measure", "diagnostic"])
    p.add_argument("--index", type=int)
    p.add_argument("--clients", type=Path)
    p.add_argument("--directory", type=Path)
    args = p.parse_args()
    cells = plan(args.phase)
    if args.index is None:
        print(json.dumps(cells, indent=2))
        return
    if not __debug__ or not 0 <= args.index < len(cells):
        p.error("Run an existing cell with assertions enabled")
    assert Path.cwd() == ROOT and args.clients.is_absolute()
    directory = args.directory.resolve()
    assert args.directory.is_absolute() and not directory.is_relative_to(ROOT)
    clients = json.loads(args.clients.read_text())
    assert set(clients) == set(CLIENTS) and all(
        Path(s).is_absolute() and os.access(s, os.X_OK) for s in clients.values()
    )
    os.umask(0o077)
    directory.mkdir(mode=0o700)
    measure(cells[args.index], directory, clients)


if __name__ == "__main__":
    main()
