"""Run one matrix row per fresh Python interpreter with trusted local wheels."""

import argparse
import itertools
import json
import os
from pathlib import Path
import resource
import subprocess
import sys
import tempfile
from time import perf_counter_ns, process_time_ns
from zipfile import ZipFile


def probe(backend, receiver, transport, directory):
    if receiver == "python":
        sys.modules["takler_summary_kernel"] = None
    elif receiver == "old":
        import takler_summary_kernel as kernel

        assert Path(kernel.__file__).is_relative_to(directory)
    else:
        import takler_core_native as kernel

        assert kernel.SUMMARY_API == 1
        assert Path(kernel.__file__).is_relative_to(directory)
    from native.tests.python.test_transports import live_query
    import takler
    from takler.client import query_client
    from takler.protocol.query_v1 import PageReply
    from takler.server import query_service

    reference = backend == "reference"
    assert Path(takler.__file__).is_relative_to(directory) == reference
    query_service.PAGE_TARGET_BYTES = 1201
    selected = []
    create = query_client.create_receiver

    def observe(*args):
        result = create(*args)
        if result is not None:
            selected.append(result)
        return result

    query_client.create_receiver = observe
    pure_pages = 0
    with live_query(directory, transport) as (scheduler, client):
        q = client.query_client
        if reference:
            assert not hasattr(scheduler, "core_backend")
        else:
            assert scheduler.core_backend.name == backend
        if receiver == "python":
            assert query_client.create_receiver.__module__ == __name__
            original = q.transport.query

            def count(request):
                nonlocal pure_pages
                reply = original(request)
                pure_pages += int(isinstance(reply, PageReply))
                return reply

            q.transport.query = count
        start = perf_counter_ns()
        cpu = process_time_ns()
        initial = q.read_snapshot()
        snapshot = perf_counter_ns() - start
        assert initial.ordered_paths == ("/", "/f", "/f/a", "/f/b")
        if not reference:
            assert (scheduler.version_store.pin().native is not None) == (
                backend == "rust"
            )
        assert client.run_command_suspend(node_path=["/f/a"]).flag == 0
        start = perf_counter_ns()
        after = q.read_since(initial)
        delta = perf_counter_ns() - start
        assert after.get("/f/a").suspended and not initial.get("/f/a").suspended
        assert after.flow_generations == initial.flow_generations
        start = perf_counter_ns()
        assert (
            client.run_query_detail(after, "/f/a", ["parameters"])
            .groups.parameters.user[0]
            .value
            == "initial"
        )
        detail = perf_counter_ns() - start
        cpu = process_time_ns() - cpu
        assert len(selected) == int(receiver != "python")
        native, fallback = (0, 0) if not selected else selected[0].kernel.counts()
        assert (native, fallback, pure_pages) == (
            (0, 0, 4) if receiver == "python" else (4, 0, 0)
        )
        print(
            "MATRIX",
            json.dumps(
                dict(
                    server=backend,
                    version=takler.__version__,
                    snapshot_us=snapshot // 1000,
                    delta_us=delta // 1000,
                    detail_us=detail // 1000,
                    cpu_us=cpu // 1000,
                    peak_kib=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss,
                    receiver=receiver,
                    transport=transport,
                    native=native,
                    fallback=fallback,
                    python=pure_pages,
                )
            ),
            flush=True,
        )


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("original", type=Path)
    parser.add_argument("candidate", type=Path)
    parser.add_argument(
        "--reference", type=Path, help="Optional original scheduler wheel"
    )
    parser.add_argument("--probe", nargs=4)
    args = parser.parse_args()
    if args.probe:
        server, receiver, transport, folder = args.probe
        probe(server, receiver, transport, Path(folder))
        return
    servers = ["rust"]
    if args.reference:
        servers.insert(0, "reference")
    for server, receiver, transport in itertools.product(
        servers, ["python", "old", "new"], ["http", "grpc"]
    ):
        if (server, receiver) in (("reference", "new"), ("rust", "old")):
            # Within one interpreter S6 Core always takes precedence.
            # Cross-version client pairs run separately, in isolated processes.
            continue
        with tempfile.TemporaryDirectory() as folder:
            env = {**os.environ, "PYTHONPATH": folder}
            env.pop("TAKLER_CORE_BACKEND", None)
            if server == "reference":
                with ZipFile(args.reference) as archive:
                    archive.extractall(folder)
            if receiver != "python" or server == "rust":
                with ZipFile(
                    args.original if receiver == "old" else args.candidate
                ) as archive:
                    archive.extractall(folder)
            subprocess.run(
                [
                    sys.executable,
                    "-B",
                    "-m",
                    "native.tools.reference.matrix",
                    str(args.original),
                    str(args.candidate),
                    "--probe",
                    server,
                    receiver,
                    transport,
                    folder,
                ],
                env=env,
                check=True,
            )


if __name__ == "__main__":
    main()
