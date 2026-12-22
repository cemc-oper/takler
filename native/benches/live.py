"""Small loopback timing diagnostic. Run each receiver in a fresh Python process."""

import argparse
from collections import Counter
from contextlib import ExitStack
import json
from pathlib import Path
import shlex
import sys
import tempfile
from time import perf_counter_ns as now
from unittest.mock import patch


def timed(stack, stats, owner, name, key):
    original = getattr(owner, name)

    def measure(*args, **kwargs):
        start = now()
        result = original(*args, **kwargs)
        stats[key] += now() - start
        stats[key + "_calls"] += 1
        return result

    stack.enter_context(patch.object(owner, name, measure))


def read(scheduler, client, pure):
    from takler.client import _summary_receiver, query_client
    from takler.server import query_service
    from takler.server.protocol import query_adapter

    q = client.query_client
    stats = Counter()
    receivers = []
    create = query_client.create_receiver

    def observe(*args):
        result = create(*args)
        if result is not None:
            receivers.append(result)
        return result

    with ExitStack() as stack:
        stack.enter_context(patch.object(query_client, "create_receiver", observe))
        timed(stack, stats, scheduler.version_store, "pin_query", "pin")
        native = scheduler.core_backend.native
        timed(stack, stats, native.PublicVersion, "page", "rows")
        timed(stack, stats, query_service.PageReply, "model_validate_json", "validate")
        timed(stack, stats, scheduler.query_service, "_capture", "capture")
        timed(stack, stats, scheduler.query_service, "_snapshot_page", "page_lookup")
        timed(stack, stats, q.transport, "_query", "rpc")
        if pure:
            # Counting the ordinary query overrides the built-in transport's
            # native callback. The server still runs against the installed Core.
            timed(stack, stats, q.transport, "query", "python_page")
            timed(stack, stats, query_adapter, "query_from_pb2", "decode")
            timed(stack, stats, query_client.QueryNode, "from_wire", "objects")
        else:
            timed(stack, stats, _summary_receiver._Receiver, "decode", "decode")
            timed(stack, stats, _summary_receiver._Receiver, "append", "objects")
        t = now()
        view = q.read_snapshot()
        stats["snapshot"] = now() - t
    assert len(view.ordered_paths) == 2050 and stats["rpc_calls"] >= 2
    assert len(receivers) == int(not pure)
    assert stats["python_page_calls"] == (stats["rpc_calls"] if pure else 0)
    assert q._last_summary == (
        "python" if pure else "combined",
        stats["python_page_calls"],
        0 if pure else stats["rpc_calls"],
        0,
    )
    stats["source"] = q._last_summary.source
    assert stats["capture_calls"] == 1 and stats["decode_calls"] == stats["rpc_calls"]
    assert stats["pin_calls"] == 1
    assert stats["rows_calls"] == stats["rpc_calls"]
    assert stats["validate_calls"] == stats["rpc_calls"]
    stats["native"], stats["fallback"] = (
        (0, 0) if pure else receivers[0].kernel.counts()
    )
    assert (stats["native"], stats["fallback"]) == (
        (0, 0) if pure else (stats["rpc_calls"], 0)
    )
    stats["paging"] = stats["capture"] - stats["rows"] - stats["validate"]
    assert stats["paging"] >= 0
    stats["transport_residual"] = stats["rpc"] - sum(
        stats[k] for k in ("capture", "pin", "page_lookup", "decode")
    )
    t = now()
    unchanged = q.read_since(view)
    stats["no_change"] = now() - t
    assert unchanged.revision == view.revision
    t = now()
    full = q.read_full_snapshot()
    stats["full"] = now() - t
    assert (
        tuple(full.nodes_by_path) == view.ordered_paths
        and full.completion.state_version == view.revision
    )
    assert client.run_command_suspend(["/f/t0"]).flag == 0
    t = now()
    changed = q.read_since(unchanged)
    stats["sparse"] = now() - t
    assert changed.get("/f/t0").suspended and not view.get("/f/t0").suspended
    t = now()
    detail = client.run_query_detail(changed, "/f/t0", ["parameters"])
    stats["detail"] = now() - t
    assert detail.groups.parameters.user[0].value == "initial"
    return dict(stats)


def query(folder, pure):
    from takler.core import Flow
    from takler.serialization import export_definition
    from takler.serialization.version import StateVersion
    from takler.server import checkpoint
    from tests.integration.conftest import ServerRunner

    path = folder / "state.check"
    flow = Flow("f")
    for i in range(2048):
        flow.add_task(f"t{i}").add_parameter("LABEL", "initial")
    definition = folder / "flow.json"
    definition.write_text(export_definition(flow).model_dump_json())
    costs = Counter()
    start = now()
    runner = ServerRunner(path)
    runner.start()
    costs["startup"] = now() - start
    client = runner.make_client()
    try:
        client.start()
        start = now()
        assert client.run_command_load(str(definition)).flag == 0
        costs["load"] = now() - start
        scheduler = runner.server.scheduler
        result = read(scheduler, client, pure)
        manager = scheduler.checkpoint_manager
        with ExitStack() as stack:
            timed(stack, costs, manager, "_pin_fixed_for_write", "checkpoint_pin")
            timed(stack, costs, StateVersion, "checkpoint_stream", "serialize_write")
            timed(stack, costs, checkpoint, "_prepare_fixed_version", "prepare_write")
            timed(stack, costs, manager, "_publish_prepared", "publish")
            # Serialize the fixed version on the server thread with no concurrent writes.
            import asyncio

            async def save():
                return manager.write_checkpoint()

            assert asyncio.run_coroutine_threadsafe(save(), runner._loop).result(30)
        assert path.is_file() and costs["publish_calls"] == 1
        assert costs["serialize_write_calls"] == 1
        costs["file_overhead"] = costs["prepare_write"] - costs["serialize_write"]
        assert costs["file_overhead"] >= 0
        assert scheduler.version_store.pin().state_version > 0
        return dict(
            server=scheduler.core_backend.name,
            checkpoint_bytes=path.stat().st_size,
            **result,
            **costs,
        )
    finally:
        client.close_channel()
        runner.stop()


def launch(folder):
    from takler.core import Flow
    from takler.serialization import export_definition
    from takler.tasks import ShellScriptTask
    from native.tests.python.test_shell_service import wait_for
    from tests.integration.conftest import ServerRunner

    # Measure through successful process creation, then check actual script entry separately.
    import asyncio

    marker = folder / "entry"
    script = folder / "work.takler"
    script.write_text(
        "#!/bin/sh\nprintf 'ran\\n' >> " + shlex.quote(str(marker)) + "\n"
    )
    flow = Flow("jobs")
    flow.add_parameter("TAKLER_HOME", str(folder))
    flow.add_task("source")
    job = flow.add_task(ShellScriptTask("job", script))
    job.add_trigger("/jobs/source == complete")
    definition = folder / "jobs.json"
    definition.write_text(export_definition(flow).model_dump_json())
    runner = ServerRunner(folder / "shell.check", interval_main_loop=0.03)
    runner.start()
    client = runner.make_client()
    try:
        client.start()
        assert client.run_command_load(str(definition)).flag == 0
        s = runner.server.scheduler
        assert client.run_command_begin("jobs").flag == 0
        source = s.bunch.find_node("/jobs/source")
        wait_for(lambda: source.attempt_id)
        assert (
            client.run_command_init(
                source.node_path, "producer", source.attempt_id
            ).flag
            == 0
        )
        stamp = {}
        complete = s.run_command_complete
        work = s._flow_work
        hook = ShellScriptTask.do_run
        spawn = asyncio.create_subprocess_exec

        def report(*args, **kw):
            stamp["receive"] = now()
            result = complete(*args, **kw)
            stamp["applied"] = now()
            return result

        def scan(*args):
            if "applied" in stamp and "scan" not in stamp:
                probe.calls.clear()
                probe.durations.clear()
                stamp["scan"] = now()
            yield from work(*args)

        def run(task):
            stamp["hook"] = now()
            stats.update(
                ffi=probe.durations.total(),
                ffi_calls=probe.calls.total(),
                visit=probe.durations["visit"],
                visits=probe.calls["visit"],
            )
            result = hook(task)
            stamp["scheduled"] = now()
            return result

        async def execute(*args, **kw):
            stamp["spawn"] = now()
            result = await spawn(*args, **kw)
            stamp["created"] = now()
            return result

        stats = Counter()
        with ExitStack() as stack:
            stack.enter_context(patch.object(s, "run_command_complete", report))
            stack.enter_context(patch.object(s, "_flow_work", scan))
            stack.enter_context(patch.object(ShellScriptTask, "do_run", run))
            stack.enter_context(
                patch.object(asyncio, "create_subprocess_exec", execute)
            )
            from native.benches.binding import Probe

            tree = s.core_backend.tree
            probe = Probe(tree.core, timing=True)
            stack.enter_context(patch.object(tree, "core", probe))
            stamp["send"] = now()
            assert (
                client.run_command_complete(source.node_path, source.attempt_id).flag
                == 0
            )
            ack = now() - stamp["send"]
            wait_for(
                lambda: "created" in stamp and marker.exists() and marker.read_text()
            )
        assert marker.read_text().splitlines() == ["ran"]
        job = s.bunch.find_node("/jobs/job")
        assert job.attempt_id and job.try_no == 1
        assert client.run_command_complete(job.node_path, job.attempt_id).flag == 0
        times = [
            stamp[key]
            for key in (
                "send",
                "receive",
                "applied",
                "scan",
                "hook",
                "scheduled",
                "spawn",
                "created",
            )
        ]
        assert times == sorted(times)
        assert stats["ffi_calls"] > 0
        assert stats["visits"] > 0
        return dict(
            ack=ack,
            total=times[-1] - times[0],
            ingress=times[1] - times[0],
            apply=times[2] - times[1],
            wait=times[3] - times[2],
            admission=times[4] - times[3],
            hook=times[5] - times[4],
            deferred=times[6] - times[5],
            spawn=times[7] - times[6],
            **stats,
        )
    finally:
        client.close_channel()
        runner.stop()


if __name__ == "__main__":
    if not __debug__:
        raise RuntimeError("benchmark requires assertions")
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("receiver", choices=["python", "old", "new"])
    parser.add_argument(
        "--kernel-dir", type=Path, help="Trusted extracted combined Core wheel"
    )
    args = parser.parse_args()
    if args.receiver == "old":
        parser.error(
            "Use native/tools/reference/compare_receivers.py for isolated legacy clients"
        )
    if args.kernel_dir:
        sys.path.insert(0, str(args.kernel_dir.resolve(strict=True)))
    import takler_core_native

    if args.kernel_dir:
        assert (
            Path(takler_core_native.__file__)
            .resolve()
            .is_relative_to(args.kernel_dir.resolve())
        )
    print("Core", takler_core_native.__file__)
    with tempfile.TemporaryDirectory() as work:
        directory = Path(work)
        measurements = query(directory, args.receiver == "python")
        if args.receiver == "new":
            measurements["launch"] = launch(directory)
        print(
            "LIVE", json.dumps(dict(receiver=args.receiver, **measurements)), flush=True
        )
