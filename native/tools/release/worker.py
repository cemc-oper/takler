"""Exercise one installed service process in the private rollback rehearsal."""

import asyncio
from datetime import datetime
from hmac import compare_digest
from importlib.metadata import version
import json
import os
from pathlib import Path
import shlex
import sys
import time
from uuid import uuid4

import takler
from takler.client.service_client import TaklerServiceClient
from takler.core import RepeatDate
from takler.serialization.checkpoint import restore_checkpoint
from takler.server import TaklerServer
from takler.server.checkpoint import CheckpointRestoreError
from takler.tasks import ShellScriptTask


async def until(predicate):
    async with asyncio.timeout(20):
        while not predicate():
            await asyncio.sleep(0.02)


def seed(server, root):
    # Prepare a trusted fixture on the sole writer before the first scheduler pass.
    pool = server.bunch.add_flow("pool")
    pool.add_limit("slots", 3)
    flow = server.bunch.add_flow("f")
    flow.add_parameter("TAKLER_HOME", str(root))
    script = root / "job.takler"
    script.write_text(
        '#!/bin/sh\nprintf "%s %s\\n" "{{ TAKLER_ATTEMPT_ID }}" "$$" >> '
        + shlex.quote(str(root / "started"))
        + "\n"
    )
    flow.add_task(ShellScriptTask("external", script))
    for name in ["sent", "uncertain", "waiting", "daily"]:
        flow.add_task(name)
    for task in flow.children:
        task.add_in_limit("slots", "/pool")
    daily = flow.children[-1]
    daily.add_repeat(RepeatDate("DAY", 20260101, 20260102))
    pool.begin()
    flow.begin()
    assert daily.run()
    daily.complete()
    assert daily.repeat.value() == 20260102
    server.scheduler.version_store.rebuild(
        state_version=server.scheduler.query_changes.revision
    )


def identity(bunch):
    tasks = bunch.find_flow("f").children
    limit = bunch.find_flow("pool").find_limit("slots")
    held = sorted(
        t.node_path
        for t in tasks
        if t.state.node_status.name in ("submitted", "active")
    )
    assert sorted(limit.node_paths) == held and limit.value == len(held)
    return {
        "held": held,
        "day": tasks[-1].repeat.value(),
        "tasks": [
            [
                t.node_path,
                t.state.node_status.name,
                t.try_no,
                t.attempt_id,
                t.task_id,
                t.definition_generation,
                t.submission_unknown_reason,
            ]
            for t in tasks
        ],
    }


def verify_credentials(bunch, saved):
    expected = saved["secrets"]["job_passwords"]
    active = {
        t.node_path: t
        for t in bunch.find_flow("f").children
        if t.state.node_status.name in ("submitted", "active")
    }
    assert active.keys() == expected.keys()
    for path, task in active.items():
        record = expected[path]
        assert record["attempt_id"] == task.attempt_id
        if not compare_digest(record["password"].encode(), task.job_password.encode()):
            raise AssertionError("credential changed during handoff")


async def run(root, port, stage, backend):
    assert sys.flags.isolated and Path(takler.__file__).is_relative_to(sys.prefix)
    print("Release", sys.version.split()[0], version("takler"), backend, flush=True)
    rust = backend == "rust"
    # Exercise each installed version's default and check the actual owner below.
    os.environ.pop("TAKLER_CORE_BACKEND", None)
    # Before the first accepted write, even the graceful final save stays on a copy.
    state = root / "staging" if stage in {"before", "backup", "corrupt"} else root
    checkpoint = state / "state.check"
    server = TaklerServer(
        host="127.0.0.1",
        port=port,
        checkpoint_file=checkpoint,
        checkpoint_interval=15 if stage == "written" else 600,
    )
    server.grpc_transport.host = "127.0.0.1"
    assert server.checkpoint_manager.interval == (15 if stage == "written" else 600)
    if rust:
        import takler_core_native

        assert Path(takler_core_native.__file__).is_relative_to(sys.prefix)
        assert takler_core_native.SERVICE_API == 10
        assert server.scheduler.core_backend.name == "rust"
        assert (
            server.scheduler.core_backend.state_owner == "takler_core_native.LiveCore"
        )
        assert server.scheduler.core_backend.tree.bunch is server.bunch
    else:
        assert not hasattr(server.scheduler, "core_backend")
    if stage == "corrupt":
        try:
            await server.start()
        except CheckpointRestoreError:
            assert not server.bunch.flows and server.grpc_transport.grpc_server is None
            return
        raise AssertionError("two invalid candidates must prevent startup")

    await server.start()
    if stage == "seed":
        seed(server, root)
    runner = asyncio.create_task(server.run())
    client = TaklerServiceClient(
        host="127.0.0.1", port=port, retry_window=0, single_timeout=6
    )

    async def call(name, *args):
        result = await asyncio.to_thread(getattr(client, "run_command_" + name), *args)
        assert result.flag == 0

    async def finish(task):
        await call("complete", task.node_path, task.attempt_id)

    failed_save_input = None
    try:
        await asyncio.to_thread(client.start)
        bunch = server.bunch
        external, sent, uncertain, waiting, daily = bunch.find_flow("f").children
        marker = root / "started"
        if stage == "seed":
            await until(
                lambda: (
                    marker.exists()
                    and marker.read_text().strip()
                    and uncertain.attempt_id
                )
            )
            attempt, pid = marker.read_text().split()
            assert attempt == external.attempt_id
            await call("init", external.node_path, pid, attempt)
            uncertain.mark_submission_unknown("simulated timeout")
            await call("server_halt")
            snapshot = identity(bunch)
            assert len(snapshot["held"]) == 3 and waiting.attempt_id is None
            assert server.checkpoint_manager.write_checkpoint()
            (root / "seed.json").write_text(json.dumps(snapshot))
            return

        status = await asyncio.to_thread(client.run_request_server_status)
        source = "backup" if stage == "backup" else "primary"
        proof = "seed"
        if stage in {"failed", "restore-failed"}:
            proof = "persisted"
        if stage == "restore-written":
            proof = "written"
        if stage == "verify":
            proof = "finished"
        expected = json.loads((root / f"{proof}.json").read_bytes())
        assert status.status == "halted"
        assert set(status.halt_causes) == {"manual", "recovery"}
        summary = status.restore_summary
        assert summary["source"] == source and summary["flow_count"] == 2
        assert summary["node_count"] == 7 and summary["fallback"] == (stage == "backup")
        assert summary["in_flight_count"] == len(expected["held"])
        saved = json.loads(
            (
                state / ("state.check.b" if source == "backup" else "state.check")
            ).read_bytes()
        )
        assert datetime.fromisoformat(summary["saved_at"]) == datetime.fromisoformat(
            saved["saved_at"]
        )
        assert identity(bunch) == expected
        verify_credentials(bunch, saved)
        assert marker.read_text().split() == [external.attempt_id, external.task_id]
        view = await asyncio.to_thread(client.run_query_snapshot)
        assert (
            len(view.ordered_paths) == 8
            and view.get("/f/external").attempt_id == external.attempt_id
        )
        if stage in {"before", "backup", "verify"}:
            return
        # Refuse stale proof even when its node and destination server are correct.
        stale = await asyncio.to_thread(
            client.run_command_complete, sent.node_path, str(uuid4())
        )
        assert stale.flag != 0 and identity(bunch) == expected
        if stage == "persisted":
            await call("init", sent.node_path, "prior-child", sent.attempt_id)
            assert sent.state.node_status.name == "active"
            assert external.state.node_status.name == "active"
            (root / "persisted.json").write_text(json.dumps(identity(bunch)))
            return
        if stage in {"crash", "written", "failed"}:
            await finish(external)
            assert external.state.node_status.name == "complete"
            receipt = {"attempt": external.attempt_id, "observed_at_ns": time.time_ns()}
            (root / "receipt.json").write_text(json.dumps(receipt))
            if stage == "failed":
                # Force a real filesystem error before publication. Only the
                # temporary destination changes, both saved files stay in place.
                blocked = root / "regular-file"
                blocked.touch(exist_ok=False)
                failed_save_input = saved
                server.checkpoint_manager._prepared_path = lambda seq: (
                    blocked / f"write-{seq}"
                )
                return
            if stage == "crash":
                # The parent terminates only this worker after the acknowledged update.
                # A 600 s save period leaves the old frozen pair intact.
                (root / "kill-ready").touch(exist_ok=False)
                await asyncio.Event().wait()
            # No trusted executor inventory exists in this historical v3 fixture.
            # Keep both unfinished attempts frozen through the periodic publication.
            denied = await asyncio.to_thread(client.run_command_server_resume)
            assert denied.flag == 33 and server.bunch.recovery_held
            assert waiting.attempt_id is None
            assert daily.state.node_status.name == "queued"
            snapshot = identity(bunch)
            assert len(snapshot["held"]) == 2 and uncertain.submission_unknown_reason
            last = server.checkpoint_manager.last_checkpoint_at
            await until(lambda: server.checkpoint_manager.last_checkpoint_at != last)
            assert identity(restore_checkpoint(checkpoint.read_bytes())) == snapshot
            await call("server_halt")
            assert identity(bunch) == snapshot
            (root / "written.json").write_text(json.dumps(snapshot))
            return

        # The old release reconciles independently recorded business effects while halted.
        assert stage in {
            "restore-before",
            "restore-written",
            "restore-crash",
            "restore-failed",
        }
        if stage != "restore-before":
            receipt = json.loads((root / "receipt.json").read_text())
            assert receipt["attempt"] == external.attempt_id
        if stage == "restore-written":
            assert (
                external.state.node_status.name == "complete" and not waiting.attempt_id
            )
        else:
            assert (
                external.state.node_status.name == "active"
                and waiting.attempt_id is None
            )
            if stage in {"restore-crash", "restore-failed"}:
                saved_ns = int(
                    datetime.fromisoformat(saved["saved_at"]).timestamp() * 1e9
                )
                assert receipt["observed_at_ns"] > saved_ns
                print(
                    "Unpersisted completion window in ms",
                    (receipt["observed_at_ns"] - saved_ns) / 1e6,
                )
            await finish(external)
        assert uncertain.submission_unknown_reason and uncertain.try_no == 1
        for task in (sent, uncertain):
            if stage == "restore-failed" and task is sent:
                assert sent.state.node_status.name == "active"
                assert sent.task_id == "prior-child" and sent.try_no == 1
            else:
                await call("init", task.node_path, "late-child", task.attempt_id)
            await finish(task)
        if rust:
            # The original attempts still accept their late reports. A clean
            # tree alone never authorizes new submissions on the guarded reader.
            denied = await asyncio.to_thread(client.run_command_server_resume)
            assert denied.flag == 33 and server.bunch.recovery_held
            assert not waiting.attempt_id and not daily.attempt_id
            final = identity(bunch)
            assert not final["held"]
            (root / "finished.json").write_text(json.dumps(final))
            return
        previous = waiting.attempt_id
        await call("server_resume")
        await until(
            lambda: waiting.attempt_id and daily.state.node_status.name == "submitted"
        )
        assert not previous or waiting.attempt_id == previous
        assert waiting.try_no == 1 and daily.repeat.value() == 20260102
        await finish(waiting)
        await finish(daily)
        await call("server_halt")
        final = identity(bunch)
        assert not final["held"] and all(
            item[1] == "complete" for item in final["tasks"]
        )
        assert marker.read_text().split() == [external.attempt_id, external.task_id]
        (root / "finished.json").write_text(json.dumps(final))
    finally:
        client.close_channel()
        await server.stop()
        await asyncio.wait_for(runner, 10)
        if failed_save_input is not None:
            assert server.shutdown_checkpoint_ok is False
            assert (
                server.checkpoint_manager.checkpoint_failure_reason
                == "storage I/O error"
            )
            assert json.loads(checkpoint.read_bytes()) == failed_save_input
        else:
            assert server.shutdown_checkpoint_ok and checkpoint.exists()
            verify_credentials(server.bunch, json.loads(checkpoint.read_bytes()))


if __name__ == "__main__":
    os.umask(0o077)
    asyncio.run(run(Path(sys.argv[1]), int(sys.argv[2]), sys.argv[3], sys.argv[4]))
