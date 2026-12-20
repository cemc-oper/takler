"""Entry, worker, writer and recovery points share a clock and a sequence."""

import asyncio
from contextlib import contextmanager
from dataclasses import replace
import json
import os
import threading
import time

import pytest

from takler.core import Bunch, Task
from takler.serialization import NodeRegistration, builtin_registry
from takler.serialization.registry import using_registry
from takler.server.checkpoint import (
    CheckpointManager,
    CheckpointTrace,
    CheckpointRestoreError,
)
from takler.server.scheduler import Scheduler


@contextmanager
def linked(tmp_path, *, extension=False):
    registry = builtin_registry()
    if extension:

        class LocalOnly(Task):
            pass

        registry.register(NodeRegistration("test.local", LocalOnly, "task"))
    with using_registry(registry):
        bunch = Bunch()
        flow = bunch.add_flow("f")
        task = flow.add_task("private_task")
        flow.begin()
        assert task.run()
        scheduler = Scheduler(bunch)
        manager = CheckpointManager(
            bunch, tmp_path / "state", trace=CheckpointTrace("private-run")
        )
        manager.query_scheduler = scheduler
        try:
            yield manager
        finally:
            if manager._background_pool:
                manager._background_pool.shutdown()
            scheduler.query_service.close()


def points(trace, sequence, stages):
    sample = trace.snapshot()
    assert sample["clock"] == "monotonic_ns" and sample["dropped"] == 0
    rows = [r for r in sample["events"] if r["sequence"] == sequence]
    names = [r["stage"] for r in rows]
    end = -1
    for name in stages.split():
        end = names.index(name, end + 1)
    assert all(
        r["run"] == sample["run"] and min(r["tid"], r["pid"], r["monotonic_ns"]) > 0
        for r in rows
    )
    assert [r["monotonic_ns"] for r in rows] == sorted(r["monotonic_ns"] for r in rows)
    if hasattr(time, "CLOCK_MONOTONIC_RAW"):
        assert all(r["raw_ns"] > 0 for r in rows)
    if hasattr(time, "CLOCK_BOOTTIME"):
        assert all(r["boot_ns"] > 0 for r in rows)
    return {r["stage"]: r for r in rows}


def document(m):
    data = json.loads(m.checkpoint_file.read_bytes())
    del data["saved_at"]
    return data


def test_trace_disabled_and_enabled_match_for_sync_async_cold_and_reused_worker(
    tmp_path,
):
    with linked(tmp_path) as m:
        trace, m.trace = m.trace, None
        assert m.write_checkpoint()
        expected = document(m)
        assert not trace.events
        m.trace = trace
        assert m.write_checkpoint() and document(m) == expected
        stages = "prepare stream definitions runtime cross_check validated encode_definitions encode_runtime encode_secrets flush file_sync file_synced prepared"
        write = "publish_wait publish_locked backup backup_replace primary_replace directory_sync published outcome returned"
        sync = points(
            trace, 2, "request reserved pin pinned inline " + stages + " " + write
        )
        assert sync["request"]["entry"] == "sync"
        assert sync["pinned"]["core_serial"] == m.bunch._native_tree.serial
        assert sync["pinned"]["state_version"] == sync["pinned"]["public_revision"]
        assert sync["outcome"]["published"]
        assert sync["flush"]["output_bytes"] == m.checkpoint_file.stat().st_size
        assert sync["prepared"]["tid"] == threading.get_native_id()

        async def run():
            assert await m.write_checkpoint_async()
            assert document(m) == expected
            assert await m.publish_reconciled()
            assert document(m) == expected
            assert await m.stop()

        asyncio.run(run())
        workers = set()
        for n in (3, 4):
            rows = points(
                trace,
                n,
                "request reserved pin pinned admitted queue slot process_pool process_submit pack packed unpack unpacked "
                + stages.replace("stream", "stream index")
                + " process_result ready_to_publish "
                + write,
            )
            assert rows["request"]["entry"] == ("async" if n == 3 else "reconcile")
            assert rows["process_pool"]["cold"] == (n == 3)
            assert rows["packed"]["compressed_bytes"] > 0
            assert rows["prepare"]["pid"] != os.getpid()
            workers.add(rows["prepare"]["pid"])
            assert rows["pack"]["pid"] == rows["published"]["pid"] == os.getpid()
            assert rows["pack"]["tid"] != threading.get_native_id()
            assert rows["published"]["tid"] != threading.get_native_id()
            assert rows["loop_done"]["gap_ns"] > 0
            assert rows["returned"]["success"] and rows["outcome"]["published"]
        assert len(workers) == 1
        assert points(trace, 5, "request inline published outcome returned")["request"][
            "final"
        ]
        secret = expected["secrets"]["job_passwords"]["/f/private_task"]["password"]
        public = json.dumps(trace.snapshot())
        assert (
            secret
            and secret not in public
            and "private_task" not in public
            and str(tmp_path) not in public
        )


def test_registered_local_class_stays_on_worker_thread_and_caller_may_leave(
    tmp_path, monkeypatch
):
    with linked(tmp_path, extension=True) as m:
        started = threading.Event()
        release = threading.Event()
        write = m._publish_prepared

        def delayed(*args):
            started.set()
            assert release.wait(5)
            return write(*args)

        monkeypatch.setattr(m, "_publish_prepared", delayed)

        async def run():
            caller = asyncio.create_task(m.write_checkpoint_async())
            try:
                assert await asyncio.to_thread(started.wait, 5)
                await asyncio.sleep(0.075)
                caller.cancel()
                with pytest.raises(asyncio.CancelledError):
                    await caller
            finally:
                release.set()
            await m._drain_in_flight_write()

        asyncio.run(run())
        assert not m._background_writes and not m._background_reserved
        rows = points(
            m.trace,
            1,
            "request pinned thread_submit prepare prepared loop caller_cancelled published outcome",
        )
        assert rows["prepare"]["pid"] == os.getpid()
        assert rows["prepare"]["tid"] != threading.get_native_id()
        assert "pack" not in rows and "returned" not in rows
        assert rows["outcome"]["published"]


def test_standalone_capture_and_restore_record_real_backup_and_failures(tmp_path):
    path = tmp_path / "state"
    bunch = Bunch()
    bunch.add_flow("f").add_task("t")
    m = CheckpointManager(bunch, path, trace=CheckpointTrace("standalone"))
    assert m.write_checkpoint()
    assert asyncio.run(m.write_checkpoint_async())
    for seq in (1, 2):
        points(
            m.trace,
            seq,
            "request reserved capture encode_document captured publish_wait publish_locked write_temp_file file_sync file_synced replace_checkpoint published outcome returned",
        )
    path.write_bytes(b"{")
    trace = CheckpointTrace("read-back")
    reader = CheckpointManager(Bunch(), path, trace=trace)
    assert reader.restore()
    data = points(
        trace,
        0,
        "request read_candidate read decode read_candidate read decode decoded reconstruct restore_schema restore_definition restore_validate restore_runtime restore_references restore_bindings restore_index reconstructed selected returned",
    )
    assert data["selected"]["source"] == "backup"
    m.backup_file.unlink()
    trace = CheckpointTrace("failed")
    with pytest.raises(CheckpointRestoreError):
        CheckpointManager(Bunch(), path, trace=trace).restore()
    points(trace, 0, "request read_candidate decode raised")


@pytest.mark.parametrize("enabled", [True, False])
def test_worker_validation_refusal_keeps_primary_and_has_no_retry(
    tmp_path, monkeypatch, enabled
):
    with linked(tmp_path) as m:
        if not enabled:
            m.trace = None
        assert m.write_checkpoint()
        raw = m.checkpoint_file.read_bytes()
        store = m.query_scheduler.version_store
        bad = replace(store.pin(), server_state=b"bad")
        monkeypatch.setattr(store, "pin", lambda: bad)
        assert not asyncio.run(m.write_checkpoint_async())
        assert m.checkpoint_failure_reason and m.checkpoint_file.read_bytes() == raw
        if enabled:
            seen = points(
                m.trace,
                2,
                "pinned pack unpack prepare definitions prepare_failed process_result outcome returned",
            )
            assert not seen["outcome"]["published"] and "primary_replace" not in seen


def test_trace_storage_limit_never_changes_outcome(tmp_path):
    with pytest.raises(ValueError):
        CheckpointTrace("")
    with linked(tmp_path) as m:
        m.trace = CheckpointTrace("small", limit=1)
        assert m.write_checkpoint()
        assert m.trace.dropped > 0 and len(m.trace.events) == 1
