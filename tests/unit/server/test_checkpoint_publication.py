"""Exercise real candidates, including failures after a successful rename."""

import asyncio
from contextlib import contextmanager
import errno
from hashlib import sha256
import json
import os
import socket
import stat
import threading

import pytest

from takler.core import Bunch, HaltCause, Task
from takler.serialization import NodeRegistration, builtin_registry
from takler.serialization.registry import using_registry
from takler.serialization.version import StateVersion
from takler.server import TaklerServer, checkpoint as cp
from takler.server.scheduler import Scheduler


def modes(*kinds):
    """Exercise the extra preparation policy only on paths it can change."""
    return [(k, "python") for k in kinds] + [
        (k, "reuse") for k in kinds if k in ("process", "sync")
    ]


@contextmanager
def writer(root, kind="sync", validation="python"):
    registry = builtin_registry()
    if kind == "thread":

        class Local(Task):
            pass

        registry.register(NodeRegistration("local.task", Local, "task"))
    with using_registry(registry):
        b = Bunch()
        f = b.add_flow("f")
        t = f.add_task("t")
        t.add_meter("m", 0, 10)
        f.add_task("idle1")
        f.add_task("idle2")
        f.begin()
        assert t.run()
        scheduler = Scheduler(b) if kind not in ("compat", "compat_async") else None
        m = cp.CheckpointManager(
            b, root / "state", trace=cp.CheckpointTrace("fault"), validation=validation
        )
        if scheduler:
            m.query_scheduler = scheduler
            scheduler.checkpoint_manager = m
        try:
            yield m, t
        finally:
            if m._background_pool:
                m._background_pool.shutdown(wait=True, cancel_futures=True)
            if scheduler:
                scheduler.query_service.close()
            assert not m._temporary_fds


def seeded(m, t):
    assert m.write_checkpoint()
    t.set_meter("m", 1)
    assert m.write_checkpoint()
    t.set_meter("m", 2)
    if m.validation == "reuse":
        events = [row for row in m.trace.events if row["stage"] == "validated"]
        assert len(events) == 2 and all(
            e["validation"] == "reuse" and e["reused_rows"] >= 1 for e in events
        )
    return (
        m.checkpoint_file.read_bytes(),
        m.backup_file.read_bytes(),
        m.last_checkpoint_at,
    )


def recovery(path, expected, value):
    b = Bunch()
    digest = sha256(expected).hexdigest()
    recovered = cp.CheckpointManager(
        b, path, expect_recovery=True, expected_sha256=digest
    )
    assert recovered.restore() and recovered.recovery_source.sha256 == digest
    assert b.find_node("/f/t").find_meter("m").value == value
    assert (
        b.find_node("/f/t").job_password
        == json.loads(expected)["secrets"]["job_passwords"]["/f/t"]["password"]
    )
    assert HaltCause.recovery in b.server_state.halt_causes
    return recovered


def fail(*args, **kwargs):
    raise OSError(errno.ENOSPC, "private-job-secret")


@pytest.mark.parametrize(
    "kind,validation", modes("compat", "compat_async", "sync", "thread", "process")
)
@pytest.mark.parametrize(
    "stage", ["backup", "replace_backup", "replace_checkpoint", "directory"]
)
def test_check_both_candidates_after_publication_failure(
    tmp_path, monkeypatch, kind, stage, capfd, validation
):
    with writer(tmp_path, kind, validation) as (m, t):
        main, backup, last = seeded(m, t)
        candidate = []
        original = m._replace_checkpoint

        def attempt(path):
            candidate.append(path.read_bytes())
            if stage == "replace_checkpoint":
                fail()
            original(path)

        with monkeypatch.context() as patches:
            patches.setattr(m, "_replace_checkpoint", attempt)
            if stage == "backup":
                patches.setattr(os, "link", fail)
                patches.setattr(cp.shutil, "copyfileobj", fail)
            if stage == "replace_backup":
                patches.setattr(m, "_replace_backup", fail)
            if stage == "directory":
                sync = os.fsync

                def fsync(fd):
                    if stat.S_ISDIR(os.fstat(fd).st_mode):
                        fail()
                    sync(fd)

                patches.setattr(os, "fsync", fsync)
            result = (
                m.write_checkpoint()
                if kind in ("sync", "compat")
                else asyncio.run(m.write_checkpoint_async())
            )
        assert (
            not result
            and m._last_success_sequence == 2
            and m.last_checkpoint_at == last
        )
        assert m.checkpoint_failure_reason == "storage full"
        assert HaltCause.checkpoint_failure in m.bunch.server_state.halt_causes
        assert not list(tmp_path.glob("*.tmp.*"))
        assert not any(
            x["stage"] == "published" and x["sequence"] == 3 for x in m.trace.events
        )
        on_disk = candidate[0] if stage == "directory" else main
        assert m.checkpoint_file.read_bytes() == on_disk
        assert m.backup_file.read_bytes() == (
            backup if stage in ("backup", "replace_backup") else main
        )
        recovered = recovery(
            m.checkpoint_file, on_disk, 2 if stage == "directory" else 1
        )
        assert recovered.recovery_source.source == "primary"
        assert recovered.write_checkpoint()
        assert HaltCause.recovery in recovered.bunch.server_state.halt_causes
        captured = capfd.readouterr()
        assert "private-job-secret" not in captured.err + captured.out
        assert t.job_password not in captured.err + captured.out


@pytest.mark.parametrize("kind,validation", modes("compat", "sync", "thread"))
@pytest.mark.parametrize("stage", ["permission", "partial", "file_sync"])
def test_failed_temporary_file_never_replaces_a_candidate(
    tmp_path, monkeypatch, kind, stage, validation
):
    with writer(tmp_path, kind, validation) as (m, t):
        main, backup, last = seeded(m, t)
        if stage == "permission":

            def refuse(path):
                raise PermissionError(errno.EACCES, "denied")

            monkeypatch.setattr(m, "_create_temp", refuse)
        elif stage == "file_sync":
            monkeypatch.setattr(os, "fsync", fail)
        elif kind == "compat":

            def partial(path, payload):
                with m._open_restricted(path, "w") as stream:
                    stream.write(payload[:17])
                    fail()

            monkeypatch.setattr(m, "_write_temp_file", partial)
        else:

            def partial(self, write, **kwargs):
                write('{"format_version":')
                fail()

            monkeypatch.setattr(StateVersion, "checkpoint_stream", partial)
        assert not (
            asyncio.run(m.write_checkpoint_async())
            if kind == "thread"
            else m.write_checkpoint()
        )
        assert (
            m.checkpoint_file.read_bytes() == main
            and m.backup_file.read_bytes() == backup
        )
        assert m.last_checkpoint_at == last
        assert m.checkpoint_failure_reason == (
            "permission denied" if stage == "permission" else "storage full"
        )
        assert not list(tmp_path.glob("*.tmp.*"))
        recovery(m.checkpoint_file, main, 1)


@pytest.mark.parametrize(
    "kind,validation", modes("compat", "process", "thread", "sync")
)
@pytest.mark.parametrize("side", ["main", "backup"])
def test_unowned_temporary_files_survive_both_failure_paths(
    tmp_path, monkeypatch, kind, side, validation
):
    with writer(tmp_path, kind, validation) as (m, t):
        main, backup, _ = seeded(m, t)
        target = tmp_path / "unrelated"
        target.write_bytes(b"untouched")
        path = m._temp_path(m.checkpoint_file if side == "main" else m.backup_file)
        if side == "main" and kind != "compat":
            monkeypatch.setattr(m, "_prepared_path", lambda *_: path)
        if side == "main":
            path.symlink_to(target)
        else:
            os.link(target, path)
        assert not (
            m.write_checkpoint()
            if kind in ("compat", "sync")
            else asyncio.run(m.write_checkpoint_async())
        )
        assert target.read_bytes() == path.read_bytes() == b"untouched"
        assert path.is_symlink() == (side == "main")
        assert (
            m.checkpoint_file.read_bytes() == main
            and m.backup_file.read_bytes() == backup
        )


def test_cleanup_and_rename_reject_substituted_inode(tmp_path, monkeypatch):
    with writer(tmp_path) as (m, t):
        main, backup, _ = seeded(m, t)
        publish = m._publish_prepared

        def changed(seq, path):
            path.unlink()
            path.write_text("not created by the writer")
            return publish(seq, path)

        monkeypatch.setattr(m, "_publish_prepared", changed)
        assert not m.write_checkpoint()
        assert next(tmp_path.glob("*.tmp.*")).read_text() == "not created by the writer"
        assert m.checkpoint_file.read_bytes() == main
        assert m.backup_file.read_bytes() in (main, backup)


def test_bad_primary_never_rotates_over_only_good_backup(tmp_path, monkeypatch):
    with writer(tmp_path) as (m, t):
        _, backup, _ = seeded(m, t)
        m.checkpoint_file.write_bytes(b"broken")
        recovered = recovery(m.checkpoint_file, backup, 0)
        assert recovered.recovery_source.source == "backup"
        with monkeypatch.context() as patch:
            patch.setattr(recovered, "_replace_checkpoint", fail)
            assert not recovered.write_checkpoint()
        assert recovered.backup_file.read_bytes() == backup
        assert recovered.checkpoint_file.read_bytes() == b"broken"
        assert recovered.write_checkpoint()
        assert recovered.backup_file.read_bytes() == backup
        assert recovered.bunch.server_state.halt_causes == [HaltCause.recovery]


def partial_worker(bundle, saved_at, destination):
    # This runs in the real spawned worker. The parent must not mistake a
    # half-written file for either a completed preparation or an idle slot.
    import time

    path = destination.path
    path.write_bytes(b"incomplete")
    (path.parent / "started").write_text(str(os.getpid()))
    if (path.parent / "stall").exists():
        time.sleep(30)
    os._exit(17)


@pytest.mark.parametrize("timeout", [False, True])
@pytest.mark.parametrize("validation", ["python", "reuse"])
def test_dead_or_timed_out_process_releases_slot_and_next_worker_recovers(
    tmp_path, monkeypatch, timeout, validation
):
    async def run(m):
        with monkeypatch.context() as patch:
            patch.setattr(cp, "_prepare_observed", partial_worker)
            if timeout:
                (tmp_path / "stall").touch()
                patch.setattr(cp, "MAX_BACKGROUND_SECONDS", 3)
            assert not await m.write_checkpoint_async()
        pid = int((tmp_path / "started").read_text())
        assert pid != os.getpid()
        assert (
            not m._background_reserved
            and not m._background_writes
            and not m._temporary_fds
        )
        assert m._background_pool is None
        assert m.checkpoint_failure_reason == (
            "resource exhausted" if timeout else "storage I/O error"
        )
        assert m.checkpoint_file.read_bytes() == before and not list(
            tmp_path.glob("*.tmp.*")
        )
        assert await m.write_checkpoint_async()
        assert not m.checkpoint_failure_reason and m.backup_file.read_bytes() == before
        prepare = next(
            e for e in m.trace.events if e["sequence"] == 4 and e["stage"] == "prepare"
        )
        assert prepare["pid"] not in (pid, os.getpid())
        recovery(m.checkpoint_file, m.checkpoint_file.read_bytes(), 2)

    with writer(tmp_path, validation=validation) as (m, t):
        before, _, _ = seeded(m, t)
        asyncio.run(run(m))


@pytest.mark.parametrize("delta", [-1, 0, 1])
@pytest.mark.parametrize("kind,validation", modes("compat", "sync", "process"))
def test_output_budget_at_byte_boundary(tmp_path, monkeypatch, kind, delta, validation):
    with writer(tmp_path, kind, validation) as (m, _):
        assert m.write_checkpoint()
        before = m.checkpoint_file.read_bytes()
        monkeypatch.setattr(cp, "MAX_CHECKPOINT_OUTPUT_BYTES", len(before) + delta)
        ok = (
            asyncio.run(m.write_checkpoint_async())
            if kind == "process"
            else m.write_checkpoint()
        )
        assert ok == (delta >= 0)
        if not ok:
            assert (
                m.checkpoint_file.read_bytes() == before and not m.backup_file.exists()
            )
            assert m.checkpoint_failure_reason == "resource exhausted"
        else:
            assert (
                m.backup_file.read_bytes() == before
                and m.checkpoint_file.stat().st_size == len(before)
            )


@pytest.mark.parametrize("delta", [-1, 0, 1])
@pytest.mark.parametrize("kind,validation", modes("thread", "process"))
def test_reservation_budget_rejects_only_overflow(
    tmp_path, monkeypatch, delta, kind, validation
):
    with writer(tmp_path, kind, validation) as (m, t):
        before, _, _ = seeded(m, t)
        version = m.query_scheduler.version_store.pin()
        limit = (version.retained_bytes * 5 + 1) // 2
        monkeypatch.setattr(cp, "MAX_BACKGROUND_BYTES", limit + delta)
        assert asyncio.run(m.write_checkpoint_async()) == (delta >= 0)
        assert m._background_reserved == 0
        if delta < 0:
            assert (
                m.checkpoint_file.read_bytes() == before
                and m.checkpoint_failure_reason == "resource exhausted"
            )
        else:
            assert m.backup_file.read_bytes() == before


@pytest.mark.parametrize("kind,validation", modes("thread", "process"))
def test_queue_limit_supersedes_all_earlier_unpublished_results(
    tmp_path, monkeypatch, kind, validation
):
    with writer(tmp_path, kind, validation) as (m, t):
        before, backup, last = seeded(m, t)
        entered = threading.Event()
        release = threading.Event()
        target, name = (
            (cp, "_prepare_fixed_version")
            if kind == "thread"
            else (m, "_reserve_destination")
        )
        prepare = getattr(target, name)

        def block(*args):
            entered.set()
            assert release.wait(8)
            return prepare(*args)

        monkeypatch.setattr(target, name, block)

        async def run():
            tasks = [asyncio.create_task(m.write_checkpoint_async()) for _ in range(3)]
            try:
                assert await asyncio.to_thread(entered.wait, 5)
                assert len(m._background_writes) == 3 and m._background_reserved > 0
                assert not await m.write_checkpoint_async()
                assert m.checkpoint_failure_reason == "resource exhausted"
            finally:
                release.set()
            assert await asyncio.gather(*tasks) == [False] * 3

        asyncio.run(run())
        assert (before, backup, last) == (
            m.checkpoint_file.read_bytes(),
            m.backup_file.read_bytes(),
            m.last_checkpoint_at,
        )
        assert (
            not m._background_reserved
            and not m._background_writes
            and m._last_outcome_sequence == 6
        )
        assert m.checkpoint_failure_reason == "resource exhausted"


@pytest.mark.parametrize("success", [True, False])
@pytest.mark.parametrize("kind,validation", modes("thread", "process"))
def test_old_preparation_cannot_replace_new_success_or_clear_new_failure(
    tmp_path, monkeypatch, success, kind, validation
):
    with writer(tmp_path, kind, validation) as (m, t):
        main, backup, last = seeded(m, t)
        entered = threading.Event()
        release = threading.Event()
        publish = m._publish_prepared

        def delayed(seq, path):
            if seq == 3:
                entered.set()
                assert release.wait(8)
            return publish(seq, path)

        monkeypatch.setattr(m, "_publish_prepared", delayed)

        async def run():
            earlier = asyncio.create_task(m.write_checkpoint_async())
            try:
                assert await asyncio.to_thread(entered.wait, 5)
                t.set_meter("m", 3)
                if not success:
                    monkeypatch.setattr(m, "_create_temp", fail)
                assert m.write_checkpoint() == success
            finally:
                release.set()
            assert (await earlier) == success

        asyncio.run(run())
        event = next(
            x for x in m.trace.events if x["stage"] == "outcome" and x["sequence"] == 3
        )
        assert (
            not event["published"]
            and event["success"] == success
            and m._last_outcome_sequence == 4
        )
        if success:
            assert m._last_success_sequence == 4 and m.backup_file.read_bytes() == main
            recovery(m.checkpoint_file, m.checkpoint_file.read_bytes(), 3)
        else:
            assert (
                m.checkpoint_failure_reason == "storage full"
                and last == m.last_checkpoint_at
            )
            assert (
                m.checkpoint_file.read_bytes() == main
                and m.backup_file.read_bytes() == backup
            )


@pytest.mark.parametrize("kind,validation", modes("thread", "compat_async", "process"))
def test_shutdown_waits_for_cancelled_caller_and_does_not_publish_late_extension(
    tmp_path, monkeypatch, kind, validation
):
    with writer(tmp_path, kind, validation) as (m, t):
        before, _, last = seeded(m, t)
        entered = threading.Event()
        release = threading.Event()
        if kind == "thread":
            original = cp._prepare_fixed_version
            monkeypatch.setattr(cp, "MAX_BACKGROUND_SECONDS", 0.0000001)
        elif kind == "process":
            original = m._publish_prepared
        else:
            original = m._write_temp_file

        def delayed(*args):
            if kind == "process":
                if args[0] == 3:
                    entered.set()
                    assert release.wait(8)
                return original(*args)
            result = original(*args)
            if threading.current_thread() is not threading.main_thread():
                entered.set()
                assert release.wait(8)
            return result

        if kind == "thread":
            monkeypatch.setattr(cp, "_prepare_fixed_version", delayed)
        elif kind == "process":
            monkeypatch.setattr(m, "_publish_prepared", delayed)
        else:
            monkeypatch.setattr(m, "_write_temp_file", delayed)

        async def run():
            caller = asyncio.create_task(m.write_checkpoint_async())
            try:
                assert await asyncio.to_thread(entered.wait, 5)
                caller.cancel()
                with pytest.raises(asyncio.CancelledError):
                    await caller
                t.set_meter("m", 3)
                drain = asyncio.create_task(m.stop())
                await asyncio.sleep(0)
                assert not drain.done() and m._background_writes and m._stopping
                assert not await m.write_checkpoint_async() and m._next_sequence == 3
                assert m.last_checkpoint_at == last
            finally:
                release.set()
            assert await drain

        asyncio.run(run())
        assert m._last_success_sequence == 4 and not m._background_writes
        outcome = next(
            x for x in m.trace.events if x["sequence"] == 3 and x["stage"] == "outcome"
        )
        assert outcome["published"] == (kind != "thread")
        if kind == "thread":
            assert m.backup_file.read_bytes() == before and not m._background_reserved
        else:
            assert json.loads(m.backup_file.read_bytes())["runtime"]["nodes"]["/f/t"][
                "meter_values"
            ] == {"m": 2}
        recovery(m.checkpoint_file, m.checkpoint_file.read_bytes(), 3)


def test_new_failure_while_older_writer_is_copying_does_not_replace_either_file(
    tmp_path, monkeypatch
):
    with writer(tmp_path, "thread") as (m, t):
        before, backup, last = seeded(m, t)
        copied = threading.Event()
        resume = threading.Event()
        copy = m._copy_to_backup_temp

        def block(path):
            copy(path)
            copied.set()
            assert resume.wait(10)

        monkeypatch.setattr(m, "_copy_to_backup_temp", block)

        async def run():
            old = asyncio.create_task(m.write_checkpoint_async())
            try:
                assert await asyncio.to_thread(copied.wait, 5)
                monkeypatch.setattr(cp, "MAX_BACKGROUND_BYTES", 0)
                assert not await m.write_checkpoint_async()
                assert m.checkpoint_failure_reason == "resource exhausted"
            finally:
                resume.set()
            assert not await old

        asyncio.run(run())
        assert m.checkpoint_failure_reason == "resource exhausted"
        assert (before, backup, last) == (
            m.checkpoint_file.read_bytes(),
            m.backup_file.read_bytes(),
            m.last_checkpoint_at,
        )


@pytest.mark.parametrize("fail_final", [False, True])
@pytest.mark.parametrize("validation", ["python", "reuse"])
def test_real_shutdown_drains_periodic_and_manual_writes_and_reports_the_final_result(
    tmp_path, monkeypatch, fail_final, validation
):
    async def run():
        server = TaklerServer(
            host="127.0.0.1", port=0, checkpoint_file=tmp_path / "server"
        )
        m = server.checkpoint_manager
        m.validation = cp.CheckpointValidation(validation)
        m.interval = 0.01
        m.trace = cp.CheckpointTrace("stop")
        started = threading.Event()
        finish = threading.Event()
        publish = m._publish_prepared
        replace = m._replace_checkpoint

        def pause(seq, path):
            if seq == 1:
                started.set()
                assert finish.wait(15)
            return publish(seq, path)

        def install(path):
            if threading.current_thread() is threading.main_thread() and fail_final:
                fail()
            replace(path)

        monkeypatch.setattr(m, "_publish_prepared", pause)
        monkeypatch.setattr(m, "_replace_checkpoint", install)
        await server.start()
        port = server.grpc_transport.port
        assert port > 0
        try:
            assert await asyncio.to_thread(started.wait, 10)
            manual = asyncio.create_task(m.write_checkpoint_async())
            async with asyncio.timeout(5):
                while len(m._background_writes) != 2:
                    await asyncio.sleep(0.001)
            stop = asyncio.create_task(server.stop())
            async with asyncio.timeout(5):
                while not m._stopping:
                    await asyncio.sleep(0.001)
            assert not manual.done() and not stop.done()
            assert not await m.write_checkpoint_async() and m._next_sequence == 2
        finally:
            finish.set()
            await server.stop()
        await stop
        assert await manual
        assert server.shutdown_checkpoint_ok is not fail_final
        assert (
            not m._background_writes
            and not m._temporary_fds
            and m._background_pool is None
        )
        assert m._last_success_sequence == (2 if fail_final else 3)
        assert m._last_outcome_sequence == 3
        assert [r["sequence"] for r in m.trace.events if r["stage"] == "published"] == (
            [1, 2] if fail_final else [1, 2, 3]
        )
        raw = json.loads(m.checkpoint_file.read_bytes())
        assert raw["saved_at"] == m.last_checkpoint_at
        assert cp.CheckpointManager(
            Bunch(), m.checkpoint_file, expect_recovery=True
        ).restore()
        with socket.socket() as sock:
            sock.settimeout(1)
            assert sock.connect_ex(("127.0.0.1", port)) != 0

    asyncio.run(run())
