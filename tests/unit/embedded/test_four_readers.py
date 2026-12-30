"""Exercise four independently authorized loopback readers during live work."""

from contextlib import ExitStack
from threading import Event

import pytest

import takler as tk


def test_progress_survives_partial_read_disconnect_replace_save_and_export_cancel(
    tmp_path,
):
    started, advance, changed, finish = (Event() for _ in range(4))

    @tk.task(type_id="tests.reader_progress")
    def progress(ctx):
        started.set()
        assert advance.wait(10)
        ctx.meter("progress", 63)
        changed.set()
        assert finish.wait(10)
        return "done"

    live = tk.Flow("live")
    node = live.task("worker", progress).meter("progress")
    for i in range(4):
        live.noop(f"item{i}", after=node)
    idle = tk.Flow("idle")
    idle.noop("obsolete")
    journal = tmp_path / "journal"
    journal.mkdir(mode=0o700)
    with (
        tk.Server(journal=journal, listen="127.0.0.1:0") as server,
        server.connect() as api,
        ExitStack() as stack,
    ):
        stack.callback(finish.set)
        stack.callback(advance.set)
        old = api.load(idle)
        job = server.begin(server.load(live))
        assert started.wait(5)
        # Freeze the minute clock while comparing independently issued stamps.
        # A started flow can publish a runtime change at every UTC minute.
        server.halt()
        run = job.handle

        def open_reader(scope):
            token = stack.enter_context(api.watch(scope)).token
            return stack.enter_context(tk.read_watch(server.address, token=token))

        slow, resume, fast, retired = (open_reader(h) for h in (run, run, run, old))
        first = slow.poll()
        prefix = first.page(limit=3)
        assert len(prefix["rows"]) == prefix["next"] == 3
        old_view = stack.enter_context(api.snapshot(run))
        assert first.stamp == old_view.stamp
        resumed = resume.poll()
        cache = {row["path"]: row for row in resumed}
        cursor = resumed.ack()
        key = resume.token
        resume.close()

        def update(reader, expected):
            current = reader.poll()
            assert current.detail(node)["runtime"]["meters"]["progress"] == expected
            with pytest.raises(RuntimeError, match="outside"):
                current.detail("/idle/obsolete")
            rows = {row["path"]: row for row in current}
            current.ack()
            return rows

        assert update(fast, 0) == cache
        initial = retired.poll()
        assert [r["path"] for r in initial] == ["/idle", "/idle/obsolete"]
        initial.ack()
        with (
            api.export(run) as stream,
            tk.read_export(server.address, token=stream.token) as peer,
        ):
            assert peer.chunk()["stamp"] == old_view.stamp
            cut = server.checkpoint(wait=False)
            server.restart()
            advance.set()
            assert changed.wait(5)
            assert node.path in update(fast, 63)
            replacement = tk.Flow("idle")
            replacement.noop("new")
            now = api.load(replacement, replace=old)
            stream.cancel()
            with pytest.raises(RuntimeError, match="unavailable"):
                peer.chunk()
            server.wait_checkpoint(cut["generation"], timeout=5)
        with pytest.raises(tk.WatchReset, match="scope_changed"):
            retired.poll()
        with api.snapshot(now) as view:
            assert [row["path"] for row in view] == ["/idle", "/idle/new"]

        with tk.read_watch(server.address, token=key, after=cursor) as again:
            cache.update(update(again, 63))
            with api.snapshot(run) as snapshot:
                assert cache == {row["path"]: row for row in snapshot}
            finish.set()
            job.wait(5).raise_for_status()
            server.halt()
            assert first.page(limit=3) == prefix
            assert prefix["rows"] + first.page(start=3, limit=3)["rows"] == list(
                old_view
            )
            assert first.detail(node)["runtime"]["meters"]["progress"] == 0
            first.ack()
            cache.update(update(again, 63))
            for reader in (slow, fast):
                changes = update(reader, 63)
                assert changes[node.path]["state"] == "complete"
            with api.snapshot(run) as current:
                assert cache == {row["path"]: row for row in current}
                assert all(row["state"] == "complete" for row in cache.values())
            assert all(reader.poll() is None for reader in [slow, fast, again])
        stack.close()
        status = server.status()
        assert (
            status["watches"]["pinned"]
            == status["snapshots"]["pinned"]
            == status["inflight"]
            == 0
        )
