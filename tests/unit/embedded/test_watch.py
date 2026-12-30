"""Compare each installed watch batch with a separately captured snapshot."""

import time

from hypothesis import given, settings, strategies as st
import pytest

import takler as tk


def tree(name, count=4):
    flow = tk.Flow(name).parameter("city", "A").parameter("other", "hidden")
    for i in range(count):
        flow.noop(f"n{i}").event("gate")
    return flow


def installed(batch):
    return {row["path"]: row for row in batch}


def test_delegation_reconnect_and_acknowledgement_loss(monkeypatch):
    with tk.Server(listen="127.0.0.1:0") as s, s.connect() as client:
        aa = client.load(tree("aa"))
        a = client.load(tree("a"))
        with client.watch(a, parameters=["city"]) as owner, client.watch(a) as peer:
            token = owner.token
            with tk.read_watch(s.address, token=token) as detached:
                first = detached.poll()
                partial = first.page(limit=2)
                assert first.initial and partial["next"] == 2
                assert "hidden" not in str(first.detail("/a/n1"))
                with pytest.raises(RuntimeError, match="outside"):
                    first.detail("/aa/n1")
            client.suspend("/aa/n1", expected=aa)
            client.suspend("/a/n3", expected=a)
            client.set_parameter("/a", "city", "B", expected=a)
            with tk.read_watch(s.address, token=token) as again:
                baseline = again.poll()
                assert baseline.id == first.id and baseline.page(limit=2) == partial
                assert (
                    baseline.detail("/a/n1")["parameters"][1]["user"][0]["value"] == "A"
                )
                rows = partial["rows"] + [
                    r
                    for p in baseline.pages(start=partial["next"], limit=2)
                    for r in p["rows"]
                ]
                assert rows == list(baseline) and len(rows) == 5
                cursor = baseline.ack()
            with tk.read_watch(s.address, token=token, after=cursor) as reader:
                update = reader.poll()
                assert not update.initial and update.changed == 2
                assert update.stamp["revision"] > baseline.stamp["revision"]
                page = update.page()
                assert [r["path"] for r in page["rows"]] == ["/a", "/a/n3"]
                assert "parameters" in page["hints"][0]["fields"]
                assert (
                    update.detail("/a/n1")["parameters"][1]["user"][0]["value"] == "B"
                )
                assert list(peer.poll()) == rows
                with pytest.raises(RuntimeError, match="position"):
                    peer.ack(update.id)
                client.resume("/a/n3", expected=a)
                assert reader.poll().page() == page
                raw = reader._read

                def lose_ack(key, request):
                    raw(key, request)
                    raise TimeoutError("lost")

                with monkeypatch.context() as mp, pytest.raises(TimeoutError):
                    mp.setattr(reader, "_read", lose_ack)
                    update.ack()
                assert reader.cursor == cursor
            with tk.read_watch(s.address, token=token, after=cursor) as resumed:
                with pytest.raises(RuntimeError, match="position"):
                    resumed.poll()
                assert resumed.ack(update.id) == update.id
                next_batch = resumed.poll()
                assert not next_batch.page()["rows"][0]["suspended"]
                assert resumed.ack(update.id) == update.id
                assert resumed.poll().id == next_batch.id
                next_batch.ack()
                assert resumed.poll() is None
                with pytest.raises(RuntimeError, match="position"):
                    resumed.ack(cursor)
            with tk.connect(s.address, token=token) as invalid:
                with pytest.raises(RuntimeError, match="denied"):
                    invalid.halt()
            with pytest.raises(RuntimeError, match="denied"):
                tk.read_snapshot(s.address, token=token)
        assert s.status()["watches"]["history"] is None
        with (
            tk.read_watch(s.address, token=token) as stale,
            pytest.raises(tk.WatchReset),
        ):
            stale.poll()


def test_independent_overflow_replacement_revocation_and_expiry():
    with tk.Server(listen="127.0.0.1:0") as s:
        a = s.load(tree("a"))
        b = s.load(tree("b"))
        with (
            s.watch(a, max_paths=1) as slow,
            s.watch(b) as scoped,
            s.watch() as all_flows,
            s.watch(a) as fast,
        ):
            with pytest.raises(RuntimeError, match="capacity"):
                s.watch(a)
            slow.poll().ack()
            fast.poll().ack()
            all_flows.poll().ack()
            original = scoped.poll()
            for i in (1, 2):
                s.suspend(f"/a/n{i}", expected=a)
            with pytest.raises(tk.WatchReset, match="too_many_paths"):
                slow.poll()
            assert fast.poll().changed == 2
            h = s.load(tree("a", 2), replace=a)
            with pytest.raises(tk.WatchReset, match="scope_changed"):
                fast.poll()
            assert scoped.poll().id == original.id
            original.ack()
            assert scoped.poll() is None
            with pytest.raises(tk.WatchReset, match="structure"):
                all_flows.poll()
            with tk.read_watch(s.address, token=scoped.token) as read:
                s.rotate_token()
                with pytest.raises(tk.WatchReset, match="unavailable"):
                    read.poll()
        assert s.status()["watches"]["pinned"] == 0
        with s.watch(h, ttl=0.01) as client:
            time.sleep(0.02)
            with pytest.raises(tk.WatchReset, match="unavailable"):
                client.poll()
        with pytest.raises(RuntimeError, match="stale"):
            s.watch(a)
        for bad in (
            {"ttl": 0},
            {"ttl": 3601},
            {"max_paths": False},
            {"max_paths": 32769},
        ):
            with pytest.raises(ValueError):
                s.watch(**bad)


@settings(max_examples=25, deadline=None)
@given(
    st.lists(
        st.tuples(st.integers(0, 3), st.booleans(), st.booleans()),
        min_size=1,
        max_size=45,
    )
)
def test_merged_deltas_equal_independent_full_captures(edits):
    with tk.Server() as s:
        handle = s.load(tree("a"))
        with s.watch(handle) as reader:
            baseline = reader.poll()
            cache = installed(baseline)
            baseline.ack()
            for i, (index, paused, consume) in enumerate(edits):
                (s.suspend if paused else s.resume)(f"/a/n{index}", expected=handle)
                if not consume and i + 1 < len(edits):
                    continue
                batch = reader.poll()
                if batch:
                    cache.update(installed(batch))
                    batch.ack()
                with s.snapshot(handle) as snapshot:
                    assert cache == installed(snapshot)
                    if batch:
                        assert batch.stamp == snapshot.stamp
                assert reader.poll() is None


def test_observations_and_terminal_changes_survive_a_reader_pause(tmp_path):
    journal = tmp_path / "owner"
    journal.mkdir(mode=0o700)
    with tk.Server(journal=journal) as s:
        f = tk.Flow("test").event("go")
        node = f.noop("work").when("/test:go == set")
        h = s.load(f)
        with s.watch() as reader:
            token = reader.token
            baseline = reader.poll()
            cache = installed(baseline)
            baseline.ack()
            run = s.begin(h)
            deadline = time.monotonic() + 4
            while s.inspect(node)["observation"] is None:
                assert time.monotonic() < deadline
            waiting = reader.poll()
            assert waiting.stamp["observation"] > baseline.stamp["observation"]
            assert waiting.detail(node)["runtime"]["waiting_for"] == "dependency"
            held = installed(waiting)
            s.event(f, "go")
            run.wait(5).raise_for_status()
            # Stop further calendar publications while checking the exact ack count.
            s.halt()
            s.checkpoint()
            assert installed(waiting) == held
            cache.update(held)
            waiting.ack()
            after = reader.poll()
            cache.update(installed(after))
            assert after.detail(node)["runtime"]["state"] == "complete"
            after.ack()
            with s.snapshot() as current:
                assert cache == installed(current)
            assert reader.poll() is None
            assert s.diagnostics()["writer"]["watch_acks"]["count"] == 3
    assert all(
        token.encode() not in path.read_bytes()
        for path in journal.iterdir()
        if path.is_file()
    )
    with tk.Server(journal=journal, recover=True, listen="127.0.0.1:0") as s:
        with tk.read_watch(s.address, token=token) as old, pytest.raises(tk.WatchReset):
            old.poll()
        with s.watch() as fresh:
            assert installed(fresh.poll()) == cache
