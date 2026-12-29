"""An immutable public projection, shared without management privileges."""

import time

import pytest
import takler as tk


def definition(name, size):
    flow = tk.Flow(name).parameter("SENSITIVE", "not-for-the-reader")
    for index in range(size):
        flow.noop(f"t{index}")
    return flow


@pytest.mark.parametrize("local", [True, False])
def test_pinned_pages_remain_consistent_through_execution_and_replacement(local):
    with (
        tk.Server(workers=0, listen="127.0.0.1:0") as server,
        server.connect() as remote,
    ):
        client = server if local else remote
        with client.snapshot() as empty:
            assert list(empty) == []
            assert empty.page()["next"] is None
        handle = client.load(definition("a", 600))
        client.load(definition("ab", 1))
        with client.snapshot(handle) as old:
            expected = old.stamp
            first = old.page(limit=51)
            assert first["next"] == 51 and len(first["rows"]) == 51
            first["stamp"]["scope"]["path"] = "/other"
            first["rows"].clear()
            assert old.stamp == expected
            assert len(old.page(limit=51)["rows"]) == 51
            initial = list(old)
            assert len(initial) == 601
            assert initial[0]["path"] == "/a"
            assert "not-for-the-reader" not in str(initial)
            assert all(
                r["path"] == "/a" or r["path"].startswith("/a/") for r in initial
            )
            run = client.begin(handle)
            run.wait(timeout=5).raise_for_status()
            with pytest.raises(RuntimeError, match="stale"):
                client.snapshot(handle)
            with client.snapshot(run.handle) as current:
                assert current.stamp["revision"] > expected["revision"]
                assert all(r["state"] == "complete" for r in current)
                assert list(old) == initial
                new_handle = client.load(definition("a", 2), replace=run.handle)
                assert len(list(current)) == 601
                assert current.page(600)["rows"][0]["path"] == "/a/t599"
                with client.snapshot(new_handle) as fresh:
                    assert len(list(fresh)) == 3
            assert old.stamp == expected
            assert list(old) == initial
        old.close()
        with pytest.raises(RuntimeError, match="closed"):
            old.page()
        with client.snapshot() as all_flows:
            assert len(list(all_flows)) == 5
        assert server.status()["snapshots"]["pinned"] == 0


def test_detached_reader_can_reconnect_and_resume_only_the_requested_flow():
    with tk.Server(workers=0, listen="127.0.0.1:0") as server:
        flow = definition("weather", 15)
        handle = server.load(flow)
        server.load(definition("weather2", 3))
        with server.snapshot(handle) as lease:
            token = lease.token
            assert token != server.token and token not in repr(lease)
            with tk.read_snapshot(server.address, token=token) as reader:
                assert isinstance(reader, tk.Snapshot)
                assert reader.stamp == lease.stamp
                part = reader.page(limit=3)
                assert part["rows"] == list(lease)[:3]
                assert not hasattr(reader, "load")
            with pytest.raises(RuntimeError, match="closed"):
                reader.page()
            with tk.connect(server.address, token=token) as invalid:
                with pytest.raises(RuntimeError, match="denied"):
                    invalid.halt()
            assert server.status()["running"]
            with pytest.raises(RuntimeError, match="denied"):
                tk.read_snapshot(server.address, token=server.token)
            other = tk.read_snapshot(server.address, token=token)
            pages = list(other.pages(start=part["next"], limit=5))
            assert [r for page in pages for r in page["rows"]] == list(lease)[3:]
            assert pages[-1]["next"] is None
            assert token not in str(pages)
            assert token not in str(server.status())
            with pytest.raises(RuntimeError):
                other.page(16, 1)
        with pytest.raises(RuntimeError):
            other.page()
        with pytest.raises(RuntimeError):
            tk.read_snapshot(server.address, token=token)


def test_capacity_refuses_a_fifth_view_without_preventing_writes():
    with tk.Server(workers=0) as server:
        handle = server.load(definition("run", 4))
        leases = [server.snapshot() for _ in range(4)]
        try:
            assert server.status()["snapshots"]["active"] == 4
            with pytest.raises(RuntimeError, match="capacity"):
                server.snapshot(handle)
            run = server.begin(handle)
            run.wait(timeout=3).raise_for_status()
            assert all(row["state"] == "unknown" for row in leases[0])
            leases[0].close()
            with server.snapshot() as new:
                assert all(row["state"] == "complete" for row in new)
        finally:
            for view in leases:
                view.close()
        assert server.status()["snapshots"]["pinned"] == 0


def test_expired_lease_requires_a_new_capture_and_never_serves_a_later_revision():
    with tk.Server(workers=0) as server:
        expired = server.snapshot(ttl=0.01)
        time.sleep(0.02)
        server.load(definition("new", 1))
        with pytest.raises(RuntimeError, match="unavailable"):
            expired.page()
        assert server.status()["snapshots"]["active"] == 0
        expired.close()
        with server.snapshot() as current:
            assert current.stamp != expired.stamp and len(list(current)) == 2


def test_invalid_bounds_failed_capture_and_partial_iteration_do_not_leak_views():
    with tk.Server(workers=0) as server:
        for ttl in [0, -1, 61, True, float("nan"), float("inf")]:
            with pytest.raises(ValueError):
                server.snapshot(ttl=ttl)
        with pytest.raises(TypeError):
            server.snapshot("/a")
        with pytest.raises(RuntimeError, match="stale"):
            server.snapshot(tk.Handle("/missing", "missing", 0))
        assert server.status()["snapshots"]["pinned"] == 0
        server.load(definition("x", 1))
        with pytest.raises(ArithmeticError):
            with server.snapshot() as view:
                for start, limit in [(-1, 1), (0, 0), (True, 1), (0, True), (0, 257)]:
                    with pytest.raises(ValueError):
                        view.page(start, limit)
                next(view.pages(limit=1))
                raise ArithmeticError
        assert server.status()["snapshots"]["pinned"] == 0


def test_a_page_with_the_wrong_observation_or_no_progress_is_never_combined():
    stamp = {"scope": None, "revision": 3, "observation": 1, "epoch": 8}
    valid = dict(stamp=stamp, start=0, rows=[{}], next=None)
    for wrong in (
        dict(stamp=dict(stamp, observation=2)),
        dict(start=1),
        dict(next=0),
        dict(rows=[{}, {}]),
    ):
        with tk.Snapshot("opaque", stamp, lambda *_: valid | wrong) as reader:
            with pytest.raises(RuntimeError, match="inconsistent"):
                list(reader.pages(limit=1))
