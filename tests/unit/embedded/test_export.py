"""A public export is a bounded, verifiable view with its own read cursor."""

from hashlib import sha256
import io
import json
import time

import pytest

import takler as tk


@pytest.mark.parametrize("remote", [False, True])
def test_pinned_export_survives_cancel_of_peer_save_mutation_and_disconnect(
    remote, tmp_path
):
    journal = tmp_path / "owner"
    journal.mkdir(mode=0o700)
    with (
        tk.Server(journal=journal, listen="127.0.0.1:0") as server,
        server.connect() as client,
    ):
        api = client if remote else server
        assert api.capabilities()["query"]["export_bytes"] == 1024**3
        flow = (
            tk.Flow("live")
            .parameter("SECRET", "private-value")
            .parameter("CITY", "重庆🛰" * 20500)
            .event("go")
        )
        task = flow.noop("start").when("/live:go == set")
        sibling = tk.Flow("live2")
        sibling.noop("hidden")
        handle, _ = api.load_many([flow, sibling])
        selected = {"parameters": ["CITY"]}
        with (
            api.snapshot(handle, **selected) as view,
            api.export(handle, **selected) as owner,
            api.export() as other,
        ):
            key = owner.token
            assert view.stamp == owner.stamp
            with tk.read_export(server.address, token=key) as reader:
                first = reader.chunk()
                assert first["next"] == len(first["data"].encode())
                assert first["stamp"] == reader.stamp == view.stamp
                with pytest.raises(PermissionError):
                    reader.cancel()
                with pytest.raises(RuntimeError, match="offset"):
                    reader.chunk(first["next"] + 1)
            job = api.begin(handle)
            save = server.checkpoint(wait=False)
            api.event(flow, "go", expected=job.handle)
            cancelled = tk.read_export(server.address, token=other.token)
            assert cancelled.chunk()["data"]
            assert api.status()["snapshots"]["exports"] == 2
            other.cancel()
            other.cancel()
            with pytest.raises(RuntimeError, match="unavailable"):
                cancelled.chunk()
            assert api.status()["snapshots"]["exports"] == 1
            job.wait(5).raise_for_status()
            server.wait_checkpoint(save["generation"], timeout=5)
            with tk.read_export(server.address, token=key) as reader:
                assert reader.chunk() == first
                result = bytearray(first["data"].encode())
                for part in reader.chunks(start=first["next"]):
                    assert part["stamp"] == view.stamp
                    result.extend(part["data"].encode())
                assert part["total_bytes"] == len(result)
                assert part["sha256"] == sha256(result).hexdigest()
                assert reader.chunk(part["start"]) == part
                with pytest.raises(RuntimeError, match="offset"):
                    reader.chunk()
            header, *rows = map(json.loads, result.splitlines())
            assert header["kind"] == "takler.public" and header["schema_version"] == 1
            assert header["stamp"] == view.stamp
            assert part["rows"] == len(rows) == 2
            assert rows == [view.detail(row["path"]) for row in view]
            for private in ["live2", "private-value", key, server.token]:
                assert private.encode() not in result
            with api.snapshot(job.handle) as fresh:
                assert fresh.stamp != view.stamp
                assert fresh.detail(task)["runtime"]["state"] == "complete"
        assert server.status()["snapshots"]["pinned"] == 0


def test_export_ownership_expiry_limits_and_rotation():
    with tk.Server(listen="127.0.0.1:0") as server:
        with (
            server.export() as stream,
            server.snapshot() as view,
            server.watch() as watch,
            server.export() as peer,
        ):
            for key in (view.token, watch.token, server.token):
                with pytest.raises(RuntimeError):
                    tk.read_export(server.address, token=key)
            with pytest.raises(RuntimeError):
                tk.read_snapshot(server.address, token=stream.token)
            with (
                tk.read_watch(server.address, token=stream.token) as observer,
                pytest.raises(RuntimeError),
            ):
                observer.poll()
            with server.export(ttl=0.08) as short:
                with pytest.raises(RuntimeError, match="capacity"):
                    server.snapshot()
                time.sleep(0.11)
                with pytest.raises(RuntimeError, match="unavailable"):
                    short.chunk()
                assert server.status()["snapshots"]["active"] == 3
            output = io.BytesIO()
            receipt = peer.write_to(output)
            assert receipt["rows"] == 0
            assert receipt["stamp"] == json.loads(output.getvalue())["stamp"]
            assert receipt["total_bytes"] == output.tell()
            assert receipt["sha256"] == sha256(output.getvalue()).hexdigest()
            remote = tk.read_export(server.address, token=stream.token)
            server.rotate_token()
            assert server.status()["snapshots"]["pinned"] == 0
            with pytest.raises(RuntimeError, match="unavailable"):
                remote.chunk()
        with pytest.raises(RuntimeError, match="closed"):
            stream.chunk()
        for ttl in (True, 0, 61):
            with pytest.raises(ValueError):
                server.export(ttl=ttl)
        with pytest.raises(TypeError):
            server.export("/flow")


def test_export_refuses_short_writes_or_unverifiable_data():
    class Short(io.BytesIO):
        def write(self, data):
            return super().write(data[:-1])

    with tk.Server() as server, server.export() as stream:
        valid = stream.chunk()
        for start in [-1, True, 1024**3]:
            with pytest.raises(ValueError):
                stream.chunk(start)
        with pytest.raises(OSError, match="short"):
            stream.write_to(Short())

    for corrupt in [
        {"stamp": {}},
        {"data": ""},
        {"start": False},
        {"next": 3},
        {"data": "x" * 65537},
        {"total_bytes": 1},
        {"rows": 1},
        {"sha256": "0" * 64},
    ]:
        with tk.Export(
            "token", valid["stamp"], lambda key, start: valid | corrupt
        ) as reader:
            with pytest.raises(RuntimeError):
                reader.write_to(io.BytesIO())
