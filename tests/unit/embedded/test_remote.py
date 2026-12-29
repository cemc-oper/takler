"""The native listener accepts data against server-side registrations only."""

from pathlib import Path
import threading

import pytest

import takler as tk


def test_native_listener_and_local_handle_see_the_same_run():
    called = []

    @tk.task(type_id="site.read", version=2)
    async def implementation(ctx, n):
        called.append(threading.current_thread().name)
        ctx.event("ready")
        return n + 1

    @tk.task(type_id="site.read", version=2)
    def sender(ctx, n):
        raise AssertionError("the client cannot install this code")

    flow = tk.Flow("live")
    first = flow.task("first", sender, n=41).event("ready")
    flow.noop("other", after=first)
    with tk.Server() as server:
        with pytest.raises(RuntimeError, match="not listening"):
            server.connect()
        address = server.listen()
        assert address.startswith("127.0.0.1:")
        with server.connect() as client:
            assert client.status()["flows"] == []
            with pytest.raises(RuntimeError, match="missing task"):
                client.load(flow)
            server.register(implementation)
            definition = client.load(flow)
            assert server.status()["flows"][0]["handle"] == definition.document()
            client.suspend(flow)
            run = client.begin(definition)
            assert run.result().state == "paused"
            server.resume(flow)
            result = run.wait(4)
            assert result.outputs == {"/live/first": 42}
            assert client.inspect(first)["events"] == {"ready": True}
            assert server.inspect(first) == client.inspect(first)
            assert len(called) == 1 and called[0].startswith("takler-python-")
        with pytest.raises(RuntimeError, match="closed"):
            client.status()
        assert server.status()["running"]


def test_denied_request_and_ephemeral_reference():
    @tk.task
    def local(ctx):
        raise AssertionError

    flow = tk.Flow("private")
    flow.task("a", local)
    with (
        tk.Server(listen="127.0.0.1:0", token="a" * 64) as server,
        server.connect() as client,
    ):
        with tk.connect(server.address, token="b" * 64) as invalid:
            with pytest.raises(RuntimeError, match="access denied"):
                invalid.status()
        server.register(local)
        with pytest.raises(ValueError, match="local task"):
            client.load(flow)
        with pytest.raises(RuntimeError, match="missing task"):
            client._load(flow._document(local=True), None)
        assert server.status()["flows"] == []


def test_loopback_only_and_private_token_file(tmp_path: Path):
    with tk.Server(listen="127.0.0.1:0") as server:
        file = tmp_path / "token"
        file.write_text(server.token)
        file.chmod(0o644)
        with pytest.raises(ValueError, match="private"):
            tk.connect(server.address, token_file=file)
        file.chmod(0o600)
        with tk.connect(server.address, token_file=file) as client:
            assert client.status()["flows"] == []
        with pytest.raises(ValueError, match="exactly one"):
            tk.connect(server.address, token=server.token, token_file=file)
        with pytest.raises(ValueError, match="loopback"):
            tk.connect("192.0.2.1:1", token=server.token)
        with pytest.raises(ValueError, match="hexadecimal"):
            tk.connect(server.address, token="bad")
        link = tmp_path / "symlink"
        link.symlink_to(file)
        with pytest.raises(OSError):
            tk.connect(server.address, token_file=link)
