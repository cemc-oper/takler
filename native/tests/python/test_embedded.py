"""The binding forwards messages without keeping the interpreter locked."""

from concurrent.futures import ThreadPoolExecutor
import json

import pytest
import takler_core_native as native

from takler.embedded import Flow, TaskRef
from takler.embedded.definition import encode


def command(server, op, **kwargs):
    return json.loads(server.request(encode({"op": op, **kwargs})))


def test_local_grant_and_notification():
    server = native.EmbeddedServer(1)
    assert server.address is None
    work = Flow("service")
    work.task("one", TaskRef("app.test", 2), x="你好")
    with ThreadPoolExecutor(max_workers=1) as pool:
        waiting = pool.submit(server.take, 5000)
        with pytest.raises(RuntimeError, match="missing task"):
            command(server, "load", document=work.document())
        server.register_python("app.test", 2, False)
        definition = command(server, "load", document=work.document())["value"]
        run = command(server, "begin", definition=definition)["value"]
        grant = json.loads(waiting.result(timeout=6))
        assert grant["key"] == "app.test@2"
        assert grant["inputs"] == {"x": "你好"}
        assert grant["path"] == "/service/one"
        assert not server.cancelled(grant["attempt"])
        assert server.take(0) is None
        with pytest.raises(RuntimeError, match="outstanding attempt"):
            server.close()
        msg = encode(dict(kind="complete", result={"score": 42}))
        before = command(server, "result", run=run)
        assert before["value"]["state"] == "running"
        with pytest.raises(native.AttemptMismatchError):
            server.progress(grant["attempt"], "e" * 64, msg)
        future = pool.submit(server.wait, before["epoch"], 5000)
        server.progress(grant["attempt"], grant["password"], msg)
        assert future.result(timeout=6) > before["epoch"]
        with pytest.raises(native.AttemptMismatchError):
            server.progress(grant["attempt"], grant["password"], msg)
        assert command(server, "result", run=run)["value"]["outputs"] == {
            "/service/one": {"score": 42}
        }
        server.close()
        server.close()
        with pytest.raises(RuntimeError, match="closed"):
            command(server, "status")


def test_shell_registration_requires_a_listener_and_explicit_capacity(tmp_path):
    import sys

    service = native.EmbeddedServer(0, shell_workers=1)
    try:
        with pytest.raises(RuntimeError, match="listener"):
            service.configure_shell(tmp_path, sys.executable)
        service.listen("127.0.0.1:0", "d" * 64)
        service.configure_shell(tmp_path, sys.executable)
        with pytest.raises(RuntimeError, match="already installed"):
            service.configure_shell(tmp_path, sys.executable)
        with pytest.raises(ValueError):
            service.register_shell("app.s", 1, False, b"{}")
        assert command(service, "status")["value"]["shell_free"] == 1
    finally:
        service.close()
    service = native.EmbeddedServer(0, "127.0.0.1:0", "d" * 64, shell_workers=0)
    try:
        with pytest.raises(RuntimeError, match="configuration"):
            service.configure_shell(tmp_path, sys.executable)
    finally:
        service.close()


def test_listener_requires_explicit_secret_and_loopback():
    with pytest.raises(RuntimeError, match="token"):
        native.EmbeddedServer(listen="127.0.0.1:0")
    with pytest.raises(RuntimeError, match="loopback"):
        native.EmbeddedServer(listen="0.0.0.0:0", token="a" * 64)
    server = native.EmbeddedServer(listen="127.0.0.1:0", token="a" * 64)
    assert server.address.startswith("127.0.0.1:")
    server.close()
    assert server.address is None
    with pytest.raises(RuntimeError, match="closed"):
        server.listen("127.0.0.1:0", "b" * 64)
    server = native.EmbeddedServer()
    server.listen("127.0.0.1:0", "a" * 64)
    with pytest.raises(RuntimeError, match="already listening"):
        server.listen("127.0.0.1:0", "b" * 64)
    server.close()
