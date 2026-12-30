"""Use independent receipts at each side of task launch and settlement."""

from pathlib import Path
import subprocess
import sys

import pytest

import takler as tk


@pytest.mark.parametrize(
    ("mode", "code"), [("reserved", 72), ("claim", 73), ("effect", 74), ("reply", 75)]
)
def test_owner_replacement_never_reissues_an_ambiguous_grant(tmp_path, mode, code):
    journal = tmp_path / "owner"
    journal.mkdir(mode=0o700)
    fixture = Path(__file__).with_name("_lose_owner.py").resolve()
    lost = subprocess.run(
        [sys.executable, "-I", "-B", str(fixture), mode],
        cwd=tmp_path,
        capture_output=True,
        timeout=20,
    )
    assert lost.returncode == code, lost.stderr
    claim = tmp_path / "claim"
    effect = tmp_path / "effect"
    assert claim.exists() == (mode != "reserved")
    assert effect.exists() == (mode in {"effect", "reply"})
    if effect.exists():
        assert effect.read_text() == claim.read_text()

    calls = []

    @tk.task(type_id="test.once")
    def write(ctx):
        calls.append(ctx.attempt_id)
        with effect.open("x") as out:
            out.write(ctx.attempt_id)
        return 17

    with tk.Server(journal=journal, workers=1, recover=True) as server:
        state = server.status()
        handle = tk.Handle(**state["flows"][0]["handle"])
        job = server.attach(handle)
        server.register(write)
        assert state["recovering"] and not state["running"]
        assert state["python_free"] == 1
        assert not calls
        if mode in {"claim", "effect"}:
            current = job.result()
            assert current.state == "uncertain"
            (item,) = current.pending
            assert item["attempt_id"] == claim.read_text()
            assert server.inspect("/data")["limits"]["one"] == 1
            with pytest.raises(RuntimeError, match="outstanding"):
                server.finish_recovery()
            if mode == "claim":
                server.reconcile(
                    handle,
                    item,
                    evidence="fixture stopped before callback entry",
                    abort="not invoked",
                )
            else:
                server.reconcile(
                    handle, item, evidence="independent delivery receipt", result=17
                )
        elif mode == "reserved":
            assert server.inspect("/data/write")["execution"]["try_no"] == 0
        else:
            assert job.result().outputs == {"/data/write": 17}
        assert server.inspect("/data")["limits"]["one"] == 0
        assert server.status()["metrics"]["retries"] == 0
        server.finish_recovery()
        server.restart()
        if mode == "claim":
            assert job.wait(5).state == "failed" and not calls
            server.requeue("/data/write", expected=handle)
        assert job.wait(5).outputs == {"/data/write": 17}
        assert server.status()["inflight"] == 0
    assert len(calls) == int(mode in {"reserved", "claim"})
    if calls:
        assert calls == [effect.read_text()]
        if mode == "claim":
            assert calls[0] != claim.read_text()
        else:
            assert int(calls[0].rsplit("-", 1)[1]) > int(
                (tmp_path / "reserved").read_text()
            )
    else:
        assert effect.read_text() == claim.read_text()
    with tk.Server(journal=journal, workers=1, recover=True) as server:
        assert server.attach(handle).result().outputs == {"/data/write": 17}
        assert server.inspect("/data")["limits"]["one"] == 0
        assert server.status()["inflight"] == 0
