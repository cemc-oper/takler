"""Rotate a real owner's journal without pausing or copying public authority."""

import subprocess
import sys
import threading

import pytest
import takler as tk


def directory(tmp_path):
    root = tmp_path / "store"
    root.mkdir(mode=0o700)
    return root


def test_checkpoint_options_require_a_private_owner(tmp_path):
    with pytest.raises(ValueError, match="journal"):
        tk.Server(checkpoint_bytes=4096)
    root = directory(tmp_path)
    for size in (True, 4096.5, 0, 4095, 256 * 1024**2 + 1):
        with pytest.raises(ValueError, match="checkpoint_bytes"):
            tk.Server(checkpoint_bytes=size, journal=root)
    assert list(root.iterdir()) == []
    with tk.Server() as volatile:
        with pytest.raises(RuntimeError, match="durable"):
            volatile.checkpoint()
        with pytest.raises(RuntimeError, match="durable"):
            volatile.wait_checkpoint(1)
    with tk.Server(journal=root, listen="127.0.0.1:0") as owner:
        with owner.connect() as manager:
            with pytest.raises(RuntimeError, match="local owner"):
                manager._command("checkpoint")
        with pytest.raises(ValueError, match="wait"):
            owner.checkpoint(wait=False, timeout=3)
        with pytest.raises(ValueError, match="duration"):
            owner.checkpoint(timeout=-1)
        with pytest.raises(ValueError, match="generation"):
            owner.wait_checkpoint(False)
        with pytest.raises(ValueError, match="unknown"):
            owner.wait_checkpoint(3)
        assert owner.status()["journal"]["generation"] == 0


def test_saves_keep_pinned_readers_and_the_original_worker(tmp_path, monkeypatch):
    root = directory(tmp_path)
    entered = threading.Event()
    release = threading.Event()
    identities = []

    @tk.task(type_id="test.durable")
    def callback(ctx, n):
        identities.append(ctx.attempt_id)
        ctx.event("started")
        entered.set()
        assert release.wait(15)
        return n

    flow = tk.Flow("flow").limit("one", 1).parameter("marker", "")
    job = flow.task("job", callback, n=17).event("started").needs("one")
    with tk.Server(journal=root, workers=1, listen="127.0.0.1:0") as owner:
        try:
            run = owner.begin(owner.load(flow))
            assert entered.wait(6)
            with owner.snapshot() as held, owner.connect() as manager:
                before = list(held)
                request = owner.checkpoint(wait=False)
                assert request["generation"] == 1
                with monkeypatch.context() as patch:
                    patch.setattr(
                        owner,
                        "status",
                        lambda: {"journal": {"generation": 0, "pending": request}},
                    )
                    with pytest.raises(TimeoutError):
                        owner.wait_checkpoint(1, timeout=0)
                manager.set_parameter(flow, "marker", "updated", expected=run.handle)
                owner.wait_checkpoint(1, timeout=8)
                assert owner.status()["python_free"] == 0
                assert owner.inspect(flow)["limits"]["one"] == 1
                owner.checkpoint(timeout=8)
                release.set()
                assert run.wait(6).outputs == {job.path: 17}
                assert owner.inspect(flow)["limits"]["one"] == 0
                assert (
                    list(held) == before
                    and next(r for r in before if r["path"] == job.path)["state"]
                    == "active"
                )
                assert owner.status()["writer"]["checkpoint_publish"]["count"] == 2
        finally:
            release.set()
    with tk.Server(journal=root, workers=1, recover=True) as second:
        assert second.status()["recovering"]
        assert second.attach(run.handle).result().outputs == {job.path: 17}
        assert second.get_parameter(flow, "marker", expected=run.handle) == "updated"
        assert second.inspect(job)["events"]["started"]
        second.register(callback)
        second.finish_recovery()
        second.restart()
        assert second.attach(run.handle).wait(3).outputs == {job.path: 17}
        assert len(identities) == 1


def test_checkpoint_write_failure_retires_owner_before_more_grants(tmp_path):
    root = directory(tmp_path)
    # Limit only this subprocess, leaving the shared filesystem untouched.
    trial = subprocess.run(
        [
            sys.executable,
            "-I",
            "-B",
            "-c",
            """
import resource
import signal
import time
import takler as tk
s=tk.Server(journal='store', workers=0)
s.halt()
flow=tk.Flow('halted').parameter('payload', 'x'*8192)
flow.noop('never')
s.begin(s.load(flow))
signal.signal(signal.SIGXFSZ, signal.SIG_IGN)
resource.setrlimit(resource.RLIMIT_FSIZE,(2048,2048))
s.checkpoint(wait=False)
end=time.monotonic()+6
while time.monotonic()<end:
    try:
        s.status()
    except RuntimeError:
        break
    time.sleep(.02)
else:
    raise AssertionError('owner survived failed checkpoint')
try:
    s.restart()
except RuntimeError:
    pass
else:
    raise AssertionError('unprotected restart')
""",
        ],
        cwd=tmp_path,
        capture_output=True,
        timeout=15,
    )
    assert trial.returncode == 0, trial.stderr
    assert any(p.stat().st_size <= 2048 for p in root.glob("*.draft"))
    assert (root / "primary").read_bytes() == (root / "backup").read_bytes()
    with tk.Server(journal=root, workers=0, recover=True) as replacement:
        assert replacement.get_parameter("/halted", "payload") == "x" * 8192
        assert replacement.status()["metrics"]["staged"] == 0
        assert replacement.status()["journal"]["generation"] == 0
        replacement.checkpoint(timeout=6)
        assert replacement.status()["journal"]["generation"] == 1
