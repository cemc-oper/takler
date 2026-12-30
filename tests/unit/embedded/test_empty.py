"""Start the installed entry point in a process with no definitions."""

from pathlib import Path
import subprocess
import sys
import time

import pytest

import takler as tk


def test_empty_service_can_be_started_loaded_and_stopped(tmp_path):
    log = tmp_path / "startup"
    with log.open("wb") as stream:
        proc = subprocess.Popen(
            [sys.executable, "-m", "takler.server", "--empty", "--port", "0"],
            stdin=subprocess.DEVNULL,
            stdout=stream,
            stderr=subprocess.STDOUT,
            cwd=tmp_path,
        )
    try:
        deadline = time.monotonic() + 15
        while "Management token file " not in (text := log.read_text()):
            assert proc.poll() is None and time.monotonic() < deadline, text
            time.sleep(0.02)
        address = text.split("Takler listening at ")[1].splitlines()[0]
        token = Path(text.split("Management token file ")[1].splitlines()[0])
        assert address.startswith("127.0.0.1:")
        assert token.read_text().strip() not in text
        assert token.stat().st_mode & 0o077 == 0
        with tk.connect(address, token_file=token) as api:
            assert api.status()["flows"] == []
            info = api.capabilities(tk.TaskRef("site.job"))
            assert info["slots"]["python"] == 0
            assert info["tasks"] == {"site.job@1": None}
            flow = tk.Flow("empty")
            first = flow.noop("one").initially_suspended()
            flow.noop("two", after=first)
            started = api.begin(api.load(flow)).handle
        with tk.connect(address, token_file=token) as api:
            assert api.inspect(first)["suspended"]
            api.resume(first, expected=started)
            api.attach(started).wait(4).raise_for_status()
            outer, inner = tk.Flow("outer"), tk.Flow("inner")
            seed = outer.noop("seed")
            middle = inner.noop("middle", after=seed)
            outer.noop("end", after=middle)
            handles = api.load_many([outer, inner])
            for run in api.begin_many(handles):
                run.wait(4).raise_for_status()
        proc.terminate()
        assert proc.wait(timeout=5) == 0, log.read_text()
        assert not token.exists()
    finally:
        if proc.poll() is None:
            proc.kill()
            proc.wait()


@pytest.mark.parametrize("option", ["--tls-key", "--config", "--checkpoint-file"])
def test_empty_never_ignores_options_for_the_existing_server(option):
    from typer.testing import CliRunner
    from takler.server.cli import app

    result = CliRunner().invoke(app, ["--empty", option, "unavailable"])
    assert result.exit_code == 2
    assert "--empty accepts only --port" in result.output
