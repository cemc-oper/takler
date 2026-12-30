"""Independent authorities for management, observation and original jobs."""

import json
import os
from pathlib import Path
import time

import pytest

import takler as tk


def test_only_the_local_owner_can_revoke_management_and_readers():
    with tk.Server() as s:
        with pytest.raises(RuntimeError, match="not listening"):
            s.rotate_token()
        address = s.listen()
        old = s.token
        first = tk.Flow("jobs")
        ready = first.noop("ready")
        second = tk.Flow("jobs2")
        second.noop("wait", after=ready)
        with s.connect() as client:
            a, b = client.load_many((first, second))
            with pytest.raises(RuntimeError, match="outside"):
                client.suspend("/jobs2/wait", expected=a)
            with pytest.raises(RuntimeError, match="invalid"):
                client._command("rotate_token")
            lease = client.snapshot(b)
            with s.snapshot(a) as local:
                reader = tk.read_snapshot(address, token=lease.token)
                assert [row["path"] for row in reader] == ["/jobs2", "/jobs2/wait"]
                assert "/jobs/" not in str(reader.page())
                token = s.rotate_token()
                assert token == s.token and token != old
                assert s.address == address
                with pytest.raises(RuntimeError, match="denied"):
                    reader.page()
                with pytest.raises(RuntimeError, match="unavailable"):
                    local.page()
                with pytest.raises(RuntimeError, match="denied"):
                    client.halt()
                with pytest.raises(RuntimeError, match="denied"):
                    client._wait(0, 1)
                with pytest.raises(RuntimeError, match="denied"):
                    tk.read_snapshot(address, token=lease.token)
                assert s.status()["snapshots"]["pinned"] == 0
        with tk.connect(address, token=token) as new:
            runs = new.begin_many([a, b])
            for run in runs:
                run.wait(5).raise_for_status()
            with pytest.raises(RuntimeError, match="stale"):
                new.snapshot(a)


def test_management_rotation_does_not_change_child_credentials(tmp_path, monkeypatch):
    shell = tk.Shell(
        type_id="test.local",
        script="""#!/bin/sh
exec "$TAKLER_PYTHON" - <<'PY'
import json,os
with open('offer','x') as out:
    json.dump(dict(os.environ),out)
print("accepted")
PY
""",
        job_cmd='"$TAKLER_JOB" && exit 42',
    )
    flow = tk.Flow("batch").limit("quota", 2)
    for name in ("one", "two"):
        flow.shell(name, shell).needs("quota")
    with tk.Server(job_root=tmp_path, listen="127.0.0.1:0") as s:
        old = s.token
        monkeypatch.setenv("TAKLER_TOKEN", old)
        monkeypatch.setenv("SITE_PRIVATE_MANAGER", old)
        run = s.begin(s.load(flow))
        deadline = time.monotonic() + 8
        while s.status()["shell_free"] != 2 or not all(
            s.inspect("/batch/" + name)["command"] for name in ("one", "two")
        ):
            assert time.monotonic() < deadline
            time.sleep(0.01)
        new = s.rotate_token()
        a, b = [json.loads(p.read_bytes()) for p in sorted(tmp_path.glob("*/offer"))]
        assert a["TAKLER_JOB_PASSWORD"] != b["TAKLER_JOB_PASSWORD"]
        for env, other in ((a, b), (b, a)):
            assert other["TAKLER_JOB_PASSWORD"] not in str(env)
            assert old not in str(env) and new not in str(env)
            assert "TAKLER_TOKEN" not in env and "SITE_PRIVATE_MANAGER" not in env
            output = Path(env["TAKLER_JOBOUT"]).read_text()
            assert output.strip() == "accepted"
            with tk.connect(s.address, token=env["TAKLER_JOB_PASSWORD"]) as invalid:
                with pytest.raises(RuntimeError, match="denied"):
                    invalid.status()
            with pytest.raises(RuntimeError, match="denied"):
                tk.child(
                    environment={**env, "TAKLER_ATTEMPT": other["TAKLER_ATTEMPT"]}
                ).complete()
        assert s.inspect(flow)["limits"]["quota"] == 2
        for env in (a, b):
            tk.child(environment=env).complete()
        assert run.wait(5).state == "complete"
        assert s.inspect(flow)["limits"]["quota"] == 0


def test_foreground_file_rotates_without_printing_or_sharing_a_key(capsys):
    seen = []

    class Stop:
        def wait(self):
            printed = capsys.readouterr().out
            path = Path(printed.split("Management token file ")[1].splitlines()[0])
            seen.append(path)
            old = path.read_text().strip()
            assert old not in printed
            new = s.rotate_token()
            assert new != old and new not in capsys.readouterr().out
            assert path.stat().st_mode & 0o077 == 0 and path.read_text().strip() == new
            with tk.connect(s.address, token_file=path) as remote:
                assert not remote.status()["flows"]
            os.link(path, path.with_suffix(".copy"))
            with pytest.raises(ValueError, match="private"):
                tk.connect(s.address, token_file=path)

    with tk.Server() as s:
        s.serve(stop=Stop())
    assert len(seen) == 1 and not seen[0].exists()
