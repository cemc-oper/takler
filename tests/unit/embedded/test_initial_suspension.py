"""Observe the first scheduling pass and the current (not initial) pause flags."""

from contextlib import nullcontext
import json
import subprocess
import sys
import textwrap

from hypothesis import given, settings, strategies as st
import pytest

import takler as tk


def test_builder_omits_unset_and_rejects_non_boolean_values():
    flow = tk.Flow("f")
    leaf = flow.noop("t")
    original = flow.document()
    assert "initially_suspended" not in json.dumps(original)
    for target in flow, leaf:
        assert target.initially_suspended() is target
        for invalid in (None, "false", 0, 1, []):
            with pytest.raises(TypeError, match="boolean"):
                target.initially_suspended(invalid)
        assert target.initially_suspended(False) is target
    assert flow.document() == original


@pytest.mark.parametrize("remote", [False, True])
def test_first_pass_and_worker_receipts(tmp_path, remote):
    calls = []

    @tk.task(type_id="demo.callback")
    def callback(ctx):
        calls.append(ctx.attempt_id)
        return ctx.path

    command = tk.Shell(
        type_id="demo.command",
        script="""#!/bin/sh
set -eu
printf '%s\\n' "$TAKLER_ATTEMPT_ID" >> receipt
exec "$TAKLER_PYTHON" -c 'import takler as tk; tk.child().complete()'
""",
    )
    root = tk.Flow("a").limit("slots", 1)
    group = root.group("jobs").initially_suspended()
    first = group.task("first", callback).needs("slots")
    second = group.shell("second", command).needs("slots").initially_suspended()
    held = root.noop("gate").event("ready").initially_suspended()
    peer = tk.Flow("b")
    peer.noop("event").when("/a/gate:ready == set")
    other = tk.Flow("c")
    other.noop("work")
    with tk.Server(job_root=tmp_path) as server:
        server.register(callback, command)
        with server.connect() if remote else nullcontext(server) as api:
            assert api.capabilities()["features"]["initially_suspended"] is True
            with api.snapshot() as empty:
                defs = api.load_many([root, peer, other])
                assert not list(empty)
            with api.snapshot() as loaded:
                a, b, c = api.begin_many(defs)
                c.wait(5).raise_for_status()
                api.event(held, "ready")
                b.wait(5).raise_for_status()
                assert api.inspect(held)["state"] == "queued"
                assert api.inspect(root)["limits"]["slots"] == 0
                assert api.inspect(first)["suspended"] is False
                for task in first, second, held:
                    assert api.inspect(task)["execution"]["try_no"] == 0
                assert not calls and not list(tmp_path.iterdir())
                api.resume(group)
                api.resume(held)
                assert api.inspect(second)["suspended"] is True
                api.resume(second)
                a.wait(10).raise_for_status()
                rows = list(loaded)
                assert all(row["state"] == "unknown" for row in rows)
                assert {row["path"] for row in rows if row["suspended"]} == {
                    group.path,
                    second.path,
                    held.path,
                }
            assert len(calls) == 1
            (directory,) = tmp_path.iterdir()
            (attempt,) = (directory / "receipt").read_text().splitlines()
            assert attempt and attempt != calls[0]
            assert api.inspect(root)["limits"]["slots"] == 0
            assert all(
                api.inspect(n)["execution"]["try_no"] == 1 for n in (first, second)
            )


def test_cancel_and_force_preserve_manual_choices_until_replacement():
    flow = tk.Flow("f").initially_suspended()
    leaf = flow.noop("t").initially_suspended()
    with tk.Server() as server:
        run = server.begin(server.load(flow))
        assert run.result().state == "paused"
        run.cancel()
        assert run.wait(5).state == "cancelled"
        run = server.begin(run.handle, force=True)
        assert run.result().state == "paused"
        server.resume(flow)
        assert server.inspect(leaf)["suspended"]
        server.resume(leaf)
        run.wait(5).raise_for_status()
        again = server.begin(run.handle, force=True)
        again.wait(5).raise_for_status()
        server.suspend(leaf)
        third = server.begin(again.handle, force=True)
        assert server.inspect(leaf)["suspended"]
        server.resume(leaf)
        third.wait(5).raise_for_status()
        fresh = server.load(flow, replace=third.handle)
        assert server.inspect(flow)["suspended"] and server.inspect(leaf)["suspended"]
        with pytest.raises(RuntimeError, match="stale"):
            server.begin(third.handle, force=True)
        # A builder reference is a path, so this addresses the new generation.
        server.resume(leaf)
        server.resume(flow)
        server.begin(fresh).wait(5).raise_for_status()


def test_bad_last_flag_cannot_publish_a_prefix():
    with tk.Server(listen="127.0.0.1:0") as owner, owner.connect() as api:
        first = tk.Flow("first")
        first.noop("t").initially_suspended()
        last = tk.Flow("last")
        last.noop("t")
        bad = last.document()
        bad["flow"]["children"][0]["initially_suspended"] = "true"
        before = api.status()
        with pytest.raises((ValueError, RuntimeError)):
            api._command("load_many", documents=[first.document(), bad])
        after = api.status()
        assert after["revision"] == before["revision"] and not after["flows"]


@settings(max_examples=15, deadline=None)
@given(st.lists(st.booleans(), min_size=1, max_size=24))
def test_first_pass_matches_independent_flags(flags):
    flow = tk.Flow("f")
    done = tk.Flow("done")
    done.noop("marker")
    leaves = [
        flow.noop(f"n{i}").initially_suspended(flag) for i, flag in enumerate(flags)
    ]
    with tk.Server(workers=0, shell_workers=0) as server:
        first, marker = server.begin_many(server.load_many([flow, done]))
        marker.wait(5).raise_for_status()
        for node, held in zip(leaves, flags, strict=True):
            assert server.inspect(node)["suspended"] is held
            if held:
                assert server.inspect(node)["execution"]["try_no"] == 0
                server.resume(node)
        first.wait(5).raise_for_status()
        assert all(server.inspect(node)["execution"]["try_no"] == 1 for node in leaves)


def test_abrupt_exit_replays_last_manual_flags_before_dispatch(tmp_path):
    journal = tmp_path / "owner"
    journal.mkdir(mode=0o700)
    source = textwrap.dedent("""
        import os
        import takler as tk
        s = tk.Server(journal="owner")
        f = tk.Flow("f").initially_suspended()
        a = f.noop("a").initially_suspended()
        b = f.noop("b")
        s.halt()
        (run,) = s.begin_many(s.load_many([f]))
        s.resume(f)
        s.resume(a)
        s.suspend(b)
        os._exit(75)
    """)
    result = subprocess.run(
        [sys.executable, "-B", "-c", source],
        cwd=tmp_path,
        timeout=15,
        capture_output=True,
    )
    assert result.returncode == 75, result.stderr
    with tk.Server(journal=journal, recover=True) as server:
        state = server.status()
        run = server.attach(tk.Handle(**state["flows"][0]["handle"]))
        assert state["recovering"] and not state["running"]
        assert not server.inspect("/f")["suspended"]
        assert not server.inspect("/f/a")["suspended"]
        assert server.inspect("/f/b")["suspended"]
        server.finish_recovery()
        server.restart()
        assert server.inspect("/f/b")["execution"]["try_no"] == 0
        server.resume("/f/b")
        run.wait(5).raise_for_status()
