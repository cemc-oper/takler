"""Live, bounded writer and worker observations through both Python entrances."""

import threading

import pytest
import takler as tk


def test_live_callback_pages_leave_the_tree_and_arguments_alone():
    started = [threading.Event(), threading.Event()]
    release = threading.Event()

    @tk.task
    def process(ctx, n, private):
        started[n].set()
        assert release.wait(8)
        return n

    flow = tk.Flow("work")
    for i in range(2):
        flow.task(f"n{i}", process, n=i, private="input-only")
    with tk.Server(workers=2, listen="127.0.0.1:0") as s, s.connect() as client:
        run = s.begin(s.load(flow))
        try:
            assert all(e.wait(4) for e in started)
            s.halt()
            state = s.ping()
            assert state["alive"] and not state["running"]
            for api in (s, client):
                assert (
                    api.ping() == state
                    and api.capabilities()["features"]["diagnostics"]
                )
                first = api.diagnostics(limit=1)
                assert "input-only" not in str(first) and s.token not in str(first)
                assert first["inflight"] == 2
                assert first["slots"]["python"] == {"capacity": 2, "free": 0}
                assert first["slots"]["shell"] == {"capacity": 2, "free": 2}
                assert first["queue"]["commands"] >= 1
                assert first["writer"]["reads"]["count"] > 0
                assert first["service"] == state
                second = api.diagnostics(after=first["next"], limit=1)
                workers = first["workers"] + second["workers"]
                assert [w["path"] for w in workers] == ["/work/n0", "/work/n1"]
                assert all(w["waiting_for"] == "callback" for w in workers)
                assert second["next"] is None
                for bad in (0, 257, False):
                    with pytest.raises(ValueError):
                        api.diagnostics(limit=bad)
                with pytest.raises(RuntimeError, match="diagnostics"):
                    api._command("diagnostics", after=0, limit=257)
                assert api.ping() == state
        finally:
            release.set()
            s.restart()
            run.wait(5).raise_for_status()
        assert not client.diagnostics()["workers"]


def test_diagnostics_distinguish_command_exit_from_external_evidence(tmp_path):
    journal = tmp_path / "owner"
    journal.mkdir(mode=0o700)
    shell = tk.Shell(type_id="test.job", script="#!/bin/sh\nexit 9")
    flow = tk.Flow("job")
    flow.shell("submit", shell)
    with tk.Server(journal=journal, workers=0) as s:
        job = s.begin(s.load(flow))
        assert job.wait(8).state == "uncertain"
        info = s.diagnostics()
        assert info["workers"][0]["waiting_for"] == "evidence"
        assert info["slots"]["shell"]["free"] == 2
        s.halt()
        s.park()
    with tk.Server(journal=journal, workers=0, recover=True) as s:
        assert s.ping()["recovering"]
        info = s.diagnostics()
        assert info["workers"][0]["stage"] == "Detached"
        assert info["journal"]["instance"] in job.handle.generation
        s.recovery.resolve(
            s.recovery.inspect()["items"][0],
            operation="fixture",
            evidence="simulated site receipt",
            abort="confirmed",
        )


@pytest.mark.parametrize("checkpoint", [False, True])
def test_owner_counts_exclude_old_run_history_and_journal_replay(tmp_path, checkpoint):
    root = tmp_path / "owner"
    root.mkdir(mode=0o700)
    flow = tk.Flow("daily")
    flow.noop("ping")
    with tk.Server(journal=root) as server:
        run = server.begin(server.load(flow))
        run.wait(5).raise_for_status()
        assert server.inspect(flow)["scheduling"]["inline"] == 1
        if checkpoint:
            server.checkpoint()
    with tk.Server(journal=root, recover=True) as recovered:
        current = recovered.inspect(flow)
        assert current["handle"] == run.handle.document()
        assert current["state"] == "complete"
        assert set(current["scheduling"].values()) == {0}
