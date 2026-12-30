"""An idle group of remote observers must leave command capacity available."""

from concurrent.futures import ThreadPoolExecutor
from time import monotonic

import takler as tk


def test_waiting_on_a_paused_run_does_not_block_an_independent_manager():
    flow = tk.Flow("paused").event("ready")
    flow.noop("work").when("/paused:ready == set")
    with tk.Server(listen="127.0.0.1:0") as server, server.connect() as manager:
        server.halt()
        run = manager.begin(manager.load(flow))

        def follow():
            with server.connect() as peer:
                return peer.attach(run.handle).wait(8)

        with ThreadPoolExecutor(max_workers=12) as pool:
            observers = [pool.submit(follow) for _ in range(12)]
            try:
                deadline = monotonic() + 4
                while server.diagnostics()["queue"]["waiters"] < 8:
                    assert monotonic() < deadline
                assert manager.ping()["alive"]
                # The held run cannot have finished or acquired permission.
                assert manager.status()["queue"]["waiters"] >= 4
                assert all(not f.done() for f in observers)
            finally:
                manager.event(flow, "ready", expected=run.handle)
                manager.restart()
            for f in observers:
                assert f.result(8).state == "complete"
        queue = server.diagnostics()["queue"]
        assert queue["wait_capacity"] == 64
        assert queue["waiters"] == queue["wait_rejected"] == 0
        assert server.status()["metrics"]["staged"] == 1
