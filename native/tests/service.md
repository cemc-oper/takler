# In-process service verification

## Original Python example

The server is always a Python object. Build the matching service wheel as described in [the workspace guide](../README.md). Select the candidate with `TAKLER_CORE_BACKEND=rust` before constructing `TaklerServer`. The ordinary Python installation still defaults to Python.

[The original step 3 file](../../doc/examples/getting_started/step3_start_server.py) defines a Flow in the same interpreter as the server. Call `server.bunch.add_flow(flow)`. Start immediately with `flow.begin()`, or leave it unbegun and send Begin using a client after startup. Both use the same scheduler. In an existing event loop use `await start_server(server)` and retain the returned task, then `await server.stop()` and await that task. For a finite workflow, `await run_server_until_complete(server)` includes the existing shutdown grace period.

Run [the socket and job regression](python/test_same_process.py) with a local Go `takler_client` executable in `TAKLER_CLIENT_BIN`. The test copies just the example and its three templates to an isolated directory. It fails on a Load RPC and verifies the launch hook runs in the defining process and thread. Only the shell job and its child commands need subprocesses. Each case checks the same original Task, one submission and a complete terminal state.

| Run on Linux x86-64 and CPython 3.14.3 | Local Begin | Client Begin | Run until complete | Final checkpoint |
| --- | --- | --- | --- | --- |
| Python reference `16e11efc9b09` | Passed | Passed | Passed | Rejected the example's Path parameters in all three cases |
| Development Python backend | Passed | Passed | Passed | Saved and restored in all three cases |
| Service API 2 with Rust | Passed | Passed | Passed | Saved and restored in all three cases |

The reference run used `TAKLER_TEST_REFERENCE=1` and `PYTHONPATH` pointing to the separate pinned checkout. Its assertion explicitly records the old save failure. The candidate preserves the original Path in memory and writes its string form to the definition, as for shell script paths. No schema or client changes are required. A checkpoint cannot preserve the Python class of a path parameter.

## Initially empty service

[The paired test](python/test_entrypoints.py) runs twice per transport against the same public API. It waits for several scheduler intervals on an empty Bunch, reads a one-row root, loads the definition, and verifies the two tasks remain unbegun. The preloaded case starts with the same definition. The original Python reference, the development Python backend and the Rust backend all produced the following observations over both HTTP and gRPC.

| Operation | First | Next | Owner of the single token |
| --- | --- | --- | --- |
| Begin, then suspend next | submitted | queued, suspended | first |
| Init and complete first | complete | queued, suspended | none |
| Resume next | complete | submitted | next |
| Init and complete next | complete | complete | none |

Each task started exactly once. Snapshot attempt IDs matched the live objects. The service kept the same registry when loading into an empty tree. Startup did not require a separately managed process.
