# In-process service verification

These tests first ran with the M10 binding. The [M12 application run](revalidation.md#behavioral-evidence)
and [CLI repair](performance-revalidation.md#functional-checks-with-the-cli-repair)
repeated the entry points with service API 3. See the [local preview decision](preview-review.md)
for the tested scope and restrictions.

## Original Python example

The server is always a Python object. Install the matching service binding as
described in [the workspace guide](../README.md). Leave `TAKLER_CORE_BACKEND`
unset. Creating `TaklerServer` attaches a Rust LiveCore to that server's Bunch.

[The original step 3 file](../../doc/examples/getting_started/step3_start_server.py) defines a Flow in the same interpreter as the server. Call `server.bunch.add_flow(flow)`. Start immediately with `flow.begin()`, or leave it unbegun and send Begin using a client after startup. Both use the same scheduler. In an existing event loop use `await start_server(server)` and retain the returned task, then `await server.stop()` and await that task. For a finite workflow, `await run_server_until_complete(server)` includes the existing shutdown grace period.

Run [the socket and job regression](python/test_same_process.py) with a local Go `takler_client` executable in `TAKLER_CLIENT_BIN`. The test copies just the example and its three templates to an isolated directory. It fails on a Load RPC and verifies the launch hook runs in the defining process and thread. Only the shell job and its child commands need subprocesses. Each case checks the same original Task, one submission and a complete terminal state.

| Run on Linux x86-64 and CPython 3.14.3 | Local Begin | Client Begin | Run until complete | Final checkpoint |
| --- | --- | --- | --- | --- |
| Python reference `16e11efc9b09` | Passed | Passed | Passed | Rejected the example's Path parameters in all three cases |
| Development Python backend | Passed | Passed | Passed | Saved and restored in all three cases |
| Service API 2 with Rust | Passed | Passed | Passed | Saved and restored in all three cases |

The reference run used `TAKLER_TEST_REFERENCE=1` and `PYTHONPATH` pointing to the separate pinned checkout. Its assertion explicitly records the old save failure. The candidate preserves the original Path in memory and writes its string form to the definition, as for shell script paths. No schema or client changes are required. A checkpoint cannot preserve the Python class of a path parameter.

The default service regression also suspends and resumes the original task,
then opens a new server on the same port and checkpoint. It checks that the
recovered task is complete with one attempt. Run from the checkout root with
`TAKLER_CLIENT_BIN=/absolute/path/to/takler_client uv run --locked python -m pytest -q native/tests/python/test_same_process.py`.

## Initially empty service

Run `uv run --locked python -m pytest -q native/tests/python/test_entrypoints.py`
with the default environment. Each transport starts both an empty service
and a preloaded one. After shutdown a new instance reads the primary
checkpoint in the same directory. The client checks both terminal tasks,
and the server checks the two distinct original execution identities,
one attempt per task and zero remaining slot holders.

[The paired test](python/test_entrypoints.py) runs twice per transport against the same public API. It waits for several scheduler intervals on an empty Bunch, reads a one-row root, loads the definition, and verifies the two tasks remain unbegun. The preloaded case starts with the same definition. The original Python reference, the development Python backend and the Rust backend all produced the following observations over both HTTP and gRPC.

| Operation | First | Next | Owner of the single token |
| --- | --- | --- | --- |
| Begin, then suspend next | submitted | queued, suspended | first |
| Init and complete first | complete | queued, suspended | none |
| Resume next | complete | submitted | next |
| Init and complete next | complete | complete | none |

Each task started exactly once. Snapshot attempt IDs matched the live objects. The service kept the same registry when loading into an empty tree. Startup did not require a separately managed process.

## Cross-flow writes and authorization

A preloaded flow and a client-loaded flow share one token. The test suspends the consumer locally, observes it over the socket, resumes remotely and completes the original task locally. The remote task starts once after the token is returned. A stale completion returns 32 and a cross-flow meter update returns 15. Neither changes the target or its reservation. Both transports passed against the pinned reference and the candidate.

An initial run exposed three concurrent-observer errors during TLS and authentication checks. The candidate now serializes access to each Rust engine. A detached scan releases its guard before reacquiring the GIL. The host converts Python input and runs callbacks outside that guard. A regression reads live fields 3,000 times on another thread during 80 passes. This guarantees individual reads and ordered native mutations. Use the fixed query API for a consistent multi-field view, and perform application mutations on the server loop.

After the fix, 598 checks passed across the service binding, authentication, audit, handlers, zombie, TLS, real HTTP and gRPC groups. The subsequent paired run also passed the new cross-flow and observer tests. These are compatibility checks against existing policy, without an independent security assessment.

## Shell, Orvix and in-process hooks

The explicit Rust service selection passed 130 checks with the release wheel, including all four [real local Orvix scenarios](../../tests/integration/test_r3_13_real_local.py), the original example, Shell unit tests, restart, zombie and inline hooks. The Linux local executor used takflow `16a5acdddcb3`, Orvix binary revision `59855f64e3c2` and a Go child executable with SHA-256 `d142b59b1b999eea34c35171c706047466823cf7a7c97454bb43fe0aac970ed1`. No remote job system was exercised.

Two jobs shared a token. The tests checked generated script and output paths, event and meter reports, a start ledger, sidecar status, requeue before deferred spawn, missing source, restart and lost acknowledgement. A genuine child report reconciled an uncertain submission. An old callback could neither abort a new attempt nor clear a pending acknowledgement. Inline tests ran before, body and after callbacks in order and admitted the next task after completion.

Immediately before spawning a process the host still checks its local launch token and attachment. The live engine checks the generation, attempt, service state, begun flag, capacity and exact reservation. A registry rebuild for an unrelated Flow leaves a retained job eligible. A lost reservation prevents that job from starting. A result already classified as uncertain retains its reservation until confirmation.

## Startup and fixed read handoff

`test_handoff.py` starts the same Python server with zero or two local flows.
A fresh start runs local work once. A valid primary or backup replaces the
whole registry, including a colliding path, and holds scheduling for recovery.
Two corrupt files prevent scheduler startup and remain untouched on shutdown.
Readers and the final save use the same immutable root. Direct restore outside
startup also invalidates the whole root while existing readers keep the old one.

The Rust run passed 150 checks across handoff, lifecycle, recovery, versions,
background and final saves, restore, capture validation and periodic writes.
