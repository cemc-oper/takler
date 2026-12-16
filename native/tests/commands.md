# Scheduling command boundary

The Rust [command enum](../crates/takler-core/src/command.rs) accepts typed observations. The offline test adapter and the Python binding use the same operations. The engine never reads time, starts a job or authenticates a transport. Each committed command carries its visible revision and the paths and field groups that actually changed. For compound host calls, use `execute` with one final `commit`. Calling `apply` while such a call is open is rejected.

| Input | Core operation | Observable result |
| --- | --- | --- |
| Local object registration or remote load | Load, LoadMany, AppendChild | Ordered tree with stable node handles, no implicit scheduling |
| Local subtree change, flow replacement or deletion | ReplaceChild, DeleteChild, Replace, Delete | Structural change or unchanged old generation on failure |
| Begin, suspend, resume, requeue | Begin, Suspend, Resume, Requeue | State, begun bit and reset scope |
| Force node, event, run, free-dep | Force, Free, Batch with typed Control | One result per path, in caller order |
| Change an expression or inspect dependencies | SetTrigger, Evaluate, Check | Bound boolean, completion effects or failure |
| Calendar or resource change | Clock, Capacity | Updated flow clock or actual capacity |
| Server halt, resume or stop | Halt, HaltCause, ResumeService, Shutdown | Service causes independent from node statuses |
| Select work and authorize a launch | Start, Next, Cancel, Authorize, CanStart | Budget yield, ticket, rejection or end of round |
| Host execution outcome | Settle, Failure | Submitted, inline terminal, definite failure or uncertain submission |
| Authenticated child init, complete, abort | Report with source attempt and typed report | Attempt-scoped transition or rejection |
| Authenticated child event, meter | Event, Meter | Typed, bounded target update in the source flow |
| Offline replay or inspection | Scan, Inspect, Usage | Ordered submissions, task state or holders |
| Server status, ping, coroutine inspection | Read service state or inspect the Python host | No scheduling mutation |

`Changed` and `Unchanged` describe visible records. A successful step can advance a private cursor or produce a ticket with no visible write. `Rejected` means no item succeeded and no state was published. `Partial` preserves earlier writes if a later operation fails and retains individual batch errors. The host handles remote authorization, request parsing, zombie classification, launch effects, checkpoint I/O and audit logging before or after the appropriate scheduling operation. The integer attempt in an offline trace is never accepted as a remote credential.

The [fixed trace](../crates/takler-core/tests/replay.rs) compares all 80 steps. [Command tests](../crates/takler-core/tests/commands.rs) inject explicit clock values, stale identity and inline completion, verify revision boundaries and check partial batches.

## M8 replay evidence

The M8-10 build passed 81 workspace tests. The Python writer at `16e11efc9b09` and the development checkout each passed the 11 focused binding, hook, delayed-callback and shadow tests on CPython 3.14.3. The initial attempt to capture against the original checkout exposed a driver assumption about the optional backend selector. The capture now also accepts the pre-selector Python scheduler. A writer explicitly selecting Rust is rejected. All 80 recorded steps matched. An altered submission fails at the first differing slice. Missing clock, slice or external outcome observations are independently classified as incomplete and never inferred.

The [interleaving generator](../tools/reference/interleave.py) matched 250 generated cases, 3,530 steps and 582 simulated submissions. It includes two flows, shared limits, repeated tasks, time jumps, halts, event and meter changes, control commands and child reports. It compares order, task identity presence, status, repeat, latches, values, total tokens and exact holder paths after each step. The built-in executor has a fixed successful outcome for these generated cases. Separate launch tests inject definite failure and uncertainty. The two earlier differential suites still match 150 structural cases (1,188 steps) and 150 scheduling cases (752 steps).

From the development checkout with the matching `takler-core-native` wheel installed, use a private directory for `PRIVATE`. Set `REFERENCE_SRC` as described in [scheduler compatibility](../README.md#scheduler-compatibility).

```sh
cargo test --locked --manifest-path native/Cargo.toml --workspace
cargo build --locked --manifest-path native/Cargo.toml -p takler-core --example interleave --example trace --example tree_trace
export PYTHONPATH="$REFERENCE_SRC"
.venv/bin/python -B native/tools/reference/interleave.py --failure "$PRIVATE/interleave-mismatch.json"
.venv/bin/python -B native/tools/reference/tree.py
.venv/bin/python -B native/tools/reference/differential.py
.venv/bin/python -B -m pytest -q native/tests/python/test_{binding,callbacks,hooks,shadow}.py
```
