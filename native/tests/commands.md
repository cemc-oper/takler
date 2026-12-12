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
