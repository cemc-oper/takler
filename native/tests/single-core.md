# Single scheduler migration

Start with the [archived merge](dual-core.md) and its Python reference.
A service owns one live Bunch. Detached definitions can be built,
serialized and inspected before installing a service, including on a
client without either extension. Only the server needs the scheduler
binding. No separate scheduler process is involved.

## Dependency inventory at the merge

| Area | Remove or redirect | Preserve |
| --- | --- | --- |
| Scheduler | Remove `PythonBackend`, `_process_python_flow`, `_python_flow_work` and the control for selecting a second engine. Route timed scans and `travel_bunch()` through the same Rust cursor. | Python event loop, clock input, slice limits, halt checks, exception policy and custom hooks. Manual visits retain the calendar. |
| Nodes and submissions | Use native readiness, preparation, authorization, settlement, report identity and slot updates on registered nodes. Fail closed if a live registration is missing. | Detached builder values, original Python objects, synchronous Task overrides, inline bodies and external launchers. A hook can stop or replace a flow. |
| Commands and versions | Drop Python scheduler guards and owner-name tests in Load, Replace, Begin, report and delta processing. Bind each published version to the active core. | Ordered per-target batch outcomes, validation, staged publication, request mapping, credentials and transport policy. |
| Recovery | Select live validation by actual tree ownership, including a directly attached checkpoint manager. | Standalone format-v3 codecs, atomic file rotation, backup selection, restored halt and stale handle revocation. |
| Clients and packaging | Remove selectors from current CI, development tests, release probes and benchmarks. Reject attempts to select the obsolete scheduler. | Server extra, pure client, optional Summary, HTTP/gRPC, the pinned original build and separate old/new worker processes. |
| Evidence | Move pairwise forecast, hook, service, page-cost and recovery assertions onto the current service. Replay historical commands with [fixed scans](fixtures/shadow-scans.json). | Built-in assertions including late attempts and slot history, negative replay cases and original Python capture tools. |

The manual visit regression fails on the archived merge if Python
`Task.check_dependencies` is forbidden. The new test exercises both
sides of a shared slot and skips an unbegun Flow. Both entry paths
recheck the owner, registration and service state before scanning.
An extension that halts the service from its calendar update prevents
any later dependency callback in that pass.
