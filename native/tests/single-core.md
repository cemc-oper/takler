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

## Rust decisions and resource edits

The server has no Python scheduling loop or alternative attempt check.
The [live hook regression](python/test_live_hooks.py) reproduces a gap
in the old registration path. A task appended inside another task's
submission could run as a detached builder. A live node without a
registration now rejects the operation before any identity or external
effect. Once its parent ticket settles, the next operation registers
the child and checks actual capacity.

Service API 4 and `takler-core-native==0.1.2` add a single resource
reconciliation command for `Task.update_limits()`. It checks all claims
before changing any holder, including reservations in progress. Repeating
a reconciliation has no further effect. A status-only edit still requires
an explicit reconciliation. Tests cover a busy later pool, no partial
acquisition, recovery of imported claims and a second release. The
original 159 public signatures are unchanged.

## Configuration and service binding

`TAKLER_CORE_BACKEND` is now checked only to diagnose old
configurations. An unset variable and the former value `rust` construct
the same [ServiceCore](../../src/takler/_native/service.py). Remove an
old `python` setting before starting the service. Unknown values,
including the empty string, fail before attaching an observer.
The diagnostic `scheduler.core_backend.state_owner` remains available.

Load, Replace and bulk publication retain their extension and writer
guards. Native delta selection no longer has a second path. A manager
attached directly to a live tree also uses Rust recovery validation,
even when there is no query scheduler. A detached codec can still read
a document on a client-only installation. The regression selections
passed 37 owner and registration checks, 329 query and recovery checks
and six diagnostic tests. A separate launch check covered both entry
points and a ten-task release. Optional Summary is covered separately.

## Calls and fixed reads

Task subclasses and the built-in execution path share the hook sequence.
Rust checks capacity during preparation and authorization. A rejected
submission still obtains the detailed blocking reason. A stale release
cannot consume a newer attempt. Custom parameter hooks can still change
the values that the executor sees.

Counting binding calls for one built-in task reduced field reads from
eight to four, writes from seven to one and commits from nine to three.
The remaining write records the submission time. These are call counts,
not a latency estimate. A fixed reader now uses the same revision for
recursive container status as for its child descriptors. The regression
reads the submitted snapshot again after the live task completes.

The focused run passed 134 tests. The wider run passed 703, excluding
one check that needs the optional Summary wheel. Four Orvix cases
produced five distinct starts and all five processes exited.

## Test and build audit

Current tests always check ownership and recovery, including the
getting-started Path parameter. Only migration diagnostics exercise a
legacy environment setting. The [binding probe](../benches/binding.py)
checks a fixed callback order. [Shadow capture](../tools/reference/chain.py)
requires the original checkout. For historical commands and the former
two-engine matrix, use the scripts in the [archived merge](dual-core.md).
The original installed scheduler remains a separate process in recovery
rehearsals. Python in the [receiver matrix](../tools/reference/matrix.py)
is the supported pure client.

The locked server extra supplies the binding. The remaining Python
dependencies also serve the public model, host, transports, extensions,
clients or development tools. CI already runs the default service and
checks the install variants separately. Neither the lock nor CI requires
another scheduler job.

On Linux x86-64 with CPython 3.14.3 the five isolated wheel installs
passed for client, server, HTTP, TUI and server plus Summary. The 175
affected tests passed with Summary available, including the real decoder.
The source unit run without Summary passed 3,229 tests with two expected
skips and 12 warnings. All nine CI coverage checks passed.

| Scope | Coverage | Required |
| --- | ---: | ---: |
| Client and protocol | 87% | 85% |
| Serialization | 89% | 85% |
| Schema | 99% | 85% |
| Flow replacement | 93% | 85% |
| Auth, zombie, audit, TLS | 91%, 97%, 95%, 100% | 85% each |
| TUI | 62% | 60% |

The 159 public signatures and the recorded object and exception checks
matched. The lock, Ruff, shell syntax and whitespace checks passed.
