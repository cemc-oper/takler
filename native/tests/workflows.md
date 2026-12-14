# Local workflow acceptance

Use the [M13 wheel set and paired tools](default-core.md) on Linux
x86-64, CPython 3.14.3. Leave the scheduler setting unset for the
candidate. The explicit Python control uses an independent Bunch.
The tests below build on the same runtime revision, and include both
[ways to start the Python service](service.md). The original step 3
script and the HTTP and gRPC entry checks passed again in the installed
native suite.

## Forecast trace

Run `python -B -m pytest -q native/tests/python/test_forecast_workflow.py`.
The [synthetic definition](python/test_forecast_workflow.py) round-trips
through the public codec. The scheduling clock advances from 06:00 to
06:07 on 2026-12-14. The submission hook records decisions in memory.
Random execution identifiers are checked for uniqueness and ownership
without exporting them.

| Minute | New submission | Holder of the ingest worker after the scan |
| ---: | --- | --- |
| 0 | `/ingest/source` | source |
| 1 | None with ready set and one row | source |
| 2 | `/forecast/check` with two rows | source |
| 3 | None after the check completes | source |
| 4 | `/forecast/daily` for 20261214 | daily |
| 5 | `/forecast/daily` for 20261215 | daily |
| 6 | `/forecast/archive` | archive |
| 7 | None | none |

Both executions matched all five submissions. A late completion from
the first daily attempt failed before releasing the second reservation.
Each valid completion released its own slot. The final Bunch was complete.

## Downstream execution

Repeat [the export and paired job commands](downstream.md#export-and-execution)
with the [M13 host](default-core.md), once with the setting unset and
once with `python`. Use the four real local tests in the second command
and independent evidence directories. Both passed all 18 takflow
contracts at `16a5acdddcb3` and all four paired cases. These runs used
the Go client at `c8e2a25bfc8c` and Orvix at `59855f64e3c2`.

| Case | Observed per host |
| --- | --- |
| Completion and restart | Both receipts matched the script PIDs. Both output files contained their expected markers. Two starts before and after restart, with a halted checkpoint, zero slots and a rejected stale report. |
| Pending requeue | Queued with no sidecar, no process marker and zero slots. |
| Missing source | Only the second child started. The failed submission released the only slot. |
| Lost acknowledgement | The first receipt matched the running job before Init. Its slot blocked the second child until confirmation. Both completed, leaving zero slots. |

The ten starts across the two fresh runs had distinct attempt IDs. Keep
the raw ledgers private. The separate EXE-003 run used takflow
`1e108ecdf`, ran seven jobs with at most two simultaneous holders and
left the merge queued after an injected exit 7. Local Orvix ran the
scripts. Slurm and Donau coverage ends at command rendering.

## Extensions

Run the [extension workflow](python/test_extension_workflow.py) with
`test_{live_hooks,hooks,callbacks,lifetime}.py` in the same directory
and `tests/unit/core/test_async_task_rejection.py`. All 39 cases passed.
The paired workflow observed one before, submit, report and inline
callback each across two scans. The custom Task completed inside its
hook. Reentrant submission while holding the last slot failed without
allocating an identity. The downstream `@task` then ran on the original
Python object and released the slot. Changing an old reference after
replacement left the new task untouched. The native cases also checked
revocation, rejected hooks, unwinding exceptions and late callbacks.

## Live clients

Set `TAKLER_QUERY_GO_CLIENT` to the paired binary. Run
[the active attempt test](python/test_workflow_clients.py) and
[transport checks](python/test_transports.py) with and without the
Summary wheel. All ten checks passed in each environment, including
both HTTP and gRPC. The client uses a real Init and Complete for a
controlled task. The other Flow remains independently controllable
through the TUI service. The test brackets each Go full read with
Python snapshots, checks the completion record and compares each
summary with the TUI view. Cancelling a poll keeps the prior view.
Reconnect after Replace sees an invalidation and rebuilds the tree.

The separate authentication interceptor and TUI refresh selections
(`tests/integration/server/test_auth_interceptor.py` and
`tests/integration/tui/test_query_view.py`) passed 29 checks together.
These include missing and rejected credentials, disconnect, delayed
responses and invalidation. The transport tests also confirmed idle
lease reclamation. See [the installed receiver matrix](default-core.md#summary-and-live-transports)
for page counts.

## Recovery and jobs

Recheck the five [M13 scenario reports](default-core.md#scenarios)
against their job outcomes and cleanup histories. The scheduler, server,
bindings and Cargo sources are unchanged from `b56fef51b`. The three
Python/gRPC fault cases use isolated working directories. The clean
restart also ran on Go/HTTP. The [local Orvix cases](#downstream-execution)
independently exercise a lost acknowledgement, stale completion and
prelaunch cancellation.

| Case | Local evidence |
| --- | --- |
| RCV-001 twice | Three jobs each. Restart restored a halted service, accepted an in-flight child and left queued work blocked until resume. No rerun of completed work. Final limit zero. |
| RCV-002 | Two jobs. A damaged primary selected the previous backup and omitted primary-only nodes. Damage to both files refused startup with exit 1. |
| RCV-003 | Three jobs. SIGKILL ended the service with exit −9. The last durable file was unchanged. The restored image lacked a later completion and submission. The external process was reconciled separately and no automatic resubmission occurred. |
| RCV-004 | Four jobs. Two write failures preserved the primary and backup. Child reports remained valid during the halt. A successful save cleared the checkpoint failure and preserved a manual halt. Final limit zero. |

All 15 job identities were distinct. Fourteen had two successful child
commands each. The deliberately quiet process in RCV-003 had one, and
was reclaimed without a final report. All 11 server exits matched their
expected status and released their listeners without forced cleanup.
None of the 15 separate Orvix script PIDs across the M13 and M14
paired runs remained in the local process table at review time.
These checks cover the last durable state. They do not guarantee
exactly-once execution of an unrecorded external effect after a crash.

## Merge review

No unresolved scheduler, recovery or Python extension regression in
these local workflows blocks merging the branch. Replaying the active
client check exposed three test assumptions. A calendar update can
advance revisions between two reads. Replace invalidates a subtree,
so a stale delta needs the TUI's normal fresh read. Replace also begins
the new Flow. Pausing just that Flow before replacement preserves
a stable queued state while the separate active child keeps running.
The [client regression](python/test_workflow_clients.py) covers all three.
It continues to check node identity, status, ordering and completeness.

One integration dependency must move with the merge. The scenario
runner needs `takler[http,server,tui]` and a lock including the sibling
binding. The [isolated paired checkout](default-core.md#independent-checks)
reproduced the stale lock and passed both live smoke cases after the
change. Recheck it against the merged checkout.

The [M12 boundaries](preview-review.md#restrictions-and-conditions-for-a-new-decision)
still apply to deployment. Record external clusters, real business
traffic, cross-host storage, other platforms and G0 as untested here.
OBS-01 is still open for the instrumented observer. Keep the historical
performance evidence separate. Follow up on concurrent CLI startup,
the [long fixture setup](default-core.md#application-regression), wide
read budgets, scheduling tail latency and checkpoint overlap in M17.
The small workflow suite supplies correctness checks for those topics.
