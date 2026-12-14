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
