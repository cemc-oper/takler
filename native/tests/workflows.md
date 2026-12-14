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
