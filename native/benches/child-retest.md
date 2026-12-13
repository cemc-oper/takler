# M12 mixed-service child receipts

The [original CAP-002 and CAP-003 repeats](capacity-retest.md#repeat-on-the-query-repair)
verified real command successes through the jobs' outputs. Those workloads
do not time each child CLI. Keep them as the primary comparison. These
separate runs add the suite's CAP-004 receipt tracer and preserve all
other workload settings and the original latency and resource criteria.

## Method

Use the [same service and suite environments](../tests/performance-revalidation.md#query-publication-repair)
with the [14 verified wheels](query-repair.sha256), the original sampling
launcher, CPython 3.14.3 on Linux x86-64 WSL2 and loopback gRPC. Use the
[original setup](candidate.md#scenario-environment) in the suite checkout.
Set `S` to this scheduler checkout and `PY` to the isolated suite Python.
Use a fresh private directory outside the checkouts for each run. Run
sequentially with no competing workload.

```bash
umask 077
unset SCENARIO_MONITOR_CONFIG
"$PY" -B "$S/native/benches/mixed_receipts.py" --runs-dir "$PRIVATE/receipts-short" CAP-002
"$PY" -B "$S/native/benches/mixed_receipts.py" --runs-dir "$PRIVATE/receipts-long" CAP-003
```

The [supplementary runner](mixed_receipts.py) checks the hashes of the
suite configuration and the tracer. It changes only `SCENARIO_CHILD` on
the detached job Flow in that suite process. The wrapper adds process
and tracing overhead and its path changes the serialized definition.
The measured interval runs from launching the real traced CLI through
its exit, as in the [CAP-004 monitor](joint.md#how-to-read-the-monitor).
The supervisor process itself is outside that interval. Check the worker
path, attempt, successful output and four ordered calls per job. Require
a single successful RPC inside each CLI with the expected method, both
meter values and no overlap between commands for the same attempt.
[Fourteen tests](../tests/python/test_mixed_receipts.py) include missing,
duplicate, interleaved, misattributed and unsuccessful receipts.

Run [review.py](review.py) on each private run directory. Retain all
observations. Check unrounded times and the suite verdict separately.
Times are in milliseconds. Report midpoint medians, nearest upper ranks
and possible checkpoint overlap as in the [five service loads](capacity-retest.md#method).
The save population is a subset. A dash denotes an unobserved value.
Apply the 200, 500 and 1,000 ms child p95, p99 and maximum limits to
each whole run and its save population wherever measured. Command
types are a diagnostic breakdown. The 50 and 250 ms loop p99 and
maximum limits cover the whole interval, including startup.

## CAP-002 with child timings

Four rounds in 120 s produced 16 real Shell jobs, 32 meter updates
and 64 successful traced calls. All attempts, outputs and limit holders
matched. No retry, failed command, callback error or missed deadline
was observed. The five periodic writes overlapped two summaries and
two full streams. The 60 summary reads used 60 RPCs and 6,743,329
reply bytes. The 60 full streams used 420 RPCs and 46,357,614 bytes.
All reads completed.

| Operation | n | Median | p95 | p99 | Max | Save n | Median | p95 | p99 | Max |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Loop | 12045 | 1.273 | 2.230 | 2.467 | 26.125 | 49 | 1.161 | 3.443 | 26.125 | 26.125 |
| Summary | 60 | 12.604 | 24.263 | 32.636 | 32.636 | 2 | 21.602 | 30.386 | 30.386 | 30.386 |
| Full stream | 60 | 76.334 | 94.278 | 132.532 | 132.532 | 2 | 67.892 | 74.239 | 74.239 | 74.239 |
| Child CLI | 64 | 134.370 | 179.878 | 191.401 | 191.401 | 1 | 140.393 | 140.393 | 140.393 | 140.393 |
| Before RPC | 64 | 106.918 | 128.119 | 139.156 | 139.156 | 0 | — | — | — | — |
| Child RPC | 64 | 5.154 | 18.601 | 28.904 | 28.904 | 0 | — | — | — | — |
| After RPC | 64 | 22.210 | 40.270 | 42.427 | 42.427 | 1 | 23.330 | 23.330 | 23.330 | 23.330 |
| Init | 16 | 172.114 | 191.401 | 191.401 | 191.401 | 0 | — | — | — | — |
| Meter 50 | 16 | 131.612 | 147.317 | 147.317 | 147.317 | 1 | 140.393 | 140.393 | 140.393 | 140.393 |
| Meter 100 | 16 | 131.856 | 150.050 | 150.050 | 150.050 | 0 | — | — | — | — |
| Complete | 16 | 130.905 | 140.119 | 140.119 | 140.119 | 0 | — | — | — | — |

The whole-run loop and CLI tails met the original cutoffs. Only the
exit phase of one Meter 50 command overlapped the save envelope.
Its end-to-end 140.393 ms observation contains no RPC during the
write. This single observation cannot characterize a tail.
The [larger control](joint-retest.md#live-equal-revision-control)
records 12 Meter commands entirely inside saves.

The 117 resource samples peaked at 354.30 MiB RSS, 3.47 MiB of artifacts
and 25 processes. Free RAM stayed above 29 GiB. Among 120 version
samples the last still had 24 summary snapshots and one query lease.
It had no predecessor, full lease, in-flight capture or reserved work.
The server exited normally and released its listener.
