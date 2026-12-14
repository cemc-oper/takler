# M12 service retest with checkpoint worker cleanup

Use the [verified application](../tests/performance-revalidation.md#checkpoint-process-lifetime-repair)
and [exact artifacts](checkpoint-repair.sha256). These results cover
`0.1.1.dev342+gfe51e02a5` on Linux x86-64 under WSL2 with CPython
3.14.3, gRPC and the Rust service API 3 owner. Python still starts
the server and Python remains the default scheduler. The
[query repair results](capacity-retest.md#repeat-on-the-query-repair)
and [original service results](service-capacity.md) use earlier wheels.

## Method

Follow the same [commands](service-capacity.md#reproduction),
[observation procedure](capacity-retest.md#method) and
[frozen limits](acceptance.md). Run one workload at a time in
fresh, private directories. Independently verify each report,
service owner, listener closure, process exit, attempts, resources
and [unrounded limits](repairs.md#unrounded-latency-checks).
Include loading, startup and shutdown samples from the 10 ms grid.

Unless marked otherwise, times are milliseconds. Use midpoint medians
and nearest upper ranks. Save columns are subsets with possible overlap
between the lower bound on temporary creation and the upper bound on
primary rename. A dash means no observations. Timing a call that fits
entirely within a write needs separate evidence. Retained objects
are sampled once a second with weak references. Tables give peak / final counts.
The sampled RSS and artifact sizes are maxima for all owned processes
and files. Free memory and disk are minima. Disk and swap observations
come from monitor runs.

## CAP-001 halted tree

All 18 reads succeeded with no retry or RPC failure. The seven
observed publications overlapped one 100k summary and two 100k
full streams. All six requests at that size returned 101,051 nodes
apiece. The first summary took 953.357 ms and the first full stream
10,868.558 ms. The 5,000 ms summary target excludes full streams.
The three sizes retained the five field groups and the 90,000-byte
wide field. Counts and traffic matched the [previous run](capacity-retest.md#cap-001).

| Operation | n | Median | p95 | p99 | Max | Save n | Median | p95 | p99 | Max |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Loop | 19018 | 1.407 | 5.829 | 8.000 | 179.697 | 1206 | 0.946 | 2.075 | 2.209 | 3.446 |
| 1k summary | 3 | 5.852 | 17.894 | 17.894 | 17.894 | 0 | — | — | — | — |
| 1k full | 3 | 64.300 | 119.260 | 119.260 | 119.260 | 0 | — | — | — | — |
| 10k summary | 3 | 51.393 | 120.405 | 120.405 | 120.405 | 0 | — | — | — | — |
| 10k full | 3 | 606.906 | 1027.469 | 1027.469 | 1027.469 | 0 | — | — | — | — |
| 100k summary | 3 | 593.597 | 953.357 | 953.357 | 953.357 | 1 | 517.016 | 517.016 | 517.016 | 517.016 |
| 100k full | 3 | 6669.891 | 10868.558 | 10868.558 | 10868.558 | 2 | 6520.492 | 6669.891 | 6669.891 | 6669.891 |

| Read | RPCs | Reply bytes |
| --- | ---: | ---: |
| 1k summary | 3 | 341421 |
| 1k full | 27 | 2674329 |
| 10k summary | 15 | 3404748 |
| 10k full | 162 | 23448282 |
| 100k summary | 150 | 34049058 |
| 100k full | 1488 | 231184089 |

| Phase | n | Median | p95 | p99 | Max | Over 250 ms |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| setup | 127 | 1.370 | 6.549 | 11.088 | 15.514 | 0 |
| measure-1000 | 4033 | 1.370 | 2.278 | 2.949 | 32.315 | 0 |
| build-10000 | 404 | 3.567 | 6.360 | 15.305 | 20.789 | 0 |
| measure-10000 | 3630 | 1.288 | 2.247 | 2.570 | 9.260 | 0 |
| build-100000 | 4222 | 3.864 | 6.362 | 23.416 | 179.697 | 0 |
| measure-100000 | 6602 | 1.095 | 2.352 | 6.438 | 15.293 | 0 |

The largest delay during the run fell from 4,720.774 to 179.697 ms.
Whole-run p99 went from 6.264 to 8.000 ms and the largest build's p99
rose from 6.345 to 23.416 ms. No tick crossed 250 ms. Both loop
populations and both measured summary populations met their limits.
This halted load ran no jobs.

| Load | Samples | RSS MiB | Artifact MiB | Processes | FDs | Threads | Free RAM GiB | Free disk GiB | Swap rise MiB |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| CAP-001 | 190 | 1911.41 | 287.23 | 4 | 60 | 47 | 28.37 | — | — |

| Load | Samples | Seen | Old roots | Snapshots | Captures | Query leases | Full leases | Active or waiting | Reserved |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| CAP-001 | 193 | 57 | 1 / 0 | 2 / 1 | 0 / 0 | 1 / 1 | 1 / 0 | 1 / 0 | 0 / 0 |

## CAP-002 mixed load

Four rounds over 120.0004 s completed 16 distinct Shell attempts and
32 Meter updates. The lower and upper bounds on job concurrency were
both four. All 64 child commands passed. The two concurrent readers
completed 60 summaries and 60 full streams without retry or error.
One summary and one full stream overlapped the four observed saves.
No latency sample exceeded the loop limits. There are only 38 loop
samples in the overlap subset. Its p99 is also its maximum.

| Operation | n | Median | p95 | p99 | Max | Save n | Median | p95 | p99 | Max |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Loop | 12055 | 1.280 | 2.229 | 2.388 | 25.867 | 38 | 1.180 | 2.126 | 3.354 | 3.354 |
| Summary | 60 | 12.001 | 25.165 | 29.161 | 29.161 | 1 | 29.161 | 29.161 | 29.161 | 29.161 |
| Full stream | 60 | 68.228 | 94.325 | 103.745 | 103.745 | 1 | 76.250 | 76.250 | 76.250 | 76.250 |

| Read | RPCs | Reply bytes |
| --- | ---: | ---: |
| Summary | 60 | 6743111 |
| Full stream | 420 | 46348816 |

| Load | Samples | RSS MiB | Artifact MiB | Processes | FDs | Threads | Free RAM GiB | Free disk GiB | Swap rise MiB |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| CAP-002 | 117 | 355.03 | 3.44 | 25 | 146 | 94 | 29.97 | — | — |

| Load | Samples | Seen | Old roots | Snapshots | Captures | Query leases | Full leases | Active or waiting | Reserved |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| CAP-002 | 120 | 34 | 1 / 0 | 23 / 23 | 0 / 0 | 1 / 1 | 1 / 0 | 1 / 0 | 0 / 0 |

The short run ends with 23 cached summary snapshots, one active
query lease, no predecessors and no full leases. It has no expiry
phase. Both unmodified mixed loads record successful child commands
without individual CLI timings. Separate runs with
[receipt tracing](child-retest.md#method) cover those intervals.

## CAP-003 endurance

One continuous run covered 7200.0011 seconds including the first
600 seconds of warmup. The final probe started 7,335.111 seconds
after the workload began. All 240 rounds passed with 960 distinct
Shell attempts, 1,920 real Meter updates and 3,840 successful child
commands. Both process concurrency bounds were four. The service
published 365 checkpoints through settling.

| Operation | n | Median | p95 | p99 | Max | Save n | Median | p95 | p99 | Max |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Loop | 733242 | 1.233 | 2.193 | 2.358 | 33.489 | 4060 | 1.166 | 2.158 | 2.321 | 29.043 |
| Summary | 3600 | 10.234 | 18.700 | 23.497 | 46.030 | 25 | 9.088 | 15.569 | 27.894 | 27.894 |
| Full stream | 3599 | 74.505 | 97.240 | 108.563 | 144.589 | 34 | 73.766 | 86.457 | 87.128 | 87.128 |
| Slow reader | 48 | 2018.391 | 2023.186 | 2024.551 | 2024.551 | 4 | 2018.447 | 2024.551 | 2024.551 | 2024.551 |

| Read | RPCs | Reply bytes |
| --- | ---: | ---: |
| Summary | 3600 | 404603795 |
| Full stream | 25193 | 2780292511 |
| Slow reader | 144 | 7506328 |

The two readers each completed 3,599 operations. The last summary
in the table is a separate check after settling. All 48 slow reads
cancelled after the intended two-second pause without claiming a
complete result. There was no failed query, retry or callback error.
No wakeup exceeded 250 ms. Both whole-run and possible save p99
were below 50 ms.

| Phase | n | Median | p95 | p99 | Max | Over 250 ms |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| setup | 130 | 1.366 | 6.191 | 6.460 | 7.187 | 0 |
| warmup | 59906 | 1.252 | 2.213 | 2.368 | 29.446 | 0 |
| steady | 659512 | 1.229 | 2.190 | 2.356 | 33.489 | 0 |
| settle | 13694 | 1.311 | 2.225 | 2.376 | 5.920 | 0 |

### Growth and expiry

Recalculated the first and last 600 seconds of steady state from
the raw resource samples. Their 582 and 588 samples had median
timestamps 1.666490 hours apart. The RSS slope uses this interval.

| Measure | First | Last | Change | Limit |
| --- | ---: | ---: | ---: | ---: |
| RSS MiB | 263.10 | 298.48 | 21.234 MiB/h | 64 MiB/h |
| FDs | 62 | 62 | 0 | 32 |
| Threads | 50 | 51 | 1 | 32 |

| Load | Samples | RSS MiB | Artifact MiB | Processes | FDs | Threads | Free RAM GiB | Free disk GiB | Swap rise MiB |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| CAP-003 | 7113 | 539.57 | 62.11 | 25 | 146 | 123 | 29.84 | — | — |

| Load | Samples | Seen | Old roots | Snapshots | Captures | Query leases | Full leases | Active or waiting | Reserved |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| CAP-003 | 7297 | 1886 | 1 / 0 | 29 / 1 | 1 / 0 | 1 / 1 | 2 / 0 | 1 / 0 | 1 / 0 |

The 135-second settling phase included 134 quiet samples before
the final query. The last of these was 237.409 ms before that query.
It showed zero old versions, snapshots, captures, query and full
leases, waiting work and reservations. The last summary created a
new snapshot and one query lease. Shutdown succeeded without forced
cleanup and released the listener. The two-hour sample cannot
establish memory behavior over longer deployments.

## CAP-004 small monitor

The 34-node monitor ran 25 actions across four windows, including
four disconnects and the expected denial. No action was missed,
retried or reset. The real Shell job completed three child commands.
Both observed saves missed all command and window operations.
Only the loop has a measured save subset here.

Scheduled times include dispatch. First paint starts when opening
the Textual window. The headless marker detail bound includes
validation and handoff after the view is ready. Equal requires
successful ReadSince calls at the same revision. Sparse requires
a changed marker. CLI times include process creation through exit.

| Operation | n | Median | p95 | p99 | Max | Save n | Median | p95 | p99 | Max |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Loop | 2137 | 1.229 | 2.188 | 2.341 | 61.835 | 27 | 1.387 | 2.168 | 2.197 | 2.197 |
| Loop in windows | 219 | 1.195 | 2.139 | 2.268 | 2.301 | 0 | — | — | — | — |
| Scheduled first summary | 4 | 23.691 | 216.571 | 216.571 | 216.571 | 0 | — | — | — | — |
| Textual first paint | 1 | 531.776 | 531.776 | 531.776 | 531.776 | 0 | — | — | — | — |
| Marker detail bound | 15 | 1.748 | 4.251 | 4.251 | 4.251 | 0 | — | — | — | — |
| Detail RPC | 37 | 1.671 | 13.218 | 16.094 | 16.094 | 0 | — | — | — | — |
| Unchanged marker | 4 | 8.586 | 11.412 | 11.412 | 11.412 | 0 | — | — | — | — |
| Scheduled equal | 4 | 8.586 | 11.412 | 11.412 | 11.412 | 0 | — | — | — | — |
| Scheduled sparse | 8 | 9.727 | 13.189 | 13.189 | 13.189 | 0 | — | — | — | — |
| Catch-up | 4 | 8.466 | 11.785 | 11.785 | 11.785 | 0 | — | — | — | — |
| Expected denial | 1 | 2.240 | 2.240 | 2.240 | 2.240 | 0 | — | — | — | — |
| Child CLI | 3 | 128.818 | 146.640 | 146.640 | 146.640 | 0 | — | — | — | — |
| Before first RPC | 3 | 103.919 | 112.673 | 112.673 | 112.673 | 0 | — | — | — | — |
| Child RPC | 3 | 4.892 | 7.679 | 7.679 | 7.679 | 0 | — | — | — | — |
| After last RPC | 3 | 20.433 | 26.288 | 26.288 | 26.288 | 0 | — | — | — | — |

| Load | Samples | RSS MiB | Artifact MiB | Processes | FDs | Threads | Free RAM GiB | Free disk GiB | Swap rise MiB |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Small | 21 | 322.12 | 0.01 | 11 | 103 | 77 | 29.97 | 799.65 | 0.00 |

| Load | Samples | Seen | Old roots | Snapshots | Captures | Query leases | Full leases | Active or waiting | Reserved |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Small | 22 | 9 | 0 / 0 | 17 / 17 | 0 / 0 | 8 / 8 | 0 / 0 | 0 / 0 | 0 / 0 |

The loop maximum was 61.835 ms, including startup. The first physical
screen paint took 531.776 ms. The slowest CLI took 146.640 ms. The
monitor is too short to measure snapshot and query lease expiry.

## CAP-004 ten cycles with 100,000 tasks

The 104,728-node service completed ten cycles with four active
jobs and four independent windows. All 65 scheduled operations
ran, including four disconnects and the expected denial. No retry,
reset or unexpected error occurred. All 52 commands used one
successful child RPC each. Of 23 observed publications, 21 fell
in the periodic monitoring interval. The separate recovery check
restored 11 Flows, 4,716 containers, all tasks, the suspended
marker and four completed attempts at meter 10. Rechecked the
81,460,024-byte saved copy against its recorded digest and mode 0600.

| Operation | n | Median | p95 | p99 | Max | Save n | Median | p95 | p99 | Max |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Loop | 69503 | 1.307 | 2.286 | 5.767 | 132.824 | 21648 | 1.229 | 2.156 | 5.273 | 98.555 |
| Loop in windows | 60577 | 1.288 | 2.205 | 2.436 | 9.187 | 18965 | 1.200 | 2.098 | 2.206 | 2.455 |
| Scheduled first summary | 4 | 1625.273 | 1655.417 | 1655.417 | 1655.417 | 0 | — | — | — | — |
| Textual first paint | 1 | 1341.820 | 1341.820 | 1341.820 | 1341.820 | 0 | — | — | — | — |
| Marker detail bound | 45 | 2.388 | 4.142 | 7.700 | 7.700 | 0 | — | — | — | — |
| Detail RPC | 108 | 2.132 | 11.978 | 18.060 | 21.150 | 0 | — | — | — | — |
| Unchanged marker | 4 | 12.837 | 14.554 | 14.554 | 14.554 | 0 | — | — | — | — |
| Scheduled equal | 4 | 12.837 | 14.554 | 14.554 | 14.554 | 0 | — | — | — | — |
| Scheduled sparse | 48 | 9.442 | 14.007 | 15.476 | 15.476 | 0 | — | — | — | — |
| Steady from start | 40 | 8.225 | 11.977 | 13.273 | 13.273 | 0 | — | — | — | — |
| Catch-up | 4 | 8.659 | 11.874 | 11.874 | 11.874 | 0 | — | — | — | — |
| Expected denial | 1 | 6.296 | 6.296 | 6.296 | 6.296 | 0 | — | — | — | — |
| Child CLI | 52 | 128.664 | 179.477 | 182.079 | 182.079 | 0 | — | — | — | — |
| Before first RPC | 52 | 103.805 | 132.837 | 136.735 | 136.735 | 0 | — | — | — | — |
| Child RPC | 52 | 5.179 | 9.180 | 17.502 | 17.502 | 0 | — | — | — | — |
| After last RPC | 52 | 19.746 | 37.314 | 40.041 | 40.041 | 0 | — | — | — | — |

Relative to the [original ten cycles](joint.md#cap-004-100k-with-ten-steady-cycles),
the maximum loop delay dropped from 31,580.700 to 132.824 ms overall
and from 3,153.250 to 9.187 ms during window activity. CLI p95
fell from 478.823 to 179.477 ms and p99 from 616.146 to 182.079 ms.
The whole-run loop p99 increased from 2.326 to 5.767 ms. Scheduled
first summary p95 increased from 1,424.475 to 1,655.417 ms. Both
remained within limits. No measured window read or child command
overlapped a save. Those groups remain unmeasured here.

The control measurements include client time. Each p95 is also the
maximum and p99 for these small groups. Command time includes work
across many loop turns.

| Command | Runs old / new | Total old | Total new | Median old | Median new | p95 old | p95 new |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| load | 11 / 11 | 192511.079 | 16244.205 | 19287.954 | 1527.502 | 21189.646 | 1668.776 |
| begin | 1 / 1 | 38164.807 | 7750.095 | 38164.807 | 7750.095 | 38164.807 | 7750.095 |
| suspend | 7 / 7 | 23372.351 | 1343.456 | 3232.856 | 190.510 | 3530.395 | 197.973 |
| resume | 6 / 6 | 19849.779 | 1150.139 | 3275.043 | 192.188 | 3576.916 | 196.216 |

| Load | Samples | RSS MiB | Artifact MiB | Processes | FDs | Threads | Free RAM GiB | Free disk GiB | Swap rise MiB |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 100k | 684 | 3546.41 | 185.51 | 22 | 140 | 105 | 26.80 | 799.39 | 0.00 |

| Load | Samples | Seen | Old roots | Snapshots | Captures | Query leases | Full leases | Active or waiting | Reserved |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 100k | 693 | 128 | 1 / 0 | 5 / 0 | 0 / 0 | 5 / 4 | 0 / 0 | 0 / 0 | 0 / 0 |

Both monitors stopped normally and released the listeners. No
worker had to be forced down. Neither monitor measures expiry after
135 seconds of idle time. Use [CAP-003](#growth-and-expiry) for that
check on the smaller mixed workload.

## CAP-004 checkpoint probe

Follow the [original extra runs](joint.md#reproduction) with the
[frozen four-window settings](candidate.md#workloads-and-decision)
and the same installed build. For this and subsequent controls
verify two windows of time. The save table uses possible overlap.
For complete containment require the entire operation and its RPCs
to fit between the upper creation bound and the lower primary rename
bound on the same temporary file.

All 37 actions were sent with four disconnects, the expected denial
and no retry or unexpected error. The four scheduled opens and all
244 summary pages completed inside the intended write. All three
marker waves qualified on the first attempt. Twelve of the 20 changed
refreshes, including their calls, were wholly inside writes. Their
longest scheduled delay was 15.065 ms. The four unchanged markers
came with changed revisions. There was no equal-revision sample.

| Operation | n | Median | p95 | p99 | Max | Save n | Median | p95 | p99 | Max |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Loop | 21042 | 1.350 | 5.457 | 6.232 | 127.695 | 5708 | 1.188 | 2.110 | 2.244 | 6.090 |
| Loop in windows | 8946 | 1.267 | 2.193 | 2.465 | 6.090 | 2858 | 1.155 | 2.083 | 2.371 | 6.090 |
| Scheduled first summary | 4 | 924.749 | 1023.151 | 1023.151 | 1023.151 | 4 | 924.749 | 1023.151 | 1023.151 | 1023.151 |
| Textual first paint | 1 | 1286.733 | 1286.733 | 1286.733 | 1286.733 | 1 | 1286.733 | 1286.733 | 1286.733 | 1286.733 |
| Marker detail bound | 24 | 2.616 | 3.225 | 3.318 | 3.318 | 12 | 2.653 | 3.318 | 3.318 | 3.318 |
| Detail RPC | 59 | 2.104 | 17.222 | 28.112 | 28.112 | 30 | 2.119 | 17.899 | 28.112 | 28.112 |
| Unchanged marker | 4 | 6.279 | 10.612 | 10.612 | 10.612 | 0 | — | — | — | — |
| Scheduled sparse | 20 | 9.101 | 14.360 | 15.065 | 15.065 | 12 | 9.665 | 15.065 | 15.065 | 15.065 |
| Catch-up | 4 | 9.036 | 13.003 | 13.003 | 13.003 | 0 | — | — | — | — |
| Expected denial | 1 | 4.740 | 4.740 | 4.740 | 4.740 | 0 | — | — | — | — |
| Child CLI | 24 | 130.536 | 176.244 | 180.540 | 180.540 | 0 | — | — | — | — |
| Before first RPC | 24 | 105.851 | 131.068 | 133.349 | 133.349 | 0 | — | — | — | — |
| Child RPC | 24 | 5.307 | 13.277 | 23.209 | 23.209 | 0 | — | — | — | — |
| After last RPC | 24 | 19.850 | 31.607 | 31.899 | 31.899 | 0 | — | — | — | — |

Compared with the [original checkpoint probe](joint.md#cap-004-100k-checkpoint-probe),
the loop maximum fell from 31,603.293 to 127.695 ms, CLI p95 from
543.356 to 176.244 ms and p99 from 690.668 to 180.540 ms. All four
Init, 16 Meter and four Complete commands had one successful RPC.
None overlapped a write. The control totals include client time.

| Command | Runs old / new | Total old | Total new | Median old | Median new | p95 old | p95 new |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| load | 11 / 11 | 191306.843 | 16381.052 | 19156.895 | 1528.837 | 21137.473 | 1719.344 |
| begin | 1 / 1 | 38615.994 | 7711.085 | 38615.994 | 7711.085 | 38615.994 | 7711.085 |
| suspend | 3 / 3 | 10029.037 | 613.624 | 3244.861 | 193.843 | 3559.376 | 226.017 |
| resume | 3 / 3 | 9883.598 | 580.976 | 3297.850 | 195.185 | 3333.597 | 196.006 |

| Load | Samples | RSS MiB | Artifact MiB | Processes | FDs | Threads | Free RAM GiB | Free disk GiB | Swap rise MiB |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Probe | 207 | 3723.37 | 182.53 | 25 | 164 | 142 | 26.69 | 799.13 | 0.00 |

| Load | Samples | Seen | Old roots | Snapshots | Captures | Query leases | Full leases | Active or waiting | Reserved |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Probe | 211 | 41 | 1 / 0 | 5 / 0 | 0 / 0 | 5 / 4 | 0 / 0 | 0 / 0 | 0 / 0 |

Six publications were observed and five counted toward the periodic
check. The 81,460,009-byte file matched its digest and permissions.
Recovery verified the 104,728 nodes, all four completions, meter 3
and the unsuspended marker. The service exited normally.

## Live equal-revision control

Use the [extra refresh protocol](joint.md#additional-live-equal-revision-protocol)
after the original checkpoint checks. All 157 actions ran, including
four disconnects and the expected denial. No retry, missed request or
reset occurred. Four scheduled opens and all 244 pages fit inside
the initial write. Each of the three changed waves qualified on the
first attempt. Twelve of the 20 changed refreshes and their RPCs
fit inside writes.

Of 124 operations with unchanged markers, 92 held the same revision.
The extra pairs of bursts produced 28, 32 and 32 equal reads out of
40 per pair. Each put 16 equal refreshes entirely inside a write.
The 48 fully contained equal reads gave a maximum scheduled time
of 11.229 ms. All 12 extra Meter commands also fit inside the writes.

| Operation | n | Median | p95 | p99 | Max | Save n | Median | p95 | p99 | Max |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Loop | 29951 | 1.312 | 4.027 | 6.120 | 133.416 | 8638 | 1.188 | 2.120 | 2.237 | 6.314 |
| Loop in windows | 18071 | 1.267 | 2.208 | 2.373 | 6.314 | 5911 | 1.165 | 2.104 | 2.235 | 6.314 |
| Scheduled first summary | 4 | 909.309 | 1006.527 | 1006.527 | 1006.527 | 4 | 909.309 | 1006.527 | 1006.527 | 1006.527 |
| Textual first paint | 1 | 1322.728 | 1322.728 | 1322.728 | 1322.728 | 1 | 1322.728 | 1322.728 | 1322.728 | 1322.728 |
| Marker detail bound | 114 | 2.202 | 2.997 | 3.087 | 3.147 | 57 | 2.191 | 2.984 | 3.147 | 3.147 |
| Detail RPC | 268 | 1.787 | 3.852 | 12.188 | 13.261 | 135 | 1.771 | 3.852 | 12.323 | 13.261 |
| Unchanged marker | 124 | 6.739 | 10.637 | 11.760 | 11.765 | 60 | 6.756 | 11.069 | 11.765 | 11.765 |
| Scheduled equal | 92 | 6.284 | 10.624 | 11.447 | 11.447 | 48 | 6.292 | 10.624 | 11.229 | 11.229 |
| Scheduled sparse | 20 | 9.028 | 13.805 | 14.113 | 14.113 | 12 | 9.238 | 13.805 | 13.805 | 13.805 |
| Catch-up | 4 | 9.870 | 13.759 | 13.759 | 13.759 | 0 | — | — | — | — |
| Expected denial | 1 | 5.911 | 5.911 | 5.911 | 5.911 | 0 | — | — | — | — |
| Child CLI | 36 | 135.267 | 195.686 | 197.975 | 197.975 | 12 | 141.970 | 154.257 | 154.257 | 154.257 |
| Before first RPC | 36 | 108.934 | 143.848 | 155.872 | 155.872 | 12 | 115.455 | 128.628 | 128.628 | 128.628 |
| Child RPC | 36 | 5.184 | 20.824 | 30.699 | 30.699 | 12 | 5.184 | 8.569 | 8.569 | 8.569 |
| After last RPC | 36 | 20.596 | 37.831 | 38.753 | 38.753 | 12 | 21.079 | 23.653 | 23.653 | 23.653 |

All measured limits held in both populations. Relative to the
[original control](joint.md#live-equal-revision-results), loop maximum
dropped from 33,357.499 to 133.416 ms overall and from 21,285.192 to
6.314 ms during possible saves. The largest delay was in the loading
phase. Loop p99 rose from 2.287 to 6.120 ms overall and from 2.208 to
2.237 ms during writes. Both remained below 50 ms.

The 36 child calls included four Init, 28 Meter and four Complete
commands, one successful RPC each. CLI p95 fell from 596.838 to
195.686 ms overall and from 479.265 to 154.257 ms in writes. The
save p95 and p99 are both the maximum at 12 samples. Whole-run CLI
p99 fell from 707.400 to 197.975 ms. The p95 margin is only
4.314 ms. The four concurrent Init calls were the four slowest. Each
row below is one actual process, ordered by total wall time. The
interval before the RPC includes starting the interpreter.

| Command | Before RPC | RPC | After RPC | End to end |
| --- | ---: | ---: | ---: | ---: |
| Init | 137.693 | 30.699 | 29.583 | 197.975 |
| Init | 137.031 | 20.824 | 37.831 | 195.686 |
| Init | 143.848 | 12.474 | 38.753 | 195.076 |
| Init | 155.872 | 6.342 | 26.808 | 189.022 |

The overall pre-RPC p95 fell from 393.887 to 143.848 ms. The maximum
Meter and Complete times were 154.257 and 127.678 ms. Control command
wall times include the Python client.

| Command | Runs old / new | Total old | Total new | Median old | Median new | p95 old | p95 new |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| load | 11 / 11 | 192040.370 | 16054.573 | 19238.315 | 1530.434 | 21297.565 | 1654.282 |
| begin | 1 / 1 | 40538.263 | 7628.156 | 40538.263 | 7628.156 | 40538.263 | 7628.156 |
| suspend | 3 / 3 | 10452.418 | 607.073 | 3403.021 | 196.784 | 3698.256 | 217.654 |
| resume | 3 / 3 | 10302.494 | 573.437 | 3437.509 | 192.145 | 3473.843 | 192.642 |

| Load | Samples | RSS MiB | Artifact MiB | Processes | FDs | Threads | Free RAM GiB | Free disk GiB | Swap rise MiB |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Equal | 294 | 3752.57 | 183.31 | 25 | 166 | 144 | 26.69 | 798.87 | 0.00 |

| Load | Samples | Seen | Old roots | Snapshots | Captures | Query leases | Full leases | Active or waiting | Reserved |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Equal | 299 | 53 | 1 / 0 | 5 / 0 | 0 / 0 | 5 / 4 | 0 / 0 | 0 / 0 | 0 / 0 |

Of nine observed publications, eight counted toward the periodic
check. The 81,460,014-byte checkpoint matched its recorded digest
and mode. Recovery verified the 104,728 nodes, four completions,
meter 63 and an unsuspended marker. The service stopped normally.

## Full stream during real child reports

Repeat the [fifth-reader protocol](joint-retest.md#full-stream-during-real-child-reports)
with `--full-stream`. All three full streams verified the 104,728
nodes, four worker identities, prior Meter values and completion
proof. Every stream from open through close and all 1,161 full
pages were inside the conservative write bounds. Each made 389
successful RPCs including capability and cancellation. All 12 Meter
commands and 60 scheduled refreshes ran within both the write and
the interval from first to last page response, including their RPCs.

| Meter | Prior | Write ms | Stream ms | Pages inside | Commands | Refreshes | Record bytes | Reply bytes |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 61 | 3 | 10271.737 | 9737.828 | 387 | 4 | 20 | 60261763 | 60627695 |
| 62 | 61 | 9964.235 | 6023.318 | 387 | 4 | 20 | 60261770 | 60627702 |
| 63 | 62 | 10134.816 | 6213.756 | 387 | 4 | 20 | 60261773 | 60627705 |

All 157 operations ran without retries, resets or unexpected failures.
The same four opening summaries and 244 pages fit within the initial
write. Three changed waves qualified on three attempts. Twelve of 20
changed refreshes and 48 of 85 equal refreshes completed inside writes.
Another 39 unchanged markers advanced to a newer revision.

| Operation | n | Median | p95 | p99 | Max | Save n | Median | p95 | p99 | Max |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Loop | 30310 | 1.287 | 4.857 | 6.226 | 123.289 | 8871 | 1.064 | 2.242 | 5.971 | 10.251 |
| Loop in windows | 18307 | 1.233 | 2.264 | 5.635 | 10.251 | 6135 | 1.079 | 4.308 | 6.104 | 10.251 |
| Scheduled first summary | 4 | 949.169 | 1062.324 | 1062.324 | 1062.324 | 4 | 949.169 | 1062.324 | 1062.324 | 1062.324 |
| Textual first paint | 1 | 1326.336 | 1326.336 | 1326.336 | 1326.336 | 1 | 1326.336 | 1326.336 | 1326.336 | 1326.336 |
| Marker detail bound | 114 | 2.291 | 5.663 | 110.321 | 115.780 | 57 | 2.515 | 109.558 | 115.780 | 115.780 |
| Detail RPC | 269 | 1.732 | 5.788 | 14.515 | 20.625 | 135 | 1.653 | 10.612 | 16.044 | 20.625 |
| Unchanged marker | 124 | 7.917 | 15.782 | 19.694 | 24.222 | 60 | 9.741 | 16.805 | 24.222 | 24.222 |
| Scheduled equal | 85 | 8.161 | 16.311 | 24.222 | 24.222 | 48 | 9.302 | 17.880 | 24.222 | 24.222 |
| Scheduled sparse | 20 | 8.029 | 13.482 | 14.718 | 14.718 | 12 | 8.182 | 13.482 | 13.482 | 13.482 |
| Catch-up | 4 | 8.819 | 12.043 | 12.043 | 12.043 | 0 | — | — | — | — |
| Expected denial | 1 | 10.053 | 10.053 | 10.053 | 10.053 | 0 | — | — | — | — |
| Child CLI | 36 | 134.071 | 182.112 | 184.067 | 184.067 | 12 | 148.477 | 178.399 | 178.399 | 178.399 |
| Before first RPC | 36 | 108.351 | 141.863 | 145.169 | 145.169 | 12 | 115.069 | 145.169 | 145.169 | 145.169 |
| Child RPC | 36 | 4.958 | 22.255 | 31.259 | 31.259 | 12 | 4.836 | 13.782 | 13.782 | 13.782 |
| After last RPC | 36 | 21.277 | 34.143 | 35.001 | 35.001 | 12 | 23.440 | 35.001 | 35.001 | 35.001 |

Both populations met all observed latency limits. Compared with the
[run without the extra reader](#live-equal-revision-control), the
maximum marker detail bound during saves rose from 3.147 to
115.780 ms. Equal-revision maximum rose from 11.229 to 24.222 ms.
CLI p95 during saves rose from 154.257 to 178.399 ms. These are
measurements from separate runs. The complete streams have a 300 s
deadline. The 5 s threshold applies separately to first summaries.

| Load | Samples | RSS MiB | Artifact MiB | Processes | FDs | Threads | Free RAM GiB | Free disk GiB | Swap rise MiB |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Full | 297 | 3778.21 | 183.59 | 25 | 173 | 162 | 26.65 | 798.62 | 0.00 |

| Load | Samples | Seen | Old roots | Snapshots | Captures | Query leases | Full leases | Active or waiting | Reserved |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Full | 303 | 59 | 1 / 0 | 5 / 0 | 0 / 0 | 5 / 4 | 1 / 0 | 1 / 0 | 0 / 0 |

Nine publications were observed, eight during the periodic check.
The 81,460,069-byte file matched its digest and permissions. Recovery
verified four completions, meter 63 and the unsuspended marker.
Shutdown released the listener without forced cleanup.

## Repeatability of the live equal-revision control

**The third run exceeded the CLI p95 limit.** After the [first run](#live-equal-revision-control)
left 4.314 ms of headroom, schedule two more independent runs with
the same application, owner, limits, workload, launcher and suite.
Keep all three results separately. Run 1 repeats the figures above.
Each used 100,000 tasks, four jobs, four independent windows and no
additional full reader. Each covered all 157 planned actions, the
expected denial and four disconnects. No error, retry or reset was
observed. Summary and sync times include dispatch delays.

| Run | Operation | n | Median | p95 | p99 | Max | Save n | Median | p95 | p99 | Max |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | Loop | 29951 | 1.312 | 4.027 | 6.120 | 133.416 | 8638 | 1.188 | 2.120 | 2.237 | 6.314 |
| 1 | First | 4 | 909.309 | 1006.527 | 1006.527 | 1006.527 | 4 | 909.309 | 1006.527 | 1006.527 | 1006.527 |
| 1 | Detail bound | 114 | 2.202 | 2.997 | 3.087 | 3.147 | 57 | 2.191 | 2.984 | 3.147 | 3.147 |
| 1 | Equal | 92 | 6.284 | 10.624 | 11.447 | 11.447 | 48 | 6.292 | 10.624 | 11.229 | 11.229 |
| 1 | Sparse | 20 | 9.028 | 13.805 | 14.113 | 14.113 | 12 | 9.238 | 13.805 | 13.805 | 13.805 |
| 1 | Child CLI | 36 | 135.267 | 195.686 | 197.975 | 197.975 | 12 | 141.970 | 154.257 | 154.257 | 154.257 |
| 2 | Loop | 30308 | 1.299 | 4.339 | 6.098 | 125.532 | 8983 | 1.171 | 2.089 | 2.241 | 6.450 |
| 2 | First | 4 | 926.379 | 1021.454 | 1021.454 | 1021.454 | 4 | 926.379 | 1021.454 | 1021.454 | 1021.454 |
| 2 | Detail bound | 114 | 2.171 | 3.026 | 3.690 | 4.150 | 57 | 2.130 | 2.860 | 3.417 | 3.417 |
| 2 | Equal | 88 | 7.050 | 10.927 | 12.457 | 12.457 | 48 | 6.801 | 10.592 | 10.927 | 10.927 |
| 2 | Sparse | 20 | 8.313 | 13.577 | 13.723 | 13.723 | 12 | 8.038 | 13.260 | 13.260 | 13.260 |
| 2 | Child CLI | 36 | 133.149 | 180.161 | 182.307 | 182.307 | 12 | 139.387 | 163.932 | 163.932 | 163.932 |
| 3 | Loop | 30245 | 1.335 | 4.054 | 6.093 | 123.461 | 8823 | 1.173 | 2.104 | 2.258 | 6.320 |
| 3 | First | 4 | 913.438 | 1016.390 | 1016.390 | 1016.390 | 4 | 913.438 | 1016.390 | 1016.390 | 1016.390 |
| 3 | Detail bound | 114 | 2.161 | 3.092 | 3.457 | 4.588 | 57 | 2.302 | 3.148 | 3.457 | 3.457 |
| 3 | Equal | 84 | 6.860 | 11.061 | 14.101 | 14.101 | 48 | 6.783 | 11.061 | 11.432 | 11.432 |
| 3 | Sparse | 20 | 8.768 | 13.592 | 13.629 | 13.629 | 12 | 8.741 | 13.629 | 13.629 | 13.629 |
| 3 | Child CLI | 36 | 129.913 | 200.661 | 201.237 | 201.237 | 12 | 139.827 | 159.318 | 159.318 | 159.318 |

Check each whole run and each save subset independently. Runs 1
and 2 met all 20 latency checks. In run 3 the second slowest of
36 child processes gave a p95 of **200.661458 ms**, above 200 ms.
The 12 child processes overlapping writes met all three limits.
All loop, summary, detail and sync limits held on all three runs.
A successful scenario exit does not cover the separate CLI limit.

The four slowest calls in each run are listed below. Each was an
Init, with one successful RPC. For the two calls above 200 ms,
more than 148 ms elapsed before the RPC and more than 41 ms after
it. Neither call overlapped the file write.

| Run | Command | Before RPC | RPC | After RPC | Total |
| --- | --- | ---: | ---: | ---: | ---: |
| 1 | init | 137.693 | 30.699 | 29.583 | 197.975 |
| 1 | init | 137.031 | 20.824 | 37.831 | 195.686 |
| 1 | init | 143.848 | 12.474 | 38.753 | 195.076 |
| 1 | init | 155.872 | 6.342 | 26.808 | 189.022 |
| 2 | init | 123.572 | 4.525 | 54.210 | 182.307 |
| 2 | init | 142.985 | 5.344 | 31.831 | 180.161 |
| 2 | init | 127.768 | 5.707 | 38.418 | 171.894 |
| 2 | init | 127.993 | 5.736 | 34.260 | 167.989 |
| 3 | init | 148.330 | 10.936 | 41.971 | 201.237 |
| 3 | init | 151.405 | 5.738 | 43.518 | 200.661 |
| 3 | init | 134.345 | 4.619 | 38.933 | 177.897 |
| 3 | init | 125.539 | 5.059 | 34.889 | 165.488 |

All four first summaries and all 244 pages fit inside the initial
write each time. Each of the three sparse waves qualified on the
first attempt. Each run placed 48 equal refreshes, 12 sparse
refreshes and 12 Meter processes entirely inside real writes.

| Run | Waves | Equal / same markers | Equal inside | Sparse inside | Meter inside | Observed / counted saves | Recovery bytes |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | 3 | 92 / 124 | 48 | 12 | 12 | 9 / 8 | 81460014 |
| 2 | 3 | 88 / 124 | 48 | 12 | 12 | 9 / 8 | 81460024 |
| 3 | 3 | 84 / 124 | 48 | 12 | 12 | 9 / 8 | 81460024 |

| Load | Samples | RSS MiB | Artifact MiB | Processes | FDs | Threads | Free RAM GiB | Free disk GiB | Swap rise MiB |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | 294 | 3752.57 | 183.31 | 25 | 166 | 144 | 26.69 | 798.87 | 0.00 |
| 2 | 297 | 3728.49 | 183.31 | 25 | 165 | 143 | 26.69 | 798.19 | 0.00 |
| 3 | 297 | 3730.59 | 183.31 | 25 | 169 | 144 | 26.68 | 797.93 | 0.00 |

| Load | Samples | Seen | Old roots | Snapshots | Captures | Query leases | Full leases | Active or waiting | Reserved |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | 299 | 53 | 1 / 0 | 5 / 0 | 0 / 0 | 5 / 4 | 0 / 0 | 0 / 0 | 0 / 0 |
| 2 | 303 | 58 | 1 / 0 | 5 / 0 | 0 / 0 | 5 / 4 | 0 / 0 | 0 / 0 | 0 / 0 |
| 3 | 302 | 59 | 1 / 0 | 5 / 0 | 0 / 0 | 5 / 4 | 0 / 0 | 0 / 0 | 0 / 0 |

All three services released their listeners and stopped normally.
Each final file matched its recorded digest and permissions. Recovery
found all 104,728 nodes, four completed attempts, meter 63 and the
resumed marker. No resource limit was exceeded. This build still
requires work on concurrent child startup.
