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
