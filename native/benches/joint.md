# M12 joint latency review

Use the [revised wheels](../tests/revalidation.md#revised-pair), the
[frozen limits](candidate.md#workloads-and-decision) and the
[five capacity loads](service-capacity.md). Retain the interrupted
endurance attempt separately. This review adds the predeclared
checkpoint monitor, two fixed-tree controls and an extra live
sync control on the same host.

## Fixed-tree controls

Protocol set before running the additional controls. Use the installed
3.14 candidate with `TAKLER_CORE_BACKEND=rust` on loopback gRPC.
Use [the completed R2 fixture](../../scripts/query_a_matrix_100k.py)
with calendars held still, 100 Flows of 1,000 tasks each and a root.
A synchronous client thread calls the service in the same process.
No other test runs concurrently. The scheduler publishes the static
tasks through a Rust version.
There are no child jobs or periodic calendar ticks here. Checkpoint
publication can advance the service revision.

- For an unchanged revision, open a standard summary and then issue
  ten pairs of `read_since` and `read_detail` on a completed task.
  Require an equal revision with no changed, removed or stale paths.
  Count a timestamp change on publication separately.
  Run once at rest and once during a background checkpoint.
- For full snapshots use default groups, standard parameters and a
  wide variant with a deterministic 2,048-character value per task.
  Run three fresh processes per field size and API at rest, and three
  more with a background checkpoint. Count every actual gRPC call,
  including capabilities and cancellation, and the reply JSON bytes.
  Validate final count, digest, revision and endpoint tasks. Keep
  assembly budget refusals in the ledger without counting completion.
  Report wall time and Linux host-process peak RSS. The frozen M12
  protocol sets no numeric full-read latency target. Keep the existing
  [client budgets](../../doc/source/guide/query.rst) in force.

In the save controls, wait for a real temporary checkpoint file.
Check the inode before and after each request, then compare it with
the published primary. A request starting inside the write may finish
after publication. Count it as overlapping, and report containment
separately. A request missing this window stays in the totals.
The 1,000-task smoke checks are outside the timed populations.
The timed interval includes one file existence check during saves.

## How to read the monitor

Use [review.py](review.py) from the scheduler checkout on one private
scenario directory at a time. All reported delays are milliseconds.
Times come from a monotonic clock on one host. Each row gives the
whole observation followed by its subset with possible save overlap.
The two populations share samples. The median uses the midpoint and
the tails use the nearest rank. A dash means no observation.

- Overlap uses the closed interval from earliest possible temporary
  creation to latest possible primary rename. A request counts once
  even across several saves. It excludes capture before the file is
  created. The additional 100k monitor also checks the narrower
  interval from the upper creation bound to the lower rename bound
  on the same file. Overlap does not establish causation.
- `planned_open` starts at the scheduled instant, including dispatch
  delays. `cold-open` starts at the actual operation. Both end when
  the complete summary is available. The harness checks the scheduled
  interval and every page separately. On failure count the whole
  attempt. Rendering and subsequent details have separate clocks.
- `unchanged` refers to the marker. `same_revision` also requires
  equal watermarks and successful delta calls. `planned_equal`
  includes dispatch time for those reads. `sparse` includes refreshes that saw a marker
  change and any failed change attempts. Other nodes can change too.
  Reconnect has its own `catch-up` population. For headless windows,
  `marker_detail_bound` runs from the end of the service detail to the
  end of the window operation. This upper bound includes the marker
  detail, validation and any return to the parent process. `detail_rpc`
  measures the individual normal detail RPCs, including service reads.
- `child_cli` covers the traced Python CLI from process launch through
  exit. `before_rpc` includes launch, tracing, imports and setup.
  `child_rpc` covers each individual gRPC call and `after_rpc` includes
  response handling and exit. Each has its own overlap test. Quantiles
  cannot be added. CLI wall time is the acceptance metric.
- The [observer](observe.py) compares actual wakeups with absolute
  10 ms targets. Missed targets produce one long delay and no backfill.
  `monitor_lag` selects targets from the first sent window start through
  the last window end. The coarser resource phase also includes work
  outside these bounds, including recovery verification. All stalls
  stay in the whole-run measurements.

## Results

**Keep the Python default.** Both original large monitors exceed
child p95 and p99 and the loop maximum. The extra live control
confirms these failures and supplies equal-revision samples. The small
monitor also missed the CLI p95 budget. All completed capacity cases
passed integrity checks. The interrupted endurance attempt has no
terminal verdict.

### Wakeups

| Workload | n | Median | p95 | p99 | Max | Save n | Median | p95 | p99 | Max |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| CAP-001 | 40501 | 2.206 | 5.859 | 6.264 | 4720.774 | 1955 | 1.349 | 5.533 | 6.084 | 4720.774 |
| CAP-002 | 12074 | 1.249 | 2.197 | 2.417 | 32.643 | 58 | 1.054 | 2.179 | 2.287 | 2.287 |
| CAP-003 partial | 669930 | 1.19 | 2.151 | 2.338 | 90.957 | 3674 | 1.146 | 2.107 | 2.297 | 29.03 |
| CAP-003 repeat | 733149 | 1.221 | 2.168 | 2.316 | 78.539 | 4072 | 1.163 | 2.13 | 2.298 | 16.563 |
| CAP-004 small | 2146 | 1.236 | 2.161 | 2.349 | 60.602 | 29 | 1.145 | 2.159 | 2.189 | 2.189 |
| CAP-004 100k | 106291 | 1.251 | 2.154 | 2.326 | 31580.7 | 35880 | 1.189 | 2.097 | 2.193 | 31580.7 |
| CAP-004 save probe | 57421 | 1.215 | 2.126 | 2.273 | 31603.293 | 19844 | 1.184 | 2.096 | 2.2 | 31603.293 |

The p99 limit is 50 ms. The 250 ms maximum fails for CAP-001
and both 100k monitors, including their save subsets. Respectively
105, 25 and 19 targets exceeded 250 ms. Large load phases peaked at
4,720.774, 31,580.700 and 31,603.293 ms. The 100k monitors also
stalled between actual window operations. After the last window the
largest delays fell to 5.074 and 2.987 ms. The two-hour repeat peaked
at 33.753 ms during warmup, 78.539 during steady scheduling and
2.638 during settling. These observations locate intervals, without
isolating the cost of each callback.

### Long wakeups and commands

[review.py](review.py) intersects each wakeup delayed more than
250 ms with the setup commands and marker writes recorded by the
harness. Each duration measures loop delay. The command
includes the client process and can span more than one delay. Classify
a delay touching several commands once as multiple. There were no
such ambiguous matches in these two runs.

| Run and overlapping command | n | Median | p95 | p99 | Max | Save n | Median | p95 | p99 | Max |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 10 cycles · load | 10 | 19527.954 | 21169.667 | 21169.667 | 21169.667 | 5 | 19984.249 | 21169.667 | 21169.667 | 21169.667 |
| 10 cycles · begin | 2 | 19220.736 | 31580.7 | 31580.7 | 31580.7 | 1 | 31580.7 | 31580.7 | 31580.7 | 31580.7 |
| 10 cycles · suspend | 7 | 2834.436 | 3140.471 | 3140.471 | 3140.471 | 0 | — | — | — | — |
| 10 cycles · resume | 6 | 2871.997 | 3153.25 | 3153.25 | 3153.25 | 0 | — | — | — | — |
| 10 cycles · outside | 0 | — | — | — | — | 0 | — | — | — | — |
| Save probe · load | 10 | 19393.034 | 21121.486 | 21121.486 | 21121.486 | 5 | 19925.94 | 21121.486 | 21121.486 | 21121.486 |
| Save probe · begin | 2 | 19462.144 | 31603.293 | 31603.293 | 31603.293 | 1 | 31603.293 | 31603.293 | 31603.293 | 31603.293 |
| Save probe · suspend | 3 | 2849.193 | 3166.368 | 3166.368 | 3166.368 | 0 | — | — | — | — |
| Save probe · resume | 3 | 2896.11 | 2947.775 | 2947.775 | 2947.775 | 0 | — | — | — | — |
| Save probe · outside | 1 | 337.022 | 337.022 | 337.022 | 337.022 | 0 | — | — | — | — |

In these two runs the largest delays intersected Begin. Every one
of the 19 Suspend or Resume commands intersected a long delay.
The 34-node control had no delay over 250 ms. This is a useful place
to profile the writer, even if the next read after a marker change
finishes in a few milliseconds.

### CAP-004 small

| Operation | n | Median | p95 | p99 | Max | Save n | Median | p95 | p99 | Max |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| planned_open | 4 | 20.27 | 229.944 | 229.944 | 229.944 | 0 | — | — | — | — |
| same_revision | 4 | 4.51 | 9.159 | 9.159 | 9.159 | 0 | — | — | — | — |
| planned_sparse | 8 | 9.659 | 11.902 | 11.902 | 11.902 | 0 | — | — | — | — |
| marker_detail_bound | 15 | 1.788 | 3.678 | 3.678 | 3.678 | 0 | — | — | — | — |
| detail_rpc | 36 | 1.64 | 13.167 | 18.534 | 18.534 | 0 | — | — | — | — |
| before_rpc | 3 | 343.221 | 351.834 | 351.834 | 351.834 | 1 | 351.834 | 351.834 | 351.834 | 351.834 |
| child_rpc | 3 | 5.9 | 6.518 | 6.518 | 6.518 | 1 | 5.9 | 5.9 | 5.9 | 5.9 |
| after_rpc | 3 | 56.032 | 70.416 | 70.416 | 70.416 | 1 | 70.416 | 70.416 | 70.416 | 70.416 |
| child_cli | 3 | 402.568 | 428.15 | 428.15 | 428.15 | 1 | 428.15 | 428.15 | 428.15 | 428.15 |

All four unchanged reads had the same revision. None intersected
an observed save. The scenario used only 34 nodes.

### CAP-004 100k with ten steady cycles

| Operation | n | Median | p95 | p99 | Max | Save n | Median | p95 | p99 | Max |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| planned_open | 4 | 1387.817 | 1424.475 | 1424.475 | 1424.475 | 0 | — | — | — | — |
| cold-open | 4 | 1384.681 | 1423.307 | 1423.307 | 1423.307 | 0 | — | — | — | — |
| unchanged | 4 | 5.911 | 8.926 | 8.926 | 8.926 | 0 | — | — | — | — |
| planned_unchanged | 4 | 7.43 | 11.503 | 11.503 | 11.503 | 0 | — | — | — | — |
| same_revision | 0 | — | — | — | — | 0 | — | — | — | — |
| sparse | 48 | 7.271 | 10.929 | 15.049 | 15.049 | 4 | 5.939 | 7.292 | 7.292 | 7.292 |
| planned_sparse | 48 | 9.236 | 14.325 | 16.379 | 16.379 | 4 | 6.122 | 7.469 | 7.469 | 7.469 |
| catch-up | 4 | 7.833 | 10.293 | 10.293 | 10.293 | 0 | — | — | — | — |
| marker_detail_bound | 45 | 2.283 | 4.431 | 28.5 | 28.5 | 4 | 2.628 | 2.932 | 2.932 | 2.932 |
| detail_rpc | 108 | 2.141 | 10.739 | 16.321 | 16.416 | 8 | 2.019 | 2.57 | 2.57 | 2.57 |
| before_rpc | 52 | 343.143 | 381.024 | 396.93 | 396.93 | 4 | 374.134 | 396.93 | 396.93 | 396.93 |
| child_rpc | 52 | 5.563 | 7.653 | 151.135 | 151.135 | 4 | 5.664 | 5.833 | 5.833 | 5.833 |
| after_rpc | 52 | 58.699 | 84.13 | 94.26 | 94.26 | 4 | 72.315 | 84.13 | 84.13 | 84.13 |
| child_cli | 52 | 408.696 | 478.823 | 616.146 | 616.146 | 4 | 455.346 | 478.823 | 478.823 | 478.823 |
| monitor_lag | 58287 | 1.279 | 2.188 | 2.347 | 3153.25 | 19357 | 1.184 | 2.094 | 2.188 | 3.439 |

Four whole CLI calls overlapped a possible save. Their p95 was
478.823 ms against 200 ms. In that same subset the p99 and maximum
met 500 ms and 1,000 ms. Across all 52 commands, p95 and p99 failed.
The whole-run p95 before the first RPC already exceeded the CLI limit.
The largest delay between monitoring operations was 3,153.250 ms.
That interval's save subset peaked at 3.439 ms. The full observation
also includes the much slower load.

### CAP-004 100k checkpoint probe

Use the additional [monitor configuration](candidate.md#workloads-and-decision)
with `SCENARIO_MONITOR_CONFIG` in a new CAP-004 run. Its actual SHA-256
matched the freeze. With zero steady cycles, three targeted waves and
headless readers in separate processes this is a distinct population.

| Operation | n | Median | p95 | p99 | Max | Save n | Median | p95 | p99 | Max |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| planned_open | 4 | 899.616 | 983.54 | 983.54 | 983.54 | 4 | 899.616 | 983.54 | 983.54 | 983.54 |
| cold-open | 4 | 897.849 | 981.864 | 981.864 | 981.864 | 4 | 897.849 | 981.864 | 981.864 | 981.864 |
| unchanged | 4 | 5.17 | 9.015 | 9.015 | 9.015 | 0 | — | — | — | — |
| planned_unchanged | 4 | 8.416 | 12.269 | 12.269 | 12.269 | 0 | — | — | — | — |
| same_revision | 0 | — | — | — | — | 0 | — | — | — | — |
| sparse | 20 | 7.262 | 10.887 | 12.463 | 12.463 | 12 | 7.609 | 12.463 | 12.463 | 12.463 |
| planned_sparse | 20 | 9.28 | 13.466 | 14.503 | 14.503 | 12 | 9.743 | 14.503 | 14.503 | 14.503 |
| catch-up | 4 | 7.898 | 12.007 | 12.007 | 12.007 | 0 | — | — | — | — |
| marker_detail_bound | 24 | 2.36 | 3.278 | 3.322 | 3.322 | 12 | 2.31 | 3.322 | 3.322 | 3.322 |
| detail_rpc | 57 | 1.943 | 5.768 | 13.286 | 13.286 | 29 | 2.024 | 5.768 | 6.887 | 6.887 |
| before_rpc | 24 | 339.766 | 397.082 | 409.198 | 409.198 | 0 | — | — | — | — |
| child_rpc | 24 | 5.992 | 83.5 | 174.964 | 174.964 | 0 | — | — | — | — |
| after_rpc | 24 | 57.168 | 83.732 | 118.622 | 118.622 | 0 | — | — | — | — |
| child_cli | 24 | 402.461 | 543.356 | 690.668 | 690.668 | 0 | — | — | — | — |
| monitor_lag | 7271 | 1.237 | 2.18 | 2.368 | 3166.368 | 2937 | 1.172 | 2.117 | 2.286 | 6.045 |

The stricter check matched a nonempty temporary file and primary
rename. All four cold opens, including all 244 page calls and all
four logical operations, fit inside that save. Each opened 104,728
nodes. The first screen took 1,305.486 ms. Three consecutive waves
qualified in three attempts. All 12 reads saw the new marker and a
later revision. All `ReadSince` calls and their containing logical
operations fit inside their corresponding writes. The first complete
summary p95 met 5 seconds. All observed headless marker details and
sparse refreshes stayed below 200 ms, including refresh dispatch
(`planned_sparse`). `planned_unchanged` also includes dispatch.

The 24 CLI calls comprised four initializations, 16 meter reports
and four completions. None overlapped a save in this probe. The
whole-run p95 and p99 both failed. The maximum met 1,000 ms.
A periodic checkpoint of 81,459,781 bytes restored all four completed
attempts, last meter 3 and an unsuspended marker. The watcher saw
24 publications. Sampled peaks were 4,616.88 MiB owned RSS, 25
processes, 168 file descriptors, 143 threads and 184.41 MiB of
artifacts. Minimum available RAM was 25.90 GiB and free disk
exceeded 804 GiB. Swap growth was zero. The last sample showed no
predecessors or reader leases. The service exited normally and
released its listener.

### Attempts and coverage

The small, ten-cycle and targeted monitors sent 25/25, 65/65 and
37/37 window operations. Each count includes four intentional
disconnects and one confirmed `permission_denied` outside scope.
No denial intersected a write. Each monitor had zero unexpected
errors, retries, rebuilds, unsent reads and timeouts. All 3, 52 and
24 CLI commands succeeded on their first RPC. No complete CLI
timings were available from CAP-002 or CAP-003.

The [ordinary and slow reader ledger](service-capacity.md) includes
48 intentional cancellations in the qualifying endurance run, five
overlapping a save. None claimed completion. The interrupted run
logged 44 intentional cancellations. No other capacity reads failed
or retried. CAP-001's three 100k summaries peaked at 892.706 ms,
including one later read at 614.324 ms during possible I/O.
Its initial read lacked a save sample.

In both large monitors the four unchanged marker reads had **advanced
revisions**. Neither run observed a genuinely unchanged revision under
mixed traffic. This target was unmeasured in those two runs. The
[additional live control](#live-equal-revision-results) supplies
such observations under four active jobs.

### Equal revision control

| Operation | Condition | n | Median | p95 | p99 | Max |
| --- | --- | ---: | ---: | ---: | ---: | ---: |
| same_revision | At rest | 10 | 2.348 | 3.739 | 3.739 | 3.739 |
| detail | At rest | 10 | 1.397 | 2.341 | 2.341 | 2.341 |
| same_revision | Writing | 10 | 2.494 | 4.024 | 4.024 | 4.024 |
| detail | Writing | 10 | 1.407 | 1.952 | 1.952 | 1.952 |

All 20 operations in the writing run fit inside the same 74,783,600-byte
save. Both clients retained revision 1 throughout their reads. Each run
sent ten capability, ten since and ten detail calls with 11,110 total
reply bytes after the initial summary. No failures or retries occurred.
Publication advanced the service revision to 2. Both limits were met
in this control.

The first three-task test caught publication between reads.
[Publishing a checkpoint](../../src/takler/server/checkpoint.py)
updates the service timestamp. The probe now records that transition
as `service_update` and checks the selected revision against the
observed versions. A changed revision never qualifies for the equal
revision population.

### Additional live equal-revision protocol

A separate diagnostic adds observations to the checkpoint probe
without changing either original population. Retain all four active
Shell jobs, four windows, the initial checkpoint opening and three
marker waves. Keep the same workload file, cutoffs and cadence.
Before completing the jobs, run three rounds. Each round follows these steps.

1. Refresh all windows five times without changing the marker.
2. Wait for the next observed periodic temporary file. Issue one
   additional meter command per job with the round's value (61 to 63).
3. Refresh all windows five more times without changing the marker.
   Match the temporary file to the published primary. Record all
   attempts, revisions and scheduled times, including any missed save.

This adds 120 refreshes and 12 CLI calls. Keep the first refresh
after each meter update, even when its revision changed. An equal
revision requires nonempty matching watermarks and a successful
`ReadSince`. Check full and possible overlap costs as before. Also
report how many scheduled refreshes and all their since calls fit
inside the conservative write bounds. A missing population remains
unmeasured. No calendar, server, client, validation or suite files
change. This diagnostic has its own directory and report label.

### Live equal-revision results

The extra run passed all original scenario checks, with the same
configuration hash and verified Rust owner. All 157 planned window
operations ran, including four disconnects and one expected denial.
There were no unexpected errors, retries, cancellations or resets.
Four complete opens, every one of their 244 pages and three marker
waves qualified under the suite's conservative bounds.

| Additional round | Sent | Equal | Entire operation inside | Equal and inside | Meter CLIs inside |
| --- | ---: | ---: | ---: | ---: | ---: |
| 61 | 40 | 28 | 20 | 16 | 4 |
| 62 | 40 | 29 | 20 | 16 | 4 |
| 63 | 40 | 28 | 20 | 16 | 4 |

| Operation | n | Median | p95 | p99 | Max | Save n | Median | p95 | p99 | Max |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| planned_open | 4 | 935.622 | 1054.335 | 1054.335 | 1054.335 | 4 | 935.622 | 1054.335 | 1054.335 | 1054.335 |
| unchanged | 124 | 4.922 | 8.666 | 10.047 | 10.741 | 60 | 4.818 | 8.581 | 9.664 | 9.664 |
| planned_unchanged | 124 | 6.694 | 10.987 | 13.174 | 13.592 | 60 | 6.604 | 10.987 | 12.128 | 12.128 |
| same_revision | 85 | 5.027 | 8.501 | 10.047 | 10.047 | 48 | 4.886 | 8.54 | 9.214 | 9.214 |
| planned_equal | 85 | 6.706 | 10.603 | 13.174 | 13.174 | 48 | 6.66 | 10.585 | 12.128 | 12.128 |
| planned_sparse | 20 | 8.959 | 13.617 | 14.344 | 14.344 | 12 | 8.433 | 13.617 | 13.617 | 13.617 |
| catch-up | 4 | 8.855 | 13.293 | 13.293 | 13.293 | 0 | — | — | — | — |
| marker_detail_bound | 114 | 2.114 | 3.265 | 3.553 | 3.592 | 57 | 2.112 | 3.353 | 3.592 | 3.592 |
| detail_rpc | 269 | 1.755 | 3.119 | 7.876 | 10.263 | 135 | 1.787 | 2.876 | 5.662 | 5.957 |
| before_rpc | 36 | 347.468 | 393.887 | 407.731 | 407.731 | 12 | 366.502 | 393.887 | 393.887 | 393.887 |
| child_rpc | 36 | 5.634 | 148.347 | 222.515 | 222.515 | 12 | 4.982 | 8.491 | 8.491 | 8.491 |
| after_rpc | 36 | 59.081 | 79.638 | 94.007 | 94.007 | 12 | 66.082 | 79.638 | 79.638 | 79.638 |
| child_cli | 36 | 415.375 | 596.838 | 707.4 | 707.4 | 12 | 443.91 | 479.265 | 479.265 | 479.265 |
| lag | 67238 | 1.241 | 2.14 | 2.287 | 33357.499 | 22544 | 1.2 | 2.105 | 2.208 | 21285.192 |
| monitor_lag | 16755 | 1.277 | 2.176 | 2.328 | 3316.998 | 6413 | 1.168 | 2.103 | 2.218 | 6.407 |
| stall_begin | 2 | 20261.626 | 33357.499 | 33357.499 | 33357.499 | 0 | — | — | — | — |
| stall_load | 10 | 19537.288 | 21285.192 | 21285.192 | 21285.192 | 5 | 19897.953 | 21285.192 | 21285.192 | 21285.192 |
| stall_resume | 3 | 3045.458 | 3074.093 | 3074.093 | 3074.093 | 0 | — | — | — | — |
| stall_suspend | 3 | 3020.028 | 3316.998 | 3316.998 | 3316.998 | 0 | — | — | — | — |
| stall_outside | 4 | 276.058 | 354.062 | 354.062 | 354.062 | 0 | — | — | — | — |

The four original unchanged marker reads and 35 of the 120 extra
reads advanced revisions. The other 85 had equal revisions and
successful deltas. Including dispatch, their maximum was 13.174 ms
overall and 12.128 ms during saves, both below 100 ms. All 48
overlapping equal revisions were confirmed inside the narrower
bounds as well. Both ordinary marker detail and sparse sync met
200 ms. These are closely spaced observations in three bursts per
condition on one host. Production timings remain unmeasured.

The 36 CLI calls included four initializations, 28 meter commands
and four completions. Each completed on one RPC. The 12 extra
meter commands and their RPCs were fully inside saves. CLI p95
failed both populations. The 393.887 ms p95 **before** the first
RPC already exceeded the 200 ms end-to-end budget. Whole-run CLI
p99 also failed. Both loop maxima failed despite passing p99s.
The 22 delays above 250 ms included four outside the observed
setup commands and marker writes. The run saw 27 publications.
An 81,459,818-byte periodic file restored all four completed attempts,
meter 63 and the expected marker state. Peak owned RSS was 4,607.10
MiB. The service stopped normally with no observed retained readers
or older version at the last sample and released its listener.

### Full-detail control

All 24 attempts ran in separate installed Python processes. Save
indicates a run with a concurrent write. Twelve requests overlapped
the intended write. None of those finished before publication.
The at-rest and writing rows are disjoint.
Times below are in milliseconds. Every completed call
read revision 1. Publication moved the live service to revision 2.

| Fields | API | Save | n | Median | p95 | p99 | Max | Refused | RPCs | Reply bytes | Peak RSS median MiB | Peak RSS max MiB |
| --- | --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Standard | stream | No | 3 | 9497.766 | 9568.543 | 9568.543 | 9568.543 | 0 | 309 | 47866139 | 1120.996 | 1121.77 |
| Standard | stream | Yes | 3 | 9377.763 | 9488.424 | 9488.424 | 9488.424 | 0 | 309 | 47866139 | 1126.844 | 1127.43 |
| Standard | assemble | No | 3 | 10208.516 | 10292.711 | 10292.711 | 10292.711 | 0 | 309 | 47866139 | 1598.09 | 1598.406 |
| Standard | assemble | Yes | 3 | 9811.38 | 9841.63 | 9841.63 | 9841.63 | 0 | 309 | 47866139 | 1603.938 | 1604.438 |
| Wide | stream | No | 3 | 15840.446 | 16107.55 | 16107.55 | 16107.55 | 0 | 1136 | 255223113 | 2166.066 | 2166.301 |
| Wide | stream | Yes | 3 | 15195.708 | 15366.76 | 15366.76 | 15366.76 | 0 | 1136 | 255223113 | 2398.098 | 2398.148 |
| Wide | assemble | No | 3 | 11520.74 | 11715.794 | 11715.794 | 11715.794 | 3 | 715 | 160570463 | 2523.941 | 2524.16 |
| Wide | assemble | Yes | 3 | 10433.177 | 11139.019 | 11139.019 | 11139.019 | 3 | 715 | 160570463 | 2717.148 | 2717.211 |

Times include consumption or rejection, validation and cleanup, from
the first query on an open transport. Counts and reply bytes are per
attempt. Each attempt sent one capability call, 307, 1,134 or 713
page calls and one cancellation. No retry, chunk call or RPC error
occurred. No full reader lease remained after any call. The peak is
the Linux high-water mark of the combined client and server process
through the measured work, including tree construction. It excludes
the spawned checkpointer. Use the capacity runs for owned process
totals.

All 12 standard calls and six wide streams consumed 100,101 nodes
with verified completion proofs. Standard and wide streams reported
47,559,448 and 254,359,448 record bytes. Checkpoint sizes were
74,783,600 and 282,483,600 bytes. The six wide assembly attempts
stopped early with `resource_exhausted`. Their times and bytes end at
refusal. The [Python assembler](../../src/takler/client/full_snapshot.py)
charges three times the canonical expanded record size against a
640 MiB budget. Use `iter_full_snapshot` and check completion for this
shape. A successful stream cannot qualify an assembly request.

These controls measure a local Python caller on gRPC. They do not
qualify simultaneous full readers under live mutation, independent
client memory bounds, Go and HTTP full-detail costs, snapshot age,
long queue saturation, fault injection at capacity or a production
installation. The 5 s summary target does not apply to full details.

## Reproduction

Use the installed [scenario setup](candidate.md#scenario-environment)
with sampling. Reproduce the [five runs](service-capacity.md#reproduction)
and set `SCENARIO_MONITOR_CONFIG` to the absolute path of the additional
TOML described in [the freeze](candidate.md#workloads-and-decision).
Use fresh private directories for each run.

From the suite checkout run the regular checkpoint probe first.
The [extra diagnostic](sync_control.py) loads the same suite case in
a new process and appends the refreshes after all its original optional
checks. It preserves the original recovery and cleanup checks.
`TAKLER_ROOT` points to the scheduler checkout, `PY` to the installed
suite Python and `PRIVATE` outside the checkouts.

```bash
umask 077
"$PY" -B run.py --runs-dir "$PRIVATE/probe" run CAP-004 --profile local
"$PY" -B "$TAKLER_ROOT/native/benches/sync_control.py" --runs-dir "$PRIVATE/live"
```

From the scheduler checkout run `python -B native/benches/review.py RUN_DIR`
on each individual run directory and cross-check `report.json`,
`checkpoint-cold-open.json`, `checkpoint-sync.json` and, where present,
`sync-control.json`. Keep source logs, credentials and all private
artifacts outside Git.

For the [fixed controls](full_service.py), use a fresh CPython 3.14
environment with the three revised wheels and test dependencies.
Run from the scheduler checkout with `TAKLER_CORE_BACKEND=rust`,
`NO_PROXY=127.0.0.1,localhost` and a private temporary directory.
Start with `--size 1000` for smoke checks. For the actual measurements
use the default 100,000 tasks. Run `python -B -m native.benches.full_service --mode stable`
once without and once with `--during-save`. Repeat the following three
times, one process at a time. First run `--mode stream` then
`--mode assemble` with standard fields, then both with `--wide`.
Repeat these four commands with `--during-save`. Each prints a JSON
record on success, including a distinct outcome for a refused assembly.
Keep assertions enabled.
