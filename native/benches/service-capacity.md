# M12 capacity and retention

The five workloads use the [revised release](../tests/revalidation.md#revised-pair)
and the [original loads and thresholds](acceptance.md). The launcher
checks the installed application `0.1.1.dev291+rf870fcc11724`, service
API 3 and `owner rust takler_core_native.LiveCore`. Runs are sequential
on the [frozen WSL host](candidate.md), with no competing tests. The
[M5 measurements](capacity.md) cover the older hybrid implementation.

Durations are milliseconds unless stated. The tables use nearest-rank
tails and the midpoint median. A dash denotes an empty population.
The Save columns count possible overlap with one or more checkpoint
writes. Each request counts once per population. The watcher covers
the earliest possible file creation through the latest possible rename.
It cannot observe preparation before writing. Overlap alone does not
establish a cause. A scenario can pass while exceeding rollout limits.

## CAP-001 halted service

All 18 reads completed and passed node and parameter validation. Each
size used three complete reads per method. The p95 and p99 equal the
maximum. The service stayed manually halted. No jobs were launched.
The five detail groups included a 90,000-byte wide field.
The client consumed every node and closed each stream.

| Leaves | Summary median | Summary max | RPCs | Full median | Full max | RPCs |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1,000 | 6.867 | 23.297 | 1 | 64.417 | 137.4 | 9 |
| 10,000 | 72.123 | 93.879 | 5 | 675.199 | 1145.643 | 54 |
| 100,000 | 614.324 | 892.706 | 50 | 6611.123 | 11828.721 | 496 |

The largest tree comprised 101,051 nodes over 50 Flows. Each summary
returned 11,349,686 bytes and each full stream 77,061,363 bytes, excluding
transport framing. The first reads took 892.706 and 11,828.721 ms.
One subsequent summary and one subsequent full stream intersected a
possible save, at 614.324 and 6,281.786 ms respectively. No read of
either smaller tree intersected an observed save.

During the 100,000-leaf build, 98 of 25,528 measured wakeups exceeded
250 ms, with a maximum delay of 4,720.774 ms. The following measurement
phase peaked at 32.738 ms over 7,157 wakeups. Phase attribution uses
the last resource sample at the scheduled tick time, with one-second
granularity. The build stalls remain in the full-run totals.
The [initial Load worker](../../src/takler/_native/loading.py) only
handles an empty registry. Later additions still go through
[registration of all flows](../../src/takler/_native/tree.py).
Individual operation times within these stalls need profiling.

## CAP-002 mixed traffic

The service completed 4 rounds, 16 real Shell jobs and
32 meter reports over 120.001 s. Four concurrent jobs shared
a 1,000-task background with two independent readers. There were
6 observed checkpoint publications. The harness
checked attempts, completion and output. No synthetic reports were used.

| Operation | n | Median | p95 | p99 | Max | Save n | Median | p95 | p99 | Max |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| summary | 60 | 11.697 | 19.001 | 26.447 | 26.447 | 0 | — | — | — | — |
| full | 60 | 67.398 | 96.905 | 108.707 | 108.707 | 0 | — | — | — | — |

No read failed or retried. This run offers no save overlap samples for
these reads. The last live sample still included 25 Summary snapshots.
Use the longer settling observation to check expiry.

## CAP-003 two hours plus settling

The first attempt ended without a terminal report. Its durable logs
contain 224 completed rounds, 896 distinct job attempts, 3,356 successful
summaries and 3,356 successful full reads. All 44 slow reads recorded
so far had cancelled without claiming completion. There were 334
observed publications. The final recorded round finished at 6,707.47 s.
There was no 135 s settling window or cleanup verdict. Its report still
said `running` after the processes were gone. The interruption's cause
is unknown. Preserve those files separately. Only an uninterrupted run
in a fresh private directory qualifies for the 7,200 s observation.

### Uninterrupted repeat

The same capacity configuration and candidate ran again from a new
directory on December 13, 2026. The load included 600 s of warmup.
The runner passed the duration, trend and cleanup checks.

The service completed 240 rounds, 960 real Shell jobs and
1,920 meter reports over 7,200.001 s. Four concurrent jobs shared
a 1,000-task background with two independent readers. There were
365 observed checkpoint publications. The harness
checked attempts, completion and output. No synthetic reports were used.

| Operation | n | Median | p95 | p99 | Max | Save n | Median | p95 | p99 | Max |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| summary | 3600 | 7.88 | 12.949 | 18.42 | 84.484 | 25 | 8.225 | 17.169 | 17.948 | 17.948 |
| full | 3599 | 75.478 | 100.182 | 121.719 | 391.416 | 36 | 76.861 | 98.67 | 104.581 | 104.581 |
| slow | 48 | 2018.356 | 2025.809 | 2030.416 | 2030.416 | 5 | 2016 | 2019.967 | 2019.967 | 2019.967 |

The summary total includes the verification read after 135 s of
settling. No ordinary read or RPC failed or retried. All 48 intentional
cancellations waited two seconds and none claimed completion. The wire
also records cancellation at the end of normal full streams. Counting
these RPCs alone would overstate the number of abandoned reads.

| Resource | First steady 600 s | Last steady 600 s | Change | Limit |
| --- | ---: | ---: | ---: | ---: |
| Samples | 585 | 579 | — | — |
| Owned RSS, MiB | 280.29 | 318.09 | +22.68 MiB/h | 64 MiB/h |
| File descriptors | 63 | 63 | 0 | 32 |
| Threads | 50 | 50 | 0 | 32 |

Median timestamps were 1.66667 h apart. RSS increased 37.80 MiB across
these two medians. Growth remained within the two-hour budget. A longer
soak is needed to determine whether memory eventually stabilizes.

The observer sampled 2,763 distinct published roots with at most one
live predecessor at a time. The peak counts included 39 summary snapshots,
two full reader leases and one in-flight summary capture. The last quiet
sample, 273 ms before the verification read, had no retained predecessor,
snapshot, query lease, full lease, waiting full read, capture or reservation.
The last verification read created one new summary and query lease. The
server exited normally and released its listener.

## CAP-004 four windows

The small run used a 34-node tree, one job, three headless clients and
one real Textual test driver. Each scoped reader opened 33 nodes.
Four first opens had a median of 19.018 ms and maximum of 228.409 ms.
Textual rendered its first screen at 538.376 ms. The out-of-scope
request was denied as expected. All other reads succeeded. The runner
verified the final checkpoint, completed attempt, meter value 100 and
suspended marker. There were two observed publications.

## CAP-004 additional 100,000-task monitor

Four independent windows each opened the full tree of 104,728 nodes.
Ten steady refresh cycles ran at 60 s intervals after the initial checks.
The 52 actual child invocations included four initializations, 44 meter
reports and four completions. Each used exactly one gRPC call. No
unexpected failure or retry occurred. The single denial was expected.
Textual showed its first screen at 1,259.196 ms. The table
measures summary readiness independently of screen readiness and detail.

| Operation | n | Median | p95 | p99 | Max | Save n | Median | p95 | p99 | Max |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| cold-open | 4 | 1384.681 | 1423.307 | 1423.307 | 1423.307 | 0 | — | — | — | — |
| unchanged | 4 | 5.911 | 8.926 | 8.926 | 8.926 | 0 | — | — | — | — |
| synchronous-change | 4 | 7.596 | 10.929 | 10.929 | 10.929 | 0 | — | — | — | — |
| staggered-change | 4 | 8.642 | 9.786 | 9.786 | 9.786 | 0 | — | — | — | — |
| catch-up | 4 | 7.833 | 10.293 | 10.293 | 10.293 | 0 | — | — | — | — |
| steady | 40 | 7.195 | 10.84 | 15.049 | 15.049 | 4 | 5.939 | 7.292 | 7.292 | 7.292 |
| detail_rpc | 108 | 2.141 | 10.739 | 16.321 | 16.416 | 8 | 2.019 | 2.57 | 2.57 | 2.57 |
| child_cli | 52 | 408.696 | 478.823 | 616.146 | 616.146 | 4 | 455.346 | 478.823 | 478.823 | 478.823 |
| child_rpc | 52 | 5.563 | 7.653 | 151.135 | 151.135 | 4 | 5.664 | 5.833 | 5.833 | 5.833 |
| lag | 106291 | 1.251 | 2.154 | 2.326 | 31580.7 | 35880 | 1.189 | 2.097 | 2.193 | 31580.7 |

An observed periodic file of 81,459,729 bytes recovered 11 Flows,
4,716 containers and 100,000 tasks. All four attempts were complete,
the last meter value was 10, the marker was suspended and the other
gated tasks remained queued without an attempt. The runner observed 22
post-load publications through the post-completion check. The external
watcher recorded 41 over the whole run, including load and verification.

**Keep the Python default.** The CLI p95 of 478.823 ms exceeds 200 ms.
The event loop missed the 250 ms maximum during both loading and
monitoring. The first reads did not intersect a save, so these four
samples cannot qualify the overlap target. The joint review needs
dedicated overlap measurements.

## Resource and reader observations

All five completed runs passed their integrity, resource and process
cleanup checks. Each exited normally without a forced stop and released
its listener. The interrupted attempt remains outside these five runs.
The harness sampled owned processes every second. RSS may count shared
pages more than once. The table lists sampled peaks, including artifacts,
and minima of available memory and disk. Disk and swap samples apply to
the two monitors.

| Run | Samples | Peak RSS MiB | Peak FDs | Peak threads | Peak processes | Artifacts MiB | Min free RAM GiB | Min disk GiB | Max swap increase MiB |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| CAP-001 | 583 | 2463.15 | 60 | 46 | 4 | 288.14 | 27.70 | — | — |
| CAP-002 | 118 | 570.62 | 137 | 90 | 24 | 3.46 | 29.69 | — | — |
| CAP-003 repeat | 7138 | 653.11 | 146 | 107 | 25 | 63.19 | 29.83 | — | — |
| CAP-004 | 21 | 386.25 | 102 | 74 | 11 | 0.01 | 30.00 | 804.87 | 0.00 |
| CAP-004 100k | 1263 | 4447.31 | 143 | 104 | 22 | 187.28 | 25.99 | 804.61 | 0.00 |

The 10 ms [loop observer](observe.py) uses an absolute monotonic grid
and skips missed targets. It never fills a stall with invented zeroes.
At one-second intervals it also records weakly held published versions,
summary query leases, full reader leases and waiters. Peak / last counts
refer to sampled live state. Short sessions between samples can be missed.
Root identity counts exclude versions published between two samples.
The observer adds two open files, timer work and writes to each run,
including 22,246,908 bytes of observer files in the endurance repeat.
Its cost remains in the measurements.

| Run | Root samples | Distinct roots | Old roots | Summary views | Captures | Summary leases | Full leases | Full waiting | Reservations |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| CAP-001 | 476 | 72 | 1 / 0 | 2 / 1 | 0 / 0 | 1 / 1 | 1 / 0 | 1 / 0 | 0 / 0 |
| CAP-002 | 121 | 48 | 1 / 0 | 25 / 25 | 0 / 0 | 1 / 1 | 1 / 0 | 1 / 0 | 0 / 0 |
| CAP-003 repeat | 7297 | 2763 | 1 / 0 | 39 / 1 | 1 / 0 | 1 / 1 | 2 / 0 | 1 / 0 | 1 / 0 |
| CAP-004 | 22 | 9 | 0 / 0 | 17 / 17 | 0 / 0 | 8 / 8 | 0 / 0 | 0 / 0 | 0 / 0 |
| CAP-004 100k | 1069 | 182 | 1 / 0 | 5 / 0 | 0 / 0 | 5 / 0 | 0 / 0 | 0 / 0 | 0 / 0 |

The [separate expiry check](retention.py) also ran on the installed
candidate with 3,000 nodes and four cycles. Two retained roots fell to
one after cancellation and zero after expiry in every cycle. The final
close emptied the node cache. This diagnostic shortens the idle timers
to one second. The five capacity runs use the original timers.

## Reproduction

Follow the [installed scenario setup](candidate.md#scenario-environment)
with `--sample` and check the frozen workload hashes. In the suite
checkout use `python -B run.py --runs-dir PRIVATE run CAP-001 --profile local`.
Repeat with CAP-002, CAP-003 and CAP-004. For the fifth run set
`SCENARIO_MONITOR_CONFIG="$PWD/assets/monitoring-100k.toml"` and rerun
CAP-004. Use separate private directories. Retain all attempts.

From the scheduler checkout, run
`python -B native/benches/review.py PRIVATE/RUN_ID` to aggregate one
run. Compare `report.json`, the selected backend and
`endurance-trend.json` with the observations. Use
`TAKLER_CORE_BACKEND=rust python -B native/benches/retention.py --nodes 3000 --cycles 4`
for the separate check. Keep raw credentials, job data, private files,
receipts and checkpoints outside Git.
