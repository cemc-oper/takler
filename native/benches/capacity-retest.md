# M12 service capacity after the repairs

Start with the [repeat on the query repair](#repeat-on-the-query-repair).
The first three sections below the method record the original attempt
on the [first performance build](../tests/performance-revalidation.md#frozen-pair)
with [these 14 wheel hashes](repaired.sha256). Compare both sets with
the [earlier service runs](service-capacity.md). This is a local Linux x86-64
WSL2 test on CPython 3.14.3. The Python host selected Rust with service
API 3 and `takler_core_native.LiveCore`. Python remains the default.

## Method

Follow the unchanged [capacity protocol](acceptance.md),
[installed launcher](candidate.md#scenario-environment) with `--sample`
and [original commands](service-capacity.md#reproduction). Run each load
alone, in order, in a new private directory. Use the original workload
files and deadlines. Verify every terminal `report.json`, process exit,
listener closure, checkpoint, reader and original scenario assertion.
Run [review.py](review.py) on each run directory. Retain the original
reports, credentials, job output, checkpoints and samples outside Git.

Times are milliseconds unless specified. The median uses the midpoint,
p95 and p99 the nearest upper rank. The save subset includes each request
once if it intersects any observed temporary-file creation through primary
rename envelope. This includes observer uncertainty and excludes pre-write
capture. A zero sample count has no latency measurement. The 10 ms loop
grid skips missed targets. Loading, application traffic and the final
quiet interval all contribute to the wakeup distribution.

## CAP-001 halted service

All 18 checks verified the tree and fields. The largest tree had
101,051 nodes across 50 Flows. Each full stream included all five groups
and a 90,000-byte value. All served requests completed without retries
or RPC errors. The service stayed halted, with no jobs. Eight checkpoint
publications were observed.

| Operation | n | Median | p95 | p99 | Max | Save n | Median | p95 | p99 | Max |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Loop | 19387 | 1.403 | 5.812 | 8.059 | 176.431 | 1453 | 1.117 | 5.644 | 6.341 | 123.748 |
| 1k summary | 3 | 6.937 | 21.282 | 21.282 | 21.282 | 0 | — | — | — | — |
| 1k full | 3 | 83.113 | 139.643 | 139.643 | 139.643 | 0 | — | — | — | — |
| 10k summary | 3 | 64.605 | 143.139 | 143.139 | 143.139 | 0 | — | — | — | — |
| 10k full | 3 | 677.419 | 1112.006 | 1112.006 | 1112.006 | 0 | — | — | — | — |
| 100k summary | 3 | 607.459 | 925.090 | 925.090 | 925.090 | 1 | 558.555 | 558.555 | 558.555 | 558.555 |
| 100k full | 3 | 6758.886 | 11719.179 | 11719.179 | 11719.179 | 2 | 6631.418 | 6758.886 | 6758.886 | 6758.886 |

Each of the three attempts per shape had identical counts and reply
bytes, excluding transport framing. The first 100k reads were the
slowest. The 5 s summary cutoff applies to completed summaries.
Full streams have a separate 300 s deadline.

| Leaves | Summary RPCs | Summary bytes | Full RPCs | Full bytes |
| --- | ---: | ---: | ---: | ---: |
| 1000 | 1 | 113807 | 9 | 891443 |
| 10000 | 5 | 1134916 | 54 | 7816094 |
| 100000 | 50 | 11349686 | 496 | 77061363 |

The loop maximum fell from 4,720.774 to 176.431 ms. The previous
run missed the 250 ms target 105 times. No target breached it here,
including the 100k construction interval. The whole-run p99
rose from 6.264 to 8.059 ms. The largest build phase now has 4,128
samples against 25,528 previously. Its p99 rose from 6.345 to 21.123 ms
despite fewer extreme stalls. One [intermediate build](repairs.md#reusing-the-private-runtime-on-append)
had a 63.917 ms p99 in that phase. Both the whole and possible save
populations stayed within the 50 ms p99 limit on the frozen build.

| Phase | n | Median | p95 | p99 | Max | Over 250 ms |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| build-10000 | 407 | 3.821 | 6.571 | 12.978 | 29.128 | 0 |
| build-100000 | 4128 | 3.953 | 6.366 | 21.123 | 176.431 | 0 |
| measure-1000 | 4036 | 1.318 | 2.246 | 2.456 | 40.178 | 0 |
| measure-10000 | 3722 | 1.349 | 2.367 | 5.484 | 143.399 | 0 |
| measure-100000 | 6965 | 1.111 | 2.405 | 6.421 | 16.237 | 0 |
| setup | 129 | 1.283 | 6.255 | 10.036 | 11.955 | 0 |

The phase labels use the last available one-second resource sample.
The shortest setup and build intervals can fall between samples.
Peak owned RSS was 1,929.11 MiB. One summary snapshot and one query
lease were live at the final root sample. No predecessor, capture,
full lease or queued full request remained in that sample. This short
run does not demonstrate expiry of a fresh lease.

## CAP-002 mixed traffic

Four rounds completed in 120.000 s over the 1,000-task backdrop.
Sixteen distinct Shell attempts ran the actual job body and sent 32
meter updates. All 64 child commands completed successfully. The original
mixed scenario records outcomes and has no per-command CLI clock.
No child latency is inferred here.

| Operation | n | Median | p95 | p99 | Max | Save n | Median | p95 | p99 | Max |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Loop | 12062 | 1.242 | 2.206 | 2.382 | 30.411 | 60 | 1.149 | 2.115 | 2.225 | 2.225 |
| Summary | 60 | 11.085 | 25.693 | 34.232 | 34.232 | 1 | 9.169 | 9.169 | 9.169 | 9.169 |
| Full stream | 60 | 69.571 | 96.558 | 107.240 | 107.240 | 1 | 59.362 | 59.362 | 59.362 | 59.362 |

All 60 summaries and 60 full streams succeeded without retries. They
returned 6,743,335 and 46,329,063 reply bytes over 60 and 420 RPCs,
respectively. Five publications were observed. One summary and one
full stream intersected a save. The loop p99 and maximum passed in both
populations. The whole-run maximum was 30.411 ms against the previous
32.643 ms.

The final sample still had 24 summary snapshots and one query lease.
The two-minute case ends while young views can still be valid. It has
no separate settling period. No old root, full lease, queue entry,
reservation or in-flight capture remained at that sample.

## CAP-003 initial warmup failure

The first endurance run with `4228144252b9` failed. Retain the preceding
two results as observations on that build. The attempt lasted 61.784 s
including startup and cleanup. It recorded two rounds, eight distinct
job attempts and two publications. All 16 summaries succeeded. One of
16 full reads failed in 19.518 ms, without retry. Its capabilities call
succeeded. The first full page returned
`resource_exhausted: state_changing` around the second round's Replace.
The runner stopped the service and verified the closed listener.

The whole loop p99 and maximum were 2.410 and 21.323 ms over 6,059
observations. The 18 observations overlapping writes peaked at 2.092 ms.
These durations cannot qualify a run with a failed read. There was no
steady or settling interval. The [query repair](repairs.md#opening-a-query-during-bulk-publication)
requires new installed evidence and a complete repeat from the first
load.

## Repeat on the query repair

Use [the corrected installed pair](../tests/performance-revalidation.md#query-publication-repair)
and its [matching hashes](query-repair.sha256) for all results in this
section. Only the Python host package changed. The scenario checkout,
input files, observation method, assertion rules and timeouts stayed
fixed. The earlier results remain separate.

### CAP-001

All 18 reads succeeded without retry, with the same field checks,
counts and bytes per request as [the first run](#cap-001-halted-service).
Eight saves were observed. The first 100k summary took 962.577 ms.
The first 100k stream took 11,007.176 ms.

| Operation | n | Median | p95 | p99 | Max | Save n | Median | p95 | p99 | Max |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Loop | 19504 | 1.378 | 5.856 | 8.167 | 170.634 | 1524 | 1.106 | 5.603 | 6.297 | 119.617 |
| 1k summary | 3 | 7.972 | 23.560 | 23.560 | 23.560 | 0 | — | — | — | — |
| 1k full | 3 | 83.001 | 150.777 | 150.777 | 150.777 | 0 | — | — | — | — |
| 10k summary | 3 | 53.332 | 133.837 | 133.837 | 133.837 | 0 | — | — | — | — |
| 10k full | 3 | 630.612 | 1131.209 | 1131.209 | 1131.209 | 0 | — | — | — | — |
| 100k summary | 3 | 640.327 | 962.577 | 962.577 | 962.577 | 1 | 572.715 | 572.715 | 572.715 | 572.715 |
| 100k full | 3 | 6720.422 | 11007.176 | 11007.176 | 11007.176 | 2 | 6625.741 | 6720.422 | 6720.422 | 6720.422 |

| Phase | n | Median | p95 | p99 | Max | Over 250 ms |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| build-10000 | 400 | 3.751 | 6.429 | 13.880 | 21.672 | 0 |
| build-100000 | 4232 | 4.011 | 6.416 | 22.672 | 170.634 | 0 |
| measure-1000 | 4038 | 1.299 | 2.232 | 2.442 | 30.814 | 0 |
| measure-10000 | 3637 | 1.274 | 2.245 | 2.406 | 12.860 | 0 |
| measure-100000 | 7045 | 1.102 | 2.320 | 5.896 | 18.660 | 0 |
| setup | 152 | 1.221 | 6.391 | 10.696 | 10.838 | 0 |

The maximum was 170.634 ms, down from the original 4,720.774 ms.
No wakeup exceeded 250 ms. The whole-run p99 of 8.167 ms and largest
build p99 of 22.672 ms were higher than the original 6.264 and
6.345 ms. The all-run and overlapping p99 both passed. There was
one 100k summary observation in the save subset.

### CAP-002

Four rounds completed in 120.000 s. All 16 Shell jobs, 32 meter
updates and 64 child commands succeeded. The two readers completed
60 summaries and 60 full streams without a failed or retried call.
Five publications were observed. Two summaries and two full streams
intersected a save.

| Operation | n | Median | p95 | p99 | Max | Save n | Median | p95 | p99 | Max |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Loop | 12064 | 1.232 | 2.205 | 2.382 | 28.677 | 49 | 1.120 | 2.170 | 28.677 | 28.677 |
| Summary | 60 | 13.580 | 25.624 | 29.286 | 29.286 | 2 | 25.690 | 26.137 | 26.137 | 26.137 |
| Full stream | 60 | 73.275 | 109.020 | 166.746 | 166.746 | 2 | 80.957 | 82.746 | 82.746 | 82.746 |

The readers received 6,743,331 and 46,339,678 bytes across 60 summary
and 420 full RPCs. Loop lag met both thresholds. The save subset has
only 49 observations, so its p99 equals its maximum. The final sample
included 24 summary snapshots and one query lease. Individual CLI
timings are unavailable in the unmodified CAP-002 and CAP-003 runs.

### CAP-003

One uninterrupted run covered 7,200.0003 s of mixed traffic, including
600 s of warmup. The final probe began 7,335.093 s after the work
started. The 240 rounds produced 960 distinct Shell attempts and 1,920
meter updates, with all 3,840 child commands successful. The service
published 365 checkpoints through settling. Both process concurrency
bounds were four.

| Operation | n | Median | p95 | p99 | Max | Save n | Median | p95 | p99 | Max |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Loop | 733237 | 1.215 | 2.178 | 2.331 | 31.121 | 3963 | 1.165 | 2.147 | 2.311 | 30.897 |
| Summary | 3600 | 7.499 | 14.965 | 21.973 | 40.311 | 22 | 7.472 | 19.634 | 19.854 | 19.854 |
| Full stream | 3599 | 77.284 | 101.442 | 114.166 | 155.228 | 37 | 78.311 | 100.108 | 101.801 | 101.801 |
| Slow cancellation | 48 | 2018.921 | 2024.269 | 2032.027 | 2032.027 | 5 | 2019.649 | 2023.404 | 2023.404 | 2023.404 |

Both normal readers completed 3,599 reads apiece. The 3,600th summary
is the final probe after settling. The 48 slow readers cancelled after
the configured two-second pause without claiming completion. All
normal reads and intentional cancellations had zero failed or retried
RPCs. No reader saw `state_changing`. There were no loop delays over
250 ms, including during saves. The largest lag was 31.121 ms in warmup.

| Read | RPCs | Reply bytes |
| --- | ---: | ---: |
| summary | 3600 | 404605531 |
| full | 25193 | 2779770208 |
| slow | 144 | 7506328 |

| Phase | n | Median | p95 | p99 | Max | Over 250 ms |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| settle | 13696 | 1.283 | 2.194 | 2.327 | 4.364 | 0 |
| setup | 129 | 1.426 | 6.249 | 9.266 | 11.953 | 0 |
| steady | 659502 | 1.211 | 2.176 | 2.329 | 30.529 | 0 |
| warmup | 59910 | 1.234 | 2.191 | 2.351 | 31.121 | 0 |

The first and last 600 s windows within the steady phase contained
581 and 588 samples, with median timestamps 1.666698 h apart.
Recomputed the medians and slope from raw one-second resource samples.

| Measure | First | Last | Change | Limit |
| --- | ---: | ---: | ---: | ---: |
| Owned RSS MiB | 266.348 | 296.473 | +18.075 MiB/h | 64 MiB/h |
| FDs | 62 | 62 | 0 | 32 |
| Threads | 50 | 50 | 0 | 32 |

There were 134 quiet samples after entering the 135 s settling
interval and before the last query. The last one, 419.260 ms before
that probe, showed zero predecessors, summary snapshots, query and
full leases, in-flight captures, waiters and reservations.
The final summary created a new snapshot and lease. Shutdown returned
zero with the port released and no forced cleanup. These sampled
observations support two hours of this load. Longer retention is
unmeasured.

### CAP-004 small

The 34-node monitor ran four windows and a real job. All 25 planned
actions were sent. They included four disconnects and the expected
access denial. No retry, reset or unexpected failure occurred.
The independent restore verified one completed attempt and meter 100.
There were two saves, neither overlapping a child command. The
three CLI measurements include interpreter start, one gRPC call
per process and process exit. All three completed within 146 ms.

| Operation | n | Median | p95 | p99 | Max | Save n | Median | p95 | p99 | Max |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Loop | 2137 | 1.214 | 2.176 | 2.358 | 57.684 | 33 | 1.372 | 2.228 | 2.451 | 2.451 |
| Loop in windows | 217 | 1.016 | 2.098 | 2.221 | 2.394 | 0 | — | — | — | — |
| Scheduled first summary | 4 | 24.735 | 218.702 | 218.702 | 218.702 | 0 | — | — | — | — |
| Textual first paint | 1 | 524.660 | 524.660 | 524.660 | 524.660 | 0 | — | — | — | — |
| Marker detail bound | 15 | 1.683 | 3.284 | 3.284 | 3.284 | 0 | — | — | — | — |
| Scheduled equal | 4 | 7.068 | 9.675 | 9.675 | 9.675 | 0 | — | — | — | — |
| Scheduled sparse | 8 | 9.479 | 12.540 | 12.540 | 12.540 | 0 | — | — | — | — |
| Expected denial | 1 | 2.565 | 2.565 | 2.565 | 2.565 | 0 | — | — | — | — |
| Child CLI | 3 | 132.352 | 145.723 | 145.723 | 145.723 | 0 | — | — | — | — |
| Before first RPC | 3 | 105.210 | 117.030 | 117.030 | 117.030 | 0 | — | — | — | — |
| Child RPC | 3 | 7.679 | 8.025 | 8.025 | 8.025 | 0 | — | — | — | — |
| After last RPC | 3 | 20.523 | 23.460 | 23.460 | 23.460 | 0 | — | — | — | — |

Scheduled measurements include dispatch delay. Equal means a
successful delta with the same revision. Sparse means the marker
changed. The headless detail bound includes validation and handoff
after the view was ready. First paint is the actual screen time
from opening the Textual window. Only the loop has a measured save
population in this small run.

### CAP-004 ten cycles with 100,000 tasks

All 65 scheduled actions ran, including four disconnects and an expected
denial. There were no retries, resets, missed windows or unexpected
errors. The monitor observed 23 publications, of which 21 qualified
after loading and before recovery. Restore verified the 81,459,927-byte
checkpoint, 11 Flows, 4,716 containers, 100,000 tasks, the suspended
marker, four completed attempts and meter 10.

| Operation | n | Median | p95 | p99 | Max | Save n | Median | p95 | p99 | Max |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Loop | 69817 | 1.312 | 2.269 | 5.747 | 133.306 | 21981 | 1.225 | 2.153 | 4.894 | 95.551 |
| Loop in windows | 60558 | 1.296 | 2.194 | 2.344 | 8.520 | 19297 | 1.208 | 2.102 | 2.203 | 2.766 |
| Scheduled first summary | 4 | 1570.837 | 1609.804 | 1609.804 | 1609.804 | 0 | — | — | — | — |
| Textual first paint | 1 | 1248.553 | 1248.553 | 1248.553 | 1248.553 | 0 | — | — | — | — |
| Marker detail bound | 45 | 2.482 | 4.332 | 14.711 | 14.711 | 0 | — | — | — | — |
| Scheduled equal | 4 | 8.689 | 10.898 | 10.898 | 10.898 | 0 | — | — | — | — |
| Scheduled sparse | 48 | 9.372 | 13.702 | 15.196 | 15.196 | 0 | — | — | — | — |
| Expected denial | 1 | 6.876 | 6.876 | 6.876 | 6.876 | 0 | — | — | — | — |
| Child CLI | 52 | 128.539 | 182.955 | 189.393 | 189.393 | 0 | — | — | — | — |
| Before first RPC | 52 | 102.777 | 136.027 | 144.067 | 144.067 | 0 | — | — | — | — |
| Child RPC | 52 | 5.046 | 8.076 | 12.798 | 12.798 | 0 | — | — | — | — |
| After last RPC | 52 | 19.460 | 34.509 | 39.088 | 39.088 | 0 | — | — | — | — |

All 52 child commands succeeded with exactly one gRPC call each. The
CLI p95 fell from 478.823 to 182.955 ms and the maximum from 616.146
to 189.393 ms. The loop maximum fell from 31,580.700 to 133.306 ms
overall and from 3,153.250 to 8.520 ms between the first and last
window operations. The whole-run p99 rose from 2.326 to 5.747 ms.
Scheduled first summary p95 rose from 1,424.475 to 1,609.804 ms.
Both remain within the original limits. No CLI or measured window
read intersected a save. Those subsets remain unmeasured here.

The following control totals sum the original command intervals from
`events.jsonl`, including the client. The comparison uses the
[previous ten-cycle run](joint.md#cap-004-100k-with-ten-steady-cycles).
A long command can yield to the loop throughout its execution.
Control durations do not measure loop stalls or child CLI latency.

| Control | Count | Old total s | New total s | Old max ms | New median ms | New p95 / p99 / max ms |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| load | 11 | 192.511 | 16.552 | 21189.646 | 1570.930 | 1695.143 |
| begin | 1 | 38.165 | 8.041 | 38164.807 | 8041.259 | 8041.259 |
| suspend | 7 | 23.372 | 1.362 | 3530.395 | 194.569 | 204.120 |
| resume | 6 | 19.850 | 1.150 | 3576.916 | 189.243 | 203.135 |

## Resource and retention checks on the corrected pair

All five corrected runs passed their original scenario checks and
released the listening port after a normal exit. No server log recorded
a traceback, callback exception or error. The tables use sampled
owned-process peaks, available memory and disk minima, and increases
in swap use from the first monitor sample. Owned RSS can include shared
pages multiple times. All five met the [resource gates](acceptance.md).
Only the monitors measure disk and swap here.

| Load | Samples | RSS MiB | Artifact MiB | Processes | FDs | Threads | Free RAM GiB | Free disk GiB | Swap rise MiB |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 001 | 194 | 1946.48 | 287.23 | 4 | 60 | 46 | 28.34 | — | — |
| 002 | 117 | 325.67 | 3.44 | 24 | 137 | 74 | 29.98 | — | — |
| 003 | 7117 | 543.24 | 61.99 | 25 | 146 | 107 | 29.84 | — | — |
| 004 small | 21 | 321.68 | 0.01 | 11 | 103 | 76 | 29.97 | 800.88 | 0.00 |
| 004 100k | 688 | 3541.02 | 185.51 | 22 | 138 | 98 | 26.81 | 800.62 | 0.00 |

The [observer](observe.py) used two files per service, an absolute
timer and weak references, including 22,248,211 bytes of observation
files in CAP-003. Its time and storage are charged to the run.
Seen counts sampled root identities. Peak / last pairs follow.
The worker counter includes executing and waiting work. One-second
snapshots may miss short-lived roots and peaks. Recent query leases
can survive the last live sample. Only the settled sample from
CAP-003 tests their natural expiry before the final probe.

| Load | Samples | Seen | Old roots | Snapshots | Captures | Query leases | Full leases | Active or waiting | Reserved |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 001 | 198 | 60 | 1 / 0 | 2 / 1 | 0 / 0 | 1 / 1 | 1 / 0 | 1 / 0 | 0 / 0 |
| 002 | 120 | 32 | 1 / 0 | 24 / 24 | 1 / 0 | 1 / 1 | 1 / 0 | 1 / 0 | 1 / 0 |
| 003 | 7296 | 1899 | 1 / 0 | 27 / 1 | 1 / 0 | 1 / 1 | 2 / 0 | 1 / 0 | 1 / 0 |
| 004 small | 22 | 9 | 0 / 0 | 17 / 17 | 0 / 0 | 8 / 8 | 0 / 0 | 0 / 0 | 0 / 0 |
| 004 100k | 696 | 126 | 1 / 0 | 5 / 0 | 0 / 0 | 5 / 4 | 0 / 0 | 0 / 0 | 0 / 0 |

The first CAP-003 failure remains in the campaign record. Five
successful repeats do not fill the missing read and child overlap
populations in the ten-cycle monitor. These require the separate
[checkpoint probes](candidate.md#workloads-and-decision).
