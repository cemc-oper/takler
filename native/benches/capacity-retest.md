# M12 service capacity after the repairs

Use the [frozen build](../tests/performance-revalidation.md#frozen-pair)
and its [14 wheel hashes](repaired.sha256). Compare with the
[earlier service runs](service-capacity.md). This is a local Linux x86-64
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
