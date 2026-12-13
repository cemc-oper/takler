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
