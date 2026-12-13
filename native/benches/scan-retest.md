# M12 retest with scheduling observers

Use the [frozen application and native wheels](../tests/performance-revalidation.md#scheduling-observer-repair)
and [14 artifact digests](scan-repair.sha256). The installed Python
3.14.3 host on Linux x86-64 under WSL2 selects Rust explicitly.
The default stays Python. Earlier results for the query repair remain
separate. Times are milliseconds unless specified.

## Single-Flow service loop

Repeat the [failed probe](cost-retest.md#single-flow-service-loop) with
the [original service driver](service_loop.py) in three fresh processes.

```sh
TAKLER_CORE_BACKEND=rust "$H" -B native/benches/service_loop.py --size 100000
```

Here `$H` is the Python interpreter in the installed environment.
All runs kept the instance wrapper that counts scan batches. Each
loaded the same 11,383,726-byte Flow for a 100,102-node tree and
polled the root with a 40 ms pause. The relative 5 ms heartbeat
uses a separate clock from the absolute 10 ms grid in the service
scenarios. The scan phase ends after four scans and has few samples.

| Run | Phase | Wall | Ticks | Lag p99 | Lag max | Queries | Read p99 | Read max |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | load | 18021.43 | 1639 | 13.612 | 130.633 | 404 | 0.404 | 1.703 |
| 1 | begin | 7417.52 | 554 | 9.344 | 107.236 | 161 | 0.435 | 92.903 |
| 1 | scan | — | 13 | 2.035 | 2.035 | 2 | 4.945 | 4.945 |
| 2 | load | 17747.36 | 1620 | 13.582 | 118.283 | 401 | 0.412 | 1.923 |
| 2 | begin | 7509.24 | 560 | 8.895 | 107.546 | 163 | 0.536 | 88.342 |
| 2 | scan | — | 13 | 1.204 | 1.204 | 2 | 5.726 | 5.726 |
| 3 | load | 17647.99 | 1622 | 11.714 | 121.436 | 396 | 0.392 | 2.219 |
| 3 | begin | 7331.76 | 546 | 8.857 | 129.758 | 160 | 0.385 | 150.473 |
| 3 | scan | — | 13 | 1.083 | 1.083 | 2 | 5.704 | 5.704 |

The [control change](repairs.md#scanning-observer-and-single-flow-begin)
reduced the worst Begin delay from 3,755.080 to 129.758 ms. All three
runs stayed within 50 ms p99 and 250 ms maximum in each phase. Begin
still takes over seven seconds to finish. The slowest root request
took 150.473 ms. The handler, revision, source attempt, pending work,
lock and limit checks passed every time.

Each run yielded 393, 392, 392 and 392 batches over its first four
scans. Durations include time spent yielding to other tasks.

| Run | Scan 1 | Scan 2 | Scan 3 | Scan 4 | Peak RSS (KiB) |
| --- | ---: | ---: | ---: | ---: | ---: |
| 1 | 12.06 | 10.86 | 13.84 | 15.46 | 1,566,872 |
| 2 | 13.99 | 10.45 | 13.28 | 10.23 | 1,561,164 |
| 3 | 14.53 | 8.99 | 12.77 | 12.66 | 1,567,424 |
