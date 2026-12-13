# M12 scheduling and service costs after the repairs

Use the [frozen query repair](../tests/performance-revalidation.md#query-publication-repair)
and [14 wheel hashes](query-repair.sha256) with the
[original timing protocol and commands](service-costs.md#reproduction).
The earlier costs and [joint acceptance results](joint-retest.md)
are reported separately. Use the same local WSL2 Linux x86-64 host,
CPython 3.14.3, loopback gRPC and fresh private directories. Record all
attempts. Run sequentially without competing tests. No speedup is
an acceptance criterion for these paired diagnostics.

## Live gRPC queries and saves

Two instrumentation points in [live.py](live.py) changed after the
runtime repairs. The first page now pins through `pin_query`. The
client resolves the pure decoder from `query_adapter` on demand.
Before updating the probe the two pure receiver tests failed on
the old decoder import. Both native receiver tests missed the pin.
All four [regressions](../tests/python/test_binding_cost.py) now verify
one capture and one pin across the pages and one decode per reply,
including the pure receiver on both hosts. They also check the save.

Repeat the three receiver orders for each Python and Rust host, with
three fresh service processes per pair. Each read verified 2,050 ordered
paths, the full assembly at the same revision, a later change to one
task and a preserved previous view. The pure receiver handled 12 pages.
The old and new native receivers handled 24, with zero fallbacks. Each
save wrote 1,574,143 bytes. No save, read or submission failed.

Times are milliseconds. Use the [original instrumented intervals](service-costs.md#live-grpc-queries-and-checkpoint).
Tables show medians unless marked. With three observations per pair,
the maximum is also p95 and p99. Component medians need not add up.

| Host | Receiver | Startup | Load | First | First max | Pin | Rows | Validate | Paging | Lookup | RPC remainder | Decode | Objects |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| python | python | 79.71 | 394.79 | 46.25 | 47.96 | 0.010 | 2.28 | 5.50 | 11.42 | 0.004 | 10.46 | 13.47 | 1.55 |
| rust | python | 84.40 | 426.10 | 30.32 | 35.26 | 0.011 | 0.58 | 6.66 | 1.32 | 0.006 | 9.45 | 9.50 | 1.51 |
| python | old | 85.05 | 404.73 | 36.16 | 41.04 | 0.008 | 2.30 | 7.88 | 12.41 | 0.009 | 9.84 | 4.62 | 1.49 |
| rust | old | 85.96 | 411.64 | 27.44 | 31.24 | 0.007 | 0.66 | 9.97 | 1.83 | 0.008 | 10.19 | 4.59 | 1.70 |
| python | new | 86.55 | 396.87 | 39.00 | 39.57 | 0.008 | 1.93 | 5.81 | 11.94 | 0.005 | 10.64 | 3.56 | 1.79 |
| rust | new | 91.10 | 421.26 | 21.01 | 26.55 | 0.007 | 0.33 | 6.34 | 1.01 | 0.006 | 9.94 | 1.97 | 1.49 |

Startup runs from just before constructing the test server runner
to its bound listener. This excludes interpreter startup, top-level
imports and building the definition. All six startup medians increased
from 45–55 ms to 80–91 ms, so the timing boundary matters when comparing
versions with lazy imports. With Rust and the new receiver, the median
first summary changed from 19.65 to 21.01 ms and its maximum from
25.00 to 26.55 ms. The same receiver on Python took 39.00 ms by median.
These cells measure the whole 2,050-node summary including its receiver.

| Host | Receiver | Unchanged | Sparse | Detail | Full | Save pin | Serialize and write | File overhead | Publish |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| python | python | 5.72 | 7.25 | 2.89 | 225.83 | 0.023 | 47.77 | 29.13 | 14.11 |
| rust | python | 5.72 | 7.55 | 3.01 | 237.64 | 0.027 | 50.78 | 26.58 | 14.76 |
| python | old | 5.20 | 6.20 | 1.80 | 226.55 | 0.027 | 48.61 | 25.14 | 15.51 |
| rust | old | 5.79 | 7.33 | 3.01 | 233.63 | 0.033 | 48.20 | 24.02 | 15.66 |
| python | new | 6.07 | 6.43 | 2.66 | 227.65 | 0.028 | 50.14 | 22.99 | 16.14 |
| rust | new | 4.26 | 4.57 | 2.94 | 223.11 | 0.018 | 53.81 | 23.13 | 14.36 |

File overhead includes preparation outside the serialization stream,
flush and synchronization. Prepare below combines the two. The save
runs synchronously on the service thread while idle. The separate
[joint monitor](joint-retest.md) uses periodic background writes.

| Host | Receiver | Startup | Load | Unchanged | Sparse | Detail | Full | Save pin | Prepare | Publish |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| python | python | 83.73 | 421.64 | 5.75 | 7.40 | 3.74 | 238.02 | 0.038 | 100.69 | 15.95 |
| rust | python | 88.15 | 428.72 | 6.66 | 8.50 | 4.03 | 244.78 | 0.036 | 78.47 | 15.80 |
| python | old | 85.06 | 404.79 | 6.63 | 6.29 | 3.12 | 232.97 | 0.030 | 81.50 | 16.34 |
| rust | old | 86.03 | 413.85 | 6.27 | 7.65 | 3.23 | 242.61 | 0.038 | 76.83 | 17.13 |
| python | new | 93.95 | 437.36 | 6.15 | 6.64 | 3.70 | 247.91 | 0.039 | 75.99 | 35.20 |
| rust | new | 122.79 | 424.24 | 4.87 | 6.47 | 3.13 | 240.56 | 0.031 | 85.38 | 15.63 |

## Shell submission

Six additional local service instances used a 30 ms loop period, one
waiting job and a real Shell script. Each verified exactly one script
entry and the correct completion. Total is the interval from the source
completion command to successful process creation. RPC acknowledgement
can overlap this work. The Rust admission includes 46 measured native
calls per trial. The three observations per owner do not establish a
stable difference in end-to-end launch time.

| Host | Ingress | Apply | Wait | Admission | Native | Hook | Deferred | Spawn | Total | Total max | RPC ack |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| python | 2.10 | 1.00 | 18.83 | 0.75 | — | 7.23 | 1.04 | 1.75 | 32.76 | 33.68 | 5.12 |
| rust | 1.62 | 0.51 | 17.92 | 0.82 | 0.102 | 6.99 | 1.81 | 1.59 | 33.32 | 34.10 | 3.98 |
