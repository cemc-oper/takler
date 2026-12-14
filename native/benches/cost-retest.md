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

## Paired 100k scheduling

Follow [the earlier fixture, scan order and measurement boundaries](service-costs.md#scheduling)
with [schedule.py](schedule.py) on the same installed CPython 3.14
host. Compare the original Python reference, both current backends
with strict import, both with the local builder, and an offline release
core. The generated 11,383,773-byte fixture was byte-identical to the
previous one with SHA-256
`c52127e30aba06abf8af993c95a3f855d59ba873c4d2f90c020a8be6b340a7d3`.
Each of 100,000 waiters depends on an active source and uses the
same 1,000-token pool.

### Cold setup

Times in seconds. Binding is inside build. Begin and registration are
inside setup. Total adds build, setup and warmup once each. All are
single observations. GNU time records the high-water RSS. Each
standalone process loaded the fixture independently. Its parse took
51.14–55.47 ms, and tree construction and binding took 106.66–114.00 ms.

| Path | Build | Binding | Begin | Registration | Setup | Warmup | Total | Peak RSS KiB |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Original | 207.212 | 200.230 | 0.977 | — | 15.259 | 0.860 | 223.330 | 1201044 |
| Strict Python | 13.757 | 6.658 | 1.512 | — | 13.787 | 0.936 | 28.480 | 876872 |
| Strict Rust | 13.582 | 6.575 | 1.526 | 1.796 | 9.210 | 0.007 | 22.799 | 1283892 |
| Local Python | 4.332 | — | 1.540 | — | 13.924 | 9.115 | 27.371 | 788112 |
| Local Rust | 4.364 | — | 1.687 | 2.297 | 9.787 | 0.030 | 14.181 | 1193932 |

On the Rust host strict build, setup and warmup fell from 226.35 s
to 22.80 s. Binding fell from 208.318 s to 6.575 s. The original
Python reference still spent 200.230 s binding. The same-branch
Python backend benefits both on strict import and on first use of
locally built expressions. Local Rust setup including build and warmup
moved from 14.02 s to 14.18 s. The strict and local Rust registries
each held 300,207 components, with 24,064,975 and 24,453,987 bytes
of registration data respectively.

### Scan, hook and publication

All 45 hosted trials, 18 additional profiled trials and nine standalone
trials verified their admission counts, order, attempts and limit
holders. Every hosted trial used a sequential child forked from the warm
single-threaded process. It checked the queued remainder and committed
views. No live server was forked. A zero release leaves waiters unchanged.
Each cell has three observations. Times are milliseconds. Scan includes
the task hook. Total sums report, scan and publish per observation.

| Path | Released | Report | Scan | Scan max | Hook | Publish | Total | Total max |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Original | 0 | — | 868.39 | 881.08 | — | 0.55 | 868.98 | 881.63 |
| Original | 10 | 0.0612 | 858.83 | 865.01 | 0.035 | 3.95 | 863.10 | 868.85 |
| Original | 1000 | 0.0753 | 964.49 | 978.82 | 3.433 | 193.85 | 1158.40 | 1174.66 |
| Strict Python | 0 | — | 973.40 | 974.33 | — | 0.51 | 973.93 | 974.84 |
| Strict Python | 10 | 0.0635 | 962.67 | 1012.20 | 0.034 | 3.96 | 966.70 | 1016.40 |
| Strict Python | 1000 | 0.0744 | 1067.83 | 1124.86 | 3.406 | 176.03 | 1240.30 | 1317.34 |
| Strict Rust | 0 | — | 7.41 | 11.46 | — | 0.74 | 8.15 | 12.55 |
| Strict Rust | 10 | 0.1360 | 8.31 | 10.09 | 0.075 | 4.69 | 13.99 | 14.77 |
| Strict Rust | 1000 | 0.1391 | 177.04 | 194.70 | 6.126 | 181.29 | 355.81 | 380.93 |
| Local Python | 0 | — | 969.00 | 971.60 | — | 0.49 | 969.49 | 972.19 |
| Local Python | 10 | 0.0667 | 983.67 | 1011.48 | 0.034 | 3.42 | 987.16 | 1015.02 |
| Local Python | 1000 | 0.0845 | 1099.04 | 1120.37 | 3.370 | 179.85 | 1278.98 | 1312.42 |
| Local Rust | 0 | — | 5.80 | 6.53 | — | 0.68 | 6.47 | 7.41 |
| Local Rust | 10 | 0.1410 | 8.15 | 8.60 | 0.074 | 4.90 | 13.04 | 13.64 |
| Local Rust | 1000 | 0.1392 | 165.21 | 177.76 | 6.122 | 181.38 | 349.89 | 358.09 |
| Standalone | 0 | — | 6.51 | 6.63 | — | — | — | — |
| Standalone | 10 | 0.0011 | 6.87 | 7.23 | — | — | — | — |
| Standalone | 1000 | 0.0009 | 7.40 | 7.74 | — | — | — | — |

With the local Python API the Rust scan medians at 0, 10 and 1,000
admissions were 5.80, 8.15 and 165.21 ms versus 969.00, 983.67 and
1,099.04 ms on the same-branch Python owner. Publication at 1,000
admissions still cost 181.38 ms on Rust. Strict candidate Python scans
were roughly 11–12% slower than the original reference in this set of
three per cell. The [offline executable](../crates/takler-core/examples/admission.rs)
omits Python, I/O and service publication. Its times cannot establish
application throughput.

The profiled trials below include per-call timers and use the same
256-visit budget. The count includes service calls. The byte counters
use the [binding study definitions](binding.md). Visit time is part
of all calls, which in turn are part of the timed scan.

| Path | Released | Visits | Calls | Input bytes | Output bytes | Visit | All calls | Timed scan |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Strict Rust | 0 | 392 | 790 | 0 | 5105 | 5.61 | 5.72 | 6.34 |
| Strict Rust | 10 | 401 | 1188 | 2522 | 7249 | 5.88 | 6.54 | 9.17 |
| Strict Rust | 1000 | 1388 | 40782 | 255786 | 223844 | 7.89 | 51.85 | 213.43 |
| Local Rust | 0 | 392 | 790 | 0 | 5105 | 7.13 | 7.29 | 8.25 |
| Local Rust | 10 | 401 | 1188 | 2522 | 7249 | 5.62 | 6.27 | 8.99 |
| Local Rust | 1000 | 1388 | 40782 | 255786 | 223844 | 8.19 | 51.00 | 208.10 |

### Single-Flow service loop

**Failed on the query repair.** Running
`TAKLER_CORE_BACKEND=rust "$NEW_PY" -B native/benches/service_loop.py --size 100000`
with the [original driver](service_loop.py) measured the command
handlers on the 100,102-node Flow fixture. This diagnostic uses a
relative 5 ms heartbeat and 40 ms root query pauses. The absolute
10 ms grids in the capacity measurements remain separate.

| Phase | Wall | Ticks | Lag p99 | Lag max | Queries | Read p99 | Read max |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| load | 17450.13 | 1590 | 12.545 | 141.539 | 395 | 0.356 | 2.516 |
| begin | 11360.43 | 562 | 9.404 | 3755.080 | 164 | 0.398 | 83.512 |
| scan | — | 13 | 2.101 | 2.101 | 2 | 10.986 | 10.986 |

Begin reached 3,755.080 ms of loop delay, well above 250 ms and the
[earlier 111.704 ms](service-costs.md). The first four scans used 393,
392, 392 and 392 batches and took 13.37, 9.03, 9.51 and 15.29 ms.
Peak RSS was 1,561,044 KiB. The handler and state assertions passed.
The latency failure requires separate investigation even after the
five service scenarios passed.

The [reader lifetime check](retention.py) with `--nodes 3000 --cycles 4`
passed on the same wheel. Each cycle held two older versions with
two full readers, then one after cancellation, then zero on idle expiry.
No query lease, capture, summary snapshot or reservation survived
expiry. The cache cleared on close. This diagnostic shortens the
expiry timers to one second.

## Startup from a fresh Python process

The larger startup interval in the [small gRPC diagnostic](#live-grpc-queries-and-saves)
warrants timing from interpreter launch. Compare the matching 3.14
[earlier M12 wheels](revised.sha256) with the [query repair](query-repair.sha256).
Both hosts had the same other installed package versions. Verified
all 131 and 134 installed Python and native files against their respective
wheel sets. From the scheduler checkout, run
`"$NEW_PY" -IB native/benches/entry_startup.py "$EARLIER_PY" "$NEW_PY"`.
The [driver](entry_startup.py) rotates the order of eight cases across
eight passes. It leaves the default unset for Python and requests Rust
explicitly. Each interpreter creates the same Python server.

- In a local script, add a Flow and begin it before starting the server.
  The first client summary must already include the original Flow.
- When starting empty, check that the first summary contains only the
  root, then build, export, Load and Begin the same Flow by client.
  The next summary must match the local tree. The one queued task is
  deliberately gated. Both paths verify the expected object identity
  and a successful final checkpoint in a fresh temporary directory.

All 64 fresh processes passed. Times are milliseconds. Imports, Bound,
First and Flow visible are cumulative from the parent immediately
before process creation. Imports includes interpreter and loop setup.
Construct reports the interval from imports through server construction.
Setup covers the same start through the bound listener, including
construction. First ends at the first complete summary. Flow visible
includes remote definition and Begin only when starting empty. Eight
observations per cell give median and maximum, also p95 and p99 at the
maximum. No timing limit is assigned to this extra comparison.

| Start | Host | Build | Imports | Construct | Setup | Bound | First | First max | Flow visible | Flow max |
| --- | --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| local | python | Earlier | 704.51 | 21.54 | 43.10 | 748.54 | 781.00 | 828.97 | 781.00 | 828.98 |
| local | python | Repair | 528.48 | 160.90 | 183.61 | 713.32 | 756.69 | 791.96 | 756.70 | 791.96 |
| local | rust | Earlier | 692.74 | 27.56 | 48.48 | 739.62 | 771.94 | 797.68 | 771.95 | 797.69 |
| local | rust | Repair | 536.43 | 172.03 | 195.18 | 730.22 | 764.56 | 857.39 | 764.56 | 857.40 |
| empty | python | Earlier | 692.42 | 20.51 | 42.84 | 734.28 | 765.39 | 811.79 | 778.20 | 821.53 |
| empty | python | Repair | 540.68 | 164.22 | 185.09 | 729.10 | 765.83 | 797.11 | 777.06 | 813.49 |
| empty | rust | Earlier | 685.31 | 28.38 | 48.37 | 735.06 | 772.29 | 907.92 | 795.05 | 926.93 |
| empty | rust | Repair | 543.40 | 171.90 | 194.48 | 738.18 | 776.63 | 810.53 | 796.40 | 829.08 |

Lazy imports move work into server construction. The longer internal
startup interval did not translate into a consistent increase from
process creation to first usable summary. Rust local median time to
the defined Flow changed from 771.95 to 764.56 ms. The empty service
through remote Begin moved from 795.05 to 796.40 ms. Local Rust's
maximum rose from 797.69 to 857.40 ms. These are filesystem-warm
process launches on a single host, with no large-tree setup or job
execution.
