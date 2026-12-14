# Capacity report

**Keep the default Python backend.** These checks exercise the staged service with Python state and native admission, projections and recovery checks. The joint R3-14 performance targets remain unmet. A scenario can satisfy its integrity and cleanup contract while a timing limit is exceeded.

The [protocol](acceptance.md) was fixed at `e23397547d7c`. Tests ran sequentially using the `35d9a9bfcd05` project wheel, client Summary and service API 1 on CPython 3.14.3, Linux x86-64 WSL with 16 logical CPUs, 31 GiB RAM and 8 GiB swap. No competing benchmark ran. The suite was `077e571c8e44`. See [application regression](../tests/application-regression.md) for the private launcher and suite setup. Each server logged its selected backend and installed package. Clocks use monotonic nanoseconds. Latencies below are milliseconds.

## CAP-001, halted query load

Passed all three sizes. All 18 user reads succeeded. Three observations per cell make p95, p99 and max identical. A summary read includes page assembly, validation and any reuse of a captured version. Each full read streams all five groups and consumes the entire response. There were no jobs.

| Leaves | Summary median | Summary p95 | Full median | Full p95 | Possible save overlap |
| ---: | ---: | ---: | ---: | ---: | --- |
| 1,000 | 7.24 | 17.06 | 71.59 | 140.69 | None |
| 10,000 | 59.16 | 102.39 | 680.89 | 1,064.32 | None |
| 100,000 | 979.07 | 1,035.06 | 6,566.53 | 10,758.54 | One full read, 10,758.54 |

The largest tree contained 101,051 nodes. Each summary used 50 RPCs and 11,349,686 reply bytes. Each full read used 496 RPCs and 77,061,363 reply bytes, excluding transport framing. The longest loop stall occurred during the 100k build phase, associated by the most recent 1 s resource sample. Over that phase there were 93 late wakeups above 250 ms. During the 100k measure phase the largest observed lag was 116.6 ms. Keep loading in the full-run assessment.

## CAP-002, mixed

Passed. In 120.000 s, four rounds completed 16 real jobs and 32 meter reports on a 1,000-task backdrop. Both readers made 61 complete reads with no failures. Six external checkpoint publications were observed.

| Read | n | Median | p95 | p99 | Max | Save overlap |
| --- | ---: | ---: | ---: | ---: | ---: | --- |
| Summary | 61 | 10.42 | 17.32 | 24.34 | 24.34 | One at 12.41 |
| Full | 61 | 65.89 | 85.63 | 100.42 | 100.42 | One at 71.12 |

## CAP-003, two hours plus settling

Passed. The measured load lasted 7,200.001 s. All 240 rounds finished with 960 jobs, 1,920 real meter reports and 365 observed checkpoint publications. There were zero failed reads and 48 successful slow-reader cancellations. The summary total includes the verification read after 135 s of settling.

| Read | n | Median | p95 | p99 | Max | Save n | Save median | Save p95 | Save p99 and max |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Summary | 3,648 | 10.44 | 18.58 | 23.56 | 43.04 | 21 | 9.84 | 14.41 | 20.82 |
| Full | 3,647 | 73.55 | 96.19 | 110.32 | 138.72 | 31 | 74.10 | 100.99 | 114.00 |
| Cancelled | 48 | 2,017.95 | 2,024.89 | 2,029.02 | 2,029.02 | 6 | 2,017.97 | 2,025.89 | 2,025.89 |

After warmup, the first and last 600 s windows contained 583 and 581 samples. Median times were 1.6664 h apart. Aggregate RSS rose from 278.86 to 312.73 MiB, or 20.33 MiB/h against 64 allowed. FDs stayed at a median of 63 and threads at 50, both zero growth against 32 allowed. The positive memory trend warrants monitoring beyond two hours. The last sampled old root was gone, leased snapshots dropped from a peak of 36 to zero during settling, and the final validation read created one fresh snapshot.

## CAP-004, small monitor

Passed. Four independent clients shared a 34-node service and one job. The scoped monitor view had 33 nodes. All expected reads succeeded on their first attempts. One out-of-scope request was correctly rejected. The single Textual first screen took 531.76 ms. Other windows were headless. No successful window read overlapped an observed publication.

| Operation | n | Median | p95 | p99 and max |
| --- | ---: | ---: | ---: | ---: |
| Open to summary | 4 | 17.45 | 211.44 | 211.44 |
| Unchanged | 4 | 6.36 | 6.99 | 6.99 |
| Synchronous change | 4 | 7.12 | 10.76 | 10.76 |
| Staggered change | 4 | 10.81 | 12.03 | 12.03 |
| Reconnection | 4 | 7.21 | 12.08 | 12.08 |
| Detail RPC | 37 | 1.61 | 13.93 | p99 18.22, max 18.22 |
| Child CLI | 3 | 417.09 | 506.20 | 506.20 |
| Child RPC | 3 | 6.35 | 7.86 | 7.86 |

One child CLI overlapped a save and took 506.20 ms. No child RPC overlapped. The small sample flags CLI startup and acknowledgement cost for follow-up.

## CAP-004, separate 100k mixed load

Passed the harness. All four clients read 104,728 nodes, including 100,000 leaves. All four jobs completed, 52 child commands succeeded, one denial was expected, and the final saved tree restored with the completed identities, final meter values, suspension flag and all gated leaves intact. The four first opens overlapped an observed save. A Textual screen was ready in 1,310.19 ms. Its own data was ready earlier than the slowest of the four clients.

| Operation | n | Median | p95 | p99 | Max | Save n | Save p95 | Save max |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Open to summary | 4 | 1,626.55 | 1,644.69 | 1,644.69 | 1,644.69 | 4 | 1,644.69 | 1,644.69 |
| Unchanged | 4 | 7.12 | 7.97 | 7.97 | 7.97 | 4 | 7.97 | 7.97 |
| Synchronous change | 4 | 6.47 | 9.34 | 9.34 | 9.34 | 4 | 9.34 | 9.34 |
| Staggered change | 4 | 64.34 | 105.62 | 105.62 | 105.62 | 4 | 105.62 | 105.62 |
| Catch up | 4 | 15.41 | 19.21 | 19.21 | 19.21 | 4 | 19.21 | 19.21 |
| Ten steady waves | 40 | 6.97 | 10.90 | 12.91 | 12.91 | 0 | — | — |
| Detail RPC | 110 | 2.27 | 13.53 | 91.67 | 93.05 | 29 | 5.65 | 11.93 |
| Child CLI | 52 | 398.01 | 678.72 | 714.39 | 714.39 | 11 | 462.66 | 462.66 |
| Child RPC | 52 | 5.73 | 142.48 | 194.41 | 194.41 | 8 | 14.02 | 14.02 |

There were no retries on these monitor reads. The CLI p95 and p99 exceed 200/500 ms, and overlapping p95 exceeds 200 ms. CLI includes starting the instrumented Python client. Treat the service RPC times as a narrower measurement. Detail timings cover individual successful RPCs. A complete user-facing detail timing distribution during this load remains unmeasured.

The longest loop wakeup delay occurred while loading definitions. Even between the first window start and last window finish, 13 of 59,698 observed wakeups exceeded 250 ms. In that interval p99 was 2.28 ms and max was 1,787.36 ms. A healthy p99 coexists with significant stalls. Neither window overlap nor shared timestamps establishes that checkpoint writes caused the delays.

## Loop stalls, resource use and retained versions

The loop's full-run p99 remained below 50 ms in every run. CAP-001 and the 100k monitor exceeded the 250 ms maximum both overall and during possible checkpoint overlap. Save sample counts refer to loop observations, including late wakeups whose scheduled-to-actual interval intersects the save.

| Case | Wakeups | Median | p95 | p99 | Max | Save n | Save median | Save p95 | Save p99 | Save max |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| CAP-001 | 14,114 | 1.11 | 2.22 | 10.83 | 1,956.75 | 1,341 | 1.07 | 4.89 | 14.08 | 1,951.51 |
| CAP-002 | 12,082 | 1.17 | 2.14 | 2.29 | 197.42 | 59 | 1.01 | 2.08 | 2.20 | 2.20 |
| CAP-003 | 733,571 | 1.14 | 2.07 | 2.20 | 221.05 | 3,950 | 1.10 | 2.01 | 2.18 | 10.80 |
| CAP-004 small | 2,146 | 1.15 | 2.06 | 2.20 | 47.84 | 29 | 1.24 | 2.03 | 2.08 | 2.08 |
| CAP-004 large | 106,329 | 1.05 | 2.08 | 2.25 | 32,024.16 | 35,921 | .97 | 2.04 | 2.17 | 20,862.31 |

Pairs below show peak / last sample. All five runners reported successful listener cleanup. All final samples showed zero predecessors and zero in-flight captures. Only CAP-003 has a dedicated settling period.

| Case | Resource samples | Owned RSS MiB | FDs | Threads | Roots seen | Old roots | Snapshots |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| CAP-001 | 224 | 1,730.9 / 1,612.6 | 60 / 59 | 46 / 46 | 60 | 1 / 0 | 2 / 2 |
| CAP-002 | 118 | 374.1 / 261.2 | 140 / 51 | 74 / 28 | 49 | 0 / 0 | 27 / 27 |
| CAP-003 | 7,110 | 660.9 / 313.3 | 147 / 58 | 93 / 48 | 2,782 | 1 / 0 | 36 / 1 |
| CAP-004 small | 21 | 404.9 / 355.5 | 102 / 57 | 78 / 30 | 10 | 0 / 0 | 17 / 17 |
| CAP-004 large | 1,239 | 3,944.6 / 3,733.8 | 144 / 59 | 105 / 35 | 192 | 1 / 0 | 5 / 0 |

Prioritize bounding loop work during definition installation and running workloads. Profile CLI process cost separately from the service. Repeat the joint test before any rollout. These runs do not establish the full R3-14 traffic, fault or platform matrix.

## Measurement details and reproduction

Use the pinned [suite and configurations](acceptance.md) and separate private run directories. Set `SCENARIO_GO_CLIENT` and the real `SCENARIO_ORVIX_BIN` as in the application checks. Install the candidate wheels into the isolated suite environment. The suite sanitizes inherited service settings. In that environment only, set `TAKLER_CORE_BACKEND` to `rust` in the installed server entry point before importing the CLI. Print the package version and `select_backend().name` for provenance. Invoke `runpy.run_path(absolute_observe_path)["install"]()` there using [observe.py](observe.py). The hook only records scheduling timestamps and counts. Leave production launchers unchanged.

Run `python -B run.py --runs-dir PRIVATE run CAP-00N --profile local` for each case from the suite root. For the extra CAP-004 invocation set `SCENARIO_MONITOR_CONFIG="$PWD/assets/monitoring-100k.toml"`. Use `python -B -m native.benches.review PRIVATE/RUN` from this repository to compute aggregates. Keep all files restricted. Query credentials and attempt identifiers can occur in raw runs.

- `review.py` reports nearest-rank tails. Keys ending in `@save` use the recorded temporary-creation to primary-rename bounds. Missing keys indicate an unobserved population. A latency marked as overlapping may include only a fraction of a save. Actual internal capture begins earlier. The review counts the CLI and transport attempts separately.
- The monitor measures from actual start through summary readiness. Textual first screen and detail RPCs have separate clocks. CAP-001 to 003 use complete read intervals. A cancelled slow consumer must never report completion. The default CAP-002 and 003 jobs have lifecycle acknowledgements but no comparable CLI intervals.
- The lag observer uses the loop thread with 10 ms monotonic targets. Late ticks skip missed deadlines. Observer cost is included. The phase attribution uses the most recent 1 s process sample and can be off by one sampling interval.
- The resource arrays contain peak and last sample, with memory in bytes. The suite sums the server, runner and owned helpers. Shared pages can be counted more than once. Use the harness aggregate for the frozen trend check. Final samples precede teardown. Monitor helper and listener cleanup are checked separately.
- Root samples count distinct published StateVersion objects seen at 1 s intervals through weak references. A predecessor is a sampled version still alive after replacement. Leased summary responses can remain after the root is gone. A fast capture can start and finish between ticks. Neither weak references nor RSS prove reclamation of every native allocation.
